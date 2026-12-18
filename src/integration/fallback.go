package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
)

const (
	fallbackFile    = "fallback.json"
	fallbackVersion = 1
)

type fallbackPlan struct {
	Version    int
	Pin        gcs.RecoveryPin
	Manifest   gcs.CheckpointManifest
	Generation string
}

type fallbackStatus struct {
	Assessment gcs.RecoveryAssessment
	Plan       *fallbackPlan
	Completed  *fallbackPlan
	Path       string
	Phase      string
	LastError  string
}

func (r *cluster) limitRecoveryDelivery(ctx context.Context, req Request) (gcs.RecoveryDelivery, error) {
	if !r.c.RecoveryDeliveryTrial {
		return gcs.RecoveryDelivery{}, errors.New("операция доступна только в изолированном recovery_delivery_trial")
	}
	m := r.member(r.c.Node.Member)
	m.mu.Lock()
	defer m.mu.Unlock()
	node := r.leader()
	if node == nil || m.probe == nil || m.last.Phase != recovery.Ready {
		return gcs.RecoveryDelivery{}, errors.New("требуется READY участник с доступом к GCS")
	}
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return gcs.RecoveryDelivery{}, err
	}
	target := readinessOf(s, req.Member).Origin
	if target.Member != req.Member || req.Through == 0 || req.Operation == "" {
		return gcs.RecoveryDelivery{}, errors.New("требуются receiver, граница и operation ID")
	}
	_, err = node.Transact(ctx, gcs.CommandID("limit-delivery-"+req.Operation), gcs.TransactionRequest{
		Operation: gcs.LimitRecoveryDelivery, Origin: m.probe.Origin,
		Lifecycle: &gcs.LifecycleRequest{ID: req.Operation, Receiver: target, Through: req.Through, Database: r.c.Database},
	})
	if err != nil {
		return gcs.RecoveryDelivery{}, err
	}
	s, err = node.InspectLifecycle(ctx)
	return s.Lifecycle.Delivery[req.Member], err
}

func (r *cluster) loadFallback(m *memberRuntime) error {
	raw, err := os.ReadFile(r.c.memberPath(m.spec, fallbackFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var plan fallbackPlan
	if err := json.Unmarshal(raw, &plan); err != nil {
		return err
	}
	if plan.Version != fallbackVersion || string(plan.Manifest.Cluster) != r.c.Cluster || plan.Manifest.Database != r.c.Database ||
		!strings.HasPrefix(plan.Pin.ID, "fallback-") || len(plan.Pin.ID) != 73 || strings.IndexFunc(plan.Pin.ID[9:], func(c rune) bool { return !strings.ContainsRune("0123456789abcdef", c) }) >= 0 ||
		plan.Pin.Receiver.Member != m.spec.ID || !plan.Pin.Certified || plan.Pin.Checkpoint != plan.Manifest.ID ||
		plan.Pin.TailStart != plan.Manifest.TailStart || plan.Generation == "" {
		return errors.New("нарушен локальный binding fallback")
	}
	m.fallback.Plan, m.fallback.Path, m.fallback.Phase = &plan, "SST_V2", "STAGED"
	return nil
}

func (r *cluster) fallbackAssessment(ctx context.Context, m *memberRuntime, invalidBaseline string) error {
	if err := r.loadFallback(m); err != nil || m.fallback.Plan != nil {
		return err
	}
	var a gcs.RecoveryAssessment
	var err error
	if invalidBaseline == "" {
		a, err = m.controller.AssessFallback(ctx)
	} else {
		node := r.leader()
		if node == nil {
			return errors.New("ожидание quorum для восстановления baseline")
		}
		a, err = node.AssessBaselineRestore(ctx, r.c.Database, m.probe.Origin, invalidBaseline)
	}
	m.fallback.Assessment = a
	if err != nil || a.Availability != gcs.TailUnavailable {
		return err
	}
	if len(a.Candidates) == 0 {
		return errors.New("отсутствует допустимый checkpoint с непрерывным tail")
	}
	key := fmt.Sprintf("%s/%d/%s/%d", r.c.Cluster, m.spec.ID, a.Delivery.Target.Generation, a.Delivery.Index)
	if invalidBaseline != "" {
		key = fmt.Sprintf("%s/%d/%s/%s", r.c.Cluster, m.spec.ID, m.probe.Origin.Generation, invalidBaseline)
	}
	digest := sha256.Sum256([]byte(key))
	op := fmt.Sprintf("fallback-%x", digest)
	if invalidBaseline != "" && a.Pin.Certified {
		op = a.Pin.ID
	}
	if a.Pin.Certified && a.Pin.ID != op {
		return errors.New("согласован другой recovery pin")
	}
	m.fallback.Path, m.fallback.Phase = "SST_V2", "TRANSFERRING"
	r.log.Info("fallback_assessed", "member", m.spec.ID, "operation", op, "assessment", a.Availability,
		"index", a.Index, "local_floor", a.Watermark, "required", a.Required, "through", a.Delivery.Through)
	var last error
	timedOut := make(map[protocol.MemberID]bool)
	for _, candidate := range a.Candidates {
		if timedOut[candidate.Donor.Member] {
			continue
		}
		transfer := ctx
		if candidate.Manifest.Version == 3 {
			transfer = r.ctx
		}
		if err := transfer.Err(); err != nil {
			return err
		}
		start := time.Now()
		attempt, cancel := context.WithTimeout(ctx, r.c.timeout()/2)
		if candidate.Manifest.Version == 3 {
			cancel()
			attempt, cancel = context.WithCancel(transfer)
		}
		cp, size, err := r.peer.fetchCheckpoint(attempt, m, candidate.Donor.Member, op, candidate.Manifest.ID)
		if errors.Is(attempt.Err(), context.DeadlineExceeded) {
			timedOut[candidate.Donor.Member] = true
		}
		cancel()
		if err != nil {
			last = err
			r.log.Info("fallback_donor_error", "operation", op, "donor", candidate.Donor.Member,
				"checkpoint", candidate.Manifest.ID, "error", err.Error())
			continue
		}
		node := r.leader()
		if node == nil {
			return errors.New("утрачено согласованное состояние после transfer")
		}
		s, err := node.InspectLifecycle(transfer)
		if err != nil {
			return err
		}
		pin := s.Lifecycle.Pins[op]
		if !pin.Certified || pin.Checkpoint != cp || pin.Donor != candidate.Donor || pin.Receiver != m.probe.Origin {
			return errors.New("согласованный binding transfer изменился")
		}
		generation := "pg-" + strings.ToLower(rand.Text())
		if r.c.Node != nil && r.c.Node.EnrollmentPort != 0 {
			generation, err = gcs.NextAllocatedGeneration(m.spec.ID, pin.Receiver.Generation)
			if err != nil {
				return err
			}
		}
		plan := &fallbackPlan{Version: fallbackVersion, Pin: pin, Manifest: candidate.Manifest, Generation: generation}
		raw, err := json.Marshal(plan)
		if err != nil {
			return err
		}
		dir := filepath.Dir(r.c.memberPath(m.spec, fallbackFile))
		if err := persistFallback(dir, raw); err != nil {
			return err
		}
		m.fallback.Plan, m.fallback.Phase = plan, "STAGED"
		r.log.Info("fallback_staged", "member", m.spec.ID, "operation", op, "checkpoint", cp, "index", a.Index,
			"bytes", size, "transfer", time.Since(start), "prior_generation", pin.Receiver.Generation)
		return nil
	}
	m.fallback.Phase = "DONOR_TEMPORARILY_UNAVAILABLE"
	return last
}

func persistFallback(dir string, raw []byte) error {
	f, err := os.CreateTemp(dir, ".fallback-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(raw)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, fallbackFile)); err != nil {
		return err
	}
	return syncFallbackDir(dir)
}

func syncFallbackDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (r *cluster) resumeFallback(ctx context.Context, m *memberRuntime) error {
	p := m.fallback.Plan
	if p.Manifest.Version == 3 {
		ctx = r.ctx
	}
	if m.db != nil && m.probe != nil && m.probe.Origin.Generation == p.Generation {
		r.advance(ctx, m)
		if m.last.Phase != recovery.Ready || !m.last.AgreedReady {
			return nil
		}
		node := r.leader()
		if node == nil {
			return errors.New("ожидание agreed release pin")
		}
		s, err := node.InspectLifecycle(ctx)
		if err != nil {
			return err
		}
		if _, exists := s.Lifecycle.Pins[p.Pin.ID]; exists {
			return nil
		}
		path := r.c.memberPath(m.spec, fallbackFile)
		archive := path + "-" + p.Pin.ID
		if err := os.Rename(path, archive); err != nil {
			var prior fallbackPlan
			raw, readErr := os.ReadFile(archive)
			if !errors.Is(err, os.ErrNotExist) || readErr != nil || json.Unmarshal(raw, &prior) != nil || prior != *p {
				return err
			}
		}
		if err := syncFallbackDir(filepath.Dir(path)); err != nil {
			return err
		}
		m.fallback.Phase = "COMPLETED"
		m.fallback.Completed = p
		m.fallback.Plan = nil
		r.log.Info("fallback_completed", "member", m.spec.ID, "operation", p.Pin.ID, "checkpoint", p.Pin.Checkpoint,
			"generation", p.Generation, "watermark", m.last.LocalWatermark)
		return nil
	}
	ctrl, err := r.controllerAt(m, p.Pin.Receiver.Epoch)
	if err != nil {
		return err
	}
	generation, err := ctrl.Generation()
	if err != nil {
		return err
	}
	if generation == p.Generation {
		m.fallback.Phase = "RESTORING"
		return r.startPostgres(ctx, m)
	}
	if generation != p.Pin.Receiver.Generation {
		return errors.New("локальная generation расходится с fallback")
	}
	node := r.leader()
	if node == nil {
		return errors.New("ожидание quorum перед подготовкой PGDATA")
	}
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return err
	}
	if s.Lifecycle.Pins[p.Pin.ID] != p.Pin || readinessOf(s, m.spec.ID).Origin != p.Pin.Receiver {
		return errors.New("утрачена согласованная привязка fallback")
	}
	// Повторная проверка проверяет material и непрерывный suffix до
	// перемещения работающего каталога, даже после перезапуска receiver.
	if err := ctrl.ValidateRestoreV2(ctx, p.Pin.Checkpoint, p.Pin.Receiver); err != nil {
		return err
	}
	data := r.c.memberPath(m.spec, "data")
	dir := filepath.Dir(data)
	if err := syncFallbackDir(dir); err != nil {
		return err
	}
	if err := r.stopPostgres(ctx, m); err != nil {
		return err
	}
	saved := filepath.Join(dir, "pgdata-before-"+p.Pin.ID)
	if _, err := os.Lstat(saved); errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(data, saved); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if _, err = os.Lstat(data); err == nil {
		partial, err := os.MkdirTemp(dir, "incomplete-fallback-")
		if err != nil {
			return err
		}
		if err := os.Rename(data, filepath.Join(partial, "data")); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncFallbackDir(dir); err != nil {
		return err
	}
	m.fallback.Phase = "INSTALLING"
	return r.restoreCheckpointGeneration(ctx, m, p.Pin.Checkpoint, true, p.Generation)
}

func currentDelivery(origin gcs.Origin, d gcs.RecoveryDelivery) bool {
	return d.Through != 0 && d.Target.Member == origin.Member && d.Target.Generation == origin.Generation
}
