package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
)

func readinessOf(s gcs.AdmissionStatus, id protocol.MemberID) gcs.Readiness {
	for _, ready := range s.CurrentReadiness {
		if ready.Origin.Member == id {
			return ready
		}
	}
	if s.LearnerRecovery.Origin.Member == id {
		return s.LearnerRecovery
	}
	return gcs.Readiness{}
}

func (p *peerNetwork) serveHealth(w http.ResponseWriter, req *http.Request) {
	if _, ok := p.authenticate(req); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	ready, err := p.localHealth(req.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	_ = json.NewEncoder(w).Encode(ready)
}

func (p *peerNetwork) localHealth(ctx context.Context) (gcs.Readiness, error) {
	if !p.self.mu.TryLock() {
		return gcs.Readiness{}, errors.New("участник занят")
	}
	defer p.self.mu.Unlock()
	m := p.self
	leader := p.r.leader()
	if m.db == nil || m.last.Phase != recovery.Ready || leader == nil || m.db.PingContext(ctx) != nil {
		return gcs.Readiness{}, errors.New("участник недоступен")
	}
	s, err := leader.InspectAdmission(ctx)
	ready := readinessOf(s, m.spec.ID)
	if err != nil || !ready.Ready || ready.Origin != m.last.Local ||
		ready.Watermark != m.last.LocalWatermark || ready.Watermark != s.RequiredWatermark {
		return gcs.Readiness{}, errors.New("readiness не подтверждена")
	}
	retention, err := leader.InspectRetention(ctx)
	if err != nil {
		return gcs.Readiness{}, err
	}
	if digest := retention.ActiveArchiveDigest; digest != "" {
		if retention.ActiveArchiveVersion == 2 {
			if err := p.verifyDeltaMaterial(retention, digest); err != nil {
				return gcs.Readiness{}, err
			}
			ready.ArchiveDigest = digest
			return ready, nil
		}
		pub, err := leader.InspectArchivePublication(ctx, digest)
		if err != nil || pub.Manifest.Digest != digest || pub.PublishedIndex == 0 {
			return gcs.Readiness{}, errors.New("не подтверждена согласованная archive publication")
		}
		if _, err := readOutcomeArchive(p.r.c.memberPath(m.spec, "outcome-archive"), pub.Manifest); err != nil {
			return gcs.Readiness{}, fmt.Errorf("archive dependency участника недоступна: %w", err)
		}
		ready.ArchiveDigest = digest
	}
	return ready, nil
}

func (p *peerNetwork) survivorHealth(ctx context.Context, target protocol.MemberID) ([]gcs.Readiness, error) {
	node := p.self.node.Load()
	if node == nil {
		return nil, errors.New("локальный GCS недоступен")
	}
	membership, err := node.CurrentMembership(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type healthResult struct {
		proof gcs.Readiness
		err   error
	}
	var pending []chan healthResult
	for _, id := range membership.Voters {
		if id == 0 || id == target {
			continue
		}
		done := make(chan healthResult, 1)
		pending = append(pending, done)
		go func() {
			proof, err := p.memberHealth(ctx, id)
			done <- healthResult{proof, err}
		}()
	}
	var health []gcs.Readiness
	for _, done := range pending {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case got := <-done:
			if got.err != nil {
				return nil, got.err
			}
			health = append(health, got.proof)
		}
	}
	return health, nil
}

// Каждый участник независимо подтверждает наличие архивных объектов.
func (p *peerNetwork) memberHealth(ctx context.Context, id protocol.MemberID) (gcs.Readiness, error) {
	if id == p.self.spec.ID {
		return p.localHealth(ctx)
	}
	link := p.link(id)
	if link == nil {
		return gcs.Readiness{}, errors.New("отсутствует endpoint согласованного участника")
	}
	res, err := p.request(ctx, link, "/v1/health", nil)
	if err != nil {
		return gcs.Readiness{}, errors.New("не удалось подтвердить состояние оставшихся участников")
	}
	defer res.Body.Close()
	var proof gcs.Readiness
	if err := json.NewDecoder(io.LimitReader(res.Body, 2048)).Decode(&proof); res.StatusCode != http.StatusOK || err != nil || proof.Origin.Member != id {
		return gcs.Readiness{}, errors.New("оставшийся участник не подтвердил readiness")
	}
	return proof, nil
}

func (r *cluster) maintenance(ctx context.Context, m *memberRuntime, req Request) (any, error) {
	if r.peer == nil {
		return nil, errors.New("maintenance требует независимого профиля")
	}
	node := r.leader()
	if node == nil {
		return nil, errors.New("нет лидера GCS")
	}
	ctx, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	if req.Action == "maintenance" {
		return s.Lifecycle, nil
	}
	current := readinessOf(s, m.spec.ID)
	lease := s.Lifecycle.Maintenance
	l := &gcs.LifecycleRequest{ID: req.Operation}
	var op gcs.TransactionOperation
	switch req.Action {
	case "drain":
		if lease != nil {
			if lease.ID == req.Operation && lease.Target == current.Origin {
				return s.Lifecycle, nil
			}
			return nil, errors.New("maintenance_occupied: уже действует другая операция")
		}
		for _, pin := range s.Lifecycle.Pins {
			if pin.Donor.Member == m.spec.ID || pin.Receiver.Member == m.spec.ID {
				return nil, errors.New("recovery_dependency: участник связан активным pin")
			}
		}
		op = gcs.MaintainDrain
	case "stop-check", "stop-execute":
		if lease == nil || lease.ID != req.Operation || lease.Target != current.Origin {
			return nil, errors.New("устаревший maintenance lease")
		}
		if s.Active != "" || len(s.Pending) != 0 {
			return nil, errors.New("operation_pending: ещё действует выданный grant")
		}
		if req.Action == "stop-execute" && lease.Phase != "STOP_ALLOWED" {
			return nil, errors.New("отсутствует STOP_ALLOWED")
		}
		op = gcs.MaintainAuthorize
	case "stop-cancel":
		op = gcs.MaintainCancel
	}
	if op != gcs.MaintainCancel {
		if m.db == nil || m.last.Phase != recovery.Ready || m.db.PingContext(ctx) != nil {
			return nil, errors.New("локальный PostgreSQL не READY")
		}
		l.Health, err = r.peer.survivorHealth(ctx, m.spec.ID)
		if err != nil {
			return nil, err
		}
	}
	_, err = node.Transact(ctx, gcs.CommandID("maintenance-"+rand.Text()), gcs.TransactionRequest{
		Operation: op, Origin: current.Origin, Lifecycle: l,
	})
	if err != nil {
		return nil, err
	}
	s, err = node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	if req.Action == "stop-execute" {
		current := s.Lifecycle.Maintenance
		if current == nil || current.ID != req.Operation || current.Phase != "STOP_ALLOWED" || s.Active != "" || len(s.Pending) != 0 {
			return nil, errors.New("состояние изменилось после authorization")
		}
		// Сам pg_ctl запускается в обычном ограниченном lifecycle timeout.
		wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer cancel()
		if err := r.stopPostgres(wait, m); err != nil {
			return nil, err
		}
	}
	return s.Lifecycle, nil
}

func (r *cluster) assessReplacement(ctx context.Context, target protocol.MemberID) (gcs.ReplacementAssessment, error) {
	if r.peer == nil {
		return gcs.ReplacementAssessment{}, errors.New("assessment требует текущего участника в независимом профиле")
	}
	node := r.leader()
	if node == nil {
		return gcs.ReplacementAssessment{}, errors.New("нет лидера GCS")
	}
	ctx, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()
	proofs, _ := r.peer.survivorHealth(ctx, target)
	return node.AssessReplacement(ctx, target, proofs)
}

func (r *cluster) finishPins(ctx context.Context, m *memberRuntime, node *gcs.Service, s gcs.AdmissionStatus) {
	if m.last.Phase != recovery.Ready && m.last.Phase != recovery.LearnerRecovered {
		return
	}
	for _, pin := range s.Lifecycle.Pins {
		if pin.Receiver.Member != m.spec.ID || pin.Receiver == m.last.Local {
			continue
		}
		_, err := node.Transact(ctx, gcs.CommandID("recovery-release-"+rand.Text()), gcs.TransactionRequest{
			Operation: gcs.ReleaseRecovery, Origin: m.last.Local, Lifecycle: &gcs.LifecycleRequest{ID: pin.ID, Checkpoint: pin.Checkpoint},
		})
		if err != nil {
			r.log.Debug("recovery_pin_release", "member", m.spec.ID, "operation", pin.ID, "error", err)
		}
	}
}
