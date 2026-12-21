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
	var retention gcs.RetentionAssessment
	if p.r.c.Dynamic {
		retention, err = leader.InspectRetention(ctx)
	} else {
		// Static membership не поддерживает dynamic retention transition.
		// Используем существующее applied assessment; последующая RSM
		// проверка сравнивает точный archive digest и оба READY proof.
		retention, err = leader.LocalRetentionAssessment(ctx)
	}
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

func (r *cluster) stopAuthority(m *memberRuntime, node *gcs.Service, origin gcs.Origin) gcs.StopAuthority {
	return gcs.StopAuthority{Incarnation: r.runtimeIncarnation, Runtime: node.OperationalRuntime(origin), Postmaster: m.start.UnixMicro()}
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
	if req.Action == "stop-status" {
		return node.InspectStopOperation(ctx, req.Operation)
	}
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	if req.Action == "maintenance" {
		return s.Lifecycle, nil
	}
	// Отказ при согласованном pin/lease не зависит от того, успел ли
	// восстанавливаемый участник ответить на live health request.
	if req.Action == "can-stop" && s.Lifecycle.Maintenance != nil {
		return map[string]any{"allowed": false, "reason": "maintenance_occupied"}, nil
	}
	if (req.Action == "drain" || req.Action == "can-stop") && s.Lifecycle.Maintenance == nil && len(s.Lifecycle.Pins) != 0 {
		if req.Action == "can-stop" {
			return map[string]any{"allowed": false, "reason": "recovery_dependency"}, nil
		}
		return nil, errors.New("recovery_dependency")
	}
	// Peer health может потребовать mutex того же участника. Получаем
	// независимые свидетельства до локальной блокировки, затем повторно
	// проверяем authoritative state и актуальную локальную identity.
	var health []gcs.Readiness
	var healthErr error
	if req.Action != "stop-cancel" && (s.Lifecycle.Maintenance == nil || s.Lifecycle.Maintenance.Target.Member == m.spec.ID) {
		// Worker может кратко удерживать локальный mutex на peer. Повтор
		// получает новые evidence в пределах прежнего operation deadline.
		for attempt := 0; attempt < 8; attempt++ {
			health, healthErr = r.peer.survivorHealth(ctx, m.spec.ID)
			if healthErr == nil || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err = node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	current := readinessOf(s, m.spec.ID)
	lease := s.Lifecycle.Maintenance
	l := &gcs.LifecycleRequest{ID: req.Operation, Stop: r.stopAuthority(m, node, current.Origin)}
	// Actual postmaster проверяется перед каждой управляющей операцией.
	if m.db != nil {
		var start time.Time
		if err := m.db.QueryRowContext(ctx, "SELECT pg_catalog.pg_postmaster_start_time()").Scan(&start); err != nil || !start.Equal(m.start) {
			return nil, errors.New("stale_stop_authority: postmaster identity не подтверждена")
		}
	}
	var op gcs.TransactionOperation
	switch req.Action {
	case "can-stop":
		if m.db == nil || m.last.Phase != recovery.Ready || m.last.Local != current.Origin || m.last.LocalWatermark != s.RequiredWatermark {
			return map[string]any{"allowed": false, "reason": "SURVIVOR_NOT_READY"}, nil
		}
		if healthErr != nil {
			return map[string]any{"allowed": false, "reason": "SURVIVOR_NOT_READY"}, nil
		}
		reason, err := node.AssessStop(ctx, current.Origin, health)
		if err != nil {
			return nil, err
		}
		return map[string]any{"allowed": reason == "", "reason": reason}, nil
	case "drain":
		if lease != nil {
			if lease.ID == req.Operation && lease.Target == current.Origin && lease.Stop == l.Stop {
				return s.Lifecycle, nil
			}
			return nil, errors.New("maintenance_occupied: уже действует другая операция")
		}
		op = gcs.MaintainDrain
	case "stop-check", "stop-execute", "stop-cancel":
		if lease != nil && lease.RestartClose {
			return nil, errors.New("managed_recovery_active")
		}
		if lease == nil || lease.ID != req.Operation || lease.Target != current.Origin {
			return nil, errors.New("stale_maintenance")
		}
		if req.Action == "stop-cancel" && lease.Phase == "STOP_EXECUTING" {
			return nil, errors.New("stop_already_executing")
		}
		if req.Action == "stop-cancel" && lease.Stop == (gcs.StopAuthority{}) {
			l.Stop = gcs.StopAuthority{} // Совместимость с незавершённым legacy drain.
		} else if lease.Stop != l.Stop {
			// Повтор после фактического завершения PostgreSQL допустим только
			// в том же runtime и с точным согласованным execution binding.
			if req.Action == "stop-execute" && lease.Phase == "STOP_EXECUTING" && m.pgStopped.Load() && lease.Stop.Incarnation == r.runtimeIncarnation && lease.Stop.Runtime == l.Stop.Runtime {
				l.Stop = lease.Stop
				if healthErr != nil {
					return nil, healthErr
				}
				l.Health = health
				_, err = node.Transact(ctx, gcs.CommandID("maintenance-"+rand.Text()), gcs.TransactionRequest{Operation: gcs.MaintainExecute, Origin: current.Origin, Lifecycle: l})
				if err != nil {
					return nil, err
				}
				latest, err := node.InspectLifecycle(ctx)
				if err != nil {
					return nil, err
				}
				if latest.Lifecycle.Maintenance == nil || *latest.Lifecycle.Maintenance != *lease {
					return nil, errors.New("stale_stop_authority")
				}
				return latest.Lifecycle, nil
			}
			return nil, errors.New("stale_stop_authority")
		}
		switch req.Action {
		case "stop-check":
			op = gcs.MaintainAuthorize
		case "stop-execute":
			op = gcs.MaintainExecute
		case "stop-cancel":
			op = gcs.MaintainCancel
		}
	}
	if op != gcs.MaintainCancel {
		if m.db == nil || m.last.Phase != recovery.Ready || m.last.Local != current.Origin || m.last.LocalWatermark != s.RequiredWatermark || m.db.PingContext(ctx) != nil {
			return nil, errors.New("insufficient_healthy_participants: локальный PostgreSQL не READY")
		}
		if m.probe != nil && m.probe.AtomicAUTO && l.Stop.Runtime == 0 {
			return nil, errors.New("stale_stop_authority")
		}
		if healthErr != nil {
			return nil, healthErr
		}
		l.Health = health
	}
	_, err = node.Transact(ctx, gcs.CommandID("maintenance-"+rand.Text()), gcs.TransactionRequest{Operation: op, Origin: current.Origin, Lifecycle: l})
	if err != nil {
		return nil, err
	}
	s, err = node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	if req.Action == "stop-execute" {
		current := s.Lifecycle.Maintenance
		if current == nil || current.ID != req.Operation || current.Phase != "STOP_EXECUTING" || current.Stop != l.Stop {
			return nil, errors.New("stale_stop_authority")
		}
		// После agreed execution boundary отмена запрещена. Остановка PG
		// выполняется локально даже при потере ответа управляющему клиенту.
		wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer cancel()
		if err := r.stopPostgres(wait, m); err != nil {
			return nil, err
		}
	}
	return s.Lifecycle, nil
}

// Освобождение reservation возможно после нового runtime, applicable READY
// и exact closure. Для executing lease также нужен другой postmaster.
func (r *cluster) finishStop(ctx context.Context, m *memberRuntime, node *gcs.Service, s gcs.AdmissionStatus) {
	lease := s.Lifecycle.Maintenance
	if lease == nil || lease.Target.Member != m.spec.ID || lease.Stop == (gcs.StopAuthority{}) || lease.Stop.Incarnation == r.runtimeIncarnation {
		return
	}
	if m.last.Phase != recovery.Ready || !m.last.AgreedReady || m.last.LocalWatermark != s.RequiredWatermark {
		return
	}
	origin := m.probe.Origin
	authority := r.stopAuthority(m, node, origin)
	if lease.Phase == "STOP_EXECUTING" && lease.Stop.Postmaster == authority.Postmaster {
		return
	}
	if m.probe.AtomicAUTO && authority.Runtime == 0 {
		return
	}
	_, err := node.Transact(ctx, gcs.CommandID("maintenance-return-"+rand.Text()), gcs.TransactionRequest{
		Operation: gcs.MaintainComplete, Origin: origin, Lifecycle: &gcs.LifecycleRequest{ID: lease.ID, Stop: authority},
	})
	if err != nil {
		r.log.Debug("stop_completion", "member", m.spec.ID, "operation", lease.ID, "error", err)
	}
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
