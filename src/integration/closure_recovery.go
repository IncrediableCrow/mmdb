package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
)

type closureRecoveryReport struct {
	gcs.ClosureRecoveryStatus
	State              string
	SafeToRecover      bool
	RestartRequired    bool
	PostgresStopped    bool
	QuorumAvailable    bool
	HealthySurvivors   int
	LocalWatermark     uint64
	ClientActive       bool
	ExactRetryEvidence bool
	ApplicableReady    bool
	Origin             gcs.Origin
}

// Управляющий запрос никогда не создаёт closure. После согласованного
// исключительного окна обычный stopPG и существующий restart-close
// выполняют свои независимые проверки.
func (r *cluster) closureRecovery(ctx context.Context, m *memberRuntime, req Request) (any, error) {
	if r.peer == nil || !r.executionTrial {
		return nil, errors.New("unsupported_recovery_profile")
	}
	node := r.leader()
	if node == nil {
		return nil, errors.New("quorum_unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()
	health, healthErr := r.peer.survivorHealth(ctx, m.spec.ID)
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return nil, err
	}
	origin := readinessOf(s, m.spec.ID).Origin
	authority := r.stopAuthority(m, node, origin)
	assessment, err := node.AssessClosureRecovery(ctx, origin, authority, health)
	if err != nil {
		return nil, err
	}
	ready := readinessOf(s, m.spec.ID)
	out := closureRecoveryReport{ClosureRecoveryStatus: assessment, State: "NONE", QuorumAvailable: true, HealthySurvivors: len(health), PostgresStopped: m.pgStopped.Load(), LocalWatermark: m.last.LocalWatermark, ClientActive: m.probe != nil && (m.probe.ClientActive() || m.probe.ExecutionActive()), Origin: origin,
		ApplicableReady: ready.Ready && ready.Watermark == assessment.Release && m.last.Phase == recovery.Ready && m.last.AgreedReady && m.last.Local == origin && m.last.LocalWatermark == assessment.Release && m.db != nil && authority.Runtime != 0}
	if len(out.Allocations) > 0 {
		out.State = "ACTION_REQUIRED"
		out.RestartRequired = true
	}
	if lease := out.Lease; lease != nil && lease.RestartClose && lease.Target.Member == m.spec.ID {
		out.State = "RECOVERING"
		if lease.Target == origin && lease.Stop.Incarnation == r.runtimeIncarnation && lease.Stop.Runtime == authority.Runtime &&
			(out.PostgresStopped || lease.Stop == authority) && healthErr == nil && len(health) == 2 {
			// Повтор stop-execute сверяет тот же lease в RSM.
			out.SafeToRecover = true
			if out.PostgresStopped {
				out.State = "POSTGRES_STOPPED"
			}
		}
		if req.Action != "recovery-repair" || !out.SafeToRecover {
			return out, nil
		}
		if !out.PostgresStopped && lease.Stop != authority {
			return nil, errors.New("stale_stop_authority")
		}
		_, err = node.Transact(ctx, gcs.CommandID("maintenance-"+rand.Text()), gcs.TransactionRequest{Operation: gcs.MaintainExecute, Origin: origin, Lifecycle: &gcs.LifecycleRequest{ID: lease.ID, Stop: lease.Stop, Health: health}})
		if err != nil {
			return nil, err
		}
	} else {
		if len(out.Allocations) == 0 {
			return out, nil
		}
		if healthErr != nil || m.db == nil || m.last.Phase != recovery.Ready || m.last.Local != origin || m.last.LocalWatermark != s.RequiredWatermark || m.probe == nil || out.ClientActive {
			out.Reason = "local_or_survivor_not_ready"
			return out, nil
		}
		for _, allocation := range out.Allocations {
			if m.probe.HasExecutionClosureEvidence(allocation.Token) {
				out.ExactRetryEvidence = true
				out.Reason = "exact_retry_pending"
				out.State = "RETRY_PENDING"
				out.RestartRequired = false
				return out, nil
			}
		}
		var start time.Time
		if err = m.db.QueryRowContext(ctx, "SELECT pg_catalog.pg_postmaster_start_time()").Scan(&start); err != nil || !start.Equal(m.start) {
			return nil, errors.New("stale_stop_authority")
		}
		out.SafeToRecover = out.Reason == ""
		if req.Action != "recovery-repair" || !out.SafeToRecover {
			return out, nil
		}
		var allocations [2]uint64
		for _, a := range out.Allocations {
			allocations[a.Token.Domain-1] = a.Token.Allocation
		}
		id := "restart-close-" + rand.Text()
		_, err = node.Transact(ctx, gcs.CommandID("maintenance-"+rand.Text()), gcs.TransactionRequest{Operation: gcs.MaintainRestartClose, Origin: origin, Lifecycle: &gcs.LifecycleRequest{ID: id, Stop: authority, Health: health, RecoveryAllocations: allocations}})
		if err != nil {
			return nil, err
		}
		latest, err := node.InspectLifecycle(ctx)
		if err != nil {
			return nil, err
		}
		if latest.Lifecycle.Maintenance == nil || latest.Lifecycle.Maintenance.ID != id || latest.Lifecycle.Maintenance.Stop != authority {
			return nil, errors.New("stale_stop_authority")
		}
		out.Lease = latest.Lifecycle.Maintenance
	}
	if !m.pgStopped.Load() {
		wait, stop := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer stop()
		if err := r.stopPostgres(wait, m); err != nil {
			return nil, err
		}
	}
	out.State = "POSTGRES_STOPPED"
	out.PostgresStopped = true
	out.RestartRequired = true
	return out, nil
}
