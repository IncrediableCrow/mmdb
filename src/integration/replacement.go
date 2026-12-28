package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"

	"mmdb/protocol"
)

type replacementState struct {
	Progress   *observability.ReplacementProgress `json:",omitempty"`
	Membership gcs.Membership
	Lease      *gcs.MaintenanceLease
}

func (r *cluster) replacementStatus(ctx context.Context) (replacementState, error) {
	n := r.leader()
	if !r.c.Dynamic || n == nil {
		return replacementState{}, errors.New("требуются dynamic membership и доступный GCS")
	}
	ctx, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()
	admission, err := n.InspectLifecycle(ctx)
	if err != nil {
		return replacementState{}, err
	}
	membership, err := n.CurrentMembership(ctx)
	result := replacementState{Membership: membership, Lease: admission.Lifecycle.Maintenance}
	if r.peer != nil {
		result.Progress = r.peer.replacement.Load()
	}
	return result, err
}

func (r *cluster) authorizeReplacement(ctx context.Context, request Request) (replacementState, error) {
	if !r.c.Dynamic || r.peer == nil {
		return replacementState{}, errors.New("replacement требует dynamic membership")
	}
	ctx, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()
	state, err := r.replacementStatus(ctx)
	if err != nil {
		return replacementState{}, err
	}
	if lease := state.Lease; lease != nil &&
		lease.ID == request.Operation && lease.Target.Member == request.Member &&
		(lease.NewMember == request.NewMember && lease.Binding == (gcs.MemberBinding{}) ||
			lease.Binding == request.Allocation && lease.Binding.Valid() && lease.AllocationAfter == request.AllocationAfter) {
		return state, nil
	}
	prior := state.Membership.Operation
	if state.Lease == nil && prior.Phase == gcs.Promote && prior.ID == request.Operation &&
		prior.Expected.Member == request.Member && prior.NewMember == request.NewMember {
		return state, nil
	}
	if slices.Contains(state.Membership.Retired, request.NewMember) {
		return replacementState{}, errors.New("retired member ID нельзя использовать повторно")
	}
	if request.Allocation == (gcs.MemberBinding{}) && !r.c.replacementPeer(request.NewMember) {
		return replacementState{}, errors.New("для нового Raft ID требуется настроенный replacement_peers endpoint")
	}
	snapshot, err := r.assessReplacement(ctx, request.Member)
	if err != nil {
		return replacementState{}, err
	}
	n := r.leader()
	if n == nil {
		return replacementState{}, errors.New("нет лидера GCS")
	}
	origin := readinessOfLocal(snapshot.Survivors, n)
	if origin.Member == 0 {
		return replacementState{}, errors.New("операцию нужно запустить с выжившего READY участника")
	}
	var legacyFloor protocol.MemberID
	if request.Allocation != (gcs.MemberBinding{}) && request.AllocationAfter == 0 {
		for _, member := range r.c.Members {
			legacyFloor = max(legacyFloor, member.ID)
		}
		for _, member := range r.c.Replacements {
			legacyFloor = max(legacyFloor, member.ID)
		}
	}
	_, err = n.Transact(ctx, gcs.CommandID("replacement-authorize-"+rand.Text()), gcs.TransactionRequest{
		Operation: gcs.AuthorizeReplacement, Origin: origin,
		Lifecycle: &gcs.LifecycleRequest{ID: request.Operation, ReplacementTarget: snapshot.Target,
			NewMember: request.NewMember, Health: snapshot.Survivors, Allocate: request.Allocation,
			AllocationAfter: request.AllocationAfter, LegacyFloor: legacyFloor},
	})
	if err != nil {
		return replacementState{}, err
	}
	if request.Allocation != (gcs.MemberBinding{}) {
		r.archiveProcessCut(r.peer.self, "membership.allocation-agreed")
	}
	return r.replacementStatus(ctx)
}

func readinessOfLocal(health []gcs.Readiness, n *gcs.Service) gcs.Origin {
	for _, proof := range health {
		if proof.Origin.Member == n.Status().Member {
			return proof.Origin
		}
	}
	return gcs.Origin{}
}

// Уже авторизованную операцию продолжает только текущий лидер.
func (p *peerNetwork) continueReplacement() {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-p.r.ctx.Done():
			return
		case <-ticker.C:
			p.archiveLeaderFixture()
			n := p.self.node.Load()
			if n == nil || n.Status().Role != "StateLeader" {
				p.replacement.Store(nil)
				continue
			}
			ctx, cancel := context.WithTimeout(p.r.ctx, p.r.c.timeout())
			p.advanceReplacement(ctx, n)
			cancel()
		}
	}
}

// Единственный автор — цикл continueReplacement. Наблюдение не участвует в авторизации.
func (p *peerNetwork) advanceReplacement(ctx context.Context, n *gcs.Service) {
	var v observability.ReplacementProgress
	prev := p.replacement.Load()
	if prev != nil {
		v = *prev
	}
	report := func(reason string, err error) {
		now := time.Now().UTC()
		v.Reason, v.Detail = reason, ""
		p.r.metrics.Add(observability.ReplacementBlocked, reason, 1)
		var e *foundation.Error
		if errors.As(err, &e) {
			v.Detail = e.Operation
		}
		if prev == nil || prev.Operation != v.Operation {
			v.Started = now
		}
		changed := prev == nil || prev.Operation != v.Operation || prev.Phase != v.Phase || prev.Index != v.Index
		if changed {
			v.Progress = now
			p.r.metrics.Add(observability.RecoveryEvents, "replacement_progress", 1)
		} else {
			p.r.metrics.Add(observability.RecoveryEvents, "replacement_retry", 1)
		}
		if changed || prev.Reason != reason || prev.Detail != v.Detail || now.Sub(v.Summary) >= 30*time.Second {
			v.Summary = now
			p.r.log.Info("replacement_progress", "operation", v.Operation, "phase", v.Phase, "index", v.Index, "epoch", v.Epoch, "next", v.Next, "reason", reason, "detail", v.Detail, "age_ms", now.Sub(v.Started).Milliseconds(), "blocked_ms", now.Sub(v.Progress).Milliseconds())
		}
		p.replacement.Store(&v)
	}
	a, err := n.InspectAdmission(ctx)
	if err != nil {
		if prev != nil {
			report("inspect_admission_failed", err)
		}
		return
	}
	l := a.Lifecycle.Maintenance
	if l == nil || l.Phase != "REPLACEMENT_AUTHORIZED" {
		p.replacement.Store(nil)
		return
	}
	v.Operation, v.Index = l.ID, l.Index
	if prev == nil || prev.Operation != l.ID {
		v.Phase = l.Phase
		v.LastConfirmed = l.Phase
	}
	v.Next = "inspect_membership"
	if a.Active != "" {
		report("active_transaction", nil)
		return
	}
	if len(a.Pending) > 0 {
		report("pending_release", nil)
		return
	}
	m, err := n.CurrentMembership(ctx)
	if err != nil {
		report("membership_read_failed", err)
		return
	}
	v.Epoch = uint64(m.Epoch)
	q := m.Operation
	propose := func(health []gcs.Readiness) {
		v.Next = string(q.Phase)
		err := n.ProposeReplacement(ctx, q, health)
		reason := "proposal_pending"
		if err != nil {
			reason = "proposal_rejected"
			if foundation.Classify(err) == foundation.UnknownCommandOutcome {
				reason = "proposal_unknown"
			}
			var e *foundation.Error
			if errors.As(err, &e) {
				switch e.Operation {
				case "gcs.replacement.active":
					reason = "pending_execution_closure"
				case "gcs.replacement.recovery_dependency":
					reason = "waiting_pin_release"
				case "gcs.replacement.postgres_proof":
					reason = "waiting_promotion"
				}
			}
		}
		report(reason, err)
	}
	if m.Epoch == l.Target.Epoch {
		v.Next = string(gcs.RemoveVoter)
		health, err := p.survivorHealth(ctx, l.Target.Member)
		if err != nil {
			report("survivor_health_failed", err)
			return
		}
		q = gcs.ReplacementRequest{ID: l.ID, Expected: l.Target, NewMember: l.NewMember, Phase: gcs.RemoveVoter, Authorization: l.Index, Binding: l.Binding}
		if l.Target.Member == p.self.spec.ID {
			v.Next = "transfer_leader"
			err := n.TransferReplacement(ctx, q, health)
			report("waiting_leader_transfer", err)
			return
		}
		propose(health)
		return
	}
	if q.ID != l.ID || q.Authorization != l.Index {
		report("membership_epoch_changed", nil)
		return
	}
	v.Phase = string(q.Phase)
	v.LastConfirmed = v.Phase
	switch q.Phase {
	case gcs.RemoveVoter:
		v.Next = string(gcs.AddLearner)
		if _, err := p.survivorHealth(ctx, 0); err != nil {
			report("survivor_health_failed", err)
			return
		}
		q.Phase = gcs.AddLearner
		propose(nil)
	case gcs.AddLearner:
		v.Next = "snapshot"
		if err := n.EnsureLearnerSnapshot(ctx, m.Epoch); err != nil {
			report("waiting_snapshot", err)
			return
		}
		v.Next = string(gcs.Promote)
		if a.LearnerRecovery.EvidenceVersion == 0 {
			report("waiting_recovery_evidence", nil)
			return
		}
		if len(a.Lifecycle.Pins) != 0 {
			report("waiting_pin_release", nil)
			return
		}
		q.Phase = gcs.Promote
		propose(nil)
	case gcs.Promote:
		v.Next = "complete"
		health, err := p.survivorHealth(ctx, 0)
		if err != nil {
			report("survivor_health_failed", err)
			return
		}
		origin := readinessOf(a, p.self.spec.ID).Origin
		_, err = n.Transact(ctx, gcs.CommandID("replacement-complete-"+q.ID), gcs.TransactionRequest{Operation: gcs.CompleteReplacement, Origin: origin, Lifecycle: &gcs.LifecycleRequest{ID: q.ID, NewMember: q.NewMember, ReplacementTarget: q.Expected, Health: health}})
		if err != nil {
			report("waiting_completion", err)
			return
		}
		p.replacement.Store(nil)
		p.r.log.Info("replacement_completed", "operation", q.ID, "member", q.NewMember, "epoch", m.Epoch)
	default:
		report("lease_phase_changed", nil)
	}
}
