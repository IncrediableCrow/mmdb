package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"time"

	"mmdb/src/gcs"

	"mmdb/protocol"
)

type replacementState struct {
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
	return replacementState{Membership: membership, Lease: admission.Lifecycle.Maintenance}, err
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
				continue
			}
			ctx, cancel := context.WithTimeout(p.r.ctx, p.r.c.timeout())
			p.advanceReplacement(ctx, n)
			cancel()
		}
	}
}

func (p *peerNetwork) advanceReplacement(ctx context.Context, n *gcs.Service) {
	admission, err := n.InspectAdmission(ctx)
	if err != nil || admission.Active != "" || len(admission.Pending) != 0 {
		return
	}
	lease := admission.Lifecycle.Maintenance
	if lease == nil || lease.Phase != "REPLACEMENT_AUTHORIZED" {
		return
	}
	membership, err := n.CurrentMembership(ctx)
	if err != nil {
		return
	}
	if lease.Target.Epoch == membership.Epoch {
		health, err := p.survivorHealth(ctx, lease.Target.Member)
		if err != nil {
			return
		}
		q := gcs.ReplacementRequest{ID: lease.ID, Expected: lease.Target, NewMember: lease.NewMember,
			Phase: gcs.RemoveVoter, Authorization: lease.Index, Binding: lease.Binding}
		p.proposeMembership(ctx, n, q, health)
		return
	}
	q := membership.Operation
	if q.ID != lease.ID || q.Authorization != lease.Index {
		return
	}
	switch q.Phase {
	case gcs.RemoveVoter:
		if _, err := p.survivorHealth(ctx, 0); err != nil {
			return
		}
		q.Phase = gcs.AddLearner
		p.proposeMembership(ctx, n, q, nil)
	case gcs.AddLearner:
		if err := n.EnsureLearnerSnapshot(ctx, membership.Epoch); err != nil {
			return
		}
		if admission.LearnerRecovery.EvidenceVersion == 0 || len(admission.Lifecycle.Pins) != 0 {
			return
		}
		q.Phase = gcs.Promote
		p.proposeMembership(ctx, n, q, nil)
	case gcs.Promote:
		health, err := p.survivorHealth(ctx, 0)
		if err != nil {
			return
		}
		origin := readinessOf(admission, p.self.spec.ID).Origin
		if _, err := n.Transact(ctx, gcs.CommandID("replacement-complete-"+q.ID), gcs.TransactionRequest{
			Operation: gcs.CompleteReplacement, Origin: origin,
			Lifecycle: &gcs.LifecycleRequest{ID: q.ID, NewMember: q.NewMember, ReplacementTarget: q.Expected, Health: health},
		}); err == nil {
			p.r.log.Info("replacement_completed", "operation", q.ID, "member", q.NewMember, "epoch", membership.Epoch)
		}
	}
}

func (p *peerNetwork) proposeMembership(ctx context.Context, n *gcs.Service, q gcs.ReplacementRequest, health []gcs.Readiness) {
	if err := n.ProposeReplacement(ctx, q, health); err == nil {
		p.r.log.Info("replacement_proposed", "operation", q.ID, "phase", q.Phase,
			"old_member", q.Expected.Member, "new_member", q.NewMember, "authorization", q.Authorization)
	}
}
