package gcs

import (
	"mmdb/src/observability"
	"time"
)

// Observation содержит только локально применённое состояние.
type Observation struct {
	ImmutablePending                                                  int
	At                                                                time.Time
	Raft                                                              Status
	Snapshot, Frontier, Release, ArchiveThrough, MaterialFloor        uint64
	PendingDecisions, Voters, SlotsUsed, SlotsCapacity, Pins          int
	ExecutionUsed, ExecutionCapacity, RevokedUnclosed                 int
	Finalizer, Maintenance, Draining, Stop, Replacement, RestartClose bool
}

func (s *Service) Observation() *Observation {
	return s.observation.Load()
}

func (l *loop) observe(status *Status) {
	s := l.service
	if s.metrics == nil {
		return
	}
	old := s.observation.Load()
	if old != nil {
		if old.Raft.Leader != status.Leader {
			s.metrics.Add(observability.LeaderChanges, "", 1)
		}
		if old.Raft.Role != status.Role && status.Role == "StateCandidate" {
			s.metrics.Add(observability.Elections, "", 1)
		}
	}
	if old != nil && old.Raft == *status && old.Snapshot == l.snapshotIndex &&
		old.At.Add(time.Second).After(time.Now()) {
		return
	}
	t := l.transactions
	limit, _ := transactionLimits(l.membership.identity(s.config.Identity))
	value := &Observation{At: time.Now(), Raft: *status, Snapshot: l.snapshotIndex,
		Frontier: t.sequence, Release: t.floor, MaterialFloor: t.materialFloor,
		ArchiveThrough: t.activeArchive.Manifest.Through, Pins: len(t.pins),
		SlotsUsed: len(t.records), SlotsCapacity: limit, Finalizer: t.active != "",
		Replacement:       l.membership.Learner != 0 || l.membership.Operation.Authorization != 0,
		ExecutionCapacity: executionDomains}
	for _, id := range l.membership.Voters {
		if id != 0 {
			value.Voters++
		}
	}
	for _, id := range t.pending {
		if id != "" {
			value.PendingDecisions++
		}
	}
	if !t.variantB && t.active != "" && t.sequence > t.floor {
		value.PendingDecisions = 1
	}
	for _, id := range append(t.pending[:len(t.pending):len(t.pending)], t.active) {
		if id != "" {
			if r, ok := t.records[id]; ok && r.Decision == Commit && !r.Released {
				value.ImmutablePending++
			}
		}
	}
	for _, slot := range t.executionPermissions[s.config.Member] {
		if slot.Number != 0 && slot.Closed == 0 {
			value.ExecutionUsed++
			if slot.Revoked != 0 {
				value.RevokedUnclosed++
			}
		}
	}
	if m := t.maintenance; m != nil {
		value.Maintenance = true
		value.Draining = t.draining(s.config.Member)
		value.Stop = m.Stop != (StopAuthority{})
		value.RestartClose = m.RestartClose
	}
	s.observation.Store(value)
}

func appliedReady(m *machine) bool {
	v := m.transactions.readiness[m.identity.Member]
	return v.Ready && v.Watermark == m.transactions.floor
}

// Состояние ограничено одним активным slot Variant A. После snapshot
// отсчёт начинается только с новой наблюдаемой границы.
type slotTiming struct {
	grant, decision, second time.Time
	first                   bool
}

func (t *slotTiming) observe(metrics *observability.Recorder, s *transactionState, oldGrant, oldFloor uint64, id Identity) {
	if s.variantB {
		return
	}
	row := s.records[s.active]
	if oldGrant != row.Grant.Index {
		now := time.Now()
		if !t.grant.IsZero() {
			metrics.Observe("grant_to_slot_exit", now.Sub(t.grant))
		}
		if !t.second.IsZero() && s.floor > oldFloor {
			metrics.Observe("second_receipt_to_release", now.Sub(t.second))
		}
		*t = slotTiming{}
		if row.Grant.Index != 0 {
			t.grant = now
		}
	}
	if t.grant.IsZero() || row.Decision != Commit || !t.second.IsZero() {
		return
	}
	if t.decision.IsZero() {
		t.decision = time.Now()
	}
	count := s.receiptCount(id, row)
	if count > 0 && !t.first {
		t.first = true
		metrics.Observe("decision_to_first_receipt", time.Since(t.decision))
	}
	if count >= 2 {
		t.second = time.Now()
		metrics.Observe("decision_to_second_receipt", t.second.Sub(t.decision))
	}
}

// Учитываем только интервалы, обе границы которых применены здесь.
// Не переносим локальные часы через установку snapshot.
type domainTiming struct {
	allocated, released, closed time.Time
}

func (d *domainTiming) observe(r *observability.Recorder, prior, slot executionSlot, release uint64) {
	if prior == slot && release == 0 {
		return
	}
	now := time.Now()
	if slot.Number != prior.Number {
		if slot.Number != 0 && !d.closed.IsZero() {
			r.Observe("domain_reuse", now.Sub(d.closed))
		}
		*d = domainTiming{}
		if slot.Number != 0 {
			d.allocated = now
		}
	}
	if release != 0 && slot.Number == release && prior.Closed == 0 {
		d.released = now
	}
	if slot.Closed != 0 && prior.Closed == 0 {
		if !d.allocated.IsZero() {
			r.Observe("domain_hold", now.Sub(d.allocated))
		}
		if !d.released.IsZero() {
			r.Observe("release_to_closure", now.Sub(d.released))
		}
		d.closed = now
	}
}
