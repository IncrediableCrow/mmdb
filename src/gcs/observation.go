package gcs

import (
	"mmdb/src/observability"
	"time"
)

// Observation содержит только локально применённое состояние.
type Observation struct {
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
