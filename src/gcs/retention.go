package gcs

import (
	"cmp"
	"context"
	"crypto/sha256"
	"slices"
	"strings"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// RetentionAssessment описывает проверку в applied срезе. Сам срез не
// резервирует checkpoint, копии или право удалять payload.
type RetentionAssessment struct {
	DeltaAgreement            ArchiveDeltaAgreement
	ArchiveAnchor             ArchiveAnchor
	Archive                   OutcomeArchivePublication
	Epoch                     protocol.MembershipEpoch
	Retirement                RetiredPrefix
	Operations                []RetiredPrefix
	Index                     uint64
	RetainedMWSBytes          int
	RetainedCommandRecords    int
	ActiveHistoryBytes        int
	ActiveLifecycleIdentities int
	CumulativeRegistrations   int
	ActiveArchiveDigest       string
	ActiveArchiveBytes        int
	ActiveArchiveVersion      uint32
	ActiveArchiveIndex        uint64
	ArchivedRegistrations     int
	ArchivedCommandRecords    int
	ActiveRegistrations       int
	RemainingRegistrations    int
	GlobalSequence            uint64
	Released                  uint64
	MaterialFloor             uint64
	ArchiveThrough            uint64
	PendingMWSBytes           int
	OutstandingRetries        int
	ActiveTransaction         bool
	MembershipOrMaintenance   bool
	AdmissionBudgetBytes      int
	HistoryBudgetBytes        int
	MaintenanceReserveBytes   int
	CompletionReserveBytes    int
	Candidates                []RetentionCandidate
}

type RetentionCandidate struct {
	Manifest       CheckpointManifest
	EligibleCopies []protocol.MemberID
	BaselineOwners []protocol.MemberID
	RetiredIndex   uint64
	CertifiedIndex uint64
	AvailableIndex uint64
	Blocking       []string
}

func (s *transactionState) assessRetention(id Identity, index uint64, commandCount int) RetentionAssessment {
	limit, admission := transactionLimits(id)
	a := RetentionAssessment{
		DeltaAgreement: s.deltaAgreement, ArchiveAnchor: s.archiveAnchor, Archive: s.archive, Epoch: id.Epoch, Retirement: s.retirement, Index: index, RetainedCommandRecords: commandCount,
		ActiveHistoryBytes:        s.historyBytes,
		ActiveLifecycleIdentities: len(s.usedLifecycle),
		CumulativeRegistrations:   len(s.records) + s.activeArchive.Manifest.Transactions,
		ActiveArchiveDigest:       s.activeArchive.Manifest.Digest,
		ActiveArchiveBytes:        s.activeArchive.Manifest.Size,
		ActiveArchiveVersion:      s.activeArchive.Manifest.Version,
		ActiveArchiveIndex:        s.archiveRetirementIndex,
		ArchivedRegistrations:     s.activeArchive.Manifest.Transactions,
		ArchivedCommandRecords:    s.activeArchive.Manifest.Commands,
		ActiveRegistrations:       len(s.records),
		RemainingRegistrations:    max(0, limit-len(s.records)),
		GlobalSequence:            s.sequence, AdmissionBudgetBytes: admission,
		CompletionReserveBytes: completionReserve,
		Released:               s.floor, MaterialFloor: s.materialFloor, ArchiveThrough: s.activeArchive.Manifest.Through,
		ActiveTransaction: !s.quiescent(), MembershipOrMaintenance: s.maintenance != nil || id.learner != 0,
	}
	if id.DevelopmentCapacity {
		a.HistoryBudgetBytes, a.MaintenanceReserveBytes = developmentHistoryBudget, maintenanceReserve
	}
	for _, op := range s.retirements {
		a.Operations = append(a.Operations, op)
	}
	slices.SortFunc(a.Operations, func(a, b RetiredPrefix) int { return cmp.Compare(a.Index, b.Index) })
	for _, r := range s.records {
		a.RetainedMWSBytes += len(r.Material)
		if r.Decision == Commit && !r.Released {
			a.PendingMWSBytes += len(r.Material)
		}
	}
	for _, slot := range s.atomicRetries {
		if !slot.Closed && slot.Number != 0 {
			a.OutstandingRetries++
		}
	}
	for _, cert := range s.checkpoints {
		c := RetentionCandidate{Manifest: cert.Manifest, RetiredIndex: cert.RetiredIndex,
			CertifiedIndex: cert.CertifiedIndex, AvailableIndex: cert.AvailableIndex}
		for _, member := range id.Voters {
			ready := s.readiness[member]
			origin := ready.Origin
			if validOrigin(id, origin) && s.baselines[member] == (retentionBaseline{origin, cert.Manifest.ID, cert.Manifest.Position}) {
				c.BaselineOwners = append(c.BaselineOwners, member)
			} else if validOrigin(id, origin) && ready.Watermark >= cert.Manifest.Position {
				c.Blocking = append(c.Blocking, "retention_baseline_missing")
			}
			if member != 0 && validOrigin(id, origin) && origin.Member == member &&
				s.eligible(origin) && !s.draining(member) && cert.HasCopy(origin) {
				c.EligibleCopies = append(c.EligibleCopies, member)
			}
		}
		if cert.RetiredIndex != 0 || cert.CertifiedIndex == 0 || cert.AvailableIndex == 0 || cert.Manifest.Position == 0 || cert.Manifest.Position > s.floor {
			c.Blocking = append(c.Blocking, "checkpoint_boundary")
		}
		if len(c.EligibleCopies) < 2 {
			c.Blocking = append(c.Blocking, "checkpoint_copies")
		}
		if s.maintenance != nil || id.learner != 0 {
			c.Blocking = append(c.Blocking, "membership_or_maintenance")
		}
		if !s.quiescent() {
			c.Blocking = append(c.Blocking, "active_transaction")
		}
		for _, pin := range s.pins {
			if !pin.Certified || pin.TailStart <= cert.Manifest.Position {
				c.Blocking = append(c.Blocking, "recovery_pin")
				break
			}
		}
		if !s.retentionSuffixIntact(cert.Manifest) {
			c.Blocking = append(c.Blocking, "suffix_unavailable")
		}
		a.Candidates = append(a.Candidates, c)
	}
	slices.SortFunc(a.Candidates, func(x, y RetentionCandidate) int {
		if x.Manifest.Position > y.Manifest.Position {
			return -1
		}
		if x.Manifest.Position < y.Manifest.Position {
			return 1
		}
		return strings.Compare(x.Manifest.ID, y.Manifest.ID)
	})
	return a
}

// LookupRetirement читает точный согласованный результат по operation ID.
func (s *Service) LookupRetirement(ctx context.Context, operation string) (RetiredPrefix, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return RetiredPrefix{}, err
	}
	return call(s, ctx, false, func(l *loop) (RetiredPrefix, error) {
		t := l.transactions
		for _, prior := range t.retirements {
			if prior.Operation == operation {
				return prior, nil
			}
		}
		var prior RetiredPrefix
		i := t.projectedArchive
		if i == nil {
			return prior, nil
		}
		if i.disk == nil && i.replayDisk == nil {
			for _, r := range i.retirements {
				if r.Operation == operation {
					return r, nil
				}
			}
			return prior, nil
		}
		err := i.diskView(func(v archiveIndexView) error {
			_, err := readIndexRecord(v, archiveIndexKey('o', operation), &prior)
			return err
		})
		if err != nil {
			return RetiredPrefix{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.retention.archive", err)
		}
		return prior, nil
	})
}

// InspectRetention выдаёт диагностику active state по свежему read barrier.
func (s *Service) InspectRetention(ctx context.Context) (RetentionAssessment, error) {
	if !s.config.DynamicMembership || !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return RetentionAssessment{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.retention.storage", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return RetentionAssessment{}, err
	}
	return s.LocalRetentionAssessment(ctx)
}

// LocalRetentionAssessment помогает планировать работу. Каждое решение
// retirement повторно проверяется в agreed apply.
func (s *Service) LocalRetentionAssessment(ctx context.Context) (RetentionAssessment, error) {
	return call(s, ctx, false, func(l *loop) (RetentionAssessment, error) {
		return l.transactions.assessRetention(l.membership.identity(s.config.Identity), l.applied, len(l.results)), nil
	})
}

func (s *transactionState) retentionSuffixIntact(m CheckpointManifest) bool {
	return s.retentionSuffixIntactForReplay(m, false)
}

func (s *transactionState) retentionSuffixIntactForReplay(m CheckpointManifest, replay bool) bool {
	if m.Position > s.floor || s.floor > s.sequence {
		return false
	}
	seen := make(map[uint64]bool)
	for _, r := range s.records {
		if r.Sequence <= m.Position {
			continue
		}
		if r.Sequence > s.sequence || seen[r.Sequence] || r.Key.Scope.Database != m.Database ||
			r.Released != (r.Sequence <= s.floor) {
			return false
		}
		switch r.Decision {
		case Commit:
			if !(replay && r.RetiredMaterial && r.MaterialSize != 0) && (len(r.Material) == 0 || sha256.Sum256(r.Material) != r.Fingerprint) {
				return false
			}
		case Abort:
			if len(r.Material) != 0 {
				return false
			}
		default:
			return false
		}
		seen[r.Sequence] = true
	}
	return uint64(len(seen)) == s.sequence-m.Position
}
