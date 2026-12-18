package gcs

import (
	"context"
	"sort"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const LimitRecoveryDelivery TransactionOperation = "recovery-limit-delivery"

// RecoveryDelivery ограничивает выдачу MWS конкретному возвращающемуся
// участнику. История и исходы сохраняются в authoritative storage.
type RecoveryDelivery struct {
	ID       string
	Target   Origin
	Database string
	Through  uint64
	Index    uint64
}

type RecoveryCandidate struct {
	Manifest CheckpointManifest
	Donor    Origin
}

type RecoveryAssessment struct {
	Availability string
	Checkpoint   string
	Index        uint64
	Watermark    uint64
	Required     uint64
	Delivery     RecoveryDelivery
	Candidates   []RecoveryCandidate
	Pin          RecoveryPin
}

const (
	ISTAvailable          = "IST_AVAILABLE"
	TailUnavailable       = "REQUIRED_TAIL_UNAVAILABLE_CONFIRMED"
	TailUnknown           = "TAIL_AVAILABILITY_UNKNOWN"
	NoRecoveryQuorum      = "NO_QUORUM"
	LocalRecoveryMismatch = "LOCAL_STATE_MISMATCH"
)

func (s *transactionState) deliveryFor(target Origin, database string) RecoveryDelivery {
	d := s.delivery[target.Member]
	if d.Target.Member == target.Member && d.Target.Generation == target.Generation && d.Database == database {
		return d
	}
	return RecoveryDelivery{}
}

// AssessRecoveryPath использует barrier и один applied срез. Ошибка доступа
// к local state или material не превращается в согласованное ограничение.
func (s *Service) AssessRecoveryPath(ctx context.Context, database string, target Origin, watermark uint64, baseline string) (RecoveryAssessment, error) {
	return s.assessRecoveryPath(ctx, database, target, watermark, baseline, false)
}

// AssessBaselineRestore выбирает полную установку, если локальное evidence
// S1 v3 недостоверно. Прежний watermark не подтверждает применённый suffix.
func (s *Service) AssessBaselineRestore(ctx context.Context, database string, target Origin, baseline string) (RecoveryAssessment, error) {
	return s.assessRecoveryPath(ctx, database, target, 0, baseline, true)
}

func (s *Service) assessRecoveryPath(ctx context.Context, database string, target Origin, watermark uint64, baseline string, repair bool) (RecoveryAssessment, error) {
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return RecoveryAssessment{Availability: TailUnknown}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.path.storage", nil)
	}
	if st := s.Status(); st.State == "halted" {
		return RecoveryAssessment{Availability: TailUnknown}, foundation.Wrap(st.ErrorClass, "gcs.recovery.path.halted", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		availability := TailUnknown
		if foundation.Classify(err) == foundation.QuorumUnavailable {
			availability = NoRecoveryQuorum
		}
		return RecoveryAssessment{Availability: availability}, err
	}
	return call(s, ctx, false, func(l *loop) (RecoveryAssessment, error) {
		t := l.transactions
		id := l.membership.identity(s.config.Identity)
		a := RecoveryAssessment{Index: l.applied, Watermark: watermark, Required: t.floor, Availability: TailUnknown}
		if !validName(database) || !recoveryOrigin(id, target) || t.readiness[target.Member].Origin != target || watermark > t.sequence {
			a.Availability = LocalRecoveryMismatch
			return a, nil
		}
		checkTail := func(checkpoint string) error {
			view := RecoveryView{Target: t.readiness[target.Member], Released: t.floor}
			if t.checkpoints[checkpoint].Manifest.Version != 3 {
				_, err := t.recoveryDecisions(id, view, database, target.Member, checkpoint, false)
				return err
			}
			cursor, err := t.recoveryCursor(id, view, database, target.Member, checkpoint, false)
			if err != nil {
				return err
			}
			return cursor.ValidateDecisions(ctx, cursor.Base+1, cursor.End(), func(RecoveryDecision) error { return nil })
		}
		a.Delivery = t.deliveryFor(target, database)
		if repair && (t.checkpoints[baseline].Manifest.Version != 3 || t.readiness[target.Member].Ready) {
			a.Availability = LocalRecoveryMismatch
			return a, nil
		}
		if !repair && a.Delivery.Through == 0 {
			err := checkTail(baseline)
			if err == nil {
				a.Availability = ISTAvailable
			}
			return a, err
		}
		// Ограничение открывается только для позиции за подтверждённым
		// watermark, иначе его нельзя интерпретировать как утрату IST tail.
		if !repair && watermark >= a.Delivery.Through {
			return a, nil
		}
		a.Availability = TailUnavailable
		a.Checkpoint = "CHECKPOINT_UNAVAILABLE"
		a.Pin = t.certifiedPin(target.Member)
		for key, cert := range t.checkpoints {
			m := cert.Manifest
			if cert.CertifiedIndex == 0 || cert.AvailableIndex == 0 || cert.RetiredIndex != 0 || m.Database != database ||
				m.Position < max(t.materialFloor, a.Delivery.Through) || m.Position > t.floor || a.Pin.Certified && a.Pin.Checkpoint != key {
				continue
			}
			if err := checkTail(key); err != nil {
				continue
			}
			for _, voter := range l.membership.Voters {
				origin := t.readiness[voter].Origin
				if voter != target.Member && validOrigin(id, origin) && t.eligible(origin) && !t.draining(voter) &&
					cert.HasCopy(origin) && (!a.Pin.Certified || a.Pin.Donor == origin || m.Version == 3) {
					a.Candidates = append(a.Candidates, RecoveryCandidate{Manifest: m, Donor: origin})
				}
			}
		}
		sort.Slice(a.Candidates, func(i, j int) bool {
			x, y := a.Candidates[i], a.Candidates[j]
			if x.Manifest.Position != y.Manifest.Position {
				return x.Manifest.Position > y.Manifest.Position
			}
			if x.Manifest.ID != y.Manifest.ID {
				return x.Manifest.ID < y.Manifest.ID
			}
			return x.Donor.Member < y.Donor.Member
		})
		if len(a.Candidates) != 0 {
			a.Checkpoint = "CHECKPOINT_AVAILABLE"
		}
		return a, nil
	})
}

func (s *transactionState) limitDelivery(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	l := q.Lifecycle
	target := l.Receiver
	if !id.DynamicMembership || !s.eligible(q.Origin) || q.Origin.Member == target.Member ||
		!validOrigin(id, target) || s.readiness[target.Member].Origin != target ||
		!validName(l.Database) || l.Through == 0 || l.Through > s.floor ||
		l.Through <= s.readiness[target.Member].Watermark || s.dependencies(target.Member) ||
		s.draining(target.Member) || !s.quiescent() {
		return TransactionOutcome{}, "invalid_recovery_delivery", false
	}
	if s.deliveryBlocks(target.Member) || s.lifecycleUsed(l.ID) || s.historyBytes >= developmentHistoryBudget-maintenanceReserve {
		return TransactionOutcome{}, "recovery_delivery_capacity_or_reuse", false
	}
	s.delivery[target.Member] = RecoveryDelivery{l.ID, target, l.Database, l.Through, index}
	ready := s.readiness[target.Member]
	ready.Ready = false
	s.readiness[target.Member] = ready
	s.usedLifecycle[l.ID] = true
	return TransactionOutcome{}, "", true
}

func deliveryUnavailable() error {
	return foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.delivery_boundary", nil)
}

func (s *transactionState) deliveryBlocks(target protocol.MemberID) bool {
	d := s.delivery[target]
	return d.Through != 0 && d.Target.Generation == s.readiness[target].Origin.Generation
}
