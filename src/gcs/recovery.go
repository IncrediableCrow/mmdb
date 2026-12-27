package gcs

import (
	"context"
	"math"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// RecoveryView связывает непрерывную последовательность решений, текущую
// регистрацию и границу RELEASE с одной applied позицией GCS.
type RecoveryView struct {
	Learner             bool
	ReplacementSurvivor bool
	StopRecovery        bool
	StopTargetRecovery  bool
	Index, Term         uint64
	Released            uint64
	Base                uint64
	Target              Readiness
	Members             [3]protocol.MemberID
	Active              TransactionOutcome
	Decisions           []RecoveryDecision
	// BaselineHistory содержит только authoritative metadata, без MWS.
	BaselineHistory []RecoveryDecision
	cursor          *recoveryCursor
}

// ReadRecoveryView читает согласованную историю одной базы. Общая sequence
// нескольких баз потребует отдельного контракта префиксов.
func (s *Service) ReadRecoveryView(ctx context.Context, cluster protocol.ClusterID, database string, target protocol.MemberID, epoch protocol.MembershipEpoch) (RecoveryView, error) {
	return s.readRecoveryView(ctx, cluster, database, target, epoch, "", false, false)
}

// ReadCheckpointPosition отдаёт только bindings и fingerprints согласованного prefix.
func (s *Service) ReadCheckpointPosition(ctx context.Context, cluster protocol.ClusterID, database string, target protocol.MemberID, epoch protocol.MembershipEpoch) (RecoveryView, error) {
	return s.readRecoveryView(ctx, cluster, database, target, epoch, "", true, false)
}

// ReadRecoverySuffix предоставляет MWS только для позиций после certified boundary.
func (s *Service) ReadRecoverySuffix(ctx context.Context, cluster protocol.ClusterID, database string, target protocol.MemberID, epoch protocol.MembershipEpoch, checkpoint string) (RecoveryView, error) {
	if checkpoint == "" {
		return RecoveryView{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.checkpoint.empty", nil)
	}
	return s.readRecoveryView(ctx, cluster, database, target, epoch, checkpoint, false, false)
}

func (s *Service) readRecoveryView(ctx context.Context, cluster protocol.ClusterID, database string, target protocol.MemberID, epoch protocol.MembershipEpoch, checkpoint string, metadataOnly, cursor bool) (RecoveryView, error) {
	if cluster != s.config.Cluster || !validName(database) ||
		!s.config.DynamicMembership && (!member(s.config.Identity, target) || epoch != s.config.Epoch) {
		return RecoveryView{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.recovery.view.scope", nil)
	}
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return RecoveryView{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.view.storage", nil)
	}
	if st := s.Status(); st.State == "halted" {
		return RecoveryView{}, foundation.Wrap(st.ErrorClass, "gcs.recovery.view.halted", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return RecoveryView{}, err
	}
	return call(s, ctx, false, func(l *loop) (RecoveryView, error) {
		if l.membership.Epoch != epoch || !l.membership.has(target) {
			return RecoveryView{}, foundation.Wrap(foundation.StaleState, "gcs.recovery.membership", nil)
		}
		t := l.transactions
		limit := uint64(1)
		if t.variantB {
			limit = pendingLimit
		}
		if t.floor > t.sequence || t.sequence-t.floor > limit {
			return RecoveryView{}, foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.prefix", nil)
		}
		term, err := l.storage.Term(l.applied)
		if err != nil || term == 0 {
			return RecoveryView{}, foundation.Wrap(foundation.StorageFailure, "gcs.recovery.view.term", err)
		}
		view := RecoveryView{Index: l.applied, Term: term, Released: t.floor, Target: t.readiness[target],
			StopRecovery:       t.maintenance != nil && t.maintenance.Stop != (StopAuthority{}) && l.membership.voter(target),
			StopTargetRecovery: t.stopRecovery(target),
			Members:            l.membership.Voters, Learner: l.membership.Learner == target,
			ReplacementSurvivor: t.maintenance != nil && t.maintenance.Phase == "REPLACEMENT_AUTHORIZED" &&
				l.membership.voter(target) && !t.draining(target)}
		identity := l.membership.identity(s.config.Identity)
		if cursor {
			result, err := t.recoveryCursor(identity, view, database, target, checkpoint, metadataOnly)
			if err == nil {
				result.cursor.observe = s.config.RecoveryCursorObserver
				observeP123Suffix(s.config.Logger, t, uint64(target), result, checkpoint)
			}
			return result, err
		}
		return t.recoveryDecisions(identity, view, database, target, checkpoint, metadataOnly)
	})
}

func (t *transactionState) recoveryDecisions(identity Identity, v RecoveryView, database string, target protocol.MemberID, checkpoint string, metadataOnly bool) (RecoveryView, error) {
	base, end, err := t.recoveryBounds(v, database, target, checkpoint, metadataOnly)
	if err != nil {
		return RecoveryView{}, err
	}
	pin := t.certifiedPin(target)
	v.Base, v.Decisions = base, make([]RecoveryDecision, end-base)
	if base != 0 {
		v.BaselineHistory = make([]RecoveryDecision, base)
	}
	for id, r := range t.records {
		if r.Sequence == 0 && id != t.active {
			continue
		}
		if r.Key.Scope.Database != database {
			return RecoveryView{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.view.database", nil)
		}
		o := r.TransactionOutcome
		if id == t.pending[0] || t.pending[0] == "" && id == t.active {
			o.ReceiptCount = t.receiptCount(identity, r)
			v.Active = o
		}
		if r.Sequence != 0 && r.Sequence <= base {
			if v.BaselineHistory[r.Sequence-1].Outcome.ID != "" || !r.Released {
				return RecoveryView{}, foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.baseline.position", nil)
			}
			v.BaselineHistory[r.Sequence-1] = RecoveryDecision{o, nil, r.Fingerprint, r.FullTransactionID}
			continue
		}
		if r.Sequence == 0 || metadataOnly && r.Sequence > end {
			continue
		}
		if r.Sequence > t.sequence || v.Decisions[r.Sequence-base-1].Outcome.ID != "" || r.Released != (r.Sequence <= t.floor) {
			return RecoveryView{}, foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.decision", nil)
		}
		var material []byte
		if !metadataOnly {
			material = recoveryMaterial(identity, v.Target.Origin, checkpoint, pin.Certified, r.Sequence, r.Material)
		}
		v.Decisions[r.Sequence-base-1] = RecoveryDecision{o, material, r.Fingerprint, r.FullTransactionID}
	}
	if archive := t.projectedArchive; archive != nil {
		err := archive.visitTransactions(func(r transactionRecord) error {
			seq := r.Sequence
			if seq == 0 {
				return nil
			}
			if seq > end || !r.Released || r.Key.Scope.Database != database ||
				(!metadataOnly && seq > base && r.Decision == Commit) {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.archive_binding", nil)
			}
			var slot *RecoveryDecision
			if seq <= base {
				slot = &v.BaselineHistory[seq-1]
			} else {
				slot = &v.Decisions[seq-base-1]
			}
			if slot.Outcome.ID != "" {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.archive_duplicate", nil)
			}
			*slot = RecoveryDecision{r.TransactionOutcome, nil, r.Fingerprint, r.FullTransactionID}
			return nil
		})
		if err != nil {
			if foundation.Classify(err) == foundation.IntegrityViolation {
				return RecoveryView{}, err
			}
			return RecoveryView{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.recovery.archive_binding", err)
		}
	}
	if err := validateRecoveryTailFrom(v.BaselineHistory, 0, true); err != nil {
		return RecoveryView{}, err
	}
	if err := validateRecoveryTailFrom(v.Decisions, base, metadataOnly); err != nil {
		return RecoveryView{}, err
	}
	return v, nil
}

func (t *transactionState) recoveryBounds(v RecoveryView, database string, target protocol.MemberID, checkpoint string, metadataOnly bool) (uint64, uint64, error) {
	pin := t.certifiedPin(target)
	if !metadataOnly && pin.Certified && pin.Checkpoint != checkpoint {
		return 0, 0, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.certified_boundary", nil)
	}
	base, end := uint64(0), t.sequence
	if metadataOnly {
		end = t.floor
	}
	if checkpoint != "" {
		cert := t.checkpoints[checkpoint]
		if cert.AvailableIndex == 0 || cert.RetiredIndex != 0 || cert.Manifest.Database != database || cert.Manifest.Position > t.floor {
			return 0, 0, foundation.Wrap(foundation.StaleState, "gcs.checkpoint.certification", nil)
		}
		base = cert.Manifest.Position
	}
	if !metadataOnly && base < t.materialFloor {
		return 0, 0, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.retired_material", nil)
	}
	if !metadataOnly && base < t.deliveryFor(v.Target.Origin, database).Through {
		return 0, 0, deliveryUnavailable()
	}
	// Размер проверяется по представленным записям перед выделением памяти.
	if base > end || end > math.MaxInt64 || end > uint64(math.MaxInt) ||
		end > uint64(len(t.records))+uint64(t.activeArchive.Manifest.Transactions) {
		return 0, 0, foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.prefix", nil)
	}
	return base, end, nil
}

// Пока agreed history хранится от genesis, пропуск означает нарушение
// целостности. Такой view нельзя передавать ни в IST, ни в проверку S1.
func validateRecoveryTail(decisions []RecoveryDecision) error {
	return validateRecoveryTailFrom(decisions, 0, false)
}

func validateRecoveryTailFrom(decisions []RecoveryDecision, base uint64, metadataOnly bool) error {
	for i, decision := range decisions {
		if decision.Outcome.ID == "" || decision.Outcome.Sequence != base+uint64(i+1) {
			return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.gap", nil)
		}
		switch decision.Outcome.Decision {
		case Commit:
			if !metadataOnly && len(decision.Material) == 0 {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.material", nil)
			}
		case Abort:
			if len(decision.Material) != 0 {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.material", nil)
			}
		default:
			return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.decision", nil)
		}
	}
	return nil
}

// ReadClientFloor получает RELEASE floor и согласованную readiness одним
// applied срезом, без копирования истории восстановления.
func (s *Service) ReadClientFloor(ctx context.Context, origin Origin, floor uint64) error {
	_, err := s.readClientAuthority(ctx, "", origin, floor, 0, GrantToken{}, ExecutionToken{}, false)
	return err
}

// ReadAuthority фиксирует identity и RELEASE из одного applied состояния.
type ReadAuthority struct {
	Cluster         protocol.ClusterID
	Origin          Origin
	Runtime         uint64
	Floor           uint64
	EvidenceVersion uint64
}

// ReadClientAuthority проверяет expected incarnation в том же RSM чтении,
// которое подтверждает floor и readiness. Нулевое expected разрешает первое
// получение authority, но только для текущего operational runtime.
func (s *Service) ReadClientAuthority(ctx context.Context, cluster protocol.ClusterID, origin Origin, floor, expected uint64, grant GrantToken) (ReadAuthority, error) {
	return s.readClientAuthority(ctx, cluster, origin, floor, expected, grant, ExecutionToken{}, true)
}

// ReadExecutionAuthority проверяет согласованное право на новый снимок.
// Это свидетельство чтения и исполнения. Оно не разрешает Decide.
func (s *Service) ReadExecutionAuthority(ctx context.Context, cluster protocol.ClusterID, token ExecutionToken, floor uint64) (ReadAuthority, error) {
	if !s.config.ExecutionTrial || token.Domain == 0 || token.Domain > executionDomains || token.Allocation == 0 ||
		token.Runtime == 0 || token.Intent == ([32]byte{}) {
		return ReadAuthority{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.execution.read_token", nil)
	}
	return s.readClientAuthority(ctx, cluster, token.Owner, floor, token.Runtime, GrantToken{}, token, true)
}

func (s *Service) readClientAuthority(ctx context.Context, cluster protocol.ClusterID, origin Origin, floor, expected uint64, grant GrantToken, execution ExecutionToken, exact bool) (ReadAuthority, error) {
	if exact && (!s.config.OperationalTrial || cluster == "" || cluster != s.config.Cluster) {
		return ReadAuthority{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.client_read.authority", nil)
	}
	if !s.config.StorageTrial || !s.config.DynamicMembership && !validOrigin(s.config.Identity, origin) ||
		s.Status().Storage != "segmented-wal" {
		return ReadAuthority{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.client_read", nil)
	}
	runtime := s.OperationalRuntime(origin)
	if err := s.dataBarrier(ctx, "read_authority"); err != nil {
		return ReadAuthority{}, err
	}
	return call(s, ctx, false, func(l *loop) (ReadAuthority, error) {
		t := l.transactions
		r := t.readiness[origin.Member]
		if !validOrigin(l.membership.identity(s.config.Identity), origin) {
			return ReadAuthority{}, foundation.Wrap(foundation.StaleState, "gcs.client_read.membership", nil)
		}
		if s.config.OperationalTrial {
			slot := t.atomicRetries[origin.Member]
			if runtime == 0 || slot.Runtime != runtime || slot.Owner != origin || expected != 0 && slot.Runtime != expected {
				return ReadAuthority{}, foundation.Wrap(foundation.StaleState, "gcs.client_read.runtime", nil)
			}
		}
		if t.draining(origin.Member) {
			return ReadAuthority{}, foundation.Wrap(foundation.Kind("participant_draining"), "gcs.client_read.maintenance", nil)
		}
		if r.Origin != origin || !r.Ready || r.Watermark != floor || t.floor != floor {
			return ReadAuthority{}, foundation.Wrap(foundation.StaleState, "gcs.client_read.prefix", nil)
		}
		if grant != (GrantToken{}) {
			active, ok := t.records[t.active]
			if !ok || grant.Origin != origin || grant != active.Grant || active.Decision != "" || active.Released {
				return ReadAuthority{}, foundation.Wrap(foundation.StaleState, "gcs.client_read.grant", nil)
			}
		}
		if execution.Domain != 0 {
			slot := t.executionPermissions[origin.Member][execution.Domain-1]
			if slot.Owner != origin || slot.Runtime != execution.Runtime || slot.Number != execution.Allocation ||
				slot.Intent != execution.Intent || slot.Granted == 0 || slot.Revoked != 0 || slot.Closed != 0 || slot.Floor > floor {
				return ReadAuthority{}, foundation.Wrap(foundation.StaleState, "gcs.execution.read_authority", nil)
			}
		}
		return ReadAuthority{Cluster: s.config.Cluster, Origin: origin, Runtime: runtime, Floor: r.Watermark, EvidenceVersion: r.EvidenceVersion}, nil
	})
}
