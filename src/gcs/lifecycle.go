package gcs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"go.etcd.io/raft/v3"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const (
	MaintainRestartClose TransactionOperation = "maintenance-restart-close"
	MaintainDrain        TransactionOperation = "maintenance-drain"
	MaintainAuthorize    TransactionOperation = "maintenance-authorize"
	MaintainExecute      TransactionOperation = "maintenance-execute"
	MaintainComplete     TransactionOperation = "maintenance-complete"
	MaintainCancel       TransactionOperation = "maintenance-cancel"
	AuthorizeReplacement TransactionOperation = "replacement-authorize"
	CancelReplacement    TransactionOperation = "replacement-cancel"
	CompleteReplacement  TransactionOperation = "replacement-complete"
	PinRecovery          TransactionOperation = "recovery-pin"
	ReleaseRecovery      TransactionOperation = "recovery-release-pin"
	CancelRecovery       TransactionOperation = "recovery-cancel-pin"
)

// StopAuthority связывает разрешение с конкретным runtime и postmaster.
// Нулевое значение сохраняет совместимость ранее записанных maintenance команд.
type StopAuthority struct {
	Incarnation string
	Runtime     uint64
	Postmaster  int64
}

type LifecycleRequest struct {
	RecoveryAllocations [executionDomains]uint64 `json:",omitzero"`
	Stop                StopAuthority            `json:",omitzero"`
	AllocationAfter     protocol.MemberID        `json:",omitempty"`
	Allocate            MemberBinding            `json:",omitzero"`
	LegacyFloor         protocol.MemberID        `json:",omitempty"`
	ArchiveDeltaVersion uint32                   `json:",omitempty"`
	Database            string                   `json:",omitempty"`
	Through             uint64                   `json:",omitempty"`
	ID                  string
	Receiver            Origin
	Checkpoint          string
	Certified           bool `json:",omitempty"`
	Health              []Readiness
	ReplacementTarget   Origin            `json:",omitempty,omitzero"`
	NewMember           protocol.MemberID `json:",omitempty"`
}

type MaintenanceLease struct {
	RestartClose    bool              `json:",omitempty"`
	Stop            StopAuthority     `json:",omitzero"`
	AllocationAfter protocol.MemberID `json:",omitempty"`
	Binding         MemberBinding     `json:",omitzero"`
	LegacyFloor     protocol.MemberID `json:",omitempty"`
	ID              string
	Target          Origin
	Phase           string
	Index           uint64
	NewMember       protocol.MemberID `json:",omitempty"`
}

type RecoveryPin struct {
	ID, Checkpoint  string
	Donor, Receiver Origin
	Index           uint64
	Certified       bool   `json:",omitempty"`
	TailStart       uint64 `json:",omitempty"`
}

type LifecycleStatus struct {
	Retirement  RetiredPrefix `json:",omitzero"`
	Maintenance *MaintenanceLease
	Pins        map[string]RecoveryPin
	Delivery    map[protocol.MemberID]RecoveryDelivery `json:",omitempty"`
}

type ReplacementAssessment struct {
	Target    Origin
	Survivors []Readiness
	Index     uint64
	Floor     uint64
}

func (s *transactionState) draining(id protocol.MemberID) bool {
	return s.maintenance != nil && s.maintenance.Target.Member == id
}

func lifecycleOperation(op TransactionOperation) bool {
	switch op {
	case ActivateArchiveDelta, AcknowledgeArchiveDelta, RecordArchiveAnchor, RetireActiveArchive, AcknowledgeOutcomeArchive, PublishRetentionBaseline, RetireMWS, RefreshRetention, RetireCheckpoint, LimitRecoveryDelivery, MaintainRestartClose, MaintainDrain, MaintainAuthorize, MaintainCancel, MaintainExecute, MaintainComplete, AuthorizeReplacement, CancelReplacement, CompleteReplacement, PinRecovery, ReleaseRecovery, CancelRecovery:
		return true
	}
	return false
}

func (s *transactionState) eligible(origin Origin) bool {
	ready := s.readiness[origin.Member]
	return ready.Origin == origin && ready.Ready && ready.Watermark == s.floor
}

// Во время drain закрываем новые execution permissions всех участников.
// После согласованного исполнения здоровая пара вновь может писать.
func (s *transactionState) executionMaintenance() bool {
	return s.maintenance != nil && (s.maintenance.Stop == (StopAuthority{}) || s.maintenance.Phase != "STOP_EXECUTING")
}

func (s *transactionState) stopRecovery(member protocol.MemberID) bool {
	return s.draining(member) && s.maintenance.Stop != (StopAuthority{}) && s.maintenance.Phase == "STOP_EXECUTING"
}

func (s *transactionState) validStopAuthority(origin Origin, authority StopAuthority) bool {
	if !validName(authority.Incarnation) || authority.Postmaster <= 0 {
		return false
	}
	slot := s.atomicRetries[origin.Member]
	if slot.Runtime == 0 {
		return authority.Runtime == 0
	}
	return authority.Runtime == slot.Runtime && slot.Owner == origin && slot.RuntimeIntent == sha256.Sum256([]byte("mmdb-runtime-incarnation-v1\x00"+authority.Incarnation))
}

func (s *transactionState) stopPrerequisites(id Identity, origin Origin, health []Readiness, quiet bool) string {
	if id.learner != 0 || len(s.pins) != 0 {
		return "recovery_dependency"
	}
	if quiet && !s.quiescent() {
		return "operation_pending"
	}
	if !s.eligible(origin) || !s.eligibleSurvivors(id, origin, health) {
		return "insufficient_healthy_participants"
	}
	return ""
}

func (s *transactionState) dependencies(member protocol.MemberID) bool {
	for _, pin := range s.pins {
		if pin.Donor.Member == member || pin.Receiver.Member == member {
			return true
		}
	}
	return false
}

func (s *transactionState) eligibleSurvivors(id Identity, target Origin, health []Readiness) bool {
	if len(health) != 2 || health[0].Origin.Member == health[1].Origin.Member {
		return false
	}
	if s.retirement.Index != 0 {
		cert := s.checkpoints[s.retirement.Checkpoint]
		if cert.RetiredIndex != 0 || !cert.HasCopy(health[0].Origin) && !cert.HasCopy(health[1].Origin) {
			return false
		}
	}
	for _, proof := range health {
		if proof.ArchiveDigest != s.activeArchive.Manifest.Digest {
			return false
		}
		proof.ArchiveDigest = ""
		if !validOrigin(id, proof.Origin) || proof.Origin.Member == target.Member ||
			proof != s.readiness[proof.Origin.Member] || !s.eligible(proof.Origin) {
			return false
		}
	}
	return true
}

func (s *transactionState) lifecycle(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	empty := TransactionOutcome{}
	l := q.Lifecycle
	reject := func(code string) (TransactionOutcome, string, bool) { return empty, code, false }
	if !id.DevelopmentCapacity {
		return reject("lifecycle_profile_required")
	}
	learner := learnerOrigin(id, q.Origin)
	if l == nil || !validName(l.ID) || (!validOrigin(id, q.Origin) &&
		!(learner && (q.Operation == ReleaseRecovery || q.Operation == CancelRecovery))) {
		return reject("invalid_lifecycle_identity")
	}
	if s.readiness[q.Origin.Member].Origin != q.Origin {
		return reject("stale_generation")
	}
	// Новая работа ограничена отдельно от завершения существующих leases/pins.
	const budget = developmentHistoryBudget - maintenanceReserve
	switch q.Operation {
	case LimitRecoveryDelivery:
		return s.limitDelivery(id, index, q)
	case AuthorizeReplacement, CancelReplacement:
		if !id.DynamicMembership || !validOrigin(id, l.ReplacementTarget) || l.ReplacementTarget.Member == q.Origin.Member ||
			l.NewMember == 0 || uint64(l.NewMember) >= raft.LocalApplyThread || member(id, l.NewMember) ||
			s.readiness[l.ReplacementTarget.Member].Origin != l.ReplacementTarget {
			return reject("invalid_replacement_binding")
		}
		old := s.maintenance
		same := old != nil && old.Phase == "REPLACEMENT_AUTHORIZED" && old.ID == l.ID &&
			old.Target == l.ReplacementTarget && old.NewMember == l.NewMember
		if q.Operation == CancelReplacement {
			if !same {
				return reject("stale_maintenance")
			}
			s.maintenance = nil
			return empty, "", true
		}
		if same {
			if old.Binding != (MemberBinding{}) {
				empty.ReplacementMember = old.NewMember
			}
			return empty, "", false
		}
		if old != nil {
			return reject("maintenance_occupied")
		}
		if s.executionBusy() || s.pending[0] != "" || s.active != "" && !s.revocableOperationalGrant(l.ReplacementTarget) {
			return reject("operation_pending")
		}
		if len(s.pins) != 0 {
			return reject("recovery_dependency")
		}
		if !s.eligibleSurvivors(id, l.ReplacementTarget, l.Health) {
			return reject("insufficient_healthy_participants")
		}
		if s.lifecycleUsed(l.ID) || s.historyBytes >= budget {
			return reject("lifecycle_capacity_or_reuse")
		}
		// Agreed authorization после проверки двух survivor proofs
		// fenced только unchosen operational GRANT целевого origin.
		s.revokeOperationalGrant(index, l.ReplacementTarget)
		s.maintenance = &MaintenanceLease{ID: l.ID, Target: l.ReplacementTarget,
			Phase: "REPLACEMENT_AUTHORIZED", Index: index, NewMember: l.NewMember, Binding: l.Allocate, LegacyFloor: l.LegacyFloor, AllocationAfter: l.AllocationAfter}
		if l.Allocate != (MemberBinding{}) {
			s.memberHighWater = l.NewMember
		}
		if l.Allocate != (MemberBinding{}) {
			empty.ReplacementMember = l.NewMember
		}
		if l.Allocate == (MemberBinding{}) {
			s.usedLifecycle[l.ID] = true
		}
	case CompleteReplacement:
		lease := s.maintenance
		if !id.DynamicMembership || lease == nil || lease.Phase != "REPLACEMENT_AUTHORIZED" ||
			lease.ID != l.ID || lease.NewMember != l.NewMember || lease.Target != l.ReplacementTarget ||
			!member(id, lease.NewMember) || member(id, lease.Target.Member) || id.learner != 0 {
			return reject("stale_maintenance")
		}
		if len(l.Health) != len(id.Voters) {
			return reject("insufficient_healthy_participants")
		}
		seen := make(map[protocol.MemberID]bool, len(l.Health))
		for _, proof := range l.Health {
			if proof.ArchiveDigest != s.activeArchive.Manifest.Digest {
				return reject("archive_health_stale")
			}
			proof.ArchiveDigest = ""
			id := proof.Origin.Member
			if id == 0 || seen[id] || proof != s.readiness[id] || !s.eligible(proof.Origin) {
				return reject("insufficient_healthy_participants")
			}
			seen[id] = true
		}
		for _, voter := range id.Voters {
			if !seen[voter] {
				return reject("insufficient_healthy_participants")
			}
		}
		s.maintenance = nil
	case MaintainRestartClose:
		if !IsClosureRecoveryID(l.ID) || s.lifecycleUsed(l.ID) || s.historyBytes >= budget {
			return reject("lifecycle_capacity_or_reuse")
		}
		if code := s.restartClosePrerequisites(id, q.Origin, l.Stop, l.Health, l.RecoveryAllocations); code != "" {
			return reject(code)
		}
		s.maintenance = &MaintenanceLease{ID: l.ID, Target: q.Origin, Phase: "STOP_EXECUTING", Index: index, Stop: l.Stop, RestartClose: true}
		s.usedLifecycle[l.ID] = true
	case MaintainDrain:
		if s.maintenance != nil {
			if s.maintenance.ID == l.ID && s.maintenance.Target == q.Origin && s.maintenance.Stop == l.Stop {
				if l.Stop != (StopAuthority{}) && !s.validStopAuthority(q.Origin, l.Stop) {
					return reject("stale_stop_authority")
				}
				return empty, "", false
			}
			return reject("maintenance_occupied")
		}
		if s.lifecycleUsed(l.ID) || s.historyBytes >= budget {
			return reject("lifecycle_capacity_or_reuse")
		}
		if s.dependencies(q.Origin.Member) {
			return reject("recovery_dependency")
		}
		if !s.eligible(q.Origin) || !s.eligibleSurvivors(id, q.Origin, l.Health) {
			return reject("insufficient_healthy_participants")
		}
		if l.Stop != (StopAuthority{}) {
			if !s.validStopAuthority(q.Origin, l.Stop) {
				return reject("stale_stop_authority")
			}
			if code := s.stopPrerequisites(id, q.Origin, l.Health, false); code != "" {
				return reject(code)
			}
		}
		s.maintenance = &MaintenanceLease{ID: l.ID, Target: q.Origin, Phase: "DRAINING", Index: index, Stop: l.Stop}
		s.usedLifecycle[l.ID] = true
	case MaintainComplete:
		old := s.maintenance
		if old == nil || old.ID != l.ID || old.Target.Member != q.Origin.Member || old.Target.Epoch != q.Origin.Epoch || old.Stop == (StopAuthority{}) ||
			!s.validStopAuthority(q.Origin, l.Stop) || old.Stop.Incarnation == l.Stop.Incarnation ||
			(old.Stop.Runtime != 0 && l.Stop.Runtime <= old.Stop.Runtime) ||
			(old.Phase == "STOP_EXECUTING" && old.Stop.Postmaster == l.Stop.Postmaster) {
			return reject("stale_stop_authority")
		}
		if old.RestartClose && old.Target != q.Origin {
			return reject("stale_generation")
		}
		if !s.eligible(q.Origin) || s.dependencies(q.Origin.Member) || s.memberExecutionBusy(q.Origin.Member) {
			return reject("operation_pending")
		}
		s.maintenance = nil
	case MaintainAuthorize, MaintainCancel, MaintainExecute:
		old := s.maintenance
		if old == nil || old.ID != l.ID || old.Target != q.Origin || old.Phase == "REPLACEMENT_AUTHORIZED" {
			return reject("stale_maintenance")
		}
		if old.Stop != (StopAuthority{}) {
			if old.Stop != l.Stop || !s.validStopAuthority(q.Origin, l.Stop) {
				return reject("stale_stop_authority")
			}
			if old.Phase == "STOP_EXECUTING" {
				if q.Operation == MaintainExecute {
					if !s.eligibleSurvivors(id, q.Origin, l.Health) {
						return reject("insufficient_healthy_participants")
					}
					return empty, "", false
				}
				return reject("stop_already_executing")
			}
			if q.Operation != MaintainCancel {
				if code := s.stopPrerequisites(id, q.Origin, l.Health, true); code != "" {
					return reject(code)
				}
			}
		} else if l.Stop != (StopAuthority{}) || q.Operation == MaintainExecute {
			return reject("stale_stop_authority")
		}
		if q.Operation == MaintainExecute {
			if old.Phase != "STOP_ALLOWED" {
				return reject("stop_not_prepared")
			}
			next := *old
			next.Phase, next.Index = "STOP_EXECUTING", index
			s.maintenance = &next
			break
		}
		if q.Operation == MaintainCancel {
			next := s.readiness[q.Origin.Member]
			next.Ready = false
			s.readiness[q.Origin.Member] = next
			s.maintenance = nil
			break
		}
		if !s.quiescent() {
			return reject("operation_pending")
		}
		if s.dependencies(q.Origin.Member) {
			return reject("recovery_dependency")
		}
		if !s.eligible(q.Origin) || !s.eligibleSurvivors(id, q.Origin, l.Health) {
			return reject("insufficient_healthy_participants")
		}
		if old.Phase == "STOP_ALLOWED" {
			return empty, "", false
		}
		s.maintenance = &MaintenanceLease{ID: l.ID, Target: q.Origin, Phase: "STOP_ALLOWED", Index: index, Stop: old.Stop}
	case PinRecovery:
		if prior, exists := s.pins[l.ID]; exists {
			if prior.Receiver != l.Receiver || prior.Checkpoint != l.Checkpoint || prior.Certified != l.Certified {
				return reject("recovery_pin_conflict")
			}
			if prior.Donor == q.Origin {
				return empty, "", false
			}
			cert := s.checkpoints[l.Checkpoint]
			// Другой holder может продолжить тот же certified поток. Pin
			// сохраняет immutable checkpoint и весь прежний recovery suffix.
			if !prior.Certified || cert.Manifest.Version != 3 || cert.RetiredIndex != 0 ||
				cert.AvailableIndex == 0 || !cert.HasCopy(q.Origin) ||
				!s.eligible(q.Origin) || s.draining(q.Origin.Member) || (s.draining(l.Receiver.Member) && !s.stopRecovery(l.Receiver.Member)) ||
				q.Origin.Member == l.Receiver.Member || s.readiness[l.Receiver.Member].Origin != l.Receiver {
				return reject("recovery_pin_conflict")
			}
			prior.Donor = q.Origin
			s.pins[l.ID] = prior
			return empty, "", true
		}
		if s.maintenance != nil && s.maintenance.Phase == "REPLACEMENT_AUTHORIZED" &&
			s.maintenance.Target.Epoch == id.Epoch {
			return reject("membership_transition")
		}
		if s.lifecycleUsed(l.ID) || len(s.pins) >= 12 || s.historyBytes >= budget {
			return reject("lifecycle_capacity_or_reuse")
		}
		raw, err := hex.DecodeString(l.Checkpoint)
		if !recoveryOrigin(id, l.Receiver) || l.Receiver.Member == q.Origin.Member ||
			s.readiness[l.Receiver.Member].Origin != l.Receiver || err != nil || len(raw) != 32 {
			return reject("invalid_recovery_binding")
		}
		if !s.eligible(q.Origin) || s.draining(q.Origin.Member) || (s.draining(l.Receiver.Member) && !s.stopRecovery(l.Receiver.Member)) {
			return reject("donor_unavailable")
		}
		for _, pin := range s.pins {
			if pin.Receiver.Member == l.Receiver.Member {
				return reject("recovery_pin_conflict")
			}
		}
		pin := RecoveryPin{ID: l.ID, Checkpoint: l.Checkpoint, Donor: q.Origin, Receiver: l.Receiver, Index: index, Certified: l.Certified}
		if s.materialFloor != 0 && (!l.Certified || s.checkpoints[l.Checkpoint].Manifest.Position < s.materialFloor) {
			return reject("required_recovery_material")
		}
		if s.deliveryBlocks(l.Receiver.Member) {
			cert := s.checkpoints[l.Checkpoint]
			if !l.Certified || cert.Manifest.Position < s.delivery[l.Receiver.Member].Through ||
				cert.Manifest.Database != s.delivery[l.Receiver.Member].Database {
				return reject("required_recovery_material")
			}
		}
		if l.Certified {
			cert := s.checkpoints[l.Checkpoint]
			if cert.AvailableIndex == 0 || cert.RetiredIndex != 0 || !cert.HasCopy(q.Origin) {
				return reject("checkpoint_copy_unavailable")
			}
			pin.TailStart = cert.Manifest.TailStart
		}
		s.pins[l.ID] = pin
		s.usedLifecycle[l.ID] = true
	case ReleaseRecovery, CancelRecovery:
		pin, exists := s.pins[l.ID]
		if !exists || pin.Receiver.Member != q.Origin.Member || pin.Checkpoint != l.Checkpoint {
			return reject("stale_recovery_pin")
		}
		if q.Operation == ReleaseRecovery && (pin.Receiver == q.Origin ||
			!s.eligible(q.Origin) && !(learner && s.recoveredLearner(id))) ||
			q.Operation == CancelRecovery && pin.Receiver != q.Origin {
			return reject("recovery_pin_still_required")
		}
		delete(s.pins, l.ID)
	}
	return empty, "", true
}

func (s *Service) InspectLifecycle(ctx context.Context) (AdmissionStatus, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return AdmissionStatus{}, err
	}
	return s.InspectAdmission(ctx)
}

// AssessReplacement сверяет live evidence с applied состоянием. Результат
// является наблюдением и не резервирует lease или право менять состав.
func (s *Service) AssessReplacement(ctx context.Context, memberID protocol.MemberID, health []Readiness) (ReplacementAssessment, error) {
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return ReplacementAssessment{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.replacement.storage", nil)
	}
	if !s.config.DevelopmentCapacity {
		return ReplacementAssessment{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.replacement.target", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return ReplacementAssessment{}, err
	}
	return call(s, ctx, false, func(l *loop) (ReplacementAssessment, error) {
		t := l.transactions
		out := ReplacementAssessment{}
		identity := l.membership.identity(s.config.Identity)
		target := t.readiness[memberID].Origin
		switch {
		case !member(identity, memberID):
			return out, foundation.Wrap(foundation.InvalidIdentity, "gcs.replacement.target", nil)
		case t.maintenance != nil:
			return out, foundation.Wrap("maintenance_occupied", "gcs.replacement.lease", nil)
		case t.dependencies(memberID):
			return out, foundation.Wrap("recovery_dependency", "gcs.replacement.pin", nil)
		case t.executionBusy() || t.pending[0] != "" || t.active != "" && !t.revocableOperationalGrant(target):
			return out, foundation.Wrap("operation_pending", "gcs.replacement.admission", nil)
		case !validOrigin(identity, target):
			return out, foundation.Wrap("stale_generation", "gcs.replacement.target", nil)
		case !t.eligibleSurvivors(identity, target, health):
			return out, foundation.Wrap("insufficient_healthy_participants", "gcs.replacement.survivors", nil)
		}
		return ReplacementAssessment{Target: target, Survivors: health, Index: l.applied, Floor: t.floor}, nil
	})
}

func (s *transactionState) certifiedPin(receiver protocol.MemberID) RecoveryPin {
	for _, pin := range s.pins {
		if pin.Certified && pin.Receiver.Member == receiver {
			return pin
		}
	}
	return RecoveryPin{}
}

// AssessStop проверяет текущую согласованную границу без выдачи lease.
func (s *Service) AssessStop(ctx context.Context, origin Origin, health []Readiness) (string, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return "", err
	}
	return call(s, ctx, false, func(l *loop) (string, error) {
		t := l.transactions
		if t.maintenance != nil {
			return "maintenance_occupied", nil
		}
		id := l.membership.identity(s.config.Identity)
		if !validOrigin(id, origin) {
			return "stale_generation", nil
		}
		return t.stopPrerequisites(id, origin, health, true), nil
	})
}

// StopOperationStatus различает действующий lease и уже использованный
// идентификатор. История не сканируется, дополнительный ledger не нужен.
type StopOperationStatus struct {
	Lease *MaintenanceLease
	Used  bool
}

func (s *Service) InspectStopOperation(ctx context.Context, operation string) (StopOperationStatus, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return StopOperationStatus{}, err
	}
	return call(s, ctx, false, func(l *loop) (StopOperationStatus, error) {
		t := l.transactions
		result := StopOperationStatus{Used: t.lifecycleUsed(operation)}
		if t.maintenance != nil && t.maintenance.ID == operation {
			copy := *t.maintenance
			result.Lease = &copy
		}
		return result, nil
	})
}
