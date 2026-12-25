package gcs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"mmdb/protocol"
	"mmdb/src/observability"
	"mmdb/src/postgres/writeset"
)

const (
	transactionCommand = "transaction-v1"
	readBarrier        = "transaction-read-v1"
	maxTransactions    = 32
	MaxWriteSetBytes   = 4096
)

// Лимит admission оставляет запас до предела snapshot P3.
const (
	admissionMetadataBudget    = 1 << 20
	developmentTransactions    = 256
	developmentAdmissionBudget = 4 << 20
	developmentHistoryBudget   = 6 << 20
	maintenanceReserve         = 1 << 20
	// Applied metadata PostgreSQL использует signed bigint для sequence.
	maxTransactionSequence = math.MaxInt64
	// Решение, до трёх актуальных receipts и RELEASE помещаются после
	// остановки операций, которые могут занять бюджет независимо от COMMIT.
	completionReserve = 6 * (maxCommandBytes + 1024)
)

func transactionLimits(id Identity) (count, history int) {
	if id.DevelopmentCapacity {
		return developmentTransactions, developmentAdmissionBudget
	}
	return maxTransactions, admissionMetadataBudget
}

type TransactionScope struct{ Database, Principal string }
type TransactionKey struct {
	Scope TransactionScope
	Key   string
}

type Origin struct {
	Member     protocol.MemberID
	Epoch      protocol.MembershipEpoch
	Generation string
}

type GrantToken struct {
	ID     protocol.TransactionID
	Origin Origin
	Index  uint64
}

type Readiness struct {
	ArchiveDigest   string `json:",omitempty"`
	Origin          Origin
	Watermark       uint64
	EvidenceVersion uint64
	Ready           bool
	Runtime         uint64 `json:",omitempty"`
	ReleaseReceipt  string `json:",omitempty"`
}

type Decision string

const (
	Commit Decision = "COMMIT"
	Abort  Decision = "ABORT"
)

type TransactionOperation string

const (
	RegisterTransaction         TransactionOperation = "register"
	RegisterGeneration          TransactionOperation = "generation"
	PublishReadiness            TransactionOperation = "readiness"
	AttestLearner               TransactionOperation = "learner-recovery"
	RequestAdmission            TransactionOperation = "grant"
	ChooseDecision              TransactionOperation = "decision"
	ResolveTransaction          TransactionOperation = "resolve"
	RegisterAndAdmit            TransactionOperation = "register-admit-v1"
	CancelUngrantedRegistration TransactionOperation = "cancel-ungranted"
	PublishApplyReceipt         TransactionOperation = "receipt"
	ReleaseAdmission            TransactionOperation = "release"
)

type ApplyReceipt struct {
	Origin                             Origin
	ID                                 string
	DecisionIndex, Sequence, Watermark uint64
	Fingerprint                        [32]byte
}

type RegistrationCancellation struct {
	Owner      Origin
	Commitment [32]byte
}

// CancellationCommitment связывает одноразовый секрет с регистрацией и origin.
func CancellationCommitment(cluster protocol.ClusterID, key TransactionKey, owner Origin, proof [32]byte) [32]byte {
	raw, _ := json.Marshal(struct {
		Domain  string
		Cluster protocol.ClusterID
		Key     TransactionKey
		Owner   Origin
		Proof   [32]byte
	}{"mmdb-cancel-ungranted-v1", cluster, key, owner, proof})
	return sha256.Sum256(raw)
}

type TransactionRequest struct {
	PendingPredecessor     *PendingPredecessor       `json:",omitempty"`
	CaptureBound           bool                      `json:",omitempty"`
	Execution              *ExecutionToken           `json:",omitempty"`
	ReadDependencies       []writeset.ReadDependency `json:",omitempty"`
	EvidenceVersion        uint64
	Operation              TransactionOperation
	Key                    TransactionKey
	Intent                 [32]byte
	ID                     protocol.TransactionID
	Origin                 Origin
	PriorGeneration        string
	Watermark              uint64
	Ready                  bool
	Token                  GrantToken
	Decision               Decision
	Reason                 string
	FullTransactionID      uint64
	Material               []byte
	Fingerprint            [32]byte
	Receipt                ApplyReceipt
	Checkpoint             *CheckpointManifest `json:",omitempty"`
	Lifecycle              *LifecycleRequest   `json:",omitempty"`
	CancellationCommitment [32]byte            `json:",omitzero"`
	CancellationProof      [32]byte            `json:",omitzero"`
	FreshnessVersion       uint8               `json:",omitempty"`
	Freshness              *ReceiptFreshness   `json:",omitempty"`
}

type TransactionOutcome struct {
	PendingPredecessor      PendingPredecessor `json:",omitzero"`
	VariantB                bool               `json:",omitempty"`
	SplitFloor              SplitFloorBinding  `json:",omitzero"`
	ReplacementMember       protocol.MemberID  `json:",omitempty"`
	ID                      protocol.TransactionID
	Grant                   GrantToken
	RequiredWatermark       uint64
	Decision                Decision
	Reason                  string
	Sequence, DecisionIndex uint64
	Released                bool
	ReceiptCount            int
}

// ConsensusACKReady проверяет согласованные предпосылки ACK. Adapter
// подтверждает завершение исходной PostgreSQL transaction отдельно.
func (o TransactionOutcome) ConsensusACKReady() bool {
	return o.Decision == Commit && o.Released
}

type transactionRecord struct {
	CertificationIntent [32]byte `json:",omitzero"`
	AtomicDecision      uint64   `json:",omitempty"`
	AtomicAllocation    uint64   `json:",omitempty"`
	TransactionOutcome
	Key               TransactionKey
	Intent            [32]byte
	FullTransactionID uint64
	Material          []byte
	Fingerprint       [32]byte
	Receipts          [3]ApplyReceipt
	RetiredMaterial   bool
	MaterialSize      int
	Cancellation      RegistrationCancellation `json:",omitzero"`
	Freshness         [3]ReceiptFreshness      `json:",omitzero"`
}

type transactionState struct {
	variantB               bool
	pending                [pendingLimit]protocol.TransactionID
	readyPublication       readyPublication
	memberHighWater        protocol.MemberID
	atomicRetries          map[protocol.MemberID]atomicRetrySlot
	archiveAnchor          ArchiveAnchor
	deltaAgreement         ArchiveDeltaAgreement
	activeArchive          OutcomeArchivePublication
	archiveRetirementIndex uint64
	projectedArchive       *OutcomeArchiveIndex
	archive                OutcomeArchivePublication
	baselines              map[protocol.MemberID]retentionBaseline
	retirement             RetiredPrefix
	retirements            map[uint64]RetiredPrefix
	historyBytes           int
	maintenance            *MaintenanceLease
	pins                   map[string]RecoveryPin
	usedLifecycle          map[string]bool
	archivedLifecycle      string
	usedGenerations        map[string]bool
	active                 protocol.TransactionID
	floor, sequence        uint64
	materialFloor          uint64
	readiness              map[protocol.MemberID]Readiness
	executionPermissions   map[protocol.MemberID][executionDomains]executionSlot
	records                map[protocol.TransactionID]transactionRecord
	checkpoints            map[string]CertifiedCheckpoint
	delivery               map[protocol.MemberID]RecoveryDelivery
}

func (s *transactionState) lifecycleUsed(id string) bool {
	return s.usedLifecycle[id] || id != "" && s.archivedLifecycle == id
}

func newTransactions() *transactionState {
	return &transactionState{baselines: map[protocol.MemberID]retentionBaseline{}, retirements: map[uint64]RetiredPrefix{}, delivery: map[protocol.MemberID]RecoveryDelivery{}, checkpoints: map[string]CertifiedCheckpoint{}, pins: map[string]RecoveryPin{}, usedLifecycle: map[string]bool{}, usedGenerations: map[string]bool{}, readiness: map[protocol.MemberID]Readiness{}, records: map[protocol.TransactionID]transactionRecord{}}
}

func (s *transactionState) clone() *transactionState {
	return &transactionState{variantB: s.variantB, pending: s.pending, readyPublication: s.readyPublication, memberHighWater: s.memberHighWater, atomicRetries: maps.Clone(s.atomicRetries), executionPermissions: maps.Clone(s.executionPermissions), archiveAnchor: s.archiveAnchor, deltaAgreement: s.deltaAgreement, activeArchive: s.activeArchive, archiveRetirementIndex: s.archiveRetirementIndex, projectedArchive: s.projectedArchive, archive: s.archive, baselines: maps.Clone(s.baselines), retirement: s.retirement, retirements: maps.Clone(s.retirements), delivery: maps.Clone(s.delivery), checkpoints: maps.Clone(s.checkpoints), maintenance: s.maintenance, pins: maps.Clone(s.pins), usedLifecycle: maps.Clone(s.usedLifecycle), historyBytes: s.historyBytes, usedGenerations: maps.Clone(s.usedGenerations), active: s.active, floor: s.floor, sequence: s.sequence, materialFloor: s.materialFloor, readiness: maps.Clone(s.readiness), records: maps.Clone(s.records)}
}

func transactionID(cluster protocol.ClusterID, key TransactionKey) protocol.TransactionID {
	body, _ := json.Marshal(struct {
		Cluster protocol.ClusterID
		Key     TransactionKey
	}{cluster, key})
	sum := sha256.Sum256(body)
	return protocol.TransactionID(hex.EncodeToString(sum[:]))
}

// operationalTransactionID использует отдельный canonical domain и
// согласованный Raft allocation. Legacy IDs не вычисляются в этом domain.
func operationalTransactionID(cluster protocol.ClusterID, key TransactionKey, position uint64) protocol.TransactionID {
	body, _ := json.Marshal(struct {
		Cluster    protocol.ClusterID
		Key        TransactionKey
		Allocation uint64
	}{cluster, key, position})
	sum := sha256.Sum256(append([]byte("mmdb-operational-transaction-v1\x00"), body...))
	return protocol.TransactionID(hex.EncodeToString(sum[:]))
}

func (r transactionRecord) bindingID(cluster protocol.ClusterID) protocol.TransactionID {
	if r.SplitFloor.CaptureGrant != 0 {
		return operationalTransactionID(cluster, r.Key, r.SplitFloor.CaptureGrant)
	}
	if r.AtomicAllocation != 0 {
		return operationalTransactionID(cluster, r.Key, r.AtomicAllocation)
	}
	return transactionID(cluster, r.Key)
}

func validName(s string) bool { return len(s) > 0 && len(s) <= 96 && utf8.ValidString(s) }

func validTransactionKey(key TransactionKey) bool {
	return validName(key.Scope.Database) && validName(key.Scope.Principal) && validName(key.Key)
}

func validOrigin(id Identity, origin Origin) bool {
	return origin.Epoch == id.Epoch && member(id, origin.Member) && validName(origin.Generation)
}

func learnerOrigin(id Identity, origin Origin) bool {
	return id.learner != 0 && origin.Member == id.learner && origin.Epoch == id.Epoch && validName(origin.Generation)
}

func recoveryOrigin(id Identity, origin Origin) bool {
	return validOrigin(id, origin) || learnerOrigin(id, origin)
}

func decodeTransaction(value string) (TransactionRequest, error) {
	var request TransactionRequest
	if err := json.Unmarshal([]byte(value), &request); err != nil {
		return request, err
	}
	body, err := json.Marshal(request)
	if err != nil || string(body) != value {
		return request, fmt.Errorf("несовместимый формат команды транзакции")
	}
	if request.PendingPredecessor != nil && (request.Operation != RegisterAndAdmit || !request.CaptureBound || request.Execution == nil) ||
		request.CaptureBound && request.Execution == nil || request.Execution != nil && request.Operation != RegisterAndAdmit ||
		len(request.ReadDependencies) > writeset.MaxReadDependencies ||
		len(request.ReadDependencies) != 0 && request.Operation != ChooseDecision {
		return request, fmt.Errorf("несовместимые поля split-floor")
	}
	if request.CancellationCommitment != ([32]byte{}) && request.Operation != RegisterTransaction ||
		request.CancellationProof != ([32]byte{}) && request.Operation != CancelUngrantedRegistration {
		return request, fmt.Errorf("несовместимые поля отмены регистрации")
	}
	if request.FreshnessVersion > 1 || request.FreshnessVersion == 0 && request.Freshness != nil ||
		request.FreshnessVersion == 1 && (request.Operation != PublishReadiness && request.Operation != PublishApplyReceipt ||
			(request.Freshness != nil) != (request.Operation == PublishApplyReceipt)) {
		return request, fmt.Errorf("несовместимое доказательство freshness")
	}

	switch request.Operation {
	case ActivateArchiveDelta, AcknowledgeArchiveDelta, RecordArchiveAnchor, RetireActiveArchive, AcknowledgeOutcomeArchive, PublishRetentionBaseline, RetireMWS, RefreshRetention, RetireCheckpoint, LimitRecoveryDelivery, AttestCheckpoint, AttestRetentionCheckpoint, PublishCheckpointCopy, RegisterTransaction, RegisterAndAdmit, RegisterGeneration, PublishReadiness, AttestLearner, RequestAdmission, ChooseDecision, ResolveTransaction, CancelUngrantedRegistration, PublishApplyReceipt, ReleaseAdmission,
		MaintainRestartClose, MaintainDrain, MaintainAuthorize, MaintainCancel, MaintainExecute, MaintainComplete, AuthorizeReplacement, CancelReplacement, CompleteReplacement, PinRecovery, ReleaseRecovery, CancelRecovery:
	default:
		return request, fmt.Errorf("несовместимая операция транзакции")
	}
	if l := request.Lifecycle; l != nil && l.RecoveryAllocations != ([executionDomains]uint64{}) && request.Operation != MaintainRestartClose {
		return request, fmt.Errorf("несовместимые recovery allocations")
	}
	if l := request.Lifecycle; l != nil && l.Stop != (StopAuthority{}) {
		switch request.Operation {
		case MaintainRestartClose, MaintainDrain, MaintainAuthorize, MaintainCancel, MaintainExecute, MaintainComplete:
		default:
			return request, fmt.Errorf("несовместимое stop authority")
		}
	}
	if l := request.Lifecycle; l != nil &&
		(l.Allocate != (MemberBinding{}) || l.LegacyFloor != 0 || l.AllocationAfter != 0) &&
		(request.Operation != AuthorizeReplacement || l.Allocate == (MemberBinding{}) || l.NewMember != 0) {
		return request, fmt.Errorf("несовместимые поля allocation")
	}
	if ((checkpointOperation(request.Operation)) != (request.Checkpoint != nil)) || lifecycleOperation(request.Operation) != (request.Lifecycle != nil) || len(request.Material) > MaxWriteSetBytes {
		return request, fmt.Errorf("размер Write Set")
	}
	return request, nil
}

func (s *transactionState) transition(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	return s.transitionDecision(id, index, q, false, false)
}

func (s *transactionState) transitionDecision(id Identity, index uint64, q TransactionRequest, historical, replay bool) (TransactionOutcome, string, bool) {
	return s.transitionResolved(id, index, q, historical, replay, nil, nil)
}

func (s *transactionState) resolveTransaction(id protocol.TransactionID) (transactionRecord, bool, error) {
	r, found := s.records[id]
	if found || s.projectedArchive == nil {
		return r, found, nil
	}
	return s.projectedArchive.resolveID(id)
}

// admissionRejection сверяет общий fence и готовность для обоих переходов admission.
func (s *transactionState) admissionRejection(id Identity, origin Origin) string {
	if s.active != "" {
		return "admission_occupied"
	}
	if s.maintenance != nil && s.maintenance.Phase == "REPLACEMENT_AUTHORIZED" && s.maintenance.Target.Epoch == id.Epoch {
		return "membership_transition"
	}
	if s.draining(origin.Member) {
		return "participant_draining"
	}
	if !validOrigin(id, origin) {
		return "stale_epoch"
	}
	ready := s.readiness[origin.Member]
	if ready.Origin != origin {
		return "stale_generation"
	}
	if !ready.Ready || ready.Watermark != s.floor {
		return "insufficient_watermark"
	}
	if id.DynamicMembership {
		eligible := 0
		for _, voter := range id.Voters {
			proof := s.readiness[voter]
			if validOrigin(id, proof.Origin) && s.eligible(proof.Origin) {
				eligible++
			}
		}
		if eligible < 2 {
			return "insufficient_healthy_participants"
		}
	}
	return ""
}

func (s *transactionState) transitionResolved(id Identity, index uint64, q TransactionRequest, historical, replay bool, archived *transactionRecord, metrics *observability.Recorder) (TransactionOutcome, string, bool) {
	limit, budget := transactionLimits(id)
	reject := func(code string) (TransactionOutcome, string, bool) { return TransactionOutcome{}, code, false }
	if checkpointOperation(q.Operation) {
		return s.checkpointTransition(id, index, q)
	}
	if q.Operation == PublishRetentionBaseline || q.Operation == RetireMWS || q.Operation == RefreshRetention || q.Operation == RetireCheckpoint {
		return s.retentionTransition(id, index, q, replay)
	}
	if q.Operation == RecordArchiveAnchor {
		return s.recordArchiveAnchor(id, index, q)
	}
	if lifecycleOperation(q.Operation) {
		return s.lifecycle(id, index, q)
	}
	if q.Operation == RegisterTransaction || q.Operation == RegisterAndAdmit {
		if !validTransactionKey(q.Key) || q.Intent == ([32]byte{}) {
			return reject("invalid_request")
		}
		tx := transactionID(id.Cluster, q.Key)
		if q.Operation == RegisterAndAdmit && q.ID != "" {
			tx = q.ID
		}
		r, exists := s.records[tx]
		if archived != nil {
			r, exists = *archived, true
		}
		if exists {
			if r.Key != q.Key || r.Intent != q.Intent ||
				q.CancellationCommitment != ([32]byte{}) && r.Cancellation != (RegistrationCancellation{Owner: q.Origin, Commitment: q.CancellationCommitment}) {
				return reject("conflicting_key")
			}
			if q.Operation == RegisterAndAdmit {
				return reject("stale_grant")
			}
			return TransactionOutcome{ID: tx}, "", false
		}
		var cancellation RegistrationCancellation
		if q.CancellationCommitment != ([32]byte{}) {
			if !validOrigin(id, q.Origin) || !s.eligible(q.Origin) {
				return reject("cancellation_owner")
			}
			cancellation = RegistrationCancellation{Owner: q.Origin, Commitment: q.CancellationCommitment}
		}
		if len(s.records) >= limit || s.historyBytes >= budget || s.sequence >= maxTransactionSequence {
			return reject("capacity_exceeded")
		}
		out := TransactionOutcome{ID: tx}
		if q.Operation == RegisterAndAdmit {
			if s.readyPublicationActive(id, index) {
				return reject("ready_publication_occupied")
			}
			if code := s.admissionRejection(id, q.Origin); code != "" {
				return reject(code)
			}
			out.Grant = GrantToken{tx, q.Origin, index}
			out.RequiredWatermark = s.floor
			if q.Execution != nil {
				slot, ok := s.liveExecution(id, *q.Execution)
				if !ok || q.Origin != q.Execution.Owner || q.ID == "" {
					return reject("stale_execution")
				}
				out.SplitFloor = SplitFloorBinding{Version: 1, Execution: *q.Execution, ExecutionFloor: slot.Floor,
					FullTransactionID: q.FullTransactionID}
				if q.CaptureBound {
					if q.ID != ExecutionCaptureID(id.Cluster, q.Key.Scope, *q.Execution) || q.Key != executionCaptureKey(q.Key.Scope, *q.Execution) ||
						q.Intent != q.Execution.Intent {
						return reject("invalid_certification_evidence")
					}
					out.SplitFloor.CaptureGrant = q.Execution.Allocation
				}
				for _, prior := range s.records {
					if prior.SplitFloor != (SplitFloorBinding{}) && prior.SplitFloor.Execution == *q.Execution {
						return reject("stale_execution")
					}
				}
				if !out.ValidSplitFloor() || slot.Floor < s.materialFloor ||
					s.floor-slot.Floor > writeset.MaxCertificationPositions || s.historyBytes >= budget-completionReserve {
					return reject("invalid_certification_evidence")
				}
			}
			if q.PendingPredecessor != nil {
				if !q.CaptureBound || q.Execution == nil || !id.DynamicMembership || s.maintenance != nil ||
					s.sequence < out.SplitFloor.ExecutionFloor || s.sequence-out.SplitFloor.ExecutionFloor > writeset.MaxCertificationPositions ||
					s.historyBytes >= budget-2*completionReserve {
					return reject("invalid_certification_evidence")
				}
				if code := s.pendingWitness(id, q.Origin, *q.PendingPredecessor); code != "" {
					return reject(code)
				}
				out.VariantB, out.PendingPredecessor = true, *q.PendingPredecessor
				out.RequiredWatermark = s.sequence
				s.variantB = true
			} else if s.sequence != s.floor {
				return reject("admission_occupied")
			}
			s.active = tx
		}
		s.records[tx] = transactionRecord{TransactionOutcome: out, Key: q.Key, Intent: q.Intent, Cancellation: cancellation}
		return out, "", true
	}
	if q.Operation == RegisterGeneration || q.Operation == PublishReadiness || q.Operation == AttestLearner {
		return s.updateReadiness(id, q)
	}
	r, exists := s.records[q.ID]
	if archived != nil {
		r, exists = *archived, true
	}
	if !exists {
		return reject("invalid_identity")
	}
	if q.Operation == CancelUngrantedRegistration {
		if r.Grant.Index != 0 || r.Decision != "" {
			return reject("cancellation_state")
		}
		if r.Cancellation.Owner != q.Origin || !validOrigin(id, q.Origin) || !s.eligible(q.Origin) ||
			q.CancellationProof == ([32]byte{}) || CancellationCommitment(id.Cluster, r.Key, q.Origin, q.CancellationProof) != r.Cancellation.Commitment {
			return reject("cancellation_owner")
		}
		if s.historyBytes >= budget {
			return reject("capacity_exceeded")
		}
		// REVOKED до GRANT не имеет sequence, active grant или MWS.
		r.Decision, r.Reason, r.DecisionIndex, r.Released = Abort, "REVOKED", index, true
		s.records[r.ID] = r
		return r.TransactionOutcome, "", true
	}
	if q.Operation == RequestAdmission {
		if s.variantB && s.sequence != s.floor {
			return reject("admission_occupied")
		}
		if r.Grant.Index != 0 || r.Decision != "" {
			return reject("stale_grant")
		}
		if len(s.records) >= limit || s.historyBytes >= budget || s.sequence >= maxTransactionSequence {
			return reject("capacity_exceeded")
		}
		if s.readyPublicationActive(id, index) {
			return reject("ready_publication_occupied")
		}
		if code := s.admissionRejection(id, q.Origin); code != "" {
			return reject(code)
		}
		s.active = q.ID
		r.Grant = GrantToken{q.ID, q.Origin, index}
		r.RequiredWatermark = s.floor
	} else {
		if q.Token != r.Grant || q.Token.Index == 0 {
			return reject("stale_grant")
		}
		if q.Origin.Epoch != id.Epoch {
			return reject("stale_epoch")
		}
		if q.Operation == ResolveTransaction && r.Decision != "" ||
			q.Operation == ReleaseAdmission && r.Released {
			return r.TransactionOutcome, "", false
		}
		if q.Operation == ChooseDecision && r.Decision != "" {
			if r.SplitFloor != (SplitFloorBinding{}) && r.Reason != "REVOKED" {
				if certificationIntent(q) != r.CertificationIntent {
					return reject("conflicting_decision")
				}
				return r.TransactionOutcome, "", false
			}
			if q.Origin != r.Grant.Origin || q.Decision != r.Decision || r.Reason == "REVOKED" {
				return reject("stale_grant")
			}
			if q.Decision == Commit && (len(q.Material) == 0 || r.Fingerprint != q.Fingerprint ||
				r.FullTransactionID != q.FullTransactionID || (!r.RetiredMaterial && !bytes.Equal(r.Material, q.Material) || r.RetiredMaterial && sha256.Sum256(q.Material) != r.Fingerprint)) ||
				q.Decision == Abort && (r.Reason != q.Reason || len(q.Material) != 0) {
				return reject("conflicting_decision")
			}
			return r.TransactionOutcome, "", false
		}
		if q.Operation == PublishApplyReceipt && r.Released {
			for _, proof := range r.Receipts {
				if proof.ID != "" && proof == q.Receipt {
					return r.TransactionOutcome, "", false
				}
			}
		}
		pending := r.VariantB && s.pendingDecision(q.ID)
		if s.active != q.ID && !(pending && (q.Operation == PublishApplyReceipt || q.Operation == ReleaseAdmission)) {
			return reject("stale_grant")
		}
		switch q.Operation {
		case ChooseDecision, ResolveTransaction:
			if q.Operation == ChooseDecision && s.sequence >= maxTransactionSequence {
				return reject("sequence_exhausted")
			}
			if r.Decision != "" {
				return reject("stale_grant")
			}
			if q.Operation == ResolveTransaction {
				r.Decision, r.Reason = Abort, "REVOKED"
				r.DecisionIndex = index
				r.Released = true
				s.active = ""
				break
			}
			if q.Origin != r.Grant.Origin || s.readiness[q.Origin.Member].Origin != q.Origin {
				return reject("stale_generation")
			}
			if r.VariantB {
				if code := s.pendingWitness(id, r.Grant.Origin, r.PendingPredecessor); code != "" {
					return reject(code)
				}
			}
			if r.SplitFloor != (SplitFloorBinding{}) {
				if historical {
					return reject("invalid_certification_evidence")
				}
				switch code := s.certifySplitFloorObserved(id, r, q, metrics); code {
				case "":
					r.CertificationIntent = certificationIntent(q)
				case "certification_conflict":
					r.CertificationIntent = certificationIntent(q)
					q.Decision, q.Reason, q.Material = Abort, "CERTIFICATION", nil
				default:
					return reject(code)
				}
			} else if len(q.ReadDependencies) != 0 {
				return reject("invalid_certification_evidence")
			}
			if q.Decision == Commit {
				if !s.readiness[q.Origin.Member].Ready {
					return reject("stale_readiness")
				}
				if q.FullTransactionID < 3 || !historical && (len(q.Material) == 0 || sha256.Sum256(q.Material) != q.Fingerprint) {
					return reject("invalid_material")
				}
				r.FullTransactionID, r.Material, r.Fingerprint = q.FullTransactionID, q.Material, q.Fingerprint
				r.RetiredMaterial = historical
				r.MaterialSize = len(q.Material)
			} else if q.Decision != Abort || (q.Reason != "ROLLBACK" && q.Reason != "CERTIFICATION") || len(q.Material) != 0 {
				return reject("invalid_decision")
			}
			s.sequence++
			r.Decision, r.Reason, r.Sequence, r.DecisionIndex = q.Decision, q.Reason, s.sequence, index
			if r.VariantB {
				s.pending[s.sequence-s.floor-1] = r.ID
				s.active = ""
			}
			if q.Decision == Commit {
				r.Reason = ""
			}
		case PublishApplyReceipt:
			proof := q.Receipt
			if r.Decision != Commit || !validOrigin(id, proof.Origin) || !validName(proof.ID) ||
				proof.Sequence != r.Sequence || proof.DecisionIndex != r.DecisionIndex || proof.Watermark != r.Sequence ||
				proof.Fingerprint != r.Fingerprint {
				return reject("invalid_receipt")
			}
			if s.readiness[proof.Origin.Member].Origin != proof.Origin {
				return reject("stale_generation")
			}
			for i, m := range id.Voters {
				if m != proof.Origin.Member {
					if r.Receipts[i].ID == proof.ID {
						return reject("conflicting_receipt")
					}
					continue
				}
				old := r.Receipts[i]
				if old == proof {
					return r.TransactionOutcome, "", false
				}
				if old.Origin == proof.Origin || (old.ID != "" && old.ID == proof.ID) {
					return reject("conflicting_receipt")
				}
				r.Receipts[i] = proof
			}
			r.ReceiptCount = s.receiptCount(id, r)
		case ReleaseAdmission:
			if r.Decision == "" {
				return reject("decision_pending")
			}
			if pending && (r.Sequence != s.floor+1 || s.pending[0] != r.ID) {
				return reject("release_predecessor_pending")
			}
			if r.Decision == Commit && s.receiptCount(id, r) < 2 {
				return reject("insufficient_receipts")
			}
			s.advanceReleasedFreshness(id, r)
			r.Freshness = [3]ReceiptFreshness{}
			r.Released = true
			if pending {
				s.pending[0], s.pending[1] = s.pending[1], ""
			} else {
				s.active = ""
			}
			s.floor = r.Sequence
		}
	}
	s.records[q.ID] = r
	return r.TransactionOutcome, "", true
}

func (s *transactionState) receiptCount(id Identity, r transactionRecord) int {
	count := 0
	for _, proof := range r.Receipts {
		if proof.ID != "" && validOrigin(id, proof.Origin) && s.readiness[proof.Origin.Member].Origin == proof.Origin {
			count++
		}
	}
	return count
}

func (s *transactionState) recoveredLearner(id Identity) bool {
	proof := s.readiness[id.learner]
	return learnerOrigin(id, proof.Origin) && !proof.Ready && proof.EvidenceVersion > 0 && proof.Watermark == s.floor
}

func (s *transactionState) updateReadiness(id Identity, q TransactionRequest) (TransactionOutcome, string, bool) {
	out := TransactionOutcome{}
	learner := learnerOrigin(id, q.Origin)
	if !recoveryOrigin(id, q.Origin) {
		return out, "stale_epoch", false
	}
	old := s.readiness[q.Origin.Member]
	if q.Operation == RegisterGeneration {
		if s.draining(q.Origin.Member) && !s.stopRecovery(q.Origin.Member) {
			return out, "maintenance_occupied", false
		}
		if old.Origin == q.Origin {
			return out, "", false
		}
		if s.deliveryBlocks(q.Origin.Member) && !s.certifiedPin(q.Origin.Member).Certified {
			return out, "required_recovery_pin", false
		}
		if old.Origin.Generation != q.PriorGeneration || (old.Origin.Generation != q.Origin.Generation && s.usedGenerations[q.Origin.Generation]) {
			return out, "stale_generation", false
		}
		dynamic := slices.Contains(id.allocated[:], q.Origin.Member)
		if !dynamic && s.memberHighWater != 0 && strings.HasPrefix(q.Origin.Generation, "pg-dyn-") {
			return out, "stale_generation", false
		}
		if dynamic {
			next, err := NextAllocatedGeneration(q.Origin.Member, old.Origin.Generation)
			if err != nil || q.Origin.Generation != next ||
				old.Origin.Generation != "" && !strings.HasPrefix(old.Origin.Generation, "pg-dyn-") && !s.usedGenerations[old.Origin.Generation] {
				return out, "stale_generation", false
			}
		}
		if r := s.records[s.active]; r.Grant.Origin.Member == q.Origin.Member && r.Decision == "" && r.Grant.Origin.Epoch == id.Epoch {
			return out, "admission_occupied", false
		}
		if id.DevelopmentCapacity && s.historyBytes >= developmentHistoryBudget-completionReserve {
			return out, "capacity_exceeded", false
		}
		if !dynamic {
			s.usedGenerations[q.Origin.Generation] = true
		}
		if s.memberExecutionBusy(q.Origin.Member) {
			return out, "execution_occupied", false
		}
		delete(s.executionPermissions, q.Origin.Member)
		delete(s.atomicRetries, q.Origin.Member)
		s.readiness[q.Origin.Member] = Readiness{Origin: q.Origin}
		return out, "", true
	}
	if (q.Operation == AttestLearner) != learner || learner && q.Ready {
		return out, "invalid_readiness", false
	}
	if old.Origin != q.Origin {
		return out, "stale_generation", false
	}
	if q.Ready && s.deliveryBlocks(q.Origin.Member) {
		return out, "required_recovery_material", false
	}
	if q.Watermark != s.floor {
		return out, "insufficient_watermark", false
	}
	next := Readiness{Origin: q.Origin, Watermark: q.Watermark, EvidenceVersion: q.EvidenceVersion, Ready: q.Ready}
	if old.Origin == next.Origin && old.Ready == next.Ready && old.Watermark == next.Watermark && old.EvidenceVersion == next.EvidenceVersion && q.EvidenceVersion != 0 {
		return out, "", false
	}
	if q.EvidenceVersion <= old.EvidenceVersion {
		return out, "stale_readiness", false
	}
	if id.DevelopmentCapacity && s.historyBytes >= developmentHistoryBudget-completionReserve {
		return out, "capacity_exceeded", false
	}
	s.readiness[q.Origin.Member] = next
	return out, "", true
}
