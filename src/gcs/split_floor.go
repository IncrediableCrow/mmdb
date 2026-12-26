package gcs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mmdb/src/observability"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/postgres/writeset"
)

// SplitFloorBinding связывает согласованный finalization grant с исходной
// PostgreSQL транзакцией. Finalization floor остаётся в RequiredWatermark.
type SplitFloorBinding struct {
	Version           uint8
	CaptureGrant      uint64 `json:",omitempty"`
	Execution         ExecutionToken
	ExecutionFloor    uint64
	FullTransactionID uint64
}

func (s *transactionState) liveExecution(id Identity, token ExecutionToken) (executionSlot, bool) {
	if !id.DynamicMembership || token.Domain == 0 || token.Domain > executionDomains || !validOrigin(id, token.Owner) {
		return executionSlot{}, false
	}
	slot := s.executionPermissions[token.Owner.Member][token.Domain-1]
	runtime := s.atomicRetries[token.Owner.Member]
	return slot, slot.Number != 0 && slot.Number == token.Allocation && slot.Owner == token.Owner &&
		slot.Runtime == token.Runtime && slot.Runtime != 0 && slot.Intent == token.Intent &&
		slot.Granted != 0 && slot.Revoked == 0 && slot.Closed == 0 &&
		runtime.Owner == token.Owner && runtime.Runtime == token.Runtime
}

// MaterialFloor возвращает floor из исходного MWS. RequiredWatermark по-прежнему
// задаёт предшественника ordered apply и продвижения непрерывного prefix.
func (o TransactionOutcome) MaterialFloor() uint64 {
	if o.SplitFloor != (SplitFloorBinding{}) {
		return o.SplitFloor.ExecutionFloor
	}
	return o.RequiredWatermark
}

// MaterialGrant возвращает allocation, которым связан MWS до согласования slot.
func (o TransactionOutcome) MaterialGrant() uint64 {
	if o.SplitFloor.CaptureGrant != 0 {
		return o.SplitFloor.CaptureGrant
	}
	return o.Grant.Index
}
func (r transactionRecord) materialBinding() writeset.Binding {
	o := r.Grant.Origin
	return writeset.Binding{ID: string(r.ID), Grant: r.MaterialGrant(), Member: uint64(o.Member), Epoch: uint64(o.Epoch),
		Generation: o.Generation, FullTransactionID: r.FullTransactionID, Floor: r.MaterialFloor()}
}

// ValidSplitFloor проверяет согласованность versioned binding с grant.
func (o TransactionOutcome) ValidSplitFloor() bool {
	b := o.SplitFloor
	if b == (SplitFloorBinding{}) {
		return true
	}
	return b.Version == 1 && b.ExecutionFloor <= o.RequiredWatermark && uint32(b.FullTransactionID) >= 3 &&
		b.Execution.Owner == o.Grant.Origin && b.Execution.Domain > 0 && b.Execution.Domain <= executionDomains &&
		b.Execution.Runtime > 0 && b.Execution.Runtime < b.Execution.Allocation &&
		(b.CaptureGrant == 0 || b.CaptureGrant == b.Execution.Allocation) && b.Execution.Allocation < o.Grant.Index && b.Execution.Intent != ([32]byte{})
}

func (s *transactionState) certifySplitFloorObserved(id Identity, r transactionRecord, q TransactionRequest, metrics *observability.Recorder) string {
	if metrics == nil {
		return s.certifySplitFloor(id, r, q, metrics)
	}
	start := time.Now()
	code := s.certifySplitFloor(id, r, q, metrics)
	metrics.Observe("certification", time.Since(start))
	result := "invalid"
	switch code {
	case "":
		result = "pass"
	case "stale_execution":
		result = "stale"
	case "certification_conflict":
		result = "conflict"
	}
	metrics.Add(observability.Certification, result, 1)
	return code
}

func (s *transactionState) certifySplitFloor(id Identity, r transactionRecord, q TransactionRequest, metrics *observability.Recorder) string {
	b := r.SplitFloor
	slot, ok := s.liveExecution(id, b.Execution)
	if !ok || slot.Floor != b.ExecutionFloor {
		return "stale_execution"
	}
	frontier := s.floor
	if r.VariantB {
		frontier = s.sequence
	}
	if len(q.ReadDependencies) == 0 || q.Decision != Commit || q.FullTransactionID != b.FullTransactionID || frontier != r.RequiredWatermark ||
		b.ExecutionFloor < s.materialFloor || b.ExecutionFloor > frontier ||
		frontier-b.ExecutionFloor > writeset.MaxCertificationPositions {
		return "invalid_certification_evidence"
	}
	suffix := make([]writeset.ReleasedPosition, frontier-b.ExecutionFloor)
	for _, prior := range s.records {
		if prior.Sequence <= b.ExecutionFloor || prior.Sequence > frontier {
			continue
		}
		i := prior.Sequence - b.ExecutionFloor - 1
		if suffix[i].Sequence != 0 || !prior.Released && !(r.VariantB && s.pendingDecision(prior.ID)) || prior.RetiredMaterial ||
			prior.RequiredWatermark != prior.Sequence-1 || prior.Grant.Index == 0 || prior.DecisionIndex <= prior.Grant.Index {
			return "invalid_certification_evidence"
		}
		switch prior.Decision {
		case Abort:
			suffix[i] = writeset.ReleasedPosition{Sequence: prior.Sequence, NoEffect: true,
				Bytes: prior.Material, Digest: prior.Fingerprint}
		case Commit:
			suffix[i] = writeset.ReleasedPosition{Sequence: prior.Sequence,
				Binding: prior.materialBinding(), Bytes: prior.Material, Digest: prior.Fingerprint}
		default:
			return "invalid_certification_evidence"
		}
	}
	r.FullTransactionID = q.FullTransactionID
	var conflict writeset.ConflictClass
	if metrics != nil {
		metrics.Add(observability.CertificationSuffix, "", uint64(len(suffix)))
		for _, dep := range q.ReadDependencies {
			shape := "exact_key"
			if dep.WholeRelation {
				shape = "relation"
			}
			metrics.Add(observability.CertificationDependencies, shape, 1)
		}
	}
	err := writeset.CertifyObserved(q.Material, q.Fingerprint, r.materialBinding(), frontier, q.ReadDependencies, suffix, &conflict)
	if errors.Is(err, writeset.ErrCertificationConflict) {
		metrics.Add(observability.CertificationConflicts, string(conflict), 1)
		return "certification_conflict"
	}
	if err != nil {
		return "invalid_certification_evidence"
	}
	return ""
}

func certificationIntent(q TransactionRequest) [32]byte {
	body, _ := json.Marshal(q)
	return sha256.Sum256(body)
}

func (s *transactionState) executionHasCommit(token ExecutionToken) bool {
	for _, row := range s.records {
		if row.SplitFloor != (SplitFloorBinding{}) && row.SplitFloor.Execution == token && row.Decision == Commit {
			return true
		}
	}
	return false
}

// ExecutionCaptureID вычисляет идентичность collector до finalization.
func ExecutionCaptureID(cluster protocol.ClusterID, scope TransactionScope, token ExecutionToken) protocol.TransactionID {
	return operationalTransactionID(cluster, executionCaptureKey(scope, token), token.Allocation)
}
func executionCaptureKey(scope TransactionScope, token ExecutionToken) TransactionKey {
	return TransactionKey{Scope: scope, Key: hex.EncodeToString(token.Intent[:])}
}

// FinalizeExecution занимает действующий единственный slot. Доверенный IPC
// передаёт token только от соединения, которому adapter выдал permission.
func (s *Service) FinalizeExecution(ctx context.Context, scope TransactionScope, token ExecutionToken, xid uint64) (TransactionOutcome, error) {
	if !s.config.ExecutionTrial || token.Owner.Member != s.config.Member || uint32(xid) < 3 {
		return TransactionOutcome{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.split_floor.finalize", nil)
	}
	q := TransactionRequest{Operation: RegisterAndAdmit, Origin: token.Owner, Execution: &token,
		Key: executionCaptureKey(scope, token), Intent: token.Intent, FullTransactionID: xid, CaptureBound: true}
	if s.config.VariantBTrial {
		if err := s.transactionBarrier(ctx); err != nil {
			return TransactionOutcome{}, err
		}
		witness, err := call(s, ctx, false, func(l *loop) (PendingPredecessor, error) {
			t := l.transactions
			id := l.membership.identity(s.config.Identity)
			if _, ok := t.liveExecution(id, token); !ok {
				return PendingPredecessor{}, foundation.Wrap(foundation.StaleState, "gcs.pending.execution", nil)
			}
			w := t.predecessorHint(token.Owner)
			if code := t.pendingWitness(id, token.Owner, w); code != "" {
				return PendingPredecessor{}, foundation.Wrap(foundation.Kind(code), "gcs.pending.witness", nil)
			}
			return w, nil
		})
		if err != nil {
			return TransactionOutcome{}, err
		}
		q.PendingPredecessor = &witness
	}
	if performanceTrace {
		ctx = context.WithValue(ctx, finalizeTraceKey{}, token.Allocation)
	}
	return s.operationalTransactionAt(ctx, q, token.Owner, token.Runtime)
}

// DecideExecution проверяет exact активный grant и immutable bytes в RSM.
func (s *Service) DecideExecution(ctx context.Context, live TransactionOutcome, data []byte, digest [32]byte, reads []writeset.ReadDependency) (TransactionOutcome, error) {
	b := live.SplitFloor
	if !s.config.ExecutionTrial || b.CaptureGrant == 0 || !live.ValidSplitFloor() ||
		b.Execution.Owner.Member != s.config.Member || len(reads) == 0 {
		return TransactionOutcome{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.split_floor.decide", nil)
	}
	q := TransactionRequest{Operation: ChooseDecision, ID: live.ID, Token: live.Grant, Origin: b.Execution.Owner,
		Decision: Commit, FullTransactionID: b.FullTransactionID, Material: data, Fingerprint: digest, ReadDependencies: reads}
	return s.operationalTransactionAt(ctx, q, b.Execution.Owner, b.Execution.Runtime)
}
