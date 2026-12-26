package gcs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mmdb/src/observability"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const atomicRetryCommand = "operational-retry-v2"
const legacyAtomicRetryCommand = "atomic-admission-retry-v1"

func isOperationalRetry(kind string) bool {
	return kind == atomicRetryCommand || kind == legacyAtomicRetryCommand
}

type atomicRetryRequest struct {
	Postmaster int64 `json:",omitempty"`
	Phase      string
	Execution  uint8  `json:",omitempty"`
	Runtime    uint64 `json:",omitempty"`
	Owner      Origin
	Slot       uint64
	Previous   uint64
	Intent     [32]byte
	Admission  string `json:",omitempty"`
}

type atomicRetrySlot struct {
	Version       uint8    `json:",omitempty"`
	Runtime       uint64   `json:",omitempty"`
	RuntimeIntent [32]byte `json:",omitzero"`
	Owner         Origin
	Number        uint64
	Intent        [32]byte
	Closed        bool
	Result        *Result `json:",omitempty"`
}

func decodeAtomicRetry(body string) (atomicRetryRequest, error) {
	var req atomicRetryRequest
	if json.Unmarshal([]byte(body), &req) != nil {
		return req, fmt.Errorf("неверная команда retry admission")
	}
	canonical, err := json.Marshal(req)
	if err != nil || string(canonical) != body || req.Intent == ([32]byte{}) {
		return req, fmt.Errorf("неканоническая команда retry admission")
	}
	if req.Execution != 0 {
		return req, validateExecutionRetry(req)
	}
	if req.Postmaster != 0 {
		return req, fmt.Errorf("postmaster допустим только для execution")
	}
	switch req.Phase {
	case "ready-open", "ready-publish", "ready-close":
		if req.Runtime != 0 && req.Slot > 0 && req.Admission == "" {
			return req, nil
		}
	case "reserve", "fence":
		if req.Slot == 0 && req.Admission == "" {
			return req, nil
		}
	case "execute":
		q, err := decodeTransaction(req.Admission)
		if req.Slot > 0 && err == nil && sha256.Sum256([]byte(req.Admission)) == req.Intent && operationalOwner(q, req.Owner) {
			return req, nil
		}
	case "abandon-admission":
		q, err := decodeTransaction(req.Admission)
		if err == nil && q.Operation == RegisterAndAdmit && operationalOwner(q, req.Owner) &&
			sha256.Sum256([]byte(req.Admission)) == req.Intent {
			return req, nil
		}
	case "close":
		if req.Slot > 0 && req.Admission == "" {
			return req, nil
		}
	}
	return req, fmt.Errorf("неверная форма retry admission")
}

func operationalOwner(q TransactionRequest, owner Origin) bool {
	switch q.Operation {
	case RegisterAndAdmit:
		return q.Origin == owner && q.ID == "" && q.Token == (GrantToken{})
	case ChooseDecision:
		return q.Origin == owner && q.ID != "" && q.Token.Origin == owner
	case PublishApplyReceipt:
		return q.Origin == owner && q.Receipt.Origin == owner && q.ID != ""
	case ReleaseAdmission, ResolveTransaction:
		return q.Origin.Epoch == owner.Epoch && (q.Origin.Member == 0 || q.Origin == owner) && q.ID != ""
	case PublishReadiness:
		return q.Origin == owner && q.ID == ""
	default:
		return false
	}
}

// applyAtomicRetry хранит не более одного выданного номера и результата на voter.
// Номер выделяется committed позицией, когда RSM принимает reserve.
func (m *machine) applyAtomicRetry(id Identity, e *pb.Entry, c Command) (*record, error) {
	req, _ := decodeAtomicRetry(c.Value)
	defer beginOperationalApplyMeasurement(req.Phase, req.Admission)()
	index := e.GetIndex()
	var version uint8
	if c.Type == atomicRetryCommand {
		version = 2
	}
	result := &record{command: c, transient: true, result: Result{ID: c.ID, Index: index, Term: e.GetTerm()}}
	reject := func(code string) (*record, error) {
		m.applied = index
		result.result.Rejection = code
		return result, nil
	}
	if m.membership.Epoch != m.identity.Epoch && m.membership.Operation.Authorization == 0 {
		return reject("membership_epoch_pending")
	}
	t := m.transactions
	if !validOrigin(id, req.Owner) || t.readiness[req.Owner.Member].Origin != req.Owner {
		return reject("stale_generation")
	}
	if req.Execution != 0 {
		if version != 2 {
			return reject("stale_execution")
		}
		return m.applyExecutionRetry(id, index, req, result, reject)
	}
	if version == 2 && (req.Phase == "ready-open" || req.Phase == "ready-publish" || req.Phase == "ready-close") {
		return m.applyReadyPublication(id, index, req, result, reject)
	}
	slot := t.atomicRetries[req.Owner.Member]
	if req.Phase != "fence" && slot.Runtime != req.Runtime {
		return reject("stale_producer")
	}
	switch req.Phase {
	case "fence":
		if version != 2 || req.Runtime != 0 {
			return reject("stale_producer")
		}
		if slot.RuntimeIntent == req.Intent && slot.Owner == req.Owner && slot.Runtime != 0 {
			result.result.Index = slot.Runtime
			break
		}
		if req.Previous != slot.Number {
			return reject("stale_retry")
		}
		// Владелец локального runtime lock меняет incarnation через Raft.
		// Выбранный COMMIT этим переходом никогда не изменяется.
		t.fenceExecution(req.Owner.Member, index)
		t.revokeOperationalGrant(index, req.Owner)
		if ready := t.readiness[req.Owner.Member]; ready.Runtime != 0 {
			ready.Ready, ready.Runtime, ready.ReleaseReceipt = false, 0, ""
			t.readiness[req.Owner.Member] = ready
		}
		if t.atomicRetries == nil {
			t.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
		}
		t.atomicRetries[req.Owner.Member] = atomicRetrySlot{Version: version, Owner: req.Owner, Number: index,
			Intent: req.Intent, Runtime: index, RuntimeIntent: req.Intent, Closed: true}
	case "reserve":
		// Commit index закрывающего перехода ограничивает будущие allocation.
		if slot.Number != 0 && !slot.Closed {
			if slot.Version != version || slot.Owner != req.Owner || slot.Intent != req.Intent {
				return reject("retry_slot_occupied")
			}
			result.result.Index = slot.Number
			break
		}
		if req.Previous != slot.Number || slot.Number != 0 && slot.Intent == req.Intent {
			return reject("stale_retry")
		}
		slot = atomicRetrySlot{Version: version, Owner: req.Owner, Number: index, Intent: req.Intent, Runtime: slot.Runtime, RuntimeIntent: slot.RuntimeIntent}
		if t.atomicRetries == nil {
			t.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
		}
		t.atomicRetries[req.Owner.Member] = slot
	case "close":
		if slot.Version != version || slot.Owner != req.Owner || slot.Number != req.Slot || slot.Intent != req.Intent {
			return reject("stale_retry")
		}
		if slot.Result == nil && !slot.Closed {
			return reject("retry_not_completed")
		}
		slot.Result, slot.Closed = nil, true
		t.atomicRetries[req.Owner.Member] = slot
	case "abandon-admission":
		if version != 2 || req.Previous != slot.Number && (slot.Intent != req.Intent || slot.Owner != req.Owner) {
			return reject("stale_retry")
		}
		if slot.Intent == req.Intent && slot.Owner == req.Owner && slot.Version == version {
			q, _ := decodeTransaction(req.Admission)
			if t.active == operationalRequestID(id, q, slot.Number) {
				t.revokeOperationalGrant(index, req.Owner)
			}
			slot.Closed, slot.Result = true, nil
		} else {
			if slot.Owner != req.Owner || !slot.Closed {
				return reject("stale_retry")
			}
			// Старый reserve уже не сможет использовать прежний predecessor.
			slot.Number, slot.Intent = index, req.Intent
		}
		t.atomicRetries[req.Owner.Member] = slot
	case "execute":
		if slot.Version != version || slot.Owner != req.Owner || slot.Number != req.Slot || slot.Closed {
			return reject("stale_retry")
		}
		if slot.Intent != req.Intent {
			return reject("conflicting_key")
		}
		if slot.Result != nil {
			result.result = *slot.Result
			break
		}
		q, _ := decodeTransaction(req.Admission)
		if version == 0 {
			if err := m.applyLegacyAdmissionRetry(id, index, q, result); err != nil {
				return nil, err
			}
		} else {
			m.applyOperationalTransition(id, index, slot.Number, slot.Runtime, q, &result.result)
		}
		slot.Result = &result.result
		t.atomicRetries[req.Owner.Member] = slot
	}
	m.applied = index
	return result, nil
}

func (t *transactionState) revocableOperationalGrant(owner Origin) bool {
	row, exists := t.records[t.active]
	return exists && row.AtomicAllocation != 0 && row.Grant.Origin == owner && row.Decision == ""
}

func (t *transactionState) revokeOperationalGrant(index uint64, owner Origin) {
	if !t.revocableOperationalGrant(owner) {
		return
	}
	row := t.records[t.active]
	row.Decision, row.Reason, row.DecisionIndex, row.Released = Abort, "REVOKED", index, true
	row.AtomicDecision = index
	t.records[row.ID] = row
	t.active = ""
}

// applyLegacyAdmissionRetry читает WAL первого локального trial без
// переинтерпретации ранее выданных global transaction IDs.
func (m *machine) applyLegacyAdmissionRetry(id Identity, index uint64, q TransactionRequest, result *record) error {
	t := m.transactions
	c := result.command
	var previous *transactionRecord
	if _, exists := m.records[c.ID]; exists {
		result.result.Rejection = "conflicting_key"
		return nil
	}
	if t.projectedArchive != nil {
		_, exists, row, _, err := t.projectedArchive.resolveApply(c.ID, transactionID(id.Cluster, q.Key), "", RegisterAndAdmit)
		if err != nil {
			return err
		}
		if exists {
			result.result.Rejection = "conflicting_key"
			return nil
		}
		previous = row
	}
	out, code, changed := t.transitionResolved(id, index, q, false, false, previous, nil)
	result.result.Transaction, result.result.Rejection = &out, code
	if changed {
		retained := record{command: c, result: result.result}
		retained.command.Type = transactionCommand
		req, _ := decodeAtomicRetry(c.Value)
		retained.command.Value = req.Admission
		m.records[c.ID] = retained
		m.updatedAtomicRecords = append(m.updatedAtomicRecords, retained)
		t.historyBytes += retainedTransactionBytes(m.identity, retained.command, retained.result)
	}
	return nil
}

func (m *machine) applyOperationalTransition(id Identity, index, allocation, runtime uint64, q TransactionRequest, result *Result) {
	t := m.transactions
	if q.Operation == RegisterAndAdmit {
		q.ID = operationalRequestID(id, q, allocation)
	}
	var out TransactionOutcome
	var code string
	var changed bool
	if q.ID != "" && q.Operation != RegisterAndAdmit && t.records[q.ID].AtomicAllocation == 0 {
		code = "stale_retry"
	} else {
		out, code, changed = t.transitionResolved(id, index, q, false, false, nil, m.metrics)
	}
	if code == "" && q.FreshnessVersion == 1 {
		switch q.Operation {
		case PublishReadiness:
			if changed && q.Ready {
				ready := t.readiness[q.Origin.Member]
				ready.Runtime = runtime
				t.readiness[q.Origin.Member] = ready
			}
		case PublishApplyReceipt:
			t.attachReceiptFreshness(id, q, runtime)
		}
	}

	if q.Operation == RegisterAndAdmit && q.Execution != nil && q.Origin.Member == id.Member && code != "" {
		m.metrics.Add(observability.FinalizeEvents, "rejected", 1)
	}
	result.Transaction, result.Rejection = &out, code
	if changed && q.ID != "" {
		row := t.records[q.ID]
		if q.Operation == RegisterAndAdmit {
			row.AtomicAllocation = allocation
		} else if q.Operation == ChooseDecision || q.Operation == ResolveTransaction && row.DecisionIndex == index {
			row.AtomicDecision = allocation
		}
		t.records[q.ID] = row
	}
}

type finalizeTraceKey struct{}
type executionTraceKey struct{}

// WithExecutionTrace связывает попытку с командой только в локальном журнале.
func WithExecutionTrace(ctx context.Context, pid int) context.Context {
	return context.WithValue(ctx, executionTraceKey{}, pid)
}
func (s *Service) atomicRetry(ctx context.Context, req atomicRetryRequest) (Result, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Result{}, err
	}
	cmd := s.txCommand(CommandID(fmt.Sprintf("atomic-retry-%x", sha256.Sum256(body))), atomicRetryCommand, string(body))
	if req.Execution != 0 && s.config.Logger != nil {
		if pid, ok := ctx.Value(executionTraceKey{}).(int); ok {
			s.config.Logger.Info("execution_command", "pid", pid, "phase", req.Phase, "id", cmd.ID)
		}
	}
	if a, ok := ctx.Value(finalizeTraceKey{}).(uint64); ok && s.config.Logger != nil {
		s.config.Logger.Info("finalize_command", "allocation", a, "id", cmd.ID, "phase", req.Phase)
	}
	res, err := s.awaitTransaction(ctx, cmd)
	if err == nil && res.Rejection != "" {
		err = foundation.Wrap(foundation.Kind(res.Rejection), "gcs.atomic_retry", nil)
	}
	return res, err
}

// EnsureOperationalRuntime вызывается владельцем локального runtime lock.
// Повтор при restart только GCS сохраняет ту же incarnation.
func (s *Service) EnsureOperationalRuntime(ctx context.Context, owner Origin, incarnation string) error {
	if current := s.atomicOwner.Load(); current != nil && *current == owner && s.atomicRuntime.Load() != 0 {
		return nil
	}
	if owner.Member != s.config.Member || incarnation == "" {
		return foundation.Wrap(foundation.InvalidIdentity, "gcs.atomic_retry.runtime_owner", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return err
	}
	slot, err := call(s, ctx, false, func(l *loop) (atomicRetrySlot, error) {
		return l.transactions.atomicRetries[owner.Member], nil
	})
	if err != nil {
		return err
	}
	intent := sha256.Sum256([]byte("mmdb-runtime-incarnation-v1\x00" + incarnation))
	if slot.Runtime != 0 && slot.Owner == owner && slot.RuntimeIntent == intent {
		s.atomicRuntime.Store(slot.Runtime)
		s.atomicOwner.Store(&owner)
		return nil
	}
	r, err := s.atomicRetry(ctx, atomicRetryRequest{Phase: "fence", Owner: owner, Previous: slot.Number, Intent: intent})
	if err == nil {
		s.atomicRuntime.Store(r.Index)
		s.atomicOwner.Store(&owner)
	}
	return err
}

// AbandonOperationalAdmission используется только до отправки GRANT backend.
// Решение об отсутствии эффекта принимает RSM, сериализуя abandon с execute.
func (s *Service) AbandonOperationalAdmission(ctx context.Context, q TransactionRequest) error {
	body, err := json.Marshal(q)
	if err != nil {
		return err
	}
	unlock, err := s.lockOperationalAttempt(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	err = s.abandonOperationalAdmission(ctx, q.Origin, string(body))
	if operationalCloseComplete(err) && s.atomicPending != nil && s.atomicPending.body == string(body) {
		s.atomicPending = nil
	}
	return err
}

func (s *Service) abandonOperationalAdmission(ctx context.Context, owner Origin, body string) error {
	slot, err := call(s, ctx, false, func(l *loop) (atomicRetrySlot, error) {
		return l.transactions.atomicRetries[owner.Member], nil
	})
	if err != nil {
		return err
	}
	_, err = s.atomicRetry(ctx, atomicRetryRequest{Phase: "abandon-admission", Owner: owner,
		Runtime: s.atomicRuntime.Load(), Previous: slot.Number, Intent: sha256.Sum256([]byte(body)), Admission: body})
	return err
}

type operationalAttempt struct {
	request   atomicRetryRequest
	body      string
	admission bool
	operation TransactionOperation
}

func (s *Service) lockOperationalAttempt(ctx context.Context) (func(), error) {
	select {
	case s.atomicGate <- struct{}{}:
		return func() { <-s.atomicGate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// AtomicOperation выделяет, исполняет и закрывает один ограниченный retry slot.
// При UNKNOWN slot остаётся в authoritative state.
func (s *Service) AtomicOperation(ctx context.Context, q TransactionRequest) (TransactionOutcome, error) {
	if q.PendingPredecessor != nil || q.CaptureBound || q.Execution != nil || len(q.ReadDependencies) != 0 {
		return TransactionOutcome{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.split_floor.capture", nil)
	}
	return s.operationalTransaction(ctx, q, q.Origin)
}

func (s *Service) operationalTransaction(ctx context.Context, q TransactionRequest, owner Origin) (TransactionOutcome, error) {
	return s.operationalTransactionAt(ctx, q, owner, 0)
}

// OperationalRuntime возвращает incarnation локального producer, если fence
// для данного origin уже применён.
func (s *Service) OperationalRuntime(owner Origin) uint64 {
	if current := s.atomicOwner.Load(); current == nil || *current != owner {
		return 0
	}
	return s.atomicRuntime.Load()
}

// AdvanceOperationalReadiness применяет существующую READY только в той
// incarnation, в которой получено свежее локальное доказательство.
func (s *Service) AdvanceOperationalReadiness(ctx context.Context, q TransactionRequest, runtime uint64) error {
	if runtime == 0 || q.Operation != PublishReadiness || !q.Ready {
		return foundation.Wrap(foundation.InvalidIdentity, "gcs.readiness.freshness_runtime", nil)
	}
	_, err := s.operationalTransactionAt(ctx, q, q.Origin, runtime)
	return err
}

func (s *Service) operationalTransactionAt(ctx context.Context, q TransactionRequest, owner Origin, expectedRuntime uint64) (TransactionOutcome, error) {
	if s.config.OperationalTrial && s.atomicRuntime.Load() == 0 {
		return TransactionOutcome{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.atomic_retry.runtime_pending", nil)
	}
	body, err := json.Marshal(q)
	if err != nil {
		return TransactionOutcome{}, err
	}
	unlock, err := s.lockOperationalAttempt(ctx)
	if err != nil {
		return TransactionOutcome{}, err
	}
	defer unlock()
	runtime := s.atomicRuntime.Load()
	if expectedRuntime != 0 && (runtime != expectedRuntime || s.OperationalRuntime(owner) != expectedRuntime) {
		return TransactionOutcome{}, foundation.Wrap(foundation.StaleState, "gcs.readiness.freshness_runtime", nil)
	}
	if ack := s.atomicAck.Load(); ack != nil {
		if ack.Owner == owner && ack.Runtime == s.atomicRuntime.Load() {
			if _, err := s.atomicRetry(ctx, *ack); !operationalCloseComplete(err) {
				return TransactionOutcome{}, err
			}
		}
		s.atomicAck.CompareAndSwap(ack, nil)
	}
	if pending := s.atomicPending; pending != nil {
		if pending.request.Owner == owner && pending.request.Runtime == s.atomicRuntime.Load() {
			if pending.body == string(body) {
				return s.finishOperationalAttempt(ctx, pending)
			}
			// UNKNOWN до доставки admission не даёт разрешения выдать GRANT
			// прежнему backend. Для остальных операций воспроизводим только
			// прежний intent (например, receipt с уже проверенным evidence).
			if pending.admission {
				if err := s.abandonOperationalAdmission(ctx, owner, pending.body); !operationalCloseComplete(err) {
					return TransactionOutcome{}, err
				}
			} else {
				_, err := s.finishOperationalAttempt(ctx, pending)
				if s.atomicPending != nil || s.atomicAck.Load() != nil {
					if err == nil {
						err = foundation.Wrap(foundation.TemporaryUnavailable, "gcs.atomic_retry.close_pending", nil)
					}
					return TransactionOutcome{}, err
				}
			}
		}
		s.atomicPending = nil
	}
	// Локальная позиция задаёт лишь expected allocation. Сам reserve
	// проверяет её при apply, поэтому отдельный read barrier не нужен.
	slot, err := call(s, ctx, false, func(l *loop) (atomicRetrySlot, error) {
		return l.transactions.atomicRetries[owner.Member], nil
	})
	if err != nil {
		return TransactionOutcome{}, err
	}
	attempt := &operationalAttempt{body: string(body), admission: q.Operation == RegisterAndAdmit, operation: q.Operation,
		request: atomicRetryRequest{Phase: "reserve", Owner: owner, Runtime: runtime,
			Previous: slot.Number, Intent: sha256.Sum256(body)}}
	s.atomicPending = attempt
	return s.finishOperationalAttempt(ctx, attempt)
}

func (s *Service) finishOperationalAttempt(ctx context.Context, attempt *operationalAttempt) (TransactionOutcome, error) {
	req := &attempt.request
	if req.Slot == 0 {
		reserved, err := s.traceOperationalStep(ctx, *req, attempt.operation)
		if err != nil {
			if !operationalResultUncertain(ctx, err) {
				s.atomicPending = nil
			}
			return TransactionOutcome{}, err
		}
		req.Phase, req.Slot, req.Admission = "execute", reserved.Index, attempt.body
	}
	result, err := s.traceOperationalStep(ctx, *req, attempt.operation)
	if result.Transaction == nil {
		if !operationalResultUncertain(ctx, err) {
			s.atomicPending = nil
		}
		return TransactionOutcome{}, err
	}
	s.atomicPending = nil
	closeReq := *req
	closeReq.Phase, closeReq.Admission = "close", ""
	s.atomicAck.Store(&closeReq)
	if _, closeErr := s.traceOperationalStep(ctx, closeReq, attempt.operation); operationalCloseComplete(closeErr) {
		s.atomicAck.CompareAndSwap(&closeReq, nil)
	}
	return *result.Transaction, err
}

// Измеряем ожидание прикладного результата Raft без SQL и материала MWS.
func (s *Service) traceOperationalStep(ctx context.Context, req atomicRetryRequest, op TransactionOperation) (Result, error) {
	start := time.Now()
	result, err := s.atomicRetry(ctx, req)
	if logger := s.config.Logger; logger != nil {
		logger.Debug("operational_agreement", "operation", op, "phase", req.Phase, "runtime", req.Runtime,
			"slot", req.Slot, "index", result.Index, "elapsed_ns", time.Since(start).Nanoseconds(),
			"failure", foundation.Classify(err))
	}
	return result, err
}

func operationalResultUncertain(ctx context.Context, err error) bool {
	kind := foundation.Classify(err)
	return ctx.Err() != nil || kind == foundation.UnknownCommandOutcome || kind == foundation.TemporaryUnavailable
}

// Старый slot мог уже закрыться на другом proposer либо исчезнуть
// после действующего fence. В обоих случаях локальный ACK больше не нужен.
func operationalCloseComplete(err error) bool {
	return err == nil || foundation.Classify(err) == "stale_retry" || foundation.Classify(err) == "stale_producer"
}

func operationalRequestID(id Identity, q TransactionRequest, allocation uint64) protocol.TransactionID {
	if q.CaptureBound {
		return ExecutionCaptureID(id.Cluster, q.Key.Scope, *q.Execution)
	}
	return operationalTransactionID(id.Cluster, q.Key, allocation)
}
