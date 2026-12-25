package gcs

import (
	"context"
	"fmt"
	"strconv"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// Каждый voter имеет два независимых домена. Обычный retry slot сохраняется
// отдельно для завершения исходного COMMIT и strict RELEASE.
const executionDomains = 2

type executionSlot struct {
	Postmaster int64 `json:",omitempty"`
	Owner      Origin
	Runtime    uint64
	Number     uint64
	Intent     [32]byte
	Floor      uint64
	Granted    uint64
	Revoked    uint64
	Closed     uint64
}

func validateExecutionRetry(req atomicRetryRequest) error {
	if req.Execution <= executionDomains && req.Runtime != 0 && req.Admission == "" {
		switch req.Phase {
		case "reserve", "resolve-reserve":
			if req.Slot == 0 && req.Postmaster >= 0 {
				return nil
			}
		case "restart-close":
			if req.Slot != 0 && req.Previous == 0 && req.Postmaster > 0 {
				return nil
			}
		case "execute", "revoke", "close":
			if req.Slot != 0 && req.Previous == 0 && req.Postmaster == 0 {
				return nil
			}
		}
	}
	return fmt.Errorf("неверная форма retry execution")
}

func (s *transactionState) memberExecutionBusy(member protocol.MemberID) bool {
	for _, slot := range s.executionPermissions[member] {
		if slot.Number != 0 && slot.Closed == 0 {
			return true
		}
	}
	return false
}

func (s *transactionState) executionBusy() bool {
	for member := range s.executionPermissions {
		if s.memberExecutionBusy(member) {
			return true
		}
	}
	return false
}

func (s *transactionState) quiescent() bool {
	return s.active == "" && s.pending[0] == "" && !s.executionBusy()
}

func (s *transactionState) fenceExecution(member protocol.MemberID, index uint64) {
	domains, ok := s.executionPermissions[member]
	if !ok {
		return
	}
	for i, slot := range domains {
		if slot.Number != 0 && slot.Closed == 0 && slot.Revoked == 0 {
			slot.Revoked = index
			domains[i] = slot
		}
	}
	s.executionPermissions[member] = domains
}

func (m *machine) applyExecutionRetry(id Identity, index uint64, req atomicRetryRequest, result *record, reject func(string) (*record, error)) (*record, error) {
	t := m.transactions
	domains := t.executionPermissions[req.Owner.Member]
	slot := domains[req.Execution-1]
	current := t.atomicRetries[req.Owner.Member]
	if req.Phase != "close" && req.Phase != "resolve-reserve" && (current.Runtime != req.Runtime || current.Owner != req.Owner) {
		return reject("stale_producer")
	}
	if req.Phase == "restart-close" {
		if slot.Number != req.Slot || slot.Owner != req.Owner || slot.Intent != req.Intent ||
			slot.Runtime >= req.Runtime || slot.Revoked == 0 || slot.Postmaster == 0 || slot.Postmaster == req.Postmaster {
			return reject("stale_execution")
		}
		if slot.Closed == 0 {
			ready := t.readiness[req.Owner.Member]
			if ready.Origin != req.Owner || !ready.Ready || ready.Watermark != t.floor ||
				t.unresolvedAllocation(slot.Number) {
				return reject("execution_decision_pending")
			}
			slot.Closed = index
		}
		result.result.Index = slot.Closed
	} else if req.Phase == "reserve" || req.Phase == "resolve-reserve" {
		if slot.Number != 0 && slot.Closed == 0 {
			if req.Phase == "resolve-reserve" && slot.Granted != 0 {
				return reject("execution_occupied")
			}
			if slot.Owner != req.Owner || slot.Runtime != req.Runtime || slot.Intent != req.Intent || slot.Postmaster != req.Postmaster || req.Phase == "reserve" && slot.Revoked != 0 {
				return reject("execution_occupied")
			}
			result.result.Index = slot.Number
		} else {
			if current.Runtime != req.Runtime || current.Owner != req.Owner ||
				slot.Number != req.Previous || slot.Number != 0 && slot.Intent == req.Intent {
				return reject("stale_execution")
			}
			if req.Phase == "reserve" && !t.executionEligible(id, req.Owner) {
				return reject("execution_unavailable")
			}
			if !validOrigin(id, req.Owner) || t.readiness[req.Owner.Member].Origin != req.Owner {
				return reject("stale_execution")
			}
			// Resolution закрепляет исходный intent, чтобы delayed reserve
			// не смог занять домен после последующего точного close.
			slot = executionSlot{Owner: req.Owner, Runtime: req.Runtime, Number: index, Intent: req.Intent, Postmaster: req.Postmaster}
		}
	} else {
		if slot.Number != req.Slot || slot.Owner != req.Owner || slot.Runtime != req.Runtime || slot.Intent != req.Intent {
			return reject("stale_execution")
		}
		switch req.Phase {
		case "execute":
			if slot.Closed != 0 || slot.Revoked != 0 {
				return reject("stale_execution")
			}
			if slot.Granted == 0 {
				if !t.executionEligible(id, req.Owner) {
					return reject("execution_unavailable")
				}
				slot.Granted, slot.Floor = index, t.floor
			}
			result.result.Index = slot.Granted
			result.result.Value = strconv.FormatUint(slot.Floor, 10)
		case "revoke":
			if t.executionHasCommit(ExecutionToken{Owner: slot.Owner, Runtime: slot.Runtime, Domain: req.Execution, Allocation: slot.Number, Intent: slot.Intent}) {
				return reject("execution_committed")
			}
			if slot.Closed != 0 {
				return reject("stale_execution")
			}
			if slot.Revoked == 0 {
				slot.Revoked = index
			}
			result.result.Index = slot.Revoked
		case "close":
			// Закрытие принимает доверенный владелец после завершения backend.
			// Сам fence или revoke не доказывает освобождения локальных locks.
			if slot.Closed == 0 {
				if t.pending[0] != "" && (t.records[t.pending[0]].SplitFloor.Execution.Allocation == slot.Number ||
					t.pending[1] != "" && t.records[t.pending[1]].SplitFloor.Execution.Allocation == slot.Number) {
					return reject("execution_decision_pending")
				}
				active := t.records[t.active]
				if e := active.SplitFloor.Execution; active.SplitFloor.CaptureGrant != 0 &&
					e.Owner == slot.Owner && e.Domain == req.Execution && e.Allocation == slot.Number &&
					e.Runtime == slot.Runtime && e.Intent == slot.Intent {
					if active.Decision != "" {
						return reject("execution_decision_pending")
					}
					t.revokeOperationalGrant(index, slot.Owner)
				}
				slot.Closed = index
			}
			result.result.Index = slot.Closed
		}
	}
	if t.executionPermissions == nil {
		t.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
	}
	domains[req.Execution-1] = slot
	t.executionPermissions[req.Owner.Member] = domains
	m.applied = index
	return result, nil
}

func (s *transactionState) executionEligible(id Identity, owner Origin) bool {
	ready := s.readiness[owner.Member]
	return id.DynamicMembership && id.learner == 0 && !s.executionMaintenance() && !s.draining(owner.Member) &&
		ready.Origin == owner && ready.Ready && ready.Watermark == s.floor
}

func validateExecutionSnapshot(tx snapshotTransactions, membership Membership, version uint32, index uint64) error {
	if len(tx.ExecutionPermissions) > len(membership.Voters) ||
		len(tx.ExecutionPermissions) != 0 && version < executionSnapshotVersion {
		return fmt.Errorf("несовместимое число или версия execution domains")
	}
	for member, domains := range tx.ExecutionPermissions {
		if !membership.voter(member) || domains == ([executionDomains]executionSlot{}) {
			return fmt.Errorf("недопустимый execution owner в snapshot")
		}
		for _, slot := range domains {
			if slot == (executionSlot{}) {
				continue
			}
			current := tx.AtomicRetries[member]
			if slot.Postmaster < 0 || slot.Postmaster != 0 && version < splitFloorSnapshotVersion ||
				slot.Owner != tx.Readiness[member].Origin || slot.Owner.Member != member ||
				slot.Runtime == 0 || slot.Runtime > current.Runtime || slot.Runtime >= slot.Number ||
				slot.Number > index || slot.Intent == ([32]byte{}) || slot.Floor > tx.Floor ||
				slot.Granted == 0 && slot.Floor != 0 ||
				slot.Granted != 0 && (slot.Granted <= slot.Number || slot.Granted > index) ||
				slot.Revoked != 0 && (slot.Revoked <= slot.Number || slot.Revoked <= slot.Granted || slot.Revoked > index) ||
				slot.Closed != 0 && (slot.Closed <= slot.Number || slot.Closed <= slot.Granted || slot.Closed <= slot.Revoked || slot.Closed > index) ||
				slot.Closed == 0 && slot.Revoked == 0 && slot.Runtime != current.Runtime {
				return fmt.Errorf("неверный execution slot в snapshot")
			}
		}
	}
	return nil
}

// ExecutionToken связывает домен и agreed allocation с intent доверенного
// локального владельца. Токен не даёт полномочия на Decide.
type ExecutionToken struct {
	Owner      Origin
	Runtime    uint64
	Domain     uint8
	Allocation uint64
	Intent     [32]byte
}

// ReserveExecution выделяет согласованный allocation. expectedPrevious —
// наблюдавшаяся граница домена, которую запрещено подменять при exact retry.
func (s *Service) ReserveExecution(ctx context.Context, token ExecutionToken, expectedPrevious uint64) (ExecutionToken, error) {
	return s.ReserveExecutionAt(ctx, token, expectedPrevious, 0)
}

// ReserveExecutionAt сохраняет границу postmaster от доверенного backend.
func (s *Service) ReserveExecutionAt(ctx context.Context, token ExecutionToken, expectedPrevious uint64, postmaster int64) (ExecutionToken, error) {
	if token.Allocation != 0 {
		return ExecutionToken{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.execution.reserve", nil)
	}
	out, err := s.executionStepAt(ctx, token, "reserve", expectedPrevious, postmaster)
	if err != nil {
		return ExecutionToken{}, err
	}
	token.Allocation = out.Index
	return token, nil
}

// ResolveExecutionReserve сериализует потерянный ответ reserve с исходным
// intent. Полученный allocation можно только закрыть, не передавая backend.
func (s *Service) ResolveExecutionReserve(ctx context.Context, token ExecutionToken, previous uint64, postmaster int64) (ExecutionToken, error) {
	out, err := s.executionStepAt(ctx, token, "resolve-reserve", previous, postmaster)
	if err != nil {
		return ExecutionToken{}, err
	}
	token.Allocation = out.Index
	return token, nil
}

// ExecutePermission делает ранее выделенное право пригодным для исполнения.
// Возвращённая позиция фиксируется RSM и сохраняется при точном повторе.
func (s *Service) ExecutePermission(ctx context.Context, token ExecutionToken) (uint64, error) {
	out, err := s.executionStep(ctx, token, "execute", 0)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(out.Value, 10, 64)
}

// RevokeExecution запрещает новое исполнение с данным токеном. Закрытие
// домена допускается отдельно, после освобождения PostgreSQL locks.
func (s *Service) RevokeExecution(ctx context.Context, token ExecutionToken) error {
	_, err := s.executionStep(ctx, token, "revoke", 0)
	return err
}

func (s *Service) CloseExecution(ctx context.Context, token ExecutionToken) error {
	_, err := s.executionStep(ctx, token, "close", 0)
	return err
}

func (s *Service) executionStep(ctx context.Context, token ExecutionToken, phase string, previous uint64) (Result, error) {
	return s.executionStepAt(ctx, token, phase, previous, 0)
}
func (s *Service) executionStepAt(ctx context.Context, token ExecutionToken, phase string, previous uint64, postmaster int64) (Result, error) {
	if !s.config.ExecutionTrial || !s.config.OperationalTrial || token.Owner.Member != s.config.Member {
		return Result{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.execution.trial", nil)
	}
	req := atomicRetryRequest{Phase: phase, Execution: token.Domain, Owner: token.Owner, Runtime: token.Runtime,
		Slot: token.Allocation, Previous: previous, Intent: token.Intent, Postmaster: postmaster}
	if token.Domain == 0 || token.Intent == ([32]byte{}) || validateExecutionRetry(req) != nil {
		return Result{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.execution.token", nil)
	}
	if phase == "reserve" || phase == "resolve-reserve" {
		// Первый authoritative state snapshot должен предшествовать
		// execution state. Legacy replay не хранит эти домены.
		if _, err := call(s, ctx, false, func(l *loop) (bool, error) {
			snap, err := l.storage.Snapshot()
			if err != nil {
				return false, err
			}
			if !IsAuthoritativeStateSnapshot(snap) {
				return false, foundation.Wrap(foundation.UnsupportedCapability, "gcs.execution.snapshot_boundary", nil)
			}
			return true, nil
		}); err != nil {
			return Result{}, err
		}
	}
	return s.atomicRetry(ctx, req)
}

// executionRetryResult читает сохранённый результат домена. Transient cache
// не может открыть прежнее permission после revoke, fence или closure.
func (s *transactionState) executionRetryResult(req atomicRetryRequest) (Result, bool) {
	slot := s.executionPermissions[req.Owner.Member][req.Execution-1]
	if slot.Number == 0 || slot.Owner != req.Owner || req.Phase != "restart-close" && slot.Runtime != req.Runtime ||
		(req.Phase == "reserve" || req.Phase == "resolve-reserve") && slot.Postmaster != req.Postmaster ||
		slot.Intent != req.Intent || req.Phase != "reserve" && req.Phase != "resolve-reserve" && slot.Number != req.Slot {
		return Result{}, false
	}
	switch req.Phase {
	case "restart-close":
		if slot.Closed != 0 && slot.Revoked != 0 && slot.Runtime < req.Runtime && slot.Postmaster != 0 && slot.Postmaster != req.Postmaster {
			return Result{Index: slot.Closed}, true
		}
	case "revoke":
		if s.executionHasCommit(ExecutionToken{Owner: slot.Owner, Runtime: slot.Runtime, Domain: req.Execution, Allocation: slot.Number, Intent: slot.Intent}) {
			return Result{Rejection: "execution_committed"}, true
		}
		if slot.Revoked != 0 {
			return Result{Index: slot.Revoked}, true
		}
	case "close":
		if slot.Closed != 0 {
			return Result{Index: slot.Closed}, true
		}
	case "resolve-reserve":
		if slot.Closed != 0 {
			return Result{Rejection: "stale_execution"}, true
		}
		if slot.Granted == 0 {
			return Result{Index: slot.Number}, true
		}
	case "reserve", "execute":
		current := s.atomicRetries[req.Owner.Member]
		if current.Runtime != slot.Runtime || slot.Revoked != 0 || slot.Closed != 0 {
			return Result{Rejection: "stale_execution"}, true
		}
		if req.Phase == "reserve" {
			return Result{Index: slot.Number}, true
		}
		if slot.Granted != 0 {
			return Result{Index: slot.Granted, Value: strconv.FormatUint(slot.Floor, 10)}, true
		}
	}
	return Result{}, false
}

// ExecutionDomainBoundary читает предыдущую границу локального домена.
// Reserve повторно проверяет её при согласованном переходе.
func (s *Service) ExecutionDomainBoundary(ctx context.Context, owner Origin, domain uint8) (uint64, error) {
	if !s.config.ExecutionTrial || owner.Member != s.config.Member || domain == 0 || domain > executionDomains {
		return 0, foundation.Wrap(foundation.InvalidIdentity, "gcs.execution.domain", nil)
	}
	return call(s, ctx, false, func(l *loop) (uint64, error) {
		slot := l.transactions.executionPermissions[owner.Member][domain-1]
		if slot.Number != 0 && slot.Closed == 0 {
			return 0, foundation.Wrap("execution_occupied", "gcs.execution.domain", nil)
		}
		return slot.Number, nil
	})
}

// RecoverExecutionClosures использует READY после проверки нового postmaster
// на том же PGDATA. Fence сам по себе не доказывает освобождение locks.
func (s *Service) RecoverExecutionClosures(ctx context.Context, owner Origin, postmaster int64) error {
	if !s.config.ExecutionTrial || owner.Member != s.config.Member || postmaster <= 0 {
		return nil
	}
	runtime := s.OperationalRuntime(owner)
	if runtime == 0 {
		return nil
	}
	tokens, err := call(s, ctx, false, func(l *loop) ([]ExecutionToken, error) {
		var out []ExecutionToken
		for i, slot := range l.transactions.executionPermissions[owner.Member] {
			if slot.Owner == owner && slot.Closed == 0 && slot.Revoked != 0 && slot.Runtime < runtime &&
				slot.Postmaster != 0 && slot.Postmaster != postmaster &&
				!l.transactions.unresolvedAllocation(slot.Number) {
				out = append(out, ExecutionToken{Owner: owner, Domain: uint8(i + 1), Runtime: runtime, Allocation: slot.Number, Intent: slot.Intent})
			}
		}
		return out, nil
	})
	if err != nil {
		return err
	}
	for _, token := range tokens {
		if _, err = s.executionStepAt(ctx, token, "restart-close", 0, postmaster); err != nil {
			return err
		}
		s.config.Logger.Info("execution_closed_after_postgres_restart", "member", owner.Member, "allocation", token.Allocation, "runtime", runtime)
	}
	return nil
}

// ExecutionTrialEnabled сообщает доступность opt-in доменов на данном runtime.
func (s *Service) ExecutionTrialEnabled() bool {
	return s.config.ExecutionTrial
}

// ExecutionAdmissionState описывает локально применённое состояние.
// Reserve и Execute повторно проверяют полномочия в согласованном переходе.
type ExecutionAdmissionState struct {
	changed                   <-chan struct{}
	Occupied                  [executionDomains]bool
	Floor, ReadyFloor         uint64
	Active, Revoked, Reserved int
	Finalizer                 protocol.MemberID
	ReadyPublication          bool
	Reason                    string
}

func (s *Service) ExecutionAdmission(ctx context.Context, owner Origin, runtime uint64) (ExecutionAdmissionState, error) {
	return s.localAdmission(ctx, owner, runtime, false)
}

// WatchAdmission подписывает только голову локальной очереди. Наблюдение
// и канал относятся к одной применённой позиции цикла GCS.
func (s *Service) WatchAdmission(ctx context.Context, owner Origin, runtime uint64) (ExecutionAdmissionState, <-chan struct{}, error) {
	state, err := s.localAdmission(ctx, owner, runtime, true)
	return state, state.changed, err
}

type admissionSignal struct {
	slots                     [executionDomains]executionSlot
	floor, watermark, runtime uint64
	epoch                     protocol.MembershipEpoch
	ready, blocked, drain     bool
}

func (l *loop) admissionSignal() admissionSignal {
	t := l.transactions
	i := l.service.config.Member
	r := t.readiness[i]
	return admissionSignal{t.executionPermissions[i], t.floor, r.Watermark, t.atomicRetries[i].Runtime, l.membership.Epoch, r.Ready, t.deliveryBlocks(i), t.executionMaintenance() || t.draining(i)}
}
func (s *Service) localAdmission(ctx context.Context, owner Origin, runtime uint64, watch bool) (ExecutionAdmissionState, error) {
	return call(s, ctx, false, func(l *loop) (ExecutionAdmissionState, error) {
		t := l.transactions
		ready := t.readiness[owner.Member]
		current := t.atomicRetries[owner.Member]
		id := l.membership.identity(s.config.Identity)
		out := ExecutionAdmissionState{Floor: t.floor, ReadyFloor: ready.Watermark,
			Finalizer: t.records[t.active].Grant.Origin.Member, ReadyPublication: t.readyPublicationActive(id, l.applied)}
		if watch && owner.Member == s.config.Member {
			if l.admissionChanged == nil {
				l.admissionChanged = make(chan struct{})
				l.admissionBefore = l.admissionSignal()
			}
			out.changed = l.admissionChanged
		}
		for i, slot := range t.executionPermissions[owner.Member] {
			if slot.Number == 0 || slot.Closed != 0 {
				continue
			}
			out.Occupied[i] = true
			out.Active++
			if slot.Revoked != 0 {
				out.Revoked++
			}
			if slot.Granted == 0 {
				out.Reserved++
			}
		}
		switch {
		case !validOrigin(id, owner) || ready.Origin != owner:
			out.Reason = "origin_changed"
		case runtime == 0 || current.Runtime != runtime || current.Owner != owner:
			out.Reason = "runtime_changed"
		case t.executionMaintenance() || t.draining(owner.Member):
			out.Reason = "maintenance_authority"
		case t.deliveryBlocks(owner.Member):
			out.Reason = "delivery_pending"
		case !ready.Ready:
			out.Reason = "readiness_pending"
		case ready.Watermark < t.floor:
			out.Reason = "readiness_below_release"
		case ready.Watermark > t.floor:
			out.Reason = "readiness_above_release"
		case !ready.Ready:
			out.Reason = "readiness_pending"
		case out.Active == executionDomains && out.Revoked != 0:
			out.Reason = "revoked_pending_closure"
		case out.Active == executionDomains:
			out.Reason = "execution_domains_full"
		}
		return out, nil
	})
}

func (l *loop) publishAdmissionChange(restored bool) {
	if l.admissionChanged != nil && (restored || l.admissionBefore != l.admissionSignal()) {
		close(l.admissionChanged)
		l.admissionChanged = nil
	}
}
