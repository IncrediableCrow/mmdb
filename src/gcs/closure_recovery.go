package gcs

import (
	"context"
	"strings"
)

// ClosureRecoveryStatus — согласованная диагностика максимум двух локальных
// доменов. Возраст allocation и отсутствие IPC не доказывают closure.
type ClosureRecoveryStatus struct {
	Allocations []ClosureAllocation
	Lease       *MaintenanceLease
	Authority   StopAuthority
	Release     uint64
	Reason      string
}

type ClosureAllocation struct {
	Token            ExecutionToken
	Postmaster       int64
	Granted, Revoked uint64
	State            string
	Outcome          TransactionOutcome
	ReceiptMembers   []uint64
	OriginReceipt    bool
	Completion       string
}

func (s *transactionState) closureRecovery(origin Origin, authority StopAuthority) ClosureRecoveryStatus {
	out := ClosureRecoveryStatus{Lease: s.maintenance, Authority: authority, Release: s.floor}
	for i, slot := range s.executionPermissions[origin.Member] {
		if slot.Number == 0 || slot.Closed != 0 {
			continue
		}
		token := ExecutionToken{Owner: slot.Owner, Runtime: slot.Runtime, Domain: uint8(i + 1), Allocation: slot.Number, Intent: slot.Intent}
		a := ClosureAllocation{Token: token, Postmaster: slot.Postmaster, Granted: slot.Granted, Revoked: slot.Revoked, State: "EXECUTION_PERMISSION"}
		for _, row := range s.records {
			if row.SplitFloor.Execution == token {
				a.Outcome = row.TransactionOutcome
				for _, receipt := range row.Receipts {
					if receipt.Origin.Member == 0 {
						continue
					}
					a.ReceiptMembers = append(a.ReceiptMembers, uint64(receipt.Origin.Member))
					a.OriginReceipt = a.OriginReceipt || receipt.Origin == slot.Owner
				}
				break
			}
		}
		switch {
		case slot.Owner != origin:
			a.State = "STALE_AUTHORITY"
		case slot.Granted == 0:
			a.State = "RESERVE_UNRESOLVED"
		case a.Outcome.Decision == Commit && a.Outcome.Released && a.Outcome.Sequence > 0 && a.Outcome.Sequence <= s.floor && a.Outcome.DecisionIndex > 0:
			a.State = "RELEASED_CLOSURE_PENDING"
			a.Completion = "POST_LOCK_CLOSURE"
		case a.Outcome.Decision == Commit:
			a.State = "IMMUTABLE_COMMIT_PENDING"
			// Отсутствие receipt не определяет, успел ли PostgreSQL
			// записать исходный WAL COMMIT. Это только agreed evidence.
			switch {
			case a.Outcome.ReceiptCount >= 2:
				a.Completion = "STRICT_RELEASE"
			case !a.OriginReceipt:
				a.Completion = "ORIGINAL_COMMIT_OR_RECEIPT_UNCONFIRMED"
			default:
				a.Completion = "ORDERED_APPLY_OR_RECEIPT_PENDING"
			}
		case a.Outcome.Decision == Abort:
			a.State = "ABORT_CLOSURE_PENDING"
			a.Completion = "POST_LOCK_CLOSURE"
		case a.Outcome.ID != "":
			a.State = "GRANT_PENDING"
			a.Completion = "DECIDE_UNCONFIRMED"
		case slot.Revoked != 0:
			a.State = "REVOKED"
		}
		out.Allocations = append(out.Allocations, a)
	}
	return out
}

// Для исключительной остановки допустимы только точные уже RELEASED COMMIT.
// Открытый reserve, GRANT, pending или другой voter оставляют обычный отказ.
func (s *transactionState) restartClosePrerequisites(id Identity, origin Origin, authority StopAuthority, health []Readiness, allocations [executionDomains]uint64) string {
	if s.maintenance != nil {
		return "maintenance_occupied"
	}
	if !id.DynamicMembership || authority.Runtime == 0 || !s.validStopAuthority(origin, authority) {
		return "stale_stop_authority"
	}
	if code := s.stopPrerequisites(id, origin, health, false); code != "" {
		return code
	}
	if s.active != "" || s.pending[0] != "" || s.sequence != s.floor {
		return "operation_pending"
	}
	for _, voter := range id.Voters {
		if voter != origin.Member && s.memberExecutionBusy(voter) {
			return "operation_pending"
		}
	}
	var expected [executionDomains]uint64
	for _, a := range s.closureRecovery(origin, authority).Allocations {
		if a.State != "RELEASED_CLOSURE_PENDING" || a.Token.Runtime > authority.Runtime || a.Token.Runtime < authority.Runtime && a.Revoked == 0 ||
			a.Postmaster <= 0 || a.Postmaster != authority.Postmaster-946684800000000 {
			return "restart_close_evidence_insufficient"
		}
		expected[a.Token.Domain-1] = a.Token.Allocation
	}
	if expected == ([executionDomains]uint64{}) || expected != allocations {
		return "restart_close_evidence_insufficient"
	}
	return ""
}

func (s *Service) AssessClosureRecovery(ctx context.Context, origin Origin, authority StopAuthority, health []Readiness) (ClosureRecoveryStatus, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return ClosureRecoveryStatus{}, err
	}
	return call(s, ctx, false, func(l *loop) (ClosureRecoveryStatus, error) {
		t := l.transactions
		out := t.closureRecovery(origin, authority)
		var allocations [executionDomains]uint64
		for _, a := range out.Allocations {
			allocations[a.Token.Domain-1] = a.Token.Allocation
		}
		if len(out.Allocations) != 0 {
			out.Reason = t.restartClosePrerequisites(l.membership.identity(s.config.Identity), origin, authority, health, allocations)
		}
		return out, nil
	})
}

func IsClosureRecoveryID(id string) bool { return strings.HasPrefix(id, "restart-close-") }
