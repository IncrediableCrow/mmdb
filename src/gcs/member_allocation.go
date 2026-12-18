package gcs

import (
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"

	"mmdb/protocol"
)

// MemberBinding связывает Raft identity с точным сертификатом и endpoint.
type MemberBinding struct {
	Endpoint    string
	Certificate string
}

func (b MemberBinding) Valid() bool {
	host, port, err := net.SplitHostPort(b.Endpoint)
	number, portErr := strconv.ParseUint(port, 10, 16)
	return err == nil && host != "" && len(b.Endpoint) <= 255 && portErr == nil &&
		number >= 1024 && shaTextDigest(b.Certificate)
}

// allocateReplacement подставляет ID только для проверки и agreed apply.
// Команда в журнале сохраняет исходный intent, включая migration floor.
func (m *machine) allocateReplacement(q TransactionRequest) (TransactionRequest, string) {
	l := q.Lifecycle
	if q.Operation != AuthorizeReplacement {
		return q, ""
	}
	high := m.transactions.memberHighWater
	if l.Allocate == (MemberBinding{}) {
		if high != 0 {
			return q, "legacy_member_allocation_closed"
		}
		return q, ""
	}
	if l.NewMember != 0 || !l.Allocate.Valid() || m.transactions.activeArchive.Manifest.Version != 2 {
		return q, "invalid_member_allocation"
	}
	if old := m.transactions.maintenance; old != nil && old.ID == l.ID {
		if old.Binding != l.Allocate || old.Target != l.ReplacementTarget || old.LegacyFloor != l.LegacyFloor || old.AllocationAfter != l.AllocationAfter {
			return q, "conflicting_member_allocation"
		}
		next := *l
		next.NewMember = old.NewMember
		q.Lifecycle = &next
		return q, ""
	}
	if l.AllocationAfter != high {
		return q, "stale_member_allocation"
	}
	if high == 0 {
		if l.LegacyFloor == 0 {
			return q, "member_allocation_floor_required"
		}
		high = max(l.LegacyFloor, m.membership.Learner)
		for _, ids := range [][]protocol.MemberID{m.identity.Voters[:], m.membership.Voters[:], m.membership.Retired} {
			for _, id := range ids {
				high = max(high, id)
			}
		}
	} else if l.LegacyFloor != 0 {
		return q, "member_allocation_floor_already_set"
	}
	for slot, binding := range m.membership.Bindings {
		if binding.Certificate == l.Allocate.Certificate ||
			m.membership.Voters[slot] != l.ReplacementTarget.Member && binding.Endpoint == l.Allocate.Endpoint {
			return q, "member_binding_in_use"
		}
	}
	// Legacy generation могла занимать произвольное имя. Пропущенный
	// Raft ID остаётся ниже нового high-water mark.
	for {
		if high >= math.MaxInt64 {
			return q, "member_allocation_exhausted"
		}
		high++
		prefix := fmt.Sprintf("pg-dyn-%d-", high)
		collision := false
		for generation := range m.transactions.usedGenerations {
			if strings.HasPrefix(generation, prefix) {
				collision = true
				break
			}
		}
		if !collision {
			break
		}
	}
	next := *l
	next.NewMember = high
	q.Lifecycle = &next
	return q, ""
}

func validateMemberAllocation(tx snapshotTransactions, m Membership, records []snapshotRecord) error {
	high := tx.MemberHighWater
	if high > math.MaxInt64 {
		return fmt.Errorf("граница member allocation вне диапазона")
	}
	if lease := tx.Maintenance; lease != nil && lease.Binding != (MemberBinding{}) &&
		(!lease.Binding.Valid() || lease.NewMember == 0 || lease.NewMember != high || lease.LegacyFloor >= high) {
		return fmt.Errorf("replacement lease расходится с member allocation")
	}
	for i, binding := range m.Bindings {
		if binding != (MemberBinding{}) && (!binding.Valid() || m.Voters[i] == 0 || m.Voters[i] > high) {
			return fmt.Errorf("voter binding вне member allocation")
		}
	}
	if m.Operation.Binding != (MemberBinding{}) && (!m.Operation.Binding.Valid() || m.Operation.NewMember > high) {
		return fmt.Errorf("replacement operation вне member allocation")
	}
	if m.Operation.Binding != (MemberBinding{}) &&
		(m.Operation.Phase == RemoveVoter || m.Operation.Phase == AddLearner) &&
		!replacementLeaseMatches(tx.Maintenance, m.Operation) {
		return fmt.Errorf("compact membership утратила active replacement lease")
	}
	for _, record := range records {
		if result := record.Result.Transaction; result != nil && result.ReplacementMember > high {
			return fmt.Errorf("восстановлена более ранняя граница member allocation")
		}
	}
	return nil
}

func validCompactMembership(id Identity, m Membership, index uint64) bool {
	if !id.DynamicMembership || m.AllocationHighWater != 0 || m.Epoch < id.Epoch || uint64(m.Epoch) > index ||
		len(m.Retired) > MaxReplacementSteps/3+3 {
		return false
	}
	members := make(map[protocol.MemberID]bool, len(m.Voters)+1)
	for i, member := range m.Voters {
		if member == 0 {
			if m.Bindings[i] != (MemberBinding{}) {
				return false
			}
			continue
		}
		if members[member] || member == m.Learner {
			return false
		}
		members[member] = true
	}
	for _, retired := range m.Retired {
		if retired == 0 || members[retired] || m.Learner == retired {
			return false
		}
		members[retired] = true
	}
	voters := len(m.conf().GetVoters())
	switch m.Operation.Phase {
	case "":
		return voters == 3 && m.Learner == 0 && m.Epoch == id.Epoch && m.Voters == id.Voters
	case RemoveVoter:
		return voters == 2 && m.Learner == 0 && !m.has(m.Operation.NewMember)
	case AddLearner:
		return voters == 2 && m.Learner != 0 && m.Operation.NewMember == m.Learner
	case Promote:
		return voters == 3 && m.Learner == 0 && m.voter(m.Operation.NewMember)
	default:
		return false
	}
}

// NextAllocatedGeneration связывает счётчик PGDATA с непереиспользуемым Raft ID.
func NextAllocatedGeneration(member protocol.MemberID, prior string) (string, error) {
	prefix := fmt.Sprintf("pg-dyn-%d-", member)
	var counter uint64
	if strings.HasPrefix(prior, "pg-dyn-") {
		number, ok := strings.CutPrefix(prior, prefix)
		value, err := strconv.ParseUint(number, 10, 64)
		if !ok || err != nil || value == 0 || value == math.MaxUint64 || number != strconv.FormatUint(value, 10) {
			return "", fmt.Errorf("неверная generation boundary")
		}
		counter = value
	}
	return prefix + strconv.FormatUint(counter+1, 10), nil
}
