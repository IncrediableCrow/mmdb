package gcs

import (
	"math"
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
)

func TestAgreedMemberAllocationConsumesCancelledID(t *testing.T) {
	id := Identity{Cluster: "alloc", Voters: [3]protocol.MemberID{1, 2, 3}, Epoch: 1, DynamicMembership: true, DevelopmentCapacity: true}
	m := newMachine(id)
	tx := m.transactions
	tx.activeArchive.Manifest.Version = 2
	for _, member := range id.Voters {
		o := Origin{Member: member, Epoch: 1, Generation: "legacy"}
		tx.readiness[member] = Readiness{Origin: o, Ready: true}
	}
	tx.usedGenerations["pg-dyn-42-9"] = true
	one, two, three := tx.readiness[1], tx.readiness[2], tx.readiness[3]
	binding := MemberBinding{"127.0.0.1:7654", strings.Repeat("a", 64)}
	q := TransactionRequest{Operation: AuthorizeReplacement, Origin: one.Origin,
		Lifecycle: &LifecycleRequest{ID: "allocate", ReplacementTarget: three.Origin,
			Allocate: binding, LegacyFloor: 41, Health: []Readiness{one, two}}}
	admit := func(index uint64, request TransactionRequest) (TransactionOutcome, string, bool) {
		prepared, reason := m.allocateReplacement(request)
		if reason != "" {
			return TransactionOutcome{}, reason, false
		}
		return tx.lifecycle(id, index, prepared)
	}
	out, reason, changed := admit(7, q)
	if reason != "" || !changed || out.ReplacementMember != 43 || tx.memberHighWater != 43 {
		t.Fatal(out, reason, changed, tx.memberHighWater)
	}
	out, reason, changed = admit(8, q)
	if reason != "" || changed || out.ReplacementMember != 43 {
		t.Fatal(out, reason, changed)
	}
	conflict := q
	other := *q.Lifecycle
	other.Allocate.Endpoint = "127.0.0.1:7655"
	conflict.Lifecycle = &other
	if _, reason, _ := admit(9, conflict); reason != "conflicting_member_allocation" {
		t.Fatal(reason)
	}
	cancel := TransactionRequest{Operation: CancelReplacement, Origin: one.Origin,
		Lifecycle: &LifecycleRequest{ID: "allocate", ReplacementTarget: three.Origin, NewMember: 43}}
	if _, reason, changed = tx.lifecycle(id, 10, cancel); reason != "" || !changed || tx.memberHighWater != 43 {
		t.Fatal(reason, changed, tx.memberHighWater)
	}
	if _, reason, _ := admit(11, q); reason != "stale_member_allocation" {
		t.Fatal(reason)
	}
	tx.memberHighWater = math.MaxInt64
	mature := *q.Lifecycle
	mature.AllocationAfter = math.MaxInt64
	mature.LegacyFloor = 0
	q.Lifecycle = &mature
	if _, reason, _ := admit(12, q); reason != "member_allocation_exhausted" {
		t.Fatal(reason)
	}
}

func TestAllocatedGenerationIsMemberScopedAndMonotone(t *testing.T) {
	id := Identity{Voters: [3]protocol.MemberID{1, 2, 4}, allocated: [4]protocol.MemberID{0, 0, 4}, Epoch: 1}
	tx := newTransactions()
	q := TransactionRequest{Operation: RegisterGeneration, Origin: Origin{Member: 4, Epoch: 1, Generation: "pg-dyn-4-1"}}
	if _, reason, changed := tx.updateReadiness(id, q); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	q.PriorGeneration, q.Origin.Generation = q.Origin.Generation, "pg-dyn-4-2"
	if _, reason, changed := tx.updateReadiness(id, q); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	q.PriorGeneration, q.Origin.Generation = q.Origin.Generation, "pg-dyn-4-1"
	if _, reason, _ := tx.updateReadiness(id, q); reason != "stale_generation" {
		t.Fatal(reason)
	}
	if len(tx.usedGenerations) != 0 {
		t.Fatal("allocated generation добавлена в исторический набор")
	}
}

func TestCompactMembershipRequiresActiveLease(t *testing.T) {
	id := Identity{Cluster: "alloc", Member: 4, Voters: [3]protocol.MemberID{1, 2, 3}, Epoch: 1, DynamicMembership: true}
	binding := MemberBinding{"127.0.0.1:7654", strings.Repeat("a", 64)}
	target := Origin{Member: 3, Epoch: 1, Generation: "legacy"}
	membership := Membership{
		Voters: [3]protocol.MemberID{1, 2, 0}, Learner: 4, Epoch: 8,
		Retired: []protocol.MemberID{3},
		Operation: ReplacementRequest{
			ID: "allocate", Expected: target, NewMember: 4, Phase: AddLearner,
			Binding: binding, Authorization: 6,
		},
	}
	state := snapshotState{
		Version: memberAllocationSnapshotVersion, Cluster: id.Cluster, Epoch: id.Epoch, Index: 8, Term: 2,
		Genesis: id.Voters[:], CompactMembership: &membership,
	}
	if _, err := recoverConfiguration(id, state); err != nil {
		t.Fatal(err)
	}
	tx := snapshotTransactions{MemberHighWater: 4, Maintenance: &MaintenanceLease{
		ID: "allocate", Target: target, NewMember: 4, Binding: binding, Index: 6, Phase: "REPLACEMENT_AUTHORIZED",
	}}
	if err := validateMemberAllocation(tx, membership, nil); err != nil {
		t.Fatal(err)
	}
	desc := LearnerEnrollment{Cluster: id.Cluster, Member: 4, Authorization: 6, Epoch: 8,
		Survivors: [2]protocol.MemberID{1, 2}, Endpoint: binding.Endpoint, Certificate: binding.Certificate}
	snapshot, err := encodeStateSnapshot(stateSnapshot{snapshotState: state, Transactions: tx},
		&pb.SnapshotMetadata{Index: &state.Index, Term: &state.Term, ConfState: membership.conf()})
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckEnrollmentSnapshot(id, desc, 1, snapshot); err != nil {
		t.Fatal(err)
	}
	if err := CheckEnrollmentSnapshot(id, desc, 3, snapshot); err == nil {
		t.Fatal("snapshot принят от выведенного участника")
	}
	snapshot.Metadata.ConfState.Voters = []uint64{1, 3}
	if err := CheckEnrollmentSnapshot(id, desc, 1, snapshot); err == nil {
		t.Fatal("snapshot принят с изменённым ConfState")
	}
	restore := newMachine(id)
	restore.applied, restore.membership = state.Index, membership
	if _, err := restore.apply(&pb.Entry{Index: new(state.Index + 2), Term: &state.Term, Type: pb.EntryConfChange.Enum()}); err == nil {
		t.Fatal("принята конфигурационная запись с разрывом suffix")
	}
	tx.MemberHighWater = 3
	if err := validateMemberAllocation(tx, membership, nil); err == nil {
		t.Fatal("snapshot допустил rollback allocator")
	}
	tx.MemberHighWater, tx.Maintenance = 4, nil
	if err := validateMemberAllocation(tx, membership, nil); err == nil {
		t.Fatal("snapshot восстановил learner без действующего lease")
	}
	membership.Learner = 3
	if _, err := recoverConfiguration(id, state); err == nil {
		t.Fatal("snapshot вернул retired ID в действующий состав")
	}
}
