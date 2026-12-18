package gcs

import (
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
)

func TestEnrollmentSnapshotRequiresDeploymentAuthority(t *testing.T) {
	id := Identity{Cluster: "enrollment", Member: 4, Voters: [3]protocol.MemberID{1, 2, 3}, Epoch: 1, DynamicMembership: true}
	origin := Origin{Member: 1, Epoch: 1, Generation: "pg-1"}
	q := ReplacementRequest{ID: "replace-1", Expected: origin, NewMember: 4, Authorization: 5}
	state := stateSnapshot{
		snapshotState: snapshotState{Version: fencedRetryStateSnapshotVersion, Cluster: id.Cluster,
			Epoch: 1, Index: 10, Term: 2, Genesis: id.Voters[:]},
		Transactions: snapshotTransactions{Maintenance: &MaintenanceLease{
			ID: q.ID, Target: origin, Phase: "REPLACEMENT_AUTHORIZED", Index: q.Authorization, NewMember: q.NewMember,
		}},
	}
	for i, phase := range []string{RemoveVoter, AddLearner} {
		q.Phase = phase
		change, err := replacementChange(q)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := proto.Marshal(change)
		if err != nil {
			t.Fatal(err)
		}
		state.Configuration = append(state.Configuration, membershipEntry{Index: uint64(7 + i), Term: 2, Data: raw})
	}
	conf := &pb.ConfState{Voters: []uint64{2, 3}, Learners: []uint64{4}}
	snap, err := encodeStateSnapshot(state, &pb.SnapshotMetadata{Index: &state.Index, Term: &state.Term, ConfState: conf})
	if err != nil {
		t.Fatal(err)
	}
	good := LearnerEnrollment{Cluster: id.Cluster, Member: 4, Authorization: 5, Epoch: 8, Survivors: [2]protocol.MemberID{2, 3},
		Endpoint: "127.0.0.1:7654", Certificate: strings.Repeat("a", 64)}
	if err := CheckEnrollmentSnapshot(id, good, 2, snap); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []LearnerEnrollment{
		{},
		{Cluster: id.Cluster, Member: 4, Authorization: 4, Epoch: 8, Survivors: [2]protocol.MemberID{2, 3}, Endpoint: good.Endpoint, Certificate: good.Certificate},
		{Cluster: id.Cluster, Member: 4, Authorization: 5, Epoch: 7, Survivors: [2]protocol.MemberID{2, 3}, Endpoint: good.Endpoint, Certificate: good.Certificate},
		{Cluster: id.Cluster, Member: 4, Authorization: 5, Epoch: 8, Survivors: [2]protocol.MemberID{1, 2}, Endpoint: good.Endpoint, Certificate: good.Certificate},
	} {
		if err := CheckEnrollmentSnapshot(id, cfg, 2, snap); err == nil {
			t.Fatalf("snapshot принят без подходящего deployment descriptor: %+v", cfg)
		}
	}
	if err := CheckEnrollmentSnapshot(id, good, 1, snap); err == nil {
		t.Fatal("snapshot принят от выведенного участника")
	}
	wrongConf := proto.CloneOf(snap)
	wrongConf.Metadata.ConfState.Voters = []uint64{1, 2}
	if err := CheckEnrollmentSnapshot(id, good, 2, wrongConf); err == nil {
		t.Fatal("snapshot с изменённым ConfState принят")
	}
	wrongIndex := proto.CloneOf(snap)
	wrongIndex.Metadata.Index = new(uint64)
	*wrongIndex.Metadata.Index = 9
	if err := CheckEnrollmentSnapshot(id, good, 2, wrongIndex); err == nil {
		t.Fatal("snapshot с изменённой позицией принят")
	}
	state.Transactions.Maintenance = nil
	snap, err = encodeStateSnapshot(state, snap.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckEnrollmentSnapshot(id, good, 2, snap); err == nil {
		t.Fatal("snapshot принят без согласованного lease")
	}
}
