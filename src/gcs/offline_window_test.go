package gcs

import (
	"encoding/json"
	"fmt"
	pb "go.etcd.io/raft/v3/raftpb"
	"testing"
)

func TestOfflineWindowRejectsCancelledOrStaleLease(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b, c := Origin{1, id.Epoch, "a"}, Origin{2, id.Epoch, "b"}, Origin{3, id.Epoch, "c"}
	for _, origin := range []Origin{a, b, c} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, Ready: true, EvidenceVersion: 1}, "")
	}
	q := TransactionRequest{Operation: MaintainDrain, Origin: a, Lifecycle: &LifecycleRequest{
		ID: "upgrade-window", Stop: StopAuthority{Incarnation: "running", Postmaster: 100},
		Health: []Readiness{h.a.transactions.readiness[b.Member], h.a.transactions.readiness[c.Member]},
	}}
	h.apply(q, "")
	q.Operation = MaintainAuthorize
	h.apply(q, "")
	lease := *h.a.transactions.maintenance
	snap, err := snapshotFor(id, h.a.applied, 1, h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateOfflineWindow(id, snap, nil, h.a.applied, nil, lease, 0); err != nil {
		t.Fatal(err)
	}
	if err := ValidateOfflineWindow(id, snap, nil, h.a.applied, nil, lease, 1); err == nil {
		t.Fatal("принята несовместимая RELEASE")
	}
	q.Operation = MaintainCancel
	index := h.a.applied + 1
	payload, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	cmd := command(fmt.Sprintf("tx-%d", index), string(payload))
	cmd.Type = transactionCommand
	cmd.Envelope.Member = q.Origin.Member
	body, err := encode(id, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateOfflineWindow(id, snap, []*pb.Entry{entry(index, body)}, index, nil, lease, 0); err == nil {
		t.Fatal("принята отмена lease в committed suffix")
	}
	if err := ValidateOfflineWindow(id, snap, []*pb.Entry{entry(index, body)}, index-1, nil, lease, 0); err != nil {
		t.Fatalf("uncommitted suffix не должен отменять lease: %v", err)
	}
	h.apply(q, "")
	snap, err = snapshotFor(id, h.a.applied, 1, h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateOfflineWindow(id, snap, nil, h.a.applied, nil, lease, 0); err == nil {
		t.Fatal("принято отменённое окно")
	}
}
