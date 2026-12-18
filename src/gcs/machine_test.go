package gcs

import (
	"encoding/json"
	"reflect"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/src/foundation"
)

func entry(index uint64, data []byte) *pb.Entry {
	return &pb.Entry{Index: new(index), Term: new(uint64(1)), Data: data}
}

func TestRaftCoreMachine(t *testing.T) {
	a, b := newMachine(fixtureConfig(1).Identity), newMachine(fixtureConfig(2).Identity)
	first := command("probe", "alpha")
	retry := first
	retry.Envelope.Request = "retry"
	retry.Envelope.Member = 3
	for i, cmd := range []Command{first, retry, command("probe", "conflict"), command("second", "beta")} {
		data, err := encode(a.identity, cmd)
		if err != nil {
			t.Fatal(err)
		}
		ra, err := a.apply(entry(uint64(i+1), data))
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.apply(entry(uint64(i+1), data))
		if err != nil || !reflect.DeepEqual(ra, rb) {
			t.Fatalf("результаты разошлись: %+v %+v %v", ra, rb, err)
		}
	}
	if a.applied != 4 || a.records["probe"].result != (Result{ID: "probe", Index: 1, Term: 1, Value: "alpha"}) || len(a.records) != 2 {
		t.Fatalf("неверный результат: %+v", a)
	}
	if _, err := a.apply(entry(6, nil)); err == nil || a.applied != 4 {
		t.Fatal("принят разрыв индекса")
	}
}

func TestRaftCoreCompatibility(t *testing.T) {
	id := fixtureConfig(1).Identity
	for _, test := range []struct {
		name   string
		mutate func(*Command)
		kind   foundation.Kind
	}{
		{"cluster", func(c *Command) { c.Envelope.Cluster = "wrong" }, foundation.InvalidIdentity},
		{"member", func(c *Command) { c.Envelope.Member = 7 }, foundation.InvalidIdentity},
		{"epoch", func(c *Command) { c.Envelope.Epoch++ }, foundation.InvalidIdentity},
		{"protocol", func(c *Command) { c.Envelope.Version++ }, foundation.IncompatibleVersion},
		{"capability", func(c *Command) { c.Required = []string{"unknown"} }, foundation.UnsupportedCapability},
		{"command", func(c *Command) { c.Type = "unknown" }, foundation.UnsupportedCapability},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := command("probe", "value")
			test.mutate(&c)
			_, err := encode(id, c)
			requireKind(t, err, test.kind)
		})
	}
	m := newMachine(id)
	otherState, err := json.Marshal(commandEntry{StateVersion: StateVersion + 1, Command: command("probe", "value")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.apply(entry(1, otherState))
	requireKind(t, err, foundation.IncompatibleVersion)
	for _, data := range [][]byte{[]byte("{"), []byte(`{"Type":"unknown"}`), []byte("null")} {
		if _, err := m.apply(entry(1, data)); err == nil || m.applied != 0 {
			t.Fatal("неизвестная committed команда пропущена")
		}
	}
}
