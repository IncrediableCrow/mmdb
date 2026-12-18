package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
)

type fixtureStorage struct {
	*raft.MemoryStorage
	id     Identity
	onSave func(context.Context, Batch) error
}

func newFixtureStorage() *fixtureStorage {
	return &fixtureStorage{MemoryStorage: raft.NewMemoryStorage()}
}
func (s *fixtureStorage) Identity() (Identity, error) { return s.id, nil }
func (s *fixtureStorage) Initialize(_ context.Context, id Identity) error {
	s.id = id
	return nil
}
func (s *fixtureStorage) InitialState() (*pb.HardState, *pb.ConfState, error) {
	hard, conf, err := s.MemoryStorage.InitialState()
	if s.id != (Identity{}) {
		conf = &pb.ConfState{Voters: []uint64{uint64(s.id.Voters[0]), uint64(s.id.Voters[1]), uint64(s.id.Voters[2])}}
	}
	return hard, conf, err
}
func (s *fixtureStorage) Save(ctx context.Context, batch Batch) error {
	if s.onSave != nil {
		if err := s.onSave(ctx, batch); err != nil {
			return err
		}
	}
	if err := s.Append(batch.Entries); err != nil {
		return err
	}
	if batch.HardState != nil {
		return s.SetHardState(batch.HardState)
	}
	return nil
}

type packet struct {
	from    Peer
	message *pb.Message
}

type fixtureNet struct {
	mu        sync.Mutex
	queue     []packet
	blocked   [4]bool
	capacity  int
	peak      int
	dropped   int
	duplicate bool
	onSend    func(*pb.Message)
}

func (n *fixtureNet) TrySend(_ context.Context, destination Peer, m *pb.Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.onSend != nil {
		n.onSend(m)
	}
	if n.blocked[m.GetFrom()] || n.blocked[m.GetTo()] || len(n.queue) >= n.capacity {
		n.dropped++
		return errors.New("очередь или канал fixture недоступны")
	}
	source := destination
	source.Member = protocol.MemberID(m.GetFrom())
	n.queue = append(n.queue, packet{source, m})
	n.peak = max(n.peak, len(n.queue))
	return nil
}
func (n *fixtureNet) block(id protocol.MemberID, blocked bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[id] = blocked
	n.queue = nil
}

type fixtureCluster struct {
	ctx    context.Context
	net    *fixtureNet
	nodes  [4]*Service
	stores [4]*fixtureStorage
}

func fixtureConfig(id protocol.MemberID) Config {
	return Config{Identity: Identity{Cluster: "fixture", Member: id, Epoch: 1,
		Voters: [3]protocol.MemberID{1, 2, 3}, Version: manifest.ProtocolVersion()},
		Bootstrap: true, Fixture: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func cluster(t *testing.T, hooks [4]func(context.Context), saves [4]func(context.Context, Batch) error) *fixtureCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	c := &fixtureCluster{ctx: ctx, net: &fixtureNet{capacity: 128}}
	t.Cleanup(func() {
		cancel()
		for _, node := range c.nodes[1:] {
			if node != nil {
				_ = node.Shutdown(context.Background())
			}
		}
	})
	for i := 1; i <= 3; i++ {
		storage := newFixtureStorage()
		storage.onSave = saves[i]
		c.stores[i] = storage
		n, err := start(ctx, fixtureConfig(protocol.MemberID(i)), storage, c.net, hooks[i])
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[i] = n
	}
	return c
}

func (c *fixtureCluster) deliver(t *testing.T) {
	t.Helper()
	c.net.mu.Lock()
	queue := c.net.queue
	c.net.queue = nil
	c.net.mu.Unlock()
	for _, p := range queue {
		node := c.nodes[p.message.GetTo()]
		if node == nil || node.Status().State != "running" {
			continue
		}
		if err := node.Receive(c.ctx, p.from, p.message); err != nil &&
			foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		if c.net.duplicate {
			_ = node.Receive(c.ctx, p.from, p.message)
		}
	}
}

func (c *fixtureCluster) tick(t *testing.T) {
	t.Helper()
	for _, node := range c.nodes[1:] {
		if node != nil && node.Status().State == "running" {
			if err := node.Tick(c.ctx); err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
				t.Fatal(err)
			}
		}
	}
	c.deliver(t)
}

func (c *fixtureCluster) until(t *testing.T, check func() bool) {
	t.Helper()
	for attempts := 0; attempts < 600 && c.ctx.Err() == nil; attempts++ {
		if check() {
			return
		}
		c.tick(t)
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("условие не выполнено: %+v %+v %+v", c.nodes[1].Status(), c.nodes[2].Status(), c.nodes[3].Status())
}

func (c *fixtureCluster) leader(t *testing.T, excluding protocol.MemberID) *Service {
	t.Helper()
	var leader *Service
	c.until(t, func() bool {
		for _, node := range c.nodes[1:] {
			if st := node.Status(); st.Member != excluding && st.Role == "StateLeader" && st.State == "running" {
				leader = node
				return true
			}
		}
		return false
	})
	return leader
}

func command(id, value string) Command {
	return Command{Envelope: protocol.Envelope{Version: manifest.ProtocolVersion(), Cluster: "fixture",
		Member: 1, Epoch: 1, Request: "attempt"}, ID: CommandID(id), Type: RecordProbe, Value: value}
}

func observed(s *Service, ctx context.Context, c Command) bool {
	result, err := s.Observe(ctx, c)
	return err == nil && result.Value == c.Value && result.Index != 0
}

func requireKind(t *testing.T, err error, kind foundation.Kind) {
	t.Helper()
	if foundation.Classify(err) != kind {
		t.Fatalf("ошибка %v, ожидается %s", err, kind)
	}
}

func (c *fixtureCluster) propose(t *testing.T, node *Service, command Command) {
	t.Helper()
	if receipt, err := node.Submit(c.ctx, command); err != nil || receipt.ID != command.ID {
		t.Fatalf("proposal %s: %+v %v", command.ID, receipt, err)
	}
}

func stateString(s *Service) string {
	status := s.Status()
	return fmt.Sprintf("member=%d term=%d commit=%d applied=%d", status.Member, status.Term, status.Committed, status.Applied)
}
