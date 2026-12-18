package gcs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

func TestRaftCoreCluster(t *testing.T) {
	c := cluster(t, [4]func(context.Context){}, [4]func(context.Context, Batch) error{})
	c.net.duplicate = true
	start := time.Now()
	leader := c.leader(t, 0)
	oldID := leader.Status().Member
	election := time.Since(start)
	probe := command("first", "alpha")
	start = time.Now()
	c.propose(t, leader, probe)
	submission := time.Since(start)
	_, err := leader.Observe(c.ctx, probe)
	requireKind(t, err, foundation.UnknownCommandOutcome)
	c.until(t, func() bool { return observed(leader, c.ctx, probe) })
	commit := time.Since(start)
	original, err := leader.Observe(c.ctx, probe)
	if err != nil {
		t.Fatal(err)
	}
	c.until(t, func() bool {
		for _, node := range c.nodes[1:] {
			if r, err := node.Observe(c.ctx, probe); err != nil || r != original {
				return false
			}
		}
		return true
	})
	c.net.block(oldID, true)
	start = time.Now()
	next := c.leader(t, oldID)
	pair := command("pair", "beta")
	c.propose(t, next, probe)
	c.propose(t, next, pair)
	c.until(t, func() bool { return observed(next, c.ctx, pair) })
	pairLatency := time.Since(start)
	if r, err := next.Observe(c.ctx, probe); err != nil || r != original {
		t.Fatal(r, err)
	}
	// Завершённая команда сохраняет результат даже при другой нагрузке с тем же ID.
	conflict := command("first", "different")
	c.propose(t, next, conflict)
	tail := command("after-conflict", "beta")
	c.propose(t, next, tail)
	c.until(t, func() bool { return observed(next, c.ctx, tail) })
	_, err = next.Observe(c.ctx, conflict)
	requireKind(t, err, foundation.InvalidIdentity)
	for _, node := range c.nodes[1:] {
		if node != next {
			c.net.block(node.Status().Member, true)
		}
	}
	before := next.Status().Committed
	localOnly := command("without-quorum", "gamma")
	c.propose(t, next, localOnly)
	localIndex := before + 1
	c.until(t, func() bool { idx, _ := c.stores[next.Status().Member].LastIndex(); return idx >= localIndex })
	for i := 0; i < 35; i++ {
		c.tick(t)
	}
	if next.Status().Committed != before {
		t.Fatal("commit без quorum")
	}
	_, err = next.Observe(c.ctx, localOnly)
	requireKind(t, err, foundation.UnknownCommandOutcome)
	for _, node := range c.nodes[1:] {
		c.net.block(node.Status().Member, false)
	}
	recovered := c.leader(t, 0)
	recovery := command("restored", "delta")
	c.propose(t, recovered, recovery)
	c.until(t, func() bool {
		for _, node := range c.nodes[1:] {
			if !observed(node, c.ctx, recovery) || !observed(node, c.ctx, pair) {
				return false
			}
		}
		return true
	})
	c.net.mu.Lock()
	peak := c.net.peak
	c.net.mu.Unlock()
	t.Logf("election=%s submission=%s committed_result=%s apply=%s pair=%s queue_peak=%d pending_after=%d",
		election, submission, commit, next.Status().LastApply, pairLatency, peak, next.Status().Pending)
}

func TestRaftCoreReadyPersistence(t *testing.T) {
	var failure atomic.Bool
	var required, invalid atomic.Bool
	var confirmedIndex, releasedThrough atomic.Uint64
	var saves [4]func(context.Context, Batch) error
	saves[1] = func(_ context.Context, batch Batch) error {
		if len(batch.Entries) != 0 {
			required.Store(batch.MustSync)
			if failure.Load() {
				return errors.New("fixture persistence failure")
			}
			confirmedIndex.Store(batch.Entries[len(batch.Entries)-1].GetIndex())
		}
		return nil
	}
	c := cluster(t, [4]func(context.Context){}, saves)
	c.net.mu.Lock()
	c.net.onSend = func(message *pb.Message) {
		if message.GetFrom() != 1 || message.GetType() != pb.MsgAppResp || message.GetReject() {
			return
		}
		index := message.GetIndex()
		physicalPrefix, err := c.stores[1].LastIndex()
		if err != nil || index > physicalPrefix || index > confirmedIndex.Load() {
			invalid.Store(true)
		}
		releasedThrough.Store(max(index, releasedThrough.Load()))
	}
	c.net.mu.Unlock()
	leader := c.leader(t, 0)
	initial := command("before", "ok")
	c.propose(t, leader, initial)
	c.until(t, func() bool { return observed(c.nodes[1], c.ctx, initial) })
	baseline := confirmedIndex.Load()
	failure.Store(true)
	probe := command("failed-save", "value")
	c.propose(t, leader, probe)
	c.until(t, func() bool { return c.nodes[1].Status().State == "halted" })
	if !required.Load() || invalid.Load() || releasedThrough.Load() > baseline ||
		c.nodes[1].Status().Caps.ServiceCommands || c.nodes[1].Status().ErrorClass != foundation.StorageFailure {
		t.Fatal(c.nodes[1].Status(), baseline, releasedThrough.Load())
	}
	if observed(c.nodes[1], c.ctx, probe) {
		t.Fatal("подтверждена запись после ошибки Save")
	}
}

func TestRaftCoreApplyDoesNotBlockRaft(t *testing.T) {
	var gate [4]atomic.Bool
	var hooks [4]func(context.Context)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	for i := 1; i <= 3; i++ {
		hooks[i] = func(ctx context.Context) {
			if gate[i].Load() {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-ctx.Done():
				case <-release:
				}
			}
		}
	}
	c := cluster(t, hooks, [4]func(context.Context, Batch) error{})
	leader := c.leader(t, 0)
	start := command("before-gate", "first")
	c.propose(t, leader, start)
	c.until(t, func() bool { return observed(leader, c.ctx, start) })
	member := leader.Status().Member
	term := leader.Status().Term
	gate[member].Store(true)
	p := command("blocked-apply", "second")
	c.propose(t, leader, p)
	c.until(t, func() bool { return len(entered) > 0 })
	second := command("another-blocked-apply", "third")
	c.propose(t, leader, second)
	for i := 0; i < 40; i++ {
		c.tick(t)
	}
	if s := leader.Status(); s.Role != "StateLeader" || s.Term != term || s.Committed <= s.Applied || s.Pending == 0 {
		t.Fatal(s)
	}
	for _, node := range c.nodes[1:] {
		if node != leader && node.Status().Leader != member {
			t.Fatal(stateString(node))
		}
	}
	_, err := leader.Observe(c.ctx, p)
	requireKind(t, err, foundation.UnknownCommandOutcome)
	close(release)
	c.until(t, func() bool { return observed(leader, c.ctx, p) && observed(leader, c.ctx, second) })
}

func TestRaftCoreRestartAndInvalidApply(t *testing.T) {
	c := cluster(t, [4]func(context.Context){}, [4]func(context.Context, Batch) error{})
	lead := c.leader(t, 0)
	p := command("restart", "retained")
	c.propose(t, lead, p)
	c.until(t, func() bool { return observed(c.nodes[1], c.ctx, p) })
	original, err := c.nodes[1].Observe(c.ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.nodes[1].Shutdown(c.ctx); err != nil {
		t.Fatal(err)
	}
	config := fixtureConfig(1)
	_, err = Start(c.ctx, config, c.stores[1], c.net)
	requireKind(t, err, foundation.InvalidIdentity)
	config.Bootstrap = false
	_, err = Start(c.ctx, config, newFixtureStorage(), c.net)
	requireKind(t, err, foundation.InvalidIdentity)
	wrong := config
	wrong.Epoch++
	_, err = Start(c.ctx, wrong, c.stores[1], c.net)
	requireKind(t, err, foundation.InvalidIdentity)
	c.nodes[1], err = Start(c.ctx, config, c.stores[1], c.net)
	if err != nil {
		t.Fatal(err)
	}
	c.until(t, func() bool { return observed(c.nodes[1], c.ctx, p) })
	if r, err := c.nodes[1].Observe(c.ctx, p); err != nil || r != original {
		t.Fatal(r, err)
	}
	lead = c.leader(t, 0)
	c.propose(t, lead, p)
	confirm := command("after-replay", "confirmed")
	c.propose(t, lead, confirm)
	c.until(t, func() bool { return observed(c.nodes[1], c.ctx, confirm) })
	if r, err := c.nodes[1].Observe(c.ctx, p); err != nil || r != original {
		t.Fatal(r, err)
	}
	_, err = call(lead, c.ctx, false, func(l *loop) (struct{}, error) {
		return struct{}{}, l.raw.Propose([]byte("not a supported command"))
	})
	if err != nil {
		t.Fatal(err)
	}
	c.until(t, func() bool {
		return lead.Status().State == "halted" && lead.Status().Committed > lead.Status().Applied
	})
}

func TestRaftCoreBoundedTransportAndPeer(t *testing.T) {
	c := cluster(t, [4]func(context.Context){}, [4]func(context.Context, Batch) error{})
	c.net.mu.Lock()
	c.net.capacity = 1
	c.net.mu.Unlock()
	for i := 0; i < 35; i++ {
		for _, node := range c.nodes[1:] {
			_ = node.Tick(c.ctx)
		}
		time.Sleep(time.Millisecond)
	}
	c.net.mu.Lock()
	if len(c.net.queue) > 1 || c.net.dropped == 0 {
		t.Error("очередь не ограничена")
	}
	c.net.capacity = 128
	c.net.mu.Unlock()
	c.leader(t, 0)
	dest := c.nodes[1]
	p := Peer{Cluster: "fixture", Member: 2, Epoch: 1, Version: fixtureConfig(1).Version}
	m := &pb.Message{From: new(uint64(3)), To: new(uint64(1)), Type: pb.MsgHeartbeat.Enum()}
	requireKind(t, dest.Receive(c.ctx, p, m), foundation.InvalidIdentity)
	p.Member = 3
	p.Version++
	requireKind(t, dest.Receive(c.ctx, p, m), foundation.IncompatibleVersion)
	p.Version--
	m.Context = make([]byte, MaxMessageBytes+1)
	requireKind(t, dest.Receive(c.ctx, p, m), foundation.InvalidConfiguration)
	m.Context = nil
	m.Type = pb.MsgApp.Enum()
	m.Entries = []*pb.Entry{{Type: pb.EntryConfChange.Enum()}}
	requireKind(t, dest.Receive(c.ctx, p, m), foundation.UnsupportedCapability)
	m.Entries[0].Type = pb.EntryConfChangeV2.Enum()
	requireKind(t, dest.Receive(c.ctx, p, m), foundation.UnsupportedCapability)
	status := dest.Status()
	if status.Caps.Durable || status.Caps.DistributedSQL || status.Caps.ReadIndex || status.Caps.Snapshots {
		t.Fatal(status.Caps)
	}
	config := fixtureConfig(protocol.MemberID(1))
	config.Fixture = false
	_, err := Start(c.ctx, config, c.stores[1], c.net)
	requireKind(t, err, foundation.UnsupportedCapability)
}

func TestRaftCoreReadyHardStateBarrier(t *testing.T) {
	var barrier, voteEscaped atomic.Bool
	var saves [4]func(context.Context, Batch) error
	saves[1] = func(_ context.Context, batch Batch) error {
		if len(batch.Entries) == 0 && batch.HardState.GetTerm() > 0 {
			barrier.Store(batch.MustSync)
			return errors.New("fixture HardState failure")
		}
		return nil
	}
	c := cluster(t, [4]func(context.Context){}, saves)
	c.net.mu.Lock()
	c.net.onSend = func(m *pb.Message) {
		if m.GetFrom() == 1 && (m.GetType() == pb.MsgVote || m.GetType() == pb.MsgVoteResp) {
			voteEscaped.Store(true)
		}
	}
	c.net.mu.Unlock()
	c.until(t, func() bool { return c.nodes[1].Status().State == "halted" })
	if !barrier.Load() || voteEscaped.Load() || c.nodes[1].Status().ErrorClass != foundation.StorageFailure {
		t.Fatal(c.nodes[1].Status())
	}
}
