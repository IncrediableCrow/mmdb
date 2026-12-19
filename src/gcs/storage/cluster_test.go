package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

type packet struct {
	peer    gcs.Peer
	message *pb.Message
}
type network struct {
	mu        sync.Mutex
	queue     []packet
	blocked   [5]bool
	snapshots int
	peak      int
}

func (n *network) TrySend(_ context.Context, target gcs.Peer, m *pb.Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.blocked[m.GetFrom()] || n.blocked[m.GetTo()] || len(n.queue) >= 128 {
		return errors.New("fixture очередь недоступна")
	}
	target.Member = protocol.MemberID(m.GetFrom())
	n.queue = append(n.queue, packet{target, m})
	n.peak = max(n.peak, len(n.queue))
	if m.GetType() == pb.MsgSnap {
		n.snapshots++
	}
	return nil
}
func (n *network) isolate(member uint64, enabled bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[member] = enabled
	filtered := n.queue[:0]
	for _, p := range n.queue {
		if p.message.GetFrom() != member && p.message.GetTo() != member {
			filtered = append(filtered, p)
		}
	}
	n.queue = filtered
}

type cluster struct {
	t                       *testing.T
	ctx                     context.Context
	root, kind              string
	net                     network
	nodes                   [5]*gcs.Service
	stores                  [5]*Store
	tickStride              int
	sqlTick                 time.Time
	transactionTickInterval time.Duration
}

func newCluster(t *testing.T, kind string) *cluster {
	return newClusterWithin(t, kind, 20*time.Second)
}

func newClusterWithin(t *testing.T, kind string, timeout time.Duration) *cluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	c := &cluster{t: t, ctx: ctx, root: t.TempDir(), kind: kind}
	t.Cleanup(func() {
		cancel()
		for i := uint64(1); i <= 3; i++ {
			c.stop(i)
		}
	})
	for i := uint64(1); i <= 3; i++ {
		c.start(i, true, nil)
	}
	return c
}
func (c *cluster) start(i uint64, bootstrap bool, cut func(string) error) {
	c.t.Helper()
	dir := filepath.Join(c.root, fmt.Sprint(i))
	if bootstrap {
		if err := os.Mkdir(dir, 0700); err != nil {
			c.t.Fatal(err)
		}
	}
	start := time.Now()
	s, err := open(dir, c.kind, bootstrap, cut)
	if !bootstrap && os.Getenv("MMDB_P4_PHASE_DIAGNOSTICS") == "1" {
		c.t.Logf("storage restore %d: elapsed=%s err=%v", i, time.Since(start), err)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	n, err := gcs.Start(c.ctx, gcs.Config{Identity: id(i), StorageTrial: true, Bootstrap: bootstrap,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, s, &c.net)
	if err != nil {
		_ = s.Close()
		c.t.Fatal(err)
	}
	c.stores[i], c.nodes[i] = s, n
}
func (c *cluster) stop(i uint64) {
	c.t.Helper()
	if c.nodes[i] != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.nodes[i].Shutdown(ctx); err != nil {
			c.t.Error(err)
		}
		c.nodes[i] = nil
	}
	if c.stores[i] != nil {
		if err := c.stores[i].Close(); err != nil {
			c.t.Error(err)
		}
		c.stores[i] = nil
	}
}

func (c *cluster) deliver(allow func(*pb.Message) bool) {
	c.t.Helper()
	c.net.mu.Lock()
	queue := c.net.queue
	c.net.queue = nil
	c.net.mu.Unlock()
	for _, p := range queue {
		node := c.nodes[p.message.GetTo()]
		if node == nil || (allow != nil && !allow(p.message)) {
			continue
		}
		if err := node.Receive(c.ctx, p.peer, p.message); err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			c.t.Fatal(err)
		}
	}
}

// SQL использует реальные процессы и асинхронный storage. Все участники
// получают один tick общего времени, без ускорения по числу опросов.
func (c *cluster) stepSQL() {
	c.deliver(nil)
	now := time.Now()
	interval := c.transactionTickInterval
	if interval == 0 {
		interval = 25 * time.Millisecond
	}
	if now.Sub(c.sqlTick) >= interval {
		c.sqlTick = now
		for i := uint64(1); i <= 3; i++ {
			if c.nodes[i] != nil {
				_ = c.nodes[i].Tick(c.ctx)
			}
		}
	}
}

func (c *cluster) until(ticks []uint64, condition func() bool) {
	c.t.Helper()
	stride := c.tickStride
	if stride == 0 {
		stride = 3
	}
	for attempt := 0; attempt < 2200 && c.ctx.Err() == nil; attempt++ {
		if condition() {
			return
		}
		if !c.sqlTick.IsZero() {
			c.stepSQL()
			time.Sleep(time.Millisecond)
			continue
		}
		if attempt%stride == 0 {
			for _, id := range ticks {
				if c.nodes[id] != nil {
					_ = c.nodes[id].Tick(c.ctx)
				}
			}
		}
		c.deliver(nil)
		time.Sleep(time.Millisecond)
	}
	for _, n := range c.nodes {
		if n != nil {
			c.t.Log(n.Status())
		}
	}
	c.t.Fatal("не достигнуто состояние GCS")
}

func probe(label string) gcs.Command {
	return gcs.Command{Envelope: protocol.Envelope{Version: 1, Cluster: "storage-trial", Member: 1, Epoch: 1, Request: protocol.RequestID(label)},
		ID: gcs.CommandID(label), Type: gcs.RecordProbe, Value: label}
}
func (c *cluster) submit(member uint64, cmd gcs.Command) {
	c.t.Helper()
	if _, err := c.nodes[member].Submit(c.ctx, cmd); err != nil {
		c.t.Fatal(err)
	}
}
func (c *cluster) seen(member uint64, cmd gcs.Command) bool {
	r, err := c.nodes[member].Observe(c.ctx, cmd)
	return err == nil && r.Value == cmd.Value
}
func (c *cluster) leader(preferred uint64) {
	c.t.Helper()
	c.until([]uint64{preferred}, func() bool { return c.nodes[preferred].Status().Role == "StateLeader" })
}

func TestDurableStorageDurableConsensus(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			c := newCluster(t, kind)
			c.leader(1)
			anchor := probe("anchor")
			c.submit(1, anchor)
			c.until([]uint64{1}, func() bool { return c.seen(1, anchor) && c.seen(2, anchor) && c.seen(3, anchor) })
			c.net.isolate(3, true)
			cmd := probe("committed-before-transfer")
			a, b, lastC := c.nodes[1], c.nodes[2], c.nodes[3].Status().Applied
			c.submit(1, cmd)
			// После persisted ACK B разрешаем A применить решение, но не передаём
			// A→B сообщение с обновлённым commit index.
			for i := 0; i < 1500 && !c.seen(1, cmd); i++ {
				c.deliver(func(m *pb.Message) bool { return m.GetFrom() != 1 || m.GetCommit() <= lastC })
				time.Sleep(time.Millisecond)
			}
			r, err := a.Observe(c.ctx, cmd)
			if err != nil {
				t.Fatal(err)
			}
			hA, _, _ := c.stores[1].InitialState()
			hB, _, _ := c.stores[2].InitialState()
			logB, _ := c.stores[2].LastIndex()
			logC, _ := c.stores[3].LastIndex()
			if hA.GetCommit() != r.Index || hB.GetCommit() >= r.Index || logB < r.Index || logC >= r.Index || b.Status().Applied >= r.Index {
				t.Fatalf("не достигнута точная граница: A=%v B=%v B.last=%d C.last=%d result=%+v", hA, hB, logB, logC, r)
			}
			c.net.isolate(1, true)
			c.stop(1)
			c.net.isolate(3, false)
			c.until([]uint64{2, 3}, func() bool { return c.nodes[2].Status().Role == "StateLeader" })
			c.until([]uint64{2}, func() bool { return c.seen(2, cmd) && c.seen(3, cmd) })
			c.submit(2, cmd)
			next := probe("healthy-pair")
			c.submit(2, next)
			c.until([]uint64{2}, func() bool { return c.seen(2, next) && c.seen(3, next) })
			got, err := b.Observe(c.ctx, cmd)
			if err != nil || got != r {
				t.Fatalf("повтор изменил результат: %+v %v", got, err)
			}
			c.net.isolate(3, true)
			before := b.Status().Committed
			withoutQuorum := probe("without-quorum")
			c.submit(2, withoutQuorum)
			c.until(nil, func() bool { n, _ := c.stores[2].LastIndex(); return n > before })
			if c.seen(2, withoutQuorum) || b.Status().Committed != before {
				t.Fatal("commit без quorum")
			}
			c.start(1, false, nil)
			c.net.isolate(1, false)
			c.net.isolate(3, false)
			c.until([]uint64{2}, func() bool { return c.seen(1, next) && c.seen(1, cmd) })
		})
	}
}

func TestDurableStorageStaleAppendResponseAfterElection(t *testing.T) {
	c := newCluster(t, Segmented)
	c.leader(1)
	anchor := probe("response-before-election")
	c.submit(1, anchor)
	var delayed *pb.Message
	for i := 0; i < 1000 && delayed == nil; i++ {
		c.deliver(func(m *pb.Message) bool {
			if m.GetType() == pb.MsgAppResp && m.GetFrom() == 3 && m.GetTo() == 1 && !m.GetReject() {
				delayed = proto.CloneOf(m)
			}
			return true
		})
		time.Sleep(time.Millisecond)
	}
	if delayed == nil {
		t.Fatal("не получен Append response")
	}
	c.until([]uint64{1}, func() bool { return c.seen(1, anchor) && c.seen(2, anchor) && c.seen(3, anchor) })
	c.net.isolate(1, true)
	var leader uint64
	c.until([]uint64{2, 3}, func() bool {
		for _, member := range []uint64{2, 3} {
			state := c.nodes[member].Status()
			if state.Role == "StateLeader" && state.Committed > delayed.GetIndex() {
				leader = member
				return true
			}
		}
		return false
	})
	follower := 5 - leader
	c.net.isolate(follower, true)
	before := c.nodes[leader].Status().Committed
	next := probe("response-after-election")
	c.submit(leader, next)
	c.until(nil, func() bool { n, _ := c.stores[leader].LastIndex(); return n > before })

	// Моделируем повторную доставку ответа из прежнего term.
	// Даже index текущей записи из устаревшего term не подтверждает quorum.
	delayed.From = proto.Uint64(follower)
	delayed.To = proto.Uint64(leader)
	delayed.Index = proto.Uint64(before + 1)
	identity := id(follower)
	peer := gcs.Peer{Member: identity.Member, Cluster: identity.Cluster, Epoch: identity.Epoch, Version: identity.Version}
	for i := 0; i < 2; i++ {
		if err := c.nodes[leader].Receive(c.ctx, peer, delayed); err != nil {
			t.Fatal(err)
		}
	}
	stored, _, err := c.stores[leader].InitialState()
	if err != nil || stored.GetTerm() <= delayed.GetTerm() || stored.GetCommit() != before || c.seen(leader, next) {
		t.Fatalf("устаревший ответ изменил durable state: %v, %v", stored, err)
	}
	c.net.isolate(follower, false)
	c.until([]uint64{leader}, func() bool { return c.seen(leader, next) && c.seen(follower, next) })
}

func TestDurableStorageSnapshotInstall(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			c := newCluster(t, kind)
			c.leader(1)
			c.net.isolate(3, true)
			first := probe("before-snapshot")
			c.submit(1, first)
			c.until([]uint64{1}, func() bool { return c.seen(1, first) && c.seen(2, first) })
			original, _ := c.nodes[1].Observe(c.ctx, first)
			c.until(nil, func() bool { return c.nodes[1].Status().PendingAppend == 0 })
			if err := c.nodes[1].Compact(c.ctx); err != nil {
				t.Fatal(err)
			}
			snap, _ := c.stores[1].Snapshot()
			if snap.GetMetadata().GetIndex() < original.Index {
				t.Fatal("snapshot без результата")
			}
			start, _ := c.stores[1].FirstIndex()
			if start != snap.GetMetadata().GetIndex()+1 {
				t.Fatal("префикс не удалён")
			}
			suffix := probe("after-snapshot")
			c.submit(1, suffix)
			c.until([]uint64{1}, func() bool { return c.seen(1, suffix) })
			c.net.isolate(3, false)
			c.until([]uint64{1}, func() bool { return c.seen(3, suffix) && c.seen(3, first) })
			installed, _ := c.stores[3].Snapshot()
			if installed.GetMetadata().GetIndex() != snap.GetMetadata().GetIndex() {
				t.Fatal("MsgSnap не установлен")
			}
			c.stop(3)
			c.start(3, false, nil)
			c.until([]uint64{1}, func() bool { return c.seen(3, suffix) })
			got, err := c.nodes[3].Observe(c.ctx, first)
			if err != nil || got != original {
				t.Fatal(got, err)
			}
			c.net.mu.Lock()
			defer c.net.mu.Unlock()
			if c.net.snapshots == 0 {
				t.Fatal("MsgSnap не отправлен")
			}
		})
	}
}

func TestDurableStorageStorageIdentity(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			s := create(t, dir, kind)
			defer s.Close()
			for _, identity := range []gcs.Identity{id(2), {Cluster: "other", Member: 1, Epoch: 1, Voters: [3]protocol.MemberID{1, 2, 3}, Version: 1}} {
				_, err := gcs.Start(t.Context(), gcs.Config{Identity: identity, StorageTrial: true}, s, &network{})
				if foundation.Classify(err) != foundation.InvalidIdentity {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestDurableStorageSlowStorage(t *testing.T) {
	if testing.Short() {
		t.Skip("профили latency до 500 ms")
	}
	for _, kind := range candidates {
		for _, target := range []uint64{1, 2} {
			for _, wait := range []time.Duration{time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond} {
				t.Run(fmt.Sprintf("%s/%d/%s", kind, target, wait), func(t *testing.T) {
					c := newCluster(t, kind)
					c.stop(target)
					var delay atomic.Int64
					phase := map[string]string{Image: "image.written", Segmented: "segment.written", Bolt: "bolt.before-commit"}[kind]
					c.start(target, false, func(candidate string) error {
						if candidate == phase {
							if value := delay.Swap(0); value != 0 {
								time.Sleep(time.Duration(value))
							}
						}
						return nil
					})
					c.leader(1)
					currentLeader := uint64(1)
					cmd := probe(fmt.Sprintf("delay-%s", wait))
					initialTerm := c.nodes[currentLeader].Status().Term
					start := time.Now()
					delay.Store(int64(wait))
					c.submit(currentLeader, cmd)
					peak := 0
					var maxTick, timeToResult time.Duration
					var previousTick time.Time
					c.until(nil, func() bool {
						pending := c.nodes[target].Status().PendingAppend
						peak = max(peak, pending)
						if time.Since(previousTick) >= 5*time.Millisecond {
							previousTick = time.Now()
							for i := uint64(1); i <= 3; i++ {
								tickStarted := time.Now()
								if err := c.nodes[i].Tick(c.ctx); err != nil {
									t.Fatal(err)
								}
								if i == target {
									maxTick = max(maxTick, time.Since(tickStarted))
								}
							}
						}
						for i := uint64(1); i <= 3; i++ {
							node := c.nodes[i]
							if node.Status().Role == "StateLeader" && i != currentLeader {
								if _, err := node.Submit(c.ctx, cmd); err == nil {
									currentLeader = i
								}
							}
							if timeToResult == 0 && c.seen(i, cmd) {
								timeToResult = time.Since(start)
							}
						}
						return delay.Load() == 0 && c.seen(currentLeader, cmd) && c.seen(target, cmd)
					})
					if pending := c.nodes[target].Status().PendingAppend; pending > 4 || peak > 4 {
						t.Fatalf("append очередь превысила предел: %d", peak)
					}
					if wait >= 50*time.Millisecond && (maxTick == 0 || maxTick >= wait) {
						t.Fatalf("Tick задержан: %s при Save %s", maxTick, wait)
					}
					t.Logf("backend=%s target=%d delay=%s tick_max=%s first_result=%s target_apply=%s pending_peak=%d term_delta=%d",
						kind, target, wait, maxTick, timeToResult, time.Since(start), peak, c.nodes[currentLeader].Status().Term-initialTerm)
				})
			}
		}
	}
}

func TestDurableStorageShutdownPending(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			c := newCluster(t, kind)
			c.stop(1)
			var gate atomic.Bool
			entered := make(chan struct{})
			release := make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			phase := map[string]string{Image: "image.written", Segmented: "segment.written", Bolt: "bolt.before-commit"}[kind]
			c.start(1, false, func(candidate string) error {
				if candidate == phase && gate.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
				return nil
			})
			c.leader(1)
			anchor := probe("shutdown-anchor")
			c.submit(1, anchor)
			c.until([]uint64{1}, func() bool { return c.seen(1, anchor) && c.nodes[1].Status().PendingAppend == 0 })
			gate.Store(true)
			c.submit(1, probe("unknown-at-shutdown"))
			select {
			case <-entered:
			case <-c.ctx.Done():
				t.Fatal("не достигнута граница Save")
			}
			run := c.nodes[1]
			short, cancel := context.WithTimeout(c.ctx, 10*time.Millisecond)
			defer cancel()
			if err := run.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			close(release)
			c.stop(1)
			c.start(1, false, nil)
			c.until(nil, func() bool { return c.seen(1, anchor) })
		})
	}
}
