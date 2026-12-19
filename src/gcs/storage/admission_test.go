package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

type transactionReply struct {
	out gcs.TransactionOutcome
	err error
}

func txCall[T any](c *cluster, ticks []uint64, fn func(context.Context) T) T {
	c.t.Helper()
	// После выбора первоначального лидера общий Raft clock должен идти
	// одинаково для всех живых участников. Ускоренные ticks одного
	// лидера во время асинхронного fsync искусственно теряют quorum,
	// тогда как lease follower остаётся замороженным.
	if c.sqlTick.IsZero() {
		c.sqlTick = time.Now()
		defer func() { c.sqlTick = time.Time{} }()
	}
	// В продуктовом локальном профиле tick равен 100 ms. При 25 ms
	// check-quorum истекал за 250 ms во время наблюдавшегося fsync/CPU
	// contention; сохраняем исходный deadline каждой команды.
	previousInterval := c.transactionTickInterval
	c.transactionTickInterval = 100 * time.Millisecond
	defer func() { c.transactionTickInterval = previousInterval }()
	ctx, cancel := context.WithTimeout(c.ctx, 900*time.Millisecond)
	defer cancel()
	result := make(chan T, 1)
	go func() { result <- fn(ctx) }()
	var out T
	c.until(ticks, func() bool {
		select {
		case out = <-result:
			return true
		default:
			return false
		}
	})
	return out
}

func transact(c *cluster, leader uint64, id string, req gcs.TransactionRequest, code foundation.Kind) gcs.TransactionOutcome {
	c.t.Helper()
	node := c.nodes[leader]
	started := time.Now()
	r := txCall(c, []uint64{leader}, func(ctx context.Context) transactionReply {
		out, err := node.Transact(ctx, gcs.CommandID(id), req)
		return transactionReply{out, err}
	})
	if foundation.Classify(r.err) != code {
		for i := uint64(1); i <= 3; i++ {
			if c.nodes[i] != nil {
				c.t.Logf("%s: member=%d status=%+v", id, i, c.nodes[i].Status())
			}
		}
		c.t.Fatalf("%s: %v, требуется %s (elapsed=%s)", id, r.err, code, time.Since(started))
	}
	return r.out
}

func txOrigin(member uint64) gcs.Origin {
	return gcs.Origin{Member: protocol.MemberID(member), Epoch: 1, Generation: fmt.Sprintf("pg-%d", member)}
}

func txReady(c *cluster, leader, member, watermark uint64) {
	origin := txOrigin(member)
	transact(c, leader, fmt.Sprintf("ready-%d-%d", member, watermark), gcs.TransactionRequest{
		Operation: gcs.PublishReadiness, Origin: origin, Watermark: watermark, EvidenceVersion: watermark + 1, Ready: true}, "")
}

func txRegister(c *cluster, leader uint64, label string) (gcs.TransactionRequest, protocol.TransactionID) {
	request := gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
		Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: label}, Intent: sha256.Sum256([]byte(label))}
	return request, transact(c, leader, "key-"+label, request, "").ID
}

func txBootstrap(c *cluster, leader uint64) {
	c.leader(leader)
	for member := uint64(1); member <= 3; member++ {
		transact(c, leader, fmt.Sprintf("gen-%d", member), gcs.TransactionRequest{Operation: gcs.RegisterGeneration, Origin: txOrigin(member)}, "")
		txReady(c, leader, member, 0)
	}
}

func txGrant(c *cluster, leader, origin uint64, id protocol.TransactionID, name string) gcs.GrantToken {
	got := transact(c, leader, name, gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: id, Origin: txOrigin(origin)}, "")
	if got.Grant.Index == 0 {
		c.t.Fatal("отсутствует committed grant")
	}
	return got.Grant
}

func txCommit(token gcs.GrantToken) gcs.TransactionRequest {
	material := []byte("синтетический Write Set")
	return gcs.TransactionRequest{Operation: gcs.ChooseDecision, ID: token.ID, Origin: token.Origin, Token: token,
		Decision: gcs.Commit, FullTransactionID: 42, Material: material, Fingerprint: sha256.Sum256(material)}
}

func txProof(token gcs.GrantToken, decision gcs.TransactionOutcome, member uint64) gcs.TransactionRequest {
	return gcs.TransactionRequest{Operation: gcs.PublishApplyReceipt, ID: token.ID, Token: token, Origin: txOrigin(member), Receipt: gcs.ApplyReceipt{
		Origin: txOrigin(member), ID: fmt.Sprintf("receipt-%d", member), DecisionIndex: decision.DecisionIndex,
		Sequence: decision.Sequence, Watermark: decision.Sequence, Fingerprint: txCommit(token).Fingerprint}}
}

func txLookup(c *cluster, leader uint64, key gcs.TransactionKey, want foundation.Kind) gcs.TransactionOutcome {
	c.t.Helper()
	node := c.nodes[leader]
	r := txCall(c, []uint64{leader}, func(ctx context.Context) transactionReply {
		out, found, err := node.LookupOutcome(ctx, key.Scope, key.Key, "")
		if err == nil && !found {
			return transactionReply{err: foundation.Wrap(foundation.StaleState, "test.lookup", nil)}
		}
		return transactionReply{out, err}
	})
	if foundation.Classify(r.err) != want {
		for i := uint64(1); i <= 3; i++ {
			if c.nodes[i] != nil {
				c.t.Logf("lookup: member=%d status=%+v", i, c.nodes[i].Status())
			}
		}
		c.t.Fatalf("lookup: %v, требуется %s", r.err, want)
	}
	return r.out
}

type suspected struct{}

func (suspected) Suspect(context.Context, gcs.GrantToken) bool { return true }

func txPairLeader(c *cluster, a, b uint64) uint64 {
	c.t.Helper()
	// В snapshot/aborted fixture наблюдались два PreCandidate после
	// исчерпания числа опросов. Ждём ограниченную фазу реального election
	// с общей штатной частотой ticks и подтверждённым term на здоровой паре.
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	previousInterval := c.transactionTickInterval
	c.transactionTickInterval = 100 * time.Millisecond
	defer func() { c.transactionTickInterval = previousInterval }()
	if c.sqlTick.IsZero() {
		c.sqlTick = time.Now()
		defer func() { c.sqlTick = time.Time{} }()
	}
	for ctx.Err() == nil {
		for _, pair := range [][2]uint64{{a, b}, {b, a}} {
			leader, follower := c.nodes[pair[0]].Status(), c.nodes[pair[1]].Status()
			term, err := c.stores[pair[0]].Term(leader.Applied)
			if leader.Role == "StateLeader" && err == nil && term == leader.Term &&
				follower.Leader == leader.Member && follower.Term == leader.Term && follower.Applied >= leader.Applied {
				return pair[0]
			}
		}
		c.stepSQL()
		time.Sleep(time.Millisecond)
	}
	c.t.Fatalf("не достигнута согласованная election boundary: %v; %v", c.nodes[a].Status(), c.nodes[b].Status())
	return 0
}

func completeP4(c *cluster, leader, other uint64, token gcs.GrantToken, prefix string) {
	c.t.Helper()
	decision := transact(c, leader, prefix+"-commit", txCommit(token), "")
	for _, member := range []uint64{leader, other} {
		transact(c, leader, fmt.Sprintf("%s-receipt-%d", prefix, member), txProof(token, decision, member), "")
	}
	release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: token.ID, Token: token, Origin: txOrigin(leader)}
	if !transact(c, leader, prefix+"-release", release, "").Released {
		c.t.Fatal("нет RELEASE следующей транзакции")
	}
}

func TestDistributedTransactionHealthyPair(t *testing.T) {
	for origin := uint64(1); origin <= 3; origin++ {
		for _, commit := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/%t", origin, commit), func(t *testing.T) {
				c := newCluster(t, Segmented)
				txBootstrap(c, origin)
				reg, id := txRegister(c, origin, "original")
				token := txGrant(c, origin, origin, id, "original-grant")
				request := txCommit(token)
				var decided gcs.TransactionOutcome
				if commit {
					decided = transact(c, origin, "decision", request, "")
				}
				other := origin%3 + 1
				third := other%3 + 1
				c.until([]uint64{origin}, func() bool {
					return c.nodes[other].Status().Applied >= c.nodes[origin].Status().Applied && c.nodes[third].Status().Applied >= c.nodes[origin].Status().Applied
				})
				c.net.isolate(origin, true)
				txLookup(c, origin, reg.Key, foundation.UnknownOutcome)
				c.stop(origin)
				pairStart := time.Now()
				leader := txPairLeader(c, other, third)
				if leader != other {
					other, third = third, other
				}
				node := c.nodes[other]
				resolveStart := time.Now()
				resolved := txCall(c, []uint64{other}, func(ctx context.Context) transactionReply {
					out, _, err := node.ResolveSuspected(ctx, "resolve", token, suspected{})
					return transactionReply{out, err}
				})
				resolveDuration := time.Since(resolveStart)
				if resolved.err != nil {
					t.Fatal(resolved.err)
				}
				repeated := transact(c, other, "resolve-repeat", gcs.TransactionRequest{
					Operation: gcs.ResolveTransaction, ID: id, Token: token, Origin: txOrigin(other)}, "")
				if repeated != resolved.out {
					t.Fatal("повтор Resolve изменил результат", repeated, resolved.out)
				}
				release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: id, Token: token, Origin: txOrigin(other)}
				if commit {
					if resolved.out.Decision != gcs.Commit {
						t.Fatal(resolved)
					}
					transact(c, other, "early-release", release, "insufficient_receipts")
					first := txProof(token, decided, other)
					transact(c, other, "proof-one", first, "")
					transact(c, other, "proof-repeat", first, "")
					transact(c, other, "one-release", release, "insufficient_receipts")
					transact(c, other, "proof-two", txProof(token, decided, third), "")
					if !transact(c, other, "release", release, "").Released {
						t.Fatal("нет RELEASE")
					}
					txReady(c, other, other, 1)
				} else {
					if resolved.out.Decision != gcs.Abort || resolved.out.Reason != "REVOKED" || !resolved.out.Released {
						t.Fatal(resolved)
					}
					transact(c, other, "late", request, "stale_grant")
				}
				transact(c, other, "key-original", reg, "")
				conflict := reg
				conflict.Intent = sha256.Sum256([]byte("конфликт"))
				transact(c, other, "registration-conflict", conflict, "conflicting_key")
				out := txLookup(c, other, reg.Key, "")
				if out.ID != id || out.Decision != resolved.out.Decision || !out.Released {
					t.Fatal(out)
				}
				_, next := txRegister(c, other, "next")
				nextToken := txGrant(c, other, other, next, "next-grant")
				completeP4(c, other, third, nextToken, "next")
				t.Logf("origin=%d commit=%t resolve=%s pair_next_commit=%s", origin, commit, resolveDuration, time.Since(pairStart))
			})
		}
	}
}

func TestDistributedTransactionTransactionSnapshot(t *testing.T) {
	for _, phase := range []string{"grant", "decision", "one", "two", "released", "aborted", "revoked", "registered"} {
		t.Run(phase, func(t *testing.T) {
			c := newCluster(t, Segmented)
			c.leader(1)
			// До и после восстановления оба участника пары тикают
			// по общему времени, пока storage сохраняет состояние.
			c.sqlTick = time.Now()
			txBootstrap(c, 1)
			c.net.isolate(3, true)
			reg, id := txRegister(c, 1, "checkpoint")
			var token gcs.GrantToken
			var decision gcs.TransactionOutcome
			var commitRequest gcs.TransactionRequest
			if phase != "registered" {
				token = txGrant(c, 1, 1, id, "grant")
			}
			release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: id, Token: token, Origin: txOrigin(2)}
			switch phase {
			case "decision", "one", "two", "released":
				commitRequest = txCommit(token)
				decision = transact(c, 1, "commit", commitRequest, "")
				if phase != "decision" {
					transact(c, 1, "receipt-one", txProof(token, decision, 1), "")
				}
				if phase == "two" || phase == "released" {
					transact(c, 1, "receipt-two", txProof(token, decision, 2), "")
				}
				if phase == "released" {
					transact(c, 1, "release", release, "")
				}
			case "revoked":
				transact(c, 1, "revoke", gcs.TransactionRequest{Operation: gcs.ResolveTransaction, ID: id, Token: token, Origin: txOrigin(2)}, "")
			case "aborted":
				transact(c, 1, "abort", gcs.TransactionRequest{Operation: gcs.ChooseDecision, ID: id, Token: token,
					Origin: token.Origin, Decision: gcs.Abort, Reason: "ROLLBACK"}, "")
				if !transact(c, 1, "release", release, "").Released {
					t.Fatal("отсутствует RELEASE для ABORT")
				}
			}
			before := txLookup(c, 1, reg.Key, "")
			c.until([]uint64{1}, func() bool {
				return c.nodes[1].Status().PendingAppend == 0 && c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied
			})
			start := time.Now()
			if err := c.nodes[1].Compact(c.ctx); err != nil {
				t.Fatal(err)
			}
			compactDuration := time.Since(start)
			snap, _ := c.stores[1].Snapshot()
			barrierBytes := len(snap.GetData())
			for i := 0; i < 10; i++ {
				txLookup(c, 1, reg.Key, "")
			}
			c.until([]uint64{1}, func() bool { return c.nodes[1].Status().PendingAppend == 0 })
			if err := c.nodes[1].Compact(c.ctx); err != nil {
				t.Fatal(err)
			}
			snap, _ = c.stores[1].Snapshot()
			if len(snap.GetData())-barrierBytes > 4 {
				t.Fatal("барьеры увеличили snapshot")
			}
			start = time.Now()
			c.net.isolate(3, false)
			c.until([]uint64{1}, func() bool {
				got, _ := c.stores[3].Snapshot()
				return got.GetMetadata().GetIndex() == snap.GetMetadata().GetIndex()
			})
			installDuration := time.Since(start)
			tail, tailID := txRegister(c, 1, "auto-tail")
			tailIndex := c.nodes[1].Status().Applied
			if tailIndex <= snap.GetMetadata().GetIndex() {
				t.Fatal("регистрация должна находиться в WAL tail")
			}
			c.until([]uint64{1}, func() bool { return c.nodes[3].Status().Applied >= tailIndex })
			c.stop(1)
			c.stop(3)
			c.start(3, false, nil)
			start = time.Now()
			leader := txPairLeader(c, 3, 2)
			electionDuration := time.Since(start)
			if got := txLookup(c, leader, reg.Key, ""); got != before {
				t.Fatal(before, got)
			}
			if got := txLookup(c, leader, tail.Key, ""); got.ID != tailID || got.Decision != "" {
				t.Fatal("потерян binding из WAL tail", got)
			}
			t.Logf("snapshot=(%d,%d) tail_index=%d before=%+v после восстановления совпадает",
				snap.GetMetadata().GetIndex(), snap.GetMetadata().GetTerm(), tailIndex, before)
			if got := transact(c, leader, "key-checkpoint", reg, ""); got.ID != id || got.Grant.Index != 0 {
				t.Fatal(got)
			}
			if commitRequest.Operation != "" {
				node := c.nodes[leader]
				got := txCall(c, []uint64{leader}, func(ctx context.Context) gcs.RecoveryDecision {
					info, err := node.ReadRecoveryDecision(ctx, id)
					if err != nil {
						return gcs.RecoveryDecision{}
					}
					return info
				})
				if got.FullTransactionID != 42 || got.Fingerprint != commitRequest.Fingerprint || string(got.Material) != string(commitRequest.Material) {
					t.Fatal("потеря материала")
				}
				if phase == "one" {
					transact(c, leader, "need-second", release, "insufficient_receipts")
					transact(c, leader, "replacement-proof", txProof(token, decision, 3), "")
				}
				if phase == "one" || phase == "two" {
					if !transact(c, leader, "after-restart-release", release, "").Released {
						t.Fatal("нет RELEASE")
					}
					txReady(c, leader, 3, 1)
					_, next := txRegister(c, leader, "after-restore")
					nextToken := txGrant(c, leader, 3, next, "after-restore-grant")
					completeP4(c, leader, 5-leader, nextToken, "after-restore")
				}
			}
			t.Logf("phase=%s snapshot_bytes=%d compaction=%s installation=%s election=%s", phase, barrierBytes, compactDuration, installDuration, electionDuration)
		})
	}
}

func TestDistributedTransactionCapacityAndNoQuorum(t *testing.T) {
	c := newCluster(t, Segmented)
	c.leader(1)
	// Все участники получают общий тик, пока асинхронный storage
	// завершает запись. Аренда follower не должна зависеть от опроса лидера.
	c.sqlTick = time.Now()
	txBootstrap(c, 1)
	_, id := txRegister(c, 1, "reserve")
	token := txGrant(c, 1, 1, id, "grant")
	limit, err := c.nodes[1].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < limit.Limit; i++ {
		txRegister(c, 1, fmt.Sprintf("pending-%d", i))
	}
	overflow := gcs.TransactionRequest{
		Operation: gcs.RegisterTransaction, Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: "overflow"}, Intent: sha256.Sum256([]byte("overflow"))}
	transact(c, 1, "overflow", overflow, "capacity_exceeded")
	c.until([]uint64{1}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	c.net.isolate(1, true)
	transact(c, 1, "isolated", txCommit(token), foundation.UnknownCommandOutcome)
	c.stop(1)
	leader := txPairLeader(c, 2, 3)
	reg := gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: "reserve"}
	if got := txLookup(c, leader, reg, ""); got.Decision != "" {
		t.Fatal("COMMIT без quorum", got)
	}
	decision := transact(c, leader, "capacity-commit", txCommit(token), "")
	transact(c, leader, "capacity-proof-2", txProof(token, decision, 2), "")
	transact(c, leader, "capacity-proof-3", txProof(token, decision, 3), "")
	release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: id, Token: token, Origin: txOrigin(2)}
	if !transact(c, leader, "capacity-release", release, "").Released {
		t.Fatal("capacity заблокировал completion")
	}
	other := overflow
	other.Key.Key = "pending-1"
	other.Intent = sha256.Sum256([]byte(other.Key.Key))
	old := transact(c, leader, "existing-key", other, "")
	transact(c, leader, "capacity-grant", gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: old.ID, Origin: txOrigin(2)}, "capacity_exceeded")
}

func TestDistributedTransactionStorageFailureBeforeResponse(t *testing.T) {
	c := newCluster(t, Segmented)
	c.stop(1)
	var armed atomic.Bool
	c.start(1, false, func(point string) error {
		if armed.Load() && point == "segment.written" {
			return errors.New("барьер записи")
		}
		return nil
	})
	c.leader(1)
	reg, id := txRegister(c, 1, "storage-cut")
	c.until([]uint64{1}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	armed.Store(true)
	newRequest := reg
	newRequest.Key.Key = "uncertain"
	req := c.nodes[1]
	reply := txCall(c, []uint64{1}, func(ctx context.Context) transactionReply {
		out, err := req.Transact(ctx, "storage-failed", newRequest)
		return transactionReply{out, err}
	})
	if reply.err == nil || reply.out.ID != "" {
		t.Fatal(reply)
	}
	c.until(nil, func() bool { return req.Status().State == "halted" })
	if req.Status().ErrorClass != foundation.StorageFailure {
		t.Fatal(req.Status())
	}
	c.stop(1)
	leader := txPairLeader(c, 2, 3)
	if txLookup(c, leader, reg.Key, "").ID != id {
		t.Fatal("потерян сохранённый префикс")
	}
	txLookup(c, leader, newRequest.Key, foundation.StaleState)
}

func TestDistributedTransactionRetentionWorkload(t *testing.T) {
	if testing.Short() {
		t.Skip("измерительный профиль")
	}
	for _, count := range []int{4, 16, 31} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			budget := 20 * time.Second
			// Общий бюджет включает workload, compaction и холодный
			// restart. Исходные 20 с доступны для отдельного замера.
			if count >= 16 && os.Getenv("MMDB_P4_ORIGINAL_BUDGET") != "1" {
				budget = 40 * time.Second
			}
			diagnostic := os.Getenv("MMDB_P4_PHASE_DIAGNOSTICS") == "1"
			if diagnostic {
				budget = 90 * time.Second
			}
			t.Logf("бюджет test harness: %s, diagnostic=%t", budget, diagnostic)
			c := newClusterWithin(t, Segmented, budget)
			phase := time.Now()
			c.tickStride = 16
			txBootstrap(c, 1)
			var sums [7]time.Duration
			var lookup gcs.TransactionRequest
			var expected gcs.TransactionOutcome
			for i := 0; i < count; i++ {
				l := fmt.Sprintf("work-%d", i)
				start := time.Now()
				reg, id := txRegister(c, 1, l)
				lookup = reg
				sums[0] += time.Since(start)
				start = time.Now()
				token := txGrant(c, 1, 1, id, l+"-grant")
				sums[1] += time.Since(start)
				start = time.Now()
				decision := transact(c, 1, l+"-commit", txCommit(token), "")
				sums[2] += time.Since(start)
				start = time.Now()
				transact(c, 1, l+"-receipt-1", txProof(token, decision, 1), "")
				transact(c, 1, l+"-receipt-2", txProof(token, decision, 2), "")
				sums[3] += time.Since(start)
				start = time.Now()
				transact(c, 1, l+"-release", gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: id, Token: token, Origin: txOrigin(1)}, "")
				sums[4] += time.Since(start)
				start = time.Now()
				expected = txLookup(c, 1, reg.Key, "")
				sums[5] += time.Since(start)
				start = time.Now()
				txReady(c, 1, 1, decision.Sequence)
				sums[6] += time.Since(start)
			}
			t.Logf("workload: elapsed=%s, count=%d", time.Since(phase), count)
			status, err := c.nodes[1].InspectAdmission(c.ctx)
			if err != nil || status.Registered != count || status.Sequence != uint64(count) {
				t.Fatal(status, err)
			}
			c.until([]uint64{1}, func() bool { return c.nodes[1].Status().PendingAppend == 0 })
			before := p4FileBytes(t, filepath.Join(c.root, "1"))
			phase = time.Now()
			if err := c.nodes[1].Compact(c.ctx); err != nil {
				t.Fatalf("compaction: elapsed=%s: %v", time.Since(phase), err)
			}
			t.Logf("compaction: elapsed=%s", time.Since(phase))
			snap, err := c.stores[1].Snapshot()
			if err != nil || snap.GetMetadata().GetIndex() == 0 {
				t.Fatal(snap.GetMetadata(), err)
			}
			first, err := c.stores[1].FirstIndex()
			if err != nil || first != snap.GetMetadata().GetIndex()+1 {
				t.Fatal("неверная граница compaction", first, err)
			}
			t.Logf("до restart: key=%+v outcome=%+v admission=%+v snapshot=(%d,%d) first=%d", lookup.Key,
				expected, status, snap.GetMetadata().GetIndex(), snap.GetMetadata().GetTerm(), first)
			after := p4FileBytes(t, filepath.Join(c.root, "1"))
			phase = time.Now()
			for member := uint64(1); member <= 3; member++ {
				c.stop(member)
			}
			t.Logf("shutdown: elapsed=%s", time.Since(phase))
			c.net.mu.Lock()
			c.net.queue = nil
			c.net.mu.Unlock()
			start := time.Now()
			c.start(1, false, nil)
			restart := time.Since(start)
			t.Logf("после старта 1: elapsed=%s budget=%v status=%+v", restart, c.ctx.Err(), c.nodes[1].Status())
			for member := uint64(2); member <= 3; member++ {
				start = time.Now()
				c.start(member, false, nil)
				t.Logf("после старта %d: elapsed=%s budget=%v status=%+v", member, time.Since(start), c.ctx.Err(), c.nodes[member].Status())
			}
			start = time.Now()
			c.leader(1)
			t.Logf("после выборов: elapsed=%s budget=%v status=%+v", time.Since(start), c.ctx.Err(), c.nodes[1].Status())
			if diagnostic {
				start = time.Now()
				target := snap.GetMetadata().GetIndex()
				c.until([]uint64{1}, func() bool {
					return c.nodes[2].Status().Applied >= target && c.nodes[3].Status().Applied >= target
				})
				t.Logf("catch-up: elapsed=%s target=%d applied=(%d,%d)", time.Since(start), target, c.nodes[2].Status().Applied, c.nodes[3].Status().Applied)
			}
			start = time.Now()
			restored, err := c.nodes[1].InspectAdmission(c.ctx)
			t.Logf("после restart: elapsed=%s admission=%+v status=%+v", time.Since(start), restored, c.nodes[1].Status())
			if err != nil || restored.Registered != count || restored.Sequence != uint64(count) {
				t.Fatal(restored, err)
			}
			start = time.Now()
			if actual := txLookup(c, 1, lookup.Key, ""); actual != expected || actual.Sequence != uint64(count) {
				t.Fatalf("потерян последний результат: actual=%+v expected=%+v", actual, expected)
			}
			t.Logf("lookup подтверждён: elapsed=%s applied=%d commit=%d term=%d", time.Since(start), c.nodes[1].Status().Applied,
				c.nodes[1].Status().Committed, c.nodes[1].Status().Term)
			for i := range sums {
				sums[i] /= time.Duration(count)
			}
			c.net.mu.Lock()
			peak := c.net.peak
			c.net.mu.Unlock()
			t.Logf("n=%d avg[register grant decision two-receipts release lookup readiness]=%v metadata=%d snapshot=%d files_before=%d files_after=%d restart=%s queue_peak=%d", count, sums, status.MetadataBytes, len(snap.GetData()), before, after, restart, peak)
		})
	}
}

func p4FileBytes(t *testing.T, directory string) int64 {
	t.Helper()
	var size int64
	err := filepath.WalkDir(directory, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err == nil {
			size += info.Size()
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return size
}

func TestDistributedTransactionScopeAndRegistrationResponse(t *testing.T) {
	c := newCluster(t, Segmented)
	c.leader(1)
	key := gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "trusted-fixture"}, Key: "already-known"}
	request := gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Key: key, Intent: sha256.Sum256([]byte("profile"))}
	c.net.isolate(3, true)
	// Вызывающий теряет ответ после применения, сохраняя только исходный ключ.
	transact(c, 1, "registration-response-discarded", request, "")
	if c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied {
		t.Fatal("не создано отставание follower")
	}
	stale := c.nodes[3]
	staleErr := txCall(c, []uint64{1}, func(ctx context.Context) error {
		_, _, err := stale.LookupOutcome(ctx, key.Scope, key.Key, "")
		return err
	})
	if foundation.Classify(staleErr) != foundation.UnknownOutcome {
		t.Fatal(staleErr)
	}
	c.net.isolate(3, false)
	c.until([]uint64{1}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	c.stop(1)
	leader := txPairLeader(c, 2, 3)
	before := txLookup(c, leader, key, "")
	retry := transact(c, leader, "registration-response-retry", request, "")
	if before.ID != retry.ID || retry.ID == "" || retry.Grant.Index != 0 {
		t.Fatal(before, retry)
	}
	node := c.nodes[leader]
	err := txCall(c, []uint64{leader}, func(ctx context.Context) error {
		scope := key.Scope
		scope.Principal = "other-fixture"
		_, found, err := node.LookupOutcome(ctx, scope, "", retry.ID)
		if found {
			return errors.New("раскрыт исход для другой области")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	conflict := request
	conflict.Intent = sha256.Sum256([]byte("другие параметры"))
	transact(c, leader, "registration-mismatch", conflict, "conflicting_key")
}

func TestDistributedTransactionAppliedGrantAndConcurrentRequests(t *testing.T) {
	c := newCluster(t, Segmented)
	txBootstrap(c, 1)
	_, first := txRegister(c, 1, "race-a")
	_, second := txRegister(c, 1, "race-b")
	c.until([]uint64{1}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	for _, member := range []uint64{2, 3} {
		c.net.isolate(member, true)
	}
	node := c.nodes[1]
	before, _ := c.stores[1].LastIndex()
	startGrant := func(ctx context.Context, id protocol.TransactionID, name string) <-chan transactionReply {
		ch := make(chan transactionReply, 1)
		go func() {
			result, err := node.Transact(ctx, gcs.CommandID(name), gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: id, Origin: txOrigin(1)})
			ch <- transactionReply{result, err}
		}()
		return ch
	}
	one := startGrant(c.ctx, first, "race-a-grant")
	two := startGrant(c.ctx, second, "race-b-grant")
	c.until(nil, func() bool { last, _ := c.stores[1].LastIndex(); return last >= before+2 })
	for _, result := range []<-chan transactionReply{one, two} {
		select {
		case r := <-result:
			t.Fatalf("ответ до committed apply: %+v", r)
		default:
		}
	}
	diagnostics, err := node.InspectAdmission(c.ctx)
	if err != nil || diagnostics.Active != "" {
		t.Fatal(diagnostics, err)
	}
	for _, member := range []uint64{2, 3} {
		c.net.isolate(member, false)
	}
	var granted gcs.GrantToken
	occupied := 0
	for _, result := range []<-chan transactionReply{one, two} {
		var r transactionReply
		c.until([]uint64{1}, func() bool {
			select {
			case r = <-result:
				return true
			default:
				return false
			}
		})
		if r.err == nil {
			granted = r.out.Grant
		} else if foundation.Classify(r.err) == "admission_occupied" {
			occupied++
		} else {
			t.Fatal(r.err)
		}
	}
	if occupied != 1 || granted.Index == 0 {
		t.Fatal(granted, occupied)
	}
	decision := transact(c, 1, "race-commit", txCommit(granted), "")
	transact(c, 1, "race-proof-1", txProof(granted, decision, 1), "")
	transact(c, 1, "race-proof-2", txProof(granted, decision, 2), "")
	c.until([]uint64{1}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	c.net.isolate(1, true)
	release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: granted.ID, Token: granted, Origin: txOrigin(1)}
	transact(c, 1, "release-isolated", release, foundation.UnknownCommandOutcome)
	c.stop(1)
	leader := txPairLeader(c, 2, 3)
	out := transact(c, leader, "release-restored", release, "")
	if !out.Released {
		t.Fatal(out)
	}
}

func TestUngrantedCancellationSerializesWithGrant(t *testing.T) {
	c := newCluster(t, Segmented)
	txBootstrap(c, 1)
	owner := txOrigin(1)
	const clusterID protocol.ClusterID = "storage-trial"
	register := func(label string, proof [32]byte) (gcs.TransactionRequest, gcs.TransactionOutcome) {
		t.Helper()
		req := gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Origin: owner,
			Key:    gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: label},
			Intent: sha256.Sum256([]byte(label))}
		req.CancellationCommitment = gcs.CancellationCommitment(clusterID, req.Key, owner, proof)
		return req, transact(c, 1, "register-"+label, req, "")
	}
	proof := sha256.Sum256([]byte("fixture-cancel-first"))
	request, original := register("cancel-first", proof)
	cancel := gcs.TransactionRequest{Operation: gcs.CancelUngrantedRegistration, ID: original.ID, Origin: owner, CancellationProof: proof}
	bad := cancel
	bad.CancellationProof[0]++
	transact(c, 1, "bad-proof", bad, "cancellation_owner")
	bad = cancel
	bad.Origin = txOrigin(2)
	transact(c, 1, "bad-origin", bad, "cancellation_owner")
	want := transact(c, 1, "cancel-first", cancel, "")
	if want.Decision != gcs.Abort || want.Reason != "REVOKED" || want.Grant.Index != 0 ||
		want.Sequence != 0 || !want.Released || want.ID != original.ID {
		t.Fatal(want)
	}
	transact(c, 1, "late-grant", gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: original.ID, Origin: owner}, "stale_grant")
	if got := transact(c, 1, "cancel-first", cancel, ""); got != want {
		t.Fatal(got)
	}
	if got := transact(c, 1, "register-cancel-first", request, ""); got != original {
		t.Fatal(got)
	}
	if got := txLookup(c, 1, request.Key, ""); got != want {
		t.Fatal(got)
	}
	proof = sha256.Sum256([]byte("fixture-grant-first"))
	_, live := register("grant-first", proof)
	txGrant(c, 1, 1, live.ID, "grant-first")
	cancel.ID, cancel.CancellationProof = live.ID, proof
	transact(c, 1, "cancel-after-grant", cancel, "cancellation_state")
	c.stop(1)
	leader := txPairLeader(c, 2, 3)
	c.start(1, false, nil)
	if got := txLookup(c, leader, request.Key, ""); got != want {
		t.Fatal(got)
	}
	cancel.ID = original.ID
	cancel.CancellationProof = sha256.Sum256([]byte("fixture-cancel-first"))
	if got := transact(c, leader, "cancel-first", cancel, ""); got != want {
		t.Fatal(got)
	}
}
