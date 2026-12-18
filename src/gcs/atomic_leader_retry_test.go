package gcs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// Fixture использует настоящий Raft transport и RSM с memory storage.
// Отложенный ответ не передаётся отправителю до выборов нового лидера.
type operationalFixtureStorage struct{ *fixtureStorage }

func (*operationalFixtureStorage) PersistentCandidate() string { return "segmented-wal" }
func (*operationalFixtureStorage) Compact(context.Context, *pb.Snapshot) error {
	return fmt.Errorf("compaction не используется в fixture")
}

func TestAtomicRejectedRetryAfterLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	c := &fixtureCluster{ctx: ctx, net: &fixtureNet{capacity: 128}}
	t.Cleanup(func() {
		cancel()
		for _, node := range c.nodes[1:] {
			if node != nil {
				_ = node.Shutdown(context.Background())
			}
		}
	})
	for id := protocol.MemberID(1); id <= 3; id++ {
		config := fixtureConfig(id)
		config.Fixture, config.StorageTrial, config.ForwardTransactions = false, true, true
		config.DynamicMembership, config.DevelopmentCapacity = true, true
		config.OperationalTrial, config.ExecutionTrial = true, true
		node, err := Start(ctx, config, &operationalFixtureStorage{newFixtureStorage()}, c.net)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = node
	}
	run := func(fn func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		c.until(t, func() bool {
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				return true
			default:
				return false
			}
		})
	}
	old := c.leader(t, 0)
	c.until(t, func() bool {
		for _, node := range c.nodes[1:] {
			if node.Status().Applied == 0 || node.Status().Leader != old.Status().Member {
				return false
			}
		}
		return true
	})
	oldID := old.Status().Member
	owner := Origin{Member: oldID%3 + 1, Epoch: 1, Generation: "producer"}
	originNode := c.nodes[owner.Member]
	for member := protocol.MemberID(1); member <= 3; member++ {
		o := Origin{Member: member, Epoch: 1, Generation: fmt.Sprintf("pg-%d", member)}
		if o.Member == owner.Member {
			o = owner
		}
		for _, q := range []TransactionRequest{
			{Operation: RegisterGeneration, Origin: o},
			{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 1},
		} {
			run(func() error {
				_, err := old.Transact(ctx, CommandID(fmt.Sprintf("%s-%d", q.Operation, o.Member)), q)
				return err
			})
		}
	}
	run(func() error { return originNode.EnsureOperationalRuntime(ctx, owner, "leader-cut-runtime") })
	runtime := originNode.OperationalRuntime(owner)
	run(func() error {
		ready, err := originNode.AdmissionFreshness(ctx, owner, runtime, GrantToken{}, false)
		if err != nil || ready.Watermark != 0 {
			return fmt.Errorf("применимый floor не найден: %d / %v", ready.Watermark, err)
		}
		if _, err := originNode.AdmissionFreshness(ctx, owner, runtime+1, GrantToken{}, false); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("принята устаревшая incarnation: %v", err)
		}
		return nil
	})
	// Fence меняет согласованную incarnation без продвижения RELEASE.
	run(func() error {
		before, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, runtime, GrantToken{})
		if err != nil || before.Runtime != runtime || before.Origin != owner || before.Floor != 0 || before.EvidenceVersion != 1 {
			return fmt.Errorf("первоначальная authority: %+v / %w", before, err)
		}
		slot, err := call(originNode, ctx, false, func(l *loop) (atomicRetrySlot, error) {
			return l.transactions.atomicRetries[owner.Member], nil
		})
		if err != nil {
			return err
		}
		fence, err := originNode.atomicRetry(ctx, atomicRetryRequest{
			Phase: "fence", Owner: owner, Previous: slot.Number, Intent: [32]byte{0xf2},
		})
		if err != nil || fence.Index <= before.Runtime {
			return fmt.Errorf("новый fence: %+v / %w", fence, err)
		}
		if _, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, runtime, GrantToken{}); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("старый сервис после agreed fence: %v", err)
		}
		// Только тест перепривязывает локальную Service после реального
		// fence, сохраняя физический процесс для проверки тех же запросов.
		originNode.atomicRuntime.Store(fence.Index)
		if _, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, before.Runtime, GrantToken{}); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("старое evidence принято новым runtime: %v", err)
		}
		after, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, 0, GrantToken{})
		if err != nil || after.Runtime != fence.Index || after.Origin != before.Origin || after.Floor != before.Floor {
			return fmt.Errorf("новая authority: %+v / %w", after, err)
		}
		runtime = after.Runtime
		return nil
	})
	run(func() error {
		pending := make([]atomicRetryRequest, 0, executionDomains)
		for domain := uint8(1); domain <= executionDomains; domain++ {
			// Memory Raft fixture проверяет agreed path, без активации
			// публичного reserve до authoritative state snapshot.
			req := atomicRetryRequest{Phase: "reserve", Execution: domain,
				Owner: owner, Runtime: runtime, Intent: [32]byte{0xe0, domain}}
			result, err := originNode.atomicRetry(ctx, req)
			if err != nil {
				return err
			}
			req.Phase, req.Slot = "execute", result.Index
			token := ExecutionToken{Owner: owner, Runtime: runtime, Domain: domain,
				Allocation: req.Slot, Intent: req.Intent}
			if _, err := originNode.ExecutePermission(ctx, token); err != nil {
				return err
			}
			if _, err := originNode.ReadExecutionAuthority(ctx, "fixture", token, 0); err != nil {
				return err
			}
			if err := originNode.RevokeExecution(ctx, token); err != nil {
				return err
			}
			if _, err := originNode.ExecutePermission(ctx, token); foundation.Classify(err) != "stale_execution" {
				return fmt.Errorf("повтор вернул прежнее permission после revoke: %v", err)
			}
			if _, err := originNode.ReadExecutionAuthority(ctx, "fixture", token, 0); foundation.Classify(err) != foundation.StaleState {
				return fmt.Errorf("отозванное permission принято: %v", err)
			}
			pending = append(pending, req)
		}
		for _, req := range pending {
			token := ExecutionToken{Owner: owner, Runtime: runtime, Domain: req.Execution, Allocation: req.Slot, Intent: req.Intent}
			if err := originNode.CloseExecution(ctx, token); err != nil {
				return err
			}
		}
		return nil
	})
	var held TransactionOutcome
	run(func() error {
		var err error
		held, err = originNode.AtomicOperation(ctx, TransactionRequest{
			Operation: RegisterAndAdmit, Origin: owner, Intent: [32]byte{1},
			Key: TransactionKey{TransactionScope{"probe", "role"}, "held"},
		})
		return err
	})
	run(func() error {
		if _, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, runtime, held.Grant); err != nil {
			return err
		}
		stale := held.Grant
		stale.Index--
		if _, err := originNode.ReadClientAuthority(ctx, "fixture", owner, 0, runtime, stale); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("принят неверный GRANT: %v", err)
		}
		return nil
	})
	run(func() error {
		if _, err := originNode.AdmissionFreshness(ctx, owner, runtime, GrantToken{}, false); foundation.Classify(err) != "admission_occupied" {
			return fmt.Errorf("конкуренция за GRANT ошибочно стала freshness wait: %v", err)
		}
		if _, err := originNode.AdmissionFreshness(ctx, owner, runtime, held.Grant, false); foundation.Classify(err) != "admission_completing" {
			return fmt.Errorf("завершение оставленного GRANT не распознано: %v", err)
		}
		if _, err := originNode.AdmissionFreshness(ctx, owner, runtime, GrantToken{}, true); foundation.Classify(err) != "admission_completing" {
			return fmt.Errorf("закрытый socket не дождался завершения допуска: %v", err)
		}
		return nil
	})
	var slot atomicRetrySlot
	run(func() error {
		var err error
		slot, err = call(originNode, ctx, false, func(l *loop) (atomicRetrySlot, error) {
			return l.transactions.atomicRetries[owner.Member], nil
		})
		return err
	})
	body, err := json.Marshal(TransactionRequest{
		Operation: RegisterAndAdmit, Origin: owner, Intent: [32]byte{2},
		Key: TransactionKey{TransactionScope{"probe", "role"}, "rejected"},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := atomicRetryRequest{Phase: "reserve", Owner: owner, Runtime: slot.Runtime, Previous: slot.Number, Intent: sha256.Sum256(body)}
	var reserved Result
	run(func() error {
		var err error
		reserved, err = originNode.atomicRetry(ctx, req)
		return err
	})
	req.Phase, req.Slot, req.Admission = "execute", reserved.Index, string(body)
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	cmd := originNode.txCommand("lost-admission-response", atomicRetryCommand, string(raw))
	run(func() error { _, err := originNode.submit(ctx, cmd); return err })
	var original Result
	c.until(t, func() bool {
		result, err := call(originNode, ctx, false, func(l *loop) (*Result, error) {
			return l.transactions.atomicRetries[owner.Member].Result, nil
		})
		if err == nil && result != nil {
			original = *result
			return true
		}
		return false
	})
	if original.Rejection != "admission_occupied" {
		t.Fatal(original)
	}
	oldTerm := old.Status().Term
	c.net.block(oldID, true)
	next := c.leader(t, oldID)
	c.until(t, func() bool {
		return next.Status().Applied > original.Index && originNode.Status().Leader == next.Status().Member
	})
	run(func() error {
		if _, err := originNode.ResolveAbandonedAdmission(ctx, held.Grant, runtime+1); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("Resolve принят от чужого runtime: %v", err)
		}
		// Закрываем exact outcome отклонённого admission позже. Пока
		// активный retry slot принадлежит ему, peer может выполнить Resolve.
		_, err := next.Transact(ctx, "resolve-held-after-election", TransactionRequest{
			Operation: ResolveTransaction, ID: held.ID, Token: held.Grant, Origin: Origin{Epoch: owner.Epoch},
		})
		return err
	})
	run(func() error {
		result, err := originNode.awaitTransaction(ctx, cmd)
		if err != nil || !reflect.DeepEqual(original, result) {
			return fmt.Errorf("изменён original result после выборов: %+v / %w", result, err)
		}
		return nil
	})
	req.Phase, req.Admission = "close", ""
	run(func() error { _, err := originNode.atomicRetry(ctx, req); return err })
	run(func() error {
		var err error
		slot, err = call(originNode, ctx, false, func(l *loop) (atomicRetrySlot, error) {
			return l.transactions.atomicRetries[owner.Member], nil
		})
		return err
	})
	firstReady := TransactionRequest{Operation: PublishReadiness, Origin: owner, Ready: true, EvidenceVersion: 2}
	body, err = json.Marshal(firstReady)
	if err != nil {
		t.Fatal(err)
	}
	req = atomicRetryRequest{Phase: "reserve", Owner: owner, Runtime: slot.Runtime, Previous: slot.Number, Intent: sha256.Sum256(body)}
	run(func() error {
		var err error
		reserved, err = originNode.atomicRetry(ctx, req)
		return err
	})
	req.Phase, req.Slot, req.Admission = "execute", reserved.Index, string(body)
	// Имеется committed результат, но локальный вызов завершился до
	// обработки результата. Следующая readiness имеет другой intent.
	run(func() error { _, err := originNode.atomicRetry(ctx, req); return err })
	originNode.atomicPending = &operationalAttempt{request: req, body: string(body)}
	firstReady.EvidenceVersion = 3
	run(func() error { _, err := originNode.AtomicOperation(ctx, firstReady); return err })
	run(func() error {
		st, err := call(originNode, ctx, false, func(l *loop) (Readiness, error) {
			return l.transactions.readiness[owner.Member], nil
		})
		if err == nil && st.EvidenceVersion != 3 {
			return fmt.Errorf("новый intent не применён после обработки lost reply: %+v", st)
		}
		return err
	})
	if next.Status().Term <= oldTerm {
		t.Fatal("fixture требует новый Raft term")
	}
	run(func() error {
		var err error
		held, err = originNode.AtomicOperation(ctx, TransactionRequest{
			Operation: RegisterAndAdmit, Origin: owner, Intent: [32]byte{3},
			Key: TransactionKey{TransactionScope{"probe", "role"}, "abandoned"},
		})
		return err
	})
	run(func() error {
		out, err := originNode.ResolveAbandonedAdmission(ctx, held.Grant, runtime)
		if err != nil || out.Decision != Abort || !out.Released {
			return fmt.Errorf("оставленный GRANT не завершён: %+v / %v", out, err)
		}
		return nil
	})
	run(func() error {
		var err error
		held, err = originNode.AtomicOperation(ctx, TransactionRequest{
			Operation: RegisterAndAdmit, Origin: owner, Intent: [32]byte{4},
			Key: TransactionKey{TransactionScope{"probe", "role"}, "abandoned-commit"},
		})
		return err
	})
	material := []byte("durable-material")
	decide := TransactionRequest{Operation: ChooseDecision, ID: held.ID, Token: held.Grant, Origin: owner,
		Decision: Commit, Material: material, Fingerprint: sha256.Sum256(material), FullTransactionID: 10}
	run(func() error {
		_, err := originNode.AtomicOperation(ctx, decide)
		return err
	})
	run(func() error {
		out, err := originNode.ResolveAbandonedAdmission(ctx, held.Grant, runtime)
		if err != nil || out.Decision != Commit || out.Released {
			return fmt.Errorf("Resolve изменил agreed COMMIT: %+v / %v", out, err)
		}
		return nil
	})
	run(func() error {
		var err error
		slot, err = call(originNode, ctx, false, func(l *loop) (atomicRetrySlot, error) {
			return l.transactions.atomicRetries[owner.Member], nil
		})
		if err != nil {
			return err
		}
		reserved, err = originNode.atomicRetry(ctx, atomicRetryRequest{Phase: "fence", Owner: owner,
			Previous: slot.Number, Intent: sha256.Sum256([]byte("leader-cut-next-runtime"))})
		return err
	})
	run(func() error {
		if _, err := originNode.AdmissionFreshness(ctx, owner, runtime, GrantToken{}, false); foundation.Classify(err) != foundation.StaleState {
			return fmt.Errorf("после fence сохранилась подсказка прежнего runtime: %v", err)
		}
		current := reserved.Index
		for _, invalid := range []Origin{
			{Member: owner.Member, Epoch: owner.Epoch + 1, Generation: owner.Generation},
			{Member: owner.Member, Epoch: owner.Epoch, Generation: "other-generation"},
		} {
			if _, err := originNode.AdmissionFreshness(ctx, invalid, current, GrantToken{}, false); foundation.Classify(err) != foundation.StaleState {
				return fmt.Errorf("принята подсказка от чужой epoch/generation: %v", err)
			}
		}
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := originNode.AdmissionFreshness(stopped, owner, current, GrantToken{}, false); !errors.Is(err, context.Canceled) {
			return fmt.Errorf("отмена подсказки потеряна: %v", err)
		}
		return nil
	})
}
