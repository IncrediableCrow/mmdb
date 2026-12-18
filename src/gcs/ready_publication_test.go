package gcs

import (
	"context"
	"crypto/sha256"
	"fmt"
	"mmdb/protocol"
	"mmdb/src/postgres/writeset"
	"testing"
	"time"
)

func TestReadyPublicationWindow(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true

	for _, mode := range []string{"publish", "candidate_lost", "fence", "cancel", "completion_priority"} {
		t.Run(mode, func(t *testing.T) {
			m := newMachine(id)
			s := m.transactions
			owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "candidate"}
			producer := Origin{Member: 2, Epoch: id.Epoch, Generation: "producer"}
			peer := Origin{Member: 3, Epoch: id.Epoch, Generation: "peer"}
			s.readiness[owner.Member] = Readiness{Origin: owner, EvidenceVersion: 1}
			s.readiness[producer.Member] = Readiness{Origin: producer, EvidenceVersion: 1, Ready: true}
			s.readiness[peer.Member] = Readiness{Origin: peer, EvidenceVersion: 1, Ready: true}
			s.atomicRetries = map[protocol.MemberID]atomicRetrySlot{
				owner.Member: {Owner: owner, Runtime: 1},
			}
			var idx uint64 = 20
			run := func(req atomicRetryRequest, want string) {
				t.Helper()
				idx++
				r := &record{}
				reject := func(code string) (*record, error) {
					r.result.Rejection = code
					return r, nil
				}
				got, err := m.applyReadyPublication(id, idx, req, r, reject)
				if err != nil || got.result.Rejection != want {
					t.Fatalf("%s: %v, требуется %q (%v)", req.Phase, got.result.Rejection, want, err)
				}
			}
			grant := TransactionRequest{Operation: RegisterAndAdmit, Origin: producer,
				Key: TransactionKey{Scope: TransactionScope{"db", "role"}, Key: "next"}, Intent: [32]byte{9}}
			open := atomicRetryRequest{Phase: "ready-open", Owner: owner, Runtime: 1, Slot: 1, Intent: [32]byte{1}}
			if mode == "completion_priority" {
				next, code, _ := s.transition(id, idx, grant)
				if code != "" {
					t.Fatal(code)
				}
				run(open, "admission_occupied")
				if s.active != next.ID || s.readyPublication.Index != 0 {
					t.Fatal("окно вытеснило активный GRANT")
				}
				return
			}
			run(open, "")
			window := s.readyPublication
			saved := captureSnapshotTransactions(s).restore(OutcomeArchivePublication{})
			if !saved.readyPublicationActive(id, idx+1) {
				t.Fatal("потеря окна после восстановления")
			}
			if _, code, _ := s.transition(id, idx+1, grant); code != "ready_publication_occupied" {
				t.Fatalf("конкурирующий GRANT: %s", code)
			}
			run(open, "ready_publication_occupied")
			exact := atomicRetryRequest{Owner: owner, Runtime: 1, Slot: window.Index, Intent: open.Intent}
			switch mode {
			case "publish":
				exact.Phase = "ready-publish"
				run(exact, "")
				ready := s.readiness[owner.Member]
				if !ready.Ready || ready.Runtime != 1 || ready.Watermark != window.Floor {
					t.Fatalf("неверный READY: %+v", ready)
				}
				exact.Phase = "ready-close"
				run(exact, "")
			case "candidate_lost":
				idx = window.Index + readyPublicationSpan
				exact.Phase = "ready-publish"
				run(exact, "stale_readiness")
			case "fence":
				s.atomicRetries[owner.Member] = atomicRetrySlot{Owner: owner, Runtime: 2}
				exact.Phase = "ready-publish"
				run(exact, "stale_producer")
			case "cancel":
				exact.Phase = "ready-close"
				run(exact, "")
				exact.Phase = "ready-publish"
				run(exact, "stale_readiness")
			}
			if _, code, _ := s.transition(id, idx+1, grant); code != "" {
				t.Fatalf("здоровая пара не восстановила admission: %s", code)
			}
		})
	}
}

func TestReadyPublicationPreservesAgreedCommit(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	m := newMachine(id)
	s := m.transactions
	candidate := Origin{Member: 1, Epoch: id.Epoch, Generation: "candidate"}
	producer := Origin{Member: 2, Epoch: id.Epoch, Generation: "producer"}
	peer := Origin{Member: 3, Epoch: id.Epoch, Generation: "peer"}
	for _, owner := range []Origin{candidate, producer, peer} {
		s.readiness[owner.Member] = Readiness{Origin: owner, EvidenceVersion: 1, Ready: owner != candidate}
	}
	s.atomicRetries = map[protocol.MemberID]atomicRetrySlot{
		candidate.Member: {Owner: candidate, Runtime: 2},
		producer.Member:  {Owner: producer, Runtime: 3},
	}
	token := ExecutionToken{Owner: producer, Runtime: 3, Domain: 1, Allocation: 4, Intent: [32]byte{2}}
	s.executionPermissions = map[protocol.MemberID][executionDomains]executionSlot{
		producer.Member: {{Owner: producer, Runtime: 3, Number: 4, Granted: 5, Intent: token.Intent}},
	}
	var index uint64 = 20
	apply := func(req TransactionRequest) TransactionOutcome {
		t.Helper()
		index++
		out, reason, _ := s.transition(id, index, req)
		if reason != "" {
			t.Fatalf("%s: %s", req.Operation, reason)
		}
		return out
	}
	scope := TransactionScope{"db", "role"}
	grant := apply(TransactionRequest{Operation: RegisterAndAdmit, Origin: producer,
		ID: ExecutionCaptureID(id.Cluster, scope, token), Key: executionCaptureKey(scope, token),
		Intent: token.Intent, Execution: &token, FullTransactionID: 101, CaptureBound: true})
	data := splitFloorTestInsert(grant, 1)
	decision := apply(TransactionRequest{Operation: ChooseDecision, Origin: producer, ID: grant.ID,
		Token: grant.Grant, Decision: Commit, FullTransactionID: 101, Material: data, Fingerprint: sha256.Sum256(data),
		ReadDependencies: []writeset.ReadDependency{{Cut: 0, Relation: 1, WholeRelation: true}}})
	intent := [32]byte{1}
	open := atomicRetryRequest{Phase: "ready-open", Owner: candidate, Runtime: 2, Slot: 1, Intent: intent}
	index++
	out := &record{result: Result{Index: index}}
	reject := func(reason string) (*record, error) {
		t.Fatalf("окно отклонено: %s", reason)
		return nil, nil
	}
	if _, err := m.applyReadyPublication(id, index, open, out, reject); err != nil {
		t.Fatal(err)
	}
	w := s.readyPublication
	if w.Floor != decision.Sequence || s.active != decision.ID || s.floor != 0 {
		t.Fatal("окно изменило незавершённый COMMIT")
	}
	for _, owner := range []Origin{producer, peer} {
		apply(TransactionRequest{Operation: PublishApplyReceipt, ID: grant.ID, Token: grant.Grant, Origin: owner,
			Receipt: ApplyReceipt{Origin: owner, ID: owner.Generation, DecisionIndex: decision.DecisionIndex,
				Sequence: decision.Sequence, Watermark: decision.Sequence, Fingerprint: sha256.Sum256(data)}})
	}
	released := apply(TransactionRequest{Operation: ReleaseAdmission, ID: grant.ID, Token: grant.Grant, Origin: producer})
	if !released.Released || released.ReceiptCount != 2 || s.floor != w.Floor {
		t.Fatal(released)
	}
	index++
	if _, err := m.applyReadyPublication(id, index, atomicRetryRequest{Phase: "ready-publish", Owner: candidate,
		Runtime: 2, Slot: w.Index, Previous: w.Floor, Intent: intent}, &record{}, reject); err != nil {
		t.Fatal(err)
	}
	if ready := s.readiness[candidate.Member]; !ready.Ready || ready.Watermark != decision.Sequence {
		t.Fatal(ready)
	}
}

func TestReadyPublicationDuringLeaderChange(t *testing.T) {
	testReadyPublicationCluster(t, false)
}

func TestReadyPublicationExpiresWithoutTraffic(t *testing.T) {
	testReadyPublicationCluster(t, true)
}

func testReadyPublicationCluster(t *testing.T, loseCandidate bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	c := &fixtureCluster{ctx: ctx, net: &fixtureNet{capacity: 128}}
	for i := protocol.MemberID(1); i <= 3; i++ {
		cfg := fixtureConfig(i)
		cfg.Fixture, cfg.StorageTrial, cfg.ForwardTransactions = false, true, true
		cfg.DynamicMembership, cfg.DevelopmentCapacity = true, true
		cfg.OperationalTrial, cfg.ExecutionTrial = true, true
		node, err := Start(ctx, cfg, &operationalFixtureStorage{newFixtureStorage()}, c.net)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[i] = node
		t.Cleanup(func() { _ = node.Shutdown(context.Background()) })
	}
	run := func(do func() error) {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- do() }()
		c.until(t, func() bool {
			select {
			case err := <-result:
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
	oldStatus := old.Status()
	owner := Origin{Member: oldStatus.Member%3 + 1, Epoch: 1, Generation: "candidate"}
	node := c.nodes[owner.Member]
	c.until(t, func() bool { return node.Status().Leader == oldStatus.Member && node.Status().Applied != 0 })
	run(func() error {
		if _, err := old.Transact(ctx, "ready-window-register", TransactionRequest{Operation: RegisterGeneration, Origin: owner}); err != nil {
			return err
		}
		if _, err := old.Transact(ctx, "ready-window-withdraw", TransactionRequest{Operation: PublishReadiness,
			Origin: owner, EvidenceVersion: 1, Ready: false}); err != nil {
			return err
		}
		return node.EnsureOperationalRuntime(ctx, owner, "leader-cut")
	})
	runtime := node.OperationalRuntime(owner)
	intent := [32]byte{3}
	var window ReadyPublicationTarget
	run(func() error {
		var err error
		window, err = node.BeginReadyPublication(ctx, owner, runtime, 0, 1, intent)
		return err
	})
	if loseCandidate {
		c.net.block(owner.Member, true)
		c.until(t, func() bool {
			return old.Status().Applied >= window.Index+readyPublicationSpan
		})
		active, err := call(old, ctx, false, func(l *loop) (bool, error) {
			return l.transactions.readyPublicationActive(old.config.Identity, l.applied), nil
		})
		if err != nil || active {
			t.Fatalf("окно после истечения: active=%v, err=%v", active, err)
		}
		return
	}
	c.net.block(oldStatus.Member, true)
	next := c.leader(t, oldStatus.Member)
	c.until(t, func() bool {
		status := node.Status()
		return status.Leader == next.Status().Member && status.Term > oldStatus.Term &&
			status.Applied > window.Index && next.Status().Applied > window.Index
	})
	run(func() error {
		if err := node.AwaitReadyPublication(ctx, owner, runtime, window, intent); err != nil {
			return fmt.Errorf("ожидание RELEASE после выборов: %w", err)
		}
		if err := node.PublishReadyInWindow(ctx, owner, runtime, window, intent); err != nil {
			return fmt.Errorf("публикация после выборов: %w", err)
		}
		if err := node.CloseReadyPublication(ctx, owner, runtime, window, intent); err != nil {
			return fmt.Errorf("закрытие после выборов: %w", err)
		}
		return nil
	})
}
