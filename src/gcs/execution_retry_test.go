package gcs

import "testing"

func TestExecutionDomainsFenceAndClosure(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "execution-a"}
	h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: owner}, "")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 1, Ready: true}, "")
	m := h.a
	apply := func(req atomicRetryRequest, rejection string) Result {
		t.Helper()
		got := testOperationalCommand(t, m, req)
		if got.Rejection != rejection {
			t.Fatalf("фаза %s, домен %d: %+v", req.Phase, req.Execution, got)
		}
		return got
	}
	fence := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{9}}, "")
	req := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: fence.Index, Intent: [32]byte{1}}
	left := apply(req, "").Index
	right := req
	right.Execution, right.Intent = 2, [32]byte{2}
	rightSlot := apply(right, "").Index
	if left == rightSlot || apply(req, "").Index != left || m.transactions.quiescent() {
		t.Fatal("домены пересеклись или потеряно состояние покоя")
	}
	conflict := req
	conflict.Intent = [32]byte{3}
	apply(conflict, "execution_occupied")
	req.Phase, req.Slot = "execute", left
	right.Phase, right.Slot = "execute", rightSlot
	granted := apply(req, "").Index
	apply(right, "")
	if apply(req, "").Index != granted {
		t.Fatal("повтор изменил разрешение")
	}

	req.Phase = "revoke"
	revoked := apply(req, "").Index
	if apply(req, "").Index != revoked {
		t.Fatal("повтор revoke изменил согласованный индекс")
	}
	req.Phase = "execute"
	apply(req, "stale_execution")

	out := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Previous: fence.Index, Intent: [32]byte{10}}, "")
	apply(req, "stale_producer")
	apply(right, "stale_producer")
	if m.transactions.quiescent() {
		t.Fatal("fence ошибочно освободил locks")
	}
	req.Phase, right.Phase = "close", "close"
	closed := apply(req, "").Index
	if apply(req, "").Index != closed || m.transactions.quiescent() {
		t.Fatal("ошибка повторного закрытия или второй domain потерян")
	}
	apply(right, "")
	if !m.transactions.quiescent() {
		t.Fatal("закрытые домены препятствуют maintenance")
	}
	next := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: out.Index, Previous: left, Intent: [32]byte{4}}
	if newIndex := apply(next, "").Index; newIndex <= left {
		t.Fatal("номер execution allocation переиспользован")
	}
	apply(req, "stale_execution")
	image := captureSnapshotTransactions(m.transactions)
	if err := validateExecutionSnapshot(image, m.membership, executionSnapshotVersion, m.applied); err != nil {
		t.Fatal(err)
	}
	if err := validateExecutionSnapshot(image, m.membership, releaseFreshnessSnapshotVersion, m.applied); err == nil {
		t.Fatal("v12 принял новые execution domains")
	}
	if image.restore(OutcomeArchivePublication{}).quiescent() {
		t.Fatal("восстановление потеряло открытое разрешение")
	}
}

func TestExecutionRestartClosure(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "execution-restart"}
	h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: owner}, "")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 1, Ready: true}, "")
	apply := func(req atomicRetryRequest, rejection string) Result {
		t.Helper()
		got := testOperationalCommand(t, h.a, req)
		if got.Rejection != rejection {
			t.Fatalf("фаза %s: получено %q, ожидалось %q", req.Phase, got.Rejection, rejection)
		}
		return got
	}
	fence := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{9}}, "")
	req := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: fence.Index, Intent: [32]byte{1}, Postmaster: 100}
	allocated := apply(req, "").Index
	execute := req
	execute.Phase, execute.Slot, execute.Postmaster = "execute", allocated, 0
	apply(execute, "")
	close := req
	close.Phase, close.Slot, close.Postmaster = "restart-close", allocated, 200
	apply(close, "stale_execution")
	next := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Previous: fence.Index, Intent: [32]byte{10}}, "")
	close.Runtime, close.Postmaster = next.Index, 100
	apply(close, "stale_execution")

	close.Postmaster = 200
	closed := apply(close, "").Index
	if apply(close, "").Index != closed {
		t.Fatal("точный повтор изменил closure")
	}
	if err := validateExecutionSnapshot(captureSnapshotTransactions(h.a.transactions), h.a.membership, executionSnapshotVersion, h.a.applied); err == nil {
		t.Fatal("v13 принял postmaster binding")
	}
	req.Runtime, req.Previous, req.Postmaster, req.Intent = next.Index, allocated, 200, [32]byte{2}
	if later := apply(req, "").Index; later <= allocated {
		t.Fatal("повторно использован execution allocation")
	}
	apply(close, "stale_execution")
}

func TestUnpublishedExecutionClosureAfterReadinessChange(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "execution-unpublished"}
	h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: owner}, "")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 1, Ready: true}, "")
	apply := func(req atomicRetryRequest, rejection string) Result {
		t.Helper()
		got := testOperationalCommand(t, h.a, req)
		if replay := testOperationalCommand(t, h.b, req); got != replay {
			t.Fatalf("недетерминированный replay: %+v и %+v", got, replay)
		}
		if got.Rejection != rejection {
			t.Fatalf("фаза %s: получено %q, ожидалось %q", req.Phase, got.Rejection, rejection)
		}
		return got
	}
	fence := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{9}}, "")
	req := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: fence.Index, Intent: [32]byte{1}}
	allocated := apply(req, "").Index
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 2, Ready: false}, "")
	attempt := req
	attempt.Phase, attempt.Slot = "execute", allocated
	apply(attempt, "execution_unavailable")
	if h.a.transactions.quiescent() {
		t.Fatal("незакрытый reserve пропущен maintenance")
	}
	attempt.Phase = "close"
	closed := apply(attempt, "").Index
	if apply(attempt, "").Index != closed || !h.a.transactions.quiescent() {
		t.Fatal("потеряно точное закрытие недоставленного разрешения")
	}
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 3, Ready: true}, "")
	req.Previous, req.Intent = allocated, [32]byte{2}
	if apply(req, "").Index <= allocated {
		t.Fatal("повторно использован execution allocation")
	}
	apply(attempt, "stale_execution")
}

func TestResolveExecutionReserve(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "execution-resolve"}
	h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: owner}, "")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 1, Ready: true}, "")
	apply := func(req atomicRetryRequest, rejection string) uint64 {
		t.Helper()
		got := testOperationalCommand(t, h.a, req)
		if replay := testOperationalCommand(t, h.b, req); got != replay {
			t.Fatalf("недетерминированный replay: %+v и %+v", got, replay)
		}
		if got.Rejection != rejection {
			t.Fatalf("фаза %s: получено %q, ожидалось %q", req.Phase, got.Rejection, rejection)
		}
		return got.Index
	}
	fence := apply(atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{9}}, "")
	req := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: fence, Intent: [32]byte{1}}
	original := apply(req, "")
	resolve := req
	resolve.Phase = "resolve-reserve"
	if apply(resolve, "") != original {
		t.Fatal("потерян исходный allocation")
	}
	close := req
	close.Phase, close.Slot = "close", original
	apply(close, "")
	apply(req, "stale_execution")
	// Resolution первым согласуется при отсутствии исходного reserve.
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 2, Ready: false}, "")
	req.Previous, req.Intent = original, [32]byte{2}
	apply(req, "execution_unavailable")
	resolve = req
	resolve.Phase = "resolve-reserve"
	resolved := apply(resolve, "")
	if resolved <= original || apply(req, "") != resolved {
		t.Fatal("отложенный reserve должен совпасть с exact resolution")
	}
	close = req
	close.Phase, close.Previous, close.Slot = "close", 0, resolved
	apply(close, "")
	apply(req, "stale_execution")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: owner, EvidenceVersion: 3, Ready: true}, "")
	req.Previous, req.Intent = resolved, [32]byte{3}
	granted := apply(req, "")
	execute := req
	execute.Phase, execute.Previous, execute.Slot = "execute", 0, granted
	apply(execute, "")
	resolve = req
	resolve.Phase = "resolve-reserve"
	apply(resolve, "execution_occupied")
	if err := validateExecutionSnapshot(captureSnapshotTransactions(h.a.transactions), h.a.membership, splitFloorSnapshotVersion, h.a.applied); err != nil {
		t.Fatal(err)
	}
}
