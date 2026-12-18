package gcs

import (
	"context"
	"testing"

	"mmdb/protocol"
)

func TestExecutionFinalizationWaitLifecycle(t *testing.T) {
	config := fixtureConfig(1)
	config.DynamicMembership, config.DevelopmentCapacity, config.VariantBTrial = true, true, true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	service := &Service{config: config, ctx: ctx, inbox: make(chan func(*loop), 4)}
	txs := newTransactions()
	txs.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
	txs.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
	owner := Origin{Member: config.Member, Epoch: config.Epoch, Generation: "initial"}
	intent := [32]byte{1}
	token := ExecutionToken{Owner: owner, Runtime: 2, Domain: 1, Allocation: 3, Intent: intent}
	txs.readiness[owner.Member] = Readiness{Origin: owner, Ready: true}
	txs.atomicRetries[owner.Member] = atomicRetrySlot{Owner: owner, Runtime: token.Runtime}
	txs.executionPermissions[owner.Member] = [executionDomains]executionSlot{
		{Owner: owner, Runtime: token.Runtime, Number: token.Allocation, Intent: intent, Granted: 4},
	}
	head := protocol.TransactionID("head")
	proof := ApplyReceipt{Origin: owner, ID: "durable-receipt", DecisionIndex: 5, Sequence: 1, Watermark: 1}
	txs.sequence, txs.pending[0] = 1, head
	txs.records[head] = transactionRecord{TransactionOutcome: TransactionOutcome{
		ID: head, Decision: Commit, Sequence: 1, DecisionIndex: 5,
	}}
	l := &loop{service: service, transactions: txs, applied: 5,
		membership: Membership{Voters: config.Voters, Epoch: config.Epoch}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case run := <-service.inbox:
				run(l)
			}
		}
	}()
	defer func() { cancel(); <-done }()
	apply := func(change func()) {
		t.Helper()
		_, err := call(service, ctx, false, func(l *loop) (bool, error) {
			before := l.finalizationSignal()
			change()
			l.publishFinalizationChange(before, false)
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	isAwake := func(channel <-chan struct{}) bool {
		select {
		case <-channel:
			return true
		default:
			return false
		}
	}
	watch := func() <-chan struct{} {
		t.Helper()
		ch, err := service.ExecutionFinalizationWait(ctx, token)
		if err != nil {
			t.Fatal(err)
		}
		return ch
	}
	receive := func(p ApplyReceipt) {
		row := txs.records[head]
		row.Receipts[0] = p
		txs.records[head] = row
	}

	ch := watch()
	if ch == nil || watch() != ch {
		t.Fatal("ожидающие одного среза должны видеть общий канал")
	}
	apply(func() { l.applied++ })
	if isAwake(ch) {
		t.Fatal("нерелевантный apply разбудил waiters")
	}
	apply(func() { receive(proof) })
	if !isAwake(ch) || watch() != nil {
		t.Fatal("потеряно событие появления receipt")
	}
	previous := TransactionOutcome{ID: head, Decision: Commit, Sequence: 1, DecisionIndex: 5}
	if out, ok := service.ObserveCompletionReceipt(ctx, previous, proof, token.Runtime); !ok || out.ReceiptCount != 1 {
		t.Fatalf("точный receipt не найден: %+v", out)
	}
	hint, err := service.ReleaseHint(ctx, previous)
	if err != nil || hint != (ReleaseObservation{}) {
		t.Fatalf("одного receipt недостаточно для подсказки: %+v / %v", hint, err)
	}
	secondOwner := Origin{Member: 2, Epoch: config.Epoch, Generation: "second"}
	second := proof
	second.Origin, second.ID = secondOwner, "second-receipt"
	apply(func() {
		txs.readiness[secondOwner.Member] = Readiness{Origin: secondOwner, Ready: true}
		row := txs.records[head]
		row.Receipts[1] = second
		txs.records[head] = row
	})
	hint, err = service.ReleaseHint(ctx, previous)
	if err != nil || hint.Preferred != owner.Member || hint.Released {
		t.Fatalf("неверный preferred initiator: %+v / %v", hint, err)
	}
	apply(func() {
		txs.readiness[secondOwner.Member] = Readiness{Origin: Origin{Member: 2, Epoch: config.Epoch, Generation: "changed"}}
	})
	hint, err = service.ReleaseHint(ctx, previous)
	if err != nil || hint != (ReleaseObservation{}) {
		t.Fatalf("старая generation вошла в receipt vector: %+v / %v", hint, err)
	}
	forged := proof
	forged.Fingerprint[0] = 1
	if _, ok := service.ObserveCompletionReceipt(ctx, previous, forged, token.Runtime); ok {
		t.Fatal("наблюдение приняло другой payload")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := service.ExecutionFinalizationWait(canceled, token); err == nil {
		t.Fatal("отмена не прервала наблюдение")
	}
	apply(func() { receive(proof) })
	if watch() != nil {
		t.Fatal("точный повтор receipt изменил применимость")
	}
	apply(func() { receive(ApplyReceipt{}) })
	ch = watch()
	apply(func() {
		txs.floor++
		txs.pending[0] = ""
	})
	if !isAwake(ch) || watch() != nil {
		t.Fatal("RELEASE должен разблокировать повторную проверку")
	}
	apply(func() { txs.active = "serializer" })
	ch = watch()
	apply(func() { txs.atomicRetries[owner.Member] = atomicRetrySlot{Owner: owner, Runtime: 9} })
	if !isAwake(ch) {
		t.Fatal("смена runtime не разбудила waiter")
	}
	if _, err := service.ExecutionFinalizationWait(ctx, token); err == nil {
		t.Fatal("старое полномочие прошло локальное наблюдение")
	}
}
