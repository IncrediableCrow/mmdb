package gcs

import (
	"context"
	"mmdb/protocol"
	"testing"
)

func TestLocalAdmissionSubscription(t *testing.T) {
	c := fixtureConfig(1)
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{config: c, ctx: ctx, inbox: make(chan func(*loop), 4)}
	owner := Origin{Member: c.Member, Epoch: c.Epoch, Generation: "initial"}
	tx := newTransactions()
	tx.readiness[1] = Readiness{Origin: owner, Ready: true}
	tx.atomicRetries = map[protocol.MemberID]atomicRetrySlot{1: {Owner: owner, Runtime: 2}}
	tx.executionPermissions = map[protocol.MemberID][executionDomains]executionSlot{1: {{Number: 3}, {Number: 4}}}
	l := &loop{service: s, transactions: tx, membership: Membership{Voters: c.Voters, Epoch: c.Epoch}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case fn := <-s.inbox:
				fn(l)
			}
		}
	}()
	defer func() { cancel(); <-done }()
	watch := func() <-chan struct{} {
		_, ch, err := s.WatchAdmission(ctx, owner, 2)
		if err != nil || ch == nil {
			t.Fatal(err)
		}
		return ch
	}
	apply := func(change func(), restore bool) {
		_, err := call(s, ctx, false, func(l *loop) (bool, error) { change(); l.publishAdmissionChange(restore); return true, nil })
		if err != nil {
			t.Fatal(err)
		}
	}
	ch := watch()
	apply(func() { l.applied++ }, false)
	if ch != watch() {
		t.Fatal("ненужное пробуждение")
	}
	for _, change := range []func(){
		func() { slots := tx.executionPermissions[1]; slots[0].Closed = 6; tx.executionPermissions[1] = slots },
		func() { tx.readiness[1] = Readiness{Origin: owner} },
		func() { tx.atomicRetries[1] = atomicRetrySlot{Owner: owner, Runtime: 7} },
		func() { tx.floor++ },
		nil,
	} {
		if change == nil {
			apply(func() {}, true)
		} else {
			apply(change, false)
		}
		select {
		case <-ch:
		default:
			t.Fatal("пропущен сигнал")
		}
		ch = watch()
	}
	state, err := s.ExecutionAdmission(ctx, owner, 2)
	if err != nil || state.Reason != "runtime_changed" || state.Occupied[0] || !state.Occupied[1] {
		t.Fatal(state, err)
	}
}
