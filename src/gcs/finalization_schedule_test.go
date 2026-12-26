package gcs

import (
	"context"
	"testing"
	"time"

	"mmdb/protocol"
)

// У каждого участника два live домена, но только loop может выбрать подсказку.
func scheduleFixture() (*loop, *Status) {
	cfg := fixtureConfig(1)
	cfg.DynamicMembership = true
	cfg.DevelopmentCapacity = true
	cfg.ExecutionTrial = true
	tx := newTransactions()
	tx.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
	tx.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
	l := &loop{service: &Service{config: cfg}, transactions: tx, membership: genesis(cfg.Identity), applied: 30}
	l.scheduler.term = 2
	for _, m := range cfg.Voters {
		o := Origin{Member: m, Epoch: cfg.Epoch, Generation: "initial"}
		tx.readiness[m] = Readiness{Origin: o, Ready: true}
		tx.atomicRetries[m] = atomicRetrySlot{Owner: o, Runtime: 1}
		var a [executionDomains]executionSlot
		for i := range a {
			v := ExecutionToken{Owner: o, Domain: uint8(i + 1), Runtime: 1, Intent: [32]byte{1}, Allocation: 2*uint64(m) + uint64(i)}
			a[i] = executionSlot{Number: v.Allocation, Owner: o, Runtime: 1, Intent: v.Intent, Granted: 20}
			l.scheduler.wait = append(l.scheduler.wait, &finalWaiter{token: v, ctx: context.Background(), joined: time.Now(), result: make(chan bool, 1)})
		}
		tx.executionPermissions[m] = a
	}
	return l, &Status{Member: 1, Leader: 1, Term: 2, State: "running"}
}
func TestFinalizerAdvisoryRound(t *testing.T) {
	l, st := scheduleFixture()
	q := &l.scheduler
	q.last = 1
	for _, i := range []uint64{4, 6, 2, 5, 7, 3} {
		l.scheduleFinalizers(st, time.Now())
		if q.selected.Allocation != i || l.transactions.active != "" {
			t.Fatalf("выбрана неверная подсказка %d вместо %d", q.selected.Allocation, i)
		}
		q.last = q.selected.Owner.Member
		q.selected = ExecutionToken{}
	}
	if len(q.wait) != 0 {
		t.Fatal("не снят waiter")
	}
}
func TestFinalizerAdvisorySkip(t *testing.T) {
	for _, i := range []int{0, 2, 5} {
		l, st := scheduleFixture()
		q := &l.scheduler
		ctx, cancel := context.WithCancel(context.Background())
		q.wait[i].ctx = ctx
		cancel()
		l.transactions.active = "old"
		l.scheduleFinalizers(st, time.Now())
		if len(q.wait) != 5 || q.selected.Allocation != 0 {
			t.Fatal("отмена или занятый слот")
		}
		l.transactions.active = ""
		q.last = 1
		delete(l.transactions.readiness, 2)
		l.scheduleFinalizers(st, time.Now())
		if q.selected.Owner.Member != 3 {
			t.Fatal("ожидание отсутствующего origin")
		}
		l.scheduleFinalizers(st, time.Now().Add(time.Second))
		if q.selected.Allocation == 0 {
			t.Fatal("нет выбора после потери выбранного кандидата")
		}
		st.Term++
		l.scheduleFinalizers(st, time.Now())
		if q.selected.Allocation != 0 || len(q.wait) != 0 {
			t.Fatal("старый срок")
		}
	}
}
func TestFinalizerStaleIdentity(t *testing.T) {
	for i := 0; i < 5; i++ {
		l, st := scheduleFixture()
		w := l.scheduler.wait[0]
		switch i {
		case 0:
			w.token.Owner.Generation = "new"
		case 1:
			w.token.Owner.Epoch++
		case 2:
			w.token.Runtime++
		case 3:
			w.token.Allocation++
		case 4:
			w.token.Intent[0]++
		}
		l.scheduleFinalizers(st, time.Now())
		select {
		case valid := <-w.result:
			if valid {
				t.Fatal("выдана устаревшая подсказка")
			}
		default:
			t.Fatal("не удалён устаревший кандидат")
		}
	}
}

func TestFinalizerExactWait(t *testing.T) {
	l, st := scheduleFixture()
	w := l.scheduler.wait[0]
	l.scheduler.wait = []*finalWaiter{w}
	l.transactions.sequence = 1
	l.scheduleFinalizers(st, time.Now())
	if w.gate != "admission_occupied" {
		t.Fatal("нет блокировки до RELEASE")
	}
	l.transactions.floor = 1
	l.scheduleFinalizers(st, time.Now())
	if w.gate != "insufficient_watermark" {
		t.Fatal("пропущен watermark")
	}
	prev := l.finalizationSignal()
	for _, id := range l.membership.Voters {
		r := l.transactions.readiness[id]
		r.Watermark = 1
		l.transactions.readiness[id] = r
	}
	ch := make(chan struct{})
	l.finalizationChanged = ch
	l.publishFinalizationChange(prev, false)
	select {
	case <-ch:
	default:
		t.Fatal("пропущено уведомление READY")
	}
	l.scheduleFinalizers(st, time.Now())
	select {
	case ok := <-w.result:
		if !ok {
			t.Fatal("применимый участник отклонён")
		}
	default:
		t.Fatal("нет ответа")
	}
	if l.transactions.active != "" || l.transactions.sequence != 1 {
		t.Fatal("подсказка изменила решение")
	}
}

func TestFinalizerSingleOrigin(t *testing.T) {
	for _, i := range []int{0, 2, 4} {
		l, st := scheduleFixture()
		l.scheduler.wait = l.scheduler.wait[i : i+2]
		l.scheduleFinalizers(st, time.Now())
		if l.scheduler.selected.Domain != 1 || l.scheduler.selected.Owner.Member != protocol.MemberID(i/2+1) {
			t.Fatal("пропуск единственного origin или нарушение FIFO")
		}
		l.scheduleFinalizers(st, time.Now().Add(500*time.Millisecond))
		if l.scheduler.selected.Domain != 2 {
			t.Fatal("выбывший кандидат заблокировал очередь")
		}
	}
}
