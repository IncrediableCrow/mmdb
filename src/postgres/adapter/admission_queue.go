package adapter

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
)

// AdmissionConfig действует только на локальные запросы Variant A.
func AdmissionConfig(size, mode string) (int, bool, error) {
	n := 16
	if size != "" {
		v, err := strconv.Atoi(size)
		if err != nil || v < 1 || v > 64 {
			return 0, false, fmt.Errorf("MMDB_ADMISSION_QUEUE: ожидается 1..64")
		}
		n = v
	}
	switch mode {
	case "legacy":
		return 0, false, nil
	case "poll":
		return n, true, nil
	case "", "event":
		return n, false, nil
	default:
		return 0, false, fmt.Errorf("MMDB_ADMISSION_MODE: ожидается legacy, poll или event")
	}
}

type ticket struct{ turn chan struct{} }
type admissionQueue struct {
	mu   sync.Mutex
	line []*ticket
	next uint8 // используется только текущей головой до передачи хода
}

func (p *Probe) enqueue() *ticket {
	q := &p.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.line) >= p.AdmissionCapacity {
		return nil
	}
	w := &ticket{make(chan struct{})}
	q.line = append(q.line, w)
	if len(q.line) == 1 {
		close(w.turn)
	}
	p.Metrics.Queue(len(q.line), p.AdmissionCapacity)
	p.Metrics.Add(observability.QueueEvents, "queued", 1)
	return w
}
func (p *Probe) leave(w *ticket) {
	q := &p.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, v := range q.line {
		if v != w {
			continue
		}
		copy(q.line[i:], q.line[i+1:])
		q.line[len(q.line)-1] = nil
		q.line = q.line[:len(q.line)-1]
		if i == 0 && len(q.line) > 0 {
			close(q.line[0].turn)
		}
		p.Metrics.Queue(len(q.line), p.AdmissionCapacity)
		p.Metrics.Add(observability.QueueEvents, "dequeued", 1)
		return
	}
}

func (p *Probe) blocked(conn *net.UnixConn, node *gcs.Service, runtime uint64, ctx context.Context) bool {
	if adapterPeerEnded(conn, true) || ctx.Err() == context.Canceled {
		p.Metrics.Add(observability.QueueEvents, "cancelled", 1)
		return true
	}
	reason := ""
	p.mu.Lock()
	draining := p.executionDrain
	p.mu.Unlock()
	switch {
	case ctx.Err() != nil:
		p.Metrics.Add(observability.QueueEvents, "timeout", 1)
		reason = "admission_timeout"
	case draining:
		reason = "revoke_drain"
	case p.RetentionAdmissionHeld != nil && p.RetentionAdmissionHeld():
		reason = "retention_hard"
	default:
		current := p.Leader()
		if current == nil {
			reason = "no_leader"
		} else if current != node || node.OperationalRuntime(p.Origin) != runtime {
			reason = "runtime_changed"
		}
	}
	if reason != "" {
		p.executionRefusal(conn, reason, ctx.Err())
		return true
	}
	return false
}

// queuedReserve сериализует только проверку и Reserve. Доставка прав,
// completion и post-lock close не занимают место в очереди.
func (p *Probe) queuedReserve(ctx context.Context, conn *net.UnixConn, node *gcs.Service, token gcs.ExecutionToken, postmaster int64) (gcs.ExecutionToken, bool) {
	var zero gcs.ExecutionToken
	start := time.Now()
	markAdmission(ctx, "queue", 0, 0, nil)
	w := p.enqueue()
	if w == nil {
		p.Metrics.Add(observability.QueueEvents, "overflow", 1)
		p.executionRefusal(conn, "queue_full", nil)
		return zero, false
	}
	defer p.leave(w)
	// Проверка EOF у неактивных элементов не обращается в GCS.
	check := time.NewTicker(50 * time.Millisecond)
	defer check.Stop()
	for {
		select {
		case <-w.turn:
			goto head
		case <-ctx.Done():
		case <-check.C:
			if !adapterPeerEnded(conn, true) && ctx.Err() == nil {
				continue
			}
		}
		p.Metrics.Observe("queue_wait", time.Since(start))
		p.blocked(conn, node, token.Runtime, ctx)
		return zero, false
	}
head:
	markAdmission(ctx, "head", 0, 0, nil)
	check.Stop()
	p.Metrics.Observe("queue_wait", time.Since(start))
	first, last := "", ""
	began := time.Now()
	defer func() {
		p.Metrics.Observe("domain_wait", time.Since(began))
		if first != "" {
			p.Metrics.Observe("admission_wait", time.Since(start))
			if p.Logger != nil {
				p.Logger.Info("execution_admission_wait", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member, "first_reason", first, "last_reason", last, "elapsed_us", time.Since(start).Microseconds())
			}
		}
	}()
	for {
		if p.blocked(conn, node, token.Runtime, ctx) {
			return zero, false
		}
		if budgetLeft(ctx, false) <= 0 {
			p.executionRefusal(conn, "reserve_budget", nil)
			return zero, false
		}
		var state gcs.ExecutionAdmissionState
		var signal <-chan struct{}
		var err error
		if p.AdmissionPoll {
			state, err = node.ExecutionAdmission(ctx, p.Origin, token.Runtime)
		} else {
			state, signal, err = node.WatchAdmission(ctx, p.Origin, token.Runtime)
		}
		if err != nil {
			if !p.blocked(conn, node, token.Runtime, ctx) {
				p.executionRefusal(conn, "admission_observation", err)
			}
			return zero, false
		}
		last = state.Reason
		if t, _ := ctx.Value(admissionTraceKey{}).(*admissionTrace); t != nil {
			t.ready = last
		}
		switch last {
		case "", "delivery_pending", "readiness_pending", "readiness_below_release", "readiness_above_release", "execution_domains_full", "revoked_pending_closure":
		default:
			p.executionRefusal(conn, last, nil)
			return zero, false
		}
		if p.RetentionPreparing != nil && p.RetentionPreparing() {
			last = "retention_soft"
		}
		if last == "" {
			for j := uint8(0); j < 2; j++ {
				i := (p.queue.next + j) % 2
				if state.Occupied[i] {
					continue
				}
				if p.blocked(conn, node, token.Runtime, ctx) {
					return zero, false
				}
				token.Domain = i + 1
				t := time.Now()
				if b := attempt(ctx); b != nil {
					b.start = t
				}
				allocation, e := p.reserveExecution(ctx, node, token, postmaster, true)
				p.Metrics.Observe("reserve", time.Since(t))
				if e == nil {
					p.queue.next = 1 - i
					return allocation, true
				}
				switch foundation.Classify(e) {
				case foundation.Internal:
					if e == context.DeadlineExceeded {
						p.executionRefusal(conn, "admission_timeout", e)
					}
				case "reserve_budget":
					p.executionRefusal(conn, "reserve_budget", nil)
				case "execution_occupied":
					continue
				case "execution_unavailable":
					p.executionRefusal(conn, "reserve_readiness_changed", e)
				default:
					// Неопределённый исход никогда не направляется на второй домен.
					if p.Logger != nil {
						p.Logger.Info("execution_ipc_failure", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member, "phase", "reserve", "error", e)
					}
				}
				// Точный intent уже передан resolve. EXEC_READY не записывался.
				if foundation.Classify(e) == foundation.UnknownCommandOutcome {
					p.executionRefusal(conn, "reserve_unknown", e)
				}
				return zero, false
			}
			last = "reserve_domains_changed"
		}
		if first == "" {
			first = last
			p.Metrics.Add(observability.AdmissionWaitReasons, first, 1)
		}
		delay := 100 * time.Millisecond
		if p.AdmissionPoll {
			delay = 25 * time.Millisecond
		}
		timer := time.NewTimer(min(delay, budgetLeft(ctx, false)))
		select {
		case <-ctx.Done():
		case <-signal:
			p.Metrics.Add(observability.QueueEvents, "signal", 1)
		case <-timer.C:
			p.Metrics.Add(observability.QueueEvents, "fallback", 1)
		}
		timer.Stop()
		if ctx.Err() == nil {
			p.Metrics.Add(observability.QueueEvents, "retry", 1)
		}
	}
}
