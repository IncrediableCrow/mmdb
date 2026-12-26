package gcs

import (
	"context"
	"slices"
	"time"

	"mmdb/protocol"
	"mmdb/src/observability"
)

// Очередь принадлежит только циклу Raft. Подсказка не резервирует slot,
// не меняет retry state и не передаётся в Decide.
type finalWaiter struct {
	token            ExecutionToken
	ctx              context.Context
	result           chan bool
	joined, eligible time.Time
	gate             string
	seen             bool
}
type finalSchedule struct {
	term      uint64
	wait      []*finalWaiter
	last      protocol.MemberID
	lastIndex uint64
	selected  ExecutionToken
	until     time.Time
}

// WaitFinalizeTurn никогда не делает proposal и не удерживает atomicGate.
func (s *Service) WaitFinalizeTurn(ctx context.Context, term uint64, token ExecutionToken) bool {
	if !s.config.ExecutionTrial || s.config.VariantBTrial || term == 0 {
		return false
	}
	w := &finalWaiter{ctx: ctx, token: token, joined: time.Now(), result: make(chan bool, 1)}
	ok, err := call(s, ctx, false, func(l *loop) (bool, error) {
		raw := l.raw.BasicStatus()
		if raw.RaftState.String() != "StateLeader" || raw.Lead != uint64(s.config.Member) || raw.GetTerm() != term || l.configPending || l.installing {
			return false, nil
		}
		if _, ok := l.transactions.liveExecution(l.membership.identity(s.config.Identity), token); !ok {
			return false, nil
		}
		q := &l.scheduler
		if len(q.wait) >= 3*executionDomains || q.selected == token {
			return false, nil
		}
		for _, v := range q.wait {
			if v.token == token && v.ctx.Err() == nil {
				return false, nil
			}
		}
		q.term = term
		q.wait = append(q.wait, w)
		if performanceTrace && s.config.Logger != nil {
			s.config.Logger.Info("finalize_join", "origin", token.Owner.Member, "allocation", token.Allocation, "term", term, "applied", l.applied, "release", l.transactions.floor, "active", l.transactions.records[l.transactions.active].Grant.Index)
		}
		return true, nil
	})
	if err != nil || !ok {
		return false
	}
	select {
	case <-s.ctx.Done():
		return false
	case <-ctx.Done():
		return false
	case chosen := <-w.result:
		return chosen && ctx.Err() == nil
	}
}

// Первый применимый кандидат внутри origin. Пустые origins пропускаются.
func (q *finalSchedule) next(voters [3]protocol.MemberID) *finalWaiter {
	i := slices.Index(voters[:], q.last)
	for n := 1; n <= len(voters); n++ {
		id := voters[(i+n)%len(voters)]
		for _, w := range q.wait {
			if w.token.Owner.Member == id && !w.eligible.IsZero() && w.ctx.Err() == nil {
				return w
			}
		}
	}
	return nil
}

func (l *loop) scheduleFinalizers(st *Status, now time.Time) {
	q := &l.scheduler
	s := l.service
	if st.State != "running" || st.Leader != st.Member || st.Term != q.term || l.installing || l.configPending {
		for _, w := range q.wait {
			w.result <- false
		}
		s.metrics.Add(observability.FinalizeEvents, "term_changed", uint64(len(q.wait)))
		*q = finalSchedule{last: q.last, lastIndex: q.lastIndex}
		s.metrics.Finalizers(0, 0)
		return
	}
	t := l.transactions
	if q.selected.Allocation != 0 {
		_, ok := t.liveExecution(l.membership.identity(s.config.Identity), q.selected)
		if !ok || t.active != "" || !now.Before(q.until) {
			q.selected = ExecutionToken{}
		}
	}
	oldest := time.Duration(0)
	eligible := 0
	q.wait = slices.DeleteFunc(q.wait, func(w *finalWaiter) bool {
		if w.ctx.Err() != nil {
			s.metrics.Add(observability.FinalizeEvents, "cancelled", 1)
			return true
		}
		gate := l.finalizeGate(w.token)
		if gate != "" {
			if gate != w.gate {
				s.metrics.Add(observability.FinalizeGates, gate, 1)
			}
			w.gate = gate
			w.eligible = time.Time{}
			if gate == "stale_execution" {
				w.result <- false
				return true
			}
			return false
		}
		w.gate = ""
		if !w.seen {
			w.seen = true
			s.metrics.Add(observability.FinalizeEvents, "eligible", 1)
		}
		if w.eligible.IsZero() {
			w.eligible = now
		}
		eligible++

		return false
	})
	if eligible != 0 && q.selected.Allocation == 0 {
		if w := q.next(l.membership.Voters); w != nil {
			var rivals, earlier int
			for _, v := range q.wait {
				if v != w && !v.eligible.IsZero() {
					if v.token.Owner.Member != w.token.Owner.Member {
						rivals++
					}
					if v.eligible.Before(w.eligible) {
						earlier++
					}
				}
			}
			if performanceTrace && s.config.Logger != nil {
				for _, v := range q.wait {
					s.config.Logger.Info("finalize_choice", "term", st.Term, "applied", st.Applied, "release", t.floor, "origin", v.token.Owner.Member, "allocation", v.token.Allocation, "selected", w.token.Allocation, "prior", q.last, "gate", v.gate, "age_us", now.Sub(v.joined).Microseconds())
				}
			}
			s.metrics.Add(observability.FinalizeEvents, "selected", 1)
			if rivals != 0 {
				s.metrics.Add(observability.FinalizeEvents, "competing", 1)
			}
			s.metrics.Add(observability.FinalizeEvents, "bypass", uint64(earlier))
			s.metrics.Observe("finalize_scheduler", now.Sub(w.joined))
			q.selected = w.token
			// Пока origin отправляет обычный RegisterAndAdmit, подавляем лишние
			// подсказки. Истечение паузы ничего не говорит об исходе запроса.
			q.until = now.Add(450 * time.Millisecond)
			if d, ok := w.ctx.Deadline(); ok && d.Before(q.until) {
				q.until = d
			}
			q.wait = slices.DeleteFunc(q.wait, func(v *finalWaiter) bool { return v == w })
			w.result <- true
		}
	}
	oldest = 0
	for _, v := range q.wait {
		if !v.eligible.IsZero() {
			oldest = max(oldest, now.Sub(v.eligible))
		}
	}
	s.metrics.Finalizers(len(q.wait), oldest)
}
