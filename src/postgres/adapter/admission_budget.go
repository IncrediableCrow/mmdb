package adapter

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"mmdb/src/gcs"
)

// AdmissionBudget ограничивает начало новых операций. Ноль оставляет
// исходное ожидание FIFO. Отрицательное значение выбирает локальную оценку.
func AdmissionBudget(value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	if value == "auto" {
		return -1, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 || n > 800 {
		return 0, fmt.Errorf("MMDB_ADMISSION_MIN_MS: ожидается 0..800 или auto")
	}
	return time.Duration(n) * time.Millisecond, nil
}

type budgetWindow struct {
	mu          sync.Mutex
	term        uint64
	values      [32]time.Duration
	count, next int
}

// Оценка по прошлым успешным выдачам цензурирована сверху сроком.
// Не переносим опыт прежнего срока Raft и не обучаемся на собственных отказах.
func (w *budgetWindow) estimate(term uint64, sample time.Duration) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if term > w.term {
		w.term = term
		w.count = 0
		w.next = 0
	}
	if term != w.term || term == 0 {
		return 400 * time.Millisecond
	}
	if sample > 0 {
		w.values[w.next] = sample
		w.next = (w.next + 1) % len(w.values)
		w.count = min(len(w.values), w.count+1)
	}
	if w.count < 8 {
		return 400 * time.Millisecond
	}
	a := w.values
	slices.Sort(a[:w.count])
	return max(200*time.Millisecond, min(800*time.Millisecond, a[(w.count-1)*9/10]))
}

type attemptBudget struct {
	minimum time.Duration
	term    uint64
	start   time.Time
}
type budgetKey struct{}

func (p *Probe) budgetContext(ctx context.Context, node *gcs.Service) context.Context {
	if p.AdmissionMin == 0 {
		return ctx
	}
	b := &attemptBudget{minimum: p.AdmissionMin, term: node.Status().Term}
	if b.minimum < 0 {
		b.minimum = p.window.estimate(b.term, 0)
	}
	return context.WithValue(ctx, budgetKey{}, b)
}

func attempt(ctx context.Context) *attemptBudget {
	b, _ := ctx.Value(budgetKey{}).(*attemptBudget)
	return b
}
func budgetLeft(ctx context.Context, execute bool) time.Duration {
	b := attempt(ctx)
	d, ok := ctx.Deadline()
	if b == nil || !ok {
		return time.Duration(1<<63 - 1)
	}
	minimum := b.minimum
	if execute {
		minimum /= 2
	}
	return time.Until(d) - minimum
}
