package gcs

import (
	"context"
	"mmdb/protocol"
	"mmdb/src/observability"
	"time"
)

// ObserveCompletionReceipt сверяет ранее подтверждённый exact receipt с
// локальным applied состоянием. Результат используется только для
// планирования повторной работы. RELEASE повторно проверяется в RSM.
func (s *Service) ObserveCompletionReceipt(ctx context.Context, previous TransactionOutcome, proof ApplyReceipt, runtime uint64) (TransactionOutcome, bool) {
	out, err := call(s, ctx, false, func(l *loop) (TransactionOutcome, error) {
		t := l.transactions
		r := t.records[previous.ID]
		slot := t.atomicRetries[proof.Origin.Member]
		if runtime == 0 || slot.Runtime != runtime || slot.Owner != proof.Origin ||
			!validOrigin(l.membership.identity(s.config.Identity), proof.Origin) ||
			t.readiness[proof.Origin.Member].Origin != proof.Origin ||
			r.ID != previous.ID || r.Decision != Commit || r.Grant != previous.Grant ||
			r.SplitFloor != previous.SplitFloor || r.Sequence != previous.Sequence ||
			r.DecisionIndex != previous.DecisionIndex || r.Sequence != proof.Sequence ||
			r.Sequence != proof.Watermark || r.DecisionIndex != proof.DecisionIndex ||
			r.Fingerprint != proof.Fingerprint || proof.ID == "" {
			return TransactionOutcome{}, nil
		}
		for _, receipt := range r.Receipts {
			if receipt == proof {
				r.ReceiptCount = t.receiptCount(l.membership.identity(s.config.Identity), r)
				return r.TransactionOutcome, nil
			}
		}
		return TransactionOutcome{}, nil
	})
	return out, err == nil && out.ID != ""
}

// SecondPublisher разрешает лишь локальное планирование работы.
func (s *Service) SecondPublisher() bool {
	return s.config.ExecutionTrial && !s.config.VariantBTrial && s.config.SecondPublisher
}

// WaitForReleaseHint откладывает первый опрос ACK только для известного
// незавершённого COMMIT. Любой выход требует полной проверки ACK.
func (s *Service) WaitForReleaseHint(ctx context.Context, id protocol.TransactionID) {
	if !s.config.WaitRelease || !s.config.ExecutionTrial || s.config.VariantBTrial {
		return
	}
	start := time.Now()
	defer func() { s.metrics.Observe("completion_hint_wait", time.Since(start)) }()
	wait, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	for wait.Err() == nil {
		ch, err := call(s, wait, false, func(l *loop) (<-chan struct{}, error) {
			t := l.transactions
			if t.active != id || id == "" {
				return nil, nil
			}
			row := t.records[id]
			if row.Decision != Commit || row.Released || row.VariantB || !row.ValidSplitFloor() || row.Grant.Origin.Member != s.config.Member {
				return nil, nil
			}
			// Проверка и подписка выполняются в одной итерации цикла Raft.
			if l.finalizationChanged == nil {
				l.finalizationChanged = make(chan struct{})
			}
			return l.finalizationChanged, nil
		})
		if err != nil || ch == nil {
			return
		}
		s.metrics.Add(observability.CompletionEvents, "ack_wait", 1)
		select {
		case <-ch:
		case <-wait.Done():
			s.metrics.Add(observability.CompletionEvents, "ack_fallback", 1)
			return
		}
	}
}

// Смена позиции лишь ускоряет следующий штатный проход. Сама подсказка
// не удостоверяет решение, применимость receipt или доступность READY.
func (c *Config) wakeCompletion(oldSequence, oldFloor, sequence, floor uint64) {
	if c.CompletionWake == nil || !c.ExecutionTrial || c.VariantBTrial ||
		(sequence == oldSequence && floor == oldFloor) {
		return
	}
	select {
	case c.CompletionWake <- struct{}{}:
	default:
	}
}
