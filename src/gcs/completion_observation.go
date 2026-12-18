package gcs

import "context"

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
