package gcs

import (
	"context"

	"mmdb/protocol"
)

// ReleaseObservation используется только при планировании RELEASE worker.
type ReleaseObservation struct {
	Preferred protocol.MemberID
	Released  bool
}

// ReleaseHint выбирает инициатора из текущего applied receipt vector.
// Согласованность receipt и право RELEASE повторно проверяются в RSM.
func (s *Service) ReleaseHint(ctx context.Context, expected TransactionOutcome) (ReleaseObservation, error) {
	return call(s, ctx, false, func(l *loop) (ReleaseObservation, error) {
		t := l.transactions
		r := t.records[expected.ID]
		if r.ID != expected.ID || r.Decision != Commit || r.Grant != expected.Grant ||
			r.Sequence != expected.Sequence || r.DecisionIndex != expected.DecisionIndex {
			return ReleaseObservation{}, nil
		}
		if r.Released {
			return ReleaseObservation{Released: true}, nil
		}
		if r.Sequence != t.floor+1 || t.active != r.ID && t.pending[0] != r.ID {
			return ReleaseObservation{}, nil
		}
		id := l.membership.identity(s.config.Identity)
		var preferred protocol.MemberID
		count := 0
		for _, receipt := range r.Receipts {
			if receipt.ID == "" || !validOrigin(id, receipt.Origin) || t.readiness[receipt.Origin.Member].Origin != receipt.Origin {
				continue
			}
			count++
			if preferred == 0 || receipt.Origin.Member < preferred {
				preferred = receipt.Origin.Member
			}
		}
		if count < 2 {
			return ReleaseObservation{}, nil
		}
		return ReleaseObservation{Preferred: preferred}, nil
	})
}
