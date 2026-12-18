package gcs

import "context"

// ReceiptFreshness v1 дополняет exact receipt доказательством непрерывности
// от проверенного локального guard. Сам receipt сохраняет прежний формат.
type ReceiptFreshness struct {
	Runtime, Previous, EvidenceVersion uint64
}

func (s *transactionState) applicableFreshness(id Identity, origin Origin, proof ReceiptFreshness) bool {
	ready := s.readiness[origin.Member]
	slot := s.atomicRetries[origin.Member]
	return proof.Runtime != 0 && validOrigin(id, origin) && slot.Owner == origin && slot.Runtime == proof.Runtime &&
		ready.Origin == origin && ready.Ready && ready.Runtime == proof.Runtime && ready.Watermark == proof.Previous &&
		ready.EvidenceVersion == proof.EvidenceVersion && ready.EvidenceVersion < ^uint64(0) && !s.deliveryBlocks(origin.Member)
}

func (s *transactionState) attachReceiptFreshness(id Identity, q TransactionRequest, runtime uint64) {
	row := s.records[q.ID]
	proof := *q.Freshness
	if (s.active != q.ID && !s.pendingDecision(q.ID)) || row.Released || row.AtomicAllocation == 0 || runtime != proof.Runtime ||
		proof.Previous != s.floor || row.RequiredWatermark != proof.Previous ||
		row.Sequence <= proof.Previous || row.Sequence-proof.Previous != 1 || !s.applicableFreshness(id, q.Origin, proof) {
		return
	}
	for i, receipt := range row.Receipts {
		if receipt == q.Receipt {
			row.Freshness[i] = proof
			s.records[q.ID] = row
			return
		}
	}
}

func (s *transactionState) advanceReleasedFreshness(id Identity, row transactionRecord) {
	for i, proof := range row.Freshness {
		receipt := row.Receipts[i]
		if receipt.ID == "" || proof.Previous != s.floor || row.RequiredWatermark != proof.Previous ||
			row.Sequence <= proof.Previous || row.Sequence-proof.Previous != 1 ||
			receipt.Sequence != row.Sequence || receipt.DecisionIndex != row.DecisionIndex ||
			!s.applicableFreshness(id, receipt.Origin, proof) {
			continue
		}
		ready := s.readiness[receipt.Origin.Member]
		ready.Watermark = row.Sequence
		ready.EvidenceVersion++
		ready.ReleaseReceipt = receipt.ID
		s.readiness[receipt.Origin.Member] = ready
	}
}

// LocalReceiptFreshness лишь формирует предложение. Applied receipt и RELEASE
// независимо проверяют полномочия, позицию и версию READY.
func (s *Service) LocalReceiptFreshness(ctx context.Context, origin Origin, previous uint64) *ReceiptFreshness {
	if !s.config.ReleaseFreshnessTrial {
		return nil
	}
	runtime := s.OperationalRuntime(origin)
	proof, _ := call(s, ctx, false, func(l *loop) (*ReceiptFreshness, error) {
		t := l.transactions
		p := ReceiptFreshness{Runtime: runtime, Previous: previous, EvidenceVersion: t.readiness[origin.Member].EvidenceVersion}
		if t.floor != previous || !t.applicableFreshness(l.membership.identity(s.config.Identity), origin, p) {
			return nil, nil
		}
		return &p, nil
	})
	return proof
}
