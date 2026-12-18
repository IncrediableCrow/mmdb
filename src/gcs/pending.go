package gcs

import "mmdb/protocol"

const pendingLimit = 2

// PendingPredecessor фиксирует applied frontier и собственный receipt
// кандидата. Пустой receipt допустим только при уже выпущенном frontier.
type PendingPredecessor struct {
	Frontier uint64
	Receipt  ApplyReceipt
}

func (s *transactionState) pendingDecision(id protocol.TransactionID) bool {
	return id != "" && (s.pending[0] == id || s.pending[1] == id)
}

func (s *transactionState) unresolvedAllocation(allocation uint64) bool {
	if allocation == 0 {
		return false
	}
	for _, id := range [...]protocol.TransactionID{s.active, s.pending[0], s.pending[1]} {
		if s.records[id].SplitFloor.Execution.Allocation == allocation {
			return true
		}
	}
	return false
}

// Проверка повторяется при GRANT и Decide, независимо от локального
// предварительного чтения adapter.
func (s *transactionState) pendingWitness(id Identity, owner Origin, witness PendingPredecessor) string {
	switch {
	case s.sequence < s.floor || s.sequence-s.floor >= pendingLimit:
		return "pending_capacity"
	case witness.Frontier != s.sequence:
		return "pending_frontier_changed"
	}
	var r transactionRecord
	if s.sequence == s.floor {
		if witness.Receipt == (ApplyReceipt{}) {
			return ""
		}
		// Head мог быть выпущен после чтения witness. Повторно
		// подтверждаем тот же receipt и не подменяем его числом R.
		for _, row := range s.records {
			if row.Released && row.Sequence == s.sequence {
				r = row
				break
			}
		}
	} else {
		for _, tx := range s.pending {
			prior := s.records[tx]
			if prior.Decision == Commit && prior.Grant.Origin.Member == owner.Member {
				return "pending_origin_occupied"
			}
		}
		r = s.records[s.pending[s.sequence-s.floor-1]]
	}
	if r.Decision != Commit || witness.Receipt.Origin != owner || !validOrigin(id, owner) ||
		witness.Receipt.ID == "" || witness.Receipt.Sequence != r.Sequence ||
		witness.Receipt.Watermark != r.Sequence || witness.Receipt.DecisionIndex != r.DecisionIndex ||
		witness.Receipt.Fingerprint != r.Fingerprint {
		return "pending_predecessor_unproven"
	}
	for _, proof := range r.Receipts {
		if proof == witness.Receipt {
			return ""
		}
	}
	return "pending_predecessor_unproven"
}

// predecessorHint подбирает exact receipt из текущей очереди.
func (s *transactionState) predecessorHint(origin Origin) PendingPredecessor {
	w := PendingPredecessor{Frontier: s.sequence}
	if s.sequence > s.floor && s.sequence-s.floor <= pendingLimit {
		tail := s.records[s.pending[s.sequence-s.floor-1]]
		for _, proof := range tail.Receipts {
			if proof.Origin == origin {
				w.Receipt = proof
				break
			}
		}
	}
	return w
}
