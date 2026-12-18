package gcs

import (
	"encoding/hex"
	"fmt"
)

// decisionSummary обозначает намеренно исключённый payload. Полный исход,
// fingerprint, origin XID и команда без payload сохраняются в snapshot.
type decisionSummary struct {
	Checkpoint string
	Size       int
	Retirement uint64 `json:",omitempty"`
}

func shaTextDigest(text string) bool {
	b, err := hex.DecodeString(text)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == text
}

func validateDecisionSummaries(m *machine, ordered []snapshotRecord, version uint32) error {
	i := 0
	return validateDecisionSummaryRecords(m, version, func() (snapshotRecord, bool, error) {
		if i == len(ordered) {
			return snapshotRecord{}, false, nil
		}
		item := ordered[i]
		i++
		return item, true, nil
	})
}

func validateDecisionSummaryRecords(m *machine, version uint32, next snapshotRecordReader) error {
	found := false
	for {
		item, ok, err := next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if item.Summary == nil {
			continue
		}
		found = true
		q, err := decodeTransaction(item.Command.Value)
		r, ok, resolveErr := m.transactions.resolveTransaction(q.ID)
		cert, _, certErr := m.transactions.resolveCertificate(item.Summary.Checkpoint)
		if err != nil || resolveErr != nil || certErr != nil || !ok || !r.RetiredMaterial || !r.Released || r.Decision != Commit ||
			r.DecisionIndex != item.Result.Index || r.Sequence == 0 || r.Sequence > m.transactions.floor ||
			cert.CertifiedIndex <= r.DecisionIndex || cert.AvailableIndex <= cert.CertifiedIndex ||
			cert.Manifest.Database != r.Key.Scope.Database || cert.Manifest.Position < r.Sequence {
			return fmt.Errorf("summary COMMIT вне certified RELEASE границы на позиции %d", item.Result.Index)
		}
		if item.Summary.Retirement != 0 {
			cut, exists, err := m.transactions.resolveRetirement(item.Summary.Retirement)
			if err != nil || !exists || cut.Checkpoint != item.Summary.Checkpoint || cut.Through < r.Sequence || cut.Index <= r.DecisionIndex {
				return fmt.Errorf("summary без согласованного retirement")
			}
		}
		m.transactions.materialFloor = max(m.transactions.materialFloor, r.Sequence)
		for _, pin := range m.transactions.pins {
			if !pin.Certified || r.Sequence >= pin.TailStart {
				return fmt.Errorf("summary COMMIT исключает material действующего recovery pin")
			}
		}
	}
	if version == 4 && !found {
		return fmt.Errorf("snapshot v4 без summary COMMIT")
	}
	return nil
}
