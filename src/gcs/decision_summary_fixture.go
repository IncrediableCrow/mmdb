//go:build mmdb_snapshot_fixture

package gcs

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// prepareSummaryFixture готовит изолированный snapshot для квалификации.
// Штатная сборка не умеет исключать MWS из текущего состояния.
func prepareSummaryFixture(state *transactionState, records map[CommandID]record) error {
	path := os.Getenv("MMDB_SNAPSHOT_FIXTURE")
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	id := strings.TrimSpace(string(raw))
	checkpoint := state.checkpoints[id]
	if !shaTextDigest(id) || checkpoint.AvailableIndex == 0 || len(state.pins) != 0 || state.active != "" {
		return fmt.Errorf("fixture требует available checkpoint, пустой grant slot и отсутствие pins")
	}
	for key, entry := range records {
		if entry.command.Type != transactionCommand || entry.summary != nil {
			continue
		}
		q, err := decodeTransaction(entry.command.Value)
		if err != nil {
			return err
		}
		r := state.records[q.ID]
		if q.Operation != ChooseDecision || q.Decision != Commit || !r.Released ||
			r.Sequence > checkpoint.Manifest.Position || r.Key.Scope.Database != checkpoint.Manifest.Database {
			continue
		}
		entry.summary = &decisionSummary{Checkpoint: id, Size: len(q.Material)}
		q.Material = nil
		body, err := json.Marshal(q)
		if err != nil {
			return err
		}
		entry.command.Value = string(body)
		records[key] = entry
	}
	return nil
}
