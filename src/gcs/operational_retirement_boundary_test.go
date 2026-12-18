package gcs

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func testClosedRetryArchiveDelta(t *testing.T, raw []byte) {
	t.Helper()
	meta, err := ValidateArchiveDelta(raw)
	if err != nil || meta.Version != 3 {
		t.Fatalf("требуется проверенный production delta v3: %v", err)
	}
	var delta archiveDelta
	var payload outcomeArchive
	if err := json.Unmarshal(raw, &delta); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(delta.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	position := slices.IndexFunc(payload.Transactions, func(row transactionRecord) bool {
		return row.Decision == Commit
	})
	if position < 0 {
		t.Fatal("production delta не содержит COMMIT")
	}
	row := payload.Transactions[position]
	for _, op := range []TransactionOperation{RegisterTransaction, ChooseDecision} {
		t.Run(string(op), func(t *testing.T) {
			at := slices.IndexFunc(payload.Commands, func(record snapshotRecord) bool {
				q, err := decodeTransaction(record.Command.Value)
				return err == nil && q.Operation == op && record.Result.Transaction.ID == row.ID
			})
			if at < 0 {
				t.Fatal("нет исходной записи операции")
			}
			copyPayload, copyDelta := payload, delta
			original := payload.Commands[at]
			copyPayload.Commands = slices.Delete(slices.Clone(payload.Commands), at, at+1)
			copyDelta.Payload, err = json.Marshal(copyPayload)
			if err != nil {
				t.Fatal(err)
			}
			copyBytes, err := json.Marshal(copyDelta)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ValidateArchiveDelta(copyBytes); err == nil || !strings.Contains(err.Error(), "неполное покрытие archive records") {
				t.Fatalf("ожидался отказ delta v3 при сохранённом outcome: %v", err)
			} else {
				t.Logf("sequence=%d record_index=%d delta=%s: %v", row.Sequence, original.Result.Index, meta.Digest, err)
			}
		})
	}
}
