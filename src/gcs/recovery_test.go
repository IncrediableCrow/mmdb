package gcs

import (
	"errors"
	"fmt"

	"mmdb/protocol"
	"testing"

	"mmdb/src/foundation"
)

func TestMemberRecoveryRecoveryTail(t *testing.T) {
	ok := RecoveryDecision{Outcome: TransactionOutcome{ID: "committed", Sequence: 1, Decision: Commit}, Material: []byte{1}}
	abort := RecoveryDecision{Outcome: TransactionOutcome{ID: "aborted", Sequence: 2, Decision: Abort}}
	if err := validateRecoveryTail([]RecoveryDecision{ok, abort}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, operation string
		change          func(*RecoveryDecision)
	}{
		{"gap", "gcs.recovery.view.gap", func(d *RecoveryDecision) { d.Outcome.Sequence++ }},
		{"material", "gcs.recovery.view.material", func(d *RecoveryDecision) { d.Material = nil }},
		{"decision", "gcs.recovery.view.decision", func(d *RecoveryDecision) { d.Outcome.Decision = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := ok
			tc.change(&invalid)
			var classified *foundation.Error
			err := validateRecoveryTail([]RecoveryDecision{invalid, abort})
			if !errors.As(err, &classified) || classified.Kind != foundation.IntegrityViolation || classified.Operation != tc.operation {
				t.Fatal(err)
			}
		})
	}
}

func TestRecoveryBeyondRegistrationCapacity(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DevelopmentCapacity = true
	state := newTransactions()
	const last = developmentTransactions + 44
	archive := &OutcomeArchiveIndex{transactions: make(map[protocol.TransactionID]transactionRecord)}
	state.projectedArchive = archive
	state.activeArchive.Manifest.Transactions = last
	for seq := uint64(1); seq <= last; seq++ {
		tx := protocol.TransactionID(fmt.Sprintf("outcome-%d", seq))
		archive.transactions[tx] = transactionRecord{
			TransactionOutcome: TransactionOutcome{ID: tx, Sequence: seq, Decision: Abort, Released: true},
			Key:                TransactionKey{Scope: TransactionScope{Database: "db"}},
		}
	}
	for _, end := range []uint64{developmentTransactions - 1, developmentTransactions, last} {
		// В пределах каждого view архив содержит только уже согласованный префикс.
		for tx, record := range archive.transactions {
			if record.Sequence > end {
				state.records[tx] = record
				delete(archive.transactions, tx)
			}
		}
		state.sequence, state.floor = end, end
		state.activeArchive.Manifest.Transactions = int(end)
		view, err := state.recoveryDecisions(id, RecoveryView{}, "db", 1, "", true)
		if err != nil || len(view.Decisions) != int(end) || view.Decisions[end-1].Outcome.ID == "" {
			t.Fatalf("позиция %d: %v", end, err)
		}
		for tx, record := range state.records {
			archive.transactions[tx] = record
			delete(state.records, tx)
		}
	}
	record := archive.transactions["outcome-257"]
	state.records["conflict"] = record
	if _, err := state.recoveryDecisions(id, RecoveryView{}, "db", 1, "", true); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("принята конфликтующая позиция", err)
	}
	delete(state.records, "conflict")
	delete(archive.transactions, "outcome-257")
	if _, err := state.recoveryDecisions(id, RecoveryView{}, "db", 1, "", true); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("принят разрыв архивного префикса", err)
	}
}

func TestRecoveryCursorChecksIntermediatePositions(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DevelopmentCapacity = true
	state := newTransactions()
	archive := &OutcomeArchiveIndex{transactions: make(map[protocol.TransactionID]transactionRecord), sequences: make(map[uint64]protocol.TransactionID)}
	state.projectedArchive = archive
	const end = RecoveryBatchRecords*10 + 3
	state.sequence, state.floor = end, end
	state.activeArchive.Manifest.Transactions = end - 1
	for seq := uint64(1); seq <= end; seq++ {
		tx := protocol.TransactionID(fmt.Sprintf("outcome-%d", seq))
		r := transactionRecord{
			TransactionOutcome: TransactionOutcome{ID: tx, Sequence: seq, Decision: Abort, Released: true},
			Key:                TransactionKey{Scope: TransactionScope{Database: "db"}},
		}
		if seq == end {
			state.records[tx] = r
		} else {
			archive.transactions[tx], archive.sequences[seq] = r, tx
		}
	}
	scope := RecoveryView{Released: end}
	legacy, err := state.recoveryDecisions(id, scope, "db", 1, "", true)
	if err != nil {
		t.Fatal(err)
	}
	cursor, err := state.recoveryCursor(id, scope, "db", 1, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(cursor.Decisions) != 0 || len(cursor.BaselineHistory) != 0 || cursor.End() != end {
		t.Fatal("cursor материализовал исторический view")
	}
	// Следующий apply может удалить active binding; захваченный scope прежний.
	delete(state.records, protocol.TransactionID(fmt.Sprintf("outcome-%d", end)))
	var visited uint64
	if err := cursor.VisitDecisions(t.Context(), 1, end, func(d RecoveryDecision) error {
		want := legacy.Decisions[visited]
		if want.Outcome != d.Outcome || want.Fingerprint != d.Fingerprint || want.FullTransactionID != d.FullTransactionID {
			t.Fatalf("расходятся bindings на позиции %d", visited+1)
		}
		visited++
		return nil
	}); err != nil || visited != end {
		t.Fatalf("неполный replay: %d, %v", visited, err)
	}
	duplicate := archive.transactions[archive.sequences[1]]
	state.records[duplicate.ID] = duplicate
	conflicting, err := state.recoveryCursor(id, scope, "db", 1, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := conflicting.VisitDecisions(t.Context(), 1, end, func(RecoveryDecision) error { return nil }); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("принята одна и та же позиция в active и archive", err)
	}
	delete(archive.sequences, RecoveryBatchRecords+1)
	if err := cursor.VisitDecisions(t.Context(), 1, end, func(RecoveryDecision) error { return nil }); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("принят разрыв между пачками при правильном watermark", err)
	}
}
