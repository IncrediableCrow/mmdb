//go:build mmdb_archive_transfer_fixture

package gcs

import (
	"crypto/sha256"
	"log/slog"
	"os"
)

func observeP123Applied(log *slog.Logger, state *transactionState, index uint64, row *record) {
	if log == nil || !state.variantB || row == nil || row.command.Type != atomicRetryCommand || os.Getenv("MMDB_TEST_P123_APPLIED") != "1" {
		return
	}
	req, err := decodeAtomicRetry(row.command.Value)
	if err != nil {
		return
	}
	switch req.Phase {
	case "fence", "close", "restart-close":
	default:
		return
	}
	runtime := state.atomicRetries[req.Owner.Member].Runtime
	log.Info("p123_execution_applied", "phase", req.Phase, "index", index, "result_index", row.result.Index,
		"rejection", row.result.Rejection, "owner", req.Owner, "runtime", runtime, "domains", state.executionPermissions[req.Owner.Member],
		"release", state.floor, "frontier", state.sequence, "pending", state.pending)
}

func observeP123Suffix(log *slog.Logger, state *transactionState, target uint64, view RecoveryView, checkpoint string) {
	if log == nil || os.Getenv("MMDB_TEST_P123_APPLIED") != "1" || checkpoint == "" || view.cursor == nil || state.pending[1] == "" {
		return
	}
	first, second := state.records[state.pending[0]], state.records[state.pending[1]]
	if first.Sequence > view.End() || second.Sequence > view.End() {
		return
	}
	pin := state.certifiedPin(view.Target.Origin.Member)
	if !pin.Certified || pin.Checkpoint != checkpoint {
		return
	}
	log.Info("p123_pinned_suffix", "member", target, "index", view.Index, "term", view.Term, "base", view.Base,
		"release", view.Released, "frontier", view.End(), "pin", pin, "target", view.Target,
		"decisions", []TransactionOutcome{first.TransactionOutcome, second.TransactionOutcome},
		"digests", [2][32]byte{sha256.Sum256(first.Material), sha256.Sum256(second.Material)},
		"fingerprints", [2][32]byte{first.Fingerprint, second.Fingerprint},
		"receipts", [2][3]ApplyReceipt{first.Receipts, second.Receipts})
}
