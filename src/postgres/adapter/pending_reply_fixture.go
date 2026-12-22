//go:build mmdb_archive_transfer_fixture

package adapter

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/writeset"
)

// Контроль обрывает только доверенный ответ уже применённого Decide.
// Повтор использует исходные байты, grant и intent того же backend.
func (p *Probe) dropPendingReply(ctx context.Context, node *gcs.Service, live gcs.TransactionOutcome,
	decided gcs.RecoveryDecision, reads []writeset.ReadDependency) bool {
	// Отдельный A fault control. Production сборка не содержит этот код.
	if dir := os.Getenv("MMDB_TEST_RESTART_CLOSE_REPLY_DROP"); dir != "" && !live.VariantB &&
		os.Remove(filepath.Join(dir, strconv.FormatUint(uint64(p.Origin.Member), 10))) == nil {
		p.Logger.Info("restart_close_decide_reply_dropped", "id", live.ID, "allocation", live.SplitFloor.Execution.Allocation,
			"index", decided.Outcome.DecisionIndex, "sequence", decided.Outcome.Sequence)
		return true
	}
	dir := os.Getenv("MMDB_TEST_P123_REPLY_DROP")
	if dir == "" || !live.VariantB || live.PendingPredecessor.Receipt.ID == "" || node == nil {
		return false
	}
	if err := os.Remove(filepath.Join(dir, strconv.FormatUint(uint64(p.Origin.Member), 10))); err != nil {
		return false
	}
	wait, cancel := context.WithTimeout(ctx, time.Second)
	retry, err := node.DecideExecution(wait, live, decided.Material, decided.Fingerprint, reads)
	cancel()
	typedResult := foundation.Classify(err)
	observedBytes := err == nil
	if typedResult == "stale_retry" {
		// Закрытый retry slot не выдаёт новый GRANT. Как и originDecision,
		// сверяем уже согласованный результат через authoritative lookup.
		lookup, stop := context.WithTimeout(ctx, time.Second)
		observed, lookupErr := node.ReadApplyDecision(lookup, p.OriginTrialCluster,
			p.Client.PostgreSQL.Database, p.Origin, live.ID)
		stop()
		retry, err = observed.Outcome, lookupErr
		observedBytes = observed.Fingerprint == decided.Fingerprint &&
			observed.FullTransactionID == decided.FullTransactionID && bytes.Equal(observed.Material, decided.Material)
	}
	exact := err == nil && observedBytes && retry.ID == decided.Outcome.ID && retry.Grant == decided.Outcome.Grant &&
		retry.DecisionIndex == decided.Outcome.DecisionIndex && retry.Sequence == decided.Outcome.Sequence &&
		retry.Decision == decided.Outcome.Decision && retry.SplitFloor == decided.Outcome.SplitFloor &&
		retry.PendingPredecessor == decided.Outcome.PendingPredecessor
	if p.Logger != nil {
		p.Logger.Info("pending_decide_reply_dropped", "id", live.ID, "allocation", live.SplitFloor.Execution.Allocation,
			"index", decided.Outcome.DecisionIndex, "sequence", decided.Outcome.Sequence, "exact_retry", exact, "typed_result", typedResult, "error", err)
	}
	return true
}

// Отбрасываем локально полученный ответ уже применённого closure.
// Exact token остаётся для действующего retry loop.
func (p *Probe) dropClosureReply(token gcs.ExecutionToken) bool {
	dir := os.Getenv("MMDB_TEST_CLOSURE_REPLY_DROP")
	if dir == "" || os.Remove(filepath.Join(dir, strconv.FormatUint(uint64(token.Owner.Member), 10))) != nil {
		return false
	}
	if p.Logger != nil {
		p.Logger.Info("closure_reply_dropped", "allocation", token.Allocation, "runtime", token.Runtime, "member", token.Owner.Member)
	}
	return true
}
