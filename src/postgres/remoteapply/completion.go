package remoteapply

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
)

var traceDurability = os.Getenv("MMDB_TEST_P12_TRACE") == "1"

// DurabilityTimings содержит длительности диагностических этапов.
type DurabilityTimings struct {
	Authority, Marker, XID, ObservedWAL, Rollback, Construction time.Duration
}

// DurableEvidence связывает наблюдавшийся PostgreSQL marker с позицией WAL.
// Это локальный результат. Опубликовать его можно только повторной проверкой Worker.
type DurableEvidence struct {
	ID                protocol.TransactionID
	Grant             gcs.GrantToken
	Receipt           gcs.ApplyReceipt
	FullTransactionID uint64
	OriginalOrigin    bool
	FlushLSN          string
	EvidenceLatency   time.Duration
	Timings           DurabilityTimings
	// Guard фиксируется под локальным flock до чтения marker и WAL flush.
	GuardWatermark, GuardRecovery uint64
	GuardPostmaster               int64
	GuardRecovering               bool
}

type ACKProgress struct {
	stage        uint8
	Position     uint64
	ReceiptCount int
	Released     bool
}

const (
	ackBackendComplete uint8 = iota
	ackReadinessGuard
	ackAgreedCommit
	ackStrictRelease
	ackLocalXID
	ackWALObserved
)

func (p ACKProgress) Stage() string {
	return [...]string{"backend_complete", "readiness_guard", "agreed_commit", "strict_release", "local_xid_verified", "observed_wal_flushed"}[p.stage]
}

// advance сохраняет последнее доказанное продвижение при повторных опросах.
func (p *ACKProgress) advance(stage uint8) {
	if p != nil {
		p.stage = max(p.stage, stage)
	}
}

func (w *Worker) withDurableEvidence(ctx context.Context, id protocol.TransactionID, allowRecovery bool, progress *ACKProgress, use func(DurableEvidence, gcs.RecoveryDecision) error) error {
	started := time.Now()
	metrics := observability.FromContext(ctx)
	if w.cfg.QualifiedServerSHA256 == "" {
		return fail(NotReady, "completion.qualification", nil)
	}
	if !validID(id) {
		return fail(Invalid, "completion.identity", nil)
	}
	guard, readiness, err := w.holdReadiness()
	if err != nil {
		return err
	}
	defer guard.Close()
	progress.advance(ackReadinessGuard)
	if readiness.recovering && !allowRecovery {
		return fail(NotReady, "completion.recovery", nil)
	}
	read := w.gcs.ReadApplyDecision
	if !allowRecovery {
		read = w.gcs.ReadACKDecision
	}
	var phases DurabilityTimings
	var phaseStart time.Time
	if traceDurability {
		phaseStart = time.Now()
	}
	lookup := time.Now()
	d, err := read(ctx, w.cfg.Cluster, w.cfg.Database, w.cfg.Origin, id)
	metrics.Observe("durable_authority", time.Since(lookup))
	if err != nil {
		return err
	}
	if d.Outcome.Decision != gcs.Commit {
		return fail(NotReady, "completion.decision", nil)
	}
	if progress != nil {
		progress.advance(ackAgreedCommit)
		progress.Position = d.Outcome.Sequence
		progress.ReceiptCount = d.Outcome.ReceiptCount
		progress.Released = d.Outcome.Released
		if d.Outcome.ConsensusACKReady() {
			progress.advance(ackStrictRelease)
		}
	}
	if !allowRecovery && !d.Outcome.ConsensusACKReady() {
		return nil
	}
	if traceDurability {
		now := time.Now()
		phases.Authority = now.Sub(phaseStart)
		phaseStart = now
	}
	material, binding, err := prepare(id, d, &Metrics{})
	if err != nil {
		return err
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return classifySQL(err)
	}
	defer tx.Rollback()
	if err = w.checkBackend(ctx, tx, readiness); err != nil {
		return classifySQL(err)
	}
	watermark, err := w.lockValidatedPrefix(ctx, tx, readiness)
	if err != nil {
		return classifySQL(err)
	}
	found, err := checkMarker(ctx, tx, d, binding, material.LogicalFingerprint, watermark)
	if err != nil {
		return classifySQL(err)
	}
	if !found {
		return fail(NotReady, "completion.marker", nil)
	}
	if err = validateRelations(ctx, tx, material); err != nil {
		return classifySQL(err)
	}
	if traceDurability {
		now := time.Now()
		phases.Marker = now.Sub(phaseStart)
		phaseStart = now
	}
	var generation, xid, xmin string
	var origin bool
	var status sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT local_generation, local_xid::text, origin_commit,
		pg_catalog.pg_xact_status(local_xid), xmin::text FROM mmdb_apply.applied WHERE global_id=$1`, id).
		Scan(&generation, &xid, &origin, &status, &xmin)
	if err != nil {
		return classifySQL(err)
	}
	localXID, err := strconv.ParseUint(xid, 10, 64)
	if err != nil || uint32(localXID) < 3 || generation != w.cfg.Origin.Generation ||
		xmin != strconv.FormatUint(uint64(uint32(localXID)), 10) ||
		!status.Valid || status.String != "committed" ||
		(origin && (d.Outcome.Grant.Origin != w.cfg.Origin || localXID != d.FullTransactionID)) {
		return fail(Integrity, "completion.marker.local_binding", err)
	}
	if traceDurability {
		now := time.Now()
		phases.XID = now.Sub(phaseStart)
		phaseStart = now
	}
	progress.advance(ackLocalXID)
	var flush string
	flushStarted := time.Now()
	err = tx.QueryRowContext(ctx, "SELECT mmdb_apply.flush_observed_wal($1)::text", w.cfg.QualifiedServerSHA256).Scan(&flush)
	metrics.Observe("observed_wal_flush", time.Since(flushStarted))
	if err != nil {
		return classifySQL(err)
	}
	progress.advance(ackWALObserved)
	if traceDurability {
		now := time.Now()
		phases.ObservedWAL = now.Sub(phaseStart)
		phaseStart = now
	}
	if err = tx.Rollback(); err != nil {
		return classifySQL(err)
	}
	if traceDurability {
		now := time.Now()
		phases.Rollback = now.Sub(phaseStart)
		phaseStart = now
	}
	proof := gcs.ApplyReceipt{Origin: w.cfg.Origin, DecisionIndex: d.Outcome.DecisionIndex,
		Sequence: d.Outcome.Sequence, Watermark: d.Outcome.Sequence, Fingerprint: d.Fingerprint}
	// Стабильные поля привязывают повтор к той же локальной записи. LSN
	// наблюдения может продвигаться при повторе и поэтому не входит в ID.
	stamp, err := json.Marshal(struct {
		Cluster protocol.ClusterID
		ID      protocol.TransactionID
		Proof   gcs.ApplyReceipt
		Local   uint64
	}{w.cfg.Cluster, id, proof, localXID})
	if err != nil {
		return err
	}
	proof.ID = fmt.Sprintf("%x", sha256.Sum256(append([]byte("mmdb-apply-receipt-v1\x00"), stamp...)))
	if traceDurability {
		now := time.Now()
		phases.Construction = now.Sub(phaseStart)
	}
	return use(DurableEvidence{ID: id, Grant: d.Outcome.Grant, Receipt: proof,
		FullTransactionID: localXID, OriginalOrigin: origin, FlushLSN: flush, EvidenceLatency: time.Since(started), Timings: phases, GuardWatermark: readiness.watermark, GuardRecovery: readiness.recovery,
		GuardPostmaster: readiness.start, GuardRecovering: readiness.recovering}, d)
}

// completionProposal оставляет внешний deadline неизменным. При RTT около
// 53 мс три typed перехода в стенде занимали 401–419 мс, больше прежних
// 350 мс. Дополнительный запас покрывает две доставки Raft и scheduling;
// при отсутствии ответа продолжает действовать authoritative lookup.
func (w *Worker) completionProposal(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := 350 * time.Millisecond
	if w.gcs.OperationalRuntime(w.cfg.Origin) != 0 {
		budget = 650 * time.Millisecond
	}
	return context.WithTimeout(ctx, budget)
}

// PublishReceipt получает актуальное локальное доказательство, предлагает его
// GCS. Сверка отдельным barrier нужна, если exact committed ответ потерян.
func (w *Worker) PublishReceipt(ctx context.Context, id protocol.TransactionID) (evidence DurableEvidence, out gcs.TransactionOutcome, err error) {
	err = w.withDurableEvidence(ctx, id, true, nil, func(local DurableEvidence, d gcs.RecoveryDecision) error {
		evidence = local
		proposal, cancel := w.completionProposal(ctx)
		q := gcs.TransactionRequest{
			Operation: gcs.PublishApplyReceipt, ID: id, Token: local.Grant, Origin: w.cfg.Origin, Receipt: local.Receipt,
		}
		if !local.GuardRecovering && local.GuardRecovery != 0 &&
			local.GuardWatermark == d.Outcome.RequiredWatermark && local.Receipt.Sequence > local.GuardWatermark &&
			local.Receipt.Sequence-local.GuardWatermark == 1 {
			if proof := w.gcs.LocalReceiptFreshness(proposal, w.cfg.Origin, local.GuardWatermark); proof != nil {
				q.FreshnessVersion, q.Freshness = 1, proof
			}
		}
		agreed, proposalErr := w.gcs.Transact(proposal, gcs.CommandID("receipt-"+local.Receipt.ID), q)
		cancel()
		if proposalErr == nil && w.dropCompletionReply("receipt") {
			proposalErr = foundation.Wrap(foundation.UnknownCommandOutcome, "fixture.completion.receipt", nil)
		}
		if proposalErr == nil && w.gcs.OperationalRuntime(w.cfg.Origin) != 0 &&
			agreed.ID == id && agreed.Grant == local.Grant && agreed.Decision == gcs.Commit &&
			agreed.Sequence == local.Receipt.Sequence && agreed.DecisionIndex == local.Receipt.DecisionIndex {
			out = agreed
			return nil
		}
		var confirmErr error
		out, confirmErr = w.gcs.ConfirmApplyReceipt(ctx, w.cfg.Cluster, w.cfg.Database, id, local.Receipt)
		if confirmErr != nil {
			return errors.Join(proposalErr, confirmErr)
		}
		return nil
	})
	return
}

// Release оставляет проверку двух текущих участников и завершение ABORT P4.
// Подтверждённый apply достаточен для RELEASE. При неопределённом
// ответе результат сверяется отдельным согласованным чтением.
func (w *Worker) Release(ctx context.Context, id protocol.TransactionID) (gcs.TransactionOutcome, error) {
	d, err := w.gcs.ReadApplyDecision(ctx, w.cfg.Cluster, w.cfg.Database, w.cfg.Origin, id)
	if err != nil || d.Outcome.Released {
		return d.Outcome, err
	}
	return w.release(ctx, d.Outcome)
}

// ReleaseAfterReceipt использует результат согласования receipt этой попытки.
// RSM повторно проверяет epoch, GRANT и текущие receipts при RELEASE.
func (w *Worker) ReleaseAfterReceipt(ctx context.Context, id protocol.TransactionID, agreed gcs.TransactionOutcome) (gcs.TransactionOutcome, error) {
	if agreed.ID != id || agreed.Decision != gcs.Commit || agreed.ReceiptCount < 2 {
		return w.Release(ctx, id)
	}
	if agreed.Released {
		return agreed, nil
	}
	return w.release(ctx, agreed)
}

func (w *Worker) release(ctx context.Context, outcome gcs.TransactionOutcome) (gcs.TransactionOutcome, error) {
	if outcome.Decision == gcs.Commit && outcome.ReceiptCount < 2 {
		return outcome, foundation.Wrap(foundation.Kind("insufficient_receipts"), "completion.release", nil)
	}
	proposal, cancel := w.completionProposal(ctx)
	id := outcome.ID
	requestID := fmt.Sprintf("release-%s-%d", id, w.cfg.Origin.Epoch)
	// P4 разрешает RELEASE от любого участника текущего epoch. Один и тот же
	// payload сохраняет command identity при смене лидера или coordinator.
	agreed, proposalErr := w.gcs.Transact(proposal, gcs.CommandID(requestID), gcs.TransactionRequest{
		Operation: gcs.ReleaseAdmission, ID: id, Token: outcome.Grant, Origin: gcs.Origin{Epoch: w.cfg.Origin.Epoch},
	})
	cancel()
	if proposalErr == nil && agreed.Released && w.dropCompletionReply("release") {
		proposalErr = foundation.Wrap(foundation.UnknownCommandOutcome, "fixture.completion.release", nil)
	}
	if proposalErr == nil && agreed.Released && agreed.ID == outcome.ID &&
		agreed.Grant == outcome.Grant && agreed.Decision == outcome.Decision &&
		agreed.Sequence == outcome.Sequence && agreed.DecisionIndex == outcome.DecisionIndex {
		return agreed, nil
	}
	current, confirmErr := w.gcs.ReadApplyDecision(ctx, w.cfg.Cluster, w.cfg.Database, w.cfg.Origin, id)
	if confirmErr != nil || proposalErr != nil && !current.Outcome.Released {
		return current.Outcome, errors.Join(proposalErr, confirmErr)
	}
	if !current.Outcome.Released {
		return current.Outcome, foundation.Wrap(foundation.UnknownOutcome, "completion.release", nil)
	}
	return current.Outcome, nil
}

// ACKEligible проверяет исходный XID и согласованный RELEASE. Этот внутренний
// результат не отправляет клиентский ответ и не заменяет проверку principal P9.
func (w *Worker) ACKEligible(ctx context.Context, id protocol.TransactionID) (bool, error) {
	return w.ACKEligibleObserved(ctx, id, nil)
}

func (w *Worker) ACKEligibleObserved(ctx context.Context, id protocol.TransactionID, progress *ACKProgress) (bool, error) {
	eligible := false
	err := w.withDurableEvidence(ctx, id, false, progress, func(local DurableEvidence, d gcs.RecoveryDecision) error {
		// Одно согласованное чтение является точкой проверки текущего
		// origin. Guard удерживается до проверки неизменяемого RELEASE,
		// исходного XID, marker и локального WAL flush.
		eligible = local.OriginalOrigin && d.Outcome.ConsensusACKReady()
		return nil
	})
	return eligible, err
}
