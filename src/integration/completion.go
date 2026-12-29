package integration

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lib/pq"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

func (r *cluster) work(m *memberRuntime) {
	tick := time.NewTicker(75 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-m.completionWake:
			// Единственный worker повторяет полную проверку под тем же mutex.
			// Recovery и запуск обслуживаются прежним таймером.
			m.mu.Lock()
			if r.ctx.Err() == nil && m.last.Phase == recovery.Ready && m.db != nil && !m.pgStopped.Load() && m.fallback.Plan == nil && !m.archiveStartupRetry {
				ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
				r.metrics.Add(observability.CompletionEvents, "wake", 1)
				r.advance(ctx, m)
				cancel()
			}
			m.mu.Unlock()
		case <-tick.C:
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			m.mu.Lock()
			if m.archiveStartupRetry && m.node.Load() == nil && !time.Now().Before(m.nextStart) {
				m.nextStart = time.Now().Add(time.Second)
				if err := r.loadFallback(m); err != nil {
					m.last.LastError = err.Error()
				} else if err := r.startGCS(m); err != nil {
					m.last.LastError = err.Error()
				} else {
					m.archiveStartupRetry = false
					if r.c.Node != nil && (r.c.Node.AutoSST || r.c.replacementPeer(m.spec.ID)) {
						if _, err := os.Lstat(r.c.memberPath(m.spec, "data")); errors.Is(err, os.ErrNotExist) || r.interruptedPreparation(m) {
							m.autoRestore = true
							m.last.Phase = recovery.RestoreRequired
						}
					}
				}
			} else if m.fallback.Plan != nil {
				if err := r.resumeFallback(ctx, m); err != nil {
					m.fallback.LastError = err.Error()
				} else {
					m.fallback.LastError = ""
				}
			} else if m.autoRestore && m.db == nil {
				r.autoSST(m)
			} else if r.c.Dynamic && m.node.Load() != nil && m.db == nil && !m.pgStopped.Load() && !time.Now().Before(m.nextStart) {
				// После restart persisted recovery identity может уже относиться
				// к более новой epoch, чем пока применённый Raft snapshot.
				// Как и Run, ждём применения сохранённого committed suffix.
				if status := m.node.Load().Status(); status.Applied >= status.Committed {
					m.nextStart = time.Now().Add(time.Second)
					if err := r.startPostgres(ctx, m); err != nil {
						m.last.LastError = err.Error()
						if r.managed && r.ctx.Err() == nil {
							r.failRuntime(err)
						}
					}
				}
			} else {
				r.advance(ctx, m)
			}
			m.mu.Unlock()
			cancel()
		}
	}
}

func (r *cluster) advance(ctx context.Context, m *memberRuntime) {
	if m.db == nil || m.node.Load() == nil {
		return
	}
	if r.c.Dynamic && (m.probe == nil || m.probe.Origin.Epoch != m.node.Load().Status().Epoch) {
		if _, err := r.bindPostgresEpoch(m); err != nil {
			m.last.LastError = err.Error()
			return
		}
	}
	var start time.Time
	if err := m.db.QueryRowContext(ctx, "SELECT pg_catalog.pg_postmaster_start_time()").Scan(&start); err != nil {
		m.pgOnline.Store(false)
		m.last.Phase, m.last.PostgreSQLOnline, m.last.LastError = recovery.NotReady, false, "postgres.connection"
		r.observePostgresFailure(ctx, m)
		return
	}
	if !start.Equal(m.start) {
		m.start = start
		m.last.Phase = recovery.NotReady
	}
	m.last.PostgreSQLOnline = true
	m.pgOnline.Store(true)
	leader := r.leader()
	if leader == nil {
		m.last.LastError = "gcs.leader"
		if m.last.Phase != recovery.Ready {
			m.fallback.Assessment.Availability = gcs.NoRecoveryQuorum
		}
		return
	}
	m.probe.RetryExecutionClosures(ctx, leader)
	s, err := leader.InspectAdmission(ctx)
	if err != nil {
		m.last.LastError = "gcs.admission"
		return
	}
	agreed := readinessOf(s, m.spec.ID)
	if fresh := m.freshness.Load(); fresh != nil && fresh.guardPublished.Load() &&
		fresh.service == leader && fresh.runtime == leader.OperationalRuntime(m.probe.Origin) &&
		m.last.Phase == recovery.Ready && fresh.releasedBy(agreed) {
		// FRESH мог опубликовать guard, пока worker заканчивал RELEASE.
		// Следующий Apply использует ту же локальную позицию.
		r.finishRuntimeFreshness(m, fresh, "release")
	}
	if agreed.Origin.Member == 0 {
		_, err := leader.Transact(ctx, gcs.CommandID(fmt.Sprintf("p10-initial-%d", m.spec.ID)),
			gcs.TransactionRequest{Operation: gcs.RegisterGeneration, Origin: m.probe.Origin})
		if err != nil {
			m.last.LastError = err.Error()
			return
		}
	}
	// Learner завершает P8 и release pin до promotion. Runtime fence
	// для обычного admission согласовывается только после перехода в voters.
	if m.probe.AtomicAUTO && agreed.Origin == m.probe.Origin && agreed != s.LearnerRecovery {
		if err := leader.EnsureOperationalRuntime(ctx, m.probe.Origin, r.runtimeIncarnation); err != nil {
			m.last.LastError = err.Error()
			return
		}
	}
	m.last.RequiredWatermark = s.RequiredWatermark
	r.finishPins(ctx, m, leader, s)
	if currentDelivery(m.probe.Origin, s.Lifecycle.Delivery[m.spec.ID]) {
		m.last.Phase = recovery.NotReady
		if m.probe.ClientActive() || time.Now().Before(m.nextRestore) {
			return
		}
		m.nextRestore = time.Now().Add(time.Second)
		if err := r.fallbackAssessment(ctx, m, ""); err != nil {
			m.fallback.LastError = err.Error()
		} else {
			m.fallback.LastError = ""
		}
		return
	}
	if m.last.Phase == recovery.LearnerRecovered && agreed == s.LearnerRecovery &&
		agreed.Origin == m.probe.Origin && agreed.Watermark == s.RequiredWatermark {
		return
	}
	if abandoned := m.probe.AbandonedAdmission(); abandoned != nil {
		if abandoned.Runtime != leader.OperationalRuntime(m.probe.Origin) ||
			s.ActiveOutcome.Grant != abandoned.Grant {
			m.probe.ClearAbandonedAdmission(abandoned)
		} else if s.ActiveOutcome.Decision == "" {
			// Прежний Decide может уже быть согласован. Typed retry
			// сначала доводит его intent; Resolve не меняет готовый COMMIT.
			out, err := leader.ResolveAbandonedAdmission(ctx, abandoned.Grant, abandoned.Runtime)
			if err != nil {
				m.last.LastError = err.Error()
				return
			}
			r.log.Debug("adapter_abandoned_admission_resolved", "member", m.spec.ID, "transaction", out.ID,
				"decision", out.Decision, "reason", out.Reason)
			if out.Released {
				m.probe.ClearAbandonedAdmission(abandoned)
			}
			return
		}
	}
	if origin := r.member(s.ActiveOutcome.Grant.Origin.Member); s.Active != "" &&
		s.ActiveOutcome.Decision == "" && origin != nil && origin.pgStopped.Load() {
		// Факт остановки даёт основание предложить Resolve, итог выбирает RSM.
		_, err := leader.Transact(ctx, gcs.CommandID("p10-stopped-"+s.Active), gcs.TransactionRequest{
			Operation: gcs.ResolveTransaction, ID: s.Active, Token: s.ActiveOutcome.Grant,
			Origin: gcs.Origin{Epoch: s.ActiveOutcome.Grant.Origin.Epoch},
		})
		if err != nil {
			m.last.LastError = err.Error()
		}
		return
	}
	if m.last.Phase == recovery.Ready && len(s.Pending) != 0 {
		r.advanceRuntimeFreshness(ctx, m, leader, s, agreed)
		for index, obligation := range s.Pending {
			r.complete(ctx, m, leader, obligation, index == 0)
		}
		return
	}
	if m.last.Phase == recovery.Ready && s.ActiveOutcome.Decision != "" {
		if m.probe.Client.ExecutionTrial && s.ActiveOutcome.SplitFloor.CaptureGrant != 0 && s.ActiveOutcome.ValidSplitFloor() && !m.probe.ClientActive() {
			// Применение следующей позиции не должно вытеснить receipt
			// предыдущего RELEASE, ещё нужный локальному guard.
			r.advanceRuntimeFreshness(ctx, m, leader, s, agreed)
		}
		r.complete(ctx, m, leader, s.ActiveOutcome, true)
		return
	}
	// ReadinessGuard остаётся доступным исходному ACK после RELEASE.
	if m.probe.ClientActive() {
		return
	}
	if m.last.Phase == recovery.Ready && m.last.LocalWatermark == s.RequiredWatermark &&
		agreed.Ready && agreed.Origin == m.probe.Origin && agreed.Watermark == s.RequiredWatermark {
		if err := leader.RecoverExecutionClosures(ctx, m.probe.Origin, start.UnixMicro()-946684800000000); err != nil {
			m.last.LastError = err.Error()
			return
		}
		r.finishStop(ctx, m, leader, s)
		m.last.LastError = ""
		return
	}
	if r.advanceRuntimeFreshness(ctx, m, leader, s, agreed) {
		return
	}
	m.freshness.Store(nil)
	wasReady := m.last.Phase == recovery.Ready
	if wasReady {
		reason := "ready_evidence"
		switch {
		case agreed.Origin != m.probe.Origin:
			reason = "ready_origin"
		case !agreed.Ready:
			reason = "ready_withdrawn"
		case m.last.LocalWatermark < s.RequiredWatermark:
			reason = "ready_lag"
		case m.last.LocalWatermark > s.RequiredWatermark:
			reason = "ready_ahead"
		}
		r.metrics.Add(observability.MaintenanceEvents, reason, 1)
		if os.Getenv("MMDB_ADMISSION_TRACE") == "1" {
			r.log.Info("recovery_entry", "member", m.spec.ID, "reason", reason, "runtime", leader.OperationalRuntime(m.probe.Origin), "epoch", m.probe.Origin.Epoch, "generation", m.probe.Origin.Generation, "local", m.last.LocalWatermark, "release", s.RequiredWatermark, "frontier", s.Sequence, "gate", m.retentionAdmissionHeld.Load())
		}
	}
	recoveryStarted := time.Now()
	status, err := m.controller.RecoverBaseline(ctx, r.ctx)
	r.metrics.Observe("recovery", time.Since(recoveryStarted))
	if wasReady && (status.Phase == recovery.CatchingUp || status.Replayed > 0) {
		r.metrics.Add(observability.MaintenanceEvents, "catching_up", 1)
	}
	if err != nil && status.Replayed > 0 {
		r.metrics.Add(observability.MaintenanceEvents, "replay_error", 1)
	}
	if status.Replayed > 0 {
		r.metrics.Add(observability.RecoveryPositions, "", uint64(status.Replayed))
	}
	if err == nil {
		r.metrics.Add(observability.RecoveryOperations, "ok", 1)
	} else {
		r.metrics.Add(observability.RecoveryOperations, "error", 1)
	}

	m.last = status
	if m.probe.Client.ExecutionTrial && err != nil {
		r.log.Info("execution_rejoin_pending", "member", m.spec.ID, "phase", status.Phase,
			"release", status.RequiredWatermark, "local", status.LocalWatermark, "error", err)
	}
	if err != nil && m.fallback.Plan == nil {
		m.fallback.Assessment.Availability = gcs.TailUnknown
		if status.Phase == recovery.WaitingForQuorum {
			m.fallback.Assessment.Availability = gcs.NoRecoveryQuorum
		}
	}
	if status.Phase == recovery.RestoreRequired && status.BaselinePosition != 0 &&
		r.c.Node != nil && r.c.Node.AutoSST && !time.Now().Before(m.nextRestore) {
		m.nextRestore = time.Now().Add(time.Second)
		if err := r.fallbackAssessment(ctx, m, status.Checkpoint); err != nil {
			m.fallback.LastError = err.Error()
		}
		return
	}
	if err == nil && status.Phase == recovery.Ready {
		if m.fallback.Path == "" {
			m.fallback.Path = "IST"
			m.fallback.Assessment.Availability = gcs.ISTAvailable
		}
		r.log.Info("participant_ready", "member", m.spec.ID, "generation", status.Local.Generation, "floor", status.LocalWatermark,
			"replayed", status.Replayed, "baseline", status.BaselinePosition, "suffix_bindings", status.SuffixBindings, "assessment", status.Assessment, "source", status.Source, "install", status.Restore, "replay", status.Replay, "elapsed", status.Elapsed)
	}
	if err == nil && status.Phase == recovery.LearnerRecovered {
		r.log.Info("learner_postgres_recovered", "member", m.spec.ID, "epoch", status.Local.Epoch,
			"generation", status.Local.Generation, "floor", status.LocalWatermark, "checkpoint", status.Checkpoint,
			"installed", status.CheckpointInstalled, "replayed", status.Replayed, "baseline", status.BaselinePosition, "suffix_bindings", status.SuffixBindings, "assessment", status.Assessment, "source", status.Source, "install", status.Restore, "replay", status.Replay, "elapsed", status.Elapsed)
	}
}

// completionReceipt живёт только в одном worker и в пределах двух позиций.
type completionReceipt struct {
	service    *gcs.Service
	runtime    uint64
	postmaster time.Time
	proof      gcs.ApplyReceipt
}

var reuseCompletionReceipt = os.Getenv("MMDB_P12_COMPLETION_REUSE") == "1"

func (r *cluster) complete(ctx context.Context, m *memberRuntime, leader *gcs.Service, out gcs.TransactionOutcome, head bool) {
	start := time.Now()
	r.metrics.Worker(1)
	defer r.metrics.Worker(-1)
	defer func() { r.metrics.Observe("completion_pass", time.Since(start)) }()
	optimize := reuseCompletionReceipt && out.Decision == gcs.Commit && out.SplitFloor.CaptureGrant != 0 && out.ValidSplitFloor()
	memo := &m.completionReceipts[out.Sequence%uint64(len(m.completionReceipts))]
	runtime := leader.OperationalRuntime(m.probe.Origin)
	if optimize && memo.service == leader && memo.runtime == runtime &&
		memo.postmaster.Equal(m.start) && memo.proof.Origin == m.probe.Origin {
		lookup := time.Now()
		observed, ok := leader.ObserveCompletionReceipt(ctx, out, memo.proof, runtime)
		r.metrics.Observe("receipt_observation", time.Since(lookup))
		if ok {
			r.metrics.Add(observability.CompletionEvents, "reuse", 1)
			m.probe.ResumeExecution()
			r.log.Debug("p12_completion_reused", "member", m.spec.ID, "id", out.ID, "receipts", observed.ReceiptCount, "head", head)
			if observed.Released || observed.ReceiptCount < 2 || !head || out.VariantB && pendingFixtureReleaseHeld() {
				return
			}
			w, err := remoteapply.Open(m.probe.Client.PostgreSQL, leader)
			if err != nil {
				m.last.LastError = err.Error()
				return
			}
			defer w.Close()
			r.releaseCompletion(ctx, m, leader, w, out, observed, start, false)
			return
		}
		r.metrics.Add(observability.CompletionEvents, "reuse_rejected", 1)
	} else if optimize && memo.service != nil {
		r.metrics.Add(observability.CompletionEvents, "memo_invalid", 1)
	}

	w, err := remoteapply.Open(m.probe.Client.PostgreSQL, leader)
	if err != nil {
		m.last.LastError = err.Error()
		return
	}
	defer w.Close()
	applyStarted := time.Now()
	result, err := w.Apply(ctx, out.ID)
	r.metrics.Observe("ordered_apply", time.Since(applyStarted))
	if err == nil {
		r.metrics.Add(observability.OrderedApply, "ok", 1)
	} else {
		r.metrics.Add(observability.OrderedApply, "error", 1)
	}
	if err != nil {
		var pg *pq.Error
		if errors.As(err, &pg) && pg.Code == "55P03" && out.Decision == gcs.Commit {
			m.probe.DrainExecution(ctx, leader)
		}
		m.last.LastError = err.Error()
		// Префикс с разрывом проверяется и догоняется существующим P8.
		if result.Status == remoteapply.NotReady {
			if m.probe.Client.ExecutionTrial {
				r.log.Info("execution_rejoin_apply_gap", "member", m.spec.ID, "required", out.RequiredWatermark,
					"guard", m.last.LocalWatermark, "sequence", out.Sequence, "error", err)
			}
			m.last.Phase = recovery.NotReady
		}
		return
	}
	m.probe.ResumeExecution()
	if result.Status == remoteapply.Applied {
		r.log.Debug("remote_apply", "member", m.spec.ID, "id", out.ID, "metrics", result.Metrics)
	}
	var receiptResult gcs.TransactionOutcome
	if out.Decision == gcs.Commit {
		if out.VariantB && pendingFixtureReceiptHeld(m.spec.ID, out.Sequence) {
			return
		}
		runtime = leader.OperationalRuntime(m.probe.Origin)
		if m.lastPublication == out.DecisionIndex {
			r.metrics.Add(observability.CompletionEvents, "repeat_receipt", 1)
		}
		m.lastPublication = out.DecisionIndex
		r.metrics.Add(observability.CompletionEvents, "publish", 1)
		receiptStarted := time.Now()
		proof, committed, err := w.PublishReceipt(ctx, out.ID)
		r.metrics.Observe("receipt", time.Since(receiptStarted))
		if err != nil {
			m.last.LastError = err.Error()
			return
		}
		r.metrics.Add(observability.DurableReceipts, "", 1)
		receiptResult = committed
		if optimize && runtime != 0 && leader.OperationalRuntime(m.probe.Origin) == runtime {
			*memo = completionReceipt{service: leader, runtime: runtime, postmaster: m.start, proof: proof.Receipt}
		}
		if out.VariantB && os.Getenv("MMDB_P123_COMPLETION_TRACE") == "1" {
			r.log.Info("pending_durable_receipt", "member", m.spec.ID, "id", out.ID,
				"sequence", out.Sequence, "receipt", proof.Receipt.ID, "count", committed.ReceiptCount,
				"local_xid", proof.FullTransactionID, "original", proof.OriginalOrigin, "flush_lsn", proof.FlushLSN)
		}
		if runtime != 0 && leader.OperationalRuntime(m.probe.Origin) == runtime && !proof.GuardRecovering &&
			proof.GuardWatermark != ^uint64(0) && proof.GuardWatermark+1 == proof.Receipt.Sequence {
			m.freshness.Store(&runtimeFreshness{service: leader, runtime: runtime, proof: proof})
		}
		r.log.Debug("receipt", "member", m.spec.ID, "id", out.ID, "elapsed", proof.EvidenceLatency, "timings", proof.Timings)
	}
	if !head || out.VariantB && pendingFixtureReleaseHeld() || optimize && receiptResult.ReceiptCount < 2 {
		return
	}
	r.releaseCompletion(ctx, m, leader, w, out, receiptResult, start, true)
}

func (r *cluster) releaseCompletion(ctx context.Context, m *memberRuntime, leader *gcs.Service, w *remoteapply.Worker, out, receiptResult gcs.TransactionOutcome, start time.Time, published bool) {
	if leader.SecondPublisher() && out.Decision == gcs.Commit && out.ValidSplitFloor() && out.SplitFloor.CaptureGrant != 0 && !out.VariantB {
		if receiptResult.Released || receiptResult.ReceiptCount < 2 {
			r.metrics.Add(observability.CompletionEvents, "skip", 1)
			return
		}
		action := m.releaseSchedule.second(time.Now(), receiptResult, published)
		r.metrics.Add(observability.CompletionEvents, action, 1)
		if action == "deferred" {
			return
		}
	} else if coordinateRelease && out.Decision == gcs.Commit && out.SplitFloor.CaptureGrant != 0 && out.ValidSplitFloor() {
		hint, err := leader.ReleaseHint(ctx, out)
		if err == nil {
			if hint.Released {
				m.last.LastError = ""
				r.log.Debug("p12_release_coordination", "id", out.ID, "sequence", out.Sequence, "member", m.spec.ID, "attempt", "released")
				return
			}
			attempt := m.releaseSchedule.attempt(time.Now(), out, m.spec.ID, hint.Preferred)
			r.log.Debug("p12_release_coordination", "id", out.ID, "sequence", out.Sequence, "member", m.spec.ID,
				"preferred", hint.Preferred, "attempt", attempt)
			if attempt == "deferred" {
				return
			}
		}
	}
	if m.lastRelease == out.DecisionIndex {
		r.metrics.Add(observability.CompletionEvents, "repeat_release", 1)
	}
	m.lastRelease = out.DecisionIndex
	r.metrics.Add(observability.CompletionEvents, "release_call", 1)
	releaseStarted := time.Now()
	done, err := w.ReleaseAfterReceipt(ctx, out.ID, receiptResult)
	r.metrics.Observe("release", time.Since(releaseStarted))
	if err != nil {
		m.last.LastError = err.Error()
		return
	}
	if done.Released {
		r.log.Debug("release", "member", m.spec.ID, "id", out.ID, "sequence", done.Sequence, "completion_elapsed", time.Since(start))
	}
	m.last.LastError = ""
}

// runtimeFreshness не переносится через restart. Подтверждённый receipt
// остаётся durable доказательством RELEASE, но старый receipt сам по себе
// не даёт новому runtime право обновить локальный admission guard.
type runtimeFreshness struct {
	service        *gcs.Service
	runtime        uint64
	proof          remoteapply.DurableEvidence
	guardPublished atomic.Bool
}

// releasedBy допускает только применённый RELEASE с exact local receipt.
func (fresh *runtimeFreshness) releasedBy(ready gcs.Readiness) bool {
	return ready.Ready && ready.Origin == fresh.proof.Receipt.Origin && ready.Runtime == fresh.runtime &&
		ready.Watermark == fresh.proof.Receipt.Sequence && ready.ReleaseReceipt == fresh.proof.Receipt.ID
}

func (fresh *runtimeFreshness) guard() adapter.ReadinessEvidence {
	p, origin := fresh.proof, fresh.proof.Receipt.Origin
	return adapter.ReadinessEvidence{Generation: origin.Generation, Member: uint64(origin.Member),
		Epoch: uint64(origin.Epoch), Recovery: p.GuardRecovery, Watermark: p.GuardWatermark, PostmasterStart: p.GuardPostmaster}
}

func (r *cluster) advanceRuntimeFreshness(ctx context.Context, m *memberRuntime, node *gcs.Service, s gcs.AdmissionStatus, agreed gcs.Readiness) bool {
	fresh := m.freshness.Load()
	if fresh == nil || !m.probe.AtomicAUTO || m.last.Phase != recovery.Ready ||
		fresh.service != node || node.OperationalRuntime(m.probe.Origin) != fresh.runtime {
		return false
	}
	p := fresh.proof
	origin := m.probe.Origin
	if p.Receipt.Origin != origin || agreed.Origin != origin || !agreed.Ready ||
		p.GuardRecovery != m.last.LocalRecoveryVersion || p.GuardWatermark != m.last.LocalWatermark ||
		p.Receipt.Sequence != s.RequiredWatermark || p.Receipt.Sequence != p.GuardWatermark+1 ||
		(agreed.Watermark != p.GuardWatermark && agreed.Watermark != p.Receipt.Sequence) ||
		agreed.EvidenceVersion == ^uint64(0) {
		return false
	}
	guard := fresh.guard()
	if fresh.releasedBy(agreed) {
		// Applied RELEASE уже проверил точный receipt. CAS проверяет
		// прежний guard, а следующий GRANT снова проверяет authority.
		if err := adapter.AdvanceReadiness(m.probe.Client.PostgreSQL.PGData, guard, p.Receipt.Sequence); err != nil {
			return r.retryRuntimeFreshness(m, "release-local-guard", err)
		}
		r.finishRuntimeFreshness(m, fresh, "release")
		return true
	}
	out, err := node.ConfirmApplyReceipt(ctx, r.c.id(m.spec).Cluster, r.c.Database, p.ID, p.Receipt)
	if err != nil {
		return r.retryRuntimeFreshness(m, "confirm-receipt", err)
	}
	if !out.ConsensusACKReady() || out.Grant != p.Grant || out.Sequence != p.Receipt.Sequence ||
		out.DecisionIndex != p.Receipt.DecisionIndex || out.RequiredWatermark != p.GuardWatermark ||
		node.OperationalRuntime(origin) != fresh.runtime {
		return false
	}

	// Сначала локальный guard. Пока GCS не согласовал новый READY,
	// точное сравнение с RELEASE floor блокирует admission.
	if err := adapter.AdvanceReadiness(m.probe.Client.PostgreSQL.PGData, guard, out.Sequence); err != nil {
		return r.retryRuntimeFreshness(m, "local-guard", err)
	}
	version := agreed.EvidenceVersion
	if agreed.Watermark != out.Sequence {
		version++
	}
	err = node.AdvanceOperationalReadiness(ctx, gcs.TransactionRequest{Operation: gcs.PublishReadiness,
		Origin: origin, Ready: true, Watermark: out.Sequence, EvidenceVersion: version}, fresh.runtime)
	if err != nil {
		return r.retryRuntimeFreshness(m, "publish-readiness", err)
	}
	r.finishRuntimeFreshness(m, fresh, "readiness")
	return true
}

func (r *cluster) finishRuntimeFreshness(m *memberRuntime, fresh *runtimeFreshness, source string) {
	m.last.LocalWatermark = fresh.proof.Receipt.Sequence
	m.last.AgreedReady = true
	m.last.LastError = ""
	m.freshness.Store(nil)
	r.log.Debug("participant_freshness_advanced", "member", m.spec.ID, "runtime", fresh.runtime,
		"floor", fresh.proof.Receipt.Sequence, "transaction", fresh.proof.ID, "source", source)
}

// Временная ошибка сохраняет проверку прежней incarnation и exact prefix
// при следующем тике. Guard и agreed READY по-прежнему проверяются при допуске.
func (r *cluster) retryRuntimeFreshness(m *memberRuntime, stage string, err error) bool {
	retry := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.EWOULDBLOCK)
	switch foundation.Classify(err) {
	case foundation.TemporaryUnavailable, foundation.UnknownCommandOutcome, foundation.UnknownOutcome:
		retry = true
	}
	r.log.Debug("participant_freshness_interrupted", "member", m.spec.ID, "stage", stage,
		"retry", retry, "error", err.Error())
	return retry
}

func (r *cluster) decided(ctx context.Context, id protocol.TransactionID) (gcs.TransactionOutcome, error) {
	n := r.leader()
	if n == nil {
		return gcs.TransactionOutcome{}, fmt.Errorf("нет лидера GCS")
	}
	return n.ReadRecoveryOutcome(ctx, id)
}

// Автоматический SST применяется только к отсутствующему PGDATA. Попытка
// привязана к прежней согласованной generation, а не к запуску процесса.
func (r *cluster) autoSST(m *memberRuntime) {
	node := r.leader()
	if node == nil || time.Now().Before(m.nextRestore) {
		return
	}
	if _, err := os.Lstat(r.c.memberPath(m.spec, "data")); !errors.Is(err, os.ErrNotExist) && !r.interruptedPreparation(m) {
		m.last.LastError = "SST: target уже подготовлен, требуется проверка intent"
		m.autoRestore = false
		return
	}
	m.nextRestore = time.Now().Add(time.Second)
	ctx, cancel := context.WithTimeout(r.ctx, 60*time.Second)
	defer cancel()
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		m.last.LastError = err.Error()
		return
	}
	origin := readinessOf(s, m.spec.ID).Origin
	if origin.Generation == "" {
		if membership, err := node.CurrentMembership(ctx); err == nil && membership.Learner == m.spec.ID &&
			membership.Operation.Authorization != 0 {
			generation := fmt.Sprintf("pg-%d-joining", m.spec.ID)
			if membership.Operation.Binding.Valid() {
				generation, err = gcs.NextAllocatedGeneration(m.spec.ID, "")
				if err != nil {
					m.last.LastError = err.Error()
					return
				}
			}
			initial := gcs.Origin{Member: m.spec.ID, Epoch: membership.Epoch, Generation: generation}
			_, err = node.Transact(ctx, gcs.CommandID(fmt.Sprintf("p111a-joining-%d", m.spec.ID)),
				gcs.TransactionRequest{Operation: gcs.RegisterGeneration, Origin: initial})
			if err != nil {
				m.last.LastError = err.Error()
			}
			return
		}
		m.last.LastError = "SST: отсутствует согласованная generation"
		return
	}
	key := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%d/%s", r.c.Cluster, m.spec.ID, origin.Epoch, origin.Generation)))
	operation := fmt.Sprintf("auto-sst-%x", key)
	request := Request{Action: "sst", Member: m.spec.ID, Operation: operation}
	if s.Lifecycle.Retirement.Index != 0 {
		request.Action, request.Checkpoint = "sst-v2", s.Lifecycle.Retirement.Checkpoint
	}
	transferContext := ctx
	if request.Checkpoint != "" {
		cert, err := node.Checkpoint(ctx, request.Checkpoint)
		if err != nil {
			m.last.LastError = err.Error()
			return
		}
		if cert.Manifest.Version == 3 {
			transferContext = r.ctx
		}
	}
	if _, err := r.performSST(transferContext, m, request); err != nil {
		m.last.LastError = err.Error()
		return
	}
	m.autoRestore = false
}
