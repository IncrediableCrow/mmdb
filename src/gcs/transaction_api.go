package gcs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"maps"
	"strings"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/observability"
)

// ReadinessGuard удерживает локальное право от валидации до старта
// PostgreSQL transaction. Callback получает согласованный grant для origin
// и watermark и начинает фактическую транзакцию под тем же правом.
// Lifecycle invalidation разделяет тот же fence.
type ReadinessGuard interface {
	WithValidated(context.Context, Origin, uint64, func(context.Context) error) error
}

func (s *Service) txCommand(id CommandID, kind, value string) Command {
	cfg := s.config
	return Command{Envelope: protocol.Envelope{Version: cfg.Version, Cluster: cfg.Cluster, Member: cfg.Member, Epoch: s.Status().Epoch, Request: protocol.RequestID(id)}, ID: id, Type: kind, Value: value}
}

// Transact принимает запрос только от доверенных внутренних компонентов.
// Ответ без ошибки означает получение результата committed apply.
func (s *Service) Transact(ctx context.Context, id CommandID, q TransactionRequest) (TransactionOutcome, error) {
	if q.PendingPredecessor != nil || q.CaptureBound || q.Execution != nil || len(q.ReadDependencies) != 0 {
		return TransactionOutcome{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.split_floor.capture", nil)
	}
	if st := s.Status(); st.State == "halted" {
		return TransactionOutcome{}, foundation.Wrap(st.ErrorClass, "gcs.transaction.halted", nil)
	}
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return TransactionOutcome{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.transaction.storage", nil)
	}
	if strings.HasPrefix(string(id), "lookup-") {
		return TransactionOutcome{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.transaction.command", nil)
	}
	if s.config.OperationalTrial {
		switch q.Operation {
		case PublishApplyReceipt, ReleaseAdmission, ResolveTransaction, PublishReadiness:
			owner, err := call(s, ctx, false, func(l *loop) (Origin, error) {
				if q.Operation != PublishReadiness && l.transactions.records[q.ID].AtomicAllocation == 0 {
					return Origin{}, nil
				}
				local := l.transactions.readiness[s.config.Member].Origin
				if !operationalOwner(q, local) {
					return Origin{}, nil
				}
				snapshot, err := l.storage.Snapshot()
				if err != nil || !isStateSnapshot(snapshot) {
					return Origin{}, err
				}
				return local, nil
			})
			if err != nil {
				return TransactionOutcome{}, err
			}
			if owner.Member != 0 {
				if q.Operation == PublishReadiness && s.config.ReleaseFreshnessTrial {
					q.FreshnessVersion = 1
				}
				return s.operationalTransaction(ctx, q, owner)
			}
		}
	}
	if q.Operation == PublishApplyReceipt {
		// В legacy пути остаётся только доказательство durability.
		q.FreshnessVersion, q.Freshness = 0, nil
	}
	body, err := json.Marshal(q)
	if err != nil {
		return TransactionOutcome{}, err
	}
	result, err := s.awaitTransaction(ctx, s.txCommand(id, transactionCommand, string(body)))
	if err != nil {
		return TransactionOutcome{}, err
	}
	if result.Rejection != "" {
		return TransactionOutcome{}, foundation.Wrap(foundation.Kind(result.Rejection), "gcs.transaction", nil)
	}
	if result.Transaction == nil {
		return TransactionOutcome{}, foundation.Wrap(foundation.IntegrityViolation, "gcs.transaction.result", nil)
	}
	return *result.Transaction, nil
}

func (s *Service) awaitTransaction(ctx context.Context, cmd Command) (Result, error) {
	if s.metrics != nil {
		stage := ""
		switch s.Status().Role {
		case "StateFollower":
			if s.config.ForwardTransactions {
				stage = "forwarded_request"
			}
		case "StateLeader":
			stage = "local_request"
		}
		if stage != "" {
			start := time.Now()
			defer func() { s.metrics.Observe(stage, time.Since(start)) }()
		}
	}
	if _, bounded := ctx.Deadline(); !bounded && s.config.TransactionTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.config.TransactionTimeout)
		defer cancel()
	}
	unknown := foundation.UnknownCommandOutcome
	if cmd.Type == readBarrier {
		unknown = foundation.UnknownOutcome
	}
	if _, err := s.submit(ctx, cmd); err != nil {
		if foundation.Classify(err) == foundation.TemporaryUnavailable || ctx.Err() != nil {
			return Result{}, foundation.Wrap(unknown, "gcs.transaction.submit", err)
		}
		return Result{}, err
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		r, err := call(s, ctx, false, func(l *loop) (Result, error) {
			if cmd.Type == atomicRetryCommand {
				req, _ := decodeAtomicRetry(cmd.Value)
				if req.Execution != 0 {
					if replay, ok := l.transactions.executionRetryResult(req); ok {
						replay.ID = cmd.ID
						return replay, nil
					}
					if transient, ok := l.transient[cmd.ID]; ok && transient.matches(cmd) {
						if transient.result.Rejection != "" {
							return transient.result, nil
						}
						return Result{ID: cmd.ID, Rejection: "stale_execution"}, nil
					}
					return Result{}, nil
				}
				slot := l.transactions.atomicRetries[req.Owner.Member]
				if req.Phase == "execute" {
					switch {
					case slot.Version != 2 || slot.Runtime != req.Runtime || slot.Owner != req.Owner || slot.Number != req.Slot || slot.Closed:
						return Result{ID: cmd.ID, Rejection: "stale_retry"}, nil
					case slot.Intent != req.Intent:
						return Result{ID: cmd.ID, Rejection: "conflicting_key"}, nil
					case slot.Result != nil:
						return *slot.Result, nil
					}
				}
			}
			r, ok := l.results[cmd.ID]
			if !ok || cmd.Type == atomicRetryCommand {
				r, ok = l.transient[cmd.ID]
			}
			if !ok {
				return Result{}, nil
			}
			if !r.matches(cmd) {
				return Result{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.transaction.command", nil)
			}
			return r.result, nil
		})
		if err != nil {
			if foundation.Classify(err) == foundation.InvalidIdentity {
				return Result{}, err
			}
			return Result{}, foundation.Wrap(unknown, "gcs.transaction.wait", err)
		}
		if r.ID != "" {
			return r, nil
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return Result{}, foundation.Wrap(unknown, "gcs.transaction.wait", ctx.Err())
		case <-s.ctx.Done():
			return Result{}, foundation.Wrap(unknown, "gcs.transaction.wait", nil)
		}
	}
}

// LookupOutcome использует новый барьер на каждый вызов. Отсутствие записи
// после применения барьера относится к соответствующей позиции GCS.
func (s *Service) LookupOutcome(ctx context.Context, scope TransactionScope, key string, id protocol.TransactionID) (TransactionOutcome, bool, error) {
	if st := s.Status(); st.State == "halted" {
		return TransactionOutcome{}, false, foundation.Wrap(foundation.UnknownOutcome, "gcs.lookup.halted", foundation.Wrap(st.ErrorClass, "gcs.storage", nil))
	}
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return TransactionOutcome{}, false, foundation.Wrap(foundation.UnsupportedCapability, "gcs.lookup.storage", nil)
	}
	if !validName(scope.Database) || !validName(scope.Principal) || (key == "") == (id == "") || (key != "" && !validName(key)) {
		return TransactionOutcome{}, false, foundation.Wrap(foundation.InvalidConfiguration, "gcs.lookup.identity", nil)
	}
	if key != "" {
		id = transactionID(s.config.Cluster, TransactionKey{scope, key})
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return TransactionOutcome{}, false, err
	}
	type lookup struct {
		record      transactionRecord
		found       bool
		publication OutcomeArchivePublication
		projection  *OutcomeArchiveIndex
	}
	r, err := call(s, ctx, false, func(l *loop) (lookup, error) {
		r, ok := l.transactions.records[id]
		publication := l.transactions.archive
		if !ok || r.Key.Scope != scope || (key != "" && r.Key.Key != key) {
			return lookup{publication: publication, projection: l.transactions.projectedArchive}, nil
		}
		if !r.Released {
			r.ReceiptCount = l.transactions.receiptCount(l.membership.identity(s.config.Identity), r)
		}
		return lookup{record: r, found: true, publication: publication}, nil
	})
	if err != nil {
		return TransactionOutcome{}, false, foundation.Wrap(foundation.UnknownOutcome, "gcs.lookup.apply", err)
	}
	if !r.found && r.projection != nil {
		archived, found, err := r.projection.resolveLookup(scope, key, id)
		if err != nil {
			return TransactionOutcome{}, false, foundation.Wrap(foundation.UnknownOutcome, "gcs.lookup.archive", err)
		}
		return archived.TransactionOutcome, found, nil
	}
	// Срез публикации и RSM получен вместе после authoritative barrier.
	// Пока регистрации сохраняются, RSM подтверждает отсутствие во всей
	// истории и служит источником при недоступности локального сегмента.
	if r.publication.PublishedIndex != 0 && s.config.OutcomeArchive != nil && (!r.found || r.record.Released) {
		index, err := s.config.OutcomeArchive(ctx, r.publication.Manifest)
		if err == nil && index != nil {
			if archived, ok, readErr := index.resolveLookup(scope, key, id); readErr == nil && ok {
				if !r.found || archived.TransactionOutcome != r.record.TransactionOutcome ||
					archived.Key != r.record.Key || archived.Intent != r.record.Intent ||
					archived.Fingerprint != r.record.Fingerprint || archived.FullTransactionID != r.record.FullTransactionID {
					return TransactionOutcome{}, false, foundation.Wrap(foundation.UnknownOutcome, "gcs.lookup.archive_binding", nil)
				}
				return archived.TransactionOutcome, true, nil
			}
		}
	}
	return r.record.TransactionOutcome, r.found, nil
}

type AdmissionStatus struct {
	Pending                      []TransactionOutcome `json:",omitempty"`
	OperationalRetrySlots        int
	OperationalOutstanding       int
	OperationalResponseBytes     int
	Lifecycle                    LifecycleStatus
	CurrentReadiness             [3]Readiness
	LearnerRecovery              Readiness `json:",omitzero"`
	ActiveOutcome                TransactionOutcome
	MetadataBytes, MetadataLimit int
	Active                       protocol.TransactionID
	Sequence, RequiredWatermark  uint64
	Registered, Limit            int
}

// AdmissionFreshness читает применённое состояние для локального ожидания.
// Это подсказка перед GRANT. Допуск проверяется повторно согласованным apply.
func (s *Service) AdmissionFreshness(ctx context.Context, origin Origin, runtime uint64, abandoned GrantToken, closingLocal bool) (Readiness, error) {
	return call(s, ctx, false, func(l *loop) (Readiness, error) {
		t := l.transactions
		id := l.membership.identity(s.config.Identity)
		slot := t.atomicRetries[origin.Member]
		ready := t.readiness[origin.Member]
		if runtime == 0 || slot.Runtime != runtime || slot.Owner != origin || !validOrigin(id, origin) ||
			ready.Origin != origin || ready.EvidenceVersion == 0 || t.deliveryBlocks(origin.Member) ||
			ready.Watermark > t.floor || t.floor-ready.Watermark > 1 {
			return Readiness{}, foundation.Wrap(foundation.StaleState, "gcs.admission.freshness", nil)
		}
		if code := t.admissionRejection(id, origin); code != "" {
			if code == "admission_occupied" {
				active := t.records[t.active].Grant
				if active.Origin == origin && (closingLocal || abandoned.Index != 0 && active == abandoned) {
					code = "admission_completing"
				}
			}
			return Readiness{}, foundation.Wrap(foundation.Kind(code), "gcs.admission.freshness", nil)
		}
		return ready, nil
	})
}

// ResolveAbandonedAdmission сериализует отказ локального backend от GRANT
// с прежним Decide и не переносит право владельца через смену runtime.
func (s *Service) ResolveAbandonedAdmission(ctx context.Context, grant GrantToken, runtime uint64) (TransactionOutcome, error) {
	if runtime == 0 || grant.Index == 0 {
		return TransactionOutcome{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.admission.abandoned", nil)
	}
	return s.operationalTransactionAt(ctx, TransactionRequest{
		Operation: ResolveTransaction, ID: grant.ID, Token: grant, Origin: grant.Origin,
	}, grant.Origin, runtime)
}

func (s *Service) InspectAdmission(ctx context.Context) (AdmissionStatus, error) {
	return call(s, ctx, false, func(l *loop) (AdmissionStatus, error) {
		t := l.transactions
		limit, budget := transactionLimits(s.config.Identity)
		var lease *MaintenanceLease
		if t.maintenance != nil {
			value := *t.maintenance
			lease = &value
		}
		status := AdmissionStatus{Lifecycle: LifecycleStatus{Retirement: t.retirement, Maintenance: lease, Pins: maps.Clone(t.pins), Delivery: maps.Clone(t.delivery)}, MetadataBytes: t.historyBytes, MetadataLimit: budget, Active: t.active, Sequence: t.sequence, RequiredWatermark: t.floor, Registered: len(t.records), Limit: limit}
		status.OperationalRetrySlots = len(t.atomicRetries)
		for _, slot := range t.atomicRetries {
			if !slot.Closed {
				status.OperationalOutstanding++
			}
			if slot.Result != nil {
				data, err := json.Marshal(slot.Result)
				if err != nil {
					return AdmissionStatus{}, err
				}
				status.OperationalResponseBytes += len(data)
			}
		}
		for i, member := range l.membership.Voters {
			status.CurrentReadiness[i] = t.readiness[member]
		}
		status.LearnerRecovery = t.readiness[l.membership.Learner]
		for _, tx := range t.pending {
			if tx == "" {
				break
			}
			row := t.records[tx]
			row.ReceiptCount = t.receiptCount(l.membership.identity(s.config.Identity), row)
			status.Pending = append(status.Pending, row.TransactionOutcome)
		}
		if active, ok := t.records[t.active]; ok {
			status.ActiveOutcome = active.TransactionOutcome
			status.ActiveOutcome.ReceiptCount = t.receiptCount(l.membership.identity(s.config.Identity), active)
		}
		return status, nil
	})
}

// ProgressDetector лишь предлагает Resolve. Источник сигнала и интервалы
// принадлежат вызывающему компоненту, committed порядок определяет результат.
type ProgressDetector interface {
	Suspect(context.Context, GrantToken) bool
}

func (s *Service) ResolveSuspected(ctx context.Context, id CommandID, token GrantToken, detector ProgressDetector) (TransactionOutcome, bool, error) {
	if detector == nil || !detector.Suspect(ctx, token) {
		return TransactionOutcome{}, false, nil
	}
	out, err := s.Transact(ctx, id, TransactionRequest{Operation: ResolveTransaction, ID: token.ID, Token: token, Origin: Origin{Epoch: token.Origin.Epoch}})
	return out, true, err
}

// RecoveryDecision возвращает неизменяемый материал доверенному worker.
type RecoveryDecision struct {
	Outcome           TransactionOutcome
	Material          []byte
	Fingerprint       [32]byte
	FullTransactionID uint64
}

func (s *Service) transactionBarrier(ctx context.Context) error {
	s.metrics.Add(observability.Barriers, "", 1)
	var nonce [16]byte
	_, _ = rand.Read(nonce[:])
	id := CommandID("lookup-" + hex.EncodeToString(nonce[:]))
	tracePerformanceBarrier(s.config.Logger, id)
	_, err := s.awaitTransaction(ctx, s.txCommand(id, readBarrier, ""))
	return err
}

func (s *Service) ReadRecoveryDecision(ctx context.Context, id protocol.TransactionID) (RecoveryDecision, error) {
	return s.readRecoveryDecision(ctx, id, true)
}

// ReadRecoveryOutcome отдаёт согласованный исход без копирования MWS.
func (s *Service) ReadRecoveryOutcome(ctx context.Context, id protocol.TransactionID) (TransactionOutcome, error) {
	result, err := s.readRecoveryDecision(ctx, id, false)
	return result.Outcome, err
}

func (s *Service) readRecoveryDecision(ctx context.Context, id protocol.TransactionID, material bool) (RecoveryDecision, error) {
	if st := s.Status(); st.State == "halted" {
		return RecoveryDecision{}, foundation.Wrap(st.ErrorClass, "gcs.recovery.halted", nil)
	}
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return RecoveryDecision{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.storage", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return RecoveryDecision{}, err
	}
	return call(s, ctx, false, func(l *loop) (RecoveryDecision, error) {
		r, ok, err := l.transactions.resolveTransaction(id)
		if err != nil {
			return RecoveryDecision{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.recovery.archive", err)
		}
		if !ok || r.Decision == "" {
			return RecoveryDecision{}, foundation.Wrap(foundation.StaleState, "gcs.recovery.decision", nil)
		}
		var payload []byte
		if material && r.RetiredMaterial {
			return RecoveryDecision{}, deliveryUnavailable()
		}
		if material {
			payload = append([]byte(nil), r.Material...)
		}
		return RecoveryDecision{r.TransactionOutcome, payload, r.Fingerprint, r.FullTransactionID}, nil
	})
}

// ReadApplyDecision получает решение и реестр локального поколения с одной
// позиции согласованного состояния. Catch-up допустим до публикации Ready.
func (s *Service) ReadApplyDecision(ctx context.Context, cluster protocol.ClusterID, database string, target Origin, id protocol.TransactionID) (RecoveryDecision, error) {
	return s.readApplyDecision(ctx, cluster, database, target, id, nil, false)
}

// ReadACKDecision связывает immutable решение с текущим producer fence
// на той же согласованной позиции. Для прежних transaction IDs контракт
// проверки поколения остаётся прежним.
func (s *Service) ReadACKDecision(ctx context.Context, cluster protocol.ClusterID, database string, target Origin, id protocol.TransactionID) (RecoveryDecision, error) {
	return s.readApplyDecision(ctx, cluster, database, target, id, nil, true)
}

// ConfirmApplyReceipt проверяет точный receipt в одном committed срезе с
// реестром локального поколения. Число receipts само по себе его не подтверждает.
func (s *Service) ConfirmApplyReceipt(ctx context.Context, cluster protocol.ClusterID, database string, id protocol.TransactionID, receipt ApplyReceipt) (TransactionOutcome, error) {
	d, err := s.readApplyDecision(ctx, cluster, database, receipt.Origin, id, &receipt, false)
	return d.Outcome, err
}

func (s *Service) readApplyDecision(ctx context.Context, cluster protocol.ClusterID, database string, target Origin, id protocol.TransactionID, receipt *ApplyReceipt, forACK bool) (RecoveryDecision, error) {
	if s.config.Cluster != cluster || !validName(database) || !validName(target.Generation) ||
		!s.config.DynamicMembership && !validOrigin(s.config.Identity, target) {
		return RecoveryDecision{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.apply.target", nil)
	}
	if !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return RecoveryDecision{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.apply.storage", nil)
	}
	if st := s.Status(); st.State == "halted" {
		return RecoveryDecision{}, foundation.Wrap(st.ErrorClass, "gcs.apply.halted", nil)
	}
	runtime := s.OperationalRuntime(target)
	if err := s.dataBarrier(ctx, "apply_authority"); err != nil {
		return RecoveryDecision{}, err
	}
	read := func(l *loop) (RecoveryDecision, error) {
		r, ok := l.transactions.records[id]
		identity := l.membership.identity(s.config.Identity)
		if pin := l.transactions.certifiedPin(target.Member); pin.Certified && r.Sequence < pin.TailStart {
			return RecoveryDecision{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.apply.certified_boundary", nil)
		}
		if !recoveryOrigin(identity, target) || receipt != nil && !validOrigin(identity, target) ||
			l.transactions.readiness[target.Member].Origin != target ||
			!ok || r.Key.Scope.Database != database || r.Decision == "" {
			return RecoveryDecision{}, foundation.Wrap(foundation.StaleState, "gcs.apply.decision", nil)
		}
		if forACK && r.AtomicAllocation != 0 {
			slot := l.transactions.atomicRetries[target.Member]
			if runtime == 0 || slot.Runtime != runtime || slot.Owner != target || !validOrigin(identity, target) {
				return RecoveryDecision{}, foundation.Wrap(foundation.StaleState, "gcs.ack.runtime", nil)
			}
			if !r.ConsensusACKReady() {
				return RecoveryDecision{}, nil
			}
		}
		if receipt == nil && (r.RetiredMaterial || r.Sequence != 0 && r.Sequence <= l.transactions.deliveryFor(target, database).Through) {
			return RecoveryDecision{}, deliveryUnavailable()
		}
		out := r.TransactionOutcome
		if !out.Released {
			out.ReceiptCount = l.transactions.receiptCount(l.membership.identity(s.config.Identity), r)
		}
		if receipt != nil {
			for _, proof := range r.Receipts {
				if proof.ID != "" && proof == *receipt {
					return RecoveryDecision{Outcome: out}, nil
				}
			}
			return RecoveryDecision{}, foundation.Wrap(foundation.StaleState, "gcs.apply.receipt", nil)
		}
		return RecoveryDecision{out, append([]byte(nil), r.Material...), r.Fingerprint, r.FullTransactionID}, nil
	}
	result, err := call(s, ctx, false, read)
	if !forACK || err != nil || result.Outcome.ID != "" {
		return result, err
	}
	// Первый barrier уже применён. Дальнейшие позиции только новее:
	// ждём immutable RELEASE, сверяя origin и fence вместе с ним.
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return RecoveryDecision{}, foundation.Wrap(foundation.UnknownOutcome, "gcs.ack.release_wait", ctx.Err())
		case <-tick.C:
			result, err = call(s, ctx, false, read)
			if err != nil || result.Outcome.ID != "" {
				return result, err
			}
		}
	}
}

// ObserveAdmissionAvailability проверяет текущую применённую границу после
// предыдущего authoritative status. Не выдаёт permission и не делает barrier.
func (s *Service) ObserveAdmissionAvailability(ctx context.Context, origin Origin, runtime, floor uint64, execution bool) (string, error) {
	return call(s, ctx, false, func(l *loop) (string, error) {
		t := l.transactions
		id := l.membership.identity(s.config.Identity)
		if t.floor != floor || !validOrigin(id, origin) || t.deliveryBlocks(origin.Member) {
			return "stale_authority", nil
		}
		if runtime != 0 {
			slot := t.atomicRetries[origin.Member]
			if slot.Owner != origin || slot.Runtime != runtime {
				return "stale_runtime", nil
			}
		}
		if execution {
			if runtime == 0 || !t.executionEligible(id, origin) {
				return "execution_unavailable", nil
			}
			for _, slot := range t.executionPermissions[origin.Member] {
				if slot.Number == 0 || slot.Closed != 0 {
					return "", nil
				}
			}
			return "execution_occupied", nil
		}
		return t.admissionRejection(id, origin), nil
	})
}
