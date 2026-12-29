package gcs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/observability"
)

type loop struct {
	read                *safeRead
	scheduler           finalSchedule
	snapshotIndex       uint64
	admissionChanged    chan struct{}
	admissionBefore     admissionSignal
	finalizationChanged chan struct{}
	membership          Membership
	configHistory       []membershipEntry
	configPending       bool
	errorClass          foundation.Kind
	transportDrops      uint64
	service             *Service
	raw                 *raft.RawNode
	storage             Storage
	transport           Transport
	pending             map[CommandID]Command
	results             map[CommandID]record
	transactions        *transactionState
	transient           map[CommandID]record
	transientOrder      []CommandID
	queue               []applyJob
	appendJobs          chan appendJob
	inflight            int
	installing          bool
	initialCommit       uint64
	applied             uint64
	lastApply           time.Duration
	transportState      string
}

type appliedBatch struct {
	removedArchiveCommands []CommandID
	membership             Membership
	configHistory          []membershipEntry
	changes                []*pb.Entry
	message                *pb.Message
	snapshot               *machine
	responses              []*pb.Message
	index                  uint64
	records                []record
	transactions           *transactionState
	duration               time.Duration
	err                    error
}

const appendLimit = 4

type applyJob struct {
	message   *pb.Message
	snapshot  *machine
	responses []*pb.Message
}

type compactJob struct {
	stateFormat    uint32
	membership     Membership
	snapshot       *pb.Snapshot
	stateProof     *AppliedArchiveSnapshot
	state          *transactionState
	firstState     bool
	anchorRoot     string
	delta          ArchiveDeltaAgreement
	projection     *OutcomeArchiveIndex
	retiredArchive OutcomeArchiveManifest
	archive        OutcomeArchivePublication
	index, term    uint64
	records        map[CommandID]record
	configuration  []membershipEntry
	done           chan error
}

type appendJob struct {
	batch    Batch
	messages []*pb.Message
	compact  *compactJob
}

type savedBatch struct {
	job      appendJob
	snapshot *machine
	err      error
}

func cloneRecords(input map[CommandID]record) map[CommandID]record {
	copy := make(map[CommandID]record, len(input))
	for id, r := range input {
		copy[id] = r
	}
	return copy
}

func (l *loop) run(initial *machine, beforeApply func(context.Context)) {
	s := l.service
	jobs := make(chan applyJob)
	completed := make(chan appliedBatch)
	saved := make(chan savedBatch)
	applyDone := make(chan struct{})
	appendDone := make(chan struct{})
	go func() {
		defer close(applyDone)
		var logger *slog.Logger
		if s.config.ExecutionTrial && s.config.Logger != nil {
			logger = s.config.Logger.With("voter", s.config.Member)
		}
		applyWorker(s.ctx, initial, beforeApply, jobs, completed, logger)
	}()
	go func() {
		defer close(appendDone)
		l.appendWorker(saved)
	}()
	defer func() {
		s.cancel()
		if l.admissionChanged != nil {
			close(l.admissionChanged)
		}
		if l.finalizationChanged != nil {
			close(l.finalizationChanged)
		}
		<-applyDone
		<-appendDone
		close(s.done)
	}()
	for s.ctx.Err() == nil {
		l.ready()
		l.publish("running")
		var send chan<- applyJob
		var next applyJob
		if len(l.queue) != 0 {
			send, next = jobs, l.queue[0]
		}
		var err error
		select {
		case <-s.ctx.Done():
		case req := <-s.inbox:
			req(l)
		case send <- next:
			l.queue[0] = applyJob{}
			l.queue = l.queue[1:]
		case result := <-completed:
			err = l.finishApply(result)
		case result := <-saved:
			err = l.finishSave(result)
		}
		if err != nil {
			if s.ctx.Err() != nil && errors.Is(err, s.ctx.Err()) {
				break
			}
			l.fail(err)
			return
		}
	}
	l.publish("stopped")
}

func (l *loop) submitAppend(job appendJob) {
	l.inflight++
	l.appendJobs <- job
}

func (l *loop) appendWorker(completed chan<- savedBatch) {
	ctx := l.service.ctx
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-l.appendJobs:
			if ctx.Err() != nil {
				return
			}
			result := savedBatch{job: job}
			if job.compact != nil && job.compact.state != nil {
				result.err = l.compactState(ctx, job.compact)
			} else if job.compact != nil {
				current, err := l.storage.Snapshot()
				if err == nil && isStateSnapshot(current) {
					err = foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_already_active", nil)
				}
				if err != nil {
					result.err = err
					select {
					case completed <- result:
					case <-ctx.Done():
						return
					}
					if foundation.Classify(err) != foundation.UnsupportedCapability {
						return
					}
					continue
				}
				var snapshot *pb.Snapshot
				var material []byte
				if job.compact.archive.PublishedIndex != 0 && l.service.config.SnapshotArchive != nil {
					// При недоступной зависимости сохраняется прежний путь v4.
					var loadErr error
					material, loadErr = l.service.config.SnapshotArchive(job.compact.archive)
					if loadErr != nil {
						material = nil
					}
				}
				incremental := job.compact.retiredArchive.Version == 2
				appliedCompactor, supportsApplied := l.storage.(appliedArchiveCompactor)
				if incremental && len(material) == 0 {
					err = foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.anchor_missing", nil)
				} else if len(material) != 0 && job.compact.projection != nil &&
					(incremental || job.compact.retiredArchive == job.compact.archive.Manifest) {
					snapshot, err = compactArchiveProjection(l.service.config.Identity, job.compact)
					if err == nil && job.compact.delta.AgreedIndex != 0 {
						dependency := deltaSnapshotPublication(job.compact.delta)
						if incremental && supportsApplied {
							snapshot, err = bindSnapshotDelta(snapshot, job.compact.delta, true, job.compact.anchorRoot)
						} else if _, loadErr := l.service.config.SnapshotArchive(dependency); loadErr == nil {
							snapshot, err = bindSnapshotDelta(snapshot, job.compact.delta, incremental, job.compact.anchorRoot)
						} else if incremental {
							err = foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.delta_missing", loadErr)
						}
					}
				} else {
					if job.compact.projection != nil {
						err = mergeArchiveCommands(job.compact.records, job.compact.projection)
					}
					if err == nil {
						snapshot, err = snapshotForConfiguration(l.service.config.Identity, job.compact.index, job.compact.term, job.compact.records, job.compact.configuration)
					}
					if err == nil && len(material) != 0 {
						snapshot, err = projectArchiveSnapshot(l.service.config.Identity, snapshot, material)
					}
				}
				if err == nil {
					if incremental && supportsApplied {
						proof, proofErr := certifyAppliedArchiveCompaction(l.service.config.Identity, snapshot, job.compact, material, l.service.config.SnapshotArchive)
						if proofErr == nil {
							proofErr = appliedCompactor.CompactAppliedArchive(ctx, snapshot, proof)
						}
						err = proofErr
					} else {
						err = l.storage.(PersistentStorage).Compact(ctx, snapshot)
					}
				}
				result.err = err
			} else {
				if !raft.IsEmptySnap(job.batch.Snapshot) {
					result.snapshot, result.err = restoreRuntimeWithArchive(l.service.config.Identity, job.batch.Snapshot, l.service.config.SnapshotArchive, l.service.config.InstallActiveArchive, l.service.config.SnapshotInstallObserver)
					if result.err == nil && l.service.config.SnapshotInstallObserver != nil {
						l.service.config.SnapshotInstallObserver("snapshot.validated")
					}
				}
				if result.err == nil && (!raft.IsEmptySnap(job.batch.Snapshot) ||
					!raft.IsEmptyHardState(job.batch.HardState) || len(job.batch.Entries) != 0) {
					if performanceTrace && l.service.config.Logger != nil {
						started := time.Now()
						result.err = l.storage.Save(ctx, job.batch)
						l.service.config.Logger.Info("p12_raft_storage_save", "entries", len(job.batch.Entries),
							"must_sync", job.batch.MustSync, "elapsed_ns", time.Since(started).Nanoseconds(),
							"success", result.err == nil)
					} else {
						result.err = l.storage.Save(ctx, job.batch)
					}
					if result.err == nil && result.snapshot != nil && l.service.config.SnapshotInstallObserver != nil {
						l.service.config.SnapshotInstallObserver("snapshot.persisted")
					}
				}
			}
			select {
			case completed <- result:
			case <-ctx.Done():
				return
			}
			if result.err != nil && foundation.Classify(result.err) != foundation.UnsupportedCapability {
				return
			}
		}
	}
}

func (l *loop) fail(err error) {
	l.errorClass = foundation.Classify(err)
	l.publish("halted")
	l.critical(err)
}

func (l *loop) publish(state string) {
	l.finishRead(state == "running")
	s := l.service
	raw := l.raw.BasicStatus()
	old := s.status.Load()
	if old != nil && (old.Term != raw.GetTerm() || raw.RaftState != raft.StateLeader) {
		clear(l.pending)
		l.configPending = false
	}
	storage := "fixture"
	if s.config.StorageTrial {
		storage = l.storage.(PersistentStorage).PersistentCandidate()
	}
	if state == "halted" {
		storage = "quarantined"
	}
	status := &Status{
		Epoch: l.membership.Epoch, ErrorClass: l.errorClass, TransportDrops: l.transportDrops, Member: s.config.Member, Term: raw.GetTerm(), Leader: protocol.MemberID(raw.Lead),
		Role: raw.RaftState.String(), Committed: raw.GetCommit(), Applied: l.applied,
		Pending: len(l.pending), PendingAppend: l.inflight, PendingApply: len(l.queue), State: state, Storage: storage, Transport: l.transportState,
		LastApply: l.lastApply, Protocol: s.config.Version, Caps: Capabilities{ServiceCommands: state == "running", Durable: s.config.StorageTrial && state == "running", Snapshots: s.config.StorageTrial && state == "running"},
	}
	s.status.Store(status)
	if old != nil && !s.config.VariantBTrial && l.finalizationChanged != nil && (old.Term != status.Term || old.Leader != status.Leader) {
		close(l.finalizationChanged)
		l.finalizationChanged = nil
	}
	if len(l.scheduler.wait) > 0 || l.scheduler.selected.Allocation != 0 {
		l.scheduleFinalizers(status, time.Now())
	}
	l.observe(status)
}

func (l *loop) ready() {
	for l.service.ctx.Err() == nil && l.inflight < appendLimit && !l.installing && l.raw.HasReady() {
		rd := l.raw.Ready()
		for _, rs := range rd.ReadStates {
			if p := l.read; p != nil && string(rs.RequestCtx) == string(p.nonce[:]) {
				p.index = rs.Index
			}
		}
		l.installing = !raft.IsEmptySnap(rd.Snapshot)
		job := appendJob{batch: Batch{
			HardState: rd.HardState, Entries: rd.Entries, Snapshot: rd.Snapshot,
			MustSync: rd.MustSync || !raft.IsEmptyHardState(rd.HardState) || l.installing,
		}}
		for _, m := range rd.Messages {
			if m.GetType() == pb.MsgStorageAppend && len(m.GetResponses()) > 0 {
				job.batch.MustSync = true
			}
			// Heartbeat без локального подтверждения не зависит от Save.
			if l.service.config.StorageTrial && (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgHeartbeatResp) {
				l.send(m)
				continue
			}
			job.messages = append(job.messages, m)
		}
		needsSave := l.installing || !raft.IsEmptyHardState(rd.HardState) || len(rd.Entries) != 0
		if needsSave || len(job.messages) != 0 {
			l.submitAppend(job)
		}
	}
}

func (l *loop) finishSave(result savedBatch) error {
	l.inflight--
	if result.job.compact != nil {
		if result.err == nil {
			l.snapshotIndex = result.job.compact.index
		}
		result.job.compact.done <- result.err
		if result.err == nil || foundation.Classify(result.err) == foundation.UnsupportedCapability {
			return nil
		}
	}
	if result.err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.ready.save", result.err)
	}
	return l.deliverSaved(result)
}

func (l *loop) deliverSaved(result savedBatch) error {
	var responses []*pb.Message
	var jobs []applyJob
	for _, m := range result.job.messages {
		switch m.GetType() {
		case pb.MsgStorageAppend:
			if result.snapshot != nil {
				responses = append(responses, m.GetResponses()...)
			} else if err := l.respond(m.GetResponses()); err != nil {
				return err
			}
		case pb.MsgStorageApply:
			if performanceTrace && l.service.config.Logger != nil {
				for _, entry := range m.GetEntries() {
					l.service.config.Logger.Info("p12_commit_delivery", "index", entry.GetIndex())
				}
			}
			jobs = append(jobs, applyJob{message: m})
		default:
			if result.snapshot != nil {
				responses = append(responses, m)
			} else {
				l.send(m)
			}
		}
	}
	if result.snapshot != nil {
		l.queue = append(l.queue, applyJob{snapshot: result.snapshot, responses: responses})
	}
	l.queue = append(l.queue, jobs...)
	return nil
}

func (l *loop) respond(messages []*pb.Message) error {
	for _, m := range messages {
		if m.GetTo() == uint64(l.service.config.Member) {
			if err := l.raw.Step(m); err != nil {
				return foundation.Wrap(foundation.Internal, "gcs.raft.local_ack", err)
			}
		} else {
			l.send(m)
		}
	}
	return nil
}

func (l *loop) send(message *pb.Message) {
	id := l.service.config.Identity
	to := protocol.MemberID(message.GetTo())
	limit := MaxMessageBytes
	if message.GetType() == pb.MsgSnap {
		limit = MaxSnapshotBytes + 1024
	}
	allowed := member(id, to)
	if id.DynamicMembership {
		joining := l.applied == 0 && !member(id, id.Member)
		joinReply := message.GetType() == pb.MsgAppResp && message.GetReject() || message.GetType() == pb.MsgHeartbeatResp
		allowed = l.membership.has(to) || joining && joinReply
	}
	if !allowed || proto.Size(message) > limit {
		if logger := l.service.config.Logger; logger != nil {
			reason := "frame_size"
			if !allowed {
				reason = "membership"
			}
			logger.Debug("raft_transport_drop", "member", id.Member, "peer", to,
				"type", message.GetType().String(), "reason", reason)
		}
		if message.GetType() == pb.MsgSnap {
			l.raw.ReportSnapshot(uint64(to), raft.SnapshotFailure)
		}
		l.transportDrops++
		l.transportState = "rejected"
		return
	}
	peer := Peer{Cluster: id.Cluster, Member: to, Epoch: id.Epoch, Version: id.Version}
	if l.service.metrics != nil {
		l.service.metrics.Add(observability.TransportFrames, frameKind(message), 1)
	}
	if err := l.transport.TrySend(l.service.ctx, peer, proto.CloneOf(message)); err != nil {
		l.service.metrics.Add(observability.TransportDrops, "", 1)
		if message.GetType() == pb.MsgSnap {
			l.raw.ReportSnapshot(uint64(to), raft.SnapshotFailure)
		}
		l.transportDrops++
		l.transportState = "unavailable"
		return
	}
	l.transportState = "queued"
}

func applyWorker(ctx context.Context, m *machine, before func(context.Context), jobs <-chan applyJob, completed chan<- appliedBatch, logger *slog.Logger) {
	metrics := observability.FromContext(ctx)
	var timing slotTiming
	var domains [executionDomains]domainTiming
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			start := time.Now()
			priorRetirement := m.transactions.retirement.Index
			result := appliedBatch{message: job.message}
			if job.snapshot != nil {
				timing = slotTiming{}
				domains = [executionDomains]domainTiming{}
				m = job.snapshot
				result.snapshot = &machine{applied: m.applied, records: cloneRecords(m.records)}
				result.responses = job.responses
			}
			if before != nil {
				before(ctx)
			}
			for _, entry := range job.message.GetEntries() {
				if ctx.Err() != nil {
					return
				}
				priorWindow := m.transactions.readyPublication
				priorActive := m.transactions.active
				priorFrontier, priorRelease := m.transactions.sequence, m.transactions.floor
				priorGrant := m.transactions.records[priorActive].Grant.Index
				priorArchive := m.transactions.activeArchive.Manifest.Through
				var priorSlots [executionDomains]executionSlot
				var priorManaged, priorReady bool
				if metrics != nil {
					priorReady = appliedReady(m)
					priorSlots = m.transactions.executionPermissions[m.identity.Member]
					priorManaged = m.transactions.maintenance != nil && m.transactions.maintenance.RestartClose
				}
				m.metrics = metrics
				r, err := m.apply(entry)
				if err != nil {
					result.err = err
					break
				}
				if metrics != nil {
					if next := appliedReady(m); next != priorReady {
						label := "behind"
						if next {
							label = "ready"
						}
						metrics.Add(observability.ReadinessTransitions, label, 1)
					}
					if current := m.transactions.active; current != "" && current != priorActive && m.transactions.records[current].Grant.Index == entry.GetIndex() {
						metrics.Add(observability.AppliedGrants, "", 1)
					}
					timing.observe(metrics, m.transactions, priorGrant, priorRelease, m.membership.identity(m.identity))
					if slots := m.transactions.executionPermissions[m.identity.Member]; slots != priorSlots || priorRelease < m.transactions.floor {
						var released uint64
						if priorRelease < m.transactions.floor && !m.transactions.variantB {
							row := m.transactions.records[priorActive]
							if row.Released && row.Grant.Origin.Member == m.identity.Member {
								released = row.SplitFloor.CaptureGrant
							}
						}
						for i, slot := range slots {
							domains[i].observe(metrics, priorSlots[i], slot, released)
							if released != 0 && released == slot.Number {
								metrics.CompletionReleased(i, released)
							}
							if slot.Closed != 0 && priorSlots[i].Closed == 0 {
								metrics.CompletionClosed(i, slot.Number)
							}
							if slot.Number != 0 && slot.Revoked == entry.GetIndex() && priorSlots[i].Revoked != slot.Revoked {
								metrics.Add(observability.ExecutionRevocations, "", 1)
							}
						}
					}
					if !priorManaged && m.transactions.maintenance != nil && m.transactions.maintenance.RestartClose {
						metrics.Add(observability.ManagedRecovery, "", 1)
					}
					if m.transactions.floor > priorRelease {
						metrics.Add(observability.Releases, "", m.transactions.floor-priorRelease)
					}
					if m.transactions.activeArchive.Manifest.Through > priorArchive {
						metrics.Add(observability.RetentionCycles, "", 1)
					}
					if m.transactions.sequence > priorFrontier && r != nil && r.result.Transaction != nil {
						out := r.result.Transaction
						decision := "other"
						if out.Decision == Commit {
							decision = "commit"
						} else if out.Decision == Abort {
							decision = "abort"
							if out.Reason == "CERTIFICATION" {
								decision = "certification_abort"
							}
						}
						metrics.Add(observability.AppliedDecisions, decision, 1)
					}
				}
				if logger != nil {
					w := m.transactions.readyPublication
					if w != priorWindow {
						logger.Info("ready_publication_transition", "index", entry.GetIndex(), "opened", w.Index,
							"member", w.Owner.Member, "floor", w.Floor, "closed", w.Closed)
					}
					if m.transactions.variantB && (priorFrontier != m.transactions.sequence || priorRelease != m.transactions.floor) {
						logger.Info("pending_positions_applied", "index", entry.GetIndex(), "frontier", m.transactions.sequence,
							"release", m.transactions.floor, "pending", m.transactions.pending)
					}
					if current := m.transactions.active; priorActive != current {
						grant := m.transactions.records[current].Grant.Index
						logger.Info("execution_finalization_transition", "index", entry.GetIndex(),
							"old_grant", priorGrant, "grant", grant, "release", m.transactions.floor)
					}
				}
				observeP123Applied(logger, m.transactions, entry.GetIndex(), r)
				if r != nil {
					if metrics != nil {
						metrics.Add(observability.AppliedKinds, consensusKind(r.command), 1)
					}
					if performanceTrace && logger != nil && !m.transactions.variantB && priorActive != "" {
						kind := consensusKind(r.command)
						if kind == "receipt" || kind == "decision" || kind == "release" {
							row := m.transactions.records[priorActive]
							logger.Info("completion_applied", "index", entry.GetIndex(), "operation", kind, "sequence", row.Sequence, "count", m.transactions.receiptCount(m.membership.identity(m.identity), row), "released", row.Released)
						}
					}
					tracePerformanceCommand(logger, "applied", r.command, entry.GetIndex(), len(entry.GetData()), r.result.Rejection)
					result.records = append(result.records, *r)
				}
				if entry.GetType() != pb.EntryNormal {
					result.changes = append(result.changes, entry)
				}
			}
			if priorRetirement != m.transactions.retirement.Index {
				for _, retained := range m.records {
					if retained.summary != nil {
						result.records = append(result.records, retained)
					}
				}
			}
			result.records = append(result.records, m.updatedAtomicRecords...)
			m.updatedAtomicRecords = nil
			result.removedArchiveCommands = m.removedArchiveCommands
			m.removedArchiveCommands = nil
			result.index, result.duration = m.applied, time.Since(start)
			result.transactions = m.transactions.clone()
			result.membership = m.membership
			result.configHistory = slices.Clone(m.configHistory)
			select {
			case completed <- result:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (l *loop) finishApply(result appliedBatch) error {
	if result.err != nil {
		return foundation.Wrap(foundation.IntegrityViolation, "gcs.apply", result.err)
	}
	if result.index <= l.applied {
		return foundation.Wrap(foundation.Internal, "gcs.apply.position", fmt.Errorf("индекс %d", result.index))
	}
	var before finalizationSignal
	if l.finalizationChanged != nil {
		before = l.finalizationSignal()
	}
	for _, entry := range result.changes {
		cc, q, err := DecodeConfigurationEntry(l.service.config.Identity, entry)
		if err != nil {
			return err
		}
		next, err := l.membership.next(q, entry.GetIndex())
		if err != nil {
			return err
		}
		if err := l.raw.ApplyConfChange(cc).Equivalent(next.conf()); err != nil {
			return foundation.Wrap(foundation.IntegrityViolation, "gcs.membership.conf_state", err)
		}
		l.membership, l.configPending = next, false
	}
	l.membership, l.configHistory = result.membership, result.configHistory
	if result.snapshot != nil {
		l.snapshotIndex = result.snapshot.applied
		if err := l.respond(result.responses); err != nil {
			return err
		}
		l.results = result.snapshot.records
		clear(l.transient)
		l.transientOrder = nil
		l.installing = false
		for id := range l.results {
			delete(l.pending, id)
		}
	}
	if err := l.respond(result.message.GetResponses()); err != nil {
		return err
	}
	for _, r := range result.records {
		if tx := r.result.Transaction; tx != nil && !r.archiveReplay && tx.Grant.Index > l.scheduler.lastIndex && tx.Grant.Index == r.result.Index && tx.SplitFloor.Execution.Allocation != 0 {
			if l.scheduler.last == tx.Grant.Origin.Member && l.service.config.Member == tx.Grant.Origin.Member {
				l.service.metrics.Add(observability.FinalizeEvents, "repeated", 1)
			}
			l.scheduler.lastIndex = tx.Grant.Index
			l.scheduler.last = tx.Grant.Origin.Member
			l.scheduler.selected = ExecutionToken{}
		}
		if r.archiveReplay && l.service.config.Logger != nil {
			l.service.config.Logger.Info("archive_command_replayed", "command", r.result.ID, "original_index", r.result.Index, "applied", result.index)
		}
		if r.transient {
			if isOperationalRetry(r.command.Type) {
				req, _ := decodeAtomicRetry(r.command.Value)
				if req.Phase == "execute" && r.result.Transaction != nil {
					delete(l.pending, r.result.ID)
					continue
				}
			}
			if _, exists := l.transient[r.result.ID]; !exists {
				if len(l.transientOrder) == maxPending {
					delete(l.transient, l.transientOrder[0])
					l.transientOrder = l.transientOrder[1:]
				}
				l.transientOrder = append(l.transientOrder, r.result.ID)
			}
			l.transient[r.result.ID] = r
		} else {
			l.results[r.result.ID] = r
		}
		delete(l.pending, r.result.ID)
	}
	for _, id := range result.removedArchiveCommands {
		delete(l.results, id)
	}
	l.applied, l.lastApply = result.index, result.duration
	sequence, floor := l.transactions.sequence, l.transactions.floor
	l.transactions = result.transactions
	l.service.config.wakeCompletion(sequence, floor, l.transactions.sequence, l.transactions.floor)
	l.publishFinalizationChange(before, result.snapshot != nil)
	l.publishAdmissionChange(result.snapshot != nil)

	return nil
}

func frameKind(m *pb.Message) string {
	switch m.GetType() {
	case pb.MsgHeartbeat:
		return "heartbeat"
	case pb.MsgHeartbeatResp:
		return "heartbeat_response"
	case pb.MsgApp:
		if len(m.GetEntries()) == 0 {
			return "empty_append"
		}
		return "append"
	case pb.MsgAppResp:
		return "append_response"
	case pb.MsgProp:
		return "proposal"
	case pb.MsgSnap:
		return "snapshot"
	default:
		return "other"
	}
}
