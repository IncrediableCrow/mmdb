package gcs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/protocol/manifest"
	"mmdb/src/foundation"
	"mmdb/src/observability"
)

const maxPending = 128

type Receipt struct{ ID CommandID }

type Service struct {
	atomicRuntime     atomic.Uint64
	atomicOwner       atomic.Pointer[Origin]
	atomicAck         atomic.Pointer[atomicRetryRequest]
	atomicGate        chan struct{}
	atomicPending     *operationalAttempt
	config            Config
	ctx               context.Context
	cancel            context.CancelFunc
	done              chan struct{}
	inbox             chan func(*loop)
	status            atomic.Pointer[Status]
	observation       atomic.Pointer[Observation]
	metrics           *observability.Recorder
	archiveReplayBusy atomic.Bool
}

func Start(ctx context.Context, config Config, storage Storage, transport Transport) (*Service, error) {
	return start(ctx, config, storage, transport, nil)
}

func start(ctx context.Context, config Config, storage Storage, transport Transport, beforeApply func(context.Context)) (*Service, error) {
	if config.Fixture == config.StorageTrial {
		return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.start.durable", nil)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if config.Version != manifest.ProtocolVersion() {
		return nil, foundation.Wrap(foundation.IncompatibleVersion, "gcs.start.version", nil)
	}
	if storage == nil || transport == nil || strings.TrimSpace(string(config.Cluster)) == "" ||
		len(config.Cluster) > 128 || config.Epoch == 0 || config.Voters[0] == 0 ||
		config.Voters[0] >= config.Voters[1] || config.Voters[1] >= config.Voters[2] ||
		(!config.DynamicMembership && !member(config.Identity, config.Member)) || config.Member == 0 ||
		uint64(config.Member) >= raft.LocalApplyThread || uint64(config.Voters[2]) >= raft.LocalApplyThread ||
		config.DynamicMembership && (!config.StorageTrial || !config.DevelopmentCapacity) {
		return nil, foundation.Wrap(foundation.InvalidConfiguration, "gcs.start.config", nil)
	}
	if config.StorageTrial {
		candidate, ok := storage.(PersistentStorage)
		if !ok || candidate.PersistentCandidate() == "" {
			return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.start.candidate", nil)
		}
	}
	if err := prepareStorage(ctx, config, storage); err != nil {
		return nil, err
	}
	snap, err := storage.Snapshot()
	if err != nil {
		return nil, err
	}
	initial, err := restoreRuntimeWithArchive(config.Identity, snap, config.SnapshotArchive, config.InstallActiveArchive, config.SnapshotInstallObserver)
	if err != nil {
		return nil, foundation.Wrap(foundation.IntegrityViolation, "gcs.start.snapshot", err)
	}
	raw, err := raft.NewRawNode(&raft.Config{
		ID: uint64(config.Member), Storage: storage, Applied: initial.applied, HeartbeatTick: 1, ElectionTick: 10,
		AsyncStorageWrites: true, CheckQuorum: true, PreVote: true,
		MaxSizePerMsg: 16 << 10, MaxCommittedSizePerReady: 32 << 10,
		MaxUncommittedEntriesSize: 128 << 10, MaxInflightMsgs: 8,
	})
	if err != nil {
		return nil, foundation.Wrap(foundation.StorageFailure, "gcs.start.raft", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	s := &Service{metrics: observability.FromContext(ctx), config: config, ctx: runCtx, cancel: cancel, done: make(chan struct{}), inbox: make(chan func(*loop), 64), atomicGate: make(chan struct{}, 1)}
	l := &loop{service: s, raw: raw, storage: storage, transport: transport, membership: initial.membership, configHistory: initial.configHistory,
		applied: initial.applied, results: cloneRecords(initial.records), transactions: initial.transactions.clone(), transient: make(map[CommandID]record), appendJobs: make(chan appendJob, appendLimit), pending: make(map[CommandID]Command),
		snapshotIndex: snap.GetMetadata().GetIndex(), initialCommit: raw.BasicStatus().GetCommit(), transportState: "idle"}
	l.publish("running")
	go l.run(initial, beforeApply)
	return s, nil
}

func prepareStorage(ctx context.Context, config Config, storage Storage) error {
	stored, err := storage.Identity()
	if err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.storage.identity", err)
	}
	hard, conf, err := storage.InitialState()
	if err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.storage.initial", err)
	}
	first, err := storage.FirstIndex()
	if err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.storage.first", err)
	}
	last, err := storage.LastIndex()
	if err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.storage.last", err)
	}
	snapshot, err := storage.Snapshot()
	if err != nil {
		return foundation.Wrap(foundation.StorageFailure, "gcs.storage.snapshot", err)
	}
	base := snapshot.GetMetadata().GetIndex()
	if (!config.StorageTrial && base != 0) || first != base+1 || hard.GetCommit() < base {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.storage.snapshot", nil)
	}
	if config.Bootstrap {
		if stored != (Identity{}) || last != 0 || !raft.IsEmptyHardState(hard) || len(conf.GetVoters()) != 0 ||
			len(conf.GetVotersOutgoing()) != 0 || len(conf.GetLearners()) != 0 ||
			len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() {
			return foundation.Wrap(foundation.InvalidIdentity, "gcs.storage.bootstrap", nil)
		}
		if err := storage.Initialize(ctx, config.Identity); err != nil {
			return foundation.Wrap(foundation.StorageFailure, "gcs.storage.bootstrap", err)
		}
		// Сверяем опубликованную конфигурацию перед созданием RawNode.
		config.Bootstrap = false
		return prepareStorage(ctx, config, storage)
	}
	if stored != config.Identity {
		return foundation.Wrap(foundation.InvalidIdentity, "gcs.storage.restart", nil)
	}
	voters := []uint64{uint64(config.Voters[0]), uint64(config.Voters[1]), uint64(config.Voters[2])}
	if !config.DynamicMembership && (!slices.Equal(conf.GetVoters(), voters) || len(conf.GetVotersOutgoing()) != 0 ||
		len(conf.GetLearners()) != 0 || len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() ||
		hard.GetVote() != 0 && !member(config.Identity, protocol.MemberID(hard.GetVote()))) ||
		hard.GetCommit() > last ||
		(last > 0 || hard.GetVote() != 0) && hard.GetTerm() == 0 {
		return foundation.Wrap(foundation.IntegrityViolation, "gcs.storage.restart", nil)
	}
	if last > 0 {
		tailTerm, err := storage.Term(last)
		if err != nil || tailTerm == 0 || tailTerm > hard.GetTerm() {
			return foundation.Wrap(foundation.IntegrityViolation, "gcs.storage.tail", err)
		}
	}
	return nil
}

func (s *Service) Status() Status { return *s.status.Load() }

func (s *Service) Shutdown(ctx context.Context) error {
	s.cancel()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func call[T any](s *Service, ctx context.Context, unknown bool, fn func(*loop) (T, error)) (T, error) {
	type response struct {
		value T
		err   error
	}
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if s.ctx.Err() != nil {
		return zero, unavailable()
	}
	ch := make(chan response, 1)
	select {
	case s.inbox <- func(l *loop) {
		if err := ctx.Err(); err != nil {
			ch <- response{zero, err}
			return
		}
		value, err := fn(l)
		ch <- response{value, err}
	}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.ctx.Done():
		return zero, unavailable()
	default:
		return zero, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.inbox.full", nil)
	}
	select {
	case result := <-ch:
		return result.value, result.err
	case <-ctx.Done():
		if unknown {
			return zero, foundation.Wrap(foundation.UnknownCommandOutcome, "gcs.submit", ctx.Err())
		}
		return zero, ctx.Err()
	case <-s.ctx.Done():
		if unknown {
			return zero, foundation.Wrap(foundation.UnknownCommandOutcome, "gcs.submit", s.ctx.Err())
		}
		return zero, unavailable()
	}
}

func unavailable() error {
	return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.unavailable", nil)
}

// Tick вызывается внешним планировщиком. Интервал является частью конфигурации стенда.
func (s *Service) Tick(ctx context.Context) error {
	_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
		if !s.config.DynamicMembership || l.applied >= l.initialCommit && l.membership.has(s.config.Member) {
			l.raw.Tick()
			// Продвигаем логический бюджет окна штатным пустым
			// Raft entry, когда других proposals нет. У окна нет
			// локального таймера, который меняет agreed authority.
			status := l.raw.BasicStatus()
			if s.config.ExecutionTrial && status.RaftState == raft.StateLeader &&
				status.GetCommit() == l.applied &&
				l.transactions.readyPublicationActive(l.membership.identity(s.config.Identity), l.applied) {
				last, err := l.storage.LastIndex()
				if err != nil {
					return struct{}{}, err
				}
				if last == l.applied {
					_ = l.raw.Propose(nil)
				}
			}
		}
		return struct{}{}, nil
	})
	return err
}

// Submit возвращает receipt локальной попытки. Результат проверяется отдельно.
func (s *Service) Submit(ctx context.Context, command Command) (Receipt, error) {
	if command.Type != RecordProbe || strings.HasPrefix(string(command.ID), "lookup-") {
		return Receipt{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.submit", nil)
	}
	return s.submit(ctx, command)
}

func (s *Service) submit(ctx context.Context, command Command) (_ Receipt, result error) {
	if s.metrics != nil {
		start := time.Now()
		defer func() {
			s.metrics.Observe("raft_submit", time.Since(start))
			if result != nil {
				s.metrics.Add(observability.ProposalFailures, "", 1)
			}
		}()
	}
	command.Required = slices.Clone(command.Required)
	return call(s, ctx, true, func(l *loop) (Receipt, error) {
		raw := l.raw.BasicStatus()
		forward := s.config.ForwardTransactions && raw.RaftState == raft.StateFollower &&
			raw.Lead != 0 && command.Type != RecordProbe
		if (raw.RaftState != raft.StateLeader && !forward) || l.applied < l.initialCommit {
			return Receipt{}, unavailable()
		}
		if s.config.DynamicMembership && (l.configPending || !l.membership.has(s.config.Member) ||
			command.Envelope.Epoch != l.membership.Epoch ||
			(command.Type == transactionCommand || isOperationalRetry(command.Type)) && l.membership.Epoch != s.config.Epoch && l.membership.Operation.Authorization == 0) {
			return Receipt{}, foundation.Wrap(foundation.StaleState, "gcs.membership.data_plane", nil)
		}
		if s.config.DynamicMembership && !forward {
			term, err := l.storage.Term(l.applied)
			if err != nil || term != raw.GetTerm() {
				return Receipt{}, unavailable()
			}
		}
		data, err := encode(l.membership.identity(s.config.Identity), command)
		if err != nil {
			return Receipt{}, err
		}
		if old, ok := l.results[command.ID]; ok && command.Type != RecordProbe && command.Type != atomicRetryCommand {
			if !old.matches(command) {
				return Receipt{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.command.conflict", nil)
			}
			return Receipt{command.ID}, nil
		}
		if old, ok := l.pending[command.ID]; ok {
			if !same(old, command) {
				return Receipt{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.pending.conflict", nil)
			}
			return Receipt{command.ID}, nil
		}
		if len(l.pending) >= maxPending {
			return Receipt{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.pending.full", nil)
		}
		if err := l.raw.Propose(data); err != nil {
			return Receipt{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.propose", err)
		}
		if s.metrics != nil {
			route := "local"
			if forward {
				route = "forwarded"
			}
			s.metrics.Add(observability.Proposals, route, 1)
			s.metrics.Add(observability.ProposalKinds, consensusKind(command), 1)
		}
		if pid, ok := ctx.Value(executionTraceKey{}).(int); ok && s.config.Logger != nil {
			if d, bounded := ctx.Deadline(); bounded {
				s.config.Logger.Info("execution_proposed", "pid", pid, "id", command.ID, "remaining_us", time.Until(d).Microseconds(), "forwarded", forward, "term", raw.GetTerm())
			}
		}
		if !forward {
			l.traceFinalizeArrival(command)
		}
		tracePerformanceCommand(s.config.Logger, "proposed", command, 0, len(data), "")
		l.pending[command.ID] = command
		return Receipt{command.ID}, nil
	})
}

// Observe возвращает локальное наблюдение уже применённого результата.
func (s *Service) Observe(ctx context.Context, command Command) (Result, error) {
	command.Required = slices.Clone(command.Required)
	if command.Type != RecordProbe {
		return Result{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.observe", nil)
	}
	if err := validate(s.config.Identity, command); err != nil {
		return Result{}, err
	}
	return call(s, ctx, false, func(l *loop) (Result, error) {
		r, found := l.results[command.ID]
		if !found {
			return Result{}, foundation.Wrap(foundation.UnknownCommandOutcome, "gcs.observe", nil)
		}
		if !r.matches(command) {
			return Result{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.observe.conflict", nil)
		}
		return r.result, nil
	})
}

func (s *Service) Receive(ctx context.Context, peer Peer, message *pb.Message) error {
	cfg := s.config
	if peer.Version != cfg.Version {
		return foundation.Wrap(foundation.IncompatibleVersion, "gcs.peer.version", nil)
	}
	if message == nil || peer.Member == cfg.Member || peer.Cluster != cfg.Cluster || peer.Epoch != cfg.Epoch ||
		(!cfg.DynamicMembership && !member(cfg.Identity, peer.Member)) || message.GetFrom() != uint64(peer.Member) ||
		message.GetTo() != uint64(cfg.Member) {
		return foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.identity", nil)
	}
	var proposal commandEntry
	switch message.GetType() {
	case pb.MsgProp:
		if !cfg.ForwardTransactions || len(message.GetEntries()) != 1 {
			return foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.proposal", nil)
		}
		e := message.GetEntries()[0]
		if e.GetType() != pb.EntryNormal || len(e.GetData()) > maxCommandBytes ||
			json.Unmarshal(e.GetData(), &proposal) != nil || proposal.StateVersion != StateVersion ||
			proposal.Command.Envelope.Member != peer.Member || proposal.Command.Type == RecordProbe {
			return foundation.Wrap(foundation.InvalidConfiguration, "gcs.peer.proposal.shape", nil)
		}
	case pb.MsgSnap:
		if !cfg.StorageTrial {
			return foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.snapshot", nil)
		}
	case pb.MsgApp:
		for _, entry := range message.GetEntries() {
			if entry == nil || entry.GetType() != pb.EntryNormal {
				if _, _, err := DecodeConfigurationEntry(cfg.Identity, entry); err != nil {
					return foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.configuration_entry", err)
				}
			}
		}
	case pb.MsgTimeoutNow:
		if !cfg.DynamicMembership && !allowArchiveFixtureTimeoutNow() {
			return foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.message", nil)
		}
	case pb.MsgAppResp, pb.MsgHeartbeat, pb.MsgHeartbeatResp,
		pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
	default:
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.message", nil)
	}
	limit := MaxMessageBytes
	if message.GetType() == pb.MsgSnap {
		limit = MaxSnapshotBytes + 1024
		if raft.IsEmptySnap(message.GetSnapshot()) {
			return foundation.Wrap(foundation.InvalidConfiguration, "gcs.peer.snapshot", nil)
		}

	} else if !raft.IsEmptySnap(message.GetSnapshot()) {
		return foundation.Wrap(foundation.InvalidConfiguration, "gcs.peer.snapshot", nil)
	}
	if len(message.GetResponses()) != 0 || proto.Size(message) > limit {
		return foundation.Wrap(foundation.InvalidConfiguration, "gcs.peer.size_or_shape", nil)
	}
	var snapshotHigh protocol.MemberID
	if message.GetType() == pb.MsgSnap {
		if format := stateSnapshotFormat(message.GetSnapshot()); format == memberAllocationSnapshotVersion || format >= releaseFreshnessSnapshotVersion {
			state, err := decodeStateSnapshot(message.GetSnapshot())
			if err != nil {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.peer.snapshot.allocation", err)
			}
			snapshotHigh = state.Transactions.MemberHighWater
		}
		if cfg.SnapshotArchive != nil {
			if !s.archiveReplayBusy.CompareAndSwap(false, true) {
				return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.archive.replay_busy", nil)
			}
			defer s.archiveReplayBusy.Store(false)
		}
		snap := message.GetSnapshot()
		if cfg.AcquireSnapshotArchive != nil {
			dependencies, err := SnapshotArchiveDependencies(cfg.Identity, snap)
			if err != nil {
				return err
			}
			if len(dependencies) != 0 {
				_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
					status := l.raw.BasicStatus()
					conf := snap.GetMetadata().GetConfState()
					if !slices.Contains(conf.GetVoters(), uint64(peer.Member)) ||
						(!slices.Contains(conf.GetVoters(), uint64(cfg.Member)) && !slices.Contains(conf.GetLearners(), uint64(cfg.Member))) {
						return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.snapshot.membership", nil)
					}
					if snap.GetMetadata().GetIndex() <= status.GetCommit() || message.GetTerm() < status.GetTerm() {
						return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.peer.snapshot.position", nil)
					}
					return struct{}{}, nil
				})
				if err != nil {
					return err
				}
				for _, dependency := range dependencies {
					if err := cfg.AcquireSnapshotArchive(ctx, dependency); err != nil {
						return err
					}
				}
			}
		}
		load := cfg.SnapshotArchive
		if cfg.AcquireSnapshotArchive != nil && load != nil {
			load = func(dependency OutcomeArchivePublication) ([]byte, error) {
				raw, err := cfg.SnapshotArchive(dependency)
				if err == nil {
					return raw, nil
				}
				if err := cfg.AcquireSnapshotArchive(ctx, dependency); err != nil {
					return nil, err
				}
				return cfg.SnapshotArchive(dependency)
			}
		}
		if err := ValidateSnapshotWithArchive(cfg.Identity, snap, load); err != nil {
			return foundation.Wrap(foundation.IntegrityViolation, "gcs.peer.snapshot", err)
		}
	}
	message = proto.CloneOf(message)
	_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
		if message.GetType() == pb.MsgSnap && snapshotHigh < l.transactions.memberHighWater {
			return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.peer.snapshot.allocation_rollback", nil)
		}
		if cfg.DynamicMembership {
			joining := l.applied == 0 && !member(cfg.Identity, cfg.Member)
			if l.applied < l.initialCommit {
				return struct{}{}, unavailable()
			}
			joinSnapshot := joining && message.GetType() == pb.MsgSnap &&
				slices.Contains(message.GetSnapshot().GetMetadata().GetConfState().GetVoters(), uint64(peer.Member)) &&
				slices.Contains(message.GetSnapshot().GetMetadata().GetConfState().GetLearners(), uint64(cfg.Member))
			if joining && message.GetType() == pb.MsgSnap && !joinSnapshot {
				return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.join_snapshot", nil)
			}
			// Пустой learner отклонит Append с отсутствующим префиксом.
			// Этот ответ нужен действующему лидеру для выбора snapshot,
			// когда лидер сам появился после genesis.
			joinProbe := joining && message.GetType() == pb.MsgApp && message.GetIndex() > 0
			joinHeartbeat := joining && message.GetType() == pb.MsgHeartbeat && message.GetCommit() == 0
			if (!l.membership.has(cfg.Member) && !joining) ||
				(!l.membership.has(peer.Member) && !joinSnapshot && !joinProbe && !joinHeartbeat) {
				return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.membership", nil)
			}
			if message.GetType() == pb.MsgVote || message.GetType() == pb.MsgPreVote {
				if !l.membership.voter(peer.Member) {
					return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.voter", nil)
				}
			}
		}
		if message.GetType() == pb.MsgTimeoutNow && !l.replacementTransferAllowed(peer.Member, message.GetTerm()) && !allowArchiveFixtureTimeoutNow() {
			return struct{}{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.peer.message", nil)
		}
		if message.GetType() == pb.MsgProp {
			if cfg.DynamicMembership {
				raw := l.raw.BasicStatus()
				term, err := l.storage.Term(l.applied)
				if raw.RaftState != raft.StateLeader || l.configPending || err != nil || term != raw.GetTerm() ||
					!l.membership.has(peer.Member) || !l.membership.voter(cfg.Member) {
					return struct{}{}, unavailable()
				}
			}
			canonical, err := encode(l.membership.identity(cfg.Identity), proposal.Command)
			if err != nil || !bytes.Equal(canonical, message.GetEntries()[0].GetData()) {
				return struct{}{}, foundation.Wrap(foundation.InvalidConfiguration, "gcs.peer.proposal.encoding", err)
			}
		}
		err := l.raw.Step(message)
		if err == nil && message.GetType() == pb.MsgProp {
			l.traceFinalizeArrival(proposal.Command)
		}
		if errors.Is(err, raft.ErrStepPeerNotFound) {
			return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.peer.step", err)
		}
		return struct{}{}, err
	})
	return err
}

func (l *loop) critical(err error) {
	logger := l.service.config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	var archiveErr *archiveIndexError
	var archiveStage string
	if errors.As(err, &archiveErr) {
		archiveStage = archiveErr.stage
	}
	logger.Error("gcs остановлен", "archive_index_stage", archiveStage, "component", "gcs", "version", manifest.Version(),
		"event", "gcs_halted", "member", l.service.config.Member,
		"error_class", foundation.Classify(err), "operation", fmt.Sprint(err))
}

// ReportSnapshotTransport сообщает Raft результат доставки transport frame.
func (s *Service) ReportSnapshotTransport(ctx context.Context, peer protocol.MemberID, delivered bool) {
	_, _ = call(s, ctx, false, func(l *loop) (struct{}, error) {
		result := raft.SnapshotFailure
		if delivered {
			result = raft.SnapshotFinish
		}
		l.raw.ReportSnapshot(uint64(peer), result)
		return struct{}{}, nil
	})
}
