package integration

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/lib/pq"
	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/gcs/storage"
	"mmdb/src/observability"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

type packet struct {
	from gcs.Peer
	to   protocol.MemberID
	msg  *pb.Message
}

type memberRuntime struct {
	completionWake                    chan struct{}
	lastPublication, lastRelease      uint64
	releaseSchedule                   releaseSchedule
	completionReceipts                [2]completionReceipt
	spec                              Member
	node                              atomic.Pointer[gcs.Service]
	archiveIndex                      atomic.Pointer[gcs.OutcomeArchiveIndex]
	freshness                         atomic.Pointer[runtimeFreshness]
	pgStopped                         atomic.Bool
	pgOnline                          atomic.Bool
	pgOwned                           bool // runtime отвечает за остановку PostgreSQL после успешной привязки
	retentionAdmissionHeld            atomic.Uint32
	retentionPermission, retentionAck atomic.Pointer[time.Time]
	retentionRecheck                  bool
	retentionPreparationEnd           atomic.Pointer[time.Time]
	autoRestore                       bool
	fallback                          fallbackStatus
	nextRestore                       time.Time
	nextStart                         time.Time
	archiveStartupRetry               bool
	mu                                sync.Mutex
	store                             *storage.Store
	probe                             *adapter.Probe
	closeProbe                        context.CancelFunc
	probeDone                         <-chan error
	controller                        *recovery.Controller
	db                                *sql.DB
	start                             time.Time
	last                              recovery.Status
}

type cluster struct {
	metrics              *observability.Recorder
	authorityObservation atomic.Pointer[authoritySample]
	managed              bool
	failure              atomic.Pointer[error]
	executionTrial       bool
	exactReadAuthority   bool
	runtimeIncarnation   string
	c                    Config
	init                 installation
	ctx                  context.Context
	stop                 context.CancelFunc
	members              []*memberRuntime
	network              chan packet
	peer                 *peerNetwork
	wg                   sync.WaitGroup
	log                  *slog.Logger
}

func (r *cluster) TrySend(ctx context.Context, target gcs.Peer, m *pb.Message) error {
	if r.peer != nil {
		return r.peer.TrySend(ctx, target, m)
	}
	select {
	case r.network <- packet{gcs.Peer{Cluster: target.Cluster, Epoch: target.Epoch, Version: target.Version, Member: protocol.MemberID(m.GetFrom())}, target.Member, m}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return errors.New("локальная очередь GCS заполнена")
	}
}

func (r *cluster) member(id protocol.MemberID) *memberRuntime {
	for _, m := range r.members {
		if m.spec.ID == id {
			return m
		}
	}
	return nil
}

func (r *cluster) leader() *gcs.Service {
	if r.c.Node != nil {
		n := r.member(r.c.Node.Member).node.Load()
		if n != nil && n.Status().Leader != 0 && n.Status().State == "running" {
			return n
		}
		return nil
	}
	var lead *gcs.Service
	var term uint64
	for _, m := range r.members {
		if n := m.node.Load(); n != nil {
			s := n.Status()
			if s.Role == "StateLeader" && s.State == "running" && s.Term > term {
				lead, term = n, s.Term
			}
		}
	}
	return lead
}

func (r *cluster) pump() {
	ticker := time.NewTicker(r.c.ticker())
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case next := <-r.network:
			dest := r.member(next.to)
			if dest != nil {
				if n := dest.node.Load(); n != nil {
					_ = n.Receive(r.ctx, next.from, next.msg)
				}
			}
		case <-ticker.C:
			for _, m := range r.members {
				if n := m.node.Load(); n != nil {
					_ = n.Tick(r.ctx)
				}
			}
		}
	}
}

func (r *cluster) startGCS(m *memberRuntime) error {
	if m.node.Load() != nil {
		return nil
	}
	raftDir := r.c.memberPath(m.spec, "raft")
	cfg := gcs.Config{Identity: r.c.id(m.spec), VariantBTrial: r.executionTrial && os.Getenv("MMDB_P123_PENDING") == "1", ExecutionTrial: r.executionTrial, OperationalTrial: r.c.Dynamic && os.Getenv("MMDB_ATOMIC_AUTO_TRIAL") == "1", ReleaseFreshnessTrial: r.c.Dynamic && os.Getenv("MMDB_RELEASE_FRESHNESS_TRIAL") == "1", StorageTrial: true, ForwardTransactions: r.c.Node != nil, TransactionTimeout: r.c.timeout(), Logger: r.log}
	cfg.CompletionWake = m.completionWake
	switch os.Getenv("MMDB_COMPLETION_MODE") {
	case "", "legacy":
	case "notify":
		cfg.WaitRelease = true
	case "second":
		cfg.SecondPublisher = true
	case "both":
		cfg.WaitRelease, cfg.SecondPublisher = true, true
	default:
		return fmt.Errorf("неверный MMDB_COMPLETION_MODE")
	}
	switch os.Getenv("MMDB_CONSENSUS_MODE") {
	case "", "legacy":
	case "index":
		cfg.LeaderReadIndex = true
	case "closure":
		cfg.SingleClosure = true
	case "both":
		cfg.LeaderReadIndex, cfg.SingleClosure = true, true
	default:
		return fmt.Errorf("неверный MMDB_CONSENSUS_MODE")
	}
	var s *storage.Store
	var err error
	var reclaimDerived func()
	if r.c.Dynamic && r.peer != nil {
		dir := r.c.memberPath(m.spec, "outcome-archive")
		cache := &localOutcomeArchiveIndex{dir: dir}
		active := filepath.Join(dir, "active")
		projectionDir := filepath.Join(active, "runtime-"+r.runtimeIncarnation)
		cfg.OutcomeArchive = cache.load
		var installMu sync.Mutex
		var installed *gcs.OutcomeArchiveIndex
		var installedManifest gcs.OutcomeArchiveManifest
		logger, memberID := r.log, m.spec.ID
		buildIndex := func(pub gcs.OutcomeArchivePublication, build func(string) (*gcs.OutcomeArchiveIndex, error)) (*gcs.OutcomeArchiveIndex, error) {
			r.metrics.Add(observability.RecoveryEvents, "archive_build", 1)
			index, err := buildArchiveGeneration(projectionDir, pub.Manifest, build)
			if err != nil {
				r.metrics.Add(observability.RecoveryEvents, "archive_build_failed", 1)
				var e *gcs.ArchiveValidationError
				if errors.As(err, &e) {
					r.archiveMismatch(m, e)
				}
			}
			if errors.Is(err, syscall.ENOSPC) {
				logger.Error("archive_index_enospc", "member", memberID, "root", pub.Manifest.Digest, "error", err.Error())
			}
			return index, err
		}
		reclaimIndex := func(path string) {
			if err := reclaimOwnedArchiveGeneration(projectionDir, path); err != nil {
				r.metrics.Add(observability.RecoveryEvents, "archive_cleanup_failed", 1)
				logger.Warn("archive_index_cleanup", "member", memberID, "error", err.Error())
			} else {
				r.metrics.Add(observability.RecoveryEvents, "archive_reclaimed", 1)
				logger.Info("archive_generation_reclaimed", "member", memberID, "generation", path)
			}
		}
		publishIndex := func(pub gcs.OutcomeArchivePublication, index *gcs.OutcomeArchiveIndex) {
			installedManifest, installed = pub.Manifest, index
			previous := m.archiveIndex.Swap(index)
			r.metrics.Add(observability.RecoveryEvents, "archive_published", 1)
			logger.Info("archive_generation_published", "member", memberID, "through", pub.Manifest.Through, "digest", pub.Manifest.Digest)
			previous.RetireDerivedGeneration(index, reclaimIndex)
		}
		cfg.InstallActiveArchive = func(pub gcs.OutcomeArchivePublication, material []byte) (*gcs.OutcomeArchiveIndex, error) {
			installMu.Lock()
			defer installMu.Unlock()
			if installedManifest == pub.Manifest && installed.Usable() {
				return installed, nil
			}
			if pub.Manifest.Version == 2 {
				anchor := gcs.ArchiveAnchor{Publication: gcs.OutcomeArchivePublication{Manifest: pub.Anchor.Manifest}, Root: pub.Anchor.Root}
				delta, err := gcs.ValidateArchiveDelta(material)
				if err != nil || delta != pub.Delta {
					return nil, errors.New("retirement delta не соответствует согласованному manifest")
				}
				if err := persistImmutableArchiveFile(dir, delta.Digest+".v2-stage", material, false, nil); err != nil {
					return nil, err
				}
				if err := os.MkdirAll(projectionDir, 0700); err != nil {
					return nil, err
				}
				r.archiveProcessCut(m, "archive-delta.before-index")
				var index *gcs.OutcomeArchiveIndex
				if installed.CanExtendArchiveIndex(pub.Anchor, delta) {
					if err := r.waitArchiveIndexFixture(r.ctx, m); err != nil {
						return nil, err
					}
					start := time.Now()
					r.archiveIndexMemory(m, "incremental-before")
					index, err = installed.ExtendArchiveIndex(pub, material, func(phase string) {
						r.archiveProcessCut(m, phase)
					})
					r.archiveIndexMemory(m, "incremental-after")
					if err == nil {
						stats := index.AppendStats()
						r.log.Info("archive_index_incremental", "member", m.spec.ID, "root", delta.Digest,
							"predecessor", delta.Predecessor, "transactions", delta.Segment.Transactions,
							"commands", delta.Segment.Commands, "delta_bytes", len(material),
							"indexed_keys", stats.IndexedKeys, "logical_index_bytes", stats.LogicalBytes,
							"suffix_bytes_before", stats.FileBytesBefore, "suffix_bytes_after", stats.FileBytesAfter,
							"bolt_writes", stats.BoltWrites, "bolt_page_alloc_bytes", stats.PageBytesAllocated,
							"index_update", time.Since(start))
					}
				} else {
					base, readErr := readOutcomeArchive(dir, anchor.Publication.Manifest)
					if readErr != nil {
						return nil, readErr
					}
					r.archiveIndexMemory(m, "rebuild-before")
					index, err = buildIndex(pub, func(path string) (*gcs.OutcomeArchiveIndex, error) {
						return gcs.BuildArchiveDeltaDisk(path, anchor, base, delta, material, localDeltaLoader(dir))
					})
					r.archiveIndexMemory(m, "rebuild-after")
					if err == nil {
						r.metrics.Add(observability.RecoveryEvents, "archive_rebuild", 1)
						r.log.Info("archive_index_rebuild", "member", m.spec.ID, "root", pub.Manifest.Digest,
							"transactions", pub.Manifest.Transactions, "commands", pub.Manifest.Commands)
					}
				}
				if err == nil {
					if err = index.ValidateManifest(pub.Manifest); err != nil {
						r.archiveMismatch(m, err)
						return nil, err
					}
				}
				if err == nil {
					r.archiveProcessCut(m, "archive-delta.index-durable")
					publishIndex(pub, index)
				}
				return index, err
			}
			if err := persistOutcomeArchive(dir, pub.Manifest, material); err != nil {
				return nil, err
			}
			if err := os.MkdirAll(projectionDir, 0700); err != nil {
				return nil, err
			}
			r.archiveProcessCut(m, "archive.before-index")
			index, err := buildIndex(pub, func(path string) (*gcs.OutcomeArchiveIndex, error) {
				return gcs.BuildOutcomeArchiveDiskObserved(path, material, pub.Manifest, func(phase string) error {
					r.archiveProcessCut(m, phase)
					return r.waitArchiveIndexFixture(r.ctx, m)
				})
			})
			if err == nil {
				r.archiveProcessCut(m, "archive.index-durable")
				publishIndex(pub, index)
			}
			return index, err
		}
		reclaimDerived = func() {
			installMu.Lock()
			defer installMu.Unlock()
			if installed == nil || !installed.Usable() {
				return
			}
			// runtime.lock исключает readers предыдущего процесса.
			// Внутри текущего поколения readers и WAL replay ещё допустимы.
			if err := reclaimArchiveIndexGenerations(active, filepath.Base(projectionDir)); err != nil {
				r.log.Warn("archive_index_cleanup", "member", m.spec.ID, "error", err.Error())
			}
		}
		cfg.SnapshotArchive = func(pub gcs.OutcomeArchivePublication) ([]byte, error) {
			return readSnapshotArchiveMaterial(dir, pub)
		}
		cfg.AcquireSnapshotArchive = r.peer.acquireSnapshotArchive
		cfg.SnapshotInstallObserver = func(phase string) {
			r.archiveProcessCut(m, phase)
			if phase == "semantic-replay.begin" {
				_ = r.waitArchiveIndexFixture(r.ctx, m)
			}
		}
		cfg.RecoveryCursorObserver = func(phase string) {
			r.archiveProcessCut(m, phase)
			r.archiveIndexMemory(m, phase)
			if phase == "recovery.cursor.batch" {
				_ = r.waitRecoveryCursorFixture(r.ctx, m)
			}
		}
		s, err = storage.OpenWithArchiveCut(raftDir, storage.Segmented, cfg.SnapshotArchive, func(pub gcs.OutcomeArchivePublication) ([]byte, error) {
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			defer cancel()
			if err := r.peer.acquireSnapshotArchive(ctx, pub); err != nil {
				return nil, err
			}
			return cfg.SnapshotArchive(pub)
		}, func(phase string) error {
			r.archiveProcessCut(m, "storage."+phase)
			return nil
		})
	} else {
		s, err = storage.Open(raftDir, storage.Segmented, false)
	}
	if err != nil {
		return err
	}
	s.DeferCompactionCleanup()
	n, err := gcs.Start(r.ctx, cfg, s, r)
	if err != nil {
		// Сохраняем первичную причину ошибки проверенного snapshot отдельно
		// от публичного error class. Integrity validation не изменяется.
		if cause := errors.Unwrap(err); cause != nil {
			r.log.Error("gcs_start_failure", "member", m.spec.ID, "error", err.Error(), "cause", cause.Error())
		}
		_ = s.Close()
		return err
	}
	if reclaimDerived != nil {
		reclaimDerived()
	}
	m.store = s
	m.node.Store(n)
	return nil
}

func (r *cluster) stopGCS(ctx context.Context, m *memberRuntime) error {
	n := m.node.Swap(nil)
	if n == nil {
		return nil
	}
	if err := n.Shutdown(ctx); err != nil {
		return err
	}
	err := m.store.Close()
	m.store = nil
	return err
}

func privateIPC(path string) error {
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || info.Mode().Perm() != 0700 || !ok || owner.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("IPC каталог должен принадлежать владельцу runtime: %s", path)
	}
	return nil
}

func localSocket(path string) (*net.UnixListener, error) {
	// Доступ ограничивает родительский каталог с правами 0700.
	if err := privateIPC(filepath.Dir(path)); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("путь IPC занят другим объектом")
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
}

func (r *cluster) startPostgres(ctx context.Context, m *memberRuntime) (result error) {
	if m.db != nil {
		return nil
	}
	cfg, err := r.bindPostgresEpoch(m)
	if err != nil {
		return err
	}
	m.pgStopped.Store(false)
	ok, started := false, false
	defer func() {
		if !ok {
			m.closeBridge()
			if started {
				wait, stop := context.WithTimeout(context.Background(), 12*time.Second)
				defer stop()
				if err := r.c.stopPG(wait, m.spec); err != nil {
					r.log.Error("postgres_stop", "member", m.spec.ID, "error", err)
					result = errors.Join(result, err)
				} else {
					m.pgOwned = false
				}
			}
		}
	}()
	if _, err := r.c.pg(ctx, "pg_ctl", "-D", cfg.PGData, "status"); err != nil {
		started = true
		m.pgOwned = true
		if err := r.c.startPG(ctx, m.spec, true); err != nil {
			return err
		}
	} else {
		path, err := r.c.query(ctx, m.spec, "postgres", "SHOW mmdb.adapter_socket")
		if err != nil || path != filepath.Join(r.c.socketDir(m.spec), "adapter") {
			return errors.New("работающий PostgreSQL несовместим с локальной установкой")
		}
	}
	m.pgOwned = true
	query := url.Values{"host": {cfg.SocketDir}, "port": {strconv.Itoa(int(cfg.Port))}, "sslmode": {"disable"}, "connect_timeout": {"2"}}
	dsn := url.URL{Scheme: "postgres", User: url.User(cfg.User), Path: "/" + cfg.Database, RawQuery: query.Encode()}
	db, err := sql.Open("postgres", dsn.String())
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return err
	}
	m.db = db
	m.pgOnline.Store(true)
	ok = true
	return nil
}

// Смена epoch заменяет локальный адаптер. PostgreSQL и его соединения сохраняются.
func (r *cluster) bindPostgresEpoch(m *memberRuntime) (remoteapply.Config, error) {
	epoch := protocol.MembershipEpoch(1)
	if node := m.node.Load(); r.c.Dynamic && node != nil {
		epoch = node.Status().Epoch
	}
	ctrl, err := r.controllerAt(m, epoch)
	if err != nil {
		return remoteapply.Config{}, err
	}
	gen, err := ctrl.Generation()
	if err != nil {
		return remoteapply.Config{}, err
	}
	cfg := r.c.applyAt(m.spec, gen, r.init.Artifact.Server, epoch)
	if r.c.Dynamic {
		if err := adapter.InvalidateReadiness(cfg.PGData); err != nil {
			return remoteapply.Config{}, err
		}
	}
	m.closeBridge()
	l, err := localSocket(filepath.Join(r.c.socketDir(m.spec), "adapter"))
	if err != nil {
		return remoteapply.Config{}, err
	}
	atomicAUTO := false
	if r.c.Dynamic && os.Getenv("MMDB_ATOMIC_AUTO_TRIAL") == "1" && m.store != nil {
		snapshot, err := m.store.Snapshot()
		atomicAUTO = err == nil && gcs.IsAuthoritativeStateSnapshot(snapshot)
	}
	capacity, poll, configErr := adapter.AdmissionConfig(os.Getenv("MMDB_ADMISSION_QUEUE"), os.Getenv("MMDB_ADMISSION_MODE"))
	if configErr != nil {
		l.Close()
		return remoteapply.Config{}, configErr
	}
	if !r.executionTrial || os.Getenv("MMDB_P123_PENDING") == "1" {
		capacity = 0
	}
	minimum, err := adapter.AdmissionBudget(os.Getenv("MMDB_ADMISSION_MIN_MS"))
	if err != nil {
		l.Close()
		return remoteapply.Config{}, err
	}
	mode := os.Getenv("MMDB_FINALIZE_MODE")
	if mode != "" && mode != "legacy" && mode != "event" && mode != "fair" {
		l.Close()
		return remoteapply.Config{}, fmt.Errorf("неверный MMDB_FINALIZE_MODE")
	}
	if !r.executionTrial || os.Getenv("MMDB_P123_PENDING") == "1" {
		mode = ""
	}
	probe := &adapter.Probe{FinalizeMode: mode, FinalizeTurn: r.finalizeTurn, AdmissionMin: minimum, AdmissionCapacity: capacity, AdmissionPoll: poll, Logger: r.log, Metrics: r.metrics, Leader: r.leader, Origin: cfg.Origin, AtomicAUTO: atomicAUTO,
		ObserveAtomic: func(phase string) { r.archiveProcessCut(m, phase) },
		PostRetention: func(ack bool) {
			ptr, stage := &m.retentionPermission, "retention_first_permission"
			if ack {
				ptr, stage = &m.retentionAck, "retention_first_ack"
			}
			if start := ptr.Swap(nil); start != nil {
				r.metrics.Observe(stage, time.Since(*start))
			}
		},
		RetentionAdmissionHeld: func() bool { return m.retentionAdmissionHeld.Load() == retentionHardHold },
		RetentionPreparing: func() bool {
			end := m.retentionPreparationEnd.Load()
			return m.retentionAdmissionHeld.Load() == retentionPreparation && end != nil && time.Now().Before(*end)
		},
		Scope: gcs.TransactionScope{Database: r.c.Database}, OriginTrialCluster: cfg.Cluster,
		Client: &adapter.ClientTrial{PeerUID: uint32(os.Geteuid()), PostgreSQL: cfg, Transparent: true, ExactReadAuthority: r.exactReadAuthority, ExecutionTrial: r.executionTrial,
			Scopes: map[gcs.TransactionScope]bool{{Database: r.c.Database, Principal: r.init.Principal}: true}}}
	probe.PublishReleasedGuard = func(node *gcs.Service, ready gcs.Readiness) error {
		fresh := m.freshness.Load()
		if fresh == nil || fresh.service != node || !fresh.releasedBy(ready) {
			return nil
		}
		if !fresh.guardPublished.Load() {
			if err := adapter.AdvanceReadiness(cfg.PGData, fresh.guard(), ready.Watermark); err != nil {
				return err
			}
			fresh.guardPublished.Store(true)
		}
		return nil
	}

	bridgeCtx, cancel := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() { done <- probe.ServeProbe(bridgeCtx, l) }()
	m.controller, m.probe = ctrl, probe
	m.closeProbe, m.probeDone = cancel, done
	m.last = recovery.Status{Local: cfg.Origin, Phase: recovery.NotReady}
	return cfg, nil
}

func (m *memberRuntime) closeBridge() {
	if m.closeProbe != nil {
		m.closeProbe()
		<-m.probeDone
		m.closeProbe, m.probeDone, m.probe = nil, nil, nil
	}
}

func (r *cluster) stopPostgres(ctx context.Context, m *memberRuntime) error {
	m.pgOnline.Store(false)
	if m.db != nil {
		_ = m.db.Close()
		m.db = nil
	}
	m.closeBridge()
	m.start = time.Time{}
	m.last = recovery.Status{Phase: recovery.NotReady}
	err := r.c.stopPG(ctx, m.spec)
	if err == nil {
		m.pgStopped.Store(true)
		m.pgOwned = false
	}
	return err
}

func Run(ctx context.Context, c Config) (result error) {
	managed := os.Getenv("MMDB_SERVICE_MANAGED") == "1"
	if managed {
		if err := validateManagedConfig(c); err != nil {
			return &StartupError{err}
		}
	}
	if os.Geteuid() == 0 {
		return errors.New("P10 запускается непривилегированным владельцем")
	}
	if err := c.Validate(); err != nil {
		return &StartupError{err}
	}
	lock, err := c.lockOfflineRuntime()
	if err != nil {
		return err
	}
	defer lock.Close()
	installed, err := c.installed()
	if err != nil {
		return &StartupError{err}
	}
	stamp, err := c.postgresStamp()
	if err != nil {
		return &StartupError{err}
	}
	execution, err := c.executionProfile(stamp)
	if err != nil {
		return &StartupError{err}
	}
	if installed.Version != 0 {
		// После interruption наблюдаемый rename ещё мог не пройти fsync.
		if err := syncPath(c.Directory); err != nil {
			return err
		}
	}
	if err := privateIPC(c.IPC); err != nil {
		return err
	}
	for _, spec := range c.localMembers() {
		if err := privateIPC(c.socketDir(spec)); err != nil {
			return err
		}
	}
	ctx, stop := context.WithCancel(ctx)
	level := slog.LevelInfo
	_ = level.UnmarshalText([]byte(c.LogLevel))
	r := &cluster{metrics: observability.FromContext(ctx), managed: managed, executionTrial: execution, exactReadAuthority: stamp.Patch.ABI == 5, runtimeIncarnation: rand.Text(), ctx: ctx, stop: stop, c: c, init: installed, network: make(chan packet, 512), log: slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))}
	for _, spec := range c.peers() {
		m := &memberRuntime{spec: spec}
		switch os.Getenv("MMDB_CHECKPOINT_VALIDATION") {
		case "", "row", "batch":
		default:
			stop()
			return fmt.Errorf("неверный MMDB_CHECKPOINT_VALIDATION")
		}
		switch os.Getenv("MMDB_RETENTION_RECHECK") {
		case "", "off":
		case "event":
			m.retentionRecheck = true
		default:
			stop()
			return fmt.Errorf("неверный MMDB_RETENTION_RECHECK")
		}
		switch os.Getenv("MMDB_COMPLETION_WAKE") {
		case "", "off":
		case "event":
			if execution && os.Getenv("MMDB_P123_PENDING") != "1" {
				m.completionWake = make(chan struct{}, 1)
			}
		default:
			stop()
			return fmt.Errorf("неверный MMDB_COMPLETION_WAKE")
		}
		r.members = append(r.members, m)
	}
	if c.Node != nil {
		peer, err := newPeerNetwork(r)
		if err != nil {
			stop()
			return err
		}
		r.peer = peer
		if err := peer.start(); err != nil {
			stop()
			return err
		}
		defer peer.close()
	}
	defer func() {
		stop()
		r.wg.Wait()
		for _, m := range r.members {
			m.mu.Lock()
			wait, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			if m.pgOwned || m.db != nil {
				if err := r.stopPostgres(wait, m); err != nil {
					r.log.Error("postgres_stop", "member", m.spec.ID, "error", err)
					result = errors.Join(result, err)
				}
			}
			if err := r.stopGCS(wait, m); err != nil {
				r.log.Error("gcs_stop", "member", m.spec.ID, "error", err)
				result = errors.Join(result, err)
			}
			cancel()
			m.mu.Unlock()
		}
	}()
	if r.metrics != nil && c.Node != nil {
		local := r.member(c.Node.Member)
		if local != nil {
			r.wg.Go(func() { r.monitor(local) })
			r.wg.Go(func() { r.monitorBackend(local) })
			r.wg.Go(func() { r.monitorStorage(local) })
		}
	}
	for _, m := range r.members {
		if c.Node != nil && m.spec.ID != c.Node.Member {
			continue
		}
		if err := r.startGCS(m); err != nil {
			m.archiveStartupRetry = foundation.Classify(err) == foundation.TemporaryUnavailable
			r.log.Error("gcs_start", "member", m.spec.ID, "error", err)
			if managed && !m.archiveStartupRetry {
				return err
			}
		}
	}
	r.wg.Go(r.pump)
	for _, m := range r.members {
		node := m.node.Load()
		if node == nil {
			continue
		}
		if c.Dynamic {
			if err := r.loadFallback(m); err != nil {
				return err
			}
			if m.fallback.Plan != nil {
				continue
			}
		}
		if c.Node != nil && (c.Node.AutoSST || c.replacementPeer(m.spec.ID)) {
			if _, err := os.Lstat(c.memberPath(m.spec, "data")); errors.Is(err, os.ErrNotExist) || r.interruptedPreparation(m) {
				m.autoRestore = true
				m.last.Phase = recovery.RestoreRequired
				continue
			}
		}
		if status := node.Status(); c.Dynamic && status.Applied < status.Committed {
			// Сначала применяется сохранённый WAL с конфигурационными entries.
			// Рабочий цикл откроет PostgreSQL с восстановленной epoch.
			continue
		}
		wait, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := r.startPostgres(wait, m)
		cancel()
		if err != nil {
			r.log.Error("postgres_start", "member", m.spec.ID, "error", err)
			if managed && ctx.Err() == nil {
				return err
			}
		}
	}
	for _, m := range r.members {
		r.wg.Go(func() { r.work(m) })
		r.wg.Go(func() { r.compactLocalWAL(m) })
		if c.Dynamic {
			r.wg.Go(func() { r.reclaimRetirement(m) })
			r.wg.Go(func() { r.automaticRetention(m) })
		}
	}
	result = r.serve()
	if failure := r.failure.Load(); failure != nil {
		result = errors.Join(result, *failure)
	}
	return result
}

func (r *cluster) archiveMismatch(m *memberRuntime, err error) {
	r.metrics.Add(observability.RecoveryEvents, "archive_validation_failed", 1)
	var e *gcs.ArchiveValidationError
	if errors.As(err, &e) {
		r.log.Error("archive_generation_validation_failed", "member", m.spec.ID, "incarnation", r.runtimeIncarnation, "reason", e.Reason, "source", e.Source, "evidence", e)
	}
}
