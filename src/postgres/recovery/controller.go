// Package recovery согласует локальную PostgreSQL с production GCS.
package recovery

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/remoteapply"
)

type Phase string

const (
	NotReady         Phase = "NOT_READY"
	Assessing        Phase = "ASSESSING"
	Reconciling      Phase = "RECONCILING"
	CatchingUp       Phase = "CATCHING_UP"
	RestoreRequired  Phase = "RESTORE_REQUIRED"
	Restoring        Phase = "RESTORING"
	Validating       Phase = "VALIDATING"
	ReadyPending     Phase = "READY_PENDING"
	Ready            Phase = "READY"
	LearnerRecovered Phase = "LEARNER_RECOVERED"
	WaitingForQuorum Phase = "WAITING_FOR_QUORUM"
	Failed           Phase = "FAILED"
)

type Failure struct {
	Phase     Phase
	Operation string
	cause     error
}

func (e *Failure) Error() string { return e.Operation + ": " + string(e.Phase) }
func (e *Failure) Unwrap() error { return e.cause }

func problem(p Phase, operation string, cause error) error { return &Failure{p, operation, cause} }

type Status struct {
	Phase                                                        Phase
	PostgreSQLChecked                                            bool
	PostgreSQLOnline                                             bool
	AgreedReady                                                  bool
	CheckpointInstalled                                          bool
	Local                                                        gcs.Origin
	LocalWatermark                                               uint64
	BaselinePosition, SuffixBindings                             uint64
	LocalRecoveryVersion                                         uint64
	RequiredWatermark                                            uint64
	Backlog                                                      uint64
	Checkpoint, Attempt                                          string
	Source, LastError                                            string
	Passes, Replayed                                             int
	Elapsed, Authority, Assessment, Restore, Replay, Publication time.Duration
	Reconciliation                                               time.Duration
}

type Config struct {
	PostgreSQL                          remoteapply.Config
	StateDirectory, CheckpointDirectory string
	Leader                              func() *gcs.Service
	Observe                             func(Status)
	ObserveBaseline                     func(string)
}

type Controller struct {
	pg                    remoteapply.Config
	stateDir, checkpoints string
	leader                func() *gcs.Service
	observe               func(Status)
	observeBaseline       func(string)
}

func Open(cfg Config) (*Controller, error) {
	if cfg.Leader == nil || cfg.PostgreSQL.Cluster == "" || cfg.PostgreSQL.Database == "" ||
		cfg.PostgreSQL.Origin.Member == 0 || cfg.PostgreSQL.Origin.Epoch == 0 ||
		!shaText(cfg.PostgreSQL.QualifiedServerSHA256) || !filepath.IsAbs(cfg.PostgreSQL.PGData) {
		return nil, problem(Failed, "recovery.config", nil)
	}
	pgdata := filepath.Clean(cfg.PostgreSQL.PGData)
	if actual, err := filepath.EvalSymlinks(pgdata); err == nil {
		pgdata = actual
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, problem(Failed, "recovery.pgdata", err)
	}
	stateDir, err := privateDirectory(cfg.StateDirectory, pgdata)
	if err != nil {
		return nil, problem(Failed, "recovery.state.directory", err)
	}
	if cfg.CheckpointDirectory != "" && !filepath.IsAbs(cfg.CheckpointDirectory) {
		return nil, problem(Failed, "checkpoint.directory.path", nil)
	}
	cfg.PostgreSQL.PGData = pgdata
	return &Controller{cfg.PostgreSQL, stateDir, cfg.CheckpointDirectory, cfg.Leader, cfg.Observe, cfg.ObserveBaseline}, nil
}

func privateDirectory(path, pgdata string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("требуется абсолютный путь")
	}
	actual, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	if actual == pgdata || strings.HasPrefix(actual, pgdata+string(os.PathSeparator)) {
		return "", fmt.Errorf("каталог находится внутри PGDATA")
	}
	st, err := os.Stat(actual)
	if err != nil {
		return "", err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return "", fmt.Errorf("несовместимый владелец или режим каталога")
	}
	return actual, nil
}

func (c *Controller) origin(generation string) gcs.Origin {
	o := c.pg.Origin
	o.Generation = generation
	return o
}

func (c *Controller) read(ctx context.Context) (*gcs.Service, gcs.RecoveryView, error) {
	node := c.leader()
	if node == nil {
		return nil, gcs.RecoveryView{}, problem(WaitingForQuorum, "recovery.authority.leader", nil)
	}
	v, err := node.ReadRecoveryView(ctx, c.pg.Cluster, c.pg.Database, c.pg.Origin.Member, c.pg.Origin.Epoch)
	if err != nil {
		return node, v, authorityFailure("recovery.authority.view", err)
	}
	return node, v, nil
}

func authorityFailure(operation string, err error) error {
	switch foundation.Classify(err) {
	case foundation.UnknownOutcome, foundation.UnknownCommandOutcome, foundation.QuorumUnavailable, foundation.TemporaryUnavailable:
		return problem(WaitingForQuorum, operation, err)
	case foundation.Kind("stale_readiness"), foundation.Kind("insufficient_watermark"), foundation.Kind("admission_occupied"), foundation.Kind("ready_publication_occupied"):
		return problem(CatchingUp, operation, err)
	case foundation.Kind("stale_generation"), foundation.Kind("stale_epoch"):
		return problem(RestoreRequired, operation, err)
	default:
		return problem(Failed, operation, err)
	}
}

func localFailure(operation string, err error) error {
	switch foundation.Classify(err) {
	case foundation.UnknownOutcome, foundation.UnknownCommandOutcome, foundation.QuorumUnavailable, foundation.TemporaryUnavailable:
		return authorityFailure(operation, err)
	}
	var f *remoteapply.Failure
	if errors.As(err, &f) {
		if f.Phase == "recovery.system_identifier" {
			return problem(RestoreRequired, f.Phase, err)
		}
		switch f.Status {
		case remoteapply.Mismatch, remoteapply.Integrity, remoteapply.Invalid:
			return problem(RestoreRequired, f.Phase, err)
		case remoteapply.NotReady, remoteapply.Retryable:
			return problem(NotReady, f.Phase, err)
		}
	}
	return problem(Failed, operation, err)
}

func (c *Controller) worker(generation string, node *gcs.Service) (*remoteapply.Worker, error) {
	cfg := c.pg
	cfg.Origin = c.origin(generation)
	return remoteapply.Open(cfg, node)
}

func (c *Controller) invalidate() error {
	if err := adapter.InvalidateReadiness(c.pg.PGData); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return problem(RestoreRequired, "recovery.pgdata.missing", err)
		}
		return problem(NotReady, "recovery.readiness.invalidate", err)
	}
	return nil
}

// Initialize сохраняет trusted identity при первичном provisioning. Каждая
// последующая попытка заново сверяет эту identity с PGDATA и GCS.
func (c *Controller) Initialize(systemIdentifier string, generation string) error {
	if !validSystemIdentifier(systemIdentifier) || !validGeneration(generation) {
		return problem(Failed, "recovery.initial.identity", nil)
	}
	lease, s, err := c.lockState()
	if err != nil {
		return err
	}
	defer lease.Close()
	if s.Current != nil || s.Pending != nil {
		return problem(NotReady, "recovery.initial.already_bound", nil)
	}
	if err := c.invalidate(); err != nil {
		return err
	}
	s.Current = &identity{Generation: generation, SystemIdentifier: systemIdentifier}
	return c.saveState(s)
}

// Generation возвращает локальную цель существующей durable попытки.
// Согласованную пригодность проверяет Recover.
func (c *Controller) Generation() (string, error) {
	lease, s, err := c.lockRecoveryState(true)
	if err != nil {
		return "", err
	}
	defer lease.Close()
	if s.Pending != nil {
		return s.Pending.Target.Generation, nil
	}
	if s.Current != nil {
		return s.Current.Generation, nil
	}
	return "", problem(RestoreRequired, "recovery.identity.missing", nil)
}

// BeginRestore закрепляет immutable checkpoint и новую identity вне PGDATA.
// Внешний lifecycle подготавливает отдельный пустой PostgreSQL target.
func (c *Controller) BeginRestore(ctx context.Context, checkpointID, generation, systemIdentifier string) error {
	return c.beginRestore(ctx, checkpointID, generation, systemIdentifier, false)
}
func (c *Controller) BeginRestoreV2(ctx context.Context, checkpointID, generation, systemIdentifier string) error {
	return c.beginRestore(ctx, checkpointID, generation, systemIdentifier, true)
}
func (c *Controller) beginRestore(ctx context.Context, checkpointID, generation, systemIdentifier string, certified bool) error {
	if !validGeneration(generation) || !validSystemIdentifier(systemIdentifier) {
		return problem(Failed, "recovery.restore.identity", nil)
	}
	lease, s, err := c.lockState()
	if err != nil {
		return err
	}
	defer lease.Close()
	if err := c.invalidate(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	target := identity{Generation: generation, SystemIdentifier: systemIdentifier}
	var cp checkpoint
	var view gcs.RecoveryView
	if certified {
		target.Baseline = checkpointID
		if err := p123BeforeRestoreSuffix(ctx); err != nil {
			return err
		}
		var node *gcs.Service
		node, view, _, err = c.readBaseline(ctx, checkpointID)
		if err != nil {
			return err
		}
		target.Inherited = view.Base
		admission, err := node.InspectLifecycle(ctx)
		if err != nil {
			return err
		}
		found := false
		for _, pin := range admission.Lifecycle.Pins {
			if pin.Receiver == view.Target.Origin && pin.Checkpoint == checkpointID && pin.Certified {
				found = true
			}
		}
		if !found {
			return problem(NotReady, "checkpoint.v2.pin", nil)
		}
	} else {
		cp, err = c.loadCheckpoint(checkpointID)
		if err != nil {
			return err
		}
		target.Inherited = cp.Watermark
		_, view, err = c.read(ctx)
		if err != nil {
			return err
		}
		if err = validateCheckpoint(cp, view); err != nil {
			return err
		}
	}
	if s.Pending != nil {
		if s.Pending.Target == target && s.Pending.Checkpoint == checkpointID {
			return nil
		}
		return problem(NotReady, "recovery.restore.another_attempt", nil)
	}
	if generation == view.Target.Origin.Generation || generation == cp.Donor.Generation || systemIdentifier == cp.DonorSystemIdentifier ||
		(s.Current != nil && (s.Current.SystemIdentifier == systemIdentifier || s.Current.Generation == generation)) {
		return problem(Failed, "recovery.restore.reused_identity", nil)
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return problem(Failed, "recovery.restore.attempt", err)
	}
	s.Pending = &restoreIntent{fmt.Sprintf("%x", token), target, view.Target.Origin.Generation, checkpointID}
	return c.saveState(s)
}

// CancelRestore отменяет подготовку до смены согласованной generation.
// После CAS возврат к прежней пригодности запрещён, recovery возобновляется.
func (c *Controller) CancelRestore(ctx context.Context) error {
	lease, s, err := c.lockState()
	if err != nil {
		return err
	}
	defer lease.Close()
	if s.Pending == nil {
		return nil
	}
	if err := c.invalidate(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	node, v, _, err := c.readBaseline(ctx, s.Pending.Target.Baseline)
	if err != nil {
		return err
	}
	if v.Target.Origin.Generation != s.Pending.Prior {
		return problem(RestoreRequired, "recovery.cancel.generation", nil)
	}
	if v.Target.Origin.Generation != "" {
		if err := publish(ctx, node, v, false); err != nil {
			return authorityFailure("recovery.cancel.withdraw", err)
		}
	}
	s.Pending = nil
	return c.saveState(s)
}

func command(ctx context.Context, node *gcs.Service, request gcs.TransactionRequest) error {
	raw, _ := json.Marshal(request)
	id := gcs.CommandID(fmt.Sprintf("p8-%x", sha256.Sum256(raw)))
	_, err := node.Transact(ctx, id, request)
	return err
}

func publish(ctx context.Context, node *gcs.Service, view gcs.RecoveryView, ready bool) error {
	if view.Target.Ready == ready && view.Target.Watermark == view.Released && view.Target.EvidenceVersion > 0 {
		return nil
	}
	if ready {
		start := time.Now()
		defer func() { observability.FromContext(ctx).Observe("recovery_publish", time.Since(start)) }()
	}
	return command(ctx, node, gcs.TransactionRequest{Operation: gcs.PublishReadiness, Origin: view.Target.Origin,
		Watermark: view.Released, EvidenceVersion: view.Target.EvidenceVersion + 1, Ready: ready})
}

func (c *Controller) report(s *Status, p Phase) {
	s.Phase = p
	if c.observe != nil {
		c.observe(*s)
	}
}

// Recover выполняет ограниченное число проходов. Перезапуск начинает с
// нового согласованного среза и настоящего PostgreSQL watermark.
func (c *Controller) Recover(ctx context.Context) (Status, error) {
	return c.RecoverBaseline(ctx, ctx)
}

// RecoverBaseline допускает отдельный cancellation scope для локального
// восстановления S1 v3. Legacy P8 использует исходный deadline caller.
func (c *Controller) RecoverBaseline(ctx, baselineContext context.Context) (status Status, err error) {
	started := time.Now()
	defer func() {
		status.Elapsed = time.Since(started)
		if err != nil {
			var f *Failure
			if errors.As(err, &f) {
				status.Phase = f.Phase
				status.LastError = f.Operation
			} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				status.Phase = NotReady
				status.LastError = "context"
			} else {
				status.Phase = Failed
			}
		}
		c.report(&status, status.Phase)
	}()
	lease, s, err := c.lockRecoveryState(true)
	if err != nil {
		return status, err
	}
	defer lease.Close()
	if err = c.invalidate(); err != nil {
		return status, err
	}
	if s.Pending == nil && s.Current == nil {
		return status, problem(RestoreRequired, "recovery.identity.missing", nil)
	}
	local := s.Current
	if s.Pending != nil {
		local = &s.Pending.Target
	}
	if local.Baseline != "" {
		if _, err := os.Stat(filepath.Join(c.checkpoints, local.Baseline+".s3")); err == nil {
			ctx = baselineContext
		}
	}
	if s.Recovery == ^uint64(0) {
		return status, problem(Failed, "recovery.version.exhausted", nil)
	}
	if s.Epoch != c.pg.Origin.Epoch {
		node, view, baseline, err := c.readLocalBaseline(ctx, s.Current)
		if err != nil {
			return status, err
		}
		worker, err := c.worker(s.Current.Generation, node)
		if err != nil {
			return status, localFailure("recovery.epoch.open", err)
		}
		err = worker.AdoptRecoveryEpochFrom(ctx, s.Current.SystemIdentifier, s.Current.Inherited, s.Epoch, view, baseline)
		worker.Close()
		if err != nil {
			return status, localFailure("recovery.epoch.adopt", err)
		}
		s.Epoch = c.pg.Origin.Epoch
	}
	s.Recovery++
	if err := c.saveState(s); err != nil {
		return status, err
	}
	status.LocalRecoveryVersion = s.Recovery
	status.Source = "PGDATA"
	for pass := 0; pass < 8; pass++ {
		if err := ctx.Err(); err != nil {
			return status, err
		}
		status.Passes = pass + 1
		done, err := c.recoverPass(ctx, &s, &status)
		if err != nil || done {
			return status, err
		}
	}
	return status, problem(CatchingUp, "recovery.concurrent_progress", nil)
}

func (c *Controller) recoverPass(ctx context.Context, s *durableState, status *Status) (bool, error) {
	c.report(status, Assessing)
	begin := time.Now()
	local := s.Current
	if s.Pending != nil {
		local = &s.Pending.Target
	}
	node, v, baseline, err := c.readLocalBaseline(ctx, local)
	if local.Baseline == "" && s.Pending != nil && (s.Current == nil || *s.Current != *local) {
		// Legacy S1 v1 устанавливается из прежнего ограниченного образа.
		node, v, err = c.read(ctx)
	}
	status.Authority += time.Since(begin)
	if v.StreamBaseline() {
		status.BaselinePosition = v.Base
		status.Checkpoint = local.Baseline
	}
	if err != nil {
		var failure *Failure
		if v.StreamBaseline() && errors.As(err, &failure) && failure.Phase == RestoreRequired &&
			!v.Learner && v.Target.Origin == c.origin(local.Generation) {
			if withdrawErr := publish(ctx, node, v, false); withdrawErr != nil {
				return false, authorityFailure("recovery.readiness.withdraw", withdrawErr)
			}
		}
		return false, err
	}
	status.RequiredWatermark = v.Released
	status.AgreedReady = v.Target.Ready
	if s.Pending != nil {
		status.Source = "S1"
		status.Checkpoint, status.Attempt = s.Pending.Checkpoint, s.Pending.ID
	}
	status.Local = c.origin(local.Generation)
	if v.Target.Origin != status.Local && (s.Pending == nil || v.Target.Origin.Generation != s.Pending.Prior) {
		return false, problem(RestoreRequired, "recovery.generation.mismatch", nil)
	}
	if v.Active.ID != "" && v.Active.Decision == "" && v.Active.Grant.Origin == v.Target.Origin {
		// Удерживаемый origin guard не позволил бы снять локальный admission.
		c.report(status, Reconciling)
		err := command(ctx, node, gcs.TransactionRequest{Operation: gcs.ResolveTransaction,
			ID: v.Active.ID, Token: v.Active.Grant, Origin: c.origin(v.Target.Origin.Generation)})
		if err != nil {
			return false, authorityFailure("recovery.resolve", err)
		}
		return false, nil
	}
	if s.Pending != nil {
		if v.Target.Origin.Generation != local.Generation {
			c.report(status, Restoring)
			err = command(ctx, node, gcs.TransactionRequest{Operation: gcs.RegisterGeneration,
				Origin: c.origin(local.Generation), PriorGeneration: s.Pending.Prior})
			if err != nil {
				return false, authorityFailure("recovery.restore.register", err)
			}
			return false, nil
		}
	}
	if v.Target.Origin != status.Local {
		return false, problem(RestoreRequired, "recovery.generation.mismatch", nil)
	}
	rejoin := node.ExecutionTrialEnabled() && s.Pending == nil && !v.Learner
	if !v.Learner && (!rejoin || v.Target.Ready) {
		if err := publish(ctx, node, v, false); err != nil {
			return false, authorityFailure("recovery.readiness.withdraw", err)
		}
	}
	status.AgreedReady = false
	w, err := c.worker(local.Generation, node)
	if err != nil {
		return false, localFailure("recovery.open", err)
	}
	defer w.Close()
	if s.Pending != nil && (s.Current == nil || *s.Current != *local) {
		begin = time.Now()
		c.report(status, Restoring)
		if local.Baseline != "" {
			err = w.InstallCertifiedCheckpoint(ctx, local.SystemIdentifier, "checkpoint-"+local.Baseline, v.Base, baseline, c.baselinePhase)
		} else {
			var cp checkpoint
			cp, err = c.loadCheckpoint(s.Pending.Checkpoint)
			if err == nil {
				err = validateCheckpoint(cp, v)
			}
			if err == nil {
				err = w.InstallCheckpoint(ctx, local.SystemIdentifier, cp.Donor.Generation, v.Decisions[:cp.Watermark], cp.Rows)
			}
		}
		if err != nil {
			return false, localFailure("recovery.restore.install", err)
		}
		status.Restore += time.Since(begin)
		status.CheckpointInstalled = true
		if baseline.Stream != nil {
			c.baselinePhase("baseline.install-durable")
		}
		c.report(status, Restoring)
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	begin = time.Now()
	var a remoteapply.Assessment
	if local.Baseline != "" {
		a, err = w.AssessRecoveryFrom(ctx, local.SystemIdentifier, local.Inherited, v, baseline)
	} else {
		a, err = w.AssessRecovery(ctx, local.SystemIdentifier, local.Inherited, v)
	}
	status.Assessment += time.Since(begin)
	status.PostgreSQLChecked = true
	status.PostgreSQLOnline = a.PostmasterStart != 0
	if err != nil {
		var failure *Failure
		if baseline.Stream != nil && errors.As(err, &failure) && failure.Phase == Failed {
			return false, problem(RestoreRequired, failure.Operation, err)
		}
		return false, localFailure("recovery.assess", err)
	}
	status.LocalWatermark = a.Watermark
	if baseline.Stream != nil {
		status.BaselinePosition, status.SuffixBindings = v.Base, a.Watermark-v.Base
	}
	status.Backlog = v.End() - a.Watermark
	evidence := adapter.ReadinessEvidence{Generation: local.Generation, Recovery: s.Recovery,
		Watermark: a.Watermark, Member: uint64(status.Local.Member), Epoch: uint64(status.Local.Epoch), PostmasterStart: a.PostmasterStart}
	if err = adapter.PublishRecoveryEvidence(c.pg.PGData, evidence); err != nil {
		return false, problem(NotReady, "recovery.evidence", err)
	}
	if s.Pending != nil && (s.Current == nil || *s.Current != *local) {
		s.Current = local
		if err := c.saveState(*s); err != nil {
			return false, err
		}
	}
	// При rejoin существующего PGDATA можно доказать опубликованный
	// префикс независимо от следующего split-floor решения. В P8 для
	// S1, learners и последовательного профиля действуют прежние границы.
	rejoinAtRelease := rejoin && (v.Active.Decision == "" ||
		v.Active.SplitFloor.CaptureGrant != 0 && v.Active.ValidSplitFloor() && v.Active.Sequence > v.Released)
	// Во время согласованной замены ready-open запрещён maintenance lease.
	// Surviving voter с проверенным released prefix и без активного решения
	// использует штатный P8 finish с повторной authoritative проверкой.
	// Это восстанавливает READY до выдачи S1 learner, не меняя RSM replay.
	replacementFinish := (v.ReplacementSurvivor || v.StopRecovery) && v.Active.ID == "" && s.Pending == nil
	// S1 остановленного voter также не может открыть READY window под
	// STOP_EXECUTING. После durable install, exact replay и совпадения
	// current identity доступен штатный finish, который повторно читает
	// authoritative prefix и лишь затем закрывает pending recovery.
	stopS1Finish := v.StopTargetRecovery && v.Active.ID == "" && s.Pending != nil && s.Current != nil && *s.Current == *local
	if !replacementFinish && !stopS1Finish && !v.Learner && node.ExecutionTrialEnabled() && !v.Target.Ready && v.Target.EvidenceVersion != 0 &&
		a.Watermark == v.Released && (s.Pending == nil || s.Current != nil && *s.Current == *local) {
		c.report(status, Validating)
		ready, err := c.finishRejoin(ctx, node, w, s, v, status, evidence)
		var failure *Failure
		// Отказ acquire окна оставляет обычное завершение P8
		// доступным для уже видимого immutable решения.
		if v.Active.Decision == "" || !errors.As(err, &failure) ||
			failure.Operation != "recovery.rejoin.window" || failure.Phase != CatchingUp {
			return ready, err
		}
	}
	if status.Backlog > 0 {
		c.report(status, CatchingUp)
		end := v.End()
		if rejoinAtRelease && a.Watermark < v.Released {
			end = v.Released
		}
		err := v.VisitDecisions(ctx, a.Watermark+1, end, func(d gcs.RecoveryDecision) error {
			begin = time.Now()
			result, err := w.Apply(ctx, d.Outcome.ID)
			if err == nil && baseline.Stream != nil {
				c.baselinePhase("baseline.suffix-apply")
			}
			status.Replay += time.Since(begin)
			if err != nil {
				return localFailure("recovery.replay", err)
			}
			if result.Status == remoteapply.AlreadyApplied && result.Watermark > d.Outcome.Sequence {
				return errRecoveryCursorAdvanced
			}
			if result.Watermark != d.Outcome.Sequence {
				return problem(Failed, "recovery.replay.position", nil)
			}
			status.LocalWatermark = result.Watermark
			status.Backlog--
			status.Replayed++
			c.report(status, CatchingUp)
			return nil
		})
		if err != nil && !errors.Is(err, errRecoveryCursorAdvanced) {
			return false, err
		}

		return false, nil
	}
	if v.Active.Decision != "" {
		if v.Learner {
			return false, problem(CatchingUp, "recovery.learner.waiting_release", nil)
		}
		begin = time.Now()
		defer func() { status.Reconciliation += time.Since(begin) }()
		c.report(status, Reconciling)
		if v.Active.Decision == gcs.Commit {
			_, _, err = w.PublishReceipt(ctx, v.Active.ID)
			if err != nil {
				_, latest, _, check := c.readLocalBaseline(ctx, local)
				if check == nil && latest.Released >= v.Active.Sequence {
					return false, nil
				}
				return false, localFailure("recovery.receipt", err)
			}
		}
		if _, err = w.Release(ctx, v.Active.ID); err != nil {
			if foundation.Classify(err) == foundation.Kind("insufficient_receipts") {
				return false, problem(CatchingUp, "recovery.release.waiting_receipts", err)
			}
			return false, authorityFailure("recovery.release", err)
		}
		return false, nil
	}
	c.report(status, Validating)
	return c.finish(ctx, s, status, evidence, local.Baseline)
}

var errRecoveryCursorAdvanced = errors.New("локальный apply опередил recovery cursor")

// finishRejoin использует уже проверенный recovery view и conditional READY
// в RSM. После предложения подтверждается свежая exact authority без
// повторного разбора всего checkpoint и suffix.
func (c *Controller) finishRejoin(ctx context.Context, node *gcs.Service, worker *remoteapply.Worker, state *durableState, view gcs.RecoveryView, status *Status, e adapter.ReadinessEvidence) (bool, error) {
	begin := time.Now()
	runtime := node.OperationalRuntime(status.Local)
	if runtime == 0 {
		return false, nil
	}
	body, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	intent := sha256.Sum256(body)
	c.report(status, ReadyPending)
	target, err := node.BeginReadyPublication(ctx, status.Local, runtime, e.Watermark, view.Target.EvidenceVersion, intent)
	if err != nil {
		return false, authorityFailure("recovery.rejoin.window", err)
	}
	defer func() {
		// Только agreed close или исчерпание логических позиций
		// освобождают окно. Таймаут локального caller не публикует READY.
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
		defer cancel()
		_ = node.CloseReadyPublication(closeCtx, status.Local, runtime, target, intent)
	}()
	c.baselinePhase("ready.publication.open")
	if target.Floor != e.Watermark {
		if target.Floor != e.Watermark+1 || target.Decision == "" {
			return false, problem(Failed, "recovery.rejoin.position", nil)
		}
		applied, err := worker.Apply(ctx, target.Decision)
		if err != nil {
			return false, localFailure("recovery.rejoin.apply", err)
		}
		if applied.Watermark != target.Floor {
			return false, problem(Failed, "recovery.rejoin.position", nil)
		}
		// Кандидат может быть вторым участником strict RELEASE.
		// Применяем решение и подтверждаем durable effect до ожидания RELEASE.
		if !applied.Released {
			var releaseErr error
			if applied.Decision == gcs.Commit {
				_, agreed, err := worker.PublishReceipt(ctx, target.Decision)
				if err != nil {
					// RELEASE мог выиграть гонку с новым receipt.
					// Сверяем согласованный результат по тому же ID.
					out, checkErr := worker.Release(ctx, target.Decision)
					if checkErr != nil || !out.Released {
						return false, localFailure("recovery.rejoin.receipt", errors.Join(err, checkErr))
					}
				} else {
					_, releaseErr = worker.ReleaseAfterReceipt(ctx, target.Decision, agreed)
				}
			} else {
				_, releaseErr = worker.Release(ctx, target.Decision)
			}
			if releaseErr != nil && foundation.Classify(releaseErr) != foundation.Kind("insufficient_receipts") {
				return false, authorityFailure("recovery.rejoin.release", releaseErr)
			}
		}
		e.Watermark = target.Floor
		status.LocalWatermark = target.Floor
		status.Replayed++
		if err := adapter.PublishRecoveryEvidence(c.pg.PGData, e); err != nil {
			return false, problem(NotReady, "recovery.rejoin.evidence", err)
		}
	}
	if err := node.AwaitReadyPublication(ctx, status.Local, runtime, target, intent); err != nil {
		return false, authorityFailure("recovery.rejoin.release", err)
	}
	if err := node.PublishReadyInWindow(ctx, status.Local, runtime, target, intent); err != nil {
		return false, authorityFailure("recovery.rejoin.publish", err)
	}
	if _, err := node.ReadClientAuthority(ctx, c.pg.Cluster, status.Local, e.Watermark, runtime, gcs.GrantToken{}); err != nil {
		return false, authorityFailure("recovery.rejoin.authority", err)
	}
	status.AgreedReady = true
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if state.Pending != nil {
		state.Pending = nil
		if err := c.saveState(*state); err != nil {
			return false, err
		}
	}
	if err := adapter.PublishReadiness(c.pg.PGData, e); err != nil {
		return false, problem(NotReady, "recovery.rejoin.local", err)
	}
	status.Publication += time.Since(begin)
	c.report(status, Ready)
	return true, nil
}

func (c *Controller) finish(ctx context.Context, s *durableState, status *Status, e adapter.ReadinessEvidence, checkpoint string) (bool, error) {
	begin := time.Now()
	node, current, _, err := c.readBaseline(ctx, checkpoint)
	if err != nil {
		return false, err
	}
	if current.Target.Origin != status.Local {
		return false, problem(RestoreRequired, "recovery.readiness.generation", nil)
	}
	if current.Released != e.Watermark || current.Active.Decision != "" {
		return false, nil
	}
	if current.Learner {
		// Сначала фиксируем локальное завершение SST. После доказательства
		// GCS может немедленно принять promotion и изменить epoch.
		if s.Pending != nil {
			s.Pending = nil
			if err := c.saveState(*s); err != nil {
				return false, err
			}
		}
		if current.Target.EvidenceVersion == 0 || current.Target.Watermark != e.Watermark {
			if err := command(ctx, node, gcs.TransactionRequest{Operation: gcs.AttestLearner, Origin: status.Local,
				Watermark: e.Watermark, EvidenceVersion: current.Target.EvidenceVersion + 1}); err != nil {
				return false, authorityFailure("recovery.learner.attest", err)
			}
		}
		status.Phase = LearnerRecovered
		return true, nil
	}
	c.report(status, ReadyPending)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err = publish(ctx, node, current, true); err != nil {
		return false, authorityFailure("recovery.readiness.publish", err)
	}
	_, verified, _, err := c.readBaseline(ctx, checkpoint)
	if err != nil {
		return false, err
	}
	if verified.Target.Origin != status.Local || !verified.Target.Ready || verified.Target.Watermark != e.Watermark || verified.Released != e.Watermark {
		return false, nil
	}
	status.AgreedReady = true
	c.report(status, ReadyPending)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.Pending != nil {
		s.Pending = nil
		if err := c.saveState(*s); err != nil {
			return false, err
		}
	}
	if err = adapter.PublishReadiness(c.pg.PGData, e); err != nil {
		return false, problem(NotReady, "recovery.readiness.local", err)
	}
	status.Publication += time.Since(begin)
	status.Phase = Ready
	return true, nil
}

// AssessFallback проверяет локальную регистрацию по метаданным prefix.
// Старый payload не запрашивается даже при наличии его в storage донора.
func (c *Controller) AssessFallback(ctx context.Context) (gcs.RecoveryAssessment, error) {
	lease, state, err := c.lockRecoveryState(true)
	localMismatch := gcs.RecoveryAssessment{Availability: gcs.LocalRecoveryMismatch}
	if err != nil {
		return localMismatch, err
	}
	defer lease.Close()
	if err := c.invalidate(); err != nil {
		return localMismatch, err
	}
	if state.Pending != nil || state.Current == nil {
		return localMismatch, problem(NotReady, "recovery.delivery.identity", nil)
	}
	node := c.leader()
	if node == nil {
		return gcs.RecoveryAssessment{Availability: gcs.NoRecoveryQuorum}, problem(NotReady, "recovery.delivery.leader", nil)
	}
	origin := c.origin(state.Current.Generation)
	view, err := node.ReadRecoveryCursor(ctx, c.pg.Cluster, c.pg.Database, origin.Member, origin.Epoch, state.Current.Baseline, true)
	if err != nil {
		return gcs.RecoveryAssessment{Availability: gcs.TailUnknown}, err
	}
	if view.Target.Origin != origin {
		return localMismatch, problem(NotReady, "recovery.delivery.registration", nil)
	}
	cfg := c.pg
	cfg.Origin = origin
	cfg.Origin.Epoch = state.Epoch
	w, err := remoteapply.Open(cfg, node)
	if err != nil {
		return localMismatch, err
	}
	defer w.Close()
	watermark, err := w.AssessStoredPrefix(ctx, state.Current.SystemIdentifier, view, state.Current.Baseline)
	if err != nil {
		return localMismatch, err
	}
	return node.AssessRecoveryPath(ctx, c.pg.Database, origin, watermark, state.Current.Baseline)
}

// ValidateRestoreV2 проверяет immutable material и suffix без смены
// generation и без записи restore intent.
func (c *Controller) ValidateRestoreV2(ctx context.Context, checkpoint string, receiver gcs.Origin) error {
	_, view, material, err := c.readBaseline(ctx, checkpoint)
	if err != nil {
		return err
	}
	if material.Stream != nil {
		if err := material.Stream.Rows(nil); err != nil {
			return err
		}
	}
	if view.Target.Origin != receiver {
		return problem(NotReady, "recovery.restore.receiver", nil)
	}
	return nil
}
