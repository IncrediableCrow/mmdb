package adapter

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

type executionBackend struct {
	mu       sync.Mutex
	pidfd    int
	signaled bool
	token    gcs.ExecutionToken
	reads    []writeset.ReadDependency
}

// executionPeerFD получает handle непосредственно от kernel для peer socket.
func executionPeerFD(conn *net.UnixConn) int {
	fd := -1
	raw, err := conn.SyscallConn()
	if err == nil {
		_ = raw.Control(func(socket uintptr) {
			if peer, err := unix.GetsockoptInt(int(socket), unix.SOL_SOCKET, unix.SO_PEERPIDFD); err == nil {
				unix.CloseOnExec(peer)
				fd = peer
			}
		})
	}
	return fd
}

func (p *Probe) trackExecution(conn *net.UnixConn, token gcs.ExecutionToken) (*executionBackend, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.executionDrain {
		return nil, false
	}
	backend := &executionBackend{pidfd: executionPeerFD(conn), token: token}
	if p.executionSessions == nil {
		p.executionSessions = make(map[uint64]*executionBackend)
	}
	p.executionSessions[token.Allocation] = backend
	return backend, true
}

// ExecutionActive наблюдает живые tracked execution sessions. Это не
// доказательство освобождения locks и не заменяет exact RSM closure.
func (p *Probe) ExecutionActive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.executionSessions) != 0
}

func (p *Probe) forgetExecution(backend *executionBackend) {
	p.mu.Lock()
	delete(p.executionSessions, backend.token.Allocation)
	p.mu.Unlock()
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.pidfd >= 0 {
		_ = unix.Close(backend.pidfd)
		backend.pidfd = -1
	}
}

// DrainExecution останавливает новый допуск после реального lock timeout
// ordered apply. Отзываются только tracked experimental permissions.
func (p *Probe) DrainExecution(ctx context.Context, node *gcs.Service) {
	if p.Client == nil || !p.Client.ExecutionTrial {
		return
	}
	p.mu.Lock()
	p.executionDrain = true
	backends := make([]*executionBackend, 0, len(p.executionSessions))
	for _, backend := range p.executionSessions {
		backends = append(backends, backend)
	}
	p.mu.Unlock()
	for _, backend := range backends {
		backend.mu.Lock()
		if backend.pidfd >= 0 && !backend.signaled {
			if err := node.RevokeExecution(ctx, backend.token); err == nil {
				err = unix.PidfdSendSignal(backend.pidfd, unix.SIGTERM, nil, 0)
				backend.signaled = err == nil
				if err == nil {
					p.Metrics.Add(observability.DomainTransitions, "revoke", 1)
				}
				if p.Logger != nil {
					p.Logger.Info("execution_revoke_delivery", "allocation", backend.token.Allocation, "error", err)
				}
			}
		}
		backend.mu.Unlock()
	}
}

func (p *Probe) ResumeExecution() {
	if p.Client == nil || !p.Client.ExecutionTrial {
		return
	}
	p.mu.Lock()
	p.executionDrain = false
	p.mu.Unlock()
}

type executionReserve struct {
	since      time.Time
	token      gcs.ExecutionToken
	previous   uint64
	postmaster int64
}

// resolveExecutionReserves повторяет точный intent до согласованного
// результата. Ни один backend не получал EXEC_READY для этого intent.
func (p *Probe) resolveExecutionReserves(ctx context.Context, node *gcs.Service) {
	for i := range p.executionReserves {
		gate := &p.executionReserveState[i]
		if !gate.CompareAndSwap(2, 3) {
			continue
		}
		pending := p.executionReserves[i]
		if pending.token.Domain != 0 {
			token, err := node.ResolveExecutionReserve(ctx, pending.token, pending.previous, pending.postmaster)
			switch {
			case err == nil:
				p.rememberExecutionClosure(token)
				p.executionReserves[i] = executionReserve{}
			case foundation.Classify(err) == "stale_execution", foundation.Classify(err) == "stale_generation",
				foundation.Classify(err) == "execution_occupied":
				p.executionReserves[i] = executionReserve{}
			}
		}
		if p.executionReserves[i].token.Domain == 0 {
			p.Metrics.Observe("reserve_pending", time.Since(pending.since))
			gate.Store(0)
		} else {
			gate.Store(2)
		}
	}
}

// Один владелец на домен. 0 — свободно, 1 — reserve, 2 — неизвестный
// результат, 3 — exact resolve. Длительных ожиданий на mutex нет.
func (p *Probe) reserveExecution(ctx context.Context, node *gcs.Service, token gcs.ExecutionToken, postmaster int64, split bool) (gcs.ExecutionToken, error) {
	i := token.Domain - 1
	gate := &p.executionReserveState[i]
	result := "local_busy"
	defer func() {
		if split {
			p.Metrics.Add(observability.ReserveOne+observability.Metric(i), result, 1)
			if p.Logger != nil && result != "reserved" {
				p.Logger.Info("execution_reserve_refused", "member", token.Owner.Member, "domain", token.Domain, "result", result)
			}
		}
	}()
	// Не читаем intent, пока им владеет другой поток.
	if state := gate.Load(); state != 0 || !gate.CompareAndSwap(0, 1) {
		if state >= 2 {
			result = "pending_unknown"
		}
		return gcs.ExecutionToken{}, foundation.Wrap("execution_occupied", "adapter.reserve", nil)
	}
	defer func() {
		if p.executionReserves[i].token.Domain != 0 {
			gate.Store(2)
		} else {
			gate.Store(0)
		}
	}()
	markAdmission(ctx, "boundary", token.Domain, 0, nil)
	previous, err := node.ExecutionDomainBoundary(ctx, token.Owner, token.Domain)
	markAdmission(ctx, "boundary_done", 0, 0, err)
	if err != nil {
		result = "other"
		if foundation.Classify(err) == "execution_occupied" {
			result = "boundary_occupied"
		}
		return gcs.ExecutionToken{}, err
	}
	if budgetLeft(ctx, false) <= 0 {
		result = "budget"
		return gcs.ExecutionToken{}, foundation.Wrap("reserve_budget", "adapter.reserve", nil)
	}
	markAdmission(ctx, "reserve", 0, 0, nil)
	allocated, err := node.ReserveExecutionAt(ctx, token, previous, postmaster)
	markAdmission(ctx, "reserve_done", 0, allocated.Allocation, err)
	result = "reserved"
	if err != nil {
		switch foundation.Classify(err) {
		case foundation.UnknownCommandOutcome:
			result = "unknown"
			if split {
				p.executionReserves[i] = executionReserve{time.Now(), token, previous, postmaster}
			}
		case "execution_occupied":
			result = "agreed_occupied"
		case "stale_producer", "stale_execution", "stale_generation":
			result = "authority"
		case "execution_unavailable":
			result = "unavailable"
		default:
			result = "other"
		}
	}
	return allocated, err
}

// HasExecutionClosureEvidence проверяет только сохранённый exact token.
// Возраст или состояние соединения не заменяют post-lock evidence.
func (p *Probe) HasExecutionClosureEvidence(token gcs.ExecutionToken) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, saved := range p.executionClosures {
		if saved == token {
			return true
		}
	}
	return false
}

// RetryExecutionClosures доводит уже полученное свидетельство освобождения
// locks через существующий цикл runtime. Неопределённый ответ не освобождает
// домен и не заменяет token новой попыткой.
func (p *Probe) RetryExecutionClosures(ctx context.Context, node *gcs.Service) {
	if p.Client == nil || !p.Client.ExecutionTrial || node == nil {
		return
	}
	p.resolveExecutionReserves(ctx, node)
	p.mu.Lock()
	pending := p.executionClosures
	p.mu.Unlock()
	for _, token := range pending {
		if token.Allocation == 0 {
			continue
		}
		i := token.Domain - 1
		single := node.CoalesceClosures()
		if single {
			p.mu.Lock()
			skip := p.closing[i] == token || p.executionClosures[i] != token
			if !skip {
				p.closing[i] = token
			}
			p.mu.Unlock()
			if skip {
				p.Metrics.Add(observability.ConsensusEvents, "duplicate_close", 1)
				continue
			}
		}
		failed := node.CloseExecution(ctx, token) != nil || p.dropClosureReply(token)
		if failed {
			if single {
				p.mu.Lock()
				if p.closing[i] == token {
					p.closing[i] = gcs.ExecutionToken{}
				}
				p.mu.Unlock()
			}
			continue
		}
		p.observeP123Close(ctx, node, token)
		p.mu.Lock()
		if single && p.closing[i] == token {
			p.closing[i] = gcs.ExecutionToken{}
		}
		if p.executionClosures[token.Domain-1] == token {
			p.executionClosures[token.Domain-1] = gcs.ExecutionToken{}
			if p.Logger != nil {
				p.Logger.Info("execution_closed_after_abort", "member", token.Owner.Member, "domain", token.Domain,
					"allocation", token.Allocation, "runtime", token.Runtime)
			}
		}
		p.mu.Unlock()
	}
}

// serveExecution привязывает intent к одному доверенному Unix connection.
// Backend получает право только после agreed reserve и execute.
func (p *Probe) serveExecution(ctx context.Context, conn *net.UnixConn, reader *bufio.Reader, fields []string) {
	if p.Client == nil || !p.Client.ExecutionTrial || !PeerUIDMatches(conn, p.Client.PeerUID) ||
		len(fields) < 4 || fields[2] != p.Scope.Database ||
		!p.Client.Scopes[gcs.TransactionScope{Database: fields[2], Principal: fields[3]}] {
		return
	}
	split := fields[1] == "EXEC_OPEN_SPLIT"
	var postmaster int64
	if split {
		if len(fields) != 5 {
			return
		}
		var err error
		postmaster, err = strconv.ParseInt(fields[4], 10, 64)
		if err != nil || postmaster <= 0 {
			return
		}
	} else if len(fields) != 4 {
		return
	}
	var observedAdmission time.Time
	if split && p.Metrics != nil {
		observedAdmission = time.Now()
		p.Metrics.Add(observability.AdmissionAttempts, "", 1)
		defer func() {
			if !observedAdmission.IsZero() {
				p.Metrics.Observe("admission", time.Since(observedAdmission))
			}
		}()
	}
	admit, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	node := p.Leader()
	if node == nil {
		if split {
			p.executionRefusal(conn, "no_leader", nil)
		}
		return
	}
	runtime := node.OperationalRuntime(p.Origin)
	if runtime == 0 {
		if split {
			p.executionRefusal(conn, "runtime_pending", nil)
		}
		return
	}
	queued := split && p.AdmissionCapacity > 0
	if split {
		admit = p.tracedOpen(admit, node, conn)

	}
	if split && !queued && !p.awaitExecutionAdmission(admit, conn, node, runtime) {
		return
	}

	p.mu.Lock()
	draining := p.executionDrain
	p.mu.Unlock()
	if draining {
		if split {
			p.executionRefusal(conn, "revoke_drain", nil)
		}
		return
	}
	token := gcs.ExecutionToken{Owner: p.Origin, Runtime: runtime}
	if _, err := rand.Read(token.Intent[:]); err != nil {
		return
	}
	if queued {
		admit = p.budgetContext(admit, node)
		var ok bool
		token, ok = p.queuedReserve(admit, conn, node, token, postmaster)
		if !ok {
			return
		}
		if p.blocked(conn, node, runtime, admit) {
			p.rememberExecutionClosure(token)
			return
		}
	} else {
		for domain := uint8(1); domain <= 2; domain++ {
			token.Domain = domain
			started := time.Now()
			allocated, err := p.reserveExecution(admit, node, token, postmaster, split)
			if split && p.Metrics != nil {
				p.Metrics.Observe("reserve", time.Since(started))
			}
			if foundation.Classify(err) == "execution_occupied" {
				continue
			}
			if err != nil {
				if split && foundation.Classify(err) == "execution_unavailable" {
					p.executionRefusal(conn, "reserve_readiness_changed", err)
				} else if split && p.Logger != nil {
					p.Logger.Info("execution_ipc_failure", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member, "phase", "reserve", "error", err)
				}
				return
			}
			token = allocated
			break
		}
		if token.Allocation == 0 {
			if split {
				p.executionRefusal(conn, "reserve_domains_changed", nil)
			} else {
				fmt.Fprintln(conn, "P9/1 EXEC_BUSY")
			}
			return
		}
	}
	if queued && budgetLeft(admit, true) <= 0 {
		p.rememberExecutionClosure(token)
		p.executionRefusal(conn, "execute_budget", nil)
		return
	}
	scope := gcs.TransactionScope{Database: fields[2], Principal: fields[3]}
	captureID := gcs.ExecutionCaptureID(p.OriginTrialCluster, scope, token)
	markAdmission(admit, "execute", token.Domain, token.Allocation, nil)
	execStart := time.Now()
	floor, err := node.ExecutePermission(admit, token)
	p.Metrics.Observe("execute_permission", time.Since(execStart))
	markAdmission(admit, "execute_done", 0, 0, err)
	if err != nil {
		if split {
			// До отправки EXEC_READY backend не мог начать исполнение.
			// Exact close безопасен и при потерянном ответе Execute.
			p.rememberExecutionClosure(token)
			if p.Logger != nil {
				p.Logger.Info("execution_ipc_failure", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member, "phase", "execute",
					"allocation", token.Allocation, "cleanup_queued", true, "error", err)
			}
			if queued {
				switch foundation.Classify(err) {
				case foundation.UnknownCommandOutcome:
					p.executionRefusal(conn, "execute_unknown", err)
				case "execution_unavailable":
					p.executionRefusal(conn, "execute_unavailable", err)
				}
			}
		}
		return
	}
	if queued && p.blocked(conn, node, runtime, admit) {
		p.rememberExecutionClosure(token)
		return
	}
	p.observeP123Reuse(admit, node, token)
	backend, tracked := p.trackExecution(conn, token)
	if !tracked {
		if queued {
			p.executionRefusal(conn, "revoke_drain", nil)
		}
		// Permission ещё неизвестно backend. Пользовательских effects нет.
		if split {
			p.rememberExecutionClosure(token)
		} else {
			_ = node.CloseExecution(admit, token)
		}
		return
	}
	defer p.forgetExecution(backend)
	identity := ""
	if split {
		identity = " " + string(captureID)
	}
	if n, err := fmt.Fprintf(conn, "P9/1 EXEC_READY %d %d %d %d %d %s %d%s\n", token.Domain, token.Allocation,
		token.Runtime, token.Owner.Member, token.Owner.Epoch, token.Owner.Generation, floor, identity); err != nil {
		if queued && n == 0 {
			p.rememberExecutionClosure(token)
		}
		return
	}
	if b := attempt(admit); b != nil && p.AdmissionMin < 0 && node.Status().Term == b.term {
		p.window.estimate(b.term, time.Since(b.start))
	}
	markAdmission(admit, "sent", 0, 0, nil)
	p.Metrics.Add(observability.DomainTransitions, "permission_sent", 1)
	if p.PostRetention != nil {
		p.PostRetention(false)
	}
	if p.Logger != nil {
		p.Logger.Info("execution_permission_issued", "member", token.Owner.Member, "domain", token.Domain,
			"allocation", token.Allocation, "runtime", token.Runtime, "floor", floor, "pidfd_available", backend.pidfd >= 0)
	}
	cancel()
	if !observedAdmission.IsZero() {
		p.Metrics.Observe("admission", time.Since(observedAdmission))
		observedAdmission = time.Time{}
	}
	executionStarted := time.Now()
	_ = conn.SetDeadline(time.Time{})
	var live gcs.TransactionOutcome
	var xid uint64
	firstFrame := true
	for {
		data, err := reader.ReadSlice('\n')
		if err != nil {
			// Закрытый socket не доказывает освобождения PostgreSQL locks.
			return
		}
		// Только первый ответ на этом отдельном trusted IPC. Backend
		// прерван внутри OPEN до разбора EXEC_READY и входа в executor.
		// EOF или неполный frame не означают отказ от права.
		if firstFrame && split && string(data) == "DECLINE_OPEN\n" {
			p.noteExecutionClosure(ctx, token)
			return
		}
		firstFrame = false
		line := strings.Fields(string(data))
		if split && len(line) == 4 && line[0] == "P7/1" && line[1] == "DECIDE" && live.ID != "" && xid == 0 {
			p.Metrics.Add(observability.DomainTransitions, "decision_pending", 1)
			xid = p.originDecision(ctx, conn, string(captureID), scope.Database, live, data, true, nil, backend.reads...)
			continue
		}
		if split && xid != 0 && string(data) == fmt.Sprintf("P9/1 COMPLETE %s %d\n", live.ID, xid) {
			started := time.Now()
			ack, done := context.WithTimeout(ctx, 4500*time.Millisecond)
			var progress remoteapply.ACKProgress
			if peer := p.Leader(); peer != nil {
				peer.WaitForReleaseHint(ack, live.ID)
			}
			confirmed := p.clientACK(ack, live.ID, &progress)
			waitError := ack.Err()
			p.Metrics.Observe("ack_evidence", time.Since(started))
			done()
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			replyStarted := time.Now()
			if !confirmed {
				p.Metrics.Add(observability.Unknown, "completion", 1)
				_, replyError := fmt.Fprintln(conn, "P9/1 UNKNOWN")
				if p.Logger != nil {
					details := []any{"allocation", token.Allocation, "transaction", live.ID, "xid", xid,
						"elapsed_us", time.Since(started).Microseconds(), "member", p.Origin.Member, "epoch", p.Origin.Epoch,
						"runtime", token.Runtime, "backend_pid", adapterBackendPID(conn), "grant_index", live.Grant.Index,
						"last_confirmed_stage", progress.Stage(), "wait_error", waitError, "reply_error", replyError}
					if progress.Position != 0 {
						details = append(details, "decision_position", progress.Position, "receipts", progress.ReceiptCount, "released", progress.Released)
					}
					p.Logger.Info("split_floor_completion_unconfirmed", details...)
				}
			} else {
				p.Metrics.Add(observability.Completion, "evidence", 1)
				_, err := fmt.Fprintf(conn, "P9/1 ACK %s %d\n", live.ID, xid)
				if err == nil {
					p.Metrics.Add(observability.Completion, "written", 1)
					p.Metrics.CompletionACK(int(token.Domain)-1, token.Allocation)
					if p.PostRetention != nil {
						p.PostRetention(true)
					}
				} else {
					p.Metrics.Add(observability.Completion, "write_failed", 1)
					p.Metrics.Add(observability.Unknown, "ipc_response", 1)
				}
				if p.Logger != nil {
					if err == nil {
						p.Logger.Info("split_floor_ack", "allocation", token.Allocation, "transaction", live.ID, "xid", xid)
					} else {
						p.Logger.Info("split_floor_ack_delivery_failed", "allocation", token.Allocation, "transaction", live.ID, "xid", xid, "error", err)
					}
				}
			}
			p.Metrics.Observe("ipc_response", time.Since(replyStarted))
			// COMPLETE доказывает освобождение локальных locks. Даже при
			// UNKNOWN сохраняем свидетельство, а RSM дождётся RELEASE.
			p.noteExecutionClosure(ctx, token)
			return
		}
		if len(line) != 2 && !(len(line) == 3 && (line[0] == "READ_CUT" || line[0] == "READ_KEY")) {
			return
		}
		var relations uint64
		var key int64
		if line[0] == "READ_KEY" {
			if !split || len(line) != 3 {
				return
			}
			key, err = strconv.ParseInt(line[2], 10, 64)
			if err != nil {
				return
			}
		}
		if line[0] == "READ_CUT" {
			if len(line) != 3 {
				return
			}
			relations, err = strconv.ParseUint(line[2], 10, 2)
			if err != nil || relations == 0 {
				return
			}
		}
		value, err := strconv.ParseUint(line[1], 10, 64)
		if err != nil {
			return
		}
		switch line[0] {
		case "FINALIZE":
			p.Metrics.Add(observability.DomainTransitions, "finalize", 1)
			if !split || live.ID != "" || uint32(value) < 3 || len(backend.reads) == 0 {
				return
			}
			started := time.Now()
			p.Metrics.Observe("execution", started.Sub(executionStarted))
			request, done := context.WithTimeout(ctx, 2500*time.Millisecond)
			leader := p.Leader()
			if leader != nil {
				live, err = p.awaitExecutionFinalization(request, conn, leader, scope, token, value)
			}
			p.Metrics.Observe("grant", time.Since(started))
			done()
			if leader == nil || err != nil || live.ID != captureID || live.SplitFloor.Execution != token ||
				live.SplitFloor.FullTransactionID != value || live.MaterialFloor() != floor {
				reason := string(foundation.Classify(err))
				if leader == nil {
					reason = "no_leader"
				} else if errors.Is(err, context.DeadlineExceeded) {
					reason = "timeout"
				}
				p.Metrics.Add(observability.FinalizationFailures, reason, 1)
				if p.Logger != nil {
					p.Logger.Info("split_floor_finalize_failed", "member", p.Origin.Member, "allocation", token.Allocation,
						"elapsed_us", time.Since(started).Microseconds(), "reason", string(foundation.Classify(err)), "error", err)
				}
				fmt.Fprintln(conn, "P9/1 EXEC_STALE")
				continue
			}
			if p.Logger != nil {
				p.Logger.Info("split_floor_finalize_granted", "member", p.Origin.Member, "allocation", token.Allocation,
					"elapsed_us", time.Since(started).Microseconds(), "predecessor", live.RequiredWatermark)
			}
			p.clientAttempts.Add(1)
			defer p.clientAttempts.Add(-1)
			if live.VariantB {
				proof := live.PendingPredecessor.Receipt
				fmt.Fprintf(conn, "P9/1 FINALIZED_B %d %d %d %x\n",
					live.Grant.Index, live.RequiredWatermark, proof.DecisionIndex, proof.Fingerprint)
			} else {
				fmt.Fprintf(conn, "P9/1 FINALIZED %d %d\n", live.Grant.Index, live.RequiredWatermark)
			}
		case "READ", "READ_CUT", "READ_KEY":
			p.Metrics.Add(observability.DomainTransitions, "sql_observed", 1)
			node = p.Leader()
			if node == nil {
				fmt.Fprintln(conn, "P9/1 EXEC_STALE")
				continue
			}
			read, done := context.WithTimeout(ctx, 2500*time.Millisecond)
			var evidence gcs.ReadAuthority
			if split && len(backend.reads) == 0 && value > floor {
				err = p.awaitExecutionCut(read, conn, node, token, value)
			}
			if err == nil {
				evidence, err = node.ReadExecutionAuthority(read, p.OriginTrialCluster, token, value)
			}
			done()
			if err != nil {
				if split && p.Logger != nil {
					p.Logger.Info("execution_read_refused", "member", p.Origin.Member, "allocation", token.Allocation,
						"cut", value, "reason", string(foundation.Classify(err)), "error", err)
				}
				fmt.Fprintln(conn, "P9/1 EXEC_STALE")
				continue
			}
			recorded := true
			if line[0] == "READ_KEY" {
				recorded = backend.addReadDependency(writeset.ReadDependency{Relation: 1, ID: key, Cut: evidence.Floor})
			}
			for i := range 2 {
				if relations&(1<<i) != 0 {
					recorded = backend.addReadDependency(writeset.ReadDependency{Relation: uint8(i + 1), WholeRelation: true, Cut: evidence.Floor}) && recorded
				}
			}
			if !recorded {
				fmt.Fprintln(conn, "P9/1 EXEC_STALE")
				continue
			}
			if _, err := fmt.Fprintf(conn, "P9/1 EXEC_READ %d %d\n", evidence.Runtime, evidence.Floor); err != nil {
				// Отмена READ может опередить запись ответа. Ошибка записи
				// не исключает уже отправленный post-lock frame.
				if deadline, ok := read.Deadline(); ok && live.ID == "" && xid == 0 && readAbortAfterFailedReply(conn, reader, deadline, token.Allocation) {
					if p.Logger != nil {
						p.Logger.Info("execution_abort_after_failed_read_reply", "member", token.Owner.Member, "allocation", token.Allocation)
					}
					p.noteExecutionClosure(ctx, token)
				}
				return
			}
		case "AFTER_ABORT":
			if value != token.Allocation {
				return
			}
			if live.ID != "" && xid == 0 {
				// Только exact resolve согласованного grant. Immutable COMMIT
				// этот переход не отменяет даже после потери ответа Decide.
				if node := p.Leader(); node != nil {
					cleanup, done := context.WithTimeout(ctx, time.Second)
					_, _ = node.Transact(cleanup, gcs.CommandID("split-resolve-"+string(live.ID)),
						gcs.TransactionRequest{Operation: gcs.ResolveTransaction, ID: live.ID, Origin: token.Owner, Token: live.Grant})
					done()
				}
			}
			p.noteExecutionClosure(ctx, token)
			return
		default:
			return
		}
	}
}

func (p *Probe) rememberExecutionClosure(token gcs.ExecutionToken) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.executionClosures[token.Domain-1].Allocation <= token.Allocation {
		p.executionClosures[token.Domain-1] = token
	}
}

// noteExecutionClosure принимает свидетельство от того же backend после locks.
func (p *Probe) noteExecutionClosure(ctx context.Context, token gcs.ExecutionToken) {
	p.Metrics.Add(observability.DomainTransitions, "post_lock", 1)
	p.rememberExecutionClosure(token)
	closeCtx, done := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer done()
	p.RetryExecutionClosures(closeCtx, p.Leader())
}

// addReadDependency хранит самый ранний доказанный cut для этого footprint.
func (b *executionBackend) addReadDependency(next writeset.ReadDependency) bool {
	for i, old := range b.reads {
		if old.Relation == next.Relation && old.WholeRelation == next.WholeRelation && old.ID == next.ID && old.Shard == next.Shard {
			b.reads[i].Cut = min(old.Cut, next.Cut)
			return true
		}
	}
	if len(b.reads) >= writeset.MaxReadDependencies {
		return false
	}
	b.reads = append(b.reads, next)
	return true
}

// awaitExecutionCut ждёт RELEASE только для первого неизменного снимка.
// Согласованное READ выполняется после ожидания и проверяет exact cut.
func (p *Probe) awaitExecutionCut(ctx context.Context, conn *net.UnixConn, node *gcs.Service, token gcs.ExecutionToken, cut uint64) error {
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		if p.Leader() != node || node.OperationalRuntime(token.Owner) != token.Runtime || adapterPeerClosed(conn) {
			return foundation.Wrap(foundation.StaleState, "adapter.execution.cut", nil)
		}
		state, err := node.ExecutionAdmission(ctx, token.Owner, token.Runtime)
		if err != nil {
			return err
		}
		if state.Floor >= cut {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// awaitExecutionFinalization повторяет запрос только после доказанного
// admission_occupied. UNKNOWN не даёт права на новую попытку Decide.
func (p *Probe) awaitExecutionFinalization(ctx context.Context, conn *net.UnixConn, node *gcs.Service, scope gcs.TransactionScope, token gcs.ExecutionToken, xid uint64) (gcs.TransactionOutcome, error) {
	p.Metrics.Add(observability.FinalizeEvents, "candidate", 1)
	if os.Getenv("MMDB_BACKEND_TRACE") == "1" && p.Logger != nil {
		st := node.Status()
		p.Logger.Info("finalize_candidate", "origin", token.Owner.Member, "epoch", token.Owner.Epoch, "allocation", token.Allocation, "runtime", token.Runtime, "domain", token.Domain, "xid", xid, "term", st.Term, "leader", st.Leader, "mode", p.FinalizeMode)
	}
	if os.Getenv("MMDB_P123_COMPLETION_TRACE") != "1" {
		return p.finalizeWithRetry(ctx, conn, node, scope, token, xid, nil)
	}
	started := time.Now()
	reasons := make(map[foundation.Kind]int)
	out, err := p.finalizeWithRetry(ctx, conn, node, scope, token, xid, reasons)
	if p.Logger != nil {
		p.Logger.Info("pending_finalization_wait", "member", token.Owner.Member, "allocation", token.Allocation,
			"result", foundation.Classify(err), "reasons", reasons, "elapsed_us", time.Since(started).Microseconds())
	}
	return out, err
}

func (p *Probe) finalizeWithRetry(ctx context.Context, conn *net.UnixConn, node *gcs.Service,
	scope gcs.TransactionScope, token gcs.ExecutionToken, xid uint64, refusals map[foundation.Kind]int) (gcs.TransactionOutcome, error) {
	if p.FinalizeMode == "fair" {
		return p.fairFinalize(ctx, conn, node, scope, token, xid, refusals)
	}
	if p.FinalizeMode == "event" {
		return p.waitFinalizationChange(ctx, conn, node, scope, token, xid, foundation.Wrap("timeout", "adapter.finalize.wait", nil), refusals)
	}
	out, err := p.observedFinalize(ctx, conn, node, scope, token, xid)
	if code := foundation.Classify(err); refusals != nil && code != "" {
		refusals[code]++
	}
	if code := foundation.Classify(err); !retryableFinalization(code) {
		return out, err
	}
	if node.FinalizationNotifications() {
		return p.waitFinalizationChange(ctx, conn, node, scope, token, xid, err, refusals)
	}
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return gcs.TransactionOutcome{}, err
		case <-tick.C:
		}
		if p.Leader() != node || node.OperationalRuntime(token.Owner) != token.Runtime || adapterPeerClosed(conn) {
			return gcs.TransactionOutcome{}, foundation.Wrap(foundation.StaleState, "adapter.execution.finalization", nil)
		}
		state, observeErr := node.ExecutionAdmission(ctx, token.Owner, token.Runtime)
		if observeErr != nil {
			return gcs.TransactionOutcome{}, observeErr
		}
		if state.Finalizer != 0 || state.ReadyPublication {
			continue
		}
		p.Metrics.Add(observability.FinalizeEvents, "retry", 1)
		out, err = p.observedFinalize(ctx, conn, node, scope, token, xid)
		if code := foundation.Classify(err); refusals != nil && code != "" {
			refusals[code]++
		}
		if code := foundation.Classify(err); !retryableFinalization(code) {
			return out, err
		}
	}
}

// Подсказка из локального RSM только откладывает лишнюю проверку.
func (p *Probe) waitFinalizationChange(ctx context.Context, conn *net.UnixConn, node *gcs.Service,
	scope gcs.TransactionScope, token gcs.ExecutionToken, xid uint64, last error, refusals map[foundation.Kind]int) (gcs.TransactionOutcome, error) {
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	var wakeups, fallback, checks int
	traceSubscribe := os.Getenv("MMDB_P123_COMPLETION_TRACE") == "1"
	if p.Logger != nil {
		eventName := "p12_witness_wait"
		if p.FinalizeMode == "event" || p.FinalizeMode == "fair" {
			eventName = "finalize_event_wait"
		}
		defer func() {
			p.Logger.Info(eventName, "member", token.Owner.Member, "allocation", token.Allocation,
				"wakeups", wakeups, "fallback", fallback, "authoritative_rechecks", checks)
		}()
	}
	for ctx.Err() == nil {
		if p.Leader() != node || node.OperationalRuntime(token.Owner) != token.Runtime || adapterPeerClosed(conn) {
			return gcs.TransactionOutcome{}, foundation.Wrap(foundation.StaleState, "adapter.execution.finalization", nil)
		}
		changed, err := node.ExecutionFinalizationWait(ctx, token)
		if err != nil {
			return gcs.TransactionOutcome{}, err
		}
		if changed != nil {
			if traceSubscribe && p.Logger != nil {
				p.Logger.Info("p12_witness_subscribed", "member", token.Owner.Member, "allocation", token.Allocation)
				traceSubscribe = false
			}
			select {
			case <-changed:
				wakeups++
			case <-tick.C:
				fallback++
			case <-ctx.Done():
				return gcs.TransactionOutcome{}, last
			}
			continue
		}
		if checks > 0 || node.FinalizationNotifications() {
			p.Metrics.Add(observability.FinalizeEvents, "retry", 1)
		}
		checks++
		out, err := p.observedFinalize(ctx, conn, node, scope, token, xid)
		code := foundation.Classify(err)
		if refusals != nil && code != "" {
			refusals[code]++
		}
		if !retryableFinalization(code) {
			return out, err
		}
		last = err
		// После гонки с RSM даём локальному срезу продвинуться.
		select {
		case <-tick.C:
			fallback++
		case <-ctx.Done():
			return gcs.TransactionOutcome{}, last
		}
	}
	return gcs.TransactionOutcome{}, last
}

// Повтор ограничен отказами, которые RSM отличает от UNKNOWN.
func retryableFinalization(code foundation.Kind) bool {
	switch code {
	case "admission_occupied", "ready_publication_occupied", "pending_predecessor_unproven",
		"pending_capacity", "pending_frontier_changed", "pending_origin_occupied":
		return true
	}
	return false
}

func (p *Probe) executionRefusal(conn *net.UnixConn, reason string, err error) {
	if p.Metrics != nil {
		metricReason := reason
		if strings.HasSuffix(reason, "_waiter_occupied") {
			metricReason = "waiter_occupied"
		} else if reason == "" && errors.Is(err, context.DeadlineExceeded) {
			metricReason = "timeout"
		}
		p.Metrics.Add(observability.AdmissionRefusals, metricReason, 1)
	}
	if p.Logger != nil {
		p.Logger.Info("execution_admission_refused", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member, "reason", reason, "error", err)
	}
	fmt.Fprintln(conn, "P9/1 EXEC_BUSY")
}

// Ожидание предшествует резервированию и пользовательскому snapshot.
// Лимит ожидания соответствует числу execution domains этого voter.
func (p *Probe) awaitExecutionAdmission(ctx context.Context, conn *net.UnixConn, node *gcs.Service, runtime uint64) bool {
	observation := gcs.ExecutionAdmissionState{}
	reason := ""
	first := ""
	started := time.Now()
	waiting := false
	defer func() {
		if waiting {
			p.Metrics.Observe("admission_wait", time.Since(started))
			p.executionAdmissionWaits.Add(-1)
			if p.Logger != nil {
				p.Logger.Info("execution_admission_wait", "backend_pid", adapterBackendPID(conn), "member", p.Origin.Member,
					"first_reason", first, "last_reason", reason, "elapsed_us", time.Since(started).Microseconds(),
					"release", observation.Floor, "ready_floor", observation.ReadyFloor, "active", observation.Active,
					"revoked", observation.Revoked, "reserved", observation.Reserved, "finalizer", observation.Finalizer)
			}
		}
	}()
	for {
		if adapterPeerClosed(conn) {
			return false
		}
		if ctx.Err() != nil {
			p.executionRefusal(conn, reason, ctx.Err())
			return false
		}
		if p.Leader() != node || node.OperationalRuntime(p.Origin) != runtime {
			p.executionRefusal(conn, "runtime_changed", nil)
			return false
		}
		if p.RetentionAdmissionHeld != nil && p.RetentionAdmissionHeld() {
			p.executionRefusal(conn, "retention_hard", nil)
			return false
		}
		var err error
		observation, err = node.ExecutionAdmission(ctx, p.Origin, runtime)
		if err != nil {
			p.executionRefusal(conn, "admission_observation", err)
			return false
		}
		reason = observation.Reason
		if p.RetentionPreparing != nil && p.RetentionPreparing() {
			reason = "retention_soft"
		}
		switch reason {
		case "":
			return true
		case "retention_soft", "delivery_pending", "readiness_pending", "readiness_below_release", "readiness_above_release",
			"execution_domains_full", "revoked_pending_closure":
		default:
			p.executionRefusal(conn, reason, nil)
			return false
		}
		if !waiting {
			if p.executionAdmissionWaits.Add(1) > int32(len(p.executionReserves)) {
				p.executionAdmissionWaits.Add(-1)
				p.executionRefusal(conn, reason+"_waiter_occupied", nil)
				return false
			}
			waiting, first = true, reason
			p.Metrics.Add(observability.AdmissionWaitReasons, reason, 1)
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Локальная трасса вызова. Порядок прихода не заменяет порядок apply.
func (p *Probe) observedFinalize(ctx context.Context, conn *net.UnixConn, node *gcs.Service, scope gcs.TransactionScope, token gcs.ExecutionToken, xid uint64) (gcs.TransactionOutcome, error) {
	p.Metrics.Add(observability.FinalizeEvents, "call", 1)
	start := time.Now()
	remote := node.Status().Role == "StateFollower"
	out, err := node.FinalizeExecution(ctx, scope, token, xid)
	if remote {
		p.Metrics.Observe("finalize_forwarded", time.Since(start))
	}
	if err == nil && out.Grant.Index != 0 {
		p.Metrics.Add(observability.FinalizeEvents, "grant", 1)
	}
	if os.Getenv("MMDB_BACKEND_TRACE") == "1" && p.Logger != nil {
		p.Logger.Info("execution_finalize_probe", "member", token.Owner.Member, "allocation", token.Allocation, "backend_pid", adapterBackendPID(conn), "elapsed_us", time.Since(start).Microseconds(), "grant", out.Grant.Index, "result", foundation.Classify(err))
	}
	return out, err
}

// Единственный допустимый вход после ошибки записи до FINALIZE.
// Ограничиваем чтение исходным deadline READ, не принимаем EOF за closure.
func readAbortAfterFailedReply(conn *net.UnixConn, reader *bufio.Reader, deadline time.Time, allocation uint64) bool {
	if allocation == 0 || conn.SetReadDeadline(deadline) != nil {
		return false
	}
	frame, err := reader.ReadSlice('\n')
	return err == nil && string(frame) == fmt.Sprintf("AFTER_ABORT %d\n", allocation)
}
