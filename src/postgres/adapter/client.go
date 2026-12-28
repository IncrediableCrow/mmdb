package adapter

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/remoteapply"
)

// ClientTrial описывает доверенный Unix bridge отдельного артефакта.
// Scope берётся из catalog labels аутентифицированного backend PostgreSQL.
type ClientTrial struct {
	PeerUID            uint32
	Scopes             map[gcs.TransactionScope]bool
	PostgreSQL         remoteapply.Config
	Transparent        bool
	ExactReadAuthority bool
	ExecutionTrial     bool
}

func clientHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(b) == s
}

func clientCommand(domain string, key gcs.TransactionKey, qualifier string) string {
	data, _ := json.Marshal([]any{key, qualifier})
	return fmt.Sprintf("p9-%s-%x", domain, sha256.Sum256(data))
}

// PeerUIDMatches сверяет UID соединения через ядро Linux.
func PeerUIDMatches(conn *net.UnixConn, uid uint32) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var authorized bool
	err = raw.Control(func(fd uintptr) {
		credentials, err := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
		authorized = err == nil && credentials.Uid == uid
	})
	return err == nil && authorized
}

type clientOutcome struct {
	GlobalID   protocol.TransactionID `json:"global_id,omitempty"`
	Decision   string                 `json:"decision"`
	Completion string                 `json:"completion"`
	Reason     string                 `json:"reason,omitempty"`
	Sequence   uint64                 `json:"sequence,omitempty"`
}

func (p *Probe) serveClient(ctx context.Context, conn *net.UnixConn, reader *bufio.Reader, fields []string) {
	write := func(s string) { _, _ = fmt.Fprintln(conn, "P9/1 "+s) }
	if !PeerUIDMatches(conn, p.Client.PeerUID) {
		return
	}
	if len(fields) < 5 || !clientHex(fields[3], 32) || !clientHex(fields[4], 32) {
		write("INVALID")
		return
	}
	key := gcs.TransactionKey{Scope: gcs.TransactionScope{Database: fields[2], Principal: fields[3]}, Key: fields[4]}
	if !p.Client.Scopes[key.Scope] {
		write("PRINCIPAL")
		return
	}
	request, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	node := p.Leader()
	switch fields[1] {
	case "FRESH":
		if len(fields) != 6 || !p.Client.Transparent || key.Scope.Database != p.Scope.Database {
			write("INVALID")
			return
		}
		if !p.AtomicAUTO {
			write("LEGACY")
			return
		}
		ms, err := strconv.ParseUint(fields[5], 10, 16)
		if err != nil || ms == 0 || ms > 2500 {
			write("INVALID")
			return
		}
		wait, stop := context.WithTimeout(request, time.Duration(ms)*time.Millisecond)
		defer stop()
		p.awaitAdmissionFreshness(wait, node, conn, write)
	case "READ2":
		if len(fields) != 10 || !p.Client.ExactReadAuthority || !p.Client.Transparent ||
			key.Scope.Database != p.Scope.Database || fields[6] != p.Origin.Generation || node == nil {
			write("READ_UNAVAILABLE")
			return
		}
		floor, floorErr := strconv.ParseUint(fields[5], 10, 64)
		expected, runtimeErr := strconv.ParseUint(fields[7], 10, 64)
		if floorErr != nil || runtimeErr != nil {
			write("READ_UNAVAILABLE")
			return
		}
		index, indexErr := strconv.ParseUint(fields[9], 10, 64)
		grant := gcs.GrantToken{}
		if indexErr != nil || index == 0 && fields[8] != "-" || index != 0 && !clientHex(fields[8], 64) {
			write("READ_UNAVAILABLE")
			return
		}
		if index != 0 {
			grant = gcs.GrantToken{ID: protocol.TransactionID(fields[8]), Origin: p.Origin, Index: index}
		}
		evidence, err := node.ReadClientAuthority(request, p.OriginTrialCluster, p.Origin, floor, expected, grant)
		switch foundation.Classify(err) {
		case "":
			write(fmt.Sprintf("READ2_READY %d %d %s %d %d %d", evidence.Origin.Member, evidence.Origin.Epoch,
				evidence.Origin.Generation, evidence.Runtime, evidence.Floor, evidence.EvidenceVersion))
		case foundation.StaleState:
			write("NOT_READY")
		case "participant_draining":
			write("READ_DRAINING")
		default:
			write("READ_UNAVAILABLE")
		}
	case "READ":
		if len(fields) != 7 || !p.Client.Transparent || key.Scope.Database != p.Scope.Database ||
			fields[6] != p.Origin.Generation {
			write("READ_UNAVAILABLE")
			return
		}
		floor, err := strconv.ParseUint(fields[5], 10, 64)
		if err != nil || node == nil {
			write("READ_UNAVAILABLE")
			return
		}
		switch foundation.Classify(node.ReadClientFloor(request, p.Origin, floor)) {
		case "":
			write("READ_READY")
		case foundation.StaleState:
			write("NOT_READY")
		case "participant_draining":
			write("READ_DRAINING")
		default:
			write("READ_UNAVAILABLE")
		}
	case "REGISTER":
		if len(fields) != 6 || !clientHex(fields[5], 64) || fields[5] == fmt.Sprintf("%064d", 0) {
			write("INVALID")
			return
		}
		if node == nil {
			write("UNKNOWN")
			return
		}
		var intent [32]byte
		_, _ = hex.Decode(intent[:], []byte(fields[5]))
		out, err := node.Transact(request, gcs.CommandID(clientCommand("register", key, fields[5])), gcs.TransactionRequest{
			Operation: gcs.RegisterTransaction, Key: key, Intent: intent,
		})
		switch foundation.Classify(err) {
		case "":
			write("REGISTERED " + string(out.ID))
		case "conflicting_key":
			write("CONFLICT")
		case "capacity_exceeded":
			write("ADMISSION")
		default:
			write("UNKNOWN")
		}
	case "LOOKUP":
		if len(fields) != 5 {
			write("INVALID")
			return
		}
		out := clientOutcome{Decision: "UNKNOWN", Completion: "UNKNOWN"}
		if node != nil {
			d, found, err := node.LookupOutcome(request, key.Scope, key.Key, "")
			if err == nil && !found {
				out.Decision, out.Completion = "NOT_FOUND", "NONE"
			} else if err == nil {
				out = clientOutcome{d.ID, string(d.Decision), "PENDING", d.Reason, d.Sequence}
				if d.Decision == "" {
					out.Decision = "UNDECIDED"
				}
				if d.Released {
					out.Completion = "RELEASED"
				}
			}
		}
		body, _ := json.Marshal(out)
		write("OUTCOME " + string(body))
	case "CLAIM", "AUTO":
		automatic := fields[1] == "AUTO"
		nonce := fields[4]
		if automatic {
			if len(fields) != 5 || !p.Client.Transparent {
				write("INVALID")
				return
			}
			// Пространство внутренней identity отделено от клиентских hex-ключей.
			key.Key = "auto-" + nonce
		} else if len(fields) == 6 && clientHex(fields[5], 32) {
			nonce = fields[5]
		} else {
			write("INVALID")
			return
		}
		if key.Scope.Database != p.Scope.Database || p.Client.PostgreSQL.Database != p.Scope.Database ||
			p.Client.PostgreSQL.Origin != p.Origin || p.Client.PostgreSQL.Cluster != p.OriginTrialCluster {
			write("PRINCIPAL")
			return
		}
		if node == nil {
			write("UNKNOWN")
			return
		}
		p.clientClaim(ctx, request, node, conn, reader, key, nonce, automatic)
	default:
		write("INVALID")
	}
}

// awaitAdmissionFreshness не держит guard и не отправляет Raft proposals.
// Ожидание ограничено существующим бюджетом запроса Unix adapter.
func (p *Probe) awaitAdmissionFreshness(ctx context.Context, node *gcs.Service, conn *net.UnixConn, write func(string)) {
	if node == nil {
		write("NOT_READY")
		return
	}
	runtime := node.OperationalRuntime(p.Origin)
	if runtime == 0 {
		write("NOT_READY")
		return
	}
	// На участнике одна ожидающая попытка, остальные слоты probe
	// остаются доступны существующим GRANT, ACK и обычным запросам.
	if !p.freshnessWait.CompareAndSwap(false, true) {
		write("ADMISSION")
		return
	}
	started := time.Now()
	pid := adapterBackendPID(conn)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	result := "NOT_READY"
	reason := "runtime_unavailable"
	defer func() {
		p.freshnessWait.Store(false)
		if p.Logger != nil {
			p.Logger.Debug("adapter_admission_wait", "member", p.Origin.Member, "runtime", runtime,
				"elapsed_ns", time.Since(started).Nanoseconds(), "result", result, "reason", reason)
		}
		if !adapterPeerClosed(conn) {
			write(result)
		}
	}()
	for ctx.Err() == nil && !adapterPeerClosed(conn) {
		if p.Leader() != node || node.OperationalRuntime(p.Origin) != runtime {
			result, reason = "NOT_READY", "runtime_changed"
			return
		}
		if p.RetentionAdmissionHeld != nil && p.RetentionAdmissionHeld() {
			result = "ADMISSION"
			reason = "maintenance"
			return
		}
		if p.RetentionPreparing != nil && p.RetentionPreparing() {
			result, reason = "ADMISSION", "retention_preparation"
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				continue
			}
		}
		result = "NOT_READY"
		var grant gcs.GrantToken
		if abandoned := p.abandoned.Load(); abandoned != nil && abandoned.Runtime == runtime {
			grant = abandoned.Grant
		}
		p.mu.Lock()
		previous := p.confirming[pid]
		p.mu.Unlock()
		closing := previous != nil && adapterPeerClosed(previous)
		ready, err := node.AdmissionFreshness(ctx, p.Origin, runtime, grant, closing)
		reason = string(foundation.Classify(err))
		switch reason {
		case "":
			if ready.ReleaseReceipt != "" && p.PublishReleasedGuard != nil {
				if err := p.PublishReleasedGuard(node, ready); err != nil {
					reason = "local_guard_pending"
					break
				}
			}
			result = "FRESH " + strconv.FormatUint(ready.Watermark, 10)
			return
		case "admission_occupied":
			result = "ADMISSION"
			return
		case "insufficient_watermark", "insufficient_healthy_participants", "admission_completing":
		default:
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// adapterPeerClosed сверяет EOF, сохраняя непрочитанные байты START.
func adapterPeerClosed(conn *net.UnixConn) bool {
	return adapterPeerEnded(conn, false)
}

// До отправки EXEC_READY клиент может только отказаться от OPEN.
// Любой преждевременный ввод прекращает выдачу ещё не переданного права.
func adapterPeerEnded(conn *net.UnixConn, opening bool) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return true
	}
	var closed bool
	err = raw.Control(func(fd uintptr) {
		var scratch [1]byte
		n, _, err := syscall.Recvfrom(int(fd), scratch[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		closed = err == nil && (n == 0 || opening) || err != nil && err != syscall.EAGAIN && err != syscall.EINTR
	})
	return err != nil || closed
}

func (p *Probe) abandonAutoRegistration(ctx context.Context, key gcs.TransactionKey, suffix string,
	proof [32]byte, grantRequested bool) {
	wait, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	for range 2 {
		leader := p.Leader()
		if leader == nil {
			return
		}
		out, found, err := leader.LookupOutcome(wait, key.Scope, key.Key, "")
		if err != nil || !found || out.Decision != "" {
			return
		}
		if out.Grant.Index != 0 {
			if grantRequested && out.Grant.Origin == p.Origin {
				// Backend ещё не получил GRANT. Закрываем выданный token прежним путём.
				_, _ = leader.Transact(wait, gcs.CommandID(suffix+"-close"), gcs.TransactionRequest{
					Operation: gcs.ResolveTransaction, ID: out.ID, Token: out.Grant, Origin: p.Origin,
				})
			}
			return
		}
		if proof == ([32]byte{}) {
			return
		}
		_, err = leader.Transact(wait, gcs.CommandID(suffix+"-cancel"), gcs.TransactionRequest{
			Operation: gcs.CancelUngrantedRegistration, ID: out.ID, Origin: p.Origin, CancellationProof: proof,
		})
		switch foundation.Classify(err) {
		case foundation.UnknownCommandOutcome, foundation.TemporaryUnavailable, "cancellation_state":
			// Повтор начинается со сверки agreed outcome и использует тот же command ID.
		default:
			return
		}
	}
}

// traceAdmissionRefusal сохраняет причину до свёртки в клиентский SQLSTATE.
func (p *Probe) traceAdmissionRefusal(phase, response, reason string) {
	if p.Logger != nil {
		p.Logger.Debug("adapter_admission_refusal", "phase", phase, "response", response, "reason", reason,
			"member", p.Origin.Member, "epoch", p.Origin.Epoch, "generation", p.Origin.Generation)
	}
}

// traceClientReply связывает отказ или потерю ответа с внутренней
// попыткой и GRANT, не записывая SQL, MWS или principal клиента.
func adapterBackendPID(conn *net.UnixConn) int32 {
	var pid int32
	if raw, rawErr := conn.SyscallConn(); rawErr == nil {
		_ = raw.Control(func(fd uintptr) {
			if peer, peerErr := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED); peerErr == nil {
				pid = peer.Pid
			}
		})
	}
	return pid
}

func (p *Probe) traceClientReply(conn *net.UnixConn, phase, correlation string, live gcs.TransactionOutcome, err error) {
	switch phase {
	case "grant_confirm":
		p.Metrics.Add(observability.Unknown, "grant", 1)
	case "admission":
		p.Metrics.Add(observability.Unknown, "reserve", 1)
	case "ack_evidence":
		p.Metrics.Add(observability.Unknown, "completion", 1)
	case "ack_write":
		p.Metrics.Add(observability.Unknown, "ipc_response", 1)
	case "decision_lookup", "decision_authority":
		p.Metrics.Add(observability.Unknown, phase, 1)
	}
	if p.Logger == nil {
		return
	}
	p.Logger.Info("adapter_outcome_uncertain", "phase", phase, "correlation", correlation, "backend_pid", adapterBackendPID(conn),
		"member", p.Origin.Member, "epoch", p.Origin.Epoch, "generation", p.Origin.Generation,
		"transaction", live.ID, "grant_index", live.Grant.Index, "allocation", live.SplitFloor.Execution.Allocation, "runtime", live.SplitFloor.Execution.Runtime, "original_xid", live.SplitFloor.FullTransactionID, "failure", foundation.Classify(err))
}

func (p *Probe) clientClaim(ctx, request context.Context, node *gcs.Service, conn *net.UnixConn, reader *bufio.Reader, key gcs.TransactionKey, nonce string, automatic bool) {
	write := func(s string) { _, _ = fmt.Fprintln(conn, "P9/1 "+s) }
	suffix := clientCommand("claim", key, nonce)
	var live gcs.TransactionOutcome
	var err error
	if automatic && p.AtomicAUTO {
		// Только новая попытка. Обязательства ранее выданного GRANT
		// продолжают обслуживаться обычным путём.
		if (p.RetentionAdmissionHeld != nil && p.RetentionAdmissionHeld()) ||
			(p.RetentionPreparing != nil && p.RetentionPreparing()) {
			p.traceAdmissionRefusal("retention", "ADMISSION", "maintenance")
			write("ADMISSION")
			return
		}
		if request.Err() != nil || adapterPeerClosed(conn) {
			return
		}
		if pid := adapterBackendPID(conn); pid != 0 {
			// Новый FRESH того же backend может застать закрытый socket,
			// пока прежний adapter ещё выясняет точный исход admission.
			p.mu.Lock()
			if p.confirming == nil {
				p.confirming = make(map[int32]*net.UnixConn)
			}
			p.confirming[pid] = conn
			p.mu.Unlock()
			defer func() {
				p.mu.Lock()
				if p.confirming[pid] == conn {
					delete(p.confirming, pid)
				}
				p.mu.Unlock()
			}()
		}
		intent := sha256.Sum256([]byte("mmdb-auto-v1\x00" + nonce))
		if p.ObserveAtomic != nil {
			p.ObserveAtomic("atomic-admission.before")
		}
		admission := gcs.TransactionRequest{Operation: gcs.RegisterAndAdmit, Key: key, Intent: intent, Origin: p.Origin}
		live, err = node.AtomicOperation(request, admission)
		if err != nil {
			switch foundation.Classify(err) {
			case "stale_grant":
				p.traceClientReply(conn, "atomic_admission_stale_grant", suffix, live, err)
				write("DUPLICATE")
			case "stale_generation", "stale_epoch", "insufficient_watermark", "participant_draining", "insufficient_healthy_participants":
				p.traceAdmissionRefusal("atomic-admission", "NOT_READY", string(foundation.Classify(err)))
				write("NOT_READY")
			case "admission_occupied", "capacity_exceeded", "retry_slot_occupied":
				p.traceAdmissionRefusal("atomic-admission", "ADMISSION", string(foundation.Classify(err)))
				write("ADMISSION")
			default:
				p.traceClientReply(conn, "admission", suffix, live, err)
				write("UNKNOWN")
				if foundation.Classify(err) == foundation.UnknownCommandOutcome {
					wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
					if leader := p.Leader(); leader != nil {
						_ = leader.AbandonOperationalAdmission(wait, admission)
					}
					cancel()
				}
			}
			return
		}
		if p.ObserveAtomic != nil {
			p.ObserveAtomic("atomic-admission.grant")
		}
	} else {
		abandon, grantRequested := false, false
		if automatic {
			var proof [32]byte
			if _, err := rand.Read(proof[:]); err != nil {
				write("UNKNOWN")
				return
			}
			defer func() {
				if abandon {
					p.abandonAutoRegistration(ctx, key, suffix, proof, grantRequested)
				}
			}()
			intent := sha256.Sum256([]byte("mmdb-auto-v1\x00" + nonce))
			_, err := node.Transact(request, gcs.CommandID(clientCommand("auto-register", key, nonce)),
				gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Key: key, Intent: intent, Origin: p.Origin,
					CancellationCommitment: gcs.CancellationCommitment(p.OriginTrialCluster, key, p.Origin, proof)})
			abandon = err == nil || foundation.Classify(err) == foundation.UnknownCommandOutcome
			if err != nil {
				switch foundation.Classify(err) {
				case "capacity_exceeded":
					write("ADMISSION")
				case "cancellation_owner":
					write("NOT_READY")
				default:
					write("UNKNOWN")
				}
				return
			}
		}
		prior, found, err := node.LookupOutcome(request, key.Scope, key.Key, "")
		if err != nil {
			write("UNKNOWN")
			return
		}
		if !found {
			write("MISSING")
			return
		}
		if prior.Grant.Index != 0 || prior.Decision != "" {
			write("DUPLICATE")
			return
		}
		if request.Err() != nil {
			write("UNKNOWN")
			return
		}
		if adapterPeerClosed(conn) {
			return
		}
		grantRequested = true
		live, err = node.Transact(request, gcs.CommandID(suffix), gcs.TransactionRequest{
			Operation: gcs.RequestAdmission, ID: prior.ID, Origin: p.Origin,
		})
		if err != nil {
			switch foundation.Classify(err) {
			case "stale_grant":
				write("DUPLICATE")
			case "stale_generation", "stale_epoch", "insufficient_watermark", "participant_draining":
				write("NOT_READY")
			case "admission_occupied", "capacity_exceeded":
				write("ADMISSION")
			default:
				write("UNKNOWN")
			}
			return
		}
		abandon = false
	}
	resolve := true
	var runtime uint64
	if automatic && p.AtomicAUTO {
		runtime = node.OperationalRuntime(p.Origin)
	}
	markUnfinished := func() {
		if runtime != 0 {
			attempt := &AbandonedAdmission{Grant: live.Grant, Runtime: runtime}
			for previous := p.abandoned.Load(); previous == nil || previous.Grant.Index < live.Grant.Index; previous = p.abandoned.Load() {
				if p.abandoned.CompareAndSwap(previous, attempt) {
					break
				}
			}
		}
	}
	abandon := func() {
		if runtime != 0 && resolve {
			// Backend больше не пришлёт Decide по этому socket.
			markUnfinished()
			resolve = false
		}
	}
	defer func() {
		if !resolve {
			return
		}
		if runtime != 0 {
			abandon()
			return
		}
		if leader := p.Leader(); leader != nil {
			wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_, _ = leader.Transact(wait, gcs.CommandID(suffix+"-close"), gcs.TransactionRequest{
				Operation: gcs.ResolveTransaction, ID: live.ID, Token: live.Grant, Origin: p.Origin,
			})
		}
	}()
	confirmStarted := time.Now()
	confirmed, found, err := node.LookupOutcome(request, key.Scope, "", live.ID)
	if err != nil || !found || confirmed.Grant != live.Grant || confirmed.Decision != "" || confirmed.Released {
		p.traceClientReply(conn, "grant_confirm", suffix, live, err)
		abandon()
		write("UNKNOWN")
		return
	}
	if p.Logger != nil {
		p.Logger.Debug("adapter_grant_confirmed", "transaction", live.ID, "member", p.Origin.Member,
			"grant_index", live.Grant.Index, "elapsed_ns", time.Since(confirmStarted).Nanoseconds())
	}
	p.clientAttempts.Add(1)
	defer p.clientAttempts.Add(-1)
	if _, err = fmt.Fprintf(conn, "P5/1 GRANT %s %s %d %d %d %s %d\n", nonce, live.ID, live.Grant.Index,
		p.Origin.Epoch, p.Origin.Member, p.Origin.Generation, live.RequiredWatermark); err != nil {
		return
	}
	start, err := reader.ReadString('\n')
	if err != nil || start != "P5/1 START "+nonce+"\n" {
		return
	}
	if _, err := conn.Write([]byte(start)); err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})
	frame, err := reader.ReadSlice('\n')
	if err != nil {
		return
	}
	xid := p.originDecision(ctx, conn, suffix, key.Scope.Database, live, frame, automatic, abandon)
	// Legacy сохраняет прежний контракт. В atomic AUTO worker после
	// UNKNOWN доводит исходный intent, не переигрывая клиентский SQL.
	if xid != 0 || runtime == 0 {
		resolve = false
	}
	if xid == 0 {
		return
	}
	_ = conn.SetReadDeadline(time.Now().Add(6 * time.Second))
	end, err := reader.ReadSlice('\n')
	if err != nil || string(end) != fmt.Sprintf("P9/1 COMPLETE %s %d\n", live.ID, xid) {
		markUnfinished()
		return
	}
	ack, cancel := context.WithTimeout(ctx, 4500*time.Millisecond)
	defer cancel()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if !p.clientACK(ack, live.ID, nil) {
		p.traceClientReply(conn, "ack_evidence", suffix, live, ack.Err())
		markUnfinished()
		write("UNKNOWN")
		return
	}
	if _, err := fmt.Fprintln(conn, "P9/1 ACK "+string(live.ID)+" "+strconv.FormatUint(xid, 10)); err != nil {
		p.traceClientReply(conn, "ack_write", suffix, live, err)
	} else if p.Logger != nil {
		p.Logger.Debug("adapter_ack_written", "transaction", live.ID, "member", p.Origin.Member)
	}
}

func (p *Probe) clientACK(ctx context.Context, id protocol.TransactionID, progress *remoteapply.ACKProgress) bool {
	var w *remoteapply.Worker
	var authority *gcs.Service
	defer func() {
		if w != nil {
			_ = w.Close()
		}
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		leader := p.Leader()
		if leader != nil && leader != authority {
			if w != nil {
				_ = w.Close()
			}
			w, _ = remoteapply.Open(p.Client.PostgreSQL, leader)
			authority = leader
		}
		if w != nil && leader != nil {
			start := time.Now()
			attempt, cancel := ctx, func() {}
			if !p.AtomicAUTO {
				attempt, cancel = context.WithTimeout(ctx, 400*time.Millisecond)
			}
			eligible, err := w.ACKEligibleObserved(attempt, id, progress)
			expired := attempt.Err() == context.DeadlineExceeded
			cancel()
			if p.Logger != nil {
				p.Logger.Debug("adapter_ack_evidence_poll", "transaction", id, "member", p.Origin.Member,
					"elapsed_ns", time.Since(start).Nanoseconds(), "deadline", expired,
					"eligible", eligible, "failure", foundation.Classify(err))
			}
			if err == nil && eligible {
				return true
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
	}
	return false
}
