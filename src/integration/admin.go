package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
)

type Request struct {
	Allocation      gcs.MemberBinding `json:",omitzero"`
	AllocationAfter protocol.MemberID `json:",omitempty"`
	Action          string
	Member          protocol.MemberID
	NewMember       protocol.MemberID
	Checkpoint      string
	Donor           protocol.MemberID
	Operation       string
	Through         uint64
	Epoch           protocol.MembershipEpoch
	Transaction     protocol.TransactionID
}

type MemberStatus struct {
	Member   Member
	GCS      *gcs.Status
	Recovery recovery.Status
	Fallback fallbackStatus
	Eligible bool
}

type Status struct {
	Replacement *observability.ReplacementProgress `json:",omitempty"`
	Profile     string
	Cluster     string
	Leader      protocol.MemberID
	Quorum      bool
	Global      gcs.AdmissionStatus
	Members     []MemberStatus
}

func (r *cluster) status(ctx context.Context) Status {
	s := Status{Profile: Profile, Cluster: r.c.Cluster}
	if r.peer != nil {
		s.Replacement = r.peer.replacement.Load()
	}
	if n := r.leader(); n != nil {
		s.Leader = n.Status().Leader
		// Свежая согласованная позиция, отдельно от локального наблюдения.
		check, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		var err error
		s.Global, err = n.InspectLifecycle(check)
		cancel()
		s.Quorum = err == nil
	}
	for _, m := range r.members {
		m.mu.Lock()
		item := MemberStatus{Member: m.spec, Recovery: m.last, Fallback: m.fallback}
		if n := m.node.Load(); n != nil {
			gs := n.Status()
			item.GCS = &gs
		}
		m.mu.Unlock()
		registered := readinessOf(s.Global, m.spec.ID)
		lease := s.Global.Lifecycle.Maintenance
		item.Eligible = (lease == nil || lease.Target.Member != m.spec.ID) && s.Quorum && item.GCS != nil && item.Recovery.PostgreSQLOnline &&
			item.Recovery.Phase == recovery.Ready && registered.Ready && registered.Origin == item.Recovery.Local &&
			registered.Watermark == s.Global.RequiredWatermark && item.Recovery.LocalWatermark == registered.Watermark
		s.Members = append(s.Members, item)
	}
	return s
}

func (r *cluster) memberCommand(ctx context.Context, m *memberRuntime, req Request) (any, error) {
	if r.c.Node != nil && m.spec.ID != r.c.Node.Member {
		return nil, errors.New("операция относится к локальному участнику")
	}
	if req.Action == "archive-anchor" {
		return r.recordArchiveAnchor(ctx, m)
	}
	switch req.Action {
	case "recovery-status", "recovery-check", "recovery-repair":
		return r.closureRecovery(ctx, m, req)
	case "stop-status", "can-stop", "drain", "stop-check", "stop-cancel", "maintenance", "stop-execute":
		return r.maintenance(ctx, m, req)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch req.Action {
	case "archive-fetch":
		return r.fetchOutcomeArchive(ctx, m)
	case "archive-retire":
		return r.retireActiveArchive(ctx, m)
	case "archive-delta-ack":
		return r.acknowledgeArchiveDelta(ctx, m)
	case "archive-delta-stage":
		return r.stageArchiveDelta(ctx, m)
	case "archive-stage":
		return r.stageOutcomeArchive(ctx, m)
	case "up":
		if err := r.startGCS(m); err != nil {
			return nil, err
		}
		return nil, r.startPostgres(ctx, m)
	case "down":
		return nil, errors.Join(r.stopPostgres(ctx, m), r.stopGCS(ctx, m))
	case "postgres-stop":
		return nil, r.stopPostgres(ctx, m)
	case "postgres-start":
		if m.node.Load() == nil {
			return nil, errors.New("сначала запустите GCS участника")
		}
		return nil, r.startPostgres(ctx, m)
	case "gcs-restart":
		if err := r.stopGCS(ctx, m); err != nil {
			return nil, err
		}
		return nil, r.startGCS(m)
	case "compact", "compact-state":
		if n := m.node.Load(); n != nil {
			compact := n.Compact
			if req.Action == "compact-state" {
				compact = n.CompactState
			}
			if err := compact(ctx); err != nil {
				return nil, err
			}
			snapshot, err := m.store.Snapshot()
			if err != nil {
				return nil, err
			}
			return map[string]uint64{"index": snapshot.GetMetadata().GetIndex(),
				"term": snapshot.GetMetadata().GetTerm(), "bytes": uint64(len(snapshot.GetData()))}, nil
		}
		return nil, errors.New("участник выключен")
	case "retention-baseline":
		position, err := r.publishRetentionBaseline(ctx, m, req.Checkpoint)
		return map[string]any{"checkpoint": req.Checkpoint, "position": position}, err
	case "checkpoint-baseline-v2":
		if !r.c.Dynamic || m.db == nil || m.last.Phase != recovery.Ready {
			return nil, errors.New("принятие baseline S1 v2 требует dynamic READY участника")
		}
		position, err := m.controller.AdoptCheckpointBaseline(ctx, req.Checkpoint)
		return map[string]any{"checkpoint": req.Checkpoint, "position": position}, err
	case "checkpoint-copy-v2":
		if !r.c.Dynamic || m.db == nil || m.last.Phase != recovery.Ready {
			return nil, errors.New("подтверждение S1 v2 требует READY участника")
		}
		return m.controller.ConfirmCheckpointCopy(ctx, req.Checkpoint)
	case "checkpoint-v3":
		if !r.c.Dynamic || m.db == nil || m.last.Phase != recovery.Ready {
			return nil, errors.New("S1 v3 требует dynamic READY участника")
		}
		return m.controller.CaptureCheckpointV3(ctx, req.Checkpoint)
	case "checkpoint-v2":
		if !r.c.Dynamic || m.db == nil || m.last.Phase != recovery.Ready {
			return nil, errors.New("S1 v2 требует dynamic READY участника")
		}
		return m.controller.CaptureCheckpointV2(ctx, req.Checkpoint)
	case "checkpoint":
		if m.db == nil || m.last.Phase != recovery.Ready {
			return nil, errors.New("донор должен быть READY")
		}
		id, size, err := m.controller.CaptureCheckpoint(ctx)
		return map[string]any{"id": id, "bytes": size}, err
	case "sst-cancel":
		if r.peer == nil || m.db != nil {
			return nil, errors.New("отмена требует остановленного целевого PostgreSQL")
		}
		if _, err := os.Lstat(r.c.memberPath(m.spec, "data")); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("отмена transfer доступна до подготовки PGDATA")
		}
		node := r.leader()
		if node == nil {
			return nil, errors.New("нет лидера GCS")
		}
		s, err := node.InspectLifecycle(ctx)
		if err != nil {
			return nil, err
		}
		pin, ok := s.Lifecycle.Pins[req.Operation]
		if !ok || pin.Receiver.Member != m.spec.ID {
			return nil, errors.New("не найден pin попытки")
		}
		_, err = node.Transact(ctx, gcs.CommandID("recovery-cancel-"+rand.Text()), gcs.TransactionRequest{
			Operation: gcs.CancelRecovery, Origin: pin.Receiver, Lifecycle: &gcs.LifecycleRequest{ID: pin.ID, Checkpoint: pin.Checkpoint},
		})
		return nil, err
	case "sst", "sst-v2":
		return r.performSST(ctx, m, req)
	case "restore":
		return nil, r.restore(ctx, m, req.Checkpoint)
	case "rows":
		if m.db == nil {
			return nil, errors.New("PostgreSQL выключен")
		}
		var rows json.RawMessage
		err := m.db.QueryRowContext(ctx, `SELECT json_build_object(
			'accounts',(SELECT coalesce(json_agg(t ORDER BY t.id),'[]') FROM public.accounts t),
			'accounts_aux',(SELECT coalesce(json_agg(t ORDER BY t.id,t.shard),'[]') FROM public.accounts_aux t),
			'watermark',(SELECT watermark FROM mmdb_apply.prefix),
			'bindings',(SELECT coalesce(json_agg(global_id ORDER BY sequence),'[]') FROM mmdb_apply.applied))`).Scan(&rows)
		return rows, err
	default:
		return nil, errors.New("неизвестная операция участника")
	}
}

func (r *cluster) performSST(ctx context.Context, m *memberRuntime, req Request) (any, error) {
	if r.peer == nil || m.db != nil {
		return nil, errors.New("SST требует отдельного участника и остановленного PostgreSQL")
	}
	if _, err := os.Lstat(r.c.memberPath(m.spec, "data")); !errors.Is(err, os.ErrNotExist) && !r.interruptedPreparation(m) {
		return nil, errors.New("SST требует выделенного пустого target")
	}
	if req.Operation == "" {
		return nil, errors.New("требуется устойчивый transfer ID")
	}
	tick := time.Now()
	certified := ""
	if req.Action == "sst-v2" {
		if req.Checkpoint == "" {
			return nil, errors.New("требуется certified checkpoint ID")
		}
		certified = req.Checkpoint
	}
	checkpoint, size, err := r.peer.fetchCheckpoint(ctx, m, req.Donor, req.Operation, certified)
	if err != nil {
		return nil, err
	}
	r.log.Info("sst_staged", "operation", req.Operation, "checkpoint", checkpoint, "bytes", size, "elapsed", time.Since(tick))
	return map[string]any{"checkpoint": checkpoint, "operation": req.Operation, "bytes": size, "transfer_ms": time.Since(tick).Milliseconds()},
		r.restoreCheckpoint(ctx, m, checkpoint, certified != "")
}

func (r *cluster) restore(ctx context.Context, m *memberRuntime, checkpoint string) error {
	return r.restoreCheckpoint(ctx, m, checkpoint, false)
}
func (r *cluster) restoreCheckpoint(ctx context.Context, m *memberRuntime, checkpoint string, certified bool) error {
	generation := "pg-" + strings.ToLower(rand.Text())
	if r.c.Node != nil && r.c.Node.EnrollmentPort != 0 {
		node := r.leader()
		if node == nil {
			return errors.New("generation требует доступного GCS")
		}
		s, err := node.InspectLifecycle(ctx)
		if err != nil {
			return err
		}
		generation, err = gcs.NextAllocatedGeneration(m.spec.ID, readinessOf(s, m.spec.ID).Origin.Generation)
		if err != nil {
			return err
		}
	}
	return r.restoreCheckpointGeneration(ctx, m, checkpoint, certified, generation)
}

func (r *cluster) restoreCheckpointGeneration(ctx context.Context, m *memberRuntime, checkpoint string, certified bool, generation string) error {
	if m.db != nil {
		return errors.New("restore требует остановленного PostgreSQL")
	}
	if len(checkpoint) != 64 || strings.IndexFunc(checkpoint, func(c rune) bool { return !strings.ContainsRune("0123456789abcdef", c) }) >= 0 {
		return errors.New("требуется SHA-256 checkpoint")
	}
	suffix := ".s1"
	if certified {
		suffix = ".s2"
	}
	if _, err := os.Stat(filepath.Join(r.c.Directory, "checkpoints", checkpoint+suffix)); err != nil {
		if !certified || !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := os.Stat(filepath.Join(r.c.Directory, "checkpoints", checkpoint+".s3")); err != nil {
			return err
		}
	}
	pass, err := os.ReadFile(filepath.Join(r.c.Directory, "client.pgpass"))
	if err != nil {
		return err
	}
	line, _, _ := strings.Cut(string(pass), "\n")
	fields := strings.Split(line, ":")
	if len(fields) != 5 || fields[4] == "" || strings.IndexFunc(fields[4], func(c rune) bool { return !strings.ContainsRune("ABCDEFGHIJKLMNOPQRSTUVWXYZ234567", c) }) >= 0 {
		return errors.New("повреждена локальная запись PostgreSQL password")
	}
	epoch := protocol.MembershipEpoch(1)
	if node := m.node.Load(); r.c.Dynamic && node != nil {
		epoch = node.Status().Epoch
		membership, err := node.CurrentMembership(ctx)
		if err != nil {
			return err
		}
		if membership.Learner == m.spec.ID {
			if err := r.prepareSSTTarget(ctx, m, checkpoint, epoch); err != nil {
				return err
			}
		}
	}
	systemID, err := r.c.preparePG(ctx, m.spec, r.init, fields[4], "")
	if err != nil {
		return err
	}
	ctrl, err := r.controllerAt(m, epoch)
	if err != nil {
		return err
	}
	if certified {
		err = ctrl.BeginRestoreV2(ctx, checkpoint, generation, systemID)
	} else {
		err = ctrl.BeginRestore(ctx, checkpoint, generation, systemID)
	}
	if err != nil {
		return err
	}
	if err := r.startGCS(m); err != nil {
		return err
	}
	return r.startPostgres(ctx, m)
}

type adminPeerKey struct{}

func (r *cluster) serve() error {
	l, err := localSocket(filepath.Join(r.c.IPC, "admin.sock"))
	if err != nil {
		return err
	}
	defer l.Close()
	h := http.NewServeMux()
	h.HandleFunc("POST /admin", func(w http.ResponseWriter, req *http.Request) {
		if req.Context().Value(adminPeerKey{}) != true {
			http.Error(w, "IPC доступен только владельцу runtime", http.StatusForbidden)
			return
		}
		var op Request
		d := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4096))
		d.DisallowUnknownFields()
		if err := d.Decode(&op); err != nil {
			http.Error(w, "неверная операция", http.StatusBadRequest)
			return
		}
		ctx := req.Context()
		if !streamedCheckpointAdmin(r.c, op) {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, 70*time.Second)
			defer cancel()
		} else if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil {
			http.Error(w, "недоступен lifecycle потокового checkpoint", http.StatusServiceUnavailable)
			return
		}
		var result any
		var err error
		switch op.Action {
		case "status":
			result = r.status(ctx)
		case "health", "readiness":
			result = r.serviceHealth(ctx, op.Action == "readiness")
		case "retention-start", "retention-prune":
			result, err = r.startRetirement(ctx, op)
		case "checkpoint-history":
			if n := r.leader(); n != nil {
				result, err = n.Checkpoint(ctx, op.Checkpoint)
			} else {
				err = errors.New("история checkpoint требует доступного лидера GCS")
			}
		case "retention-status":
			if n := r.leader(); n != nil {
				var status struct {
					gcs.RetentionAssessment
					Local gcs.RetirementProgress
				}
				status.RetentionAssessment, err = n.InspectRetention(ctx)
				if err == nil {
					status.Local, err = n.LocalRetirement(ctx)
				}
				result = status
			} else {
				err = errors.New("retention assessment требует доступного лидера GCS")
			}
		case "capabilities":
			result = map[string]any{"profile": Profile, "local_integration": true, "distributed_transaction_processing": false, "transparent": true}
		case "recovery-limit-delivery":
			result, err = r.limitRecoveryDelivery(ctx, op)
		case "replacement-assess":
			result, err = r.assessReplacement(ctx, op.Member)
		case "replacement-start":
			result, err = r.authorizeReplacement(ctx, op)
		case "replacement-status":
			result, err = r.replacementStatus(ctx)
		case "transaction":
			var d gcs.TransactionOutcome
			lookup, finish := context.WithTimeout(ctx, r.c.timeout())
			d, err = r.decided(lookup, op.Transaction)
			event := "outcome_unresolved"
			if err == nil && d.ID == op.Transaction {
				switch d.Decision {
				case gcs.Commit:
					event = "outcome_commit"
				case gcs.Abort:
					event = "outcome_abort"
				}
			}
			r.metrics.Add(observability.RecoveryEvents, event, 1)
			finish()
			result = d
		case "stop":
			_, _ = w.Write([]byte("null\n"))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			r.stop()
			return
		default:
			if m := r.member(op.Member); m != nil {
				result, err = r.memberCommand(ctx, m, op)
			} else {
				err = errors.New("неизвестный участник")
			}
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	s := &http.Server{Handler: h, ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 75 * time.Second,
		BaseContext: func(net.Listener) context.Context { return r.ctx },
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			unix, ok := conn.(*net.UnixConn)
			return context.WithValue(ctx, adminPeerKey{}, ok && adapter.PeerUIDMatches(unix, uint32(os.Geteuid())))
		},
	}
	shutdown := make(chan error, 1)
	go func() {
		<-r.ctx.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := s.Shutdown(ctx)
		if err != nil {
			err = errors.Join(err, s.Close())
		}
		shutdown <- err
	}()
	err = s.Serve(l)
	r.stop()
	shutdownErr := <-shutdown
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, shutdownErr)
}

// Для S1 v3 длительность локальной операции зависит от размера user data.
// Оператор отменяет операцию через тот же IPC request.
func streamedCheckpointAdmin(c Config, req Request) bool {
	switch req.Action {
	case "checkpoint-v3":
		return true
	case "checkpoint-copy-v2", "checkpoint-baseline-v2", "retention-baseline", "sst-v2":
		if len(req.Checkpoint) != 64 || strings.IndexFunc(req.Checkpoint, func(r rune) bool {
			return !strings.ContainsRune("0123456789abcdef", r)
		}) >= 0 {
			return false
		}
		_, err := os.Stat(filepath.Join(c.Directory, "checkpoints", req.Checkpoint+".s3"))
		return err == nil
	default:
		return false
	}
}

func Admin(ctx context.Context, c Config, request Request, output io.Writer) error {
	if err := c.Validate(); err != nil {
		return err
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(c.IPC, "admin.sock"))
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 75 * time.Second}
	if streamedCheckpointAdmin(c, request) {
		client.Timeout = 0
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/admin", bytes.NewReader(body))
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 8192))
		return fmt.Errorf("P10: %s", strings.TrimSpace(string(body)))
	}
	_, err = io.Copy(output, res.Body)
	return err
}
