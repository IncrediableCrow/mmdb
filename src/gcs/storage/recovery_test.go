package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

type recovered struct {
	status recovery.Status
	err    error
}

func TestRecoveryIntegration(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	for lost := uint64(1); lost <= 3; lost++ {
		t.Run(fmt.Sprint(lost), func(t *testing.T) {
			p5PostgreSQL(t, trial, lost%3+1, true, false, "recovery", func(f p71Capture) {
				p8Recovery(t, f, lost, standard)
			})
		})
	}
}

func TestLifecycleCheckpointStaleDonor(t *testing.T) {
	c := newCluster(t, Segmented)
	c.leader(1)
	// Все участники получают общий тик, пока асинхронный storage
	// завершает запись. Аренда follower не должна зависеть от опроса лидера.
	c.sqlTick = time.Now()
	txBootstrap(c, 1)
	old := txOrigin(1)
	pool := p8Dir(t)
	controller := p8Controller(t, recovery.Config{
		PostgreSQL: remoteapply.Config{
			Cluster: "storage-trial", Database: "probe", Origin: txOrigin(2),
			PGData: filepath.Join(t.TempDir(), "pgdata"), QualifiedServerSHA256: strings.Repeat("a", 64),
		},
		StateDirectory: p8Dir(t), CheckpointDirectory: pool, Leader: func() *gcs.Service { return c.nodes[1] },
	})
	type assessment struct {
		view gcs.RecoveryView
		err  error
	}
	checked := p8Call(c, func(ctx context.Context) assessment {
		view, err := c.nodes[1].ReadRecoveryView(ctx, "storage-trial", "probe", 1, 1)
		return assessment{view, err}
	})
	if checked.err != nil {
		t.Fatal(checked.err)
	}
	// Пустой checkpoint fixture находится на подтверждённой позиции и проверяет
	// именно binding донора. Receiver должен дойти до проверки authoritative generation.
	content, err := json.Marshal(struct {
		Version                int
		Cluster, Database      string
		Schema                 string
		Donor                  gcs.Origin
		DonorSystemIdentifier  string
		Index, Term, Watermark uint64
		Prefix                 [32]byte
		Rows                   []remoteapply.CheckpointRow
	}{1, "storage-trial", "probe", "p6-accounts-mws1-metadata2", old, "123",
		checked.view.Index, checked.view.Term, 0, sha256.Sum256([]byte("[]")), nil})
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%x", sha256.Sum256(content))
	current := old
	current.Generation = "restored-donor"
	transact(c, 1, "new-donor-generation", gcs.TransactionRequest{
		Operation: gcs.RegisterGeneration, Origin: current, PriorGeneration: old.Generation,
	}, "")
	transact(c, 1, "new-donor-ready", gcs.TransactionRequest{
		Operation: gcs.PublishReadiness, Origin: current, Ready: true, EvidenceVersion: 1,
	}, "")
	err = p8Call(c, func(ctx context.Context) error { return controller.ImportCheckpoint(ctx, id, 1, content) })
	var failure *recovery.Failure
	if !errors.As(err, &failure) || failure.Operation != "checkpoint.transfer.readiness" {
		t.Fatal("receiver не отклонил устаревшую generation донора", err)
	}
	if _, err = os.Stat(filepath.Join(pool, id+".s1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("недопустимый checkpoint опубликован", err)
	}
}

func p8SystemID(p *applyPG) string {
	return p.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", "postgres",
		"-c", "SELECT system_identifier FROM pg_catalog.pg_control_system()")
}

func p8Leader(c *cluster) *gcs.Service {
	for i := 1; i < len(c.nodes); i++ {
		if n := c.nodes[i]; n != nil && n.Status().Role == "StateLeader" {
			return n
		}
	}
	return nil
}

func p8Config(t *testing.T, p *applyPG, checkpoints string) recovery.Config {
	t.Helper()
	port, err := strconv.ParseUint(p.port, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	return recovery.Config{
		PostgreSQL: remoteapply.Config{Cluster: "storage-trial", Database: "probe", User: "mmdb_apply_worker", Origin: txOrigin(p.member),
			PGData: p.pgdata, SocketDir: p.root, Port: uint16(port), LockTimeout: 100 * time.Millisecond, QualifiedServerSHA256: p73ServerSHA(t, p)},
		StateDirectory: p8Dir(t), CheckpointDirectory: checkpoints, Leader: func() *gcs.Service { return p8Leader(p.c) },
	}
}

func p8Dir(t *testing.T) string {
	t.Helper()
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func p8Controller(t *testing.T, cfg recovery.Config) *recovery.Controller {
	t.Helper()
	r, err := recovery.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func p8Call[T any](c *cluster, f func(context.Context) T) T {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 4*time.Second)
	defer cancel()
	result := make(chan T, 1)
	go func() { result <- f(ctx) }()
	var value T
	c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case value = <-result:
			return true
		default:
			return false
		}
	})
	return value
}

func p8Run(c *cluster, r *recovery.Controller) recovered {
	return p8Call(c, func(ctx context.Context) recovered {
		s, err := r.Recover(ctx)
		return recovered{s, err}
	})
}

func p8AssertReady(t *testing.T, r recovered, watermark uint64) {
	t.Helper()
	if r.err != nil || r.status.Phase != recovery.Ready || !r.status.AgreedReady || !r.status.PostgreSQLOnline || r.status.LocalWatermark != watermark {
		t.Fatal(r.status, r.err)
	}
}

func p8Probe(t *testing.T, p *applyPG, generation string) func(...string) sqlResult {
	t.Helper()
	path := filepath.Join(p.root, "p8-probe")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	origin := txOrigin(p.member)
	origin.Generation = generation
	bridge := adapter.Probe{Leader: func() *gcs.Service { return p8Leader(p.c) }, Origin: origin,
		Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, OriginTrialCluster: "storage-trial"}
	ctx, cancel := context.WithCancel(p.c.ctx)
	done := make(chan error, 1)
	go func() { done <- bridge.ServeProbe(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	p.stop()
	p.run("pg_ctl", "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-w", "start", "-o",
		"-c listen_addresses= -c port="+p.port+" -c unix_socket_directories="+p.root+" -c dynamic_shared_memory_type=mmap "+
			"-c shared_preload_libraries=mmdb -c mmdb.probe_database=probe -c mmdb.adapter_socket="+path+
			" -c mmdb.collect_probe=on -c search_path=pg_catalog")
	return func(commands ...string) sqlResult {
		return p8Call(p.c, func(ctx context.Context) sqlResult {
			args := []string{"-XAt", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-U", "mmdb_collect_probe",
				"-d", "dbname=probe application_name=mmdb-origin-00000000000000000000000000000abc"}
			for _, cmd := range commands {
				args = append(args, "-c", cmd)
			}
			body, err := exec.CommandContext(ctx, filepath.Join(p.bin, "psql"), args...).CombinedOutput()
			return sqlResult{string(body), err}
		})
	}
}

func p8Workspace(t *testing.T, p *applyPG) string {
	t.Helper()
	p.stop()
	if err := os.Rename(p.pgdata, filepath.Join(p.root, "unavailable-original")); err != nil {
		t.Fatal(err)
	}
	p.run("initdb", "-D", p.pgdata, "-A", "trust", "--no-locale", "--encoding=UTF8")
	p.start()
	p.run("createdb", "-h", p.root, "-p", p.port, "probe")
	bootstrap := p72Bootstrap(p.member, "normal")
	bootstrap = bootstrap[:strings.Index(bootstrap, "INSERT INTO mmdb_apply.prefix VALUES")]
	p.sql(p6Template(p.member) + bootstrap)
	return p8SystemID(p)
}

func p8Recovery(t *testing.T, f p71Capture, lost uint64, standard string) {
	checkpointDir := p8Dir(t)
	peer := (f.origin % 3) + 1
	a := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
	b := openApplyPG(t, f.c, standard, f.origin, peer)
	target := openApplyPG(t, f.c, f.prefix, f.origin, lost)
	cfgA, cfgB, cfgLost := p8Config(t, a, checkpointDir), p8Config(t, b, checkpointDir), p8Config(t, target, checkpointDir)
	ra, rb, rc := p8Controller(t, cfgA), p8Controller(t, cfgB), p8Controller(t, cfgLost)
	for _, node := range []struct {
		p *applyPG
		r *recovery.Controller
	}{{a, ra}, {b, rb}, {target, rc}} {
		if err := node.r.Initialize(p8SystemID(node.p), txOrigin(node.p.member).Generation); err != nil {
			t.Fatal(err)
		}
		startup := p8Run(f.c, node.r)
		p8AssertReady(t, startup, 0)
		t.Logf("startup member=%d total=%s authority=%s assessment=%s publication=%s", node.p.member,
			startup.status.Elapsed, startup.status.Authority, startup.status.Assessment, startup.status.Publication)
	}
	close(f.start)
	if lost == 1 {
		f.c.net.isolate(peer, true)
		f.c.net.isolate(lost, true)
		noQuorum := p8Call(f.c, func(parent context.Context) recovered {
			ctx, cancel := context.WithTimeout(parent, 75*time.Millisecond)
			defer cancel()
			s, e := ra.Recover(ctx)
			return recovered{s, e}
		})
		if noQuorum.status.Phase != recovery.WaitingForQuorum || noQuorum.err == nil {
			t.Fatal("ожидание quorum", noQuorum.status, noQuorum.err)
		}
		if denied := f.wait(f.sql("BEGIN")); denied.err == nil || !strings.Contains(denied.text, "готовность") {
			t.Fatal("закрытый frontend при недоступном quorum", denied)
		}
		f.c.net.isolate(peer, false)
		f.c.net.isolate(lost, false)
		f.c.leader(f.origin)
		p8AssertReady(t, p8Run(f.c, ra), 0)
		origin := f.sql("app=mmdb-origin-00000000000000000000000000000bbd", "BEGIN", "SELECT pg_catalog.pg_sleep(1)", "ROLLBACK")
		f.c.until([]uint64{f.origin}, func() bool {
			return f.inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
		})
		if held := p8Run(f.c, ra); held.status.LastError != "recovery.readiness.invalidate" || held.status.Phase != recovery.NotReady {
			t.Fatal("контроллер обошёл ReadinessGuard живого origin", held)
		}
		if reply := f.wait(origin); reply.err != nil || !p72CommandTag(reply.text, "ROLLBACK") {
			t.Fatal(reply)
		}
		p8AssertReady(t, p8Run(f.c, ra), 0)
	}
	commit := func(position uint64) {
		t.Helper()
		begin := time.Now()
		key := fmt.Sprintf("%032x", 100+position)
		q := fmt.Sprintf("INSERT INTO public.accounts(id,shard,amount,note) VALUES(%d,7,4,'p8-recovery')", position)
		reply := f.wait(f.sql("app=mmdb-origin-"+key, "BEGIN", q, "COMMIT"))
		if reply.err != nil || !p72CommandTag(reply.text, "COMMIT") {
			t.Fatal(reply)
		}
		if origin := p8Run(f.c, ra); origin.status.Phase != recovery.CatchingUp || origin.err == nil || origin.status.Replayed != 0 {
			t.Fatal(origin.status, origin.err)
		}
		peerRecovery := p8Run(f.c, rb)
		p8AssertReady(t, peerRecovery, position)
		if peerRecovery.status.Replayed != 1 {
			t.Fatal(peerRecovery.status)
		}
		p8AssertReady(t, p8Run(f.c, ra), position)
		out := txLookup(f.c, f.origin, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: key}, "")
		if !out.ConsensusACKReady() || out.ReceiptCount != 2 || out.Sequence != position {
			t.Fatal(out)
		}
		t.Logf("pair=%d/%d position=%d elapsed=%s replay=%s reconcile=%s", f.origin, peer, position, time.Since(begin),
			peerRecovery.status.Replay, peerRecovery.status.Reconciliation)
	}
	capture := func() (string, int) {
		t.Helper()
		started := time.Now()
		type result struct {
			id    string
			bytes int
			err   error
		}
		got := p8Call(f.c, func(ctx context.Context) result { id, n, err := ra.CaptureCheckpoint(ctx); return result{id, n, err} })
		if got.err != nil || got.id == "" {
			t.Fatal(got)
		}
		t.Logf("checkpoint bytes=%d capture=%s", got.bytes, time.Since(started))
		return got.id, got.bytes
	}
	commit(1)
	cp, size := capture()
	f.c.net.isolate(lost, true)
	commit(2)
	restoreStarted := time.Now()
	system := p8Workspace(t, target)
	gen := fmt.Sprintf("pg-%d-p8", lost)
	probe := p8Probe(t, target, gen)
	blocked := func() {
		t.Helper()
		if reply := probe("BEGIN"); reply.err == nil || !strings.Contains(reply.text, "готовность") {
			t.Fatal(reply)
		}
	}
	blocked()
	if r := p8Run(f.c, rc); r.status.Phase != recovery.RestoreRequired || r.err == nil {
		t.Fatal(r.status, r.err)
	}
	beginRestore := func() error {
		started := time.Now()
		err := p8Call(f.c, func(ctx context.Context) error { return rc.BeginRestore(ctx, cp, gen, system) })
		t.Logf("restore preparation=%s", time.Since(started))
		return err
	}
	if err := beginRestore(); err != nil {
		t.Fatal(err)
	}
	if lost == 1 {
		if err := p8Call(f.c, rc.CancelRestore); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(checkpointDir, cp+".s1")); err != nil {
			t.Fatal(err)
		}
		if err := beginRestore(); err != nil {
			t.Fatal(err)
		}
	}
	commit(3)
	newer, _ := capture()
	if newer == cp {
		t.Fatal("checkpoint identity не изменилась")
	}
	if err := f.c.nodes[f.origin].Compact(f.c.ctx); err != nil {
		t.Fatal(err)
	}
	cut := func(when func(recovery.Status) bool) recovered {
		t.Helper()
		return p8Call(f.c, func(parent context.Context) recovered {
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			cfg := cfgLost
			cfg.Observe = func(s recovery.Status) {
				if when(s) {
					cancel()
				}
			}
			s, e := p8Controller(t, cfg).Recover(ctx)
			return recovered{s, e}
		})
	}
	// Второй вход в RESTORING следует за committed CAS. Допуск закрыт до
	// установки PostgreSQL checkpoint и после отмены попытки.
	rotationEvents := 0
	r := cut(func(s recovery.Status) bool {
		if s.Phase == recovery.Restoring {
			rotationEvents++
		}
		return rotationEvents >= 2
	})
	status, err := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
	if err != nil || r.err == nil || status.CurrentReadiness[lost-1].Origin.Generation != gen || status.CurrentReadiness[lost-1].Ready {
		t.Fatal(r.status, r.err, status, err)
	}
	attempt := r.status.Attempt
	if attempt == "" {
		t.Fatal("не сохранён ID операции восстановления")
	}
	if lost == 1 {
		stale := txOrigin(lost)
		transact(f.c, f.origin, "p8-stale-ready", gcs.TransactionRequest{Operation: gcs.PublishReadiness, Origin: stale,
			EvidenceVersion: 999, Ready: true, Watermark: 3}, foundation.Kind("stale_generation"))
		reg := transact(f.c, f.origin, "p8-stale-registration", gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
			Key:    gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "p8-stale"},
			Intent: sha256.Sum256([]byte("p8-stale"))}, "")
		transact(f.c, f.origin, "p8-stale-grant", gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: reg.ID, Origin: stale}, foundation.Kind("stale_generation"))
	}
	blocked()
	installed := cut(func(s recovery.Status) bool { return s.Phase == recovery.Restoring && s.CheckpointInstalled })
	if installed.err == nil || !installed.status.CheckpointInstalled || installed.status.Attempt != attempt {
		t.Fatal(installed.status, installed.err)
	}
	if stamp := target.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", target.root, "-p", target.port,
		"-d", "probe", "-U", "mmdb_apply_worker", "-c", "SELECT watermark FROM mmdb_apply.prefix"); stamp != "1" {
		t.Fatal("отсутствует атомарно установленный checkpoint", stamp)
	}
	blocked()
	beforeReplay := cut(func(s recovery.Status) bool { return s.Phase == recovery.CatchingUp && s.Replayed == 0 })
	if beforeReplay.err == nil || beforeReplay.status.LocalWatermark != 1 || beforeReplay.status.Attempt != attempt {
		t.Fatal(beforeReplay.status, beforeReplay.err)
	}
	t.Logf("checkpoint restore=%s before_replay=%s", installed.status.Restore, beforeReplay.status.Elapsed)
	blocked()
	r = cut(func(s recovery.Status) bool { return s.Phase == recovery.CatchingUp && s.Replayed == 1 })
	if r.err == nil || r.status.LocalWatermark != 2 || r.status.Attempt != attempt {
		t.Fatal(r.status, r.err)
	}
	t.Logf("replay_before_stop=%s", r.status.Replay)
	blocked()
	commit(4)
	f.c.net.isolate(lost, false)
	r = cut(func(s recovery.Status) bool { return s.Phase == recovery.ReadyPending && s.AgreedReady })
	if r.err == nil || !r.status.AgreedReady || r.status.LocalWatermark != 4 || r.status.Attempt != attempt {
		t.Fatal(r.status, r.err)
	}
	t.Logf("suffix replay_positions=%d replay=%s before_local_publication=%s", r.status.Replayed, r.status.Replay, r.status.Elapsed)
	blocked()
	r = p8Run(f.c, p8Controller(t, cfgLost))
	p8AssertReady(t, r, 4)
	if r.status.Local.Generation != gen {
		t.Fatal(r.status)
	}
	fullRestore := time.Since(restoreStarted)
	type recoveryViewResult struct {
		view gcs.RecoveryView
		err  error
	}
	tail := p8Call(f.c, func(ctx context.Context) recoveryViewResult {
		v, err := f.c.nodes[f.origin].ReadRecoveryView(ctx, "storage-trial", "probe", protocol.MemberID(lost), 1)
		return recoveryViewResult{v, err}
	})
	if tail.err != nil || len(tail.view.Decisions) != 4 {
		t.Fatal(tail.err, len(tail.view.Decisions))
	}
	tailBytes := 0
	for _, d := range tail.view.Decisions[1:] {
		tailBytes += len(d.Material)
	}
	t.Logf("restore_lifecycle=%s tail_transactions=%d tail_MWS_bytes=%d", fullRestore, len(tail.view.Decisions)-1, tailBytes)
	if reply := probe("BEGIN", "SELECT pg_catalog.pg_current_xact_id()", "ROLLBACK"); reply.err != nil || !p72CommandTag(reply.text, "ROLLBACK") {
		t.Fatal(reply)
	}
	f.c.until([]uint64{f.origin}, func() bool { s, e := f.c.nodes[f.origin].InspectAdmission(f.c.ctx); return e == nil && s.Active == "" })
	out := txLookup(f.c, f.origin, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "00000000000000000000000000000abc"}, "")
	if out.Grant.Origin.Generation != gen || out.RequiredWatermark != 4 || out.Reason != "REVOKED" {
		t.Fatal(out)
	}
	if lost == 1 {
		first := txLookup(f.c, f.origin, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"},
			Key: fmt.Sprintf("%032x", 101)}, "")
		inheritedCfg := cfgLost.PostgreSQL
		inheritedCfg.Origin.Generation = gen
		worker, err := remoteapply.Open(inheritedCfg, f.c.nodes[f.origin])
		if err != nil {
			t.Fatal(err)
		}
		defer worker.Close()
		if receipt := p73Receipt(f.c, worker, first.ID); receipt.err == nil || receipt.evidence.ID != "" {
			t.Fatal("новая generation подтвердила импортированный marker", receipt)
		}
	}
	read := func(p *applyPG) string {
		return p.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", "probe", "-U", "mmdb_apply_worker", "-c",
			`SELECT row_to_json(a) FROM public.accounts a ORDER BY id;
			SELECT sequence,global_id,decision_index,encode(binding,'hex'),encode(fingerprint,'hex'),encode(logical_fingerprint,'hex') FROM mmdb_apply.applied ORDER BY sequence;
			SELECT watermark FROM mmdb_apply.prefix`)
	}
	if state := read(target); state != read(a) || state != read(b) {
		t.Fatal("restore не воспроизвёл полный state", state)
	}
	if lost == 1 {
		target.run("pg_ctl", "-D", target.pgdata, "-l", filepath.Join(target.root, "postgres.log"), "-w", "restart", "-m", "fast")
		blocked()
		p8AssertReady(t, p8Run(f.c, rc), 4)
		f.c.net.isolate(f.origin, true)
		var leader uint64
		f.c.until([]uint64{peer, lost}, func() bool {
			for _, member := range []uint64{peer, lost} {
				if f.c.nodes[member].Status().Role == "StateLeader" {
					leader = member
					return true
				}
			}
			return false
		})
		// Старый leader уже не участвует в маршрутизации recovery.
		cfgLost.Leader = func() *gcs.Service { return f.c.nodes[leader] }
		p8AssertReady(t, p8Run(f.c, p8Controller(t, cfgLost)), 4)
		if err := f.c.nodes[leader].Compact(f.c.ctx); err != nil {
			t.Fatal(err)
		}
		f.c.net.isolate(f.origin, false)
		for member := uint64(1); member <= 3; member++ {
			f.c.stop(member)
		}
		f.c.net.mu.Lock()
		f.c.net.queue = nil
		f.c.net.mu.Unlock()
		for member := uint64(1); member <= 3; member++ {
			f.c.start(member, false, nil)
		}
		f.c.until([]uint64{1, 2, 3}, func() bool { return p8Leader(f.c) != nil })
		cfgLost.Leader = func() *gcs.Service { return p8Leader(f.c) }
		p8AssertReady(t, p8Run(f.c, p8Controller(t, cfgLost)), 4)
	}
	t.Logf("lost=%d generation=%s checkpoint=%s bytes=%d anchor=1 watermark=4 authority=%s assessment=%s publish=%s final_resume=%s",
		lost, gen, cp, size, r.status.Authority, r.status.Assessment, r.status.Publication, r.status.Elapsed)
	var badSQL, expected string
	switch lost {
	case 1:
		badSQL, expected = "UPDATE mmdb_apply.applied SET fingerprint=decode(repeat('00',32),'hex') WHERE sequence=1", "recovery.marker.binding"
	case 2:
		badSQL, expected = "ALTER TABLE public.accounts ADD COLUMN unexpected integer", "recovery.schema"
	case 3:
		badSQL, expected = "UPDATE public.accounts SET amount=9 WHERE id=1", "recovery.rows.value"
	}
	b.sql(badSQL)
	if rejected := p8Run(f.c, rb); rejected.status.Phase != recovery.RestoreRequired || rejected.status.LastError != expected || rejected.status.AgreedReady {
		t.Fatal(rejected)
	}
}

func TestRecoveryPendingCOMMIT(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	p5PostgreSQL(t, trial, 1, true, false, "recovery-drop", func(f p71Capture) {
		dir := p8Dir(t)
		a := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: 1}
		b, c := openApplyPG(t, f.c, standard, 1, 2), openApplyPG(t, f.c, standard, 1, 3)
		ca, cb, cc := p8Config(t, a, dir), p8Config(t, b, dir), p8Config(t, c, dir)
		ra, rb, rc := p8Controller(t, ca), p8Controller(t, cb), p8Controller(t, cc)
		for _, node := range []struct {
			p *applyPG
			r *recovery.Controller
		}{{a, ra}, {b, rb}, {c, rc}} {
			if err := node.r.Initialize(p8SystemID(node.p), txOrigin(node.p.member).Generation); err != nil {
				t.Fatal(err)
			}
		}
		for _, q := range []struct {
			cluster protocol.ClusterID
			member  protocol.MemberID
			epoch   protocol.MembershipEpoch
		}{{"wrong", 1, 1}, {"storage-trial", 99, 1}, {"storage-trial", 1, 2}} {
			err := p8Call(f.c, func(ctx context.Context) error {
				_, err := f.c.nodes[1].ReadRecoveryView(ctx, q.cluster, "probe", q.member, q.epoch)
				return err
			})
			if foundation.Classify(err) != foundation.InvalidIdentity {
				t.Fatal(err)
			}
		}
		p8AssertReady(t, p8Run(f.c, ra), 0)
		undecided := transact(f.c, 1, "p8-undecided-key", gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
			Key:    gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "p8-undecided"},
			Intent: sha256.Sum256([]byte("p8-undecided"))}, "")
		undecidedGrant := txGrant(f.c, 1, 1, undecided.ID, "p8-undecided-grant")
		staleCfg := ca
		staleCfg.StateDirectory = p8Dir(t)
		stale := p8Controller(t, staleCfg)
		if err := stale.Initialize(p8SystemID(a), "retired"); err != nil {
			t.Fatal(err)
		}
		if rejected := p8Run(f.c, stale); rejected.status.LastError != "recovery.generation.mismatch" {
			t.Fatal(rejected)
		}
		if state, err := f.c.nodes[1].InspectAdmission(f.c.ctx); err != nil || state.Active != undecidedGrant.ID || state.ActiveOutcome.Decision != "" {
			t.Fatal("старая попытка изменила допуск актуального поколения", state, err)
		}
		p8AssertReady(t, p8Run(f.c, ra), 0)
		key := "00000000000000000000000000003081"
		client := f.sql("app=mmdb-origin-"+key, "BEGIN", p73Update, "COMMIT")
		grant := p73Grant(t, f)
		close(f.start)
		if reply := f.wait(client); reply.err == nil || p72CommandTag(reply.text, "COMMIT") {
			t.Fatal(reply)
		}
		// В B отменяем recovery после committed replay и до публикации receipt.
		first := p8Call(f.c, func(parent context.Context) recovered {
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			cfg := cb
			cfg.Observe = func(s recovery.Status) {
				if s.Replayed == 1 {
					cancel()
				}
			}
			s, err := p8Controller(t, cfg).Recover(ctx)
			return recovered{s, err}
		})
		if first.err == nil || first.status.LocalWatermark != 1 {
			t.Fatal(first.status, first.err)
		}
		lost := p73LoseConfirmation(t, f.c, 1, func(s gcs.AdmissionStatus) bool {
			return s.Active == grant.ID && s.ActiveOutcome.ReceiptCount == 1
		}, func(ctx context.Context) recovered {
			s, err := rb.Recover(ctx)
			return recovered{s, err}
		})
		if lost.err == nil || lost.status.LocalWatermark != 1 || lost.status.Replayed != 0 {
			t.Fatal(lost.status, lost.err)
		}
		second := p8Run(f.c, rb)
		if second.status.Phase != recovery.CatchingUp || second.err == nil || second.status.Replayed != 0 {
			t.Fatal(second.status, second.err)
		}
		p8AssertReady(t, p8Run(f.c, rc), 1)
		p8AssertReady(t, p8Run(f.c, rb), 1)
		out := txLookup(f.c, 1, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: key}, "")
		if !out.ConsensusACKReady() || out.ReceiptCount != 2 || out.ID != grant.ID {
			t.Fatal(out)
		}
		p8AssertReady(t, p8Run(f.c, ra), 1)
		// Согласованный ABORT занимает следующую позицию. Recovery фиксирует
		// только marker и watermark, не меняя восстановленный пользовательский state.
		reg := transact(f.c, 1, "p8-abort-key", gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
			Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "p8-abort"}, Intent: sha256.Sum256([]byte("p8-abort"))}, "")
		g := txGrant(f.c, 1, 1, reg.ID, "p8-abort-grant")
		transact(f.c, 1, "p8-abort-decision", gcs.TransactionRequest{Operation: gcs.ChooseDecision, ID: g.ID, Token: g, Origin: g.Origin, Decision: gcs.Abort, Reason: "ROLLBACK"}, "")
		p8AssertReady(t, p8Run(f.c, rb), 2)
		if state := b.sql("SELECT (SELECT count(*) FROM public.accounts), (SELECT count(*) FROM mmdb_apply.applied), watermark FROM mmdb_apply.prefix"); state != "1|2|2" {
			t.Fatal(state)
		}
		b.sql("UPDATE mmdb_apply.applied SET binding=decode('aa','hex') WHERE sequence=1")
		if mismatch := p8Run(f.c, rb); mismatch.status.Phase != recovery.RestoreRequired || mismatch.status.LastError != "recovery.marker.binding" {
			t.Fatal(mismatch)
		}
	})
}
