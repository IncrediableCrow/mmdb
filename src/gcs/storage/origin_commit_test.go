package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/remoteapply"
)

func p72Bootstrap(member uint64, trial string) string {
	floor := 0
	if trial == "gap" {
		floor = 1
	}
	ddl := remoteapply.MetadataDDL() + `
CREATE ROLE mmdb_apply_worker LOGIN;
GRANT pg_read_all_settings TO mmdb_apply_worker;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO mmdb_apply_worker;
GRANT USAGE ON SCHEMA mmdb_apply TO mmdb_apply_worker,mmdb_collect_probe;
GRANT EXECUTE ON FUNCTION mmdb_apply.validate_relation(regclass) TO mmdb_apply_worker;
GRANT EXECUTE ON FUNCTION mmdb_apply.require_durable_commit(),mmdb_apply.flush_observed_wal(text) TO mmdb_apply_worker;
GRANT SELECT,INSERT,UPDATE,DELETE ON public.accounts,public.accounts_aux TO mmdb_apply_worker;
GRANT SELECT,INSERT ON mmdb_apply.applied TO mmdb_apply_worker,mmdb_collect_probe;
GRANT SELECT,UPDATE ON mmdb_apply.prefix TO mmdb_apply_worker,mmdb_collect_probe;
GRANT INSERT ON mmdb_apply.prefix TO mmdb_apply_worker;
` + fmt.Sprintf("INSERT INTO mmdb_apply.prefix VALUES(true,2,'storage-trial',%d,1,'pg-%d',%d);", member, member, floor)
	if trial == "stale-generation" {
		ddl += "UPDATE mmdb_apply.prefix SET generation='retired';"
	}
	if trial == "metadata-error" {
		ddl += "ALTER TABLE mmdb_apply.applied ADD CONSTRAINT p72_failure CHECK (sequence<>1) NOT VALID;"
	}
	return ddl
}

func TestOriginCommitIntegration(t *testing.T) {
	prefix := os.Getenv("MMDB_P72_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельный MMDB_P72_PREFIX и непривилегированный пользователь")
	}
	for member := uint64(1); member <= 3; member++ {
		t.Run(fmt.Sprintf("normal/%d", member), func(t *testing.T) {
			p5PostgreSQL(t, prefix, member, true, false, "normal", func(f p71Capture) { p72Exercise(t, f, "normal") })
		})
	}
	for _, scenario := range []string{"metadata-error", "drop", "bad-binding", "revoke", "abort", "no-quorum", "gap", "stale-generation", "oversize", "returning", "sql-error", "rollback", "ownership", "cancel", "disconnect"} {
		t.Run(scenario, func(t *testing.T) {
			p5PostgreSQL(t, prefix, 1, true, false, scenario, func(f p71Capture) { p72Exercise(t, f, scenario) })
		})
	}
}

func p72Exercise(t *testing.T, f p71Capture, scenario string) {
	ticks := []uint64{1, 2, 3}
	key := fmt.Sprintf("%032x", f.origin)
	workload := []string{
		"INSERT INTO public.accounts(id,shard,amount,note) VALUES(1,2,7,'origin'),(2,4,NULL,NULL)",
		"UPDATE public.accounts SET id=3, amount=8 WHERE id=1",
		"DELETE FROM public.accounts WHERE id=2",
		"INSERT INTO public.accounts_aux(id,shard) VALUES(3,1),(3,2)",
	}
	dml := workload
	finish := "COMMIT"
	switch scenario {
	case "empty":
		dml = []string{"UPDATE public.accounts SET note='empty' WHERE id=999"}
	case "returning":
		dml = []string{"INSERT INTO public.accounts(id,shard) VALUES(1,2) RETURNING id"}
	case "oversize":
		dml = []string{"INSERT INTO public.accounts(id,shard,note) VALUES(1,2,'" + strings.Repeat("x", 2049) + "')"}
	case "sql-error":
		dml = append(append([]string(nil), workload...), "SELECT 1/0")
	case "rollback":
		finish = "ROLLBACK"
	case "cancel", "disconnect":
		dml = append(append([]string(nil), workload...), "SELECT pg_catalog.pg_sleep(1)")
	}
	commands := append([]string{"app=mmdb-origin-" + key, "BEGIN", "SELECT pg_catalog.pg_current_xact_id()"}, dml...)
	commands = append(commands, finish)
	start := time.Now()
	var client <-chan sqlResult
	var disconnect *exec.Cmd
	if scenario == "disconnect" {
		args := []string{"-XAt", "-v", "ON_ERROR_STOP=1", "-h", f.root, "-p", f.port,
			"-d", "dbname=probe application_name=mmdb-origin-" + key, "-U", "mmdb_collect_probe"}
		for _, cmd := range commands[1:] {
			args = append(args, "-c", cmd)
		}
		var output bytes.Buffer
		disconnect = exec.CommandContext(f.c.ctx, filepath.Join(f.prefix, "bin", "psql"), args...)
		disconnect.Stdout, disconnect.Stderr = &output, &output
		if err := disconnect.Start(); err != nil {
			t.Fatal(err)
		}
		response := make(chan sqlResult, 1)
		go func() {
			err := disconnect.Wait()
			response <- sqlResult{output.String(), err}
		}()
		client = response
	} else {
		client = f.sql(commands...)
	}
	f.c.until(ticks, func() bool {
		select {
		case <-f.cut:
			return true
		default:
			return false
		}
	})
	admissionLatency := time.Since(start)
	state, err := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
	if err != nil || state.Active == "" || state.ActiveOutcome.Grant.Origin != txOrigin(f.origin) {
		t.Fatal(state, err)
	}
	token := state.ActiveOutcome.Grant
	if err := adapter.InvalidateReadiness(f.data); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("ReadinessGuard не удерживает публикацию", err)
	}
	if scenario == "revoke" {
		out := transact(f.c, f.origin, "p72-resolve-first", gcs.TransactionRequest{
			Operation: gcs.ResolveTransaction, ID: token.ID, Token: token, Origin: token.Origin,
		}, "")
		if out.Decision != gcs.Abort || out.Reason != "REVOKED" {
			t.Fatal(out)
		}
	}
	if scenario == "abort" {
		out := transact(f.c, f.origin, "p72-abort-first", gcs.TransactionRequest{
			Operation: gcs.ChooseDecision, ID: token.ID, Token: token, Origin: token.Origin,
			Decision: gcs.Abort, Reason: "ROLLBACK",
		}, "")
		if out.Decision != gcs.Abort || out.Sequence != 1 {
			t.Fatal(out)
		}
	}
	if scenario == "no-quorum" {
		for _, member := range ticks {
			f.c.net.isolate(member, true)
		}
	}
	fromStart := time.Now()
	close(f.start)
	var replay <-chan sqlResult
	if scenario == "ownership" {
		f.c.until(ticks, func() bool {
			select {
			case <-f.decisionCut:
				return true
			default:
				return false
			}
		})
		if err := adapter.InvalidateReadiness(f.data); !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatal("readiness fence снят до локального COMMIT", err)
		}
		result := make(chan sqlResult, 1)
		go func() {
			out, err := exec.CommandContext(f.c.ctx, filepath.Join(f.prefix, "bin", "psql"),
				"-XAt", "-v", "ON_ERROR_STOP=1", "-h", f.root, "-p", f.port, "-d", "probe",
				"-U", "mmdb_replay_probe", "-c", "BEGIN", "-c", "SELECT pg_catalog.pg_advisory_xact_lock(1296909378, 5)", "-c", "ROLLBACK").CombinedOutput()
			result <- sqlResult{string(out), err}
		}()
		replay = result
		f.c.until(ticks, func() bool {
			return f.inspect("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1296909378 AND NOT granted") == "1"
		})
		close(f.decisionRelease)
	}
	if scenario == "cancel" || scenario == "disconnect" {
		f.c.until(ticks, func() bool {
			return f.inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
		})
		if scenario == "cancel" {
			if got := f.inspect("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'"); got != "t" {
				t.Fatal(got)
			}
		} else if err := disconnect.Process.Kill(); err != nil {
			t.Fatal(err)
		}
	}
	reply := f.wait(client)
	if replay != nil {
		if r := f.wait(replay); r.err != nil || !strings.Contains(r.text, "ROLLBACK") {
			t.Fatal("replay participant не получил ownership", r)
		}
	}
	if scenario == "disconnect" {
		f.c.until(ticks, func() bool {
			return f.inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND application_name LIKE 'mmdb-origin-%'") == "0"
		})
	}
	latency := time.Since(fromStart)
	var xid uint64
	for _, line := range strings.Split(reply.text, "\n") {
		if n, err := strconv.ParseUint(line, 10, 64); err == nil {
			xid = n
		}
		if strings.Contains(line, "P72 finalize_us=") {
			t.Log(strings.TrimSpace(line))
		}
	}
	if xid == 0 {
		t.Fatal("FullTransactionId не получен", reply)
	}
	status := f.inspect(fmt.Sprintf("SELECT pg_xact_status('%d'::xid8)", xid))
	normal := scenario == "normal" || scenario == "ownership"
	if normal {
		if reply.err != nil || !p72CommandTag(reply.text, "COMMIT") || status != "committed" {
			t.Fatal(reply, status)
		}
	} else if scenario == "rollback" {
		if reply.err != nil || !p72CommandTag(reply.text, "ROLLBACK") || status != "aborted" {
			t.Fatal(reply, status)
		}
	} else if reply.err == nil || p72CommandTag(reply.text, "COMMIT") || status != "aborted" {
		t.Fatal(reply, status)
	}
	t.Logf("scenario=%s origin=%d id=%s grant=%d xid=%d admission=%s start_to_result=%s local=%s",
		scenario, f.origin, token.ID, token.Index, xid, admissionLatency, latency, status)

	if scenario == "no-quorum" {
		if !strings.Contains(reply.text, "не подтверждено") && !strings.Contains(reply.text, "неизвестен") &&
			!strings.Contains(reply.text, "ответ adapter") {
			t.Fatal("нет диагностики UNKNOWN", reply)
		}
		current, err := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
		if err != nil || current.Active != token.ID || current.ActiveOutcome.Decision != "" {
			t.Fatal(current, err)
		}
		return
	}

	committed := normal || scenario == "metadata-error" || scenario == "drop" || scenario == "bad-binding"
	if !committed && scenario != "abort" {
		f.c.until(ticks, func() bool {
			current, e := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
			return e == nil && current.Active == ""
		})
	}
	out := txLookup(f.c, f.origin, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: key}, "")
	if out.ID != token.ID || out.Grant != token {
		t.Fatal(out)
	}
	if scenario == "abort" {
		if out.Decision != gcs.Abort || out.Reason != "ROLLBACK" || out.Sequence != 1 ||
			!strings.Contains(reply.text, "согласованный ABORT") {
			t.Fatal(out, reply)
		}
		return
	}
	if !committed {
		if out.Decision != gcs.Abort || out.Reason != "REVOKED" || !out.Released || out.Sequence != 0 {
			t.Fatal(out)
		}
		return
	}
	if out.Decision != gcs.Commit || out.Sequence != 1 || out.ReceiptCount != 0 || out.Released {
		t.Fatal(out)
	}
	decision := txCall(f.c, ticks, func(ctx context.Context) gcs.RecoveryDecision {
		d, _ := f.c.nodes[f.origin].ReadRecoveryDecision(ctx, token.ID)
		return d
	})
	if decision.Outcome != out || decision.FullTransactionID != xid || sha256.Sum256(decision.Material) != decision.Fingerprint || len(decision.Material) <= 111 {
		t.Fatal("согласованный материал не восстановлен", decision.Outcome)
	}
	late := transact(f.c, f.origin, "p72-resolve-late", gcs.TransactionRequest{
		Operation: gcs.ResolveTransaction, ID: token.ID, Token: token, Origin: token.Origin,
	}, "")
	if late != out {
		t.Fatal("Resolve изменил COMMIT", late)
	}
	transact(f.c, f.origin, "p72-early-release", gcs.TransactionRequest{
		Operation: gcs.ReleaseAdmission, ID: token.ID, Token: token, Origin: token.Origin,
	}, "insufficient_receipts")
	// Проверяем те же PGDATA после штатного restart в обычном локальном режиме.
	// Отдельный admission/worker routing для пользовательского режима ещё закрыт.
	p := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
	p.stop()
	p.start()
	worker, err := remoteapply.Open(remoteapply.Config{Cluster: "storage-trial", Origin: txOrigin(f.origin), Database: "probe",
		User: "mmdb_apply_worker", PGData: f.data, SocketDir: f.root, Port: 55495, LockTimeout: 100 * time.Millisecond}, f.c.nodes[f.origin])
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	p.worker = worker
	watermark := uint64(0)
	if normal {
		watermark = 1
	}
	p.publish(watermark)
	local := txCall(f.c, ticks, func(ctx context.Context) applyReply {
		r, err := worker.InspectApplied(ctx, token.ID)
		return applyReply{r, err}
	})
	if normal {
		expected := fmt.Sprintf("%d|%d|%d|1", xid, xid, xid)
		if observed := p.sql("SELECT a.xmin,m.xmin,p.xmin,p.watermark FROM public.accounts a CROSS JOIN mmdb_apply.applied m CROSS JOIN mmdb_apply.prefix p"); observed != expected {
			t.Fatal("эффект и marker не принадлежат исходному XID", observed, expected)
		}
		if local.err != nil || local.result.Status != remoteapply.AlreadyApplied || local.result.Candidate == nil ||
			local.result.Candidate.ID != out.ID || local.result.Candidate.Fingerprint != decision.Fingerprint {
			t.Fatal(local)
		}
		p.apply(token.ID, remoteapply.AlreadyApplied)
	} else {
		if local.err != nil || local.result.Status != remoteapply.NotApplied || local.result.Candidate != nil {
			t.Fatal(local)
		}
		if actual := p.sql("SELECT (SELECT count(*) FROM public.accounts),(SELECT count(*) FROM mmdb_apply.applied),watermark FROM mmdb_apply.prefix"); actual != "0|0|0" {
			t.Fatal("незавершённый original COMMIT оставил эффект", actual)
		}
		if scenario == "metadata-error" {
			p.sql("ALTER TABLE mmdb_apply.applied DROP CONSTRAINT p72_failure")
		}
		p.apply(token.ID, remoteapply.Applied)
	}
	if !normal || scenario == "ownership" {
		return
	}
	queries := []string{
		"SELECT row_to_json(a) FROM public.accounts a ORDER BY id",
		"SELECT row_to_json(a) FROM public.accounts_aux a ORDER BY id,shard",
		"SELECT sequence,global_id,decision_index,encode(binding,'hex'),encode(fingerprint,'hex'),encode(logical_fingerprint,'hex'),watermark FROM mmdb_apply.applied CROSS JOIN mmdb_apply.prefix",
	}
	for _, member := range ticks {
		if member == f.origin {
			continue
		}
		target := openApplyPG(t, f.c, f.prefix, f.origin, member)
		target.apply(token.ID, remoteapply.Applied)
		for _, query := range queries {
			if local, remote := p.sql(query), target.sql(query); local == "" || local != remote {
				t.Fatal("origin и replay разошлись", local, remote)
			}
		}
	}
}

func TestOriginCommitActivationGate(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется стандартный P6 prefix")
	}
	p5PostgreSQL(t, prefix, 1, true, false, "activation-control", func(f p71Capture) {
		close(f.start)
		reply := f.wait(f.sql("app=mmdb-origin-00000000000000000000000000000001",
			"BEGIN", "INSERT INTO public.accounts(id,shard) VALUES(1,2)", "COMMIT"))
		if reply.err == nil || !strings.Contains(reply.text, "MMDB P6: изолированная проверка завершена откатом") {
			t.Fatal("обычная сборка допустила origin trial", reply)
		}
		f.c.until([]uint64{1, 2, 3}, func() bool {
			state, err := f.c.nodes[1].InspectAdmission(f.c.ctx)
			return err == nil && state.Active == "" && state.Sequence == 0
		})
	})
}

func p72CommandTag(output, tag string) bool {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	return lines[len(lines)-1] == tag
}

func TestOriginCommitEmptyMaterial(t *testing.T) {
	prefix := os.Getenv("MMDB_P72_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельный origin trial")
	}
	p5PostgreSQL(t, prefix, 1, true, false, "empty", func(f p71Capture) { p72Exercise(t, f, "empty") })
}
