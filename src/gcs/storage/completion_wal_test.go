package storage

import (
	"context"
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
	"mmdb/src/postgres/remoteapply"
)

func TestDurableCompletionOriginWAL(t *testing.T) {
	prefix, standard := os.Getenv("MMDB_P73_WAL_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельный тестовый WAL артефакт ABI 2 и стандартный профиль")
	}
	points := []string{"before-hook", "after-hook", "inserted", "flushed", "status", "procarray", "unlocked"}
	for origin := uint64(1); origin <= 3; origin++ {
		for cut, point := range points {
			t.Run(fmt.Sprintf("%d/%s", origin, point), func(t *testing.T) {
				p5PostgreSQL(t, prefix, origin, true, false, "normal", func(f p71Capture) {
					p73CheckWAL(t, f, cut+1, point, standard)
				})
			})
		}
	}
}

type p73WALCut struct {
	pid, clog              int
	critical               uint
	xid, start, end, flush uint64
}

func p73WaitWAL(f p71Capture, point string) p73WALCut {
	var at p73WALCut
	marker := "P51 " + point + " "
	f.c.until([]uint64{1, 2, 3}, func() bool {
		log, err := os.ReadFile(filepath.Join(f.root, "postgres.log"))
		if err != nil {
			return false
		}
		for _, line := range strings.Split(string(log), "\n") {
			if !strings.HasPrefix(line, marker) {
				continue
			}
			n, _ := fmt.Sscanf(strings.TrimPrefix(line, marker), "pid=%d xid=%d start=%d end=%d flush=%d crit=%d clog=%d",
				&at.pid, &at.xid, &at.start, &at.end, &at.flush, &at.critical, &at.clog)
			if n != 7 {
				return false
			}
			status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", at.pid))
			return err == nil && strings.Contains(string(status), "State:\tT")
		}
		return false
	})
	return at
}

func p73CheckWAL(t *testing.T, f p71Capture, step int, point, standard string) {
	begin := time.Now()
	client := f.sql("app=mmdb-origin-"+fmt.Sprintf("%032x", step), "BEGIN",
		"SELECT pg_catalog.pg_current_xact_id()", p73Update, "COMMIT")
	grant := p73Grant(t, f)
	close(f.start)
	at := p73WaitWAL(f, point)
	stopped := true
	defer func() {
		if stopped {
			_ = syscall.Kill(at.pid, syscall.SIGKILL)
		}
	}()
	boundary := time.Since(begin)
	beforeInsertion, beforeFlush := step < 3, step == 3
	postProcArray := step >= 6
	if !beforeInsertion && (at.start == 0 || at.end <= at.start) ||
		beforeFlush && (at.flush >= at.end || at.clog != 0 || at.critical == 0) ||
		step == 4 && (at.flush < at.end || at.clog != 0 || at.critical == 0) ||
		step == 5 && (at.flush < at.end || at.clog != 1 || at.critical == 0) {
		t.Fatal(point, at)
	}
	d := txCall(f.c, []uint64{1, 2, 3}, func(ctx context.Context) gcs.RecoveryDecision {
		res, _ := f.c.nodes[f.origin].ReadRecoveryDecision(ctx, grant.ID)
		return res
	})
	if d.Outcome.Decision != gcs.Commit || d.Outcome.Grant != grant || d.FullTransactionID != at.xid || d.Outcome.Released || d.Outcome.ReceiptCount != 0 {
		t.Fatal("согласованный COMMIT должен предшествовать pre-WAL", d.Outcome, at)
	}
	const state = `SELECT (SELECT count(*) FROM public.accounts),
		(SELECT count(*) FROM mmdb_apply.applied),watermark FROM mmdb_apply.prefix`
	observe := func(query string) (string, error) {
		r, err := exec.CommandContext(f.c.ctx, filepath.Join(f.prefix, "bin", "psql"),
			"-XAtq", "-v", "ON_ERROR_STOP=1", "-h", f.root, "-p", f.port, "-U", "mmdb_apply_worker", "-d", "probe", "-c", query).CombinedOutput()
		return strings.TrimSpace(string(r)), err
	}
	visible, err := observe(state)
	want, wantStatus := "0|0|0", "in progress"
	if postProcArray {
		want, wantStatus = "1|1|1", "committed"
	}
	if visible != want || err != nil || f.inspect(fmt.Sprintf("SELECT pg_xact_status('%d'::xid8)", at.xid)) != wantStatus {
		t.Fatal(point, visible, want, err)
	}
	owner := f.inspect(fmt.Sprintf("SELECT count(*) FROM pg_locks WHERE pid=%d AND locktype='advisory' AND classid=1296909378 AND granted", at.pid))
	if step < 7 && owner != "1" || step == 7 && owner != "0" {
		t.Fatal(point, owner)
	}
	interrupted := time.Now()
	if err := syscall.Kill(at.pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	stopped = false
	if reply := f.wait(client); reply.err == nil || p72CommandTag(reply.text, "COMMIT") || !strings.Contains(reply.text, "\n"+strconv.FormatUint(at.xid, 10)+"\n") {
		t.Fatal("отсутствует привязанный исходный XID или был получен тег COMMIT", reply)
	}
	var recovered string
	f.c.until([]uint64{1, 2, 3}, func() bool {
		var err error
		recovered, err = observe(state)
		return err == nil
	})
	recovery := time.Since(interrupted)
	durable := recovered == "1|1|1"
	if !durable && recovered != "0|0|0" || beforeInsertion && durable || step >= 4 && !durable {
		t.Fatal("неатомарный или неожиданный результат", point, recovered)
	}
	if !beforeInsertion {
		lsn := func(raw uint64) string { return fmt.Sprintf("%X/%X", raw>>32, uint32(raw)) }
		body, err := exec.CommandContext(f.c.ctx, filepath.Join(f.prefix, "bin", "pg_waldump"),
			"-p", filepath.Join(f.data, "pg_wal"), "-s", lsn(at.start), "-e", lsn(at.end), "-r", "Transaction", "-x", fmt.Sprint(uint32(at.xid))).CombinedOutput()
		hasCommit := strings.Contains(string(body), "desc: COMMIT ")
		if hasCommit != durable || (hasCommit && err != nil) {
			t.Fatal("восстановленный WAL расходится с исходом", point, recovered, string(body), err)
		}
	}
	local := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
	local.worker = p73Worker(t, local, f.origin, "")
	if durable {
		local.apply(grant.ID, remoteapply.AlreadyApplied)
	} else {
		local.apply(grant.ID, remoteapply.Applied)
		local.apply(grant.ID, remoteapply.AlreadyApplied)
	}
	original, err := observe("SELECT local_xid::text||'|'||origin_commit::text FROM mmdb_apply.applied")
	if err != nil || strings.HasSuffix(original, "|true") != durable ||
		durable && original != fmt.Sprintf("%d|true", at.xid) {
		t.Fatal("reconciliation смешала исходный COMMIT и replay", original, err)
	}
	if point == "flushed" {
		// Receipts поступают только от двух стандартных серверов. Отдельный
		// инструментированный сервер используется здесь для WAL evidence.
		for _, peer := range []uint64{f.origin%3 + 1, (f.origin+1)%3 + 1} {
			target := openApplyPG(t, f.c, standard, f.origin, peer)
			target.apply(grant.ID, remoteapply.Applied)
			worker := p73Worker(t, target, f.origin, p73ServerSHA(t, target))
			if r := p73Receipt(f.c, worker, grant.ID); r.err != nil {
				t.Fatal(r)
			}
		}
		if r := p73Release(f.c, local.worker, grant.ID); r.err != nil || !r.out.Released || r.out.ReceiptCount != 2 {
			t.Fatal(r)
		}
		txReady(f.c, f.origin, f.origin, d.Outcome.Sequence)
		_, next := txRegister(f.c, f.origin, "p73-after-wal")
		if result := txGrant(f.c, f.origin, f.origin, next, "p73-next-wal"); result.Index <= grant.Index {
			t.Fatal(result)
		}
	}
	t.Logf("origin=%d %s id=%s grant=%d xid=%d LSN=%d..%d flush=%d pg_xact=%d ownership=%s visible=%s recovery=%s replay=%s boundary=%s recovery_time=%s",
		f.origin, point, grant.ID, grant.Index, at.xid, at.start, at.end, at.flush, at.clog, owner,
		visible, recovered, original, boundary, recovery)
}
