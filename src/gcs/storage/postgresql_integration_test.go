package storage

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"mmdb/src/gcs"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mmdb/src/postgres/adapter"
)

func TestPatchedPostgreSQL(t *testing.T) {
	prefix := os.Getenv("MMDB_P5_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется MMDB_P5_PREFIX и непривилегированный пользователь")
	}
	for member := uint64(1); member <= 3; member++ {
		t.Run(fmt.Sprint(member), func(t *testing.T) { p5PostgreSQL(t, prefix, member, false, false, "") })
	}
}

func p5PostgreSQL(t *testing.T, prefix string, member uint64, collector, replayOnly bool, trial string, capture ...func(p71Capture)) {
	p51 := !collector && !replayOnly && trial == "" && len(capture) == 0 && os.Getenv("MMDB_P51_WAL") == "1"
	budget := 20 * time.Second
	if trial == "recovery" || trial == "recovery-drop" {
		// P8 поднимает три PostgreSQL и отдельный пустой restore target.
		budget = 75 * time.Second
		if os.Getenv("MMDB_P8_PHASE_DIAGNOSTICS") == "1" {
			budget = 120 * time.Second
		}
	}
	c := newClusterWithin(t, Segmented, budget)
	txBootstrap(c, member)
	c.sqlTick = time.Now()
	root, err := os.MkdirTemp("", "mmdb-p5-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	data := filepath.Join(root, "data")
	run := func(bin string, args ...string) (string, error) {
		body, err := exec.CommandContext(c.ctx, filepath.Join(prefix, "bin", bin), args...).CombinedOutput()
		return string(body), err
	}
	must := func(bin string, args ...string) string {
		t.Helper()
		out, err := run(bin, args...)
		if err != nil {
			t.Fatalf("%s: %v: %s", bin, err, out)
		}
		return out
	}
	must("initdb", "-D", data, "-A", "trust", "--no-locale", "--encoding=UTF8")
	readyPath := filepath.Join(data, "mmdb-readiness")

	real, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(root, "gcs"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	bridge := adapter.Probe{
		Leader: func() *gcs.Service {
			for _, n := range c.nodes {
				if n != nil && n.Status().Role == "StateLeader" {
					return n
				}
			}
			return nil
		}, Origin: txOrigin(member),
		Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"},
	}
	if trial != "" {
		bridge.OriginTrialCluster = "storage-trial"
	}
	ctx, cancel := context.WithCancel(c.ctx)
	gcsDone := make(chan error, 1)
	go func() { gcsDone <- bridge.ServeProbe(ctx, real) }()
	t.Cleanup(func() {
		cancel()
		if err := <-gcsDone; err != nil {
			t.Error(err)
		}
	})
	proxy, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(root, "socket"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()
	cut := make(chan struct{}, 1)
	var loseReply atomic.Bool
	lostRequest := make(chan string, 1)
	forward := make(chan struct{})
	decisionHold := make(chan struct{})
	decisionCut := make(chan struct{}, 1)
	decisionRelease := make(chan struct{})
	defer close(decisionHold)
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		var jobs sync.WaitGroup
		defer jobs.Wait()
		for {
			client, e := proxy.AcceptUnix()
			if e != nil {
				return
			}
			jobs.Go(func() {
				defer client.Close()
				stop := context.AfterFunc(ctx, func() { _ = client.Close() })
				defer stop()
				server, e := net.Dial("unix", real.Addr().String())
				if e != nil {
					return
				}
				defer server.Close()
				clientReader := bufio.NewReader(client)
				serverReader := bufio.NewReader(server)
				line, e := clientReader.ReadString('\n')
				if e != nil {
					return
				}
				if _, e = io.WriteString(server, line); e != nil {
					return
				}
				reply, e := serverReader.ReadString('\n')
				if e != nil {
					return
				}
				if loseReply.Swap(false) {
					lostRequest <- line
					return
				}
				if _, e = io.WriteString(client, reply); e != nil {
					return
				}
				start, e := clientReader.ReadString('\n')
				if e != nil {
					return
				}
				if _, e = io.WriteString(server, start); e != nil {
					return
				}
				reply, e = serverReader.ReadString('\n')
				if e != nil {
					return
				}
				select {
				case cut <- struct{}{}:
					select {
					case <-forward:
					case <-ctx.Done():
						return
					}
				default:
				}
				if _, e = io.WriteString(client, reply); e != nil {
					return
				}
				if trial != "" {
					decision, err := clientReader.ReadString('\n')
					if err != nil {
						return
					}
					if trial == "ownership" {
						decisionCut <- struct{}{}
						select {
						case <-decisionRelease:
						case <-ctx.Done():
							return
						}
					}
					if _, err = io.WriteString(server, decision); err != nil {
						return
					}
					answer, err := serverReader.ReadString('\n')
					if err != nil || trial == "drop" || trial == "recovery-drop" {
						return
					}
					if trial == "post-decision-hold" && strings.HasPrefix(answer, "P7/1 COMMIT ") {
						decisionCut <- struct{}{}
						select {
						case <-decisionRelease:
						case <-ctx.Done():
							return
						}
					}
					if trial == "bad-binding" && strings.HasPrefix(answer, "P7/1 COMMIT ") {
						fields := strings.Fields(answer)
						fields[3] = "1"
						answer = strings.Join(fields, " ") + "\n"
					}
					_, _ = io.WriteString(client, answer)
					return
				}
				_, _ = io.CopyN(io.Discard, client, 1)
				if len(capture) != 0 {
					// Только тест отделяет локальный rollback от авторитетного решения.
					select {
					case <-decisionHold:
					case <-ctx.Done():
					}
				}
			})
		}
	}()
	t.Cleanup(func() { cancel(); _ = proxy.Close(); <-proxyDone })
	port := "55495"
	prefixFlags := fmt.Sprintf("-c listen_addresses= -c port=%s -c unix_socket_directories=%s -c dynamic_shared_memory_type=mmap -c shared_preload_libraries=mmdb -c mmdb.probe_database=probe -c mmdb.adapter_socket=%s -c log_min_messages=debug1", port, root, proxy.Addr())
	if p51 {
		prefixFlags += " -c synchronous_commit=on -c fsync=on"
	}
	if collector {
		prefixFlags += " -c mmdb.collect_probe=on -c mmdb.collect_probe_qualify=on -c search_path=pg_catalog"
	}
	log := filepath.Join(root, "postgres.log")
	must("pg_ctl", "-D", data, "-l", log, "-w", "start", "-o", prefixFlags)
	t.Cleanup(func() { _, _ = run("pg_ctl", "-D", data, "-w", "stop", "-m", "immediate") })
	if p51 {
		must("psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", "template1",
			"-c", "CREATE ROLE mmdb_replay_probe LOGIN; "+
				"CREATE TABLE public.p51_marker(id int PRIMARY KEY, value int); INSERT INTO public.p51_marker VALUES (1, 0); "+
				"GRANT SELECT, UPDATE(value) ON public.p51_marker TO mmdb_replay_probe")
	}
	if collector {
		must("psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", "template1",
			"-c", p6Template(member))
		if trial != "" {
			must("psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", "template1",
				"-c", p72Bootstrap(member, trial))
		}
	}
	must("createdb", "-h", root, "-p", port, "probe")
	inspect := func(query string) string {
		return strings.TrimSpace(must("psql", "-XAt", "-h", root, "-p", port, "-d", "postgres", "-c", query))
	}
	if !p51 {
		inspect("CREATE ROLE mmdb_replay_probe LOGIN")
	}
	const postmasterTimestamp = "SELECT (extract(epoch FROM (pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint"
	start, err := strconv.ParseInt(inspect(postmasterTimestamp), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	evidence := adapter.ReadinessEvidence{Generation: fmt.Sprintf("pg-%d", member), Recovery: 1, Epoch: 1, Member: member, PostmasterStart: start}
	if err = adapter.PublishReadiness(data, evidence); err != nil {
		t.Fatal(err)
	}

	base := []string{"-XAt", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", "probe"}

	sql := func(statements ...string) <-chan sqlResult {
		args := append([]string(nil), base...)
		if collector {
			args = append(args, "-U", "mmdb_collect_probe")
		}
		if len(statements) > 0 && strings.HasPrefix(statements[0], "app=") {
			args[len(base)-1] = "dbname=probe application_name=" + strings.TrimPrefix(statements[0], "app=")
			if p51 && statements[0] == "app=mmdb-p51-async-status" {
				args[len(base)-1] += " options='-c synchronous_commit=off'"
			}
			statements = statements[1:]
		}
		for _, s := range statements {
			args = append(args, "-c", s)
		}
		answer := make(chan sqlResult, 1)
		go func() { out, err := run("psql", args...); answer <- sqlResult{out, err} }()
		return answer
	}
	waitSQL := func(ch <-chan sqlResult) sqlResult {
		timeout := time.NewTimer(5 * time.Second)
		defer timeout.Stop()
		for {
			select {
			case reply := <-ch:
				return reply
			case <-timeout.C:
				t.Fatal("тайм-аут SQL probe")
			default:
				c.stepSQL()
				time.Sleep(4 * time.Millisecond)
			}
		}
	}
	if len(capture) != 0 {
		oid := strings.TrimSpace(must("psql", "-XAt", "-h", root, "-p", port, "-d", "template1",
			"-c", "SELECT 'public.accounts'::regclass::oid"))
		capture[0](p71Capture{c, member, prefix, sql, waitSQL, cut, forward, oid, root, data, port, inspect, decisionCut, decisionRelease})
		return
	}
	if replayOnly {
		close(forward)
		p61CheckReplay(t, c, member, bridge.Scope, inspect, data, collector, sql, waitSQL, func() sqlResult {
			out, err := run("psql", append(append([]string(nil), base...), "-U", "mmdb_replay_probe", "-c", "BEGIN", "-c",
				"SELECT pg_catalog.pg_advisory_xact_lock(1296909378, 5)", "-c", "ROLLBACK")...)
			return sqlResult{out, err}
		})
		return
	}
	if collector {
		p6CheckCollector(t, c, member, bridge.Scope, root, port, waitSQL, sql, must, cut, forward, data, filepath.Join(prefix, "bin", "psql"))
		return
	}
	if p51 {
		const readMarker = "SELECT value FROM public.p51_marker WHERE id=1"
		observer := append(append([]string(nil), base...), "-U", "mmdb_replay_probe")
		value := func() (string, error) {
			out, e := run("psql", append(append([]string(nil), observer...), "-c", readMarker)...)
			return strings.TrimSpace(out), e
		}
		relation := strings.TrimSpace(must("psql", "-XAt", "-h", root, "-p", port, "-d", "template1",
			"-c", "SELECT 'public.p51_marker'::regclass::oid"))
		const update = "UPDATE public.p51_marker SET value=value+1 WHERE id=1"
		snapshotCommand := exec.CommandContext(c.ctx, filepath.Join(prefix, "bin", "psql"), append(append([]string(nil), observer...),
			"-c", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", "-c", readMarker,
			"-c", "\\echo P51_SNAPSHOT", "-c", "\\prompt '' resume", "-c", readMarker, "-c", "ROLLBACK")...)
		in, e := snapshotCommand.StdinPipe()
		if e != nil {
			t.Fatal(e)
		}
		defer in.Close()
		out, e := snapshotCommand.StdoutPipe()
		if e != nil {
			t.Fatal(e)
		}
		snapshotCommand.Stderr = snapshotCommand.Stdout
		if e = snapshotCommand.Start(); e != nil {
			t.Fatal(e)
		}
		snapshotReady, snapshotDone := make(chan struct{}), make(chan sqlResult, 1)
		go func() {
			scan := bufio.NewScanner(out)
			var reply strings.Builder
			for scan.Scan() {
				if scan.Text() == "P51_SNAPSHOT" {
					close(snapshotReady)
				}
				fmt.Fprintln(&reply, scan.Text())
			}
			snapshotDone <- sqlResult{reply.String(), errors.Join(scan.Err(), snapshotCommand.Wait())}
		}()
		select {
		case <-snapshotReady:
		case reply := <-snapshotDone:
			t.Fatal(reply)
		case <-time.After(5 * time.Second):
			t.Fatal("не открыт наблюдающий snapshot")
		}
		started := time.Now()
		normal := sql("app=mmdb-p51-normal", "BEGIN", update, "COMMIT")
		c.until([]uint64{member}, func() bool {
			select {
			case <-cut:
				return true
			default:
				return false
			}
		})
		if e := adapter.InvalidateReadiness(data); !errors.Is(e, syscall.EWOULDBLOCK) {
			t.Fatal("guard WAL fixture", e)
		}
		if v, e := value(); v != "0" || e != nil {
			t.Fatal(v, e)
		}
		if n := inspect("SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING(pid) " +
			"WHERE a.application_name='mmdb-p51-normal' AND l.relation=" + relation); n != "0" {
			t.Fatal("relation lock до разрешения START", n)
		}
		close(forward)
		if r := waitSQL(normal); r.err != nil || !strings.Contains(r.text, "UPDATE 1") || !strings.Contains(r.text, "COMMIT") {
			t.Fatal(r)
		}
		t.Logf("WAL-01 origin=%d elapsed=%s", member, time.Since(started))
		if _, e = io.WriteString(in, "continue\n"); e != nil {
			t.Fatal(e)
		}
		if r := waitSQL(snapshotDone); r.err != nil || strings.Count(r.text, "\n0\n") != 2 {
			t.Fatal("старый snapshot изменил видимость", r)
		}
		if v, e := value(); v != "1" || e != nil {
			t.Fatal("новый snapshot не видит COMMIT", v, e)
		}
		current := 1
		idle := func() bool {
			s, e := c.nodes[member].InspectAdmission(c.ctx)
			return e == nil && s.Active == ""
		}
		c.until([]uint64{member}, idle)
		for _, point := range []string{"before-hook", "after-hook", "inserted", "flushed", "status", "procarray", "unlocked", "async-status"} {
			begin := time.Now()
			client := sql("app=mmdb-p51-"+point, "BEGIN", update, "SELECT pg_catalog.pg_current_xact_id()", "COMMIT")
			var pid, committed int
			var xid, recStart, end, flush uint64
			var crit uint
			c.until([]uint64{member}, func() bool {
				body, e := os.ReadFile(log)
				if e != nil {
					return false
				}
				for _, line := range strings.Split(string(body), "\n") {
					if strings.HasPrefix(line, "P51 "+point+" ") {
						n, _ := fmt.Sscanf(strings.TrimPrefix(line, "P51 "+point+" "),
							"pid=%d xid=%d start=%d end=%d flush=%d crit=%d clog=%d",
							&pid, &xid, &recStart, &end, &flush, &crit, &committed)
						if n == 7 {
							stat, e := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
							return e == nil && strings.Contains(string(stat), "State:\tT")
						}
					}
				}
				return false
			})
			cutLatency := time.Since(begin)
			stopped := true
			defer func() {
				if stopped {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}()
			state, e := c.nodes[member].InspectAdmission(c.ctx)
			if e != nil || state.Active == "" || state.ActiveOutcome.Decision != "" {
				t.Fatal(state, e)
			}
			token := state.ActiveOutcome.Grant
			beforeRecord := point == "before-hook" || point == "after-hook"
			if point == "inserted" && (flush >= end || crit == 0 || committed != 0) ||
				point == "flushed" && (flush < end || crit == 0 || committed != 0) ||
				point == "status" && (flush < end || crit == 0 || committed != 1) ||
				point == "async-status" && (crit == 0 || committed != 1) {
				t.Fatal(point, xid, end, flush, crit, committed)
			}
			visible, e := value()
			afterProcArray := point == "procarray" || point == "unlocked"
			wantVisible := current
			if afterProcArray {
				wantVisible++
			}
			if visible != strconv.Itoa(wantVisible) || e != nil {
				t.Fatal(point, visible, wantVisible, e)
			}
			lock := inspect(fmt.Sprintf("SELECT count(*) FROM pg_locks WHERE pid=%d AND locktype='advisory' AND classid=1296909378 AND granted", pid))
			if (point == "unlocked" && lock != "0") || (point != "unlocked" && lock != "1") {
				t.Fatal(point, lock)
			}
			observedStatus := inspect(fmt.Sprintf("SELECT pg_xact_status('%d'::xid8)", xid))
			wantStatus := "in progress"
			if afterProcArray {
				wantStatus = "committed"
			}
			if observedStatus != wantStatus {
				t.Fatal(point, observedStatus)
			}
			var rowWait <-chan sqlResult
			if point == "before-hook" {
				args := append([]string(nil), observer...)
				args[len(base)-1] = "dbname=probe application_name=mmdb-p51-row-wait"
				wait := make(chan sqlResult, 1)
				rowWait = wait
				go func() {
					out, err := run("psql", append(args, "-c", readMarker+" FOR UPDATE")...)
					wait <- sqlResult{out, err}
				}()
				c.until([]uint64{member}, func() bool {
					return inspect(fmt.Sprintf("SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING(pid) "+
						"WHERE a.application_name='mmdb-p51-row-wait' AND l.transactionid='%d'::xid "+
						"AND NOT l.granted AND %d=ANY(pg_blocking_pids(l.pid))", uint32(xid), pid)) == "1"
				})
				t.Logf("P5-12 origin=%d START предшествует row lock, waiter ожидает xid=%d", member, xid)
			}
			crash := time.Now()
			if e = syscall.Kill(pid, syscall.SIGKILL); e != nil {
				t.Fatal(e)
			}
			stopped = false
			reply := waitSQL(client)
			if reply.err == nil || strings.Contains(reply.text, "COMMIT") ||
				!strings.Contains(reply.text, fmt.Sprintf("\n%d\n", xid)) {
				t.Fatal(point, reply)
			}
			if rowWait != nil {
				if reply := waitSQL(rowWait); reply.err == nil {
					t.Fatal("ожидающая сессия пережила остановку backend без ошибки", reply)
				}
			}
			var recovered string
			c.until([]uint64{member}, func() bool {
				recovered, e = value()
				return e == nil
			})
			recoveryLatency := time.Since(crash)
			recoveredInt, e := strconv.Atoi(recovered)
			mustSurvive := !beforeRecord && point != "inserted" && (point != "async-status" || flush >= end)
			if e != nil || recoveredInt < current || recoveredInt > current+1 ||
				(beforeRecord && recoveredInt != current) || (mustSurvive && recoveredInt != current+1) {
				t.Fatal(point, recovered, e)
			}
			if !beforeRecord {
				formatLSN := func(raw uint64) string { return fmt.Sprintf("%X/%X", raw>>32, uint32(raw)) }
				if recStart == 0 || end <= recStart {
					t.Fatal("отсутствует диапазон COMMIT record", point, recStart, end)
				}
				wal, walErr := run("pg_waldump", "-p", filepath.Join(data, "pg_wal"),
					"-s", formatLSN(recStart), "-e", formatLSN(end), "-r", "Transaction", "-x", fmt.Sprint(uint32(xid)))
				hasCommit := strings.Contains(wal, "desc: COMMIT ")
				if hasCommit != (recoveredInt == current+1) || (hasCommit && walErr != nil) {
					t.Fatal("WAL prefix не согласован с recovery", point, wal, walErr, recoveredInt)
				}
			}
			current = recoveredInt
			c.until([]uint64{member}, idle)
			var outcome gcs.TransactionOutcome
			e = txCall(c, []uint64{member}, func(ctx context.Context) error {
				var found bool
				var err error
				outcome, found, err = bridge.Leader().LookupOutcome(ctx, bridge.Scope, "", token.ID)
				if err == nil && !found {
					return errors.New("утрачена identity")
				}
				return err
			})
			if e != nil || outcome.Grant != token || outcome.Decision != gcs.Abort || outcome.Reason != "REVOKED" || !outcome.Released {
				t.Fatal(point, outcome, e)
			}
			if r := waitSQL(sql("SELECT 1")); r.err != nil || r.text != "1\n" {
				t.Fatal(point, r)
			}
			c.until([]uint64{member}, idle)
			t.Logf("WAL cut=%s origin=%+v grant=%d id=%s xid=%d start=%d end=%d flush=%d clog=%d crit=%d lock=%s visible=%s recovered=%s outcome=%s/%s boundary=%s recovery=%s next=%s",
				point, token.Origin, token.Index, token.ID, xid, recStart, end, flush, committed, crit, lock, visible, recovered,
				outcome.Decision, outcome.Reason, cutLatency, recoveryLatency, time.Since(crash))
		}
		restart := time.Now()
		must("pg_ctl", "-D", data, "-w", "stop", "-m", "fast")
		must("pg_ctl", "-D", data, "-l", log, "-w", "start", "-o", prefixFlags)
		if v, e := value(); v != strconv.Itoa(current) || e != nil {
			t.Fatal("исход после restart", v, current, e)
		}
		if r := waitSQL(sql("SELECT 1")); r.err == nil || !strings.Contains(r.text, "готовность не проверена") {
			t.Fatal("допуск со старой готовностью после restart", r)
		}
		evidence.PostmasterStart, e = strconv.ParseInt(inspect(postmasterTimestamp), 10, 64)
		if e != nil || evidence.PostmasterStart == start {
			t.Fatal("identity postmaster не сменилась", evidence, e)
		}
		if e = adapter.PublishReadiness(data, evidence); e != nil {
			t.Fatal(e)
		}
		if r := waitSQL(sql("SELECT 1")); r.err != nil || r.text != "1\n" {
			t.Fatal("допуск после перепубликации readiness", r)
		}
		c.until([]uint64{member}, idle)
		t.Logf("WAL-10 origin=%d restart=%s recovered=%d, повторная проверка readiness и допуск завершены", member, time.Since(restart), current)
		return
	}
	attempt := sql("BEGIN", "SELECT pg_catalog.pg_current_xact_id()", "COMMIT")
	c.until([]uint64{member}, func() bool {
		select {
		case <-cut:
			return true
		default:
			return false
		}
	})
	f, err := os.OpenFile(readyPath, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("переход readiness получил право до transaction start", err)
	}
	if err = adapter.PublishReadiness(data, evidence); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("publisher обошёл удерживаемый guard", err)
	}
	if err = adapter.InvalidateReadiness(data); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("invalidation обошла удерживаемый guard", err)
	}

	held, err := c.nodes[member].InspectAdmission(c.ctx)
	if err != nil || held.ActiveOutcome.Grant.Index == 0 {
		t.Fatal(held, err)
	}
	token := held.ActiveOutcome.Grant
	resolved := transact(c, member, "p5-resolve-under-guard", gcs.TransactionRequest{
		Operation: gcs.ResolveTransaction, ID: token.ID, Token: token, Origin: txOrigin(member),
	}, "")
	if resolved.Decision != gcs.Abort || resolved.Reason != "REVOKED" {
		t.Fatal(resolved)
	}
	transact(c, member, "p5-obsolete-decision", txCommit(token), "stale_grant")
	close(forward)
	first := waitSQL(attempt)
	if first.err != nil || !strings.Contains(first.text, "COMMIT") {
		t.Fatal(first)
	}
	boundXID := ""
	for _, line := range strings.Split(first.text, "\n") {
		if value, e := strconv.ParseUint(strings.TrimSpace(line), 10, 64); e == nil && value >= 3 {
			boundXID = strconv.FormatUint(value, 10)
		}
	}
	if boundXID == "" {
		t.Fatal("не назначен FullTransactionId", first)
	}

	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal("guard не освобождён", err)
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	stale := evidence
	stale.Generation = "obsolete"
	if err = adapter.PublishReadiness(data, stale); err != nil {
		t.Fatal(err)
	}
	bad := waitSQL(sql("SELECT 1"))
	if bad.err == nil || !strings.Contains(bad.text, "несовместимые grant") {
		t.Fatal(bad)
	}
	if err = adapter.PublishReadiness(data, evidence); err != nil {
		t.Fatal(err)
	}
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	invalid := waitSQL(sql("CREATE TABLE denied (i int)"))
	if invalid.err == nil || !strings.Contains(invalid.text, "вне профильного probe") {
		t.Fatal(invalid)
	}
	for _, denied := range []string{"BEGIN READ ONLY", "BEGIN ISOLATION LEVEL SERIALIZABLE",
		"SELECT 1; SELECT 1", "COPY (SELECT 1) TO STDOUT", "PREPARE TRANSACTION 'p5'", "SET LOCAL search_path=public"} {
		if r := waitSQL(sql(denied)); r.err == nil || !strings.Contains(r.text, "вне профильного probe") {
			t.Fatal(r)
		}
	}
	if r := waitSQL(sql("BEGIN", "SELECT 1", "UPDATE denied SET i=2")); r.err == nil ||
		!strings.Contains(r.text, "вне профильного probe") {
		t.Fatal(r)
	}
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	if r := waitSQL(sql("BEGIN", "SAVEPOINT p5")); r.err == nil || !strings.Contains(r.text, "вне профильного probe") {
		t.Fatal(r)
	}
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	p5RejectExtended(t, filepath.Join(root, ".s.PGSQL."+port))
	errSQL := waitSQL(sql("BEGIN", "SELECT 1/0"))
	if errSQL.err == nil || !strings.Contains(errSQL.text, "division by zero") {
		t.Fatal(errSQL)
	}
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	ok := waitSQL(sql("SELECT 1"))
	if ok.err != nil || strings.TrimSpace(ok.text) != "1" {
		t.Fatal(ok)
	}

	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	origin := sql("BEGIN", "SELECT pg_catalog.pg_sleep(1)", "ROLLBACK")
	c.until([]uint64{member}, func() bool {
		return inspect("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1296909378 AND granted") == "1"
	})
	replay := make(chan sqlResult, 1)
	go func() {
		out, err := run("psql", append(append([]string(nil), base...), "-U", "mmdb_replay_probe", "-c", "BEGIN", "-c",
			"SELECT pg_catalog.pg_advisory_xact_lock(1296909378, 5)", "-c", "ROLLBACK")...)
		replay <- sqlResult{out, err}
	}()
	c.until([]uint64{member}, func() bool {
		return inspect("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1296909378 AND NOT granted") == "1"
	})
	if r := waitSQL(origin); r.err != nil {
		t.Fatal(r)
	}
	if r := waitSQL(replay); r.err != nil {
		t.Fatal(r)
	}
	for _, operation := range []string{"pg_cancel_backend", "pg_terminate_backend"} {
		c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
		target := sql("BEGIN", "SELECT pg_catalog.pg_sleep(1)", "ROLLBACK")
		c.until([]uint64{member}, func() bool {
			return inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
		})
		if got := inspect("SELECT " + operation + "(pid) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'"); got != "t" {
			t.Fatal(got)
		}
		if r := waitSQL(target); r.err == nil {
			t.Fatal(r)
		}
	}

	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	// Некорректная версия отклоняется до обращения к GCS.
	wrong, err := net.DialTimeout("unix", real.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = wrong.SetDeadline(time.Now().Add(time.Second))
	_, _ = io.WriteString(wrong, "P5/2 ADMIT 00000000000000000000000000000000\n")
	var byteReply [1]byte
	if n, e := wrong.Read(byteReply[:]); n != 0 || e != io.EOF {
		t.Fatal(n, e)
	}
	_ = wrong.Close()

	loseReply.Store(true)
	loss := waitSQL(sql("SELECT 1"))
	if loss.err == nil || strings.TrimSpace(loss.text) == "1" {
		t.Fatal(loss)
	}
	var original string
	select {
	case original = <-lostRequest:
	default:
		t.Fatal("не получена граница потери ответа")
	}
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })
	key := strings.TrimSpace(strings.TrimPrefix(original, "P5/1 ADMIT "))
	before, err := c.nodes[member].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := txLookup(c, member, gcs.TransactionKey{Scope: bridge.Scope, Key: key}, "")
	if out.Decision != gcs.Abort || out.Reason != "REVOKED" {
		t.Fatal(out)
	}
	retry := txCall(c, []uint64{member}, func(ctx context.Context) error {
		conn, e := net.DialTimeout("unix", real.Addr().String(), time.Second)
		if e != nil {
			return e
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		if _, e = io.WriteString(conn, original); e != nil {
			return e
		}
		var response [1]byte
		_, e = conn.Read(response[:])
		return e
	})
	after, err := c.nodes[member].InspectAdmission(c.ctx)
	if retry != io.EOF || err != nil || after.Registered != before.Registered || after.Active != "" {
		t.Fatal(retry, after, err)
	}

	client := exec.CommandContext(c.ctx, filepath.Join(prefix, "bin", "psql"), append(append([]string(nil), base...), "-c", "BEGIN", "-c", "SELECT pg_catalog.pg_sleep(1)")...)
	input, err := client.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if client.ProcessState == nil {
			_ = client.Process.Kill()
			_ = client.Wait()
		}
	}()
	_ = input.Close()
	c.until([]uint64{member}, func() bool {
		return inspect("SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
	})
	if err = client.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = client.Wait()
	c.until([]uint64{member}, func() bool { s, e := c.nodes[member].InspectAdmission(c.ctx); return e == nil && s.Active == "" })

	if err = adapter.InvalidateReadiness(data); err != nil {
		t.Fatal(err)
	}
	if r := waitSQL(sql("SELECT 1")); r.err == nil || !strings.Contains(r.text, "готовность не проверена") {
		t.Fatal(r)
	}
	if err = adapter.PublishReadiness(data, evidence); err != nil {
		t.Fatal(err)
	}
	// Лидер остаётся без большинства, локальный query не запускается.
	c.net.isolate(member, true)
	lost := waitSQL(sql("SELECT 1"))
	if lost.err == nil || strings.TrimSpace(lost.text) == "1" {
		t.Fatal(lost)
	}
	c.net.isolate(member, false)
	c.until([]uint64{1, 2, 3}, func() bool { return bridge.Leader() != nil })
	must("pg_ctl", "-D", data, "-w", "stop", "-m", "fast")
	must("pg_ctl", "-D", data, "-l", log, "-w", "start", "-o", prefixFlags)
	restartStale := waitSQL(sql("SELECT 1"))
	if restartStale.err == nil || !strings.Contains(restartStale.text, "готовность не проверена") {
		t.Fatal(restartStale)
	}
	evidence.PostmasterStart, err = strconv.ParseInt(inspect("SELECT (extract(epoch FROM (pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if err = adapter.PublishReadiness(data, evidence); err != nil {
		t.Fatal(err)
	}
	if r := waitSQL(sql("SELECT 1")); r.err != nil {
		t.Fatal(r)
	}

	body, err := os.ReadFile(log)
	if err != nil || !strings.Contains(string(body), "MMDB: pre-WAL probe, FullTransactionId "+boundXID+"\n") ||
		!strings.Contains(string(body), "MMDB: pre-WAL probe, FullTransactionId 0\n") {
		t.Fatal("не видна pre-WAL диагностика", err)
	}
	t.Logf("origin=%d grant, удержание flock, stale identity, FullTransactionId, SQL ERROR и Resolve подтверждены", member)
}

func p5RejectExtended(t *testing.T, socket string) {
	t.Helper()
	current, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	payload := []byte("user\x00" + current.Username + "\x00database\x00probe\x00\x00")
	startup := binary.BigEndian.AppendUint32(nil, uint32(len(payload)+8))
	startup = binary.BigEndian.AppendUint32(startup, 196608)
	if _, err = conn.Write(append(startup, payload...)); err != nil {
		t.Fatal(err)
	}
	read := func() (byte, []byte) {
		var header [5]byte
		if _, e := io.ReadFull(conn, header[:]); e != nil {
			t.Fatal(e)
		}
		size := binary.BigEndian.Uint32(header[1:])
		if size < 4 || size > 64<<10 {
			t.Fatal(size)
		}
		body := make([]byte, size-4)
		if _, e := io.ReadFull(conn, body); e != nil {
			t.Fatal(e)
		}
		return header[0], body
	}
	for {
		tag, body := read()
		if tag == 'E' {
			t.Fatal(string(body))
		}
		if tag == 'Z' {
			break
		}
	}
	query := []byte("\x00SELECT 1\x00\x00\x00")
	parse := binary.BigEndian.AppendUint32([]byte{'P'}, uint32(4+len(query)))
	parse = append(parse, query...)
	parse = binary.BigEndian.AppendUint32(append(parse, 'S'), 4)
	if _, err = conn.Write(parse); err != nil {
		t.Fatal(err)
	}
	tag, body := read()
	if tag != 'E' || !strings.Contains(string(body), "вне профильного probe") {
		t.Fatal(tag, string(body))
	}
}
