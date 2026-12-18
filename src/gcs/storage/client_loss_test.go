package storage

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"
	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

// Relay задерживает одну фактическую строку ответа bridge. Запросы,
// согласованные решения, локальное evidence и ответы GCS остаются штатными.
func p9Relay(t *testing.T, p *p9Postgres, prefix string) (<-chan struct{}, chan<- struct{}) {
	t.Helper()
	upstream := p.bridgePath
	p.bridgePath = filepath.Join(p.root, "p9-relay")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: p.bridgePath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(p.c.ctx)
	entered, drop, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		var workers sync.WaitGroup
		defer workers.Wait()
		for {
			src, err := l.AcceptUnix()
			if err != nil {
				return
			}
			workers.Go(func() {
				defer src.Close()
				dst, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: upstream, Net: "unix"})
				if err != nil {
					return
				}
				defer dst.Close()
				stop := context.AfterFunc(ctx, func() { _ = src.Close(); _ = dst.Close() })
				defer stop()
				copied := make(chan struct{})
				go func() {
					_, _ = io.Copy(dst, src)
					_ = dst.CloseWrite()
					close(copied)
				}()
				defer func() { _ = src.Close(); <-copied }()
				r := bufio.NewReader(dst)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if strings.HasPrefix(line, prefix) {
						close(entered)
						select {
						case <-drop:
						case <-ctx.Done():
						}
						return
					}
					if _, err = io.WriteString(src, line); err != nil {
						return
					}
				}
			})
		}
	}()
	t.Cleanup(func() { cancel(); _ = l.Close(); <-done })
	p.stop()
	p.startTrial()
	p.publish(0)
	return entered, drop
}

func p9Loss(t *testing.T, c *cluster, a, b *p9Postgres, path, cut string) {
	t.Helper()
	const key = "00000000000000000000000000000098"
	read := b.conn("", "probe")
	begin := time.Now()
	local := p73Worker(t, a.applyPG, a.member, a.config.QualifiedServerSHA256)
	b.worker = p73Worker(t, b.applyPG, a.member, b.config.QualifiedServerSHA256)
	var entered <-chan struct{}
	var drop chan<- struct{}
	switch cut {
	case "decision":
		entered, drop = p9Relay(t, a, "P7/1 COMMIT ")
	case "release":
		entered, drop = p9Relay(t, a, "P9/1 ACK ")
	}

	var result <-chan sqlResult
	var interrupt func()
	if cut == "timeout" {
		conn := a.conn("", "probe")
		p9Register(c, conn, key)
		p9Exec(c, conn, "/*mmdb:key="+key+"*/ BEGIN", "")
		p9Exec(c, conn, "INSERT INTO public.accounts(id,shard,amount) VALUES (1,7,5)", "")
		returned := make(chan sqlResult, 1)
		result = returned
		ctx, cancel := context.WithTimeout(c.ctx, 900*time.Millisecond)
		defer cancel()
		go func() {
			_, err := conn.ExecContext(ctx, "COMMIT")
			returned <- sqlResult{err: err}
		}()
	} else {
		cmd, returned := a.libpq(path, key, "explicit")
		result = returned
		interrupt = func() {
			t.Helper()
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
		}
		if cut == "evidence" {
			interrupt = nil
		}
	}

	var id protocol.TransactionID
	waitingForLocal := cut != "decision"
	c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case got := <-result:
			t.Fatalf("ответ поступил до контролируемого перехода: %+v", got)
		default:
		}
		state, err := c.nodes[a.member].InspectAdmission(c.ctx)
		if err != nil || state.ActiveOutcome.Decision != gcs.Commit {
			return false
		}
		if waitingForLocal && a.local("SELECT count(*) FROM mmdb_apply.applied") != "1" {
			return false
		}
		id = state.Active
		return true
	})
	if cut == "decision" {
		p9Wait(c, entered)
		if got := a.local("SELECT count(*) FROM mmdb_apply.applied"); got != "0" {
			t.Fatal("пользовательский эффект стал видим до PostgreSQL COMMIT", got)
		}
	}
	assertOutcome := func(completion string) {
		t.Helper()
		if got := p9Lookup(c, read, key); got["decision"] != "COMMIT" || got["global_id"] != string(id) || got["completion"] != completion {
			t.Fatal(got)
		}
	}
	assertOutcome("PENDING")
	lose := func() {
		t.Helper()
		if interrupt != nil {
			interrupt()
		}
		if drop != nil {
			close(drop)
		}
		got := p9Wait(c, result)
		if got.err == nil || strings.Contains(got.text, "tag=COMMIT") {
			t.Fatalf("успех после прекращения ожидания: %+v", got)
		}
		if cut == "timeout" {
			var pg *pq.Error
			if !errors.Is(got.err, context.DeadlineExceeded) &&
				(!errors.As(got.err, &pg) || pg.Code != "40003") {
				t.Fatal(got.err)
			}
		}
		if cut == "evidence" && !strings.Contains(got.text, "error=40003 tx=0") {
			t.Fatal(got)
		}
		t.Logf("cut=%s key=%s id=%s client_result=%v", cut, key, id, got.err)
	}
	if cut != "receipt" && cut != "release" && cut != "evidence" {
		lose()
	}
	if cut == "decision" {
		c.until([]uint64{1, 2, 3}, func() bool {
			return a.admin("postgres", "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname='probe' AND usename='"+a.role+"'") == "0"
		})
		if got := a.local("SELECT count(*) FROM mmdb_apply.applied"); got != "0" {
			t.Fatal("оборот PostgreSQL сохранился при недоставленном решении", got)
		}
		a.worker = local
		a.apply(id, remoteapply.Applied)
	}
	if r := p73Receipt(c, local, id); r.err != nil {
		t.Fatal(r.err)
	}
	if cut == "receipt" {
		assertOutcome("PENDING")
		lose()
	}
	b.apply(id, remoteapply.Applied)
	if r := p73Receipt(c, b.worker, id); r.err != nil {
		t.Fatal(r.err)
	}
	if r := p73Release(c, local, id); r.err != nil || !r.out.Released {
		t.Fatal(r)
	}
	if cut == "release" {
		p9Wait(c, entered)
		lose()
	}
	if cut == "evidence" {
		lose()
	}
	if cut == "decision" {
		if eligible, err := p73ACK(c, local, id); err != nil || eligible {
			t.Fatal("replay превратился в original origin", eligible, err)
		}
	}
	assertOutcome("RELEASED")
	p9Exec(c, read, "/*mmdb:key="+key+"*/ BEGIN", "55000")
	for _, p := range []*p9Postgres{a, b} {
		if got := p.local("SELECT count(*)||'|'||min(amount) FROM public.accounts"); got != "1|5" {
			t.Fatal(got)
		}
	}
	t.Logf("cut=%s id=%s восстановление_подтверждения=%s", cut, id, time.Since(begin))
}

func p9AgreedAbort(t *testing.T, c *cluster, a *p9Postgres, observer *sql.Conn) {
	t.Helper()
	conn := a.conn("", "probe")
	for _, reason := range []string{"REVOKED", "CERTIFICATION"} {
		key := strings.Repeat("0", 30) + map[string]string{"REVOKED": "e0", "CERTIFICATION": "e1"}[reason]
		id := p9Register(c, conn, key)
		p9Exec(c, conn, "/*mmdb:key="+key+"*/ BEGIN", "")
		p9Exec(c, conn, "INSERT INTO public.accounts(id,shard) VALUES(28,1)", "")
		state, err := c.nodes[a.member].InspectAdmission(c.ctx)
		if err != nil || state.Active != protocol.TransactionID(id) {
			t.Fatal(state, err)
		}
		token := state.ActiveOutcome.Grant
		request := gcs.TransactionRequest{ID: token.ID, Token: token, Origin: token.Origin}
		if reason == "REVOKED" {
			request.Operation = gcs.ResolveTransaction
		} else {
			request.Operation, request.Decision, request.Reason = gcs.ChooseDecision, gcs.Abort, reason
		}
		transact(c, a.member, "p9-abort-"+reason, request, "")
		p9Exec(c, conn, "COMMIT", "40000")
		if out := p9Lookup(c, observer, key); out["decision"] != "ABORT" || out["reason"] != reason || out["global_id"] != id ||
			a.local("SELECT count(*) FROM public.accounts WHERE id=28") != "0" {
			t.Fatal(out)
		}
		t.Logf("reason=%s key=%s global_id=%s client=40000", reason, key, id)
	}
}

func p9CancelBeforeDecision(t *testing.T, c *cluster, a *p9Postgres, observer *sql.Conn) {
	t.Helper()
	keeper := a.conn("mmdb_apply_worker", "probe")
	p9Exec(c, keeper, "BEGIN", "")
	p9Exec(c, keeper, "LOCK TABLE public.accounts IN ACCESS EXCLUSIVE MODE", "")
	origin := a.conn("", "probe")
	const key = "00000000000000000000000000000097"
	id := p9Register(c, origin, key)
	p9Exec(c, origin, "/*mmdb:key="+key+"*/ BEGIN", "")
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	returned := make(chan error, 1)
	go func() {
		_, err := origin.ExecContext(ctx, "INSERT INTO public.accounts(id,shard) VALUES(29,1)")
		returned <- err
	}()
	c.until([]uint64{1, 2, 3}, func() bool {
		return a.admin("postgres", "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE usename='"+a.role+"' AND wait_event_type='Lock'") == "1"
	})
	cancel()
	err := p9Wait(c, returned)
	var pg *pq.Error
	if !errors.Is(err, context.Canceled) && (!errors.As(err, &pg) || pg.Code != "57014") {
		t.Fatal(err)
	}
	p9Exec(c, keeper, "ROLLBACK", "")
	c.until([]uint64{1, 2, 3}, func() bool {
		s, err := c.nodes[a.member].InspectAdmission(c.ctx)
		return err == nil && s.Active == ""
	})
	if out := p9Lookup(c, observer, key); out["decision"] != "ABORT" || out["global_id"] != id ||
		a.local("SELECT count(*) FROM public.accounts WHERE id=29") != "0" {
		t.Fatal(out)
	}
	t.Logf("cancel_before_decision key=%s global_id=%s client=%v", key, id, err)
}
