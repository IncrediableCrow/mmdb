package storage

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lib/pq"
	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

func TestTransparentLifecycle(t *testing.T) {
	prefix := os.Getenv("MMDB_P91_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельный PostgreSQL P9.1")
	}
	c := newClusterWithin(t, Segmented, 100*time.Second)
	c.leader(1)
	c.sqlTick = time.Now()
	txBootstrap(c, 1)
	a := p9OpenProfile(t, c, prefix, 1, true, true)
	b := p9OpenProfile(t, c, prefix, 2, true, true)
	origin := a.conn("", "probe")
	idle := func() {
		t.Helper()
		c.until([]uint64{1, 2, 3}, func() bool {
			s, err := c.nodes[1].InspectAdmission(c.ctx)
			return err == nil && s.Active == ""
		})
	}
	for _, fail := range []bool{false, true} {
		p9Exec(c, origin, "BEGIN", "")
		p9Exec(c, origin, "INSERT INTO accounts(id,shard) VALUES(21,2)", "")
		if fail {
			p9Exec(c, origin, "INSERT INTO accounts(id,shard) VALUES(21,2)", "23505")
		}
		p9Exec(c, origin, "ROLLBACK", "")
		idle()
	}
	keeper := a.conn("mmdb_apply_worker", "probe")
	p9Exec(c, keeper, "BEGIN", "")
	p9Exec(c, keeper, "LOCK TABLE public.accounts IN ACCESS EXCLUSIVE MODE", "")
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	cancelled := make(chan error, 1)
	go func() {
		_, err := origin.ExecContext(ctx, "INSERT INTO accounts(id,shard) VALUES(21,2)")
		cancelled <- err
	}()
	c.until([]uint64{1, 2, 3}, func() bool {
		return a.admin("postgres", "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE usename='"+a.role+"' AND wait_event_type='Lock'") == "1"
	})
	cancel()
	var pg *pq.Error
	err := p9Wait(c, cancelled)
	if !errors.Is(err, context.Canceled) && (!errors.As(err, &pg) || pg.Code != "57014") {
		t.Fatal(err)
	}
	p9Exec(c, keeper, "ROLLBACK", "")
	idle()
	if a.local("SELECT count(*) FROM accounts") != "0" {
		t.Fatal("отменённая попытка изменила данные")
	}

	// Extended и обычный BEGIN используют тот же backend после DISCARD ALL.
	origin = a.conn("", "probe")
	p9Exec(c, origin, "DISCARD ALL", "")
	const key = "00000000000000000000000000000091"
	registered := p9Register(c, origin, key)
	p9Exec(c, origin, "/*mmdb:key="+key+"*/ BEGIN", "")
	p9Exec(c, origin, "INSERT INTO accounts(id,shard) VALUES(21,2)", "")
	commit := func(conn *sql.Conn, q string) p91Client {
		done := make(chan sqlResult, 1)
		go func() { _, err := conn.ExecContext(c.ctx, q); done <- sqlResult{"COMMIT", err} }()
		return p91Client{done: done}
	}
	completed := commit(origin, "COMMIT")
	id := p91Complete(t, c, a, b, completed)
	if out := p9Wait(c, completed.done); out.err != nil || string(id) != registered {
		t.Fatal(id, out)
	}
	if result := p9Lookup(c, b.conn("", "probe"), key); result["global_id"] != registered || result["completion"] != "RELEASED" {
		t.Fatal(result)
	}
	p9Exec(c, origin, "/*mmdb:key="+key+"*/ BEGIN", "55000")
	p91Ready(c, a, b, 1)
	empty := commit(origin, "UPDATE accounts SET amount=1 WHERE id=987")
	if next := p91Complete(t, c, a, b, empty); next == id || p9Wait(c, empty.done).err != nil {
		t.Fatal("нулевой DML должен получить отдельную identity")
	}
	p91Ready(c, a, b, 2)
	implicit := commit(origin, "INSERT INTO accounts(id,shard) VALUES(22,2)")
	if next := p91Complete(t, c, a, b, implicit); next == id || p9Wait(c, implicit.done).err != nil ||
		b.local("SELECT count(*) FROM accounts WHERE id=22") != "1" {
		t.Fatal("обычный implicit INSERT не завершился")
	}
	t.Log("подтверждены rollback, ERROR, cancel, reuse, DISCARD ALL, optional K5 и implicit DML")
}

func TestTransparentProtocolRecovery(t *testing.T) {
	prefix := os.Getenv("MMDB_P91_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельный PostgreSQL P9.1")
	}
	c := newClusterWithin(t, Segmented, 100*time.Second)
	c.leader(1)
	c.sqlTick = time.Now()
	txBootstrap(c, 1)
	a := p9OpenProfile(t, c, prefix, 1, true, true)
	b := p9OpenProfile(t, c, prefix, 2, true, true)
	checkpointDir := p8Dir(t)
	target := p8Controller(t, p8Config(t, a.applyPG, checkpointDir))
	donor := p8Controller(t, p8Config(t, b.applyPG, checkpointDir))
	if err := target.Initialize(p8SystemID(a.applyPG), txOrigin(1).Generation); err != nil {
		t.Fatal(err)
	}
	if err := donor.Initialize(p8SystemID(b.applyPG), txOrigin(2).Generation); err != nil {
		t.Fatal(err)
	}
	b.publish(0)
	entered, drop := p9Relay(t, a, "P7/1 COMMIT ")
	client := p91Launch(t, a, a.root, filepath.Join(a.bin, "psql"), "-XAt", "-v", "ON_ERROR_STOP=1",
		"-c", "INSERT INTO accounts(id,shard,amount) VALUES(91,2,8)")
	p9Wait(c, entered)
	s, err := c.nodes[1].InspectAdmission(c.ctx)
	if err != nil || s.ActiveOutcome.Decision != gcs.Commit || a.local("SELECT count(*) FROM accounts") != "0" {
		t.Fatal(s, err)
	}
	id := s.Active
	if err := client.process.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	close(drop)
	if out := p9Wait(c, client.done); out.err == nil {
		t.Fatal(out)
	}
	c.until([]uint64{1, 2, 3}, func() bool {
		return a.admin("postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename='"+a.role+"'") == "0"
	})
	for _, p := range []*p9Postgres{a, b} {
		p.worker = p91Worker(t, p, c.nodes[1])
		p.apply(id, remoteapply.Applied)
		if r := p73Receipt(c, p.worker, id); r.err != nil {
			t.Fatal(r.err)
		}
	}
	if r := p73Release(c, a.worker, id); r.err != nil || !r.out.Released {
		t.Fatal(r)
	}
	p8AssertReady(t, p8Run(c, donor), 1)
	type checkpoint struct {
		id  string
		err error
	}
	cp := p8Call(c, func(ctx context.Context) checkpoint {
		id, _, err := donor.CaptureCheckpoint(ctx)
		return checkpoint{id, err}
	})
	if cp.err != nil {
		t.Fatal(cp.err)
	}
	system := p8Workspace(t, a.applyPG)
	if r := p8Run(c, target); r.status.Phase != recovery.RestoreRequired {
		t.Fatal(r)
	}
	if err := p8Call(c, func(ctx context.Context) error { return target.BeginRestore(ctx, cp.id, "pg-1-p91-recovered", system) }); err != nil {
		t.Fatal(err)
	}
	p8AssertReady(t, p8Run(c, target), 1)
	if a.local("SELECT count(*) FROM mmdb_apply.applied WHERE global_id='"+string(id)+"'") != "1" ||
		a.local("SELECT count(*) FROM accounts WHERE id=91 AND amount=8") != "1" {
		t.Fatal("restore потерял исходную identity")
	}
	if err := c.nodes[1].Compact(c.ctx); err != nil {
		t.Fatal(err)
	}
	c.net.isolate(1, true)
	c.until([]uint64{1, 2, 3}, func() bool { return p8Leader(c) != nil && p8Leader(c) != c.nodes[1] })
	result := p8Call(c, func(ctx context.Context) gcs.RecoveryDecision {
		d, err := p8Leader(c).ReadApplyDecision(ctx, "storage-trial", "probe", txOrigin(2), id)
		if err != nil {
			return gcs.RecoveryDecision{}
		}
		return d
	})
	if result.Outcome.ID != id || !result.Outcome.ConsensusACKReady() || !result.Outcome.Released {
		t.Fatal(result)
	}
	t.Logf("после replay, restore, compaction и leader change сохранён global_id=%s", id)
}
