package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	sqldriver "database/sql/driver"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
)

const (
	p9Principal = "00000000000000000000000000000001"
	p9Other     = "00000000000000000000000000000002"
	p9Intent    = "0000000000000000000000000000000000000000000000000000000000000001"
)

type p9Postgres struct {
	*applyPG
	role, password string
	bridgePath     string
	config         remoteapply.Config
	transparent    bool
}

func p9Open(t *testing.T, c *cluster, prefix string, member uint64, qualified bool) *p9Postgres {
	t.Helper()
	return p9OpenProfile(t, c, prefix, member, qualified, false)
}

func p9OpenProfile(t *testing.T, c *cluster, prefix string, member uint64, qualified, transparent bool) *p9Postgres {
	t.Helper()
	root, err := os.MkdirTemp("", "mmdb-p9-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	p := &p9Postgres{
		applyPG: &applyPG{t: t, c: c, bin: filepath.Join(prefix, "bin"), root: root, pgdata: filepath.Join(root, "data"), member: member, port: "55495"},
		role:    fmt.Sprintf("p9_actor_%d", member), password: rand.Text(),
		bridgePath:  filepath.Join(root, "p9"),
		transparent: transparent,
	}
	if transparent {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		p.port = strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
		_ = l.Close()
	}
	p.run("initdb", "-D", p.pgdata, "-A", "trust", "--no-locale", "--encoding=UTF8")
	p.start()
	t.Cleanup(func() {
		if _, err := os.Stat(filepath.Join(p.pgdata, "postmaster.pid")); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, filepath.Join(p.bin, "pg_ctl"), "-D", p.pgdata, "-w", "stop", "-m", "fast").CombinedOutput()
			if err != nil {
				t.Errorf("остановка PostgreSQL: %v %s", err, out)
			}
		}
	})
	p.run("createdb", "-h", root, "-p", p.port, "probe")
	p.run("createdb", "-h", root, "-p", p.port, "altprobe")
	p.sql(p6Template(member) + p72Bootstrap(member, "normal") + "CREATE EXTENSION mmdb;" + fmt.Sprintf(
		"ALTER ROLE mmdb_collect_probe RENAME TO %[1]s; ALTER ROLE %[1]s PASSWORD '%[2]s'; "+
			"CREATE ROLE p9_other LOGIN PASSWORD '%[2]s'; CREATE ROLE p9_unlabelled LOGIN PASSWORD '%[2]s';", p.role, p.password))
	labelRole := p.role
	p.role += "_renamed"
	p.admin("altprobe", "CREATE EXTENSION mmdb")
	p.stop()
	hba := filepath.Join(p.pgdata, "pg_hba.conf")
	body, err := os.ReadFile(hba)
	if err != nil {
		t.Fatal(err)
	}
	clients := p.role + ",p9_other,p9_unlabelled"
	rules := "local all " + clients + " scram-sha-256\n"
	if transparent {
		rules += "host all " + clients + " 127.0.0.1/32 scram-sha-256\n"
	}
	if err := os.WriteFile(hba, append([]byte(rules), body...), 0600); err != nil {
		t.Fatal(err)
	}
	p.config = p8Config(t, p.applyPG, "").PostgreSQL
	clientConfig := p.config
	if !qualified {
		clientConfig.QualifiedServerSHA256 = ""
	}
	scopes := map[gcs.TransactionScope]bool{
		{Database: "probe", Principal: p9Principal}:    true,
		{Database: "probe", Principal: p9Other}:        true,
		{Database: "altprobe", Principal: p9Principal}: true,
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: p.bridgePath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	bridge := adapter.Probe{Leader: func() *gcs.Service { return p8Leader(c) }, Origin: txOrigin(member),
		Scope: gcs.TransactionScope{Database: "probe"}, OriginTrialCluster: "storage-trial",
		Client: &adapter.ClientTrial{PeerUID: uint32(os.Geteuid()), Scopes: scopes, PostgreSQL: clientConfig, Transparent: transparent},
	}
	ctx, cancel := context.WithCancel(c.ctx)
	done := make(chan error, 1)
	go func() { done <- bridge.ServeProbe(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	p.startTrial()
	p.admin("postgres", fmt.Sprintf(
		"SECURITY LABEL FOR mmdb9 ON ROLE %[1]s IS '%[3]s'; SECURITY LABEL FOR mmdb9 ON ROLE p9_other IS '%[4]s'; "+
			"SECURITY LABEL FOR mmdb9 ON DATABASE probe IS 'probe'; SECURITY LABEL FOR mmdb9 ON DATABASE altprobe IS 'altprobe'; "+
			"ALTER ROLE %[1]s RENAME TO %[2]s; GRANT p9_other TO %[2]s;", labelRole, p.role, p9Principal, p9Other))
	p.publish(0)
	return p
}

func (p *p9Postgres) startTrial() {
	listen, search := "", "pg_catalog"
	if p.transparent {
		listen, search = "127.0.0.1", "pg_catalog,public"
	}
	p.run("pg_ctl", "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-w", "start", "-o",
		"-c listen_addresses="+listen+" -c port="+p.port+" -c unix_socket_directories="+p.root+" -c dynamic_shared_memory_type=mmap "+
			"-c shared_preload_libraries=mmdb -c mmdb.probe_database=probe -c mmdb.adapter_socket="+p.bridgePath+
			" -c mmdb.collect_probe=on -c search_path="+search)
}

func (p *p9Postgres) admin(db, query string) string {
	p.t.Helper()
	return p.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", db, "-c", query)
}

func (p *p9Postgres) local(query string) string {
	p.t.Helper()
	return p.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", "probe", "-U", "mmdb_apply_worker", "-c", query)
}

func (p *p9Postgres) conn(role, db string) *sql.Conn {
	p.t.Helper()
	if role == "" {
		role = p.role
	}
	query := url.Values{"host": {p.root}, "port": {p.port}, "dbname": {db}, "user": {role}, "password": {p.password}, "sslmode": {"disable"}}
	pool, err := sql.Open("postgres", "postgres://?"+query.Encode())
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = pool.Close() })
	conn, err := pool.Conn(p.c.ctx)
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (p *p9Postgres) libpq(path, key, mode string) (*exec.Cmd, <-chan sqlResult) {
	p.t.Helper()
	cmd := exec.CommandContext(p.c.ctx, path, key, mode)
	cmd.Env = append(os.Environ(), "PGHOST="+p.root, "PGPORT="+p.port, "PGDATABASE=probe", "PGUSER="+p.role, "PGPASSWORD="+p.password)
	out := make(chan sqlResult, 1)
	var body bytes.Buffer
	cmd.Stdout, cmd.Stderr = &body, &body
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	go func() {
		err := cmd.Wait()
		out <- sqlResult{body.String(), err}
	}()
	return cmd, out
}

func p9Lookup(c *cluster, conn *sql.Conn, key string) map[string]any {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 4*time.Second)
	defer cancel()
	result := make(chan sqlResult, 1)
	go func() {
		var body string
		err := conn.QueryRowContext(ctx, "SELECT mmdb_client.transaction_status('"+key+"')").Scan(&body)
		result <- sqlResult{body, err}
	}()
	reply := p9Wait(c, result)
	var got map[string]any
	if reply.err != nil {
		c.t.Fatal(reply.err)
	}
	if err := json.Unmarshal([]byte(reply.text), &got); err != nil {
		c.t.Fatal(reply.text, err)
	}
	return got
}

func p9Wait[T any](c *cluster, result <-chan T) T {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for c.ctx.Err() == nil && time.Now().Before(deadline) {
		select {
		case got := <-result:
			return got
		default:
			c.stepSQL()
			time.Sleep(time.Millisecond)
		}
	}
	c.t.Fatal("клиентское ожидание превысило лимит")
	var empty T
	return empty
}

func p9Exec(c *cluster, conn *sql.Conn, query, want string) {
	c.t.Helper()
	err := p8Call(c, func(ctx context.Context) error { _, err := conn.ExecContext(ctx, query); return err })
	state := ""
	if err != nil {
		if e, ok := err.(*pq.Error); ok {
			state = string(e.Code)
		} else {
			c.t.Fatal(err)
		}
	}
	if state != want {
		c.t.Fatalf("SQLSTATE=%s требуется %s: %v (%s)", state, want, err, query)
	}
}

func p9Register(c *cluster, conn *sql.Conn, key string) string {
	c.t.Helper()
	result := p8Call(c, func(ctx context.Context) sqlResult {
		var id string
		err := conn.QueryRowContext(ctx, "SELECT mmdb_client.register_transaction('"+key+"','"+p9Intent+"')").Scan(&id)
		return sqlResult{id, err}
	})
	if result.err != nil || result.text == "" {
		c.t.Fatal(result)
	}
	return result.text
}

func TestClientProtocol(t *testing.T) {
	prefix := os.Getenv("MMDB_P9_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется отдельная установка MMDB_P9_PREFIX и непривилегированный пользователь")
	}
	path := filepath.Join(p8Dir(t), "p9-libpq")
	pc := filepath.Join(prefix, "bin", "pg_config")
	info := func(flag string) string {
		b, err := exec.Command(pc, flag).Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	lib := info("--libdir")
	source, err := filepath.Abs("../../../tests/integration/client_protocol_libpq.c")
	if err != nil {
		t.Fatal(err)
	}
	if b, err := exec.Command("cc", "-I"+info("--includedir"), source, "-L"+lib, "-Wl,-rpath,"+lib, "-lpq", "-o", path).CombinedOutput(); err != nil {
		t.Fatalf("libpq: %v: %s", err, b)
	}
	for member := uint64(1); member <= 3; member++ {
		t.Run(fmt.Sprint(member), func(t *testing.T) {
			c := newClusterWithin(t, Segmented, 80*time.Second)
			c.leader(member)
			c.sqlTick = time.Now()
			txBootstrap(c, member)
			a := p9Open(t, c, prefix, member, true)
			b := p9Open(t, c, prefix, member%3+1, true)
			p9Run(t, c, a, b, path)
		})
	}
	for _, cut := range []string{"decision", "origin", "receipt", "release", "timeout", "evidence"} {
		t.Run(cut, func(t *testing.T) {
			c := newClusterWithin(t, Segmented, 80*time.Second)
			c.leader(1)
			c.sqlTick = time.Now()
			txBootstrap(c, 1)
			a := p9Open(t, c, prefix, 1, cut != "evidence")
			b := p9Open(t, c, prefix, 2, true)
			p9Loss(t, c, a, b, path, cut)
		})
	}
}

func p9Run(t *testing.T, c *cluster, a, b *p9Postgres, wire string) {
	idKey := fmt.Sprintf("%032x", a.member)
	mode, amount, tag := "explicit", "5", "tag=COMMIT tx=0"
	if a.member == 2 {
		mode, amount, tag = "implicit", "4", "tag=INSERT 0 1 tx=0"
	}
	lookup := b.conn("", "probe")
	start := time.Now()
	_, completed := a.libpq(wire, idKey, mode)
	ensurePending := func() {
		t.Helper()
		select {
		case got := <-completed:
			t.Fatalf("преждевременный ответ: %+v", got)
		default:
		}
	}
	var id protocol.TransactionID
	c.until([]uint64{1, 2, 3}, func() bool {
		ensurePending()
		state, err := c.nodes[a.member].InspectAdmission(c.ctx)
		if err != nil || state.ActiveOutcome.Decision != gcs.Commit {
			return false
		}
		if a.local("SELECT count(*) FROM mmdb_apply.applied") != "1" {
			return false
		}
		id = state.Active
		return true
	})
	t.Logf("origin=%d начало_сценария_до_local_marker=%s", a.member, time.Since(start))
	got := p9Lookup(c, lookup, idKey)
	if got["global_id"] != string(id) || got["decision"] != "COMMIT" || got["completion"] != "PENDING" {
		t.Fatal(got)
	}
	local := p73Worker(t, a.applyPG, a.member, a.config.QualifiedServerSHA256)
	remote := p73Worker(t, b.applyPG, a.member, b.config.QualifiedServerSHA256)
	b.worker = remote
	before := time.Now()
	if r := p73Receipt(c, local, id); r.err != nil {
		t.Fatal(r.err)
	}
	originReceiptTime := time.Since(before)
	ensurePending()
	if r := p73Release(c, local, id); r.err == nil {
		t.Fatal("RELEASE с одним receipt")
	}
	b.apply(id, remoteapply.Applied)
	remotePublish := time.Now()
	if r := p73Receipt(c, remote, id); r.err != nil {
		t.Fatal(r.err)
	}
	remoteReceiptTime := time.Since(remotePublish)
	ensurePending()
	releaseStart := time.Now()
	if r := p73Release(c, local, id); r.err != nil || !r.out.Released {
		t.Fatal(r)
	}
	releaseTime := time.Since(releaseStart)
	eligibleStart := time.Now()
	var outcome sqlResult
	c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case outcome = <-completed:
			return true
		default:
			return false
		}
	})
	if outcome.err != nil || !strings.Contains(outcome.text, "id="+string(id)+" tx=0\n") || !strings.Contains(outcome.text, tag+"\nreuse=22023 tx=0\n") {
		t.Fatalf("wire: %+v", outcome)
	}
	if mode == "explicit" && !strings.Contains(outcome.text, "tag=BEGIN tx=2\ntag=INSERT 0 1 tx=2\ntag=UPDATE 1 tx=2\n") {
		t.Fatal(outcome.text)
	}
	t.Logf("origin=%d key=%s global_id=%s mode=%s wire=%q полный_цикл=%s receipt_apply_release_ack=%s", a.member, idKey, id, mode, outcome.text, time.Since(start), time.Since(before))
	t.Logf("origin=%d origin_receipt=%s remote_receipt=%s release=%s eligibility_и_wire=%s",
		a.member, originReceiptTime, remoteReceiptTime, releaseTime, time.Since(eligibleStart))
	for _, p := range []*p9Postgres{a, b} {
		if value := p.local("SELECT id||'|'||shard||'|'||amount||'|'||note FROM public.accounts"); value != "1|7|"+amount+"|p9" {
			t.Fatal(value)
		}
		if value := p.local("SELECT watermark||'|'||generation FROM mmdb_apply.prefix"); value != fmt.Sprintf("1|pg-%d", p.member) {
			t.Fatal(value)
		}
	}
	before = time.Now()
	got = p9Lookup(c, lookup, idKey)
	if got["global_id"] != string(id) || got["decision"] != "COMMIT" || got["completion"] != "RELEASED" {
		t.Fatal(got)
	}
	t.Logf("lookup=%s outcome=%v", time.Since(before), got)
	client := exec.CommandContext(c.ctx, filepath.Join(b.bin, "psql"), "-XAt", "-v", "ON_ERROR_STOP=1", "-h", b.root,
		"-p", b.port, "-U", b.role, "-d", "probe", "-c", "SELECT mmdb_client.transaction_status('"+idKey+"')")
	client.Env = append(os.Environ(), "PGPASSWORD="+b.password)
	psql := p8Call(c, func(context.Context) sqlResult {
		body, err := client.CombinedOutput()
		return sqlResult{string(body), err}
	})
	if psql.err != nil || !strings.Contains(psql.text, string(id)) || !strings.Contains(psql.text, `"completion":"RELEASED"`) {
		t.Fatal(psql)
	}
	before = time.Now()
	if existing := p9Register(c, lookup, idKey); existing != string(id) {
		t.Fatal(existing)
	}
	t.Logf("origin=%d duplicate_registration=%s", a.member, time.Since(before))
	p9Exec(c, lookup, "/*mmdb:key="+idKey+"*/ BEGIN", "55000")
	p9Exec(c, lookup, "BEGIN", "22023")
	p9Exec(c, lookup, "SELECT mmdb_client.register_transaction('"+idKey+"','"+strings.Repeat("a", 64)+"')", "23505")
	other := b.conn("p9_other", "probe")
	alt := b.conn("", "altprobe")
	for _, conn := range []*sql.Conn{other, alt} {
		if out := p9Lookup(c, conn, idKey); out["decision"] != "NOT_FOUND" {
			t.Fatal(out)
		}
		if next := p9Register(c, conn, idKey); next == string(id) {
			t.Fatal("пространства K5 совпали")
		}
	}
	p9Exec(c, b.conn("p9_unlabelled", "probe"), "SELECT mmdb_client.transaction_status('"+idKey+"')", "42501")
	p9Exec(c, lookup, "SET ROLE p9_other", "0A000")
	p9Exec(c, alt, "SET ROLE p9_other", "")
	p9Exec(c, alt, "SELECT mmdb_client.transaction_status('"+idKey+"')", "42501")
	p9Exec(c, alt, "RESET ROLE", "")
	p9Exec(c, lookup, "PREPARE p9 AS SELECT 1", "0A000")
	p9Exec(c, lookup, "BEGIN; SELECT 1; COMMIT", "0A000")
	p9Exec(c, lookup, "SELECT mmdb_client.transaction_status('xyz')", "22023")
	p9Exec(c, lookup, "SELECT mmdb_client.register_transaction('xyz','"+p9Intent+"')", "22023")
	p9Exec(c, lookup, "SELECT 1", "")
	p9Exec(c, lookup, "/*mmdb:key="+idKey+"*/ INSERT INTO public.accounts(id,shard) VALUES(19,7) RETURNING id", "0A000")
	err := p8Call(c, func(ctx context.Context) error { _, err := lookup.ExecContext(ctx, "SELECT $1::text", "x"); return err })
	if e, ok := err.(*pq.Error); !ok || e.Code != "0A000" {
		t.Fatalf("Extended Query: %v", err)
	}
	if got := p9Lookup(c, lookup, idKey); got["decision"] != "COMMIT" {
		t.Fatal(got)
	}
	p9Session(t, c, a, b, idKey, string(id))
}

func p9Session(t *testing.T, c *cluster, a, b *p9Postgres, committedKey, committedID string) {
	t.Helper()
	origin := a.conn("", "probe")
	observer := b.conn("", "probe")
	a.publish(1)
	b.publish(1)
	txReady(c, a.member, a.member, 1)
	txReady(c, a.member, b.member, 1)
	validation := time.Now()
	p9Exec(c, origin, "SELECT mmdb_client.transaction_capabilities()", "")
	t.Logf("origin=%d authenticated_scope_query=%s", a.member, time.Since(validation))
	const unclaimedKey = "00000000000000000000000000000026"
	unclaimed := p9Register(c, origin, unclaimedKey)
	// database/sql закрывает физическое соединение при ErrBadConn.
	disconnect := func() {
		t.Helper()
		if err := origin.Raw(func(any) error { return sqldriver.ErrBadConn }); err != sqldriver.ErrBadConn {
			t.Fatal(err)
		}
		origin = a.conn("", "probe")
		p9Exec(c, origin, "SELECT mmdb_client.transaction_capabilities()", "")
	}
	disconnect()
	out := p9Lookup(c, origin, unclaimedKey)
	slot, err := c.nodes[a.member].InspectAdmission(c.ctx)
	if err != nil || slot.Active != "" || out["global_id"] != unclaimed || out["decision"] != "UNDECIDED" ||
		p9Register(c, origin, unclaimedKey) != unclaimed {
		t.Fatal(out, slot, err)
	}
	t.Logf("origin=%d key=%s global_id=%s case=before-admission decision=%v", a.member, unclaimedKey, unclaimed, out)
	for i, ending := range []string{"rollback", "error", "before-sql", "disconnect"} {
		key := fmt.Sprintf("%032x", i+39)
		id := p9Register(c, origin, key)
		if out := p9Lookup(c, observer, key); out["global_id"] != id || out["decision"] != "UNDECIDED" {
			t.Fatal(out)
		}
		begin := "/*mmdb:key=" + key + "*/ BEGIN"
		p9Exec(c, origin, begin, "")
		if got := p9Lookup(c, observer, key); got["decision"] != "UNDECIDED" || got["global_id"] != id {
			t.Fatal(got)
		}
		p9Exec(c, observer, begin, "55000")
		if ending != "before-sql" {
			p9Exec(c, origin, "INSERT INTO public.accounts(id,shard) VALUES(13,1)", "")
		}
		switch ending {
		case "error":
			p9Exec(c, origin, "INSERT INTO public.accounts(id,shard) VALUES(13,1)", "23505")
			p9Exec(c, origin, "ROLLBACK", "")
		case "rollback":
			p9Exec(c, origin, "ROLLBACK", "")
		case "before-sql", "disconnect":
			disconnect()
		}
		c.until([]uint64{1, 2, 3}, func() bool {
			s, err := c.nodes[a.member].InspectAdmission(c.ctx)
			return err == nil && s.Active == ""
		})
		got := p9Lookup(c, observer, key)
		if got["decision"] != "ABORT" || got["reason"] != "REVOKED" || got["completion"] != "RELEASED" ||
			got["global_id"] != id || a.local("SELECT count(*) FROM public.accounts WHERE id=13") != "0" {
			t.Fatal(ending, got)
		}
		p9Exec(c, origin, "BEGIN", "22023")
		p9Exec(c, origin, begin, "55000")
		t.Logf("origin=%d key=%s global_id=%s case=%s decision=%v", a.member, key, id, ending, got)
	}
	p9Exec(c, origin, "RESET ALL", "0A000")
	p9Exec(c, origin, "DISCARD ALL", "0A000")
	if a.member == 1 {
		p9CancelBeforeDecision(t, c, a, observer)
		p9AgreedAbort(t, c, a, observer)
	}
	a.stop()
	elapsed := time.Now()
	if out := p9Lookup(c, observer, committedKey); out["global_id"] != committedID || out["completion"] != "RELEASED" {
		t.Fatal(out)
	}
	a.startTrial()
	if got := a.local("SELECT count(*) FROM mmdb_apply.applied WHERE global_id='" + committedID + "'"); got != "1" {
		t.Fatal(got)
	}
	if out := p9Lookup(c, a.conn("", "probe"), committedKey); out["global_id"] != committedID || out["decision"] != "COMMIT" {
		t.Fatal(out)
	}
	t.Logf("origin=%d restart_lookup=%s", a.member, time.Since(elapsed))
	if a.member == 3 {
		p9RecoverKey(t, c, a, b, observer, committedKey, committedID)
	}
	for member := uint64(1); member <= 3; member++ {
		c.net.isolate(member, true)
	}
	for _, key := range []string{committedKey, strings.Repeat("a", 32)} {
		if got := p9Lookup(c, observer, key); got["decision"] != "UNKNOWN" || got["completion"] != "UNKNOWN" ||
			got["global_id"] != nil {
			t.Fatal(got)
		}
	}
}

func p9RecoverKey(t *testing.T, c *cluster, a, b *p9Postgres, observer *sql.Conn, key, id string) {
	t.Helper()
	start := time.Now()
	checkpoints := p8Dir(t)
	target := p8Controller(t, p8Config(t, a.applyPG, checkpoints))
	donor := p8Controller(t, p8Config(t, b.applyPG, checkpoints))
	for _, item := range []struct {
		node       *p9Postgres
		controller *recovery.Controller
	}{{a, target}, {b, donor}} {
		if err := item.controller.Initialize(p8SystemID(item.node.applyPG), txOrigin(item.node.member).Generation); err != nil {
			t.Fatal(err)
		}
	}
	p8AssertReady(t, p8Run(c, donor), 1)
	type checkpoint struct {
		id  string
		err error
	}
	cp := p8Call(c, func(ctx context.Context) checkpoint {
		d, _, err := donor.CaptureCheckpoint(ctx)
		return checkpoint{d, err}
	})
	if cp.err != nil || cp.id == "" {
		t.Fatal(cp)
	}
	system := p8Workspace(t, a.applyPG)
	assertOutcome := func(conn *sql.Conn) {
		t.Helper()
		if out := p9Lookup(c, conn, key); out["global_id"] != id || out["decision"] != "COMMIT" || out["completion"] != "RELEASED" {
			t.Fatal(out)
		}
	}
	assertOutcome(observer)
	a.sql("ALTER ROLE mmdb_collect_probe RENAME TO " + a.role + "; ALTER ROLE " + a.role + " PASSWORD '" + a.password + "'; CREATE EXTENSION mmdb;")
	hba := filepath.Join(a.pgdata, "pg_hba.conf")
	body, err := os.ReadFile(hba)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hba, append([]byte("local probe "+a.role+" scram-sha-256\n"), body...), 0600); err != nil {
		t.Fatal(err)
	}
	a.stop()
	a.startTrial()
	a.admin("postgres", "SECURITY LABEL FOR mmdb9 ON ROLE "+a.role+" IS '"+p9Principal+"'; SECURITY LABEL FOR mmdb9 ON DATABASE probe IS 'probe';")
	blocked := p8Run(c, target)
	if blocked.err == nil || blocked.status.Phase != recovery.RestoreRequired {
		t.Fatal(blocked)
	}
	generation := "pg-3-p9-restored"
	if err := p8Call(c, func(ctx context.Context) error { return target.BeginRestore(ctx, cp.id, generation, system) }); err != nil {
		t.Fatal(err)
	}
	restored := p8Run(c, target)
	p8AssertReady(t, restored, 1)
	if restored.status.Local.Generation != generation ||
		a.local("SELECT count(*) FROM mmdb_apply.applied WHERE global_id='"+id+"'") != "1" ||
		a.local("SELECT amount FROM public.accounts WHERE id=1") != "5" {
		t.Fatal(restored)
	}
	actual := a.conn("", "probe")
	assertOutcome(actual)
	// Журнал GCS сохраняет binding, даже когда первоначальный лидер недоступен.
	old := p8Leader(c)
	c.net.isolate(a.member, true)
	c.until([]uint64{1, 2, 3}, func() bool { leader := p8Leader(c); return leader != nil && leader != old })
	assertOutcome(observer)
	if err := p8Leader(c).Compact(c.ctx); err != nil {
		t.Fatal(err)
	}
	c.net.isolate(a.member, false)
	for i := uint64(1); i <= 3; i++ {
		c.stop(i)
	}
	c.net.mu.Lock()
	c.net.queue = nil
	c.net.mu.Unlock()
	for i := uint64(1); i <= 3; i++ {
		c.start(i, false, nil)
	}
	c.until([]uint64{1, 2, 3}, func() bool { return p8Leader(c) != nil })
	assertOutcome(actual)
	t.Logf("origin=%d PGDATA generation=%s checkpoint=%s watermark=%d global_id=%s восстановление_и_lookup=%s",
		a.member, generation, cp.id, restored.status.LocalWatermark, id, time.Since(start))
}
