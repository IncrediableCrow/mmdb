package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

type p71Capture struct {
	c                *cluster
	origin           uint64
	prefix           string
	sql              func(...string) <-chan sqlResult
	wait             func(<-chan sqlResult) sqlResult
	cut              <-chan struct{}
	start            chan struct{}
	originOID        string
	root, data, port string
	inspect          func(string) string
	decisionCut      <-chan struct{}
	decisionRelease  chan struct{}
}

type applyPG struct {
	t                 *testing.T
	c                 *cluster
	bin, root, pgdata string
	member            uint64
	port              string
	worker            *remoteapply.Worker
}

func (p *applyPG) run(bin string, args ...string) string {
	p.t.Helper()
	started := time.Now()
	deadline, _ := p.c.ctx.Deadline()
	cmd := exec.CommandContext(p.c.ctx, filepath.Join(p.bin, bin), args...)
	out, err := cmd.CombinedOutput()
	if bin == "initdb" {
		p.t.Logf("initdb: remaining_at_start=%s elapsed=%s context=%v process=%v",
			deadline.Sub(started), time.Since(started), p.c.ctx.Err(), cmd.ProcessState)
	}
	if err != nil {
		p.t.Fatalf("%s: %v: %s", bin, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (p *applyPG) sql(query string) string {
	p.t.Helper()
	return p.run("psql", "-XAt", "-q", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", "probe", "-c", query)
}

func (p *applyPG) start() {
	p.run("pg_ctl", "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-w", "start", "-o",
		"-c listen_addresses= -c port="+p.port+" -c unix_socket_directories="+p.root+" -c dynamic_shared_memory_type=mmap -c shared_preload_libraries=mmdb -c deadlock_timeout=100ms")
}
func (p *applyPG) stop() {
	p.run("pg_ctl", "-D", p.pgdata, "-w", "stop", "-m", "fast")
}

func (p *applyPG) publish(watermark uint64) {
	stamp := p.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", p.port, "-d", "postgres",
		"-c", "SELECT (extract(epoch FROM (pg_catalog.pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint")
	start, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		p.t.Fatal(err)
	}
	if err = adapter.PublishReadiness(p.pgdata, adapter.ReadinessEvidence{
		Generation: fmt.Sprintf("pg-%d", p.member), Recovery: 1, Watermark: watermark, Epoch: 1, Member: p.member, PostmasterStart: start,
	}); err != nil {
		p.t.Fatal(err)
	}
}

func openApplyPG(t *testing.T, c *cluster, prefix string, leader, member uint64) *applyPG {
	root, err := os.MkdirTemp("", "mmdb-p71-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	p := &applyPG{t: t, c: c, bin: filepath.Join(prefix, "bin"), root: root, pgdata: filepath.Join(root, "data"), member: member, port: "55496"}
	p.run("initdb", "-D", p.pgdata, "-A", "trust", "--no-locale", "--encoding=UTF8")
	p.start()
	t.Cleanup(func() {
		body, err := exec.Command(filepath.Join(p.bin, "pg_ctl"), "-D", p.pgdata, "-w", "stop", "-m", "fast").CombinedOutput()
		if err != nil {
			t.Errorf("stop: %v %s", err, body)
		}
	})
	p.run("createdb", "-h", p.root, "-p", "55496", "probe")
	p.sql(strings.Repeat("CREATE TABLE public.oid_padding(n int); DROP TABLE public.oid_padding;", int(member)+5) + p6Tables +
		remoteapply.MetadataDDL() + `
CREATE ROLE mmdb_apply_worker LOGIN;
GRANT pg_read_all_settings TO mmdb_apply_worker;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO mmdb_apply_worker;
GRANT USAGE ON SCHEMA mmdb_apply TO mmdb_apply_worker;
GRANT EXECUTE ON FUNCTION mmdb_apply.validate_relation(regclass) TO mmdb_apply_worker;
GRANT EXECUTE ON FUNCTION mmdb_apply.require_durable_commit(),mmdb_apply.flush_observed_wal(text) TO mmdb_apply_worker;
GRANT SELECT,INSERT,UPDATE,DELETE ON public.accounts,public.accounts_aux TO mmdb_apply_worker;
GRANT SELECT,INSERT ON mmdb_apply.applied TO mmdb_apply_worker;
GRANT SELECT,UPDATE ON mmdb_apply.prefix TO mmdb_apply_worker;
` + fmt.Sprintf("INSERT INTO mmdb_apply.prefix VALUES(true,2,'storage-trial',%d,1,'pg-%d',0);", member, member))
	p.publish(0)
	p.worker, err = remoteapply.Open(remoteapply.Config{
		Cluster: "storage-trial", Origin: txOrigin(member), Database: "probe", User: "mmdb_apply_worker",
		PGData: p.pgdata, SocketDir: p.root, Port: 55496, LockTimeout: 100 * time.Millisecond,
	}, c.nodes[leader])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.worker.Close() })
	return p
}

type applyReply struct {
	result remoteapply.Result
	err    error
}

func (p *applyPG) apply(id protocol.TransactionID, want remoteapply.Status) remoteapply.Result {
	p.t.Helper()
	reply := txCall(p.c, []uint64{1, 2, 3}, func(ctx context.Context) applyReply {
		result, err := p.worker.Apply(ctx, id)
		return applyReply{result, err}
	})
	ok := want == remoteapply.Applied || want == remoteapply.AlreadyApplied || want == remoteapply.NoPosition
	if reply.result.Status != want || (reply.err == nil) != ok {
		p.t.Fatalf("member=%d expected=%s result=%+v error=%v", p.member, want, reply.result, reply.err)
	}
	p.t.Logf("apply=%s member=%d watermark=%d metrics=%+v", want, p.member, reply.result.Watermark, reply.result.Metrics)
	return reply.result
}

func TestRemoteApplyDifferentialApply(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется MMDB_P6_PREFIX и непривилегированный пользователь")
	}
	for origin := uint64(1); origin <= 3; origin++ {
		t.Run(fmt.Sprint(origin), func(t *testing.T) {
			p5PostgreSQL(t, prefix, origin, true, false, "", func(f p71Capture) { p71Differential(t, f) })
		})
	}
}

func p71Differential(t *testing.T, f p71Capture) {
	const uuid = "00112233-4455-6677-8899-aabbccddeeff"
	commands := []string{
		"BEGIN",
		"INSERT INTO public.accounts VALUES(1,2,-3,'true','','','" + uuid + "'),(2,0,NULL,NULL,NULL,NULL,NULL)",
		"UPDATE public.accounts SET amount=10 WHERE id=1",
		"UPDATE public.accounts SET id=3 WHERE id=1",
		"UPDATE public.accounts SET shard=1 WHERE id=2",
		"DELETE FROM public.accounts WHERE id=2",
		"INSERT INTO public.accounts(id,shard) VALUES(2,4)",
		"INSERT INTO public.accounts(id,shard) VALUES(9,4)",
		"DELETE FROM public.accounts WHERE id=9",
		"INSERT INTO public.accounts_aux(id,shard) VALUES(2,4),(2,5)",
		"UPDATE public.accounts_aux SET note='Юникод' WHERE shard=5",
		"SELECT pg_catalog.pg_current_xact_id()", "COMMIT",
	}
	client := f.sql(commands...)
	f.c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case <-f.cut:
			return true
		default:
			return false
		}
	})
	state, err := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
	if err != nil || state.Active == "" {
		t.Fatal(state, err)
	}
	grant := state.ActiveOutcome.Grant
	close(f.start)
	captured := f.wait(client)
	if captured.err == nil || !strings.Contains(captured.text, "изолированная проверка завершена откатом") {
		t.Fatal("collector не завершил локальную попытку откатом")
	}
	var material []byte
	var hash [32]byte
	for _, line := range strings.Split(captured.text, "\n") {
		_, tail, ok := strings.Cut(line, "DETAIL:  P6 ")
		if !ok {
			continue
		}
		fields := strings.Fields(tail)
		if len(fields) != 2 {
			t.Fatal("некорректный collector envelope")
		}
		material, err = hex.DecodeString(fields[1])
		if err != nil {
			t.Fatal(err)
		}
		n, err := hex.Decode(hash[:], []byte(fields[0]))
		if err != nil || n != 32 {
			t.Fatal("некорректный collector fingerprint")
		}
	}
	if len(material) < 109 {
		t.Fatal("нет MWS material в captured ответе")
	}
	xid := binary.BigEndian.Uint64(material[92:100])
	decoded, err := writeset.Validate(material, hash, writeset.Binding{ID: string(grant.ID), Grant: grant.Index, Member: f.origin, Epoch: 1,
		FullTransactionID: xid, Generation: grant.Origin.Generation})
	if err != nil || len(decoded.Operations) != 12 {
		t.Fatal("unexpected collector material", len(decoded.Operations), err)
	}
	request := txCommit(grant)
	request.Material, request.Fingerprint, request.FullTransactionID = material, hash, xid
	decision := transact(f.c, f.origin, "p71-test-decision", request, "")
	if decision.Decision != gcs.Commit || decision.Sequence != 1 || decision.ReceiptCount != 0 || decision.Released {
		t.Fatal(decision)
	}

	queries := []string{
		"SELECT id,shard,coalesce(amount::text,'∅'),coalesce(enabled::text,'∅'),coalesce(note,'∅'),coalesce(encode(body,'hex'),'∅'),coalesce(token::text,'∅') FROM public.accounts ORDER BY id",
		"SELECT id,shard,coalesce(amount::text,'∅'),coalesce(enabled::text,'∅'),coalesce(note,'∅'),coalesce(encode(body,'hex'),'∅'),coalesce(token::text,'∅') FROM public.accounts_aux ORDER BY id,shard",
	}
	for _, target := range []uint64{1, 2, 3} {
		if target == f.origin {
			continue
		}
		p := openApplyPG(t, f.c, f.prefix, f.origin, target)
		targetOID := p.sql("SELECT 'public.accounts'::regclass::oid")
		if targetOID == f.originOID {
			t.Fatal("одинаковый локальный OID в differential fixture", targetOID)
		}
		t.Logf("origin=%d oid=%s target=%d oid=%s", f.origin, f.originOID, target, targetOID)
		if f.origin == 1 && target == 2 {
			p.sql("INSERT INTO public.accounts(id,shard) VALUES(2,0)")
			p.apply(grant.ID, remoteapply.Mismatch)
			if got := p.sql("SELECT id,shard FROM public.accounts ORDER BY id"); got != "2|0" {
				t.Fatal("частичный apply", got)
			}
			p.sql("DELETE FROM public.accounts; ALTER TABLE mmdb_apply.applied ADD CONSTRAINT p71_metadata_failure CHECK (sequence <> 1) NOT VALID")
			p.apply(grant.ID, remoteapply.Integrity)
			if got := p.sql("SELECT (SELECT count(*) FROM public.accounts),(SELECT count(*) FROM public.accounts_aux),watermark FROM mmdb_apply.prefix"); got != "0|0|0" {
				t.Fatal(got)
			}
			p.sql("ALTER TABLE mmdb_apply.applied DROP CONSTRAINT p71_metadata_failure")
		}
		p.apply(grant.ID, remoteapply.Applied)
		p.run("createdb", "-h", p.root, "-p", "55496", "reference")
		ref := func(query string) string {
			return p.run("psql", "-XAt", "-q", "-v", "ON_ERROR_STOP=1", "-h", p.root, "-p", "55496", "-d", "reference", "-c", query)
		}
		ref(p6Tables + strings.Join(commands, ";"))
		for _, query := range queries {
			got, expected := p.sql(query), ref(query)
			if got == "" || got != expected {
				t.Fatal("differential mismatch", got, expected)
			}
		}
		proof := p.sql("SELECT sequence,global_id,encode(fingerprint,'hex'),encode(logical_fingerprint,'hex'),watermark FROM mmdb_apply.applied CROSS JOIN mmdb_apply.prefix")
		if proof != fmt.Sprintf("1|%s|%x|%x|1", grant.ID, hash, decoded.LogicalFingerprint) {
			t.Fatal("неверный applied marker", proof)
		}
		p.apply(grant.ID, remoteapply.AlreadyApplied)
		if f.origin == 1 && target == 2 {
			p.stop()
			p.start()
			p.apply(grant.ID, remoteapply.NotReady)
			p.publish(1)
			p.apply(grant.ID, remoteapply.AlreadyApplied)
		}
	}
	state, err = f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
	if err != nil || state.ActiveOutcome.Decision != gcs.Commit || state.ActiveOutcome.ReceiptCount != 0 || state.ActiveOutcome.Released || state.Registered != 1 || state.Sequence != 1 {
		t.Fatal(state, err)
	}
}

func TestRemoteApplySyntheticApply(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется MMDB_P6_PREFIX и непривилегированный пользователь")
	}
	c := newCluster(t, Segmented)
	txBootstrap(c, 1)
	c.sqlTick = time.Now()
	p := openApplyPG(t, c, prefix, 1, 2)
	makeDecision := func(label string, decision gcs.Decision, operations []p71Op) (gcs.GrantToken, gcs.TransactionOutcome) {
		reg := gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: label}, Intent: sha256.Sum256([]byte(label))}
		id := transact(c, 1, "p71-reg-"+label, reg, "").ID
		token := txGrant(c, 1, 1, id, "p71-grant-"+label)
		state, err := c.nodes[1].InspectAdmission(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		req := gcs.TransactionRequest{Operation: gcs.ChooseDecision, Decision: decision, Reason: "ROLLBACK", ID: id, Token: token, Origin: token.Origin}
		if decision == gcs.Commit {
			req.FullTransactionID = 42
			req.Material = p71Encode(token, state.ActiveOutcome.RequiredWatermark, operations)
			req.Fingerprint = sha256.Sum256(req.Material)
		}
		return token, transact(c, 1, "p71-dec-"+label, req, "")
	}
	p.apply(protocol.TransactionID(strings.Repeat("a", 64)), remoteapply.NotReady)
	abort, _ := makeDecision("abort", gcs.Abort, nil)
	transact(c, 1, "p71-release-abort", gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: abort.ID, Token: abort, Origin: abort.Origin}, "")
	txReady(c, 1, 1, 1)
	reg := gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "revoke"}, Intent: sha256.Sum256([]byte("revoke"))}
	id := transact(c, 1, "p71-reg-revoke", reg, "").ID
	token := txGrant(c, 1, 1, id, "p71-grant-revoke")
	p.apply(token.ID, remoteapply.NotReady)
	transact(c, 1, "p71-revoke", gcs.TransactionRequest{Operation: gcs.ResolveTransaction, ID: token.ID, Token: token, Origin: token.Origin}, "")
	p.apply(token.ID, remoteapply.NoPosition)

	note := strings.Repeat("é", 900)
	body := make([]byte, 500)
	want := writeset.Row{ID: 1, Shard: 2, Note: &note, Body: body}
	commit, _ := makeDecision("toast", gcs.Commit, []p71Op{{kind: 1, new: &want}})
	if err := adapter.PublishReadiness(p.pgdata, adapter.ReadinessEvidence{
		Generation: "stale", Recovery: 1, Epoch: 1, Member: 2, PostmasterStart: 1,
	}); err != nil {
		t.Fatal(err)
	}
	p.apply(commit.ID, remoteapply.NotReady)
	p.publish(0)
	p.apply(commit.ID, remoteapply.NotReady)
	p.apply(abort.ID, remoteapply.Applied)
	if got := p.sql("SELECT watermark, (SELECT count(*) FROM public.accounts) FROM mmdb_apply.prefix"); got != "1|0" {
		t.Fatal(got)
	}
	p.sql("ALTER TABLE public.accounts ALTER COLUMN note SET STORAGE EXTERNAL; ALTER TABLE public.accounts SET (toast_tuple_target=128)")
	held := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		cmd := exec.Command(filepath.Join(p.bin, "psql"), "-X", "-q", "-h", p.root, "-p", "55496", "-d", "probe", "-c",
			"BEGIN; SELECT pg_advisory_xact_lock(1296909378,5); SELECT pg_sleep(0.7); ROLLBACK;")
		if err := cmd.Start(); err != nil {
			return
		}
		close(held)
		_ = cmd.Wait()
	}()
	<-held
	c.until([]uint64{1, 2, 3}, func() bool {
		return p.sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted AND classid=1296909378") == "1"
	})
	p.apply(commit.ID, remoteapply.Retryable)
	retry := txCall(c, []uint64{1, 2, 3}, func(ctx context.Context) applyReply {
		ctx, cancel := context.WithTimeout(ctx, 45*time.Millisecond)
		defer cancel()
		result, err := p.worker.Apply(ctx, commit.ID)
		return applyReply{result, err}
	})
	if retry.result.Status != remoteapply.Retryable {
		t.Fatal("cancellation", retry)
	}
	<-done
	if got := p.sql("SELECT watermark FROM mmdb_apply.prefix"); got != "1" {
		t.Fatal(got)
	}

	p.sql("ALTER TABLE public.accounts ADD COLUMN unexpected int")
	p.apply(commit.ID, remoteapply.Invalid)
	p.sql("ALTER TABLE public.accounts DROP COLUMN unexpected")
	// Для исходного tuple descriptor без dropped attributes используется новая тестовая таблица.
	p.sql("DROP TABLE public.accounts; CREATE TABLE public.accounts(id bigint PRIMARY KEY,shard integer NOT NULL,amount smallint,enabled boolean,note text COLLATE \"C\",body bytea,token uuid); GRANT SELECT,INSERT,UPDATE,DELETE ON public.accounts TO mmdb_apply_worker; ALTER TABLE public.accounts ALTER COLUMN note SET STORAGE EXTERNAL; ALTER TABLE public.accounts SET (toast_tuple_target=128)")
	p.apply(commit.ID, remoteapply.Applied)
	if got := p.sql("SELECT octet_length(note),octet_length(body),pg_column_toast_chunk_id(note) IS NOT NULL FROM public.accounts"); got != "1800|500|t" {
		t.Fatal("TOAST", got)
	}
	p.sql("UPDATE mmdb_apply.applied SET fingerprint=decode(repeat('00',32),'hex') WHERE sequence=2")
	p.apply(commit.ID, remoteapply.Integrity)
	p.sql("UPDATE mmdb_apply.applied SET fingerprint=decode('" + fmt.Sprintf("%x", sha256.Sum256(p71Encode(commit, 1, []p71Op{{kind: 1, new: &want}}))) + "','hex'), sequence=3 WHERE global_id='" + string(commit.ID) + "'")
	p.apply(commit.ID, remoteapply.Integrity)
	p.sql("UPDATE mmdb_apply.applied SET sequence=2 WHERE global_id='" + string(commit.ID) + "'")
	// Только тестовые P4 receipts разрешают переход к следующему решению.
	release := func(token gcs.GrantToken, floor uint64, operations []p71Op) {
		state, err := c.nodes[1].InspectAdmission(c.ctx)
		if err != nil || state.ActiveOutcome.Grant != token {
			t.Fatal(state, err)
		}
		for _, m := range []uint64{1, 2} {
			proof := txProof(token, state.ActiveOutcome, m)
			proof.Receipt.Fingerprint = sha256.Sum256(p71Encode(token, floor, operations))
			transact(c, 1, fmt.Sprintf("p71-synthetic-proof-%d-%d", token.Index, m), proof, "")
		}
		transact(c, 1, fmt.Sprintf("p71-release-%d", token.Index),
			gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: token.ID, Token: token, Origin: token.Origin}, "")
		txReady(c, 1, 1, state.ActiveOutcome.Sequence)
	}
	release(commit, 1, []p71Op{{kind: 1, new: &want}})
	next := writeset.Row{ID: 1, Shard: 9}
	updateOps := []p71Op{{kind: 2, old: &want, new: &next}}
	update, _ := makeDecision("update-existing", gcs.Commit, updateOps)
	p.sql("UPDATE public.accounts SET shard=9,note=NULL,body=NULL")
	p.apply(update.ID, remoteapply.Mismatch)
	p.sql("DELETE FROM public.accounts")
	p.apply(update.ID, remoteapply.Mismatch)
	if got := p.sql("SELECT watermark FROM mmdb_apply.prefix"); got != "2" {
		t.Fatal(got)
	}
	p.sql("INSERT INTO public.accounts(id,shard,note,body) VALUES(1,2,repeat('é',900),decode(repeat('00',500),'hex'))")
	p.deadlock(update.ID)
	if got := p.sql("SELECT watermark FROM mmdb_apply.prefix"); got != "2" {
		t.Fatal(got)
	}
	p.apply(update.ID, remoteapply.Applied)
	p.apply(update.ID, remoteapply.AlreadyApplied)
	release(update, 2, updateOps)
	remove, _ := makeDecision("delete-existing", gcs.Commit, []p71Op{{kind: 3, old: &next}})
	p.sql("DELETE FROM public.accounts")
	p.apply(remove.ID, remoteapply.Mismatch)
	p.sql("INSERT INTO public.accounts(id,shard,note) VALUES (1,9,repeat('x',2049))")
	p.apply(remove.ID, remoteapply.Mismatch)
	p.sql("UPDATE public.accounts SET note=NULL")
	p.apply(remove.ID, remoteapply.Applied)
	if row := p.sql("SELECT watermark,(SELECT count(*) FROM public.accounts) FROM mmdb_apply.prefix"); row != "4|0" {
		t.Fatal(row)
	}

}

// Независимый fixture удерживает row-exclusive lock до попытки захвата
// общего ownership. Production apply использует обратный, правильный порядок.
func (p *applyPG) deadlock(id protocol.TransactionID) {
	p.t.Helper()
	dsn := url.URL{Scheme: "postgresql", Path: "/probe",
		RawQuery: (url.Values{"host": {p.root}, "port": {"55496"}, "sslmode": {"disable"}}).Encode()}
	db, err := sql.Open("postgres", dsn.String())
	if err != nil {
		p.t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(p.c.ctx, nil)
	if err != nil {
		p.t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(p.c.ctx, "SET LOCAL deadlock_timeout='5s'; LOCK TABLE public.accounts IN ROW EXCLUSIVE MODE"); err != nil {
		p.t.Fatal(err)
	}
	worker, err := remoteapply.Open(remoteapply.Config{Cluster: "storage-trial", Origin: txOrigin(p.member),
		Database: "probe", User: "mmdb_apply_worker", PGData: p.pgdata, SocketDir: p.root,
		Port: 55496, LockTimeout: 2 * time.Second}, p.c.nodes[1])
	if err != nil {
		p.t.Fatal(err)
	}
	defer worker.Close()
	reply := make(chan applyReply, 1)
	go func() {
		out, err := worker.Apply(p.c.ctx, id)
		reply <- applyReply{out, err}
	}()
	p.c.until([]uint64{1, 2, 3}, func() bool {
		return p.sql("SELECT count(*) FROM pg_locks WHERE relation='public.accounts'::regclass AND mode='ShareRowExclusiveLock' AND NOT granted") == "1"
	})
	if _, err = tx.ExecContext(p.c.ctx, "SELECT pg_advisory_xact_lock(1296909378,5)"); err != nil {
		p.t.Fatal(err)
	}
	r := <-reply
	var pg interface{ SQLState() string }
	if r.result.Status != remoteapply.Retryable || !errors.As(r.err, &pg) || pg.SQLState() != "40P01" {
		p.t.Fatalf("ожидался SQLSTATE 40P01, получен %+v (%v)", r.result, r.err)
	}
	p.t.Log("40P01: выполнен rollback apply до повтора с тем же ID")
}

type p71Op struct {
	kind     byte
	old, new *writeset.Row
}

func p71Encode(token gcs.GrantToken, floor uint64, operations []p71Op) []byte {
	body := append([]byte("MWS\x01"), string(token.ID)...)
	for _, n := range []uint64{token.Index, uint64(token.Origin.Member), uint64(token.Origin.Epoch), 42, floor} {
		body = binary.BigEndian.AppendUint64(body, n)
	}
	body = append(body, byte(len(token.Origin.Generation)))
	body = append(body, token.Origin.Generation...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(operations)))
	schema := sha256.Sum256([]byte("MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id"))
	for _, op := range operations {
		body = append(body, 1)
		body = append(body, schema[:]...)
		body = append(body, op.kind)
		for _, r := range []*writeset.Row{op.old, op.new} {
			if r == nil {
				continue
			}
			body = append(body, 1)
			body = binary.BigEndian.AppendUint64(body, uint64(r.ID))
			body = append(body, 1)
			body = binary.BigEndian.AppendUint32(body, uint32(r.Shard))
			body = append(body, 0, 0)
			if r.Note == nil {
				body = append(body, 0)
			} else {
				body = append(body, 1)
				body = binary.BigEndian.AppendUint16(body, uint16(len(*r.Note)))
				body = append(body, *r.Note...)
			}
			if r.Body == nil {
				body = append(body, 0)
			} else {
				body = append(body, 1)
				body = binary.BigEndian.AppendUint16(body, uint16(len(r.Body)))
				body = append(body, r.Body...)
			}
			body = append(body, 0)
		}
	}
	return body
}
