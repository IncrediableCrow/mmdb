package storage

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/writeset"
)

type sqlResult struct {
	text string
	err  error
}

func TestCollectorCapture(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется MMDB_P6_PREFIX и непривилегированный пользователь")
	}
	for member := uint64(1); member <= 3; member++ {
		t.Run(fmt.Sprint(member), func(t *testing.T) {
			p5PostgreSQL(t, prefix, member, true, false, "")
		})
	}
}

const p6Tables = `
CREATE TABLE public.accounts(id bigint PRIMARY KEY, shard integer NOT NULL,
    amount smallint, enabled boolean, note text COLLATE "C", body bytea, token uuid);
CREATE TABLE public.accounts_aux(id bigint NOT NULL, shard integer NOT NULL,
    amount smallint, enabled boolean, note text COLLATE "C", body bytea, token uuid,
    PRIMARY KEY(id, shard));`

func p6Template(member uint64) string {
	// Разные локальные каталоги при одинаковой согласованной схеме.
	settings := []string{"ISO, MDY|UTC|hex", "SQL, DMY|America/New_York|escape", "German, DMY|Asia/Tokyo|hex"}
	values := strings.Split(settings[member-1], "|")
	return strings.Repeat("CREATE TABLE public.oid_padding (v int); DROP TABLE public.oid_padding;", int(member)) +
		"CREATE ROLE mmdb_collect_probe LOGIN;" +
		fmt.Sprintf("ALTER ROLE mmdb_collect_probe SET DateStyle='%s'; ALTER ROLE mmdb_collect_probe SET TimeZone='%s'; ALTER ROLE mmdb_collect_probe SET bytea_output='%s';",
			values[0], values[1], values[2]) + p6Tables +
		"GRANT SELECT, INSERT, UPDATE, DELETE ON public.accounts, public.accounts_aux TO mmdb_collect_probe;"
}

func p6CheckCollector(t *testing.T, c *cluster, member uint64, scope gcs.TransactionScope, root, port string,
	waitSQL func(<-chan sqlResult) sqlResult, sql func(...string) <-chan sqlResult,
	must func(string, ...string) string, cut <-chan struct{}, forward chan struct{}, data, psql string) {
	const (
		insert       = "INSERT INTO public.accounts VALUES (1, 2, -3, 'true', '', '', '00112233-4455-6677-8899-aabbccddeeff'), (2, 3, NULL, NULL, NULL, NULL, NULL)"
		update       = "UPDATE public.accounts SET amount=-3 WHERE id=1"
		move         = "UPDATE public.accounts SET id=3 WHERE id=1"
		deleteSecond = "DELETE FROM public.accounts WHERE id=2"
		reinsert     = "INSERT INTO public.accounts(id,shard) VALUES (2,4)"
		aux          = "INSERT INTO public.accounts_aux(id,shard) VALUES (2,4), (2,5)"
		zero         = "UPDATE public.accounts SET amount=7 WHERE id=100"
	)
	waitIdle := func() {
		c.until([]uint64{member}, func() bool {
			state, e := c.nodes[member].InspectAdmission(c.ctx)
			return e == nil && state.Active == ""
		})
	}
	start := time.Now()
	client := sql("BEGIN", insert, update, move, deleteSecond, reinsert, aux, zero, "SELECT pg_catalog.pg_current_xact_id()", "COMMIT")
	c.until([]uint64{member}, func() bool {
		select {
		case <-cut:
			return true
		default:
			return false
		}
	})
	if err := adapter.InvalidateReadiness(data); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatal("guard не удерживается перед стартом collector", err)
	}
	status, err := c.nodes[member].InspectAdmission(c.ctx)
	if err != nil || status.Active == "" {
		t.Fatal(status, err)
	}
	token := status.ActiveOutcome.Grant
	close(forward)
	reply := waitSQL(client)

	getMaterial := func(reply sqlResult, grant gcs.GrantToken) writeset.Material {
		t.Helper()
		waitIdle()
		if reply.err == nil || !strings.Contains(reply.text, "изолированная проверка завершена откатом") {
			t.Fatal(reply)
		}
		var payload []byte
		var fingerprint [32]byte
		for _, line := range strings.Split(reply.text, "\n") {
			_, detail, ok := strings.Cut(line, "P6 ")
			if !ok {
				continue
			}
			fields := strings.Fields(detail)
			if len(fields) != 2 {
				continue
			}
			n, decodeErr := hex.Decode(fingerprint[:], []byte(fields[0]))
			if decodeErr != nil || n != len(fingerprint) {
				t.Fatal("некорректный fingerprint")
			}
			payload, decodeErr = hex.DecodeString(fields[1])
			if decodeErr != nil {
				t.Fatal(decodeErr)
			}
		}
		var ops, top, fixed, blocks, scratch, stored, encoded int
		for _, line := range strings.Split(reply.text, "\n") {
			_, metrics, ok := strings.Cut(line, "P61 ops=")
			if !ok {
				continue
			}
			n, err := fmt.Sscanf(metrics, "%d top_sample=%d collector_struct=%d collector_blocks=%d scratch_peak=%d payload=%d hex=%d",
				&ops, &top, &fixed, &blocks, &scratch, &stored, &encoded)
			if err != nil || n != 7 {
				t.Fatal("некорректные метрики collector", metrics, err)
			}
		}
		if fixed < 4096 || blocks < fixed || scratch <= 0 || scratch > 16*1024 ||
			top < blocks+scratch || stored != len(payload) || encoded != stored*2+1 {
			t.Fatal("не подтверждены память и immutable controls", ops, top, fixed, blocks, scratch, stored, encoded)
		}
		t.Logf("P61 origin=%d ops=%d top_sample=%d collector_struct=%d collector_blocks=%d scratch_peak=%d payload=%d hex=%d",
			member, ops, top, fixed, blocks, scratch, stored, encoded)
		if len(payload) < 109 {
			t.Fatal("collector не предоставил результат")
		}
		var xid uint64
		for _, line := range strings.Split(reply.text, "\n") {
			n, e := strconv.ParseUint(line, 10, 64)
			if e == nil {
				xid = n
			}
		}
		if xid == 0 {
			// У implicit операции нет отдельного SQL ответа с XID.
			xid = binary.BigEndian.Uint64(payload[92:100])
		}
		id := protocol.TransactionID(payload[4:68])
		var outcome gcs.TransactionOutcome
		err := txCall(c, []uint64{member}, func(ctx context.Context) error {
			var found bool
			var err error
			outcome, found, err = c.nodes[member].LookupOutcome(ctx, scope, "", id)
			if err == nil && !found {
				return fmt.Errorf("нет согласованной identity")
			}
			return err
		})
		if err != nil || outcome.Decision != gcs.Abort || !outcome.Released || outcome.Grant.ID != id || (grant.Index != 0 && grant != outcome.Grant) {
			t.Fatal(outcome, err)
		}
		result, err := writeset.Validate(payload, fingerprint, writeset.Binding{
			ID: string(id), Grant: outcome.Grant.Index, Member: member, Epoch: 1,
			FullTransactionID: xid, Floor: outcome.RequiredWatermark, Generation: fmt.Sprintf("pg-%d", member),
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(payload) > gcs.MaxWriteSetBytes || gcs.MaxWriteSetBytes != writeset.MaxBytes {
			t.Fatal("предел GCS несовместим с collector")
		}
		t.Logf("origin=%d grant=%d xid=%d bytes=%d ops=%d logical=%x", member, outcome.Grant.Index, xid, len(payload), len(result.Operations), result.LogicalFingerprint)
		return result
	}
	material := getMaterial(reply, token)
	amount, enabled, note := int16(-3), true, ""
	var uuid [16]byte
	decoded, err := hex.DecodeString("00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	copy(uuid[:], decoded)
	first := writeset.Row{ID: 1, Shard: 2, Amount: &amount, Enabled: &enabled, Note: &note, Body: []byte{}, UUID: &uuid}
	second := writeset.Row{ID: 2, Shard: 3}
	moved := first
	moved.ID = 3
	newSecond := writeset.Row{ID: 2, Shard: 4}
	last := writeset.Row{ID: 2, Shard: 5}
	expected := []writeset.Operation{
		{Relation: 1, Kind: 1, New: &first}, {Relation: 1, Kind: 1, New: &second},
		{Relation: 1, Kind: 2, Old: &first, New: &first}, {Relation: 1, Kind: 2, Old: &first, New: &moved},
		{Relation: 1, Kind: 3, Old: &second}, {Relation: 1, Kind: 1, New: &newSecond},
		{Relation: 2, Kind: 1, New: &newSecond}, {Relation: 2, Kind: 1, New: &last},
	}
	const fingerprint = "caac0141b225a9f2797c7721ffaf58861e3239414561559653340f8b731a0096"
	if fmt.Sprintf("%x", material.LogicalFingerprint) != fingerprint {
		t.Fatal("изменился канонический логический fingerprint")
	}
	if !reflect.DeepEqual(material.Operations, expected) {
		t.Fatal("порядок или образы фактических tuple не совпали")
	}
	t.Logf("основной сценарий origin=%d duration=%s", member, time.Since(start))

	postgres := func(database, query string) string {
		return strings.TrimSpace(must("psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", database, "-c", query))
	}
	t.Logf("origin=%d local_oid=%s", member, postgres("template1", "SELECT 'public.accounts'::regclass::oid"))
	must("createdb", "-h", root, "-p", port, "-T", "template0", "reference")
	postgres("reference", "CREATE TABLE public.padding(v integer);"+p6Tables)
	postgres("reference", strings.Join([]string{"BEGIN", insert, update, move, deleteSecond, reinsert, aux, zero, "COMMIT"}, ";"))
	state := map[[3]int64]writeset.Row{}
	key := func(rel uint8, row *writeset.Row) [3]int64 {
		k := [3]int64{int64(rel), row.ID, 0}
		if rel == 2 {
			k[2] = int64(row.Shard)
		}
		return k
	}
	for _, op := range material.Operations {
		if op.Old != nil {
			k := key(op.Relation, op.Old)
			if old, ok := state[k]; !ok || !reflect.DeepEqual(old, *op.Old) {
				t.Fatal("несовместимый OLD на эталоне")
			}
			delete(state, k)
		}
		if op.New != nil {
			k := key(op.Relation, op.New)
			if _, exists := state[k]; exists {
				t.Fatal("повторяющийся ключ на эталоне")
			}
			state[k] = *op.New
		}
	}
	got := postgres("reference", "SELECT id,shard,amount,enabled,note,encode(body,'hex'),token FROM public.accounts ORDER BY id")
	gotAux := postgres("reference", "SELECT id,shard,amount,enabled,note,encode(body,'hex'),token FROM public.accounts_aux ORDER BY id,shard")
	if got != "2|4|||||\n3|2|-3|t|||00112233-4455-6677-8899-aabbccddeeff" ||
		gotAux != "2|4|||||\n2|5|||||" || len(state) != 4 ||
		!reflect.DeepEqual(state[[3]int64{1, 3, 0}], moved) ||
		!reflect.DeepEqual(state[[3]int64{1, 2, 0}], newSecond) ||
		!reflect.DeepEqual(state[[3]int64{2, 2, 4}], newSecond) ||
		!reflect.DeepEqual(state[[3]int64{2, 2, 5}], last) {
		t.Fatal("расхождение итогового состояния эталона", got, gotAux)
	}

	waitIdle()
	for _, query := range []string{
		"INSERT INTO public.accounts(id,shard) VALUES (1,2) RETURNING id",
		"INSERT INTO public.accounts(id,shard) VALUES (1,2) ON CONFLICT DO NOTHING",
		"INSERT INTO public.accounts(id,shard) SELECT 1,2",
		"UPDATE public.accounts SET note=pg_catalog.repeat('v',3)",
		"UPDATE public.unregistered SET id=2",
		"TRUNCATE public.accounts", "SAVEPOINT p6", "ROLLBACK TO SAVEPOINT p6",
	} {
		if r := waitSQL(sql(query)); r.err == nil || !strings.Contains(r.text, "вне профильного probe") {
			t.Fatal(query, r)
		}
	}
	if r := waitSQL(sql("BEGIN", insert, "ROLLBACK")); r.err != nil || strings.Contains(r.text, "DETAIL:") {
		t.Fatal("rollback опубликовал материал", r)
	}
	waitIdle()
	if r := waitSQL(sql("BEGIN", insert, insert)); r.err == nil || !strings.Contains(r.text, "duplicate key") {
		t.Fatal("constraint error", r)
	}
	waitIdle()
	large := "INSERT INTO public.accounts(id,shard,note) VALUES (1,1,'" + strings.Repeat("a", writeset.MaxValueBytes+1) + "')"
	if r := waitSQL(sql(large)); r.err == nil || !strings.Contains(r.text, "предел значения") {
		t.Fatal("предел значения", r)
	}
	waitIdle()
	var values []string
	for i := range writeset.MaxOperations + 1 {
		values = append(values, fmt.Sprintf("(%d,0)", i))
	}
	if r := waitSQL(sql("INSERT INTO public.accounts(id,shard) VALUES " + strings.Join(values, ","))); r.err == nil || !strings.Contains(r.text, "предел операций") {
		t.Fatal("предел числа операций", r)
	}
	waitIdle()
	full := getMaterial(waitSQL(sql("INSERT INTO public.accounts(id,shard) VALUES "+strings.Join(values[:writeset.MaxOperations], ","))),
		gcs.GrantToken{})
	if len(full.Operations) != writeset.MaxOperations {
		t.Fatal("не получено допустимое максимальное число операций")
	}
	waitIdle()
	value := strings.Repeat("x", writeset.MaxValueBytes)
	if r := waitSQL(sql(fmt.Sprintf("INSERT INTO public.accounts(id,shard,note) VALUES (1,1,'%s'),(2,1,'%s')", value, value))); r.err == nil || !strings.Contains(r.text, "предел Write Set") {
		t.Fatal("предел размера материала", r)
	}
	waitIdle()
	final := getMaterial(waitSQL(sql("DELETE FROM public.accounts")), gcs.GrantToken{})
	if len(final.Operations) != 0 {
		t.Fatal("локальный эффект или состояние сохранились после rollback")
	}
	waitIdle()

	batch := getMaterial(waitSQL(sql("BEGIN", insert,
		"UPDATE public.accounts SET enabled='false'", "DELETE FROM public.accounts",
		"SELECT pg_catalog.pg_current_xact_id()", "COMMIT")), gcs.GrantToken{})
	if len(batch.Operations) != 6 {
		t.Fatal("multi-row UPDATE/DELETE")
	}
	for i, row := range []*writeset.Row{&first, &second} {
		got := batch.Operations[i+2]
		deleted := batch.Operations[i+4]
		disabled := false
		next := *row
		next.Enabled = &disabled
		if got.Kind != 2 || deleted.Kind != 3 || !reflect.DeepEqual(got.Old, row) ||
			!reflect.DeepEqual(got.New, &next) || !reflect.DeepEqual(deleted.Old, &next) {
			t.Fatal("неверные OLD/NEW multi-row UPDATE/DELETE", i)
		}
	}

	insertDelete := getMaterial(waitSQL(sql("BEGIN", "INSERT INTO public.accounts(id,shard) VALUES (2,4)",
		deleteSecond, "COMMIT")), gcs.GrantToken{})
	if !reflect.DeepEqual(insertDelete.Operations, []writeset.Operation{
		{Relation: 1, Kind: 1, New: &newSecond}, {Relation: 1, Kind: 3, Old: &newSecond},
	}) {
		t.Fatal("INSERT → DELETE потерял фактические операции")
	}

	// ROLLBACK закрывает локальный backend context раньше committed Resolve.
	// На той же сессии дождёмся согласованного освобождения первого GRANT.
	args := []string{"-XAt", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", port, "-d", "probe", "-U", "mmdb_collect_probe"}
	for _, cmd := range []string{"BEGIN", insert, "ROLLBACK", "\\echo P6_ROLLBACK_DONE", "\\prompt 'P6 continue' resume",
		"BEGIN", "INSERT INTO public.accounts(id,shard) VALUES (2,4)", "SELECT pg_catalog.pg_current_xact_id()", "COMMIT"} {
		args = append(args, "-c", cmd)
	}
	session := exec.CommandContext(c.ctx, psql, args...)
	in, err := session.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := session.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	session.Stderr = session.Stdout
	if err = session.Start(); err != nil {
		t.Fatal(err)
	}
	paused, response := make(chan struct{}), make(chan sqlResult, 1)
	go func() {
		scan := bufio.NewScanner(out)
		var text strings.Builder
		for scan.Scan() {
			line := scan.Text()
			if line == "P6_ROLLBACK_DONE" {
				close(paused)
			}
			text.WriteString(line)
			text.WriteByte('\n')
		}
		response <- sqlResult{text.String(), errors.Join(scan.Err(), session.Wait())}
	}()
	c.until([]uint64{member}, func() bool {
		select {
		case <-paused:
			return true
		default:
			return false
		}
	})
	waitIdle()
	if _, err = io.WriteString(in, "continue\n"); err != nil {
		t.Fatal(err)
	}
	sameBackend := getMaterial(waitSQL(response), gcs.GrantToken{})
	if !reflect.DeepEqual(sameBackend.Operations, []writeset.Operation{{Relation: 1, Kind: 1, New: &newSecond}}) {
		t.Fatal("collector предыдущей попытки сохранился в том же backend")
	}

	cancelTarget := sql("BEGIN", insert, "SELECT pg_catalog.pg_sleep(1)", "COMMIT")
	c.until([]uint64{member}, func() bool {
		return postgres("postgres", "SELECT count(*) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") == "1"
	})
	if postgres("postgres", "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname='probe' AND wait_event='PgSleep'") != "t" {
		t.Fatal("не подтверждена отмена")
	}
	if r := waitSQL(cancelTarget); r.err == nil || strings.Contains(r.text, "DETAIL: P6 ") {
		t.Fatal("после отмены доступен материал", r)
	}
	waitIdle()
	if r := waitSQL(sql("BEGIN", insert)); r.err != nil || strings.Contains(r.text, "DETAIL: P6 ") {
		t.Fatal("disconnect", r)
	}
	waitIdle()
	if result := getMaterial(waitSQL(sql("DELETE FROM public.accounts")), gcs.GrantToken{}); len(result.Operations) != 0 {
		t.Fatal("после отмены или disconnect остался локальный эффект")
	}

	postgres("template1", "ALTER TABLE public.accounts SET (toast_tuple_target=128);"+
		"ALTER TABLE public.accounts ALTER COLUMN note SET STORAGE EXTERNAL;"+
		"INSERT INTO public.accounts(id,shard,note,body) VALUES (20,3,repeat('я',900),decode(repeat('ab',2500),'hex'));"+
		"UPDATE public.accounts SET body=NULL WHERE id=20;"+
		"ALTER TABLE public.accounts ALTER COLUMN note SET STORAGE EXTENDED;"+
		"INSERT INTO public.accounts(id,shard,note,body) VALUES (21,3,repeat('z',1500),decode(repeat('cd',2500),'hex'));"+
		"UPDATE public.accounts SET body=NULL WHERE id=21;")
	if proof := postgres("template1", "SELECT pg_column_toast_chunk_id(note) IS NOT NULL, pg_column_compression(note) IS NOT NULL FROM public.accounts ORDER BY id"); proof != "t|f\nf|t" {
		t.Fatal("не доказаны external и compressed TOAST", proof)
	}
	recreate := func() {
		postgres("postgres", "DROP DATABASE probe")
		must("createdb", "-h", root, "-p", port, "probe")
	}
	recreate()
	for _, row := range []struct {
		id   int
		note string
	}{{20, strings.Repeat("я", 900)}, {21, strings.Repeat("z", 1500)}} {
		old := &writeset.Row{ID: int64(row.id), Shard: 3, Note: &row.note}
		fresh := *old
		amount := int16(17)
		fresh.Amount = &amount
		for _, check := range []struct {
			query    string
			expected writeset.Operation
		}{
			{fmt.Sprintf("UPDATE public.accounts SET amount=17 WHERE id=%d", row.id),
				writeset.Operation{Relation: 1, Kind: 2, Old: old, New: &fresh}},
			{fmt.Sprintf("DELETE FROM public.accounts WHERE id=%d", row.id),
				writeset.Operation{Relation: 1, Kind: 3, Old: old}},
		} {
			result := getMaterial(waitSQL(sql(check.query)), gcs.GrantToken{})
			if !reflect.DeepEqual(result.Operations, []writeset.Operation{check.expected}) {
				t.Fatal("не совпало логическое значение TOAST", row.id)
			}
		}
	}
	postgres("template1", "ALTER TABLE public.accounts ALTER COLUMN amount TYPE numeric")
	recreate()
	if r := waitSQL(sql("UPDATE public.accounts SET amount=17")); r.err == nil ||
		!strings.Contains(r.text, "несовместимое описание столбца") {
		t.Fatal("несовместимая схема", r)
	}
	waitIdle()
	postgres("template1", "ALTER TABLE public.accounts ALTER COLUMN amount TYPE date USING NULL::date")
	recreate()
	if r := waitSQL(sql("UPDATE public.accounts SET amount=NULL")); r.err == nil ||
		!strings.Contains(r.text, "несовместимое описание столбца") {
		t.Fatal("DATE в registered relation", r)
	}
	waitIdle()
	postgres("template1", "ALTER TABLE public.accounts ALTER COLUMN amount TYPE timestamptz USING NULL::timestamptz")
	recreate()
	if r := waitSQL(sql("UPDATE public.accounts SET amount=NULL")); r.err == nil ||
		!strings.Contains(r.text, "несовместимое описание столбца") {
		t.Fatal("TIMESTAMPTZ в registered relation", r)
	}
	waitIdle()
	postgres("template1", "ALTER TABLE public.accounts SET UNLOGGED")
	recreate()
	if r := waitSQL(sql("DELETE FROM public.accounts")); r.err == nil ||
		!strings.Contains(r.text, "несовместимый профиль таблицы") {
		t.Fatal("UNLOGGED relation", r)
	}
	waitIdle()
}

// Синтетический материал проходит существующий P4 DECISION отдельно от SQL fixture.
func TestCollectorEnvelope(t *testing.T) {
	c := newCluster(t, Segmented)
	txBootstrap(c, 1)
	_, id := txRegister(c, 1, "p6-synthetic")
	grant := txGrant(c, 1, 1, id, "p6-synthetic-grant")
	body := append([]byte("MWS\x01"), string(id)...)
	for _, n := range []uint64{grant.Index, uint64(grant.Origin.Member), uint64(grant.Origin.Epoch), 42, 0} {
		body = binary.BigEndian.AppendUint64(body, n)
	}
	body = append(body, byte(len(grant.Origin.Generation)))
	body = append(body, grant.Origin.Generation...)
	body = append(body, 0, 0)
	sum := sha256.Sum256(body)
	if _, err := writeset.Validate(body, sum, writeset.Binding{ID: string(id), Grant: grant.Index,
		Member: 1, Epoch: 1, FullTransactionID: 42, Generation: grant.Origin.Generation}); err != nil {
		t.Fatal(err)
	}
	request := txCommit(grant)
	request.Material, request.Fingerprint = body, sum
	out := transact(c, 1, "p6-synthetic-commit", request, "")
	if out.Decision != gcs.Commit || out.DecisionIndex == 0 || out.Grant != grant {
		t.Fatal(out)
	}
}
