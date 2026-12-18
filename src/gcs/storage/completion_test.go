package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

const p73Update = "INSERT INTO public.accounts(id,shard,amount,note) VALUES(19,4,7,'completion')"

func p73Worker(t *testing.T, p *applyPG, leader uint64, serverSHA string) *remoteapply.Worker {
	t.Helper()
	port := uint16(55496)
	if p.port == "55495" {
		port = 55495
	}
	w, err := remoteapply.Open(remoteapply.Config{Cluster: "storage-trial", Origin: txOrigin(p.member),
		Database: "probe", User: "mmdb_apply_worker", PGData: p.pgdata, SocketDir: p.root,
		Port: port, LockTimeout: 100 * time.Millisecond, QualifiedServerSHA256: serverSHA}, p.c.nodes[leader])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func p73ServerSHA(t *testing.T, p *applyPG) string {
	t.Helper()
	binary, err := os.ReadFile(filepath.Join(p.bin, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(binary))
}

type completionReply struct {
	evidence remoteapply.DurableEvidence
	out      gcs.TransactionOutcome
	err      error
}

func p73Receipt(c *cluster, w *remoteapply.Worker, id protocol.TransactionID) completionReply {
	return txCall(c, []uint64{1, 2, 3}, func(ctx context.Context) completionReply {
		proof, out, err := w.PublishReceipt(ctx, id)
		return completionReply{proof, out, err}
	})
}

func p73Release(c *cluster, w *remoteapply.Worker, id protocol.TransactionID) transactionReply {
	return txCall(c, []uint64{1, 2, 3}, func(ctx context.Context) transactionReply {
		out, err := w.Release(ctx, id)
		return transactionReply{out, err}
	})
}

func p73ACK(c *cluster, w *remoteapply.Worker, id protocol.TransactionID) (bool, error) {
	type reply struct {
		ok  bool
		err error
	}
	r := txCall(c, []uint64{1, 2, 3}, func(ctx context.Context) reply {
		ok, err := w.ACKEligible(ctx, id)
		return reply{ok, err}
	})
	return r.ok, r.err
}

func p73LoseConfirmation[T any](t *testing.T, c *cluster, member uint64, stored func(gcs.AdmissionStatus) bool, call func(context.Context) T) T {
	t.Helper()
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	returned := make(chan T, 1)
	go func() { returned <- call(ctx) }()
	c.until([]uint64{1, 2, 3}, func() bool {
		current, err := c.nodes[member].InspectAdmission(c.ctx)
		return err == nil && stored(current)
	})
	// Следующая точка согласованного чтения потребовала бы новых сообщений.
	// До них наблюдатель прекращает ждать результат, оставляя applied запись.
	cancel()
	select {
	case r := <-returned:
		return r
	case <-time.After(time.Second):
		t.Fatal("подтверждение не завершилось после отмены")
		var zero T
		return zero
	}
}

func p73Grant(t *testing.T, f p71Capture) gcs.GrantToken {
	t.Helper()
	f.c.until([]uint64{1, 2, 3}, func() bool {
		select {
		case <-f.cut:
			return true
		default:
			return false
		}
	})
	state, err := f.c.nodes[f.origin].InspectAdmission(f.c.ctx)
	if err != nil || state.Active == "" || state.ActiveOutcome.Grant.Origin != txOrigin(f.origin) {
		t.Fatal(state, err)
	}
	return state.ActiveOutcome.Grant
}

func TestDurableCompletionIntegration(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	for member := uint64(1); member <= 3; member++ {
		t.Run(fmt.Sprint(member), func(t *testing.T) {
			p5PostgreSQL(t, trial, member, true, false, "normal", func(f p71Capture) { p73Completion(t, f, standard) })
		})
	}
}

func p73Completion(t *testing.T, f p71Capture, standard string) {
	start := time.Now()
	targetMember := f.origin%3 + 1
	offline := targetMember%3 + 1
	f.c.net.isolate(offline, true)
	local := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
	origin := p73Worker(t, local, f.origin, p73ServerSHA(t, local))
	key := fmt.Sprintf("%032x", f.origin+100)
	client := f.sql("app=mmdb-origin-"+key, "BEGIN", "SELECT pg_catalog.pg_current_xact_id()", p73Update, "COMMIT")
	grant := p73Grant(t, f)
	admission := time.Since(start)
	if ok, err := p73ACK(f.c, origin, grant.ID); ok || err == nil {
		t.Fatal("ACK до DECISION", ok, err)
	}
	execute := time.Now()
	close(f.start)
	if r := f.wait(client); r.err != nil || !p72CommandTag(r.text, "COMMIT") {
		t.Fatal(r)
	} else {
		for _, line := range strings.Split(r.text, "\n") {
			if strings.Contains(line, "P72 finalize_us=") {
				t.Log(strings.TrimSpace(line))
			}
		}
	}
	localCOMMIT := time.Since(execute)
	release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, Origin: grant.Origin, ID: grant.ID, Token: grant}
	transact(f.c, f.origin, "p73-zero", release, foundation.Kind("insufficient_receipts"))
	_, next := txRegister(f.c, f.origin, "p73-next")
	nextGrant := gcs.TransactionRequest{Operation: gcs.RequestAdmission, ID: next, Origin: grant.Origin}
	transact(f.c, f.origin, "p73-too-early", nextGrant, foundation.Kind("admission_occupied"))
	if ok, err := p73ACK(f.c, origin, grant.ID); ok || err != nil {
		t.Fatal("ACK до RELEASE", ok, err)
	}
	if r := p73Receipt(f.c, p73Worker(t, local, f.origin, ""), grant.ID); r.err == nil {
		t.Fatal("провайдер без qualification сформировал receipt")
	}
	if r := p73Receipt(f.c, p73Worker(t, local, f.origin, strings.Repeat("f", 64)), grant.ID); r.err == nil {
		t.Fatal("receipt с другой identity сервера")
	}
	mark := time.Now()
	if f.origin == 1 {
		lost := p73LoseConfirmation(t, f.c, f.origin, func(s gcs.AdmissionStatus) bool {
			return s.ActiveOutcome.ReceiptCount == 1
		}, func(ctx context.Context) completionReply {
			proof, out, err := origin.PublishReceipt(ctx, grant.ID)
			return completionReply{proof, out, err}
		})
		if lost.err == nil || lost.evidence.ID != grant.ID {
			t.Fatal("не достигнута потеря подтверждения receipt после applied", lost)
		}
		mark = time.Now()
	}
	a := p73Receipt(f.c, origin, grant.ID)
	if a.err != nil || !a.evidence.OriginalOrigin || a.evidence.Grant != grant || a.out.ReceiptCount != 1 || a.out.Released {
		t.Fatal(a)
	}
	originReceipt := time.Since(mark)
	if repeat := p73Receipt(f.c, origin, grant.ID); repeat.err != nil || repeat.evidence.Receipt != a.evidence.Receipt || repeat.out.ReceiptCount != 1 {
		t.Fatal("повтор receipt origin", repeat)
	}
	transact(f.c, f.origin, "p73-one", release, foundation.Kind("insufficient_receipts"))
	if f.origin == 1 {
		bad := gcs.TransactionRequest{Operation: gcs.PublishApplyReceipt, ID: grant.ID, Token: grant, Origin: grant.Origin, Receipt: a.evidence.Receipt}
		bad.Receipt.ID += "-different"
		transact(f.c, f.origin, "p73-duplicate-member", bad, foundation.Kind("conflicting_receipt"))
		bad.Receipt = a.evidence.Receipt
		bad.Receipt.Fingerprint[0] ^= 1
		transact(f.c, f.origin, "p73-fingerprint-mismatch", bad, foundation.Kind("invalid_receipt"))
		bad.Receipt = a.evidence.Receipt
		bad.Receipt.Sequence++
		transact(f.c, f.origin, "p73-sequence-mismatch", bad, foundation.Kind("invalid_receipt"))
		bad.Receipt = a.evidence.Receipt
		bad.Receipt.Origin.Generation = "retired"
		transact(f.c, f.origin, "p73-stale-generation", bad, foundation.Kind("stale_generation"))
		bad.Origin.Epoch++
		transact(f.c, f.origin, "p73-stale-epoch", bad, foundation.Kind("stale_epoch"))
	}

	remote := openApplyPG(t, f.c, standard, f.origin, targetMember)
	worker := p73Worker(t, remote, f.origin, p73ServerSHA(t, remote))
	if missing := p73Receipt(f.c, worker, grant.ID); missing.err == nil {
		t.Fatal("receipt от участника без applied marker")
	}
	apply := remote.apply(grant.ID, remoteapply.Applied)
	remote.apply(grant.ID, remoteapply.AlreadyApplied)
	mark = time.Now()
	b := p73Receipt(f.c, worker, grant.ID)
	if b.err != nil || b.evidence.OriginalOrigin || b.evidence.Receipt.Origin.Member == a.evidence.Receipt.Origin.Member ||
		b.evidence.Receipt.Fingerprint != a.evidence.Receipt.Fingerprint || b.evidence.Receipt.Sequence != a.evidence.Receipt.Sequence ||
		b.out.ReceiptCount != 2 || b.out.Released {
		t.Fatal(b)
	}
	remoteReceipt := time.Since(mark)
	if f.origin == 1 {
		f.c.net.isolate(targetMember, true)
		r := txCall(f.c, []uint64{1, 2, 3}, func(parent context.Context) transactionReply {
			ctx, cancel := context.WithTimeout(parent, 80*time.Millisecond)
			defer cancel()
			out, err := origin.ReleaseAfterReceipt(ctx, grant.ID, b.out)
			return transactionReply{out, err}
		})
		if r.err == nil || r.out.Released {
			t.Fatal("RELEASE без quorum", r)
		}
		f.c.net.isolate(targetMember, false)
		f.c.leader(f.origin)
	}
	mark = time.Now()
	if f.origin == 1 {
		lost := p73LoseConfirmation(t, f.c, f.origin, func(s gcs.AdmissionStatus) bool {
			return s.Active == "" && s.RequiredWatermark == a.out.Sequence
		}, func(ctx context.Context) transactionReply {
			out, err := worker.Release(ctx, grant.ID)
			return transactionReply{out, err}
		})
		if lost.err == nil {
			// Exact committed ответ может опередить отмену наблюдателя.
			if !lost.out.ConsensusACKReady() || lost.out.Grant != grant ||
				lost.out.Sequence != b.out.Sequence || lost.out.DecisionIndex != b.out.DecisionIndex {
				t.Fatal("возвращён неточный RELEASE", lost)
			}
			t.Log("exact RELEASE получен до отмены")
		} else if lost.out.Released {
			t.Fatal("неподтверждённый RELEASE", lost)
		}
		mark = time.Now()
	}
	last := txCall(f.c, []uint64{1, 2, 3}, func(ctx context.Context) transactionReply {
		out, err := worker.ReleaseAfterReceipt(ctx, grant.ID, b.out)
		return transactionReply{out, err}
	})
	if last.err != nil || !last.out.ConsensusACKReady() || last.out.ReceiptCount != 2 {
		t.Fatal(last)
	}
	releaseLatency := time.Since(mark)
	if repeat := p73Release(f.c, origin, grant.ID); repeat.err != nil || repeat.out != last.out {
		t.Fatal("повтор RELEASE", repeat)
	}
	mark = time.Now()
	if ok, err := p73ACK(f.c, origin, grant.ID); !ok || err != nil {
		t.Fatal("ACK origin после RELEASE", ok, err)
	}
	ack := time.Since(mark)
	if ok, err := p73ACK(f.c, worker, grant.ID); ok || err != nil {
		t.Fatal("remote apply заменил исходный COMMIT", ok, err)
	}
	const stateQuery = `SELECT sequence,global_id,decision_index,encode(binding,'hex'),encode(fingerprint,'hex'),
		encode(logical_fingerprint,'hex'),watermark,row_to_json(u) FROM mmdb_apply.applied,mmdb_apply.prefix,public.accounts u`
	observed := local.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", local.root, "-p", local.port,
		"-U", "mmdb_apply_worker", "-d", "probe", "-c", stateQuery)
	if observed == "" || observed != remote.sql(stateQuery) {
		t.Fatal("состояние участников различается", observed, remote.sql(stateQuery))
	}
	// P8 автоматически публикует пригодность следующего префикса. Здесь
	// каждый участник публикует проверенный в текущем прогоне watermark.
	txReady(f.c, f.origin, f.origin, last.out.Sequence)
	local.publish(last.out.Sequence)
	nextState := transact(f.c, f.origin, "p73-after-release", nextGrant, "")
	if nextState.Grant.Index <= grant.Index || nextState.RequiredWatermark != last.out.Sequence {
		t.Fatal(nextState)
	}
	t.Logf("origin=%d peer=%d offline=%d admission=%s SQL_to_local_commit=%s origin_evidence=%s origin_receipt=%s remote_apply=%s remote_evidence=%s remote_receipt=%s release=%s ack=%s total=%s",
		f.origin, targetMember, offline, admission, localCOMMIT, a.evidence.EvidenceLatency, originReceipt,
		apply.Metrics.Total, b.evidence.EvidenceLatency, remoteReceipt, releaseLatency, ack, time.Since(start))
	if f.origin == 1 {
		// Тот же PGDATA и marker повторно подтверждаются новым postmaster.
		remote.stop()
		remote.start()
		stale := p73Receipt(f.c, worker, grant.ID)
		var failure *remoteapply.Failure
		if !errors.As(stale.err, &failure) || failure.Status != remoteapply.NotReady {
			t.Fatal("старая readiness после restart", stale)
		}
		remote.publish(last.out.Sequence)
		if after := p73Receipt(f.c, worker, grant.ID); after.err != nil || after.evidence.Receipt != b.evidence.Receipt {
			t.Fatal("повтор durable receipt после restart PostgreSQL", after)
		}
		p73ReceiptHistory(t, f, remote, offline, grant, b.evidence, standard)
	}
}

func p73ReceiptHistory(t *testing.T, f p71Capture, remote *applyPG, offline uint64, grant gcs.GrantToken, prior remoteapply.DurableEvidence, standard string) {
	t.Helper()
	c := f.c
	late := openApplyPG(t, c, standard, f.origin, offline)
	late.apply(grant.ID, remoteapply.Applied)
	lateWorker := p73Worker(t, late, f.origin, p73ServerSHA(t, late))
	if got := p73Receipt(c, lateWorker, grant.ID); got.err == nil || got.out.ReceiptCount != 0 {
		t.Fatal("новый receipt после RELEASE", got)
	}
	c.net.isolate(offline, false)
	c.net.isolate(f.origin, true)
	var leader uint64
	peers := []uint64{remote.member, offline}
	c.until(peers, func() bool {
		for _, member := range peers {
			if c.nodes[member].Status().Role == "StateLeader" {
				leader = member
				return true
			}
		}
		return false
	})
	assertReceipt := func(member uint64) {
		t.Helper()
		newWorker := p73Worker(t, remote, member, p73ServerSHA(t, remote))
		if got := p73Receipt(c, newWorker, grant.ID); got.err != nil || got.evidence.Receipt != prior.Receipt || !got.out.Released {
			t.Fatal("receipt изменился после восстановления GCS", got.evidence, got.out, got.err)
		}
	}
	assertReceipt(leader)
	if err := c.nodes[leader].Compact(c.ctx); err != nil {
		t.Fatal(err)
	}
	snapshot, err := c.stores[leader].Snapshot()
	if err != nil || snapshot.GetMetadata().GetIndex() <= prior.Receipt.DecisionIndex {
		t.Fatal("snapshot не содержит RELEASE", err)
	}
	assertReceipt(leader)
	// Перезапускаем оба доступных GCS, чтобы новый лидер прочитал состояние
	// из storage. Read barrier запускается после выборов по обычному контракту.
	for _, member := range peers {
		c.stop(member)
	}
	c.net.mu.Lock()
	c.net.queue = nil
	c.net.mu.Unlock()
	for _, member := range peers {
		c.start(member, false, nil)
	}
	var afterRestart uint64
	c.until(peers, func() bool {
		for _, member := range peers {
			if s := c.nodes[member].Status(); s.Role == "StateLeader" && s.Applied >= snapshot.GetMetadata().GetIndex() {
				afterRestart = member
				return true
			}
		}
		return false
	})
	assertReceipt(afterRestart)
	t.Logf("history id=%s leader=%d restarted_leader=%d snapshot=%d подтверждены смена лидера, compaction и restart",
		grant.ID, leader, afterRestart, snapshot.GetMetadata().GetIndex())
}

func TestDurableCompletionDurabilityProfile(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	p5PostgreSQL(t, trial, 1, true, false, "normal", func(f p71Capture) {
		client := f.sql("app=mmdb-origin-00000000000000000000000000000401", "BEGIN", p73Update, "COMMIT")
		grant := p73Grant(t, f)
		close(f.start)
		if r := f.wait(client); r.err != nil || !p72CommandTag(r.text, "COMMIT") {
			t.Fatal(r)
		}
		remote := openApplyPG(t, f.c, standard, f.origin, 2)
		remote.apply(grant.ID, remoteapply.Applied)
		worker := p73Worker(t, remote, f.origin, p73ServerSHA(t, remote))
		remote.sql("ALTER SYSTEM SET fsync=off")
		remote.sql("SELECT pg_reload_conf()")
		f.c.until([]uint64{1, 2, 3}, func() bool { return remote.sql("SHOW fsync") == "off" })
		if evidence := p73Receipt(f.c, worker, grant.ID); evidence.err == nil || evidence.evidence.ID != "" {
			t.Fatal("receipt возможен при fsync=off", evidence)
		}
		out := txLookup(f.c, f.origin, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"},
			Key: "00000000000000000000000000000401"}, "")
		if out.Decision != gcs.Commit || out.ReceiptCount != 0 || out.Released {
			t.Fatal(out)
		}
	})
}

func TestDurableCompletionEligibility(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	p5PostgreSQL(t, trial, 1, true, false, "normal", func(f p71Capture) {
		client := f.sql("app=mmdb-origin-00000000000000000000000000000403", "BEGIN", p73Update, "COMMIT")
		grant := p73Grant(t, f)
		close(f.start)
		if r := f.wait(client); r.err != nil || !p72CommandTag(r.text, "COMMIT") {
			t.Fatal(r)
		}
		local := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
		origin := p73Worker(t, local, f.origin, p73ServerSHA(t, local))
		if r := p73Receipt(f.c, origin, grant.ID); r.err != nil {
			t.Fatal(r.err)
		}
		b := openApplyPG(t, f.c, standard, f.origin, 2)
		b.apply(grant.ID, remoteapply.Applied)
		bw := p73Worker(t, b, f.origin, p73ServerSHA(t, b))
		if r := p73Receipt(f.c, bw, grant.ID); r.err != nil || r.out.ReceiptCount != 2 {
			t.Fatal(r.out, r.err)
		}
		newGeneration := txOrigin(2)
		newGeneration.Generation = "pg-2-replacement"
		transact(f.c, f.origin, "p73-replace-generation", gcs.TransactionRequest{
			Operation: gcs.RegisterGeneration, Origin: newGeneration, PriorGeneration: txOrigin(2).Generation,
		}, "")
		if r := p73Release(f.c, origin, grant.ID); foundation.Classify(r.err) != foundation.Kind("insufficient_receipts") || r.out.ReceiptCount != 1 || r.out.Released {
			t.Fatal(r.out, r.err)
		}
		if r := p73Receipt(f.c, bw, grant.ID); r.err == nil || r.evidence.ID != "" {
			t.Fatal("устаревшее поколение сформировало receipt", r.out, r.err)
		}
		c := openApplyPG(t, f.c, standard, f.origin, 3)
		// Ready для SQL и зарегистрированная пригодность поколения для apply
		// относятся к разным переходам. Catch-up работает при Ready=false.
		transact(f.c, f.origin, "p73-catchup", gcs.TransactionRequest{
			Operation: gcs.PublishReadiness, Origin: txOrigin(3), EvidenceVersion: 2, Ready: false,
		}, "")
		c.apply(grant.ID, remoteapply.Applied)
		cw := p73Worker(t, c, f.origin, p73ServerSHA(t, c))
		if r := p73Receipt(f.c, cw, grant.ID); r.err != nil || r.out.ReceiptCount != 2 {
			t.Fatal(r.out, r.err)
		}
		if r := p73Release(f.c, origin, grant.ID); r.err != nil || !r.out.Released {
			t.Fatal(r.out, r.err)
		}
	})
}

func TestDurableCompletionLateOrigin(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	p5PostgreSQL(t, trial, 1, true, false, "post-decision-hold", func(f p71Capture) {
		local := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
		origin := p73Worker(t, local, f.origin, p73ServerSHA(t, local))
		b := openApplyPG(t, f.c, standard, f.origin, 2)
		c := openApplyPG(t, f.c, standard, f.origin, 3)
		client := f.sql("app=mmdb-origin-00000000000000000000000000000402", "BEGIN", p73Update, "COMMIT")
		grant := p73Grant(t, f)
		close(f.start)
		f.c.until([]uint64{1, 2, 3}, func() bool {
			select {
			case <-f.decisionCut:
				return true
			default:
				return false
			}
		})
		for _, target := range []*applyPG{b, c} {
			target.apply(grant.ID, remoteapply.Applied)
		}
		bw, cw := p73Worker(t, b, f.origin, p73ServerSHA(t, b)), p73Worker(t, c, f.origin, p73ServerSHA(t, c))
		for _, worker := range []*remoteapply.Worker{bw, cw} {
			if r := p73Receipt(f.c, worker, grant.ID); r.err != nil {
				t.Fatal(r.err)
			}
		}
		if r := p73Release(f.c, bw, grant.ID); r.err != nil || !r.out.Released {
			t.Fatal(r.out, r.err)
		}
		if ok, err := p73ACK(f.c, origin, grant.ID); ok || err == nil {
			t.Fatal("ACK до завершения исходного XID", ok, err)
		}
		close(f.decisionRelease)
		if r := f.wait(client); r.err != nil || !p72CommandTag(r.text, "COMMIT") {
			t.Fatal(r)
		}
		if ok, err := p73ACK(f.c, origin, grant.ID); !ok || err != nil {
			t.Fatal("поздний исходный COMMIT не подтверждён", ok, err)
		}
		local.worker = origin
		local.apply(grant.ID, remoteapply.AlreadyApplied)
	})
}

func TestDurableCompletionReconciliation(t *testing.T) {
	trial, standard := os.Getenv("MMDB_P72_PREFIX"), os.Getenv("MMDB_P6_PREFIX")
	if trial == "" || standard == "" || os.Getuid() == 0 {
		t.Skip("требуются отдельные trial и standard установки ABI 2")
	}
	for _, scenario := range []string{"drop", "metadata-error", "empty", "abort"} {
		t.Run(scenario, func(t *testing.T) {
			p5PostgreSQL(t, trial, 1, true, false, scenario, func(f p71Capture) {
				p73Reconciliation(t, f, standard, scenario)
			})
		})
	}
}

func p73Reconciliation(t *testing.T, f p71Capture, standard, scenario string) {
	local := &applyPG{t: t, c: f.c, bin: filepath.Join(f.prefix, "bin"), root: f.root, pgdata: f.data, port: f.port, member: f.origin}
	w := p73Worker(t, local, f.origin, p73ServerSHA(t, local))
	material := p73Update
	if scenario == "empty" {
		material = "UPDATE public.accounts SET amount=0 WHERE id=99"
	}
	key := "00000000000000000000000000000301"
	client := f.sql("app=mmdb-origin-"+key, "BEGIN", material, "COMMIT")
	grant := p73Grant(t, f)
	if scenario == "abort" {
		transact(f.c, f.origin, "p73-agreed-abort", gcs.TransactionRequest{Operation: gcs.ChooseDecision,
			ID: grant.ID, Token: grant, Origin: grant.Origin, Decision: gcs.Abort, Reason: "ROLLBACK"}, "")
	}
	close(f.start)
	if r := f.wait(client); r.err == nil || p72CommandTag(r.text, "COMMIT") {
		t.Fatal("незавершённая origin попытка", r)
	}
	if scenario == "empty" {
		f.c.until([]uint64{1, 2, 3}, func() bool {
			s, err := f.c.nodes[1].InspectAdmission(f.c.ctx)
			return err == nil && s.Active == "" && s.Sequence == 0
		})
	}
	inspect := func(query string) string {
		return local.run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", local.root, "-p", local.port,
			"-d", "probe", "-U", "mmdb_apply_worker", "-c", query)
	}
	if initial := inspect("SELECT count(*) FROM public.accounts,mmdb_apply.applied"); initial != "0" {
		t.Fatal("неудачная origin попытка сохранила эффект", initial)
	}
	if p := p73Receipt(f.c, w, grant.ID); p.err == nil {
		t.Fatal("неудачная origin попытка сформировала receipt", p)
	}
	if scenario == "abort" || scenario == "empty" {
		r := p73Release(f.c, w, grant.ID)
		want := "ROLLBACK"
		if scenario == "empty" {
			want = "REVOKED"
		}
		if r.err != nil || !r.out.Released || r.out.Decision != gcs.Abort || r.out.Reason != want || r.out.ReceiptCount != 0 {
			t.Fatal(r)
		}
		return
	}
	if scenario == "metadata-error" {
		// Штатный локальный restart позволяет владельцу тестовой схемы снять
		// специально заданное условие. Исходное решение GCS остаётся прежним.
		local.stop()
		local.start()
		local.sql("ALTER TABLE mmdb_apply.applied DROP CONSTRAINT p72_failure")
		local.publish(0)
	}
	local.worker = w
	local.apply(grant.ID, remoteapply.Applied)
	local.apply(grant.ID, remoteapply.AlreadyApplied)
	if observed := inspect("SELECT count(*),min(origin_commit::int) FROM public.accounts,mmdb_apply.applied"); observed != "1|0" {
		t.Fatal("replay нарушил исходный ID или повторил effect", observed)
	}
	if r := p73Receipt(f.c, w, grant.ID); r.err != nil || r.evidence.OriginalOrigin || r.evidence.ID != grant.ID {
		t.Fatal(r)
	}
	remote := openApplyPG(t, f.c, standard, f.origin, 2)
	remote.apply(grant.ID, remoteapply.Applied)
	other := p73Worker(t, remote, f.origin, p73ServerSHA(t, remote))
	if r := p73Receipt(f.c, other, grant.ID); r.err != nil {
		t.Fatal(r)
	}
	if r := p73Release(f.c, w, grant.ID); r.err != nil || !r.out.Released || r.out.Grant != grant {
		t.Fatal(r)
	}
	if ok, err := p73ACK(f.c, w, grant.ID); ok || err != nil {
		t.Fatal("replay не может подтверждать завершение исходного COMMIT", ok, err)
	}
}
