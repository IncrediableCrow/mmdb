package storage

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

func TestDynamicMembershipPostgreSQLEpochRecovery(t *testing.T) {
	prefix := os.Getenv("MMDB_P6_PREFIX")
	if prefix == "" || os.Getuid() == 0 {
		t.Skip("требуется изолированный MMDB_P6_PREFIX и непривилегированный пользователь")
	}
	c, _ := startDynamicCluster(t)
	txBootstrap(c, 1)
	servers := []*applyPG{openApplyPG(t, c, prefix, 1, 1), openApplyPG(t, c, prefix, 1, 2)}
	configs := make([]recovery.Config, len(servers))
	workers := make([]*remoteapply.Worker, len(servers))
	for i, p := range servers {
		configs[i] = p8Config(t, p, p8Dir(t))
		ctrl := p8Controller(t, configs[i])
		if err := ctrl.Initialize(p8SystemID(p), txOrigin(p.member).Generation); err != nil {
			t.Fatal(err)
		}
		p.publish(0)
		workers[i] = p73Worker(t, p, 1, p73ServerSHA(t, p))
	}
	key := gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "probe", Principal: "fixture"}, Key: "prior-effect"}
	id := transact(c, 1, "epoch-register", gcs.TransactionRequest{Operation: gcs.RegisterTransaction, Key: key,
		Intent: sha256.Sum256([]byte(key.Key))}, "").ID
	grant := txGrant(c, 1, 1, id, "epoch-grant")
	row := writeset.Row{ID: 11, Shard: 2}
	commit := txCommit(grant)
	commit.Material = p71Encode(grant, 0, []p71Op{{kind: 1, new: &row}})
	commit.Fingerprint = sha256.Sum256(commit.Material)
	transact(c, 1, "epoch-commit", commit, "")
	for i, p := range servers {
		p.apply(id, remoteapply.Applied)
		p.publish(1)
		if got := p73Receipt(c, workers[i], id); got.err != nil {
			t.Fatal(got.err)
		}
	}
	if done := p73Release(c, workers[0], id); done.err != nil || !done.out.ConsensusACKReady() {
		t.Fatal(done)
	}
	txReady(c, 1, 1, 1)
	txReady(c, 1, 2, 1)

	c.stop(3)
	view, err := c.nodes[1].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	proofs := view.CurrentReadiness[:2]
	request := gcs.ReplacementRequest{ID: "reattest", Expected: txOrigin(3), NewMember: 4, Phase: gcs.RemoveVoter}
	transact(c, 1, "epoch-authorize", gcs.TransactionRequest{Operation: gcs.AuthorizeReplacement, Origin: txOrigin(1),
		Lifecycle: &gcs.LifecycleRequest{ID: request.ID, ReplacementTarget: request.Expected, NewMember: 4, Health: proofs}}, "")
	view, err = c.nodes[1].InspectAdmission(c.ctx)
	if err != nil || view.Lifecycle.Maintenance == nil {
		t.Fatal(view, err)
	}
	request.Authorization = view.Lifecycle.Maintenance.Index
	c.until([]uint64{1, 2}, func() bool {
		err := c.nodes[1].ProposeReplacement(c.ctx, request, proofs)
		if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	c.until([]uint64{1, 2}, func() bool {
		return c.nodes[1].Status().Epoch > 1 && c.nodes[2].Status().Epoch == c.nodes[1].Status().Epoch
	})
	t0 := time.Now()
	if stale := txCall(c, []uint64{1, 2}, func(ctx context.Context) error {
		return c.nodes[1].ReadClientFloor(ctx, txOrigin(1), 1)
	}); foundation.Classify(stale) != foundation.StaleState {
		t.Fatal("старый READY открыл клиентский read floor", stale)
	}
	for i, p := range servers {
		configs[i].PostgreSQL.Origin.Epoch = c.nodes[1].Status().Epoch
		w, err := remoteapply.Open(configs[i].PostgreSQL, c.nodes[1])
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		workers[i] = w
		if i == 1 {
			// Сбой между durable PostgreSQL COMMIT и записью новой epoch
			// в recovery.json. Контроллер после запуска видит прежний JSON.
			if err := adapter.InvalidateReadiness(p.pgdata); err != nil {
				t.Fatal(err)
			}
			systemID := p8SystemID(p)
			err := txCall(c, []uint64{1, 2}, func(ctx context.Context) error {
				return w.AdoptRecoveryEpoch(ctx, systemID, 0, 1)
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		ctrl := p8Controller(t, configs[i])
		got := p8Run(c, ctrl)
		p8AssertReady(t, got, 1)
		if got.status.Local != configs[i].PostgreSQL.Origin {
			t.Fatal(got)
		}
		stamp := p.sql("SELECT epoch,watermark,(SELECT global_id FROM mmdb_apply.applied),(SELECT id FROM accounts) FROM mmdb_apply.prefix")
		if stamp != fmt.Sprintf("%d|1|%s|11", got.status.Local.Epoch, id) {
			t.Fatal(stamp)
		}
		t.Logf("member=%d epoch=%d pgdata=%s elapsed=%s", p.member, got.status.Local.Epoch,
			got.status.Local.Generation, got.status.Elapsed)
	}
	t.Logf("reattestation=%s", time.Since(t0))
	next := transact(c, 1, "new-binding", gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
		Key: gcs.TransactionKey{Scope: key.Scope, Key: "subsequent"}, Intent: sha256.Sum256([]byte("subsequent"))}, "").ID
	newGrant := transact(c, 1, "new-epoch-grant", gcs.TransactionRequest{
		Operation: gcs.RequestAdmission, Origin: configs[0].PostgreSQL.Origin, ID: next}, "").Grant
	if newGrant.Origin != configs[0].PostgreSQL.Origin {
		t.Fatal(newGrant)
	}
	nextCommit := txCommit(newGrant)
	nextCommit.Material = p71Encode(newGrant, 1, []p71Op{{kind: 1, new: &writeset.Row{ID: 12, Shard: 2}}})
	nextCommit.Fingerprint = sha256.Sum256(nextCommit.Material)
	transact(c, 1, "new-epoch-commit", nextCommit, "")
	for i, w := range workers {
		got := txCall(c, []uint64{1, 2}, func(ctx context.Context) applyReply {
			result, err := w.Apply(ctx, next)
			return applyReply{result, err}
		})
		if got.err != nil || got.result.Status != remoteapply.Applied {
			t.Fatal(got)
		}
		if proof := p73Receipt(c, w, next); proof.err != nil {
			t.Fatal(proof.err)
		}
		if i == 0 {
			if early := p73Release(c, w, next); foundation.Classify(early.err) != "insufficient_receipts" {
				t.Fatal("RELEASE принят с одним receipt", early)
			}
		}
	}
	if done := p73Release(c, workers[0], next); done.err != nil || !done.out.ConsensusACKReady() {
		t.Fatal(done)
	}
	for _, server := range servers {
		if got := server.sql("SELECT watermark,(SELECT count(*) FROM accounts) FROM mmdb_apply.prefix"); got != "2|2" {
			t.Fatal(got)
		}
	}
	current, err := c.nodes[1].CurrentMembership(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	request = current.Operation
	request.Phase = gcs.AddLearner
	c.until([]uint64{1, 2}, func() bool {
		err := c.nodes[1].ProposeReplacement(c.ctx, request, nil)
		if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	c.until([]uint64{1, 2}, func() bool {
		return c.nodes[1].Status().Epoch > current.Epoch && c.nodes[2].Status().Epoch == c.nodes[1].Status().Epoch
	})
	t0 = time.Now()
	for i, p := range servers {
		configs[i].PostgreSQL.Origin.Epoch = c.nodes[1].Status().Epoch
		ctrl := p8Controller(t, configs[i])
		p8AssertReady(t, p8Run(c, ctrl), 2)
		if err := txCall(c, []uint64{1, 2}, func(ctx context.Context) error {
			return c.nodes[1].ReadClientFloor(ctx, configs[i].PostgreSQL.Origin, 2)
		}); err != nil {
			t.Fatal(err)
		}
		if got := p.sql("SELECT watermark,(SELECT count(*) FROM accounts) FROM mmdb_apply.prefix"); got != "2|2" {
			t.Fatal(got)
		}
	}
	third := transact(c, 1, "post-learner-binding", gcs.TransactionRequest{Operation: gcs.RegisterTransaction,
		Key: gcs.TransactionKey{Scope: key.Scope, Key: "post-learner"}, Intent: sha256.Sum256([]byte("post-learner"))}, "").ID
	origin := configs[0].PostgreSQL.Origin
	if granted := transact(c, 1, "post-learner-grant", gcs.TransactionRequest{Operation: gcs.RequestAdmission, Origin: origin, ID: third}, ""); granted.Grant.Origin != origin {
		t.Fatal(granted)
	}
	t.Logf("reattestation_after_learner=%s epoch=%d", time.Since(t0), origin.Epoch)
}
