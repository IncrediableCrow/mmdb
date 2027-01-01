package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

func TestDynamicMembershipProductionMembership(t *testing.T) {
	for retired := uint64(1); retired <= 3; retired++ {
		t.Run(fmt.Sprint(retired), func(t *testing.T) { qualificationMembership(t, retired, false) })
	}
}

func TestOperationalReplacementAfterLostOriginStorage(t *testing.T) {
	qualificationMembership(t, 3, false, true)
}

func startDynamicCluster(t *testing.T) (*cluster, func(uint64, bool)) {
	return startDynamicClusterWithForwarding(t, false)
}

func startDynamicClusterWithForwarding(t *testing.T, forward bool) (*cluster, func(uint64, bool)) {
	c := &cluster{t: t, ctx: t.Context(), root: t.TempDir(), kind: Segmented, tickStride: 12}
	start := func(i uint64, bootstrap bool) {
		t.Helper()
		dir := filepath.Join(c.root, fmt.Sprint(i))
		if bootstrap {
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		store, err := Open(dir, Segmented, bootstrap)
		if err != nil {
			t.Fatal(err)
		}
		identity := id(i)
		identity.DevelopmentCapacity = true
		identity.DynamicMembership = true
		node, err := gcs.Start(c.ctx, gcs.Config{Identity: identity, Bootstrap: bootstrap, StorageTrial: true, ForwardTransactions: forward,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, store, &c.net)
		if err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		c.nodes[i], c.stores[i] = node, store
	}
	t.Cleanup(func() {
		for i := uint64(1); i <= 4; i++ {
			c.stop(i)
		}
	})
	for i := uint64(1); i <= 3; i++ {
		start(i, true)
	}
	c.leader(1)
	c.until([]uint64{1, 2, 3}, func() bool { return c.nodes[1].Status().Applied > 0 })
	return c, start
}

func qualificationMembership(t *testing.T, retired uint64, summarized bool, lostOperationalOrigin ...bool) {
	operational := len(lostOperationalOrigin) != 0 && lostOperationalOrigin[0]
	c, start := startDynamicClusterWithForwarding(t, summarized || operational)
	txBootstrap(c, 1)
	_, original := txRegister(c, 1, "preserved")
	grant := txGrant(c, 1, 1, original, "grant-preserved")
	if retired != 1 {
		requireReplacementBlocked(c, retired, "grant")
	}
	transact(c, 1, "revoke-preserved", gcs.TransactionRequest{Operation: gcs.ResolveTransaction, ID: original,
		Origin: grant.Origin, Token: grant}, "")
	_, committed := txRegister(c, 1, "released")
	commitGrant := txGrant(c, 1, 1, committed, "grant-released")
	decision := transact(c, 1, "commit-released", txCommit(commitGrant), "")
	if retired != 1 {
		requireReplacementBlocked(c, retired, "commit")
	}
	for _, i := range []uint64{1, 2} {
		transact(c, 1, fmt.Sprintf("proof-%d", i), txProof(commitGrant, decision, i), "")
	}
	if retired != 1 {
		requireReplacementBlocked(c, retired, "release")
	}
	if out := transact(c, 1, "strict-release", gcs.TransactionRequest{Operation: gcs.ReleaseAdmission,
		ID: committed, Token: commitGrant, Origin: txOrigin(1)}, ""); !out.ConsensusACKReady() {
		t.Fatal(out)
	}
	for i := uint64(1); i <= 3; i++ {
		txReady(c, 1, i, 1)
	}
	if summarized {
		checkpoint := gcs.CheckpointManifest{Version: 2, ID: fmt.Sprintf("%064x", 99),
			Database: "db", Schema: gcs.CheckpointSchema, Cluster: id(1).Cluster, Epoch: 1,
			Position: 1, TailStart: 2, Size: 128, SchemaDigest: gcs.CheckpointSchemaDigest(),
			Logical: [32]byte{1}, Metadata: [32]byte{2}}
		for _, member := range []uint64{1, 2} {
			for _, op := range []gcs.TransactionOperation{gcs.AttestCheckpoint, gcs.PublishCheckpointCopy} {
				transact(c, member, fmt.Sprintf("%s-%d", op, member),
					gcs.TransactionRequest{Operation: op, Origin: txOrigin(member), Checkpoint: &checkpoint}, "")
			}
		}
		path := filepath.Join(t.TempDir(), "checkpoint")
		if err := os.WriteFile(path, []byte(checkpoint.ID), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("MMDB_SNAPSHOT_FIXTURE", path)
	}
	if retired != 1 {
		s, err := c.nodes[1].InspectAdmission(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		lease := &gcs.LifecycleRequest{ID: "existing-drain", Health: s.CurrentReadiness[1:]}
		transact(c, 1, "begin-drain", gcs.TransactionRequest{
			Operation: gcs.MaintainDrain, Origin: txOrigin(1), Lifecycle: lease,
		}, "")
		requireReplacementBlocked(c, retired, "lease")
		transact(c, 1, "cancel-drain", gcs.TransactionRequest{
			Operation: gcs.MaintainCancel, Origin: txOrigin(1), Lifecycle: lease,
		}, "")
		transact(c, 1, "readiness-after-cancel", gcs.TransactionRequest{
			Operation: gcs.PublishReadiness, Origin: txOrigin(1), Watermark: 1, EvidenceVersion: 3, Ready: true,
		}, "")
	}
	var lost gcs.GrantToken
	if operational {
		origin := txOrigin(retired)
		result := txCall(c, []uint64{1, 2, 3}, func(ctx context.Context) transactionReply {
			out, err := c.nodes[retired].AtomicOperation(ctx, gcs.TransactionRequest{
				Operation: gcs.RegisterAndAdmit, Origin: origin, Intent: [32]byte{1},
				Key: gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: "lost-operational-origin"},
			})
			return transactionReply{out, err}
		})
		if result.err != nil || result.out.Grant.Index == 0 {
			for id, node := range c.nodes {
				if node != nil {
					t.Logf("operational grant: member=%d status=%+v", id, node.Status())
				}
			}
			t.Fatalf("operational grant: %v, outcome=%+v", result.err, result.out)
		}
		lost = result.out.Grant
	}
	c.stop(retired)
	if operational {
		path := filepath.Join(c.root, fmt.Sprint(retired))
		if err := os.Rename(path, path+"-lost"); err != nil {
			t.Fatal(err)
		}
	}

	var survivors []uint64
	expected := [3]protocol.MemberID{1, 2, 3}
	expected[retired-1] = 0
	for i := uint64(1); i <= 3; i++ {
		if i != retired {
			survivors = append(survivors, i)
		}
	}
	withLearner := append(slices.Clone(survivors), 4)

	read := func(i uint64) gcs.Membership {
		t.Helper()
		m, err := c.nodes[i].CurrentMembership(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	leader := func() uint64 {
		for _, i := range survivors {
			if c.nodes[i] != nil {
				status := c.nodes[i].Status()
				term, err := c.stores[i].Term(status.Applied)
				if status.Role == "StateLeader" && err == nil && status.Term == term {
					return i
				}
			}
		}
		return 0
	}
	c.until(survivors, func() bool { return leader() != 0 })
	lead := leader()
	s, err := c.nodes[lead].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	proofs := []gcs.Readiness{s.CurrentReadiness[survivors[0]-1], s.CurrentReadiness[survivors[1]-1]}
	q := gcs.ReplacementRequest{ID: fmt.Sprintf("replace-%d", retired), Expected: txOrigin(retired), NewMember: 4, Phase: gcs.RemoveVoter}
	authorization := gcs.TransactionRequest{Operation: gcs.AuthorizeReplacement, Origin: txOrigin(lead),
		Lifecycle: &gcs.LifecycleRequest{ID: q.ID, ReplacementTarget: q.Expected, NewMember: q.NewMember, Health: proofs}}
	transact(c, lead, "authorize-replacement", authorization, "")
	assessment, err := c.nodes[lead].InspectAdmission(c.ctx)
	if err != nil || assessment.Lifecycle.Maintenance == nil ||
		assessment.Lifecycle.Maintenance.Target != q.Expected || assessment.Lifecycle.Maintenance.NewMember != q.NewMember {
		t.Fatal(assessment, err)
	}
	if operational {
		out := txCall(c, survivors, func(ctx context.Context) transactionReply {
			out, err := c.nodes[lead].ReadRecoveryOutcome(ctx, lost.ID)
			return transactionReply{out, err}
		})
		if out.err != nil || out.out.Reason != "REVOKED" || !out.out.Released || assessment.Active != "" {
			t.Fatalf("replacement не освободил GRANT: %+v", out)
		}
		transact(c, lead, "late-decision-from-lost-origin", txCommit(lost), "stale_grant")
	}
	q.Authorization = assessment.Lifecycle.Maintenance.Index
	conflict := authorization
	life := *authorization.Lifecycle
	life.ID = "second-replacement"
	conflict.Lifecycle = &life
	transact(c, lead, "conflicting-replacement", conflict, "maintenance_occupied")
	conflict.Operation = gcs.CancelReplacement
	transact(c, lead, "stale-cancel", conflict, "stale_maintenance")
	_, paused := txRegister(c, lead, "pause")
	transact(c, lead, "paused-grant", gcs.TransactionRequest{Operation: gcs.RequestAdmission,
		Origin: txOrigin(lead), ID: paused}, "membership_transition")
	receiver := proofs[1].Origin
	if receiver.Member == protocol.MemberID(lead) {
		receiver = proofs[0].Origin
	}
	transact(c, lead, "paused-pin", gcs.TransactionRequest{Operation: gcs.PinRecovery, Origin: txOrigin(lead),
		Lifecycle: &gcs.LifecycleRequest{ID: "replacement-conflicting-pin", Receiver: receiver,
			Checkpoint: fmt.Sprintf("%064x", 1)}}, "membership_transition")
	for _, i := range survivors {
		c.stop(i)
	}
	for _, i := range survivors {
		start(i, false)
	}
	c.until(survivors, func() bool { return leader() != 0 && c.nodes[leader()].Status().Applied >= q.Authorization })
	lead = leader()
	propose := func(request gcs.ReplacementRequest, health []gcs.Readiness) {
		t.Helper()
		c.until(withLearner, func() bool {
			lead := leader()
			if lead == 0 {
				return false
			}
			err := c.nodes[lead].ProposeReplacement(c.ctx, request, health)
			if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
				t.Fatal(err)
			}
			return err == nil
		})
	}
	began := time.Now()
	propose(q, proofs)
	c.until(survivors, func() bool {
		return read(survivors[0]).Operation.Phase == gcs.RemoveVoter && read(survivors[1]).Operation.Phase == gcs.RemoveVoter
	})
	removed := read(lead)
	if removed.Voters != expected || len(removed.Retired) != 1 || removed.Retired[0] != protocol.MemberID(retired) {
		t.Fatal(removed)
	}
	afterRemoval, err := c.nodes[lead].InspectAdmission(c.ctx)
	if err != nil || afterRemoval.CurrentReadiness[retired-1].Ready {
		t.Fatal("данные старой epoch опубликованы как READY", afterRemoval, err)
	}
	if afterRemoval.Lifecycle.Maintenance == nil || afterRemoval.Lifecycle.Maintenance.Index != q.Authorization {
		t.Fatal("Remove потерял согласованный lease", afterRemoval)
	}
	transact(c, lead, "stale-ready", gcs.TransactionRequest{
		Operation: gcs.PublishReadiness, Origin: txOrigin(retired), Watermark: 1, Ready: true, EvidenceVersion: 9,
	}, "stale_epoch")
	currentOrigin := func(member uint64) gcs.Origin {
		result := txOrigin(member)
		result.Epoch = removed.Epoch
		return result
	}
	origin := currentOrigin(lead)
	nextGrant := gcs.TransactionRequest{Operation: gcs.RequestAdmission, Origin: origin, ID: paused}
	transact(c, lead, "before-new-ready", nextGrant, "insufficient_watermark")
	transact(c, lead, "ready-one", gcs.TransactionRequest{Operation: gcs.PublishReadiness,
		Origin: origin, Watermark: 1, Ready: true, EvidenceVersion: 1}, "")
	transact(c, lead, "only-one-ready", nextGrant, "insufficient_healthy_participants")
	for _, i := range survivors {
		if i != lead {
			transact(c, lead, "ready-two", gcs.TransactionRequest{Operation: gcs.PublishReadiness,
				Origin: currentOrigin(i), Watermark: 1, Ready: true, EvidenceVersion: 1}, "")
		}
	}
	eligible := transact(c, lead, "grant-new-epoch", nextGrant, "").Grant
	newCommit := transact(c, lead, "commit-new-epoch", txCommit(eligible), "")
	for j, i := range survivors {
		proof := txProof(eligible, newCommit, i)
		transact(c, lead, fmt.Sprintf("stale-proof-%d", i), proof, "stale_epoch")
		proof.Origin, proof.Receipt.Origin = currentOrigin(i), currentOrigin(i)
		transact(c, lead, fmt.Sprintf("new-proof-%d", i), proof, "")
		release := gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: eligible.ID, Token: eligible, Origin: origin}
		if j == 0 {
			transact(c, lead, "new-release-too-early", release, "insufficient_receipts")
		} else if out := transact(c, lead, "new-release", release, ""); !out.ConsensusACKReady() {
			t.Fatal(out)
		}
	}
	t.Logf("remove=%s state=%+v", time.Since(began), removed)

	// Restart до compaction восстанавливает конфигурацию из committed WAL.
	for _, i := range survivors {
		c.stop(i)
	}
	for _, i := range survivors {
		start(i, false)
	}
	c.until(survivors, func() bool {
		return leader() != 0 && read(survivors[0]).Epoch == removed.Epoch && read(survivors[1]).Epoch == removed.Epoch
	})
	q = removed.Operation
	q.Phase = gcs.AddLearner
	propose(q, nil)
	c.until(survivors, func() bool { return read(survivors[0]).Learner == 4 && read(survivors[1]).Learner == 4 })
	added := read(survivors[0])

	for _, i := range survivors {
		c.until(survivors, func() bool {
			err := c.nodes[i].Compact(c.ctx)
			if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
				t.Fatal(err)
			}
			return err == nil
		})
		snapshot, err := c.stores[i].Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshot.GetMetadata().GetConfState().GetLearners()) != 1 {
			t.Fatal("snapshot без learner")
		}
		identity := id(i)
		if gcs.ValidateSnapshot(identity, snapshot) == nil {
			t.Fatal("legacy профиль принял dynamic snapshot")
		}
		identity.DevelopmentCapacity, identity.DynamicMembership = true, true
		wrong := proto.CloneOf(snapshot)
		wrong.Metadata.ConfState.Learners = []uint64{retired}
		if gcs.ValidateSnapshot(identity, wrong) == nil {
			t.Fatal("ConfState расходится с RSM, но snapshot принят")
		}
	}
	start(4, true)
	c.until(withLearner, func() bool { return read(4).Epoch == added.Epoch })
	learnerSnapshot, err := c.stores[4].Snapshot()
	if err != nil || learnerSnapshot.GetMetadata().GetIndex() == 0 {
		t.Fatal("learner не установил production snapshot", err)
	}
	if summarized {
		var contents struct {
			Version int
			Records []struct {
				Summary json.RawMessage
			}
		}
		if err := json.Unmarshal(learnerSnapshot.GetData()[sha256.Size:], &contents); err != nil || contents.Version != 4 {
			t.Fatal("learner не получил snapshot v4", err)
		}
		omitted := 0
		for _, item := range contents.Records {
			if len(item.Summary) != 0 {
				omitted++
			}
		}
		if omitted != 1 {
			t.Fatalf("ожидается один summary, получено %d", omitted)
		}
	}
	c.stop(4)
	start(4, false)
	c.until(withLearner, func() bool { return read(4).Learner == 4 })
	freshLeader := leader()
	peer := gcs.Peer{Cluster: id(1).Cluster, Member: protocol.MemberID(retired), Epoch: 1, Version: 1}
	if err := c.nodes[freshLeader].Receive(c.ctx, peer, &pb.Message{From: &retired, To: &freshLeader, Type: pb.MsgHeartbeat.Enum()}); foundation.Classify(err) != foundation.InvalidIdentity {
		t.Fatal("retired transport", err)
	}

	type outcome struct {
		o   gcs.TransactionOutcome
		ok  bool
		err error
	}
	result := make(chan outcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
		defer cancel()
		o, ok, err := c.nodes[freshLeader].LookupOutcome(ctx, gcs.TransactionScope{Database: "db", Principal: "fixture"}, "", original)
		result <- outcome{o, ok, err}
	}()
	c.until(withLearner, func() bool {
		select {
		case r := <-result:
			if r.err != nil || !r.ok || r.o.ID != original || r.o.Reason != "REVOKED" || !r.o.Released {
				t.Fatal(r)
			}
			return true
		default:
			return false
		}
	})
	c.until(withLearner, func() bool {
		return c.nodes[4].Status().Applied > learnerSnapshot.GetMetadata().GetIndex()
	})
	t.Logf("learner snapshot index=%d bytes=%d current=%+v", learnerSnapshot.GetMetadata().GetIndex(), len(learnerSnapshot.GetData()), read(4))

	for _, i := range withLearner {
		c.stop(i)
	}
	for _, i := range withLearner {
		start(i, false)
	}
	c.until(withLearner, func() bool { return leader() != 0 && read(4).Learner == 4 && read(leader()).Epoch == added.Epoch })
	freshLeader = leader()
	learnerPeer := gcs.Peer{Cluster: id(1).Cluster, Member: 4, Epoch: 1, Version: 1}
	if err := c.nodes[freshLeader].Receive(c.ctx, learnerPeer, &pb.Message{
		From: new(uint64(4)), To: &freshLeader, Type: pb.MsgVote.Enum(),
	}); foundation.Classify(err) != foundation.InvalidIdentity {
		t.Fatal("learner получил право участвовать в выборах", err)
	}
	out := txLookup(c, freshLeader, gcs.TransactionKey{Scope: gcs.TransactionScope{Database: "db", Principal: "fixture"}, Key: "released"}, "")
	if out.ID != committed || !out.ConsensusACKReady() {
		t.Fatal(out)
	}
	q.Phase = gcs.Promote
	c.until(withLearner, func() bool {
		err := c.nodes[freshLeader].ProposeReplacement(c.ctx, q, nil)
		if foundation.Classify(err) == foundation.TemporaryUnavailable {
			return false
		}
		if foundation.Classify(err) != foundation.UnsupportedCapability {
			t.Fatal("promotion без PostgreSQL evidence", err)
		}
		return true
	})
}

func requireReplacementBlocked(c *cluster, target uint64, stage string) {
	c.t.Helper()
	node := c.nodes[1]
	view, err := node.InspectAdmission(c.ctx)
	if err != nil {
		c.t.Fatal(err)
	}
	var proofs []gcs.Readiness
	for _, proof := range view.CurrentReadiness {
		if proof.Origin.Member != protocol.MemberID(target) {
			proofs = append(proofs, proof)
		}
	}
	want := "operation_pending"
	if view.Lifecycle.Maintenance != nil {
		want = "maintenance_occupied"
	}
	transact(c, 1, "authorization-blocked-"+stage, gcs.TransactionRequest{Operation: gcs.AuthorizeReplacement,
		Origin: txOrigin(1), Lifecycle: &gcs.LifecycleRequest{ID: "prior-condition",
			ReplacementTarget: txOrigin(target), NewMember: 4, Health: proofs}}, foundation.Kind(want))
}

// Snapshot до authorization и согласованный WAL suffix до Remove должны
// восстанавливаться вместе. Проверяем lease до дальнейшего перехода epoch.
func TestReplacementRestartBeforeRemove(t *testing.T) {
	c, start := startDynamicCluster(t)
	txBootstrap(c, 1)
	c.until([]uint64{1, 2, 3}, func() bool {
		return c.nodes[2].Status().Applied >= c.nodes[1].Status().Applied && c.nodes[3].Status().Applied >= c.nodes[1].Status().Applied
	})
	for _, i := range []uint64{1, 2} {
		c.until([]uint64{1, 2, 3}, func() bool {
			err := c.nodes[i].Compact(c.ctx)
			if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
				t.Fatal(err)
			}
			return err == nil
		})
	}
	s, err := c.nodes[1].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	request := gcs.TransactionRequest{Operation: gcs.AuthorizeReplacement, Origin: txOrigin(1), Lifecycle: &gcs.LifecycleRequest{ID: "replace-before-remove", ReplacementTarget: txOrigin(3), NewMember: 4, Health: []gcs.Readiness{s.CurrentReadiness[0], s.CurrentReadiness[1]}}}
	transact(c, 1, "pre-remove-authorize", request, "")
	s, err = c.nodes[1].InspectAdmission(c.ctx)
	if err != nil || s.Lifecycle.Maintenance == nil {
		t.Fatal(s, err)
	}
	lease := *s.Lifecycle.Maintenance
	c.until([]uint64{1, 2}, func() bool { return c.nodes[2].Status().Applied >= lease.Index })
	for _, i := range []uint64{1, 2} {
		snapshot, err := c.stores[i].Snapshot()
		if err != nil || snapshot.GetMetadata().GetIndex() >= lease.Index {
			t.Fatal("не достигнута граница snapshot + suffix", err)
		}
		t.Logf("member=%d snapshot=%d committed=%d authorization=%d", i, snapshot.GetMetadata().GetIndex(), c.nodes[i].Status().Committed, lease.Index)
		c.stop(i)
	}
	c.stop(3)
	for _, i := range []uint64{1, 2} {
		start(i, false)
	}
	leader := txPairLeader(c, 1, 2)
	c.until([]uint64{1, 2}, func() bool {
		return c.nodes[1].Status().Applied >= lease.Index && c.nodes[2].Status().Applied >= lease.Index
	})
	for _, i := range []uint64{1, 2} {
		view, err := c.nodes[i].InspectAdmission(c.ctx)
		if err != nil || view.Lifecycle.Maintenance == nil || *view.Lifecycle.Maintenance != lease {
			t.Fatal("не восстановлен exact lease", view, err)
		}
		membership, err := c.nodes[i].CurrentMembership(c.ctx)
		if err != nil || membership.Epoch != request.Origin.Epoch || membership.Voters != [3]protocol.MemberID{1, 2, 3} {
			t.Fatal(membership, err)
		}
	}
	t.Logf("leader=%d; exact pre-remove lease restored", leader)
}

func TestAuthorizedReplacementOfCurrentLeader(t *testing.T) {
	c, _ := startDynamicClusterWithForwarding(t, true)
	txBootstrap(c, 1)
	all := []uint64{1, 2, 3}
	a, err := c.nodes[1].InspectAdmission(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	health := []gcs.Readiness{a.CurrentReadiness[1], a.CurrentReadiness[2]}
	r := gcs.TransactionRequest{Operation: gcs.AuthorizeReplacement, Origin: txOrigin(2), Lifecycle: &gcs.LifecycleRequest{ID: "replace-leader", ReplacementTarget: txOrigin(1), NewMember: 4, Health: health}}
	transact(c, 2, "authorize-current-leader", r, "")
	// Transact подтверждает применение на инициаторе 2. InspectAdmission читает
	// локальное состояние, поэтому сначала получаем согласованный индекс у него.
	a, err = c.nodes[2].InspectAdmission(c.ctx)
	if err != nil || a.Lifecycle.Maintenance == nil {
		t.Fatalf("инициатор не подтвердил разрешение замены: lease=%+v err=%v", a.Lifecycle.Maintenance, err)
	}
	lease := *a.Lifecycle.Maintenance
	if lease.Index == 0 || lease.ID != r.Lifecycle.ID || lease.Target != r.Lifecycle.ReplacementTarget || lease.NewMember != r.Lifecycle.NewMember {
		t.Fatalf("неверная привязка замены: %+v", lease)
	}
	c.until(all, func() bool {
		for _, member := range all {
			if c.nodes[member].Status().Applied < lease.Index {
				return false
			}
		}
		return true
	})
	for _, member := range all {
		status, err := c.nodes[member].InspectAdmission(c.ctx)
		if err != nil || status.Lifecycle.Maintenance == nil || *status.Lifecycle.Maintenance != lease {
			t.Fatalf("узел %d после применения %d: lease=%+v ожидалось=%+v err=%v", member, lease.Index, status.Lifecycle.Maintenance, lease, err)
		}
	}
	q := gcs.ReplacementRequest{ID: lease.ID, NewMember: 4, Expected: lease.Target, Authorization: lease.Index, Phase: gcs.RemoveVoter}
	if err := c.nodes[1].ProposeReplacement(c.ctx, q, health); err == nil {
		t.Fatal("допущено удаление себя")
	}
	bad := q
	bad.Authorization++
	if err := c.nodes[1].TransferReplacement(c.ctx, bad, health); err == nil {
		t.Fatal("неверная авторизация")
	}
	if err := c.nodes[1].TransferReplacement(c.ctx, q, health); err != nil {
		t.Fatal(err)
	}
	c.until(all, func() bool {
		return c.nodes[2].Status().Role == "StateLeader" || c.nodes[3].Status().Role == "StateLeader"
	})
	leader := c.nodes[2]
	if leader.Status().Role != "StateLeader" {
		leader = c.nodes[3]
	}
	c.until(all, func() bool {
		err := leader.ProposeReplacement(c.ctx, q, health)
		if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	c.until([]uint64{2, 3}, func() bool {
		m, err := leader.CurrentMembership(c.ctx)
		return err == nil && m.Operation.ID == lease.ID && m.Operation.Phase == gcs.RemoveVoter && m.Voters[0] == 0
	})
}
