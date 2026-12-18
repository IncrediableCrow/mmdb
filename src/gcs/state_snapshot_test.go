package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func testAuthoritativeStateSnapshot(t *testing.T, id Identity, snapshot *pb.Snapshot, state snapshotState, disk *machine, load SnapshotArchiveLoader) {
	t.Helper()
	image := stateSnapshot{snapshotState: state, Transactions: captureSnapshotTransactions(disk.transactions)}
	image.Version = stateSnapshotVersion
	restoreImage := func(image stateSnapshot, loader SnapshotArchiveLoader) (*machine, error) {
		t.Helper()
		encoded, err := encodeStateSnapshot(image, snapshot.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		return restoreWithArchive(id, encoded, loader)
	}
	reads, logicalBytes := 0, 0
	got, err := restoreImage(image, func(pub OutcomeArchivePublication) ([]byte, error) {
		raw, err := load(pub)
		reads++
		logicalBytes += len(raw)
		return raw, err
	})
	t.Logf("v7 archive loader requests=%d logical_bytes=%d", reads, logicalBytes)
	if err != nil || !sameSnapshotState(disk, got) {
		t.Fatalf("v7 расходится с v6: %v", err)
	}
	// v8 меняет границу совместимости, сохраняя projection v7.
	newImage := image
	newImage.Version = atomicStateSnapshotVersion
	fromV8, err := restoreImage(newImage, load)
	if err != nil || !sameSnapshotState(disk, fromV8) {
		t.Fatalf("v8 расходится с v7: %v", err)
	}
	t.Run("execution-permissions-v13", func(t *testing.T) {
		m, err := restoreImage(image, load)
		if err != nil {
			t.Fatal(err)
		}
		var owner Origin
		for _, voter := range m.membership.Voters {
			proof := m.transactions.readiness[voter]
			if m.transactions.eligible(proof.Origin) {
				owner = proof.Origin
				break
			}
		}
		fence := testOperationalCommand(t, m, atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{51}})
		req := atomicRetryRequest{Phase: "reserve", Execution: 1, Owner: owner, Runtime: fence.Index, Intent: [32]byte{52}}
		allocation := testOperationalCommand(t, m, req)
		req.Phase, req.Slot = "execute", allocation.Index
		permission := testOperationalCommand(t, m, req)
		if fence.Rejection != "" || allocation.Rejection != "" || permission.Rejection != "" {
			t.Fatal(fence, allocation, permission)
		}
		current := image
		current.Version, current.Index, current.Records = executionSnapshotVersion, m.applied, snapshotRecords(m.records)
		current.Transactions = captureSnapshotTransactions(m.transactions)
		encode := func(version uint32) *pb.Snapshot {
			t.Helper()
			current.Version = version
			encoded, err := encodeStateSnapshot(current, &pb.SnapshotMetadata{
				Index: &current.Index, Term: &current.Term, ConfState: m.membership.conf(),
			})
			if err != nil {
				t.Fatal(err)
			}
			return encoded
		}
		restarted, err := restoreWithArchive(id, encode(executionSnapshotVersion), load)
		if err != nil || !sameSnapshotState(m, restarted) {
			t.Fatalf("v13 потерял execution state: %v", err)
		}
		if late := testOperationalCommand(t, restarted, req); late != permission {
			t.Fatal("перезапуск изменил execution result", late, permission)
		}
		if _, err := restoreWithArchive(id, encode(releaseFreshnessSnapshotVersion), load); err == nil {
			t.Fatal("v12 принял домены")
		}
	})
	t.Run("outstanding-and-closed-operational-retry", func(t *testing.T) {
		m := fromV8
		var owner Origin
		for _, voter := range m.membership.Voters {
			proof := m.transactions.readiness[voter]
			if m.transactions.eligible(proof.Origin) {
				owner = proof.Origin
				break
			}
		}
		if owner.Member == 0 {
			t.Fatal("fixture требует READY origin")
		}
		fence := testOperationalCommand(t, m, atomicRetryRequest{Phase: "fence", Owner: owner, Intent: [32]byte{1}})
		q := TransactionRequest{Operation: RegisterAndAdmit, Key: TransactionKey{TransactionScope{"probe", "mmdb_user"}, "snapshot-retry"},
			Origin: owner, Intent: [32]byte{2}}
		body, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		req := atomicRetryRequest{Phase: "reserve", Owner: owner, Previous: fence.Index, Runtime: fence.Index, Intent: sha256.Sum256(body)}
		allocated := testOperationalCommand(t, m, req)
		req.Phase, req.Slot, req.Admission = "execute", allocated.Index, string(body)
		original := testOperationalCommand(t, m, req)
		if original.Rejection != "" || original.Transaction == nil || original.Transaction.Grant.Index == 0 {
			t.Fatal("не выдан GRANT", original)
		}
		restart := func(m *machine) *machine {
			t.Helper()
			copy := image
			copy.Version, copy.Index, copy.Records = fencedRetryStateSnapshotVersion, m.applied, snapshotRecords(m.records)
			copy.Transactions = captureSnapshotTransactions(m.transactions)
			snap, err := encodeStateSnapshot(copy, &pb.SnapshotMetadata{
				Index: &copy.Index, Term: &copy.Term, ConfState: m.membership.conf(),
			})
			if err != nil {
				t.Fatal(err)
			}
			restored, err := restoreWithArchive(id, snap, load)
			if err != nil {
				t.Fatal(err)
			}
			return restored
		}
		m = restart(m)
		if repeated := testOperationalCommand(t, m, req); !reflect.DeepEqual(repeated, original) {
			t.Fatal("snapshot изменил exact retry result", repeated)
		}
		closeReq := req
		closeReq.Phase, closeReq.Admission = "close", ""
		if r := testOperationalCommand(t, m, closeReq); r.Rejection != "" {
			t.Fatal(r)
		}
		m = restart(m)
		if late := testOperationalCommand(t, m, req); late.Rejection != "stale_retry" ||
			m.transactions.active != original.Transaction.ID || m.transactions.atomicRetries[owner.Member].Result != nil {
			t.Fatal("snapshot потерял closure или active GRANT", late)
		}
	})
	for i, item := range state.Records {
		if item.Command.Type != transactionCommand {
			continue
		}
		q, err := decodeTransaction(item.Command.Value)
		if err != nil || q.Operation != ReleaseAdmission {
			continue
		}
		closed := image
		closed.Records = slices.Delete(slices.Clone(image.Records), i, i+1)
		got, err := restoreImage(closed, load)
		if err != nil || !reflect.DeepEqual(captureSnapshotTransactions(got.transactions), image.Transactions) {
			t.Fatalf("эффект RELEASE зависит от записи ответа: %v", err)
		}
		t.Logf("сохранён RELEASE floor %d без replay ответа Raft index %d", got.transactions.floor, item.Result.Index)
		break
	}
	forged := image
	forged.Transactions.Floor++
	if _, err := restoreImage(forged, load); err == nil {
		t.Fatal("принят неверный RELEASE floor с пересчитанным checksum")
	}
	if _, err := restoreImage(image, func(OutcomeArchivePublication) ([]byte, error) {
		return nil, fmt.Errorf("отсутствует immutable archive")
	}); err == nil {
		t.Fatal("принята отсутствующая зависимость")
	}
	encoded, err := encodeStateSnapshot(image, snapshot.GetMetadata())
	if err != nil {
		t.Fatal(err)
	}
	if output := os.Getenv("MMDB_STATE_SNAPSHOT_TEST_IMAGE"); output != "" {
		raw, err := proto.Marshal(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(output, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for name, alter := range map[string]func(*pb.Snapshot){
		"index": func(bad *pb.Snapshot) { *bad.Metadata.Index += 1 },
		"term":  func(bad *pb.Snapshot) { *bad.Metadata.Term += 1 },
		"conf":  func(bad *pb.Snapshot) { bad.Metadata.ConfState.Voters = []uint64{1} },
	} {
		bad := proto.CloneOf(encoded)
		alter(bad)
		if _, err := restoreWithArchive(id, bad, load); err == nil {
			t.Fatalf("принят state snapshot с неверным %s", name)
		}
	}
	mismatch := id
	mismatch.Cluster += "-other"
	if _, err := restoreWithArchive(mismatch, encoded, load); err == nil {
		t.Fatal("принят state snapshot другого кластера")
	}
	if _, err := restore(id, encoded); err == nil {
		t.Fatal("v7 принят через legacy loader")
	}
	left := *disk
	left.transactions = disk.transactions.clone()
	left.records = make(map[CommandID]record, len(disk.records))
	for key, r := range disk.records {
		left.records[key] = r
	}
	suffix := func(q TransactionRequest, want string) TransactionOutcome {
		t.Helper()
		payload, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		index := left.applied + 1
		identity := left.membership.identity(id)
		c := command(fmt.Sprintf("state-suffix-%d", index), string(payload))
		c.Type = transactionCommand
		c.Envelope.Cluster, c.Envelope.Epoch, c.Envelope.Member = identity.Cluster, identity.Epoch, identity.Voters[0]
		body, err := encode(identity, c)
		if err != nil {
			t.Fatal(err)
		}
		e := &pb.Entry{Index: &index, Term: &state.Term, Data: body}
		a, aErr := left.apply(e)
		b, bErr := got.apply(e)
		if aErr != nil || bErr != nil || !reflect.DeepEqual(a, b) || !sameSnapshotState(&left, got) {
			t.Fatalf("несовместимый suffix: %v / %v", aErr, bErr)
		}
		if a.result.Rejection != want {
			t.Fatalf("%s: %s, требуется %s", q.Operation, a.result.Rejection, want)
		}
		return *a.result.Transaction
	}
	request := TransactionRequest{Operation: RegisterTransaction,
		Key: TransactionKey{TransactionScope{"probe", "mmdb_user"}, "state-snapshot-suffix"}, Intent: sha256.Sum256([]byte("suffix"))}
	registered := suffix(request, "")
	suffix(request, "")
	request.Intent[0] = 1
	suffix(request, "conflicting_key")
	if _, err := got.apply(entry(got.applied+2, nil)); err == nil {
		t.Fatal("принят разрыв suffix")
	}
	if registered.ID == "" || !sameSnapshotState(&left, got) {
		t.Fatal("suffix изменил эквивалентность RSM")
	}
	var ready []Origin
	for _, voter := range left.membership.Voters {
		proof := left.transactions.readiness[voter]
		if proof.Ready && proof.Watermark == left.transactions.floor {
			ready = append(ready, proof.Origin)
		}
	}
	if len(ready) < 2 {
		t.Fatal("fixture требует два READY для проверки pending COMMIT")
	}
	grant := suffix(TransactionRequest{Operation: RequestAdmission, ID: registered.ID, Origin: ready[0]}, "").Grant
	material := []byte("необходимый MWS fixture")
	pending := suffix(TransactionRequest{Operation: ChooseDecision, ID: registered.ID, Token: grant,
		Origin: ready[0], Decision: Commit, Material: material, Fingerprint: sha256.Sum256(material), FullTransactionID: 42}, "")
	frozen := image
	frozen.Index, frozen.Records, frozen.Transactions = left.applied, snapshotRecords(left.records), captureSnapshotTransactions(left.transactions.clone())
	meta := &pb.SnapshotMetadata{Index: &frozen.Index, Term: &frozen.Term, ConfState: left.membership.conf()}
	frozenSnap, err := encodeStateSnapshot(frozen, meta)
	if err != nil {
		t.Fatal(err)
	}
	got, err = restoreWithArchive(id, frozenSnap, load)
	if err != nil || !sameSnapshotState(&left, got) {
		t.Fatalf("потерян pending COMMIT или active GRANT: %v", err)
	}
	conflictingGrant := frozen
	conflictingGrant.Transactions.Active = ""
	badGrant, err := encodeStateSnapshot(conflictingGrant, meta)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restoreWithArchive(id, badGrant, load); err == nil {
		t.Fatal("принят pending COMMIT без соответствующего active GRANT")
	}
	damaged := frozen.Transactions.Records[registered.ID]
	damaged.Material = nil
	frozen.Transactions.Records[registered.ID] = damaged
	corrupt, err := encodeStateSnapshot(frozen, meta)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restoreWithArchive(id, corrupt, load); err == nil {
		t.Fatal("принят pending COMMIT без MWS")
	}
	for i, origin := range ready[:2] {
		suffix(TransactionRequest{Operation: PublishApplyReceipt, ID: registered.ID, Token: grant, Origin: origin,
			Receipt: ApplyReceipt{ID: fmt.Sprintf("state-receipt-%d", i), Origin: origin, Sequence: pending.Sequence,
				Watermark: pending.Sequence, DecisionIndex: pending.DecisionIndex, Fingerprint: sha256.Sum256(material)}}, "")
	}
	released := suffix(TransactionRequest{Operation: ReleaseAdmission, ID: registered.ID, Token: grant, Origin: ready[0]}, "")
	if !released.Released || got.transactions.floor != pending.Sequence || got.transactions.active != "" {
		t.Fatal("pending COMMIT не завершился через strict RELEASE")
	}
	live, err := restoreRuntimeWithArchive(id, encoded, load, func(pub OutcomeArchivePublication, newest []byte) (*OutcomeArchiveIndex, error) {
		anchor := image.Transactions.Anchor
		base, err := load(anchor.Publication)
		if err != nil {
			return nil, err
		}
		return BuildArchiveDeltaDisk(t.TempDir(), anchor, base, pub.Delta, newest, func(digest string) ([]byte, error) {
			dep := pub
			dep.Manifest.Digest, dep.Manifest.Size, dep.Delta = digest, 0, ArchiveDeltaManifest{}
			return load(dep)
		})
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	baseBytes, err := load(*image.Archive)
	if err != nil {
		t.Fatal(err)
	}
	base, _, err := decodeOutcomeArchive(baseBytes)
	if err != nil {
		t.Fatal(err)
	}
	archived := base.Transactions[0]
	index := live.transactions.projectedArchive
	row, found, err := index.resolveLookup(archived.Key.Scope, archived.Key.Key, "")
	if err != nil || !found || !reflect.DeepEqual(row, archived) {
		t.Fatalf("v7 потерял legacy K5 binding: %v", err)
	}
	original := base.Commands[0]
	historical, found, err := index.resolveCommand(original.Command.ID)
	if err != nil || !found || !historical.matches(original.Command) || !reflect.DeepEqual(historical.result, original.Result) {
		t.Fatalf("v7 потерял exact command response: %v", err)
	}
	testSnapshotLifecycle(t, id, image, live, load)
	t.Logf("v6_bytes=%d v7_bytes=%d", len(snapshot.GetData()), len(encoded.GetData()))
}

func testSnapshotLifecycle(t *testing.T, id Identity, image stateSnapshot, m *machine, load SnapshotArchiveLoader) {
	t.Helper()
	capture := func() stateSnapshot {
		return stateSnapshot{snapshotState: snapshotState{
			Version: stateSnapshotVersion, Cluster: id.Cluster, Epoch: id.Epoch, DevelopmentCapacity: id.DevelopmentCapacity,
			Index: m.applied, Term: image.Term, Records: snapshotRecords(m.records), Configuration: m.configHistory,
			Genesis: image.Genesis, Archive: image.Archive, Delta: image.Delta, DeltaRetired: true,
			CatalogAnchorRoot: image.CatalogAnchorRoot,
		}, Transactions: captureSnapshotTransactions(m.transactions.clone())}
	}
	restart := func(state stateSnapshot) (*machine, error) {
		snap, err := encodeStateSnapshot(state, &pb.SnapshotMetadata{
			Index: &state.Index, Term: &state.Term, ConfState: m.membership.conf(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return restoreWithArchive(id, snap, load)
	}
	apply := func(req TransactionRequest, want string) {
		t.Helper()
		payload, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		next := m.applied + 1
		c := command(fmt.Sprintf("state-lifecycle-%d", next), string(payload))
		c.Type = transactionCommand
		c.Envelope.Cluster, c.Envelope.Epoch, c.Envelope.Member = id.Cluster, m.membership.Epoch, req.Origin.Member
		data, err := encode(m.membership.identity(id), c)
		if err != nil {
			t.Fatal(err)
		}
		r, err := m.apply(&pb.Entry{Index: &next, Term: &image.Term, Data: data})
		if err != nil || r.result.Rejection != want {
			t.Fatalf("%s: %v / %v", req.Operation, r, err)
		}
	}
	cert := m.transactions.checkpoints[m.transactions.retirement.Checkpoint]
	var donor, receiver Origin
	for _, voter := range m.membership.Voters {
		origin := m.transactions.readiness[voter].Origin
		if m.transactions.eligible(origin) && cert.HasCopy(origin) {
			donor = origin
			break
		}
	}
	for _, voter := range m.membership.Voters {
		origin := m.transactions.readiness[voter].Origin
		if voter != donor.Member && origin.Member != 0 {
			receiver = origin
			break
		}
	}
	proof := sha256.Sum256([]byte("state-snapshot-cancellation-proof"))
	key := TransactionKey{TransactionScope{"probe", "mmdb_user"}, "state-v7-revoked"}
	apply(TransactionRequest{Operation: RegisterTransaction, Key: key, Origin: donor,
		Intent: sha256.Sum256([]byte("revoked")), CancellationCommitment: CancellationCommitment(id.Cluster, key, donor, proof)}, "")
	tx := transactionID(id.Cluster, key)
	apply(TransactionRequest{Operation: CancelUngrantedRegistration, ID: tx, Origin: donor, CancellationProof: proof}, "")
	pin := &LifecycleRequest{ID: "state-v7-qualification-pin", Checkpoint: cert.Manifest.ID, Receiver: receiver, Certified: true}
	apply(TransactionRequest{Operation: PinRecovery, Origin: donor, Lifecycle: pin}, "")
	pinned := capture()
	got, err := restart(pinned)
	if err != nil || !sameSnapshotState(m, got) {
		t.Fatalf("потерян recovery pin: %v", err)
	}
	revoked := got.transactions.records[tx]
	if revoked.Reason != "REVOKED" || !revoked.Released || revoked.Grant.Index != 0 {
		t.Fatal("потерян terminal REVOKED")
	}
	delete(pinned.Transactions.Checkpoints, cert.Manifest.ID)
	if _, err := restart(pinned); err == nil {
		t.Fatal("принят pin без необходимого checkpoint")
	}

	var health []Readiness
	var target Origin
	for _, voter := range m.membership.Voters {
		proof := m.transactions.readiness[voter]
		if len(health) < 2 && m.transactions.eligible(proof.Origin) {
			proof.ArchiveDigest = m.transactions.activeArchive.Manifest.Digest
			health = append(health, proof)
		} else {
			target = proof.Origin
		}
	}
	replacement := &LifecycleRequest{ID: "state-v7-qualification-replacement", NewMember: 100000,
		ReplacementTarget: target, Health: health}
	req := TransactionRequest{Operation: AuthorizeReplacement, Origin: health[0].Origin, Lifecycle: replacement}
	apply(req, "recovery_dependency")
	apply(TransactionRequest{Operation: CancelRecovery, Origin: receiver, Lifecycle: pin}, "")
	apply(req, "")
	change := ReplacementRequest{ID: replacement.ID, NewMember: replacement.NewMember, Expected: target,
		Health: [2]Readiness{health[0], health[1]}, Authorization: m.applied, Phase: RemoveVoter}
	for _, phase := range []string{RemoveVoter, AddLearner} {
		change.Phase = phase
		cc, err := replacementChange(change)
		if err != nil {
			t.Fatal(err)
		}
		data, err := proto.Marshal(cc)
		if err != nil {
			t.Fatal(err)
		}
		next := m.applied + 1
		if _, err := m.apply(&pb.Entry{Index: &next, Term: &image.Term, Type: pb.EntryConfChange.Enum(), Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	got, err = restart(capture())
	if err != nil || !sameSnapshotState(m, got) || got.membership.Learner != replacement.NewMember {
		t.Fatalf("потеряна действующая фаза replacement: %v", err)
	}
}
