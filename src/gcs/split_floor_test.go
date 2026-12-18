package gcs

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"mmdb/protocol"
	"mmdb/src/postgres/writeset"
)

func splitFloorTestInsert(out TransactionOutcome, relation byte) []byte {
	schema := "MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id"
	if relation == 2 {
		schema = "MWS/schema/1/public.accounts_aux/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id,shard"
	}
	fingerprint := sha256.Sum256([]byte(schema))
	raw := append([]byte("MWS\x01"), out.ID...)
	for _, value := range []uint64{out.MaterialGrant(), uint64(out.Grant.Origin.Member), uint64(out.Grant.Origin.Epoch),
		out.SplitFloor.FullTransactionID, out.MaterialFloor()} {
		raw = binary.BigEndian.AppendUint64(raw, value)
	}
	generation := out.Grant.Origin.Generation
	raw = append(raw, byte(len(generation)))
	raw = append(raw, generation...)
	raw = append(raw, 0, 1, relation)
	raw = append(raw, fingerprint[:]...)
	raw = append(raw, 1, 1)
	raw = binary.BigEndian.AppendUint64(raw, 123)
	raw = append(raw, 1)
	raw = binary.BigEndian.AppendUint32(raw, 4)
	return append(raw, 0, 0, 0, 0, 0)
}

func TestSplitFloorAgreedTransition(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		name := "different relations"
		if conflict {
			name = "read write conflict"
		}
		t.Run(name, func(t *testing.T) {
			id := fixtureConfig(1).Identity
			id.DynamicMembership, id.DevelopmentCapacity = true, true
			state := newTransactions()
			var index uint64 = 20
			apply := func(q TransactionRequest, want string) TransactionOutcome {
				t.Helper()
				index++
				out, code, _ := state.transition(id, index, q)
				if code != want {
					t.Fatalf("%s: отказ %q, ожидался %q", q.Operation, code, want)
				}
				return out
			}
			a := Origin{Member: 1, Epoch: id.Epoch, Generation: "a"}
			b := Origin{Member: 2, Epoch: id.Epoch, Generation: "b"}
			token := func(origin Origin, allocation uint64) ExecutionToken {
				state.readiness[origin.Member] = Readiness{Origin: origin, Ready: true, EvidenceVersion: 1}
				runtime := allocation - 1
				if state.atomicRetries == nil {
					state.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
				}
				state.atomicRetries[origin.Member] = atomicRetrySlot{Owner: origin, Runtime: runtime}
				intent := [32]byte{byte(allocation)}
				if state.executionPermissions == nil {
					state.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
				}
				state.executionPermissions[origin.Member] = [executionDomains]executionSlot{{Owner: origin, Runtime: runtime,
					Number: allocation, Intent: intent, Granted: allocation + 1}}
				return ExecutionToken{Owner: origin, Runtime: runtime, Domain: 1, Allocation: allocation, Intent: intent}
			}
			first, second := token(a, 3), token(b, 7)
			request := func(label string, token ExecutionToken, xid uint64) TransactionRequest {
				key := TransactionKey{TransactionScope{"db", "role"}, label}
				return TransactionRequest{Operation: RegisterAndAdmit, Key: key, ID: transactionID(id.Cluster, key), Origin: token.Owner,
					Intent: token.Intent, Execution: &token, FullTransactionID: xid}
			}
			admitA, admitB := request("a", first, 101), request("b", second, 102)
			left := apply(admitA, "")
			apply(admitB, "admission_occupied")
			decide := func(out TransactionOutcome, relation byte) TransactionRequest {
				material := splitFloorTestInsert(out, relation)
				return TransactionRequest{Operation: ChooseDecision, ID: out.ID, Token: out.Grant, Origin: out.Grant.Origin,
					Decision: Commit, FullTransactionID: out.SplitFloor.FullTransactionID, Material: material, Fingerprint: sha256.Sum256(material),
					ReadDependencies: []writeset.ReadDependency{{Cut: out.MaterialFloor(), Relation: relation, WholeRelation: true}}}
			}
			q := decide(left, 1)
			released := apply(q, "")
			apply(admitB, "admission_occupied")
			for _, member := range []Origin{a, b} {
				proof := ApplyReceipt{Origin: member, ID: member.Generation, DecisionIndex: released.DecisionIndex,
					Sequence: released.Sequence, Watermark: released.Sequence, Fingerprint: q.Fingerprint}
				apply(TransactionRequest{Operation: PublishApplyReceipt, ID: left.ID, Token: left.Grant, Origin: member, Receipt: proof}, "")
			}
			apply(TransactionRequest{Operation: ReleaseAdmission, ID: left.ID, Token: left.Grant, Origin: a}, "")
			// Два согласованных receipt доказывают локальный prefix после RELEASE.
			for _, origin := range []Origin{a, b} {
				apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, Ready: true, EvidenceVersion: 2, Watermark: 1}, "")
			}
			stale := admitB
			staleToken := second
			staleToken.Runtime++
			stale.Execution = &staleToken
			apply(stale, "stale_execution")
			right := apply(admitB, "")
			if right.MaterialFloor() != 0 || right.RequiredWatermark != 1 {
				t.Fatalf("неверные floors: %+v", right)
			}
			choose := decide(right, 2)
			wrong := choose
			wrong.FullTransactionID++
			apply(wrong, "invalid_certification_evidence")
			wrong = choose
			wrong.Fingerprint[0] ^= 1
			apply(wrong, "invalid_certification_evidence")
			releasedRecord := state.records[left.ID]
			delete(state.records, left.ID)
			apply(choose, "invalid_certification_evidence")
			state.records[left.ID] = releasedRecord
			if conflict {
				choose.ReadDependencies = append(choose.ReadDependencies, writeset.ReadDependency{Relation: 1, WholeRelation: true})
			}
			got := apply(choose, "")
			if got.Sequence != 2 || !got.ValidSplitFloor() || (got.Decision == Abort) != conflict ||
				conflict && got.Reason != "CERTIFICATION" {
				t.Fatalf("неверное решение: %+v", got)
			}
			if replay := apply(choose, ""); replay != got {
				t.Fatal("точный повтор изменил решение")
			}
			image := stateSnapshot{snapshotState: snapshotState{Version: splitFloorSnapshotVersion},
				Transactions: captureSnapshotTransactions(state)}
			raw, err := encodeStateSnapshot(image, nil)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := decodeStateSnapshot(raw)
			if err != nil {
				t.Fatal(err)
			}
			restored := decoded.Transactions.restore(OutcomeArchivePublication{})
			record := restored.records[got.ID]
			if record.TransactionOutcome != got || record.CertificationIntent != certificationIntent(choose) {
				t.Fatal("round-trip v14 потерял решение или binding")
			}

			choose.ReadDependencies = nil
			apply(choose, "conflicting_decision")
		})
	}
}
