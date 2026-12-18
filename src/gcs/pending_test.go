package gcs

import (
	"crypto/sha256"
	"testing"

	"mmdb/protocol"
	"mmdb/src/postgres/writeset"
)

func TestPendingDecisions(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		name := "commit"
		if conflict {
			name = "ordered-abort"
		}
		t.Run(name, func(t *testing.T) {
			id := fixtureConfig(1).Identity
			id.DynamicMembership, id.DevelopmentCapacity = true, true
			state := newTransactions()
			state.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
			state.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
			var index uint64 = 30
			apply := func(q TransactionRequest, want string) TransactionOutcome {
				t.Helper()
				index++
				out, code, _ := state.transition(id, index, q)
				if code != want {
					t.Fatalf("%s: отказ %q, ожидался %q", q.Operation, code, want)
				}
				return out
			}
			var owners [3]Origin
			var grants [3]TransactionRequest
			for i := range owners {
				member := protocol.MemberID(i + 1)
				owner := Origin{Member: member, Epoch: id.Epoch, Generation: "initial"}
				owners[i] = owner
				state.readiness[member] = Readiness{Origin: owner, Ready: true, EvidenceVersion: 1}
				number := uint64(3 + 4*i)
				intent := [32]byte{byte(number)}
				state.atomicRetries[member] = atomicRetrySlot{Owner: owner, Runtime: number - 1}
				state.executionPermissions[member] = [executionDomains]executionSlot{{Owner: owner, Runtime: number - 1, Number: number, Intent: intent, Granted: number + 1}}
				token := ExecutionToken{Owner: owner, Runtime: number - 1, Domain: 1, Allocation: number, Intent: intent}
				key := executionCaptureKey(TransactionScope{"db", "role"}, token)
				grants[i] = TransactionRequest{Operation: RegisterAndAdmit, Origin: owner, Key: key, Intent: intent,
					ID: ExecutionCaptureID(id.Cluster, key.Scope, token), Execution: &token,
					CaptureBound: true, FullTransactionID: 100 + uint64(i), PendingPredecessor: &PendingPredecessor{}}
			}
			decide := func(out TransactionOutcome, relation byte) TransactionRequest {
				raw := splitFloorTestInsert(out, relation)
				return TransactionRequest{Operation: ChooseDecision, ID: out.ID, Token: out.Grant, Origin: out.Grant.Origin,
					Decision: Commit, FullTransactionID: out.SplitFloor.FullTransactionID, Material: raw, Fingerprint: sha256.Sum256(raw),
					ReadDependencies: []writeset.ReadDependency{{Cut: 0, Relation: relation, WholeRelation: true}}}
			}
			receipt := func(out TransactionOutcome, q TransactionRequest, member int) ApplyReceipt {
				proof := ApplyReceipt{Origin: owners[member], ID: string(rune('a' + int(out.Sequence)*3 + member)),
					DecisionIndex: out.DecisionIndex, Sequence: out.Sequence, Watermark: out.Sequence, Fingerprint: q.Fingerprint}
				apply(TransactionRequest{Operation: PublishApplyReceipt, ID: out.ID, Token: out.Grant, Origin: proof.Origin, Receipt: proof}, "")
				return proof
			}
			release := func(out TransactionOutcome, want string) {
				apply(TransactionRequest{Operation: ReleaseAdmission, ID: out.ID, Token: out.Grant, Origin: owners[0]}, want)
			}
			restore := func() {
				t.Helper()
				image := stateSnapshot{snapshotState: snapshotState{Version: pendingSnapshotVersion},
					Transactions: captureSnapshotTransactions(state)}
				raw, err := encodeStateSnapshot(image, nil)
				if err != nil {
					t.Fatal(err)
				}
				decoded, err := decodeStateSnapshot(raw)
				if err != nil {
					t.Fatal(err)
				}
				if err := decoded.Transactions.validateTransactions(id, index); err != nil {
					t.Fatal(err)
				}
				state = decoded.Transactions.restore(OutcomeArchivePublication{})
			}

			first := apply(grants[0], "")
			apply(grants[1], "admission_occupied")
			firstDecision := decide(first, 1)
			first = apply(firstDecision, "")
			apply(grants[1], "pending_frontier_changed")
			grants[1].PendingPredecessor = &PendingPredecessor{Frontier: 1}
			apply(grants[1], "pending_predecessor_unproven")
			proof := receipt(first, firstDecision, 1)
			grants[1].PendingPredecessor.Receipt = proof
			grants[1].PendingPredecessor.Receipt.Fingerprint[0] ^= 1
			apply(grants[1], "pending_predecessor_unproven")
			grants[1].PendingPredecessor.Receipt = proof
			grants[1].PendingPredecessor.Receipt.DecisionIndex++
			apply(grants[1], "pending_predecessor_unproven")
			grants[1].PendingPredecessor.Receipt = proof
			// Домен того же origin не получает ещё один pending COMMIT.
			again := grants[0]
			token := *again.Execution
			token.Domain, token.Allocation, token.Intent = 2, 20, [32]byte{20}
			domains := state.executionPermissions[token.Owner.Member]
			domains[1] = executionSlot{Owner: token.Owner, Runtime: token.Runtime, Number: token.Allocation, Intent: token.Intent, Granted: 21}
			state.executionPermissions[token.Owner.Member] = domains
			again.Key, again.Intent, again.Execution = executionCaptureKey(again.Key.Scope, token), token.Intent, &token
			again.ID = ExecutionCaptureID(id.Cluster, again.Key.Scope, token)
			again.PendingPredecessor = &PendingPredecessor{Frontier: 1}
			apply(again, "pending_origin_occupied")

			stale := grants[1]
			staleToken := *stale.Execution
			staleToken.Runtime--
			stale.Execution = &staleToken
			apply(stale, "stale_execution")
			staleToken = *grants[1].Execution
			staleToken.Allocation--
			apply(stale, "stale_execution")

			second := apply(grants[1], "")
			restore()
			if state.active != second.ID || state.pending[0] != first.ID || state.floor != 0 ||
				state.quiescent() || !state.unresolvedAllocation(second.SplitFloor.Execution.Allocation) {
				t.Fatal("snapshot потерял serializer или pending head")
			}
			secondDecision := decide(second, 2)
			if conflict {
				secondDecision.ReadDependencies = append(secondDecision.ReadDependencies,
					writeset.ReadDependency{Relation: 1, WholeRelation: true})
			}
			oldGrant := secondDecision
			oldGrant.Token.Index--
			apply(oldGrant, "stale_grant")

			second = apply(secondDecision, "")
			if second.Sequence != 2 || state.floor != 0 || state.active != "" || state.quiescent() ||
				(second.Decision == Abort) != conflict || conflict && second.Reason != "CERTIFICATION" {
				t.Fatalf("неверный второй outcome: %+v", second)
			}
			maintenance := state.assessRetention(id, index, 0)
			if maintenance.Released != 0 || maintenance.GlobalSequence != 2 || !maintenance.ActiveTransaction ||
				maintenance.PendingMWSBytes != len(firstDecision.Material)+len(state.records[second.ID].Material) {
				t.Fatal("maintenance должен видеть обе позиции при пустом serializer")
			}

			apply(grants[2], "pending_capacity")
			replace := TransactionRequest{Operation: AuthorizeReplacement, Origin: owners[0],
				Lifecycle: &LifecycleRequest{ID: "pending-replacement", ReplacementTarget: owners[2], NewMember: 4}}
			apply(replace, "operation_pending")
			stop := TransactionRequest{Operation: MaintainDrain, Origin: owners[2],
				Lifecycle: &LifecycleRequest{ID: "pending-stop", Health: []Readiness{
					state.readiness[owners[0].Member], state.readiness[owners[1].Member],
				}}}
			apply(stop, "")
			stop.Operation = MaintainAuthorize
			apply(stop, "operation_pending")
			stop.Operation = MaintainCancel
			apply(stop, "")

			if !conflict {
				proof := receipt(second, secondDecision, 1)
				duplicate := apply(TransactionRequest{Operation: PublishApplyReceipt, ID: second.ID,
					Token: second.Grant, Origin: proof.Origin, Receipt: proof}, "")
				if duplicate.ReceiptCount != 1 {
					t.Fatalf("точный повтор receipt увеличил количество: %d", duplicate.ReceiptCount)
				}
				receipt(second, secondDecision, 2)
			}
			release(second, "release_predecessor_pending")
			restore()
			if state.pending != ([pendingLimit]protocol.TransactionID{first.ID, second.ID}) ||
				state.records[first.ID].ReceiptCount != 1 ||
				(!conflict && state.records[second.ID].ReceiptCount != 2) {
				t.Fatal("snapshot потерял pending positions или per-position receipt vectors")
			}

			if got := apply(secondDecision, ""); got.DecisionIndex != second.DecisionIndex || got.Decision != second.Decision {
				t.Fatal("точный повтор изменил решение")
			}
			release(first, "insufficient_receipts")
			receipt(first, firstDecision, 0)
			release(first, "")
			release(first, "")
			if state.floor != 1 || state.pending[0] != second.ID {
				t.Fatal("повтор RELEASE изменил contiguous cursor")
			}
			release(second, "")
			release(second, "")
			if state.floor != 2 || state.pending != ([pendingLimit]protocol.TransactionID{}) {
				t.Fatalf("неверная граница после RELEASE: %d %v", state.floor, state.pending)
			}
		})
	}
}
