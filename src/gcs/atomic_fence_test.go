package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func testOperationalCommand(t *testing.T, m *machine, req atomicRetryRequest) Result {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	c := command(fmt.Sprintf("op-%x", sha256.Sum256(raw)), string(raw))
	identity := m.membership.identity(m.identity)
	c.Type, c.Envelope.Member = atomicRetryCommand, req.Owner.Member
	c.Envelope.Cluster, c.Envelope.Epoch = identity.Cluster, identity.Epoch
	data, err := encode(identity, c)
	if err != nil {
		t.Fatal(err)
	}
	r, err := m.apply(entry(m.applied+1, data))
	if err != nil || r == nil {
		t.Fatalf("apply operational: %v", err)
	}
	return r.result
}

func TestAtomicRuntimeFenceSerializesWithDecision(t *testing.T) {
	for _, decideFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(decideFirst), func(t *testing.T) {
			id := fixtureConfig(1).Identity
			id.DynamicMembership, id.DevelopmentCapacity = true, true
			h := transactionMachineTest{t, newMachine(id), newMachine(id)}
			a, b := Origin{1, id.Epoch, "atomic-a"}, Origin{2, id.Epoch, "atomic-b"}
			for _, o := range []Origin{a, b} {
				h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: o}, "")
				h.apply(TransactionRequest{Operation: PublishReadiness, Origin: o, EvidenceVersion: 1, Ready: true}, "")
			}
			m := h.a
			apply := func(req atomicRetryRequest) Result { return testOperationalCommand(t, m, req) }
			fence := apply(atomicRetryRequest{Phase: "fence", Owner: a, Intent: [32]byte{42}})
			if fence.Rejection != "" {
				t.Fatal(fence)
			}
			prepare := func(q TransactionRequest) atomicRetryRequest {
				t.Helper()
				body, err := json.Marshal(q)
				if err != nil {
					t.Fatal(err)
				}
				slot := m.transactions.atomicRetries[a.Member]
				req := atomicRetryRequest{Phase: "reserve", Owner: a, Runtime: fence.Index, Previous: slot.Number, Intent: sha256.Sum256(body)}
				r := apply(req)
				if r.Rejection != "" {
					t.Fatal(r)
				}
				req.Phase, req.Slot, req.Admission = "execute", r.Index, string(body)
				return req
			}
			admit := prepare(TransactionRequest{Operation: RegisterAndAdmit, Origin: a, Intent: [32]byte{1},
				Key: TransactionKey{TransactionScope{"db", "role"}, "operational-fence"}})
			granted := apply(admit)
			if granted.Rejection != "" || granted.Transaction.Grant.Index == 0 {
				t.Fatal(granted)
			}
			closeReq := admit
			closeReq.Phase, closeReq.Admission = "close", ""
			if r := apply(closeReq); r.Rejection != "" || m.transactions.active != granted.Transaction.ID {
				t.Fatal("closure изменила active GRANT", r)
			}
			data := []byte("сохранённый MWS")
			decision := prepare(TransactionRequest{Operation: ChooseDecision, ID: granted.Transaction.ID,
				Token: granted.Transaction.Grant, Origin: a, Decision: Commit, Material: data, Fingerprint: sha256.Sum256(data), FullTransactionID: 42})
			if decideFirst {
				result := apply(decision)
				if result.Rejection != "" || result.Transaction.Decision != Commit {
					t.Fatal(result)
				}
			}
			next := apply(atomicRetryRequest{Phase: "fence", Owner: a, Previous: decision.Slot, Intent: [32]byte{43}})
			if next.Rejection != "" || next.Index <= decision.Slot {
				t.Fatal(next)
			}
			if late := apply(decision); late.Rejection != "stale_producer" {
				t.Fatal("старая incarnation не fenced", late)
			}
			if late := apply(admit); late.Rejection != "stale_producer" {
				t.Fatal("старая incarnation повторила admission", late)
			}
			ready, err := json.Marshal(TransactionRequest{Operation: PublishReadiness, Origin: a, Ready: true, EvidenceVersion: 2})
			if err != nil {
				t.Fatal(err)
			}
			lateReady := apply(atomicRetryRequest{Phase: "reserve", Owner: a, Runtime: fence.Index,
				Previous: next.Index, Intent: sha256.Sum256(ready)})
			if lateReady.Rejection != "stale_producer" {
				t.Fatal("старая incarnation начала publication READY", lateReady)
			}
			row := m.transactions.records[granted.Transaction.ID]
			if decideFirst {
				if row.Decision != Commit || row.Released || string(row.Material) != string(data) || m.transactions.active != row.ID {
					t.Fatal("fence потерял pending COMMIT", row)
				}
			} else {
				if row.Reason != "REVOKED" || !row.Released || m.transactions.active != "" {
					t.Fatal("fence не завершил unchosen GRANT", row)
				}
			}
		})
	}
}

func TestOperationalRetirementWithoutCommandResponses(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	m := newMachine(id)
	owner := Origin{1, id.Epoch, "a"}
	key := TransactionKey{TransactionScope{"db", "role"}, "operational-retirement"}
	tx := operationalTransactionID(id.Cluster, key, 2)
	row := transactionRecord{
		AtomicAllocation: 2, AtomicDecision: 5, Key: key, Intent: [32]byte{1},
		TransactionOutcome: TransactionOutcome{ID: tx, Grant: GrantToken{tx, owner, 3}, Decision: Commit,
			Sequence: 1, DecisionIndex: 6, Released: true, ReceiptCount: 2},
		FullTransactionID: 42, Fingerprint: [32]byte{1}, RetiredMaterial: true, MaterialSize: 64,
	}
	m.transactions.records[tx] = row
	m.transactions.retirement = RetiredPrefix{Index: 10, Through: 1, Epoch: id.Epoch, Database: "db", Checkpoint: strings.Repeat("c", 64)}
	m.transactions.archiveAnchor.Root = strings.Repeat("a", 64)
	m.transactions.historyBytes = 17
	manifest, raw, err := captureArchiveDelta(id, m.transactions, m.records, 5)
	if err != nil || manifest.Segment.Commands != 0 {
		t.Fatalf("не построен outcome-only delta: %v", err)
	}
	segment, err := decodeDeltaPayload(raw)
	if err != nil {
		t.Fatal(err)
	}
	m.installActiveArchive = func(OutcomeArchivePublication, []byte) (*OutcomeArchiveIndex, error) {
		return &OutcomeArchiveIndex{}, nil
	}
	for _, mutate := range []func(*transactionRecord){
		func(r *transactionRecord) { r.Fingerprint[0]++ },
		func(r *transactionRecord) { r.Sequence++ },
	} {
		inconsistent := segment
		inconsistent.Transactions = []transactionRecord{row}
		mutate(&inconsistent.Transactions[0])
		code, changed, err := m.applyArchiveRetirement(11, "op", OutcomeArchivePublication{}, raw, inconsistent)
		if err != nil || code != "archive_retirement_coverage" || changed {
			t.Fatalf("принято несовместимое покрытие: %s %v %v", code, changed, err)
		}
	}
	code, changed, err := m.applyArchiveRetirement(11, "op", OutcomeArchivePublication{}, raw, segment)
	if err != nil || code != "" || !changed || len(m.transactions.records) != 0 || m.transactions.historyBytes != 17 {
		t.Fatalf("неверный reclaim: %s %v %v", code, changed, err)
	}
	code, changed, err = m.applyArchiveRetirement(12, "op", OutcomeArchivePublication{}, raw, segment)
	if err != nil || code != "archive_retirement_empty" || changed {
		t.Fatalf("повторный reclaim: %s %v %v", code, changed, err)
	}
}
