package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"testing"
)

func TestReleaseFreshness(t *testing.T) {
	for _, cut := range []string{"normal", "old-receipt", "fence-before-release", "fence-after-release",
		"wrong-position", "wrong-decision", "wrong-runtime", "wrong-ready-version", "wrong-epoch", "generation-change"} {
		t.Run(cut, func(t *testing.T) {
			id := fixtureConfig(1).Identity
			id.DynamicMembership, id.DevelopmentCapacity = true, true
			h := transactionMachineTest{t, newMachine(id), newMachine(id)}
			m := h.a
			a, b := Origin{1, id.Epoch, "pg-a"}, Origin{2, id.Epoch, "pg-b"}
			fence := func(owner Origin, intent byte) {
				slot := m.transactions.atomicRetries[owner.Member]
				out := testOperationalCommand(t, m, atomicRetryRequest{Phase: "fence", Owner: owner, Previous: slot.Number, Intent: [32]byte{intent}})
				if out.Rejection != "" {
					t.Fatal(out)
				}
			}
			op := func(q TransactionRequest, want string) TransactionOutcome {
				body, err := json.Marshal(q)
				if err != nil {
					t.Fatal(err)
				}
				slot := m.transactions.atomicRetries[q.Origin.Member]
				req := atomicRetryRequest{Phase: "reserve", Owner: q.Origin, Runtime: slot.Runtime, Previous: slot.Number, Intent: sha256.Sum256(body)}
				reserved := testOperationalCommand(t, m, req)
				if reserved.Rejection != "" {
					t.Fatal(reserved)
				}
				req.Phase, req.Slot, req.Admission = "execute", reserved.Index, string(body)
				done := testOperationalCommand(t, m, req)
				if done.Rejection != want {
					t.Fatalf("%s: %v, требуется %q", q.Operation, done, want)
				}
				if q.Operation == PublishApplyReceipt {
					retry := testOperationalCommand(t, m, req)
					if retry.Rejection != done.Rejection || *retry.Transaction != *done.Transaction {
						t.Fatal("повтор receipt изменил результат")
					}
				}
				req.Phase, req.Admission = "close", ""
				if closed := testOperationalCommand(t, m, req); closed.Rejection != "" {
					t.Fatal(closed)
				}
				return *done.Transaction
			}
			for _, o := range []Origin{a, b} {
				h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: o}, "")
			}
			for _, o := range []Origin{a, b} {
				fence(o, 1)
				op(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 1, FreshnessVersion: 1}, "")
			}
			grant := op(TransactionRequest{Operation: RegisterAndAdmit, Origin: a, Intent: [32]byte{1},
				Key: TransactionKey{TransactionScope{"db", "role"}, "runtime-release"}}, "")
			data := []byte("durable MWS")
			decision := op(TransactionRequest{Operation: ChooseDecision, ID: grant.ID, Token: grant.Grant, Origin: a,
				Decision: Commit, Material: data, Fingerprint: sha256.Sum256(data), FullTransactionID: 42}, "")
			receipt := ApplyReceipt{Origin: a, ID: "receipt-a", DecisionIndex: decision.DecisionIndex,
				Sequence: decision.Sequence, Watermark: decision.Sequence, Fingerprint: sha256.Sum256(data)}
			q := TransactionRequest{Operation: PublishApplyReceipt, ID: grant.ID, Token: grant.Grant, Origin: a, Receipt: receipt}
			if cut != "old-receipt" {
				q.FreshnessVersion = 1
				q.Freshness = &ReceiptFreshness{Runtime: m.transactions.atomicRetries[a.Member].Runtime, EvidenceVersion: 1}
			}
			if cut == "wrong-position" {
				q.Freshness.Previous = 2
			}
			if cut == "wrong-runtime" {
				q.Freshness.Runtime++
			}
			if cut == "wrong-ready-version" {
				q.Freshness.EvidenceVersion++
			}
			if cut == "wrong-decision" {
				bad := q
				bad.Receipt.DecisionIndex++
				op(bad, "invalid_receipt")
				q.FreshnessVersion, q.Freshness = 0, nil
			}
			if cut == "wrong-epoch" {
				bad := q
				bad.Receipt.Origin.Epoch++
				// Чужая epoch не может выдать typed proof за owner.
				if operationalOwner(bad, a) {
					t.Fatal("receipt чужой epoch принята producer")
				}
				q.FreshnessVersion, q.Freshness = 0, nil
			}
			op(q, "")
			if ready := m.transactions.readiness[a.Member]; ready.Watermark != 0 || ready.ReleaseReceipt != "" {
				t.Fatal("receipt изменил READY до RELEASE", ready)
			}
			// Второй участник публикует только durability receipt, третий отсутствует.
			q.Origin, q.Receipt.Origin, q.Receipt.ID = b, b, "receipt-b"
			q.FreshnessVersion, q.Freshness = 0, nil
			op(q, "")
			if cut == "fence-before-release" {
				fence(a, 2)
			}
			releaseOwner := b
			if cut == "generation-change" {
				replaced := a
				replaced.Generation = "pg-a-recovered"
				_, code, changed := m.transactions.updateReadiness(id, TransactionRequest{
					Operation: RegisterGeneration, Origin: replaced, PriorGeneration: a.Generation,
				})
				if code != "" || !changed {
					t.Fatal("не применена новая generation", code)
				}
				release := TransactionRequest{Operation: ReleaseAdmission, ID: grant.ID, Token: grant.Grant, Origin: b}
				op(release, "insufficient_receipts")
				fence(replaced, 3)
				q.Origin, q.Receipt.Origin, q.Receipt.ID = replaced, replaced, "receipt-a-recovered"
				op(q, "")
				releaseOwner = replaced
				// После новой durability receipt RELEASE возможен, но READY
				// новой PGDATA остаётся обязанностью recovery.
			}
			result := op(TransactionRequest{Operation: ReleaseAdmission, ID: grant.ID, Token: grant.Grant, Origin: releaseOwner}, "")
			if !result.Released || result.Decision != Commit || m.transactions.floor != 1 {
				t.Fatal("freshness помешала strict RELEASE", result)
			}
			if cut == "fence-after-release" {
				fence(a, 2)
			}
			ready := m.transactions.readiness[a.Member]
			if cut == "normal" {
				if ready.Watermark != 1 || ready.ReleaseReceipt != receipt.ID || ready.EvidenceVersion != 2 {
					t.Fatal("RELEASE не применил точное доказательство", ready)
				}
			} else if ready.ReleaseReceipt != "" {
				t.Fatal("RELEASE сохранил ошибочную или отозванную freshness", ready)
			}
			if (cut == "fence-before-release" || cut == "fence-after-release" || cut == "generation-change") && ready.Ready {
				t.Fatal("новый runtime получил READY прежней incarnation", ready)
			}
			if m.transactions.readiness[b.Member].Watermark != 0 {
				t.Fatal("обычный receipt продвинул READY")
			}
			if m.transactions.records[grant.ID].Freshness != ([3]ReceiptFreshness{}) {
				t.Fatal("сохранено истраченное доказательство")
			}
		})
	}
}
