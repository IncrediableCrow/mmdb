package gcs

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"mmdb/protocol"
)

// Проверяет границу между согласованным Register и GRANT, на которой
// потеря процесса адаптера уничтожает proof до отправки Cancel.
func TestOperationalOriginLossExhaustsRegistrationSlots(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	old := Origin{1, id.Epoch, "pg-before-loss"}
	b := Origin{2, id.Epoch, "pg-survivor-b"}
	c := Origin{3, id.Epoch, "pg-survivor-c"}
	for _, origin := range []Origin{old, b, c} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	var abandoned []protocol.TransactionID
	next := old
	for n := range developmentTransactions {
		key := TransactionKey{TransactionScope{"db", "role"}, fmt.Sprintf("auto-crash-%d", n)}
		proof := sha256.Sum256([]byte("proof-" + key.Key))
		q := TransactionRequest{Operation: RegisterTransaction, Key: key, Origin: next,
			Intent: sha256.Sum256([]byte(key.Key)), CancellationCommitment: CancellationCommitment(id.Cluster, key, next, proof)}
		abandoned = append(abandoned, h.apply(q, "").ID)
		// В committed state попало только commitment, исходный proof
		// потерян вместе с процессом. GRANT и Cancel отсутствуют в suffix.
		if n == 0 {
			h.apply(TransactionRequest{Operation: CancelUngrantedRegistration, Origin: next,
				ID: abandoned[0]}, "cancellation_owner")
		}
		prior := next.Generation
		next.Generation = fmt.Sprintf("pg-recovered-%d", n)
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: next, PriorGeneration: prior}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: next, EvidenceVersion: 1, Ready: true}, "")
	}
	state := h.a.transactions
	if state.active != "" || state.floor != 0 || state.sequence != 0 || len(state.records) != developmentTransactions {
		t.Fatal("fixture требует заполнения только ungranted registrations")
	}
	if !state.eligible(b) || !state.eligible(c) || !state.eligible(next) {
		t.Fatal("исчерпание capacity должно воспроизводиться при готовых участниках")
	}
	first := state.records[abandoned[0]]
	proof := sha256.Sum256([]byte("proof-" + first.Key.Key))
	// Даже найденный прежний proof после смены generation не даёт
	// права выполнить отмену от старого или нового origin.
	for _, origin := range []Origin{old, next, b} {
		h.apply(TransactionRequest{Operation: CancelUngrantedRegistration, Origin: origin, ID: first.ID,
			CancellationProof: proof}, "cancellation_owner")
	}
	h.apply(TransactionRequest{Operation: ResolveTransaction, ID: first.ID, Origin: next}, "stale_grant")
	h.apply(TransactionRequest{Operation: RequestAdmission, ID: first.ID, Origin: b}, "capacity_exceeded")
	// Выдача retry closure и terminal-only archive не делают ни одну
	// незавершённую регистрацию допустимой для retirement.
	cut := RetiredPrefix{Index: h.a.applied, Through: state.floor, Database: "db"}
	for _, id := range abandoned {
		row := state.records[id]
		if archiveEligible(row, cut) || row.Released || row.Decision != "" || row.Grant.Index != 0 {
			t.Fatalf("потерян незавершённый registration binding %s", id)
		}
	}
	for _, origin := range []Origin{b, c, next} {
		q := TransactionRequest{Operation: RegisterTransaction, Origin: origin, Intent: [32]byte{1},
			Key: TransactionKey{TransactionScope{"db", "role"}, "auto-after-origin-loss"}}
		q.CancellationCommitment = CancellationCommitment(id.Cluster, q.Key, origin, [32]byte{2})
		h.apply(q, "capacity_exceeded")
	}
	if len(state.records) != developmentTransactions || state.historyBytes >= developmentAdmissionBudget {
		t.Fatalf("ожидалось исчерпание slots при доступном бюджете: registered=%d bytes=%d", len(state.records), state.historyBytes)
	}
	t.Logf("registered=%d admitted_bytes=%d budget=%d active=%q floor=%d", len(state.records), state.historyBytes, developmentAdmissionBudget, state.active, state.floor)
}
