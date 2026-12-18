package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"mmdb/protocol"
)

type transactionMachineTest struct {
	t    *testing.T
	a, b *machine
}

func (h transactionMachineTest) apply(q TransactionRequest, want string) TransactionOutcome {
	h.t.Helper()
	payload, err := json.Marshal(q)
	if err != nil {
		h.t.Fatal(err)
	}
	index := h.a.applied + 1
	c := command(fmt.Sprintf("tx-%d", index), string(payload))
	c.Type = transactionCommand
	if lifecycleOperation(q.Operation) {
		c.Envelope.Member = q.Origin.Member
	}
	body, err := encode(h.a.identity, c)
	if err != nil {
		h.t.Fatal(err)
	}
	a, err := h.a.apply(entry(index, body))
	if err != nil {
		h.t.Fatal(err)
	}
	b, err := h.b.apply(entry(index, body))
	if err != nil || !reflect.DeepEqual(a, b) || !reflect.DeepEqual(h.a.transactions, h.b.transactions) {
		h.t.Fatal("недетерминированный replay", err)
	}
	if a.result.Rejection != want {
		h.t.Fatalf("%s: %s, требуется %s", q.Operation, a.result.Rejection, want)
	}
	return *a.result.Transaction
}

func TestDistributedTransactionDeterministicTransactions(t *testing.T) {
	id := fixtureConfig(1).Identity
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b := Origin{1, id.Epoch, "pg-a"}, Origin{2, id.Epoch, "pg-b"}
	for _, origin := range []Origin{a, b} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	register := TransactionRequest{Operation: RegisterTransaction, Key: TransactionKey{TransactionScope{"db", "role"}, "key"}, Intent: sha256.Sum256([]byte("intent"))}
	first := h.apply(register, "")
	if got := h.apply(register, ""); got != first {
		t.Fatal(got)
	}
	otherScope := register
	otherScope.Key.Scope.Principal = "other"
	second := h.apply(otherScope, "")
	if first.ID == second.ID {
		t.Fatal("scope collision")
	}
	req := TransactionRequest{Operation: RequestAdmission, ID: first.ID, Origin: a}
	old := req
	old.Origin.Epoch++
	h.apply(old, "stale_epoch")
	old = req
	old.Origin.Generation = "past"
	h.apply(old, "stale_generation")
	token := h.apply(req, "").Grant
	old = req
	old.ID = second.ID
	h.apply(old, "admission_occupied")
	resolve := TransactionRequest{Operation: ResolveTransaction, ID: first.ID, Token: token, Origin: b}
	stale := resolve
	stale.Token.Index++
	h.apply(stale, "stale_grant")
	material := []byte("synthetic")
	decision := TransactionRequest{Operation: ChooseDecision, ID: first.ID, Token: token, Origin: a, Decision: Commit, FullTransactionID: 42, Material: material}
	h.apply(decision, "invalid_material")
	decision.Fingerprint = sha256.Sum256(material)
	selected := h.apply(decision, "")
	if got := h.apply(decision, ""); got != selected {
		t.Fatal(got, selected)
	}
	different := decision
	different.Material = []byte("другой материал")
	different.Fingerprint = sha256.Sum256(different.Material)
	h.apply(different, "conflicting_decision")
	if got := h.apply(resolve, ""); got.Decision != Commit || got.Sequence != 1 {
		t.Fatal(got)
	}
	receipt := TransactionRequest{Operation: PublishApplyReceipt, ID: first.ID, Token: token, Origin: a, Receipt: ApplyReceipt{
		Origin: a, ID: "a", DecisionIndex: selected.DecisionIndex, Sequence: selected.Sequence, Watermark: selected.Sequence, Fingerprint: decision.Fingerprint}}
	bad := receipt
	bad.Receipt.Fingerprint = [32]byte{}
	h.apply(bad, "invalid_receipt")
	bad = receipt
	bad.Receipt.Watermark = 0
	h.apply(bad, "invalid_receipt")
	bad = receipt
	bad.Receipt.DecisionIndex++
	h.apply(bad, "invalid_receipt")
	h.apply(receipt, "")
	h.apply(receipt, "")
	bad = receipt
	bad.Receipt.ID = "another"
	h.apply(bad, "conflicting_receipt")
	reregister := TransactionRequest{Operation: RegisterGeneration, Origin: Origin{1, id.Epoch, "new-a"}, PriorGeneration: a.Generation}
	h.apply(reregister, "")
	bad = receipt
	h.apply(bad, "stale_generation")
	reregister.Origin = a
	reregister.PriorGeneration = "new-a"
	h.apply(reregister, "stale_generation")
	receipt.Receipt.Origin = b
	receipt.Receipt.ID = "b"
	h.apply(receipt, "")
	release := TransactionRequest{Operation: ReleaseAdmission, ID: first.ID, Token: token, Origin: b}
	h.apply(release, "insufficient_receipts")
	receipt.Receipt.Origin = Origin{1, id.Epoch, "new-a"}
	receipt.Receipt.ID = "new-a"
	h.apply(receipt, "")
	if got := h.apply(release, ""); !got.Released {
		t.Fatal(got)
	}
	old.Origin = b
	h.apply(old, "insufficient_watermark")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: b, Watermark: 1, EvidenceVersion: 2, Ready: true}, "")
	old.Origin = b
	token = h.apply(old, "").Grant
	abort := TransactionRequest{Operation: ChooseDecision, ID: second.ID, Token: token, Origin: b, Decision: Abort, Reason: "ROLLBACK"}
	if got := h.apply(abort, ""); got.Sequence != 2 {
		t.Fatal(got)
	}
	release.ID, release.Token = second.ID, token
	h.apply(release, "")
	if h.a.transactions.floor != 2 {
		t.Fatal("потерян непрерывный префикс")
	}
	h.apply(req, "stale_grant")
	snapshot, err := snapshotFor(id, h.a.applied, 1, h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := restore(id, snapshot)
	if err != nil || !reflect.DeepEqual(h.a.transactions, recovered.transactions) {
		t.Fatal("состояние не восстановилось", err)
	}
}

func TestDistributedTransactionEpochProjection(t *testing.T) {
	id := fixtureConfig(1).Identity
	s := newTransactions()
	origin := Origin{1, id.Epoch, "a"}
	peer := Origin{2, id.Epoch, "b"}
	for _, o := range []Origin{origin, peer} {
		s.readiness[o.Member] = Readiness{Origin: o, Ready: true}
		s.usedGenerations[o.Generation] = true
	}
	token := GrantToken{"id", origin, 1}
	fingerprint := sha256.Sum256([]byte("synthetic"))
	s.active = token.ID
	s.sequence = 1
	row := transactionRecord{TransactionOutcome: TransactionOutcome{ID: token.ID, Grant: token, Decision: Commit, DecisionIndex: 2, Sequence: 1}, Fingerprint: fingerprint}
	row.Receipts[0] = ApplyReceipt{Origin: origin, ID: "prior", DecisionIndex: 2, Sequence: 1, Watermark: 1, Fingerprint: fingerprint}
	s.records[token.ID] = row
	id.Epoch++
	current := peer
	current.Epoch = id.Epoch
	q := TransactionRequest{Operation: PublishApplyReceipt, ID: token.ID, Token: token, Origin: current, Receipt: row.Receipts[0]}
	if _, code, _ := s.transition(id, 4, q); code != "invalid_receipt" {
		t.Fatal(code)
	}
	release := TransactionRequest{Operation: ReleaseAdmission, ID: token.ID, Token: token, Origin: current}
	if _, code, _ := s.transition(id, 5, release); code != "insufficient_receipts" {
		t.Fatal(code)
	}
	for i, o := range []Origin{origin, peer} {
		o.Epoch = id.Epoch
		if _, code, _ := s.transition(id, uint64(6+i*2), TransactionRequest{Operation: RegisterGeneration, Origin: o, PriorGeneration: o.Generation}); code != "" {
			t.Fatal(code)
		}
		q.Receipt.Origin = o
		q.Receipt.ID = fmt.Sprintf("current-%d", i)
		if _, code, _ := s.transition(id, uint64(7+i*2), q); code != "" {
			t.Fatal(code)
		}
	}
	got, code, _ := s.transition(id, 10, release)
	if code != "" || !got.Released || got.Decision != Commit {
		t.Fatal(got, code)
	}
	if tx := s.records[protocol.TransactionID("id")]; tx.Grant.Origin.Epoch != origin.Epoch {
		t.Fatal(tx)
	}
}

func TestRegistrationWithoutGrantRemainsEligible(t *testing.T) {
	id := fixtureConfig(1).Identity
	s := newTransactions()
	origin := Origin{Member: 1, Epoch: id.Epoch, Generation: "pg"}
	s.readiness[1] = Readiness{Origin: origin, EvidenceVersion: 1, Ready: true}
	register := TransactionRequest{Operation: RegisterTransaction,
		Key: TransactionKey{TransactionScope{"db", "role"}, "ungranted"}, Intent: sha256.Sum256([]byte("intent"))}
	out, code, _ := s.transition(id, 1, register)
	if code != "" || out.ID == "" || out.Grant.Index != 0 || out.Decision != "" {
		t.Fatal(code, out)
	}
	for i := uint64(2); i < 5; i++ {
		_, code, changed := s.transition(id, i, TransactionRequest{
			Operation: ResolveTransaction, ID: out.ID, Origin: origin,
		})
		if code != "stale_grant" || changed {
			t.Fatal(code, changed)
		}
	}
	replayed, code, _ := s.transition(id, 5, register)
	if code != "" || replayed != out {
		t.Fatal(code, replayed)
	}
	granted, code, changed := s.transition(id, 6, TransactionRequest{
		Operation: RequestAdmission, ID: out.ID, Origin: origin,
	})
	if code != "" || !changed || granted.Grant.Index != 6 || granted.ID != out.ID {
		t.Fatal(code, changed, granted)
	}
}

func TestDistributedTransactionMetadataAdmissionBudget(t *testing.T) {
	id := fixtureConfig(1).Identity
	s := newTransactions()
	o := Origin{Member: 1, Epoch: id.Epoch, Generation: "pg"}
	s.readiness[1] = Readiness{Origin: o, EvidenceVersion: 1, Ready: true}
	first := TransactionRequest{Operation: RegisterTransaction, Key: TransactionKey{TransactionScope{"db", "role"}, "a"}, Intent: sha256.Sum256([]byte("a"))}
	out, code, _ := s.transition(id, 1, first)
	if code != "" {
		t.Fatal(code)
	}
	grant, code, _ := s.transition(id, 2, TransactionRequest{Operation: RequestAdmission, Origin: o, ID: out.ID})
	if code != "" {
		t.Fatal(code)
	}
	s.historyBytes = admissionMetadataBudget
	next := first
	next.Key.Key = "b"
	if _, code, _ := s.transition(id, 3, next); code != "capacity_exceeded" {
		t.Fatal(code)
	}
	if got, code, _ := s.transition(id, 4, first); code != "" || got.ID != out.ID {
		t.Fatal(code, got)
	}
	resolved, code, _ := s.transition(id, 5, TransactionRequest{Operation: ResolveTransaction, Origin: o, ID: out.ID, Token: grant.Grant})
	if code != "" || !resolved.Released || resolved.ConsensusACKReady() {
		t.Fatal(code, resolved)
	}
}

func TestOperationalCapacityDevelopmentCompletionReserve(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DevelopmentCapacity = true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	origins := [3]Origin{{1, id.Epoch, "a"}, {2, id.Epoch, "b"}, {3, id.Epoch, "c"}}
	for _, origin := range origins {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	register := TransactionRequest{Operation: RegisterTransaction, Key: TransactionKey{TransactionScope{"db", "role"}, "kept"},
		Intent: sha256.Sum256([]byte("intent"))}
	out := h.apply(register, "")
	token := h.apply(TransactionRequest{Operation: RequestAdmission, ID: out.ID, Origin: origins[0]}, "").Grant
	material := make([]byte, MaxWriteSetBytes)
	fingerprint := sha256.Sum256(material)
	choose := TransactionRequest{Operation: ChooseDecision, Token: token, ID: out.ID, Origin: origins[0],
		Decision: Commit, FullTransactionID: 4, Material: material, Fingerprint: fingerprint}
	// Сначала проверяем формат и устойчивую identity на реальной истории.
	snap, err := snapshotFor(id, h.a.applied, 1, h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := restore(id, snap)
	if err != nil || !reflect.DeepEqual(h.a.transactions, loaded.transactions) {
		t.Fatalf("несовместимое восстановление: %v", err)
	}
	legacy := id
	legacy.DevelopmentCapacity = false
	if _, err := restore(legacy, snap); err == nil {
		t.Fatal("snapshot другого профиля принят")
	}
	// Приближаем накопленную историю к границе служебных записей.
	used := developmentHistoryBudget - completionReserve + maxCommandBytes + 1023
	h.a.transactions.historyBytes, h.b.transactions.historyBytes = used, used
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origins[0], EvidenceVersion: 2}, "capacity_exceeded")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origins[0], EvidenceVersion: 1, Ready: true}, "")
	next := register
	next.Key.Key = "denied"
	h.apply(next, "capacity_exceeded")
	decision := h.apply(choose, "")
	for _, origin := range origins {
		h.apply(TransactionRequest{Operation: PublishApplyReceipt, ID: out.ID, Token: token, Origin: origin,
			Receipt: ApplyReceipt{Origin: origin, ID: origin.Generation, DecisionIndex: decision.DecisionIndex,
				Sequence: decision.Sequence, Watermark: decision.Sequence, Fingerprint: fingerprint}}, "")
	}
	released := h.apply(TransactionRequest{Operation: ReleaseAdmission, ID: out.ID, Token: token, Origin: origins[0]}, "")
	if !released.ConsensusACKReady() || h.a.transactions.historyBytes >= developmentHistoryBudget {
		t.Fatalf("reserve: %+v, bytes=%d", released, h.a.transactions.historyBytes)
	}
	if got := h.apply(register, ""); got.ID != out.ID {
		t.Fatal("потерян исходный binding")
	}
}
