package gcs

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"testing"
)

func TestOperationalRetryClosureNeedsSnapshotStateBoundary(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership = true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	origins := [3]Origin{{1, id.Epoch, "pg-a"}, {2, id.Epoch, "pg-b"}, {3, id.Epoch, "pg-c"}}
	for _, origin := range origins {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	proof := [32]byte{1}
	reg := TransactionRequest{Operation: RegisterTransaction, Origin: origins[0], Intent: [32]byte{2},
		Key: TransactionKey{Scope: TransactionScope{Database: "db", Principal: "test"}, Key: "auto-fixture"}}
	reg.CancellationCommitment = CancellationCommitment(id.Cluster, reg.Key, reg.Origin, proof)
	registered := h.apply(reg, "")
	token := h.apply(TransactionRequest{Operation: RequestAdmission, ID: registered.ID, Origin: origins[0]}, "").Grant
	begin := h.a.applied + 1
	material := []byte("синтетический MWS для проверки replay")
	fingerprint := sha256.Sum256(material)
	commit := h.apply(TransactionRequest{Operation: ChooseDecision, ID: registered.ID, Token: token,
		Origin: origins[0], Decision: Commit, Material: material, Fingerprint: fingerprint, FullTransactionID: 42}, "")
	if commit.Decision != Commit || commit.Released {
		t.Fatal(commit)
	}

	load := func(records map[CommandID]record) (*machine, error) {
		t.Helper()
		snap, err := snapshotForConfiguration(id, h.a.applied, 1, records, h.a.configHistory)
		if err != nil {
			t.Fatal(err)
		}
		return restore(id, snap)
	}
	pending, err := load(h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	pendingCommit := pending.transactions.records[registered.ID]
	if pendingCommit.Decision != Commit || pendingCommit.Released || pendingCommit.DecisionIndex != begin ||
		pendingCommit.Fingerprint != fingerprint || !bytes.Equal(pendingCommit.Material, material) {
		t.Fatal("snapshot потерял обязательство pending COMMIT")
	}

	for i, origin := range origins[:2] {
		h.apply(TransactionRequest{Operation: PublishApplyReceipt, ID: registered.ID, Token: token, Origin: origin,
			Receipt: ApplyReceipt{ID: []string{"receipt-a", "receipt-b"}[i], Origin: origin,
				DecisionIndex: commit.DecisionIndex, Sequence: commit.Sequence, Watermark: commit.Sequence, Fingerprint: fingerprint}}, "")
	}
	if released := h.apply(TransactionRequest{Operation: ReleaseAdmission, ID: registered.ID, Token: token,
		Origin: Origin{Epoch: id.Epoch}}, ""); !released.Released {
		t.Fatal(released)
	}

	intact, err := load(h.a.records)
	if err != nil || intact.transactions.floor != commit.Sequence || intact.transactions.active != "" {
		t.Fatalf("контрольный snapshot не восстановил RELEASE: %v", err)
	}

	// Моделируем удаление старых результатов после закрытия retry.
	// Оба образы ниже получают правильный checksum от штатного writer.
	cut := maps.Clone(h.a.records)
	for id, item := range cut {
		if item.result.Index == h.a.applied {
			delete(cut, id)
		}
	}
	withoutRelease, err := load(cut)
	if err != nil {
		t.Fatal(err)
	}
	if withoutRelease.transactions.floor != 0 || withoutRelease.transactions.active != registered.ID ||
		withoutRelease.transactions.records[registered.ID].Released {
		t.Fatal("ожидалась потеря RELEASE в snapshot с прежним replay contract")
	}
	// Без recovered RELEASE оставшаяся readiness-команда уже неприменима.
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origins[0],
		Watermark: commit.Sequence, EvidenceVersion: 2, Ready: true}, "")
	for id, item := range h.a.records {
		if item.result.Index == h.a.applied {
			cut[id] = item
		}
	}
	if _, err := load(cut); err == nil {
		t.Fatal("снимок без RELEASE принял зависимую readiness")
	}
	for id, item := range cut {
		if item.result.Index == begin || item.result.Index == h.a.applied {
			delete(cut, id)
		}
	}
	if _, err := load(cut); err == nil {
		t.Fatal("снимок без исходного COMMIT принял зависимые receipts")
	}
}
