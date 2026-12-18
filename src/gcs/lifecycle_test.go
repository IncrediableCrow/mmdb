package gcs

import (
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"
)

func TestLifecycleLifecycleReplay(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DevelopmentCapacity = true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b, c := Origin{1, id.Epoch, "a"}, Origin{2, id.Epoch, "b"}, Origin{3, id.Epoch, "c"}
	for _, o := range []Origin{a, b, c} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: o}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 1}, "")
	}
	proofs := func(x, y Origin) []Readiness {
		return []Readiness{h.a.transactions.readiness[x.Member], h.a.transactions.readiness[y.Member]}
	}
	drain := TransactionRequest{Operation: MaintainDrain, Origin: a, Lifecycle: &LifecycleRequest{ID: "stop-a", Health: proofs(b, c)}}
	pin := TransactionRequest{Operation: PinRecovery, Origin: a, Lifecycle: &LifecycleRequest{ID: "recover-c", Receiver: c, Checkpoint: strings.Repeat("a", 64)}}
	h.apply(pin, "")
	h.apply(pin, "")
	h.apply(drain, "recovery_dependency")
	other := pin
	other.Lifecycle = &LifecycleRequest{ID: "recover-c", Receiver: c, Checkpoint: strings.Repeat("b", 64)}
	h.apply(other, "recovery_pin_conflict")
	h.apply(TransactionRequest{Operation: ReleaseRecovery, Origin: c, Lifecycle: pin.Lifecycle}, "recovery_pin_still_required")
	newC := Origin{3, id.Epoch, "new-c"}
	h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: newC, PriorGeneration: c.Generation}, "")
	h.apply(TransactionRequest{Operation: ReleaseRecovery, Origin: newC, Lifecycle: pin.Lifecycle}, "recovery_pin_still_required")
	h.apply(TransactionRequest{Operation: PublishReadiness, Origin: newC, Ready: true, EvidenceVersion: 1}, "")
	h.apply(TransactionRequest{Operation: ReleaseRecovery, Origin: newC, Lifecycle: pin.Lifecycle}, "")
	h.apply(pin, "lifecycle_capacity_or_reuse")

	reg := TransactionRequest{Operation: RegisterTransaction,
		Key: TransactionKey{TransactionScope{"db", "principal"}, "active"}, Intent: sha256.Sum256([]byte("intent"))}
	tx := h.apply(reg, "")
	token := h.apply(TransactionRequest{Operation: RequestAdmission, Origin: a, ID: tx.ID}, "").Grant
	drain.Lifecycle.Health = proofs(b, newC)
	h.apply(drain, "")
	h.apply(TransactionRequest{Operation: MaintainDrain, Origin: b, Lifecycle: &LifecycleRequest{ID: "stop-b", Health: proofs(a, newC)}}, "maintenance_occupied")
	authorize := drain
	authorize.Operation = MaintainAuthorize
	h.apply(authorize, "operation_pending")
	h.apply(TransactionRequest{Operation: ResolveTransaction, ID: tx.ID, Origin: a, Token: token}, "")
	reg.Key.Key = "later"
	tx = h.apply(reg, "")
	h.apply(TransactionRequest{Operation: RequestAdmission, Origin: a, ID: tx.ID}, "participant_draining")
	h.apply(authorize, "")
	budget, index := h.a.transactions.historyBytes, h.a.transactions.maintenance.Index
	h.apply(authorize, "")
	if h.a.transactions.historyBytes != budget || h.a.transactions.maintenance.Index != index {
		t.Fatal("повторная авторизация расходует reserve")
	}
	snap, err := snapshotFor(id, h.a.applied, 1, h.a.records)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restore(id, snap)
	if err != nil || !reflect.DeepEqual(h.a.transactions, restored.transactions) {
		t.Fatalf("не сохранён lifecycle: %v", err)
	}
	if restored.transactions.maintenance.Phase != "STOP_ALLOWED" {
		t.Fatal(restored.transactions.maintenance)
	}
	cancel := authorize
	cancel.Operation = MaintainCancel
	h.apply(cancel, "")
	h.apply(authorize, "stale_maintenance")
	h.apply(TransactionRequest{Operation: RequestAdmission, Origin: a, ID: tx.ID}, "insufficient_watermark")
}

func TestLifecycleCompletionReserve(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DevelopmentCapacity = true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b, c := Origin{1, id.Epoch, "a"}, Origin{2, id.Epoch, "b"}, Origin{3, id.Epoch, "c"}
	for _, o := range []Origin{a, b, c} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: o}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 1}, "")
	}
	lease := &LifecycleRequest{ID: "stop-a", Health: []Readiness{
		h.a.transactions.readiness[b.Member], h.a.transactions.readiness[c.Member],
	}}
	h.apply(TransactionRequest{Operation: MaintainDrain, Origin: a, Lifecycle: lease}, "")
	pin := &LifecycleRequest{ID: "recover-c", Receiver: c, Checkpoint: strings.Repeat("a", 64)}
	h.apply(TransactionRequest{Operation: PinRecovery, Origin: b, Lifecycle: pin}, "")

	// Граница симулирует уже заполненную историю без создания лишних COMMIT.
	h.a.transactions.historyBytes = developmentHistoryBudget - (1 << 20)
	h.b.transactions.historyBytes = h.a.transactions.historyBytes
	h.apply(TransactionRequest{Operation: MaintainAuthorize, Origin: a, Lifecycle: lease}, "")
	h.apply(TransactionRequest{Operation: CancelRecovery, Origin: c, Lifecycle: pin}, "")
	h.apply(TransactionRequest{Operation: MaintainCancel, Origin: a, Lifecycle: lease}, "")
	h.apply(TransactionRequest{Operation: PinRecovery, Origin: b, Lifecycle: &LifecycleRequest{
		ID: "recover-c-next", Receiver: c, Checkpoint: pin.Checkpoint,
	}}, "lifecycle_capacity_or_reuse")
}

func TestArchiveAvailabilityProofStale(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity, id.Epoch = true, true, 10
	s := newTransactions()
	digest := strings.Repeat("a", 64)
	s.activeArchive = OutcomeArchivePublication{Manifest: OutcomeArchiveManifest{Digest: digest}, PublishedIndex: 9}
	a, b, target := Origin{1, id.Epoch, "a"}, Origin{2, id.Epoch, "b"}, Origin{3, id.Epoch, "c"}
	for _, o := range []Origin{a, b, target} {
		s.readiness[o.Member] = Readiness{Origin: o, Ready: true, EvidenceVersion: 1}
	}
	health := []Readiness{s.readiness[1], s.readiness[2]}
	for i := range health {
		health[i].ArchiveDigest = digest
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Readiness)
	}{
		{"epoch", func(p *Readiness) { p.Origin.Epoch-- }},
		{"retired", func(p *Readiness) { p.Origin.Member = 4 }},
		{"generation", func(p *Readiness) { p.Origin.Generation = "former-a" }},
		{"digest", func(p *Readiness) { p.ArchiveDigest = strings.Repeat("b", 64) }},
		{"missing", func(p *Readiness) { p.ArchiveDigest = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stale := append([]Readiness(nil), health...)
			tc.mutate(&stale[0])
			_, code, changed := s.lifecycle(id, 20, TransactionRequest{Operation: AuthorizeReplacement, Origin: a,
				Lifecycle: &LifecycleRequest{ID: "archive-proof", ReplacementTarget: target, NewMember: 5, Health: stale}})
			if code != "insufficient_healthy_participants" || changed || s.maintenance != nil {
				t.Fatal("принят устаревший proof", code)
			}
		})
	}
	_, code, changed := s.lifecycle(id, 20, TransactionRequest{Operation: AuthorizeReplacement, Origin: a,
		Lifecycle: &LifecycleRequest{ID: "archive-proof", ReplacementTarget: target, NewMember: 5, Health: health}})
	if code != "" || !changed {
		t.Fatal("действительный proof отклонён", code)
	}
	q := ReplacementRequest{ID: "archive-proof", Expected: target, NewMember: 5, Phase: RemoveVoter, Authorization: 20}
	copy(q.Health[:], health)
	if !removalPrerequisites(id, s, q) {
		t.Fatal("действительный removal отклонён")
	}
	s.activeArchive.Manifest.Digest = strings.Repeat("c", 64)
	if removalPrerequisites(id, s, q) {
		t.Fatal("принят proof до смены archive dependency")
	}

	// Повтор proof после смены membership проверяется при том же digest.
	id.Epoch++
	id.Voters[0] = 4
	s.activeArchive.Manifest.Digest = digest
	for _, o := range []Origin{{4, id.Epoch, "new-a"}, {b.Member, id.Epoch, b.Generation}, {target.Member, id.Epoch, target.Generation}} {
		s.readiness[o.Member] = Readiness{Origin: o, Ready: true, EvidenceVersion: 1}
	}
	target = s.readiness[target.Member].Origin
	if s.eligibleSurvivors(id, target, health) {
		t.Fatal("принят прежний proof после смены membership")
	}
	updated := []Readiness{s.readiness[4], s.readiness[b.Member]}
	for i := range updated {
		updated[i].ArchiveDigest = digest
	}
	if !s.eligibleSurvivors(id, target, updated) {
		t.Fatal("актуальный proof после смены membership отклонён")
	}
}
