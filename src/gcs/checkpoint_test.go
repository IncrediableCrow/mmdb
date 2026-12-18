package gcs

import (
	"fmt"
	"testing"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

func TestCheckpointCertificationAndAvailability(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 11, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	s := newTransactions()
	s.floor = 7
	first := Origin{Member: 1, Epoch: 11, Generation: "pg-1"}
	second := Origin{Member: 2, Epoch: 11, Generation: "pg-2"}
	for _, o := range []Origin{first, second} {
		s.readiness[o.Member] = Readiness{Origin: o, Watermark: s.floor, Ready: true, EvidenceVersion: 1}
	}
	m := CheckpointManifest{Version: 2, ID: "aabb000000000000000000000000000000000000000000000000000000000000",
		Cluster: id.Cluster, Database: "probe", Schema: CheckpointSchema, Epoch: id.Epoch, Position: s.floor, TailStart: s.floor + 1,
		Size: 200, SchemaDigest: CheckpointSchemaDigest(), Logical: [32]byte{9}, Metadata: [32]byte{7}}
	apply := func(index uint64, operation TransactionOperation, o Origin, manifest *CheckpointManifest, want string) {
		t.Helper()
		_, got, _ := s.checkpointTransition(id, index, TransactionRequest{Operation: operation, Origin: o, Checkpoint: manifest})
		if got != want {
			t.Fatalf("index=%d получено %q требуется %q", index, got, want)
		}
	}
	apply(12, AttestCheckpoint, first, &m, "")
	apply(13, AttestCheckpoint, first, &m, "duplicate_checkpoint_attester")
	divergent := m
	divergent.Logical[0]++
	apply(14, AttestCheckpoint, second, &divergent, "checkpoint_manifest_conflict")
	invalid := second
	invalid.Generation = "retired"
	apply(15, AttestCheckpoint, invalid, &m, "checkpoint_position_or_origin")
	s.readiness[2] = Readiness{Origin: second, Ready: false, Watermark: s.floor, EvidenceVersion: 2}
	apply(16, AttestCheckpoint, second, &m, "checkpoint_position_or_origin")
	s.readiness[2] = Readiness{Origin: second, Ready: true, Watermark: s.floor, EvidenceVersion: 3}
	s.floor++
	apply(17, AttestCheckpoint, second, &m, "checkpoint_position_or_origin")
	s.floor--
	apply(18, PublishCheckpointCopy, first, &m, "")
	apply(19, AttestCheckpoint, second, &m, "")
	if c := s.checkpoints[m.ID]; c.CertifiedIndex != 19 || c.AvailableIndex != 0 {
		t.Fatal(c)
	}
	apply(20, PublishCheckpointCopy, second, &m, "")
	c := s.checkpoints[m.ID]
	if c.CertifiedIndex != 19 || c.AvailableIndex != 20 || c.Attesters != [2]Origin{first, second} {
		t.Fatal(c)
	}
	third := Origin{Member: 3, Epoch: 25, Generation: "pg-3"}
	id.Epoch = 25
	id.Voters[0] = 4
	second.Epoch = 25
	s.readiness[2] = Readiness{Origin: second, Ready: true, Watermark: s.floor, EvidenceVersion: 4}
	s.readiness[3] = Readiness{Origin: third, Ready: true, Watermark: s.floor, EvidenceVersion: 1}
	apply(26, PublishCheckpointCopy, third, &m, "")
	c = s.checkpoints[m.ID]
	if c.Manifest != m || c.CertifiedIndex != 19 || c.Copies[0] != (Origin{}) || c.Copies[1].Epoch != 11 || c.Copies[2] != third {
		t.Fatal(c)
	}
}

func TestCheckpointSuffixWithMissingPrefixMaterial(t *testing.T) {
	s := newTransactions()
	s.floor, s.sequence = 2, 2
	key := TransactionKey{Scope: TransactionScope{Database: "probe"}}
	// Утеряны bytes позиции 1. Authoritative outcome и fingerprint оставлены.
	s.records["baseline"] = transactionRecord{Key: key,
		TransactionOutcome: TransactionOutcome{ID: "baseline", Decision: Commit, Sequence: 1, Released: true},
		Fingerprint:        [32]byte{5}}
	s.records["tail"] = transactionRecord{Key: key, Material: []byte("tail"),
		TransactionOutcome: TransactionOutcome{ID: "tail", Decision: Commit, Sequence: 2, Released: true}}
	const checkpoint = "certified"
	s.checkpoints[checkpoint] = CertifiedCheckpoint{Manifest: CheckpointManifest{Database: "probe", Position: 1}, CertifiedIndex: 20, AvailableIndex: 21}
	view := RecoveryView{Released: 2}
	if _, err := s.recoveryDecisions(Identity{}, view, "probe", 3, "", false); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("S1 v1 принял недоступный prefix", err)
	}
	s.pins["restore"] = RecoveryPin{Receiver: Origin{Member: 3}, Checkpoint: checkpoint, Certified: true, TailStart: 2}
	if _, err := s.recoveryDecisions(Identity{}, view, "probe", 3, "", false); foundation.Classify(err) != foundation.UnsupportedCapability {
		t.Fatal("S1 v1 получил доступ при certified pin", err)
	}
	got, err := s.recoveryDecisions(Identity{}, view, "probe", 3, checkpoint, false)
	if err != nil || got.Base != 1 || len(got.Decisions) != 1 || string(got.Decisions[0].Material) != "tail" || got.Decisions[0].Outcome.ID != "tail" {
		t.Fatal(got, err)
	}
	meta, err := s.recoveryDecisions(Identity{}, view, "probe", 3, "", true)
	if err != nil || len(meta.Decisions) != 2 || meta.Decisions[0].Fingerprint != [32]byte{5} || len(meta.Decisions[1].Material) != 0 {
		t.Fatal(meta, err)
	}
	delete(s.records, "tail")
	if _, err := s.recoveryDecisions(Identity{}, view, "probe", 3, checkpoint, false); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("пропущен обязательный suffix", err)
	}
}

func TestCheckpointCapacityReusesRetiredCertificateSlot(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 1, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	origin := Origin{Member: 1, Epoch: 1, Generation: "pg-1"}
	s := newTransactions()
	s.floor = 1
	s.readiness[1] = Readiness{Origin: origin, Ready: true, Watermark: 1}
	for i := 1; i <= 32; i++ {
		key := fmt.Sprintf("%064x", i)
		s.checkpoints[key] = CertifiedCheckpoint{Manifest: CheckpointManifest{ID: key}}
	}
	m := CheckpointManifest{Version: 2, ID: fmt.Sprintf("%064x", 33), Cluster: id.Cluster,
		Database: "probe", Schema: CheckpointSchema, Epoch: id.Epoch, Position: 1, TailStart: 2,
		Size: 200, SchemaDigest: CheckpointSchemaDigest(), Logical: [32]byte{1}, Metadata: [32]byte{2}}
	q := TransactionRequest{Operation: AttestCheckpoint, Origin: origin, Checkpoint: &m}
	if _, code, changed := s.checkpointTransition(id, 50, q); code != "checkpoint_capacity" || changed {
		t.Fatal("обойдён лимит активных certificates", code)
	}
	key := fmt.Sprintf("%064x", 1)
	old := s.checkpoints[key]
	old.RetiredIndex = 51
	s.checkpoints[key] = old
	if _, code, changed := s.checkpointTransition(id, 52, q); code != "" || !changed || len(s.checkpoints) != 33 {
		t.Fatal("retired tombstone удержал активный слот", code)
	}
	m.ID = key
	if _, code, changed := s.checkpointTransition(id, 53, q); code != "checkpoint_retired" || changed {
		t.Fatal("повторно открыт retired certificate", code)
	}
}

func TestStreamedCheckpointPinDonorChange(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 1, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	s := newTransactions()
	from, alternative, receiver := Origin{1, 1, "pg-1"}, Origin{2, 1, "pg-2"}, Origin{3, 1, "pg-3"}
	for _, o := range []Origin{from, alternative, receiver} {
		s.readiness[o.Member] = Readiness{Origin: o, Ready: true, EvidenceVersion: 1}
	}
	const checkpoint = "aabb000000000000000000000000000000000000000000000000000000000000"
	cert := CertifiedCheckpoint{Manifest: CheckpointManifest{ID: checkpoint, Version: 3, TailStart: 10},
		CertifiedIndex: 6, AvailableIndex: 7, Copies: [3]Origin{from, alternative}}
	s.checkpoints[checkpoint] = cert
	request := TransactionRequest{Operation: PinRecovery, Origin: from,
		Lifecycle: &LifecycleRequest{ID: "recover", Receiver: receiver, Checkpoint: checkpoint, Certified: true}}
	apply := func(index uint64, reason string, changed bool) {
		t.Helper()
		_, got, effect := s.lifecycle(id, index, request)
		if got != reason || effect != changed {
			t.Fatalf("index=%d отказ %q effect %v", index, got, effect)
		}
	}
	apply(8, "", true)
	pin := s.pins["recover"]
	request.Origin = alternative
	legacy := cert
	legacy.Manifest.Version = 2
	s.checkpoints[checkpoint] = legacy
	apply(9, "recovery_pin_conflict", false)
	s.checkpoints[checkpoint] = cert
	apply(10, "", true)
	pin.Donor = alternative
	if s.pins["recover"] != pin {
		t.Fatal("смена holder изменила границу pin")
	}
	competing := cert
	competing.Copies[0] = Origin{}
	s.checkpoints[checkpoint] = competing
	request.Origin = from
	apply(11, "recovery_pin_conflict", false)
}

func TestStreamedCheckpointRejectsMissingIntermediateSuffix(t *testing.T) {
	s := newTransactions()
	s.floor, s.sequence = 4, 4
	s.activeArchive.Manifest = OutcomeArchiveManifest{Through: 2, Transactions: 2}
	const id = "streamed"
	s.checkpoints[id] = CertifiedCheckpoint{Manifest: CheckpointManifest{Version: 3, Database: "probe", Position: 2}, AvailableIndex: 9}
	key := TransactionKey{Scope: TransactionScope{Database: "probe"}}
	for _, name := range []protocol.TransactionID{"middle", "last"} {
		sequence := uint64(3 + len(s.records))
		s.records[name] = transactionRecord{Key: key, Material: []byte("binding"),
			TransactionOutcome: TransactionOutcome{ID: name, Decision: Commit, Sequence: sequence, Released: true}}
	}
	view, err := s.recoveryCursor(Identity{}, RecoveryView{Released: 4}, "probe", 3, id, false)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var applied []uint64
	if err := view.ValidateDecisions(ctx, 3, 4, func(d RecoveryDecision) error {
		applied = append(applied, d.Outcome.Sequence)
		return nil
	}); err != nil || len(applied) != 2 || applied[0] != 3 || applied[1] != 4 {
		t.Fatal(applied, err)
	}
	original := view.cursor.active[3]
	missingMaterial := original
	missingMaterial.Material = nil
	view.cursor.active[3] = missingMaterial
	if err := view.ValidateDecisions(ctx, 3, 4, func(RecoveryDecision) error { return nil }); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("принят suffix без обязательного MWS", err)
	}
	delete(view.cursor.active, 3)
	if err := view.ValidateDecisions(ctx, 3, 4, func(RecoveryDecision) error { return nil }); foundation.Classify(err) != foundation.IntegrityViolation {
		t.Fatal("максимальный watermark скрыл промежуточный разрыв", err)
	}
}

func TestRetentionAttestationReusesExpiredCheckpointSlots(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 11, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	s := newTransactions()
	s.floor = 80
	s.activeArchive.Manifest.Version = 2
	origin := Origin{Member: 1, Epoch: id.Epoch, Generation: "pg-1"}
	s.readiness[1] = Readiness{Origin: origin, Watermark: s.floor, Ready: true, EvidenceVersion: 1}
	makeManifest := func(row int, position uint64) CheckpointManifest {
		return CheckpointManifest{Version: 3, ID: fmt.Sprintf("%064x", row), Position: position, TailStart: position + 1,
			Cluster: id.Cluster, Database: "probe", Schema: CheckpointSchema, Epoch: id.Epoch, Size: 1,
			SchemaDigest: CheckpointSchemaDigest(), Logical: [32]byte{9}, Metadata: [32]byte{7}}
	}
	for i := 1; i <= 31; i++ {
		m := makeManifest(i, uint64(i))
		s.checkpoints[m.ID] = CertifiedCheckpoint{Manifest: m, Attesters: [2]Origin{origin}}
	}
	old := makeManifest(32, 32)
	s.checkpoints[old.ID] = CertifiedCheckpoint{Manifest: old, CertifiedIndex: 33, AvailableIndex: 34}
	next := makeManifest(33, s.floor)
	request := TransactionRequest{Operation: AttestCheckpoint, Origin: origin, Checkpoint: &next}
	if _, code, _ := s.checkpointTransition(id, 90, request); code != "checkpoint_capacity" {
		t.Fatalf("legacy attestation изменила прежний контракт: %s", code)
	}
	request.Operation = AttestRetentionCheckpoint
	if _, code, changed := s.checkpointTransition(id, 91, request); code != "" || !changed {
		t.Fatalf("новый capture не переиспользовал слоты: %s", code)
	}
	if len(s.checkpoints) != 2 || s.checkpoints[old.ID].AvailableIndex != 34 {
		t.Fatalf("неверная область освобождения checkpoint candidates: %v", s.checkpoints)
	}
	stale := makeManifest(1, 1)
	request.Checkpoint = &stale
	if _, code, _ := s.checkpointTransition(id, 92, request); code != "checkpoint_position_or_origin" {
		t.Fatalf("принята поздняя аттестация закрытой позиции: %s", code)
	}
}
