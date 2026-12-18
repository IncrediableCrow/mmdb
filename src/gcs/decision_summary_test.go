package gcs

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"mmdb/src/foundation"
)

func TestDecisionSummarySnapshot(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	m := newMachine(id)
	apply := func(req TransactionRequest) record {
		t.Helper()
		value, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		index := m.applied + 1
		c := command(fmt.Sprintf("test-%d", index), string(value))
		c.Type = transactionCommand
		if req.Origin.Member != 0 {
			c.Envelope.Member = req.Origin.Member
		}
		body, err := encode(m.membership.identity(id), c)
		if err != nil {
			t.Fatal(err)
		}
		r, err := m.apply(entry(index, body))
		if err != nil || r == nil || r.transient || r.result.Rejection != "" {
			t.Fatalf("%s: %+v %v", req.Operation, r, err)
		}
		return *r
	}
	a, b := Origin{1, id.Epoch, "pg-a"}, Origin{2, id.Epoch, "pg-b"}
	for _, o := range []Origin{a, b} {
		apply(TransactionRequest{Operation: RegisterGeneration, Origin: o})
		apply(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 1})
	}
	register := func(key string) TransactionOutcome {
		result := apply(TransactionRequest{Operation: RegisterTransaction,
			Key: TransactionKey{TransactionScope{"db", "role"}, key}, Intent: sha256.Sum256([]byte(key))})
		return *apply(TransactionRequest{Operation: RequestAdmission, ID: result.result.Transaction.ID, Origin: a}).result.Transaction
	}
	first := register("external-key")
	payload := bytes.Repeat([]byte{9}, 1024)
	decide := TransactionRequest{Operation: ChooseDecision, ID: first.ID, Origin: a, Token: first.Grant,
		Decision: Commit, Material: payload, Fingerprint: sha256.Sum256(payload), FullTransactionID: 42}
	chosen := apply(decide)
	for _, o := range []Origin{a, b} {
		apply(TransactionRequest{Operation: PublishApplyReceipt, ID: first.ID, Origin: o, Token: first.Grant,
			Receipt: ApplyReceipt{ID: o.Generation, Origin: o, DecisionIndex: chosen.result.Index,
				Sequence: 1, Watermark: 1, Fingerprint: decide.Fingerprint}})
	}
	released := apply(TransactionRequest{Operation: ReleaseAdmission, ID: first.ID, Token: first.Grant, Origin: a})
	for _, o := range []Origin{a, b} {
		apply(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 2, Watermark: 1})
	}
	manifest := CheckpointManifest{Version: 2, ID: strings.Repeat("a", 64),
		Database: "db", Schema: CheckpointSchema, Cluster: id.Cluster, Epoch: id.Epoch, Position: 1, TailStart: 2,
		SchemaDigest: CheckpointSchemaDigest(), Size: 128, Logical: [32]byte{1}, Metadata: [32]byte{2}}
	for _, o := range []Origin{a, b} {
		apply(TransactionRequest{Operation: AttestCheckpoint, Origin: o, Checkpoint: &manifest})
		apply(TransactionRequest{Operation: PublishCheckpointCopy, Origin: o, Checkpoint: &manifest})
	}
	t.Run("archive-projection", func(t *testing.T) {
		original := m
		defer func() { m = original }()
		snapshot, err := snapshotFor(id, m.applied, 1, m.records)
		if err != nil {
			t.Fatal(err)
		}
		m, err = restore(id, snapshot)
		if err != nil {
			t.Fatal(err)
		}
		c := Origin{3, id.Epoch, "pg-c"}
		apply(TransactionRequest{Operation: RegisterGeneration, Origin: c})
		for _, o := range []Origin{a, b} {
			apply(TransactionRequest{Operation: PublishRetentionBaseline, Origin: o,
				Lifecycle: &LifecycleRequest{ID: "baseline", Database: "db", Checkpoint: manifest.ID, Through: 1}})
		}
		apply(TransactionRequest{Operation: RetireMWS, Origin: a,
			Lifecycle: &LifecycleRequest{ID: "cut", Database: "db", Checkpoint: manifest.ID, Through: 1}})
		cut := m.transactions.retirement
		archive, material, err := captureOutcomeArchive(id, m.transactions, m.records, cut)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range []Origin{a, b} {
			apply(TransactionRequest{Operation: AcknowledgeOutcomeArchive, Origin: o,
				Lifecycle: &LifecycleRequest{ID: "archive", Checkpoint: archive.Digest, Through: cut.Index}})
		}
		full, err := snapshotFor(id, m.applied, 1, m.records)
		if err != nil {
			t.Fatal(err)
		}
		projected, err := projectArchiveSnapshot(id, full, material)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("snapshot v4=%d v5=%d archive=%d", len(full.GetData()), len(projected.GetData()), len(material))
		projectedState, err := decodeArchiveSnapshot(projected, archiveSnapshotVersion)
		if err != nil || len(projectedState.Records) != len(m.records)-archive.Commands {
			t.Fatal("snapshot сохранил архивные команды", err)
		}
		ac, err := validateArchiveSnapshot(id, projected, material)
		if err != nil || ac.transactions.archive != m.transactions.archive {
			t.Fatal("не восстановлен archive commitment", err)
		}
		if _, err := validateArchiveSnapshot(id, projected, nil); foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal("принята отсутствующая зависимость", err)
		}
		if err := ValidateSnapshot(id, projected); foundation.Classify(err) != foundation.IncompatibleVersion {
			t.Fatal("v5 принят обычным путём публикации")
		}
		loads := 0
		load := func(p OutcomeArchivePublication) ([]byte, error) {
			loads++
			if p != m.transactions.archive {
				t.Fatal("loader получил другую публикацию")
			}
			return material, nil
		}
		if err := ValidateSnapshotWithArchive(id, projected, load); err != nil || loads != 1 {
			t.Fatal("validated loader не восстановил v5", err)
		}
		wrong := projectedState
		wrong.Index++
		incompatible, err := encodeArchiveSnapshot(wrong, projected.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateSnapshotWithArchive(id, incompatible, load); err == nil || loads != 1 {
			t.Fatal("archive запрошен до проверки snapshot binding", err)
		}
		corrupt := bytes.Clone(material)
		corrupt[len(corrupt)/2] ^= 0x80
		if _, err := validateArchiveSnapshot(id, projected, corrupt); err == nil {
			t.Fatal("приняты повреждённые bytes")
		}
		duplicate := projectedState
		segment, _, err := decodeOutcomeArchive(material)
		if err != nil {
			t.Fatal(err)
		}
		duplicate.Records = append(slices.Clone(duplicate.Records), segment.Commands[0])
		sortSnapshotCommands(duplicate.Records)
		duplicated, err := encodeArchiveSnapshot(duplicate, projected.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateArchiveSnapshot(id, duplicated, material); err == nil {
			t.Fatal("одна команда принята одновременно в active snapshot и archive")
		}
		projectedState.Archive.Copies[1] = Origin{}
		forged, err := encodeArchiveSnapshot(projectedState, projected.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateArchiveSnapshot(id, forged, material); err == nil {
			t.Fatal("приняты изменённые durable copy proofs")
		}
		dir := t.TempDir()
		index, err := BuildOutcomeArchiveDisk(dir, material, archive)
		if err != nil {
			t.Fatal(err)
		}
		indexInfo, err := os.Stat(index.disk.path)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("archive index=%d bytes", indexInfo.Size())
		originalRecord, found, err := index.resolveCommand(chosen.command.ID)
		if err != nil || !found {
			t.Fatal("нет original command result", err)
		}
		delete(ac.records, chosen.command.ID)
		delete(ac.transactions.records, first.ID)
		ac.transactions.projectedArchive = index
		originalBytes, err := encode(id, chosen.command)
		if err != nil {
			t.Fatal(err)
		}
		next := ac.applied + 1
		result, err := ac.apply(entry(next, originalBytes))
		if err != nil || result == nil || result.result.Index != originalRecord.result.Index || !result.transient ||
			ac.applied != next || ac.transactions.sequence != 1 {
			t.Fatal("archive dedup изменил исход или последовательность", err)
		}
		if err := os.WriteFile(index.disk.path, []byte("неполный индекс"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ac.apply(entry(next+1, originalBytes)); err == nil || ac.applied != next {
			t.Fatal("apply прошёл через повреждённую archive dependency", err)
		}
		rebuilt, err := BuildOutcomeArchiveDisk(dir, material, archive)
		if err != nil {
			t.Fatal(err)
		}
		binding, found, err := rebuilt.resolveSequence(1)
		if err != nil || !found || binding.ID != first.ID || binding.FullTransactionID != 42 ||
			binding.Fingerprint != decide.Fingerprint {
			t.Fatal("rebuild изменил исходную привязку", err)
		}

	})
	apply(TransactionRequest{Operation: PinRecovery, Origin: a,
		Lifecycle: &LifecycleRequest{ID: "suffix-pin", Checkpoint: manifest.ID, Receiver: b, Certified: true}})
	second := register("rollback")
	apply(TransactionRequest{Operation: ChooseDecision, ID: second.ID, Origin: a, Token: second.Grant, Decision: Abort, Reason: "ROLLBACK"})
	apply(TransactionRequest{Operation: ReleaseAdmission, ID: second.ID, Token: second.Grant, Origin: a})
	for _, o := range []Origin{a, b} {
		apply(TransactionRequest{Operation: PublishReadiness, Origin: o, Ready: true, EvidenceVersion: 3, Watermark: 2})
	}
	third := register("revoke")
	apply(TransactionRequest{Operation: ResolveTransaction, ID: third.ID, Origin: b, Token: third.Grant})
	last := register("pending")
	pending := decide
	pending.ID, pending.Token = last.ID, last.Grant
	pendingRecord := apply(pending)
	v3, err := snapshotFor(id, m.applied, 1, m.records)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restore(id, v3); err != nil {
		t.Fatal(err)
	}
	strip := func(r record, q TransactionRequest, size int, checkpoint string) record {
		t.Helper()
		r.summary = &decisionSummary{Checkpoint: checkpoint, Size: size}
		q.Material = nil
		raw, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		r.command.Value = string(raw)
		return r
	}
	historical := strip(chosen, decide, len(payload), manifest.ID)
	m.records[chosen.command.ID] = historical
	v4, err := snapshotFor(id, m.applied, 1, m.records)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restore(id, v4)
	if err != nil {
		t.Fatal(err)
	}
	if restored.transactions.historyBytes != m.transactions.historyBytes || len(restored.records) != len(m.records) ||
		len(restored.transactions.records[first.ID].Material) != 0 ||
		!bytes.Equal(restored.transactions.records[last.ID].Material, payload) ||
		restored.transactions.active != last.ID || restored.transactions.floor != 2 ||
		restored.transactions.pins["suffix-pin"] != m.transactions.pins["suffix-pin"] ||
		restored.transactions.records[second.ID].Reason != "ROLLBACK" || restored.transactions.records[third.ID].Reason != "REVOKED" ||
		restored.transactions.records[first.ID].TransactionOutcome != m.transactions.records[first.ID].TransactionOutcome {
		t.Fatal("snapshot изменил исходы, pending material или историческую ёмкость")
	}
	if !restored.records[chosen.command.ID].matches(chosen.command) {
		t.Fatal("точный повтор COMMIT после restoration отклонён")
	}
	conflict := decide
	conflict.Material = bytes.Repeat([]byte{8}, len(payload))
	badBody, err := json.Marshal(conflict)
	if err != nil {
		t.Fatal(err)
	}
	badCommand := chosen.command
	badCommand.Value = string(badBody)
	if historical.matches(badCommand) {
		t.Fatal("дедупликация приняла другой материал")
	}
	if _, err := restored.transactions.recoveryDecisions(id, RecoveryView{}, "db", 1, "", false); err == nil {
		t.Fatal("recovery от genesis выдал исключённый материал")
	}
	view, err := restored.transactions.recoveryDecisions(id, RecoveryView{}, "db", 1, manifest.ID, false)
	if err != nil || len(view.BaselineHistory) != 1 || len(view.BaselineHistory[0].Material) != 0 ||
		view.BaselineHistory[0].Outcome.ID != first.ID || len(view.Decisions) != 2 || !bytes.Equal(view.Decisions[1].Material, payload) {
		t.Fatal("неверный certified recovery view", err)
	}
	t.Logf("snapshot v3=%d v4=%d command records=%d registrations=%d logical retained bytes=%d",
		len(v3.GetData()), len(v4.GetData()), len(m.records), len(m.transactions.records), restored.transactions.historyBytes)
	for _, candidate := range []struct {
		name string
		run  func() error
	}{
		{"v3", func() error { return ValidateSnapshot(id, v3) }},
		{"v4", func() error { return ValidateSnapshot(id, v4) }},
	} {
		started := time.Now()
		for range 20 {
			if err := candidate.run(); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("%s validation/restoration: %s на вызов за 20 повторов", candidate.name, time.Since(started)/20)
	}
	for _, tc := range []struct {
		name string
		bad  record
	}{
		{"wrong-checkpoint", strip(chosen, decide, len(payload), strings.Repeat("b", 64))},
		{"bad-fingerprint", func() record {
			q := decide
			q.Fingerprint[0]++
			return strip(chosen, q, len(payload), manifest.ID)
		}()},
		{"wrong-global-binding", func() record {
			q := decide
			q.ID = last.ID
			return strip(chosen, q, len(payload), manifest.ID)
		}()},
		{"wrong-terminal-outcome", func() record {
			r := released
			out := *r.result.Transaction
			out.Decision = Abort
			r.result.Transaction = &out
			return r
		}()},
		{"wrong-release-position", func() record {
			r := released
			out := *r.result.Transaction
			out.Sequence++
			r.result.Transaction = &out
			return r
		}()},
		{"pending-summary", strip(pendingRecord, pending, len(payload), manifest.ID)},
		{"missing-required-material", func() record {
			r := strip(pendingRecord, pending, len(payload), manifest.ID)
			r.summary = nil
			return r
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := m.records[tc.bad.command.ID]
			m.records[tc.bad.command.ID] = tc.bad
			defer func() { m.records[tc.bad.command.ID] = old }()
			snapshot, err := snapshotFor(id, m.applied, 1, m.records)
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidateSnapshot(id, snapshot); err == nil {
				t.Fatal("snapshot с пересчитанным checksum прошёл semantic validation")
			}
		})
	}
}
