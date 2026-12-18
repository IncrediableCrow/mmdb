package gcs

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"

	"mmdb/protocol"
)

func TestRetentionAssessment(t *testing.T) {
	id := Identity{Cluster: "c", Epoch: 7, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true}
	s := newTransactions()
	s.floor, s.sequence = 4, 4
	for _, member := range id.Voters {
		s.readiness[member] = Readiness{Origin: Origin{Member: member, Epoch: 7, Generation: "pg"}, Ready: true, Watermark: 4}
	}
	for i, tx := range []protocol.TransactionID{"first", "second", "third", "fourth"} {
		body := []byte(tx)
		s.records[tx] = transactionRecord{TransactionOutcome: TransactionOutcome{ID: tx, Sequence: uint64(i + 1), Released: true, Decision: Commit},
			Key: TransactionKey{Scope: TransactionScope{Database: "db"}}, Material: body, Fingerprint: sha256.Sum256(body)}
	}
	cert := CertifiedCheckpoint{Manifest: CheckpointManifest{ID: "cp", Position: 2, TailStart: 3, Database: "db"},
		CertifiedIndex: 9, AvailableIndex: 10, Copies: [3]Origin{s.readiness[1].Origin, s.readiness[2].Origin}}
	s.checkpoints["cp"] = cert
	for _, member := range id.Voters {
		s.baselines[member] = retentionBaseline{s.readiness[member].Origin, "cp", 2}
	}
	check := func(want ...string) {
		t.Helper()
		a := s.assessRetention(id, 12, 42)
		if a.Index != 12 || a.RetainedCommandRecords != 42 || len(a.Candidates) != 1 || !slices.Equal(a.Candidates[0].Blocking, want) {
			t.Fatalf("assessment = %+v, blockers = %v", a, want)
		}
	}
	check()
	s.pins["older"] = RecoveryPin{Certified: true, TailStart: 2}
	check("recovery_pin")
	delete(s.pins, "older")
	s.pins["current"] = RecoveryPin{Certified: true, TailStart: 3}
	check()
	delete(s.records, "third")
	check("suffix_unavailable")
	s.active = "pending"
	old := s.readiness[2]
	current := old
	current.Origin.Generation = "new"
	s.readiness[2] = current
	check("retention_baseline_missing", "checkpoint_copies", "active_transaction", "suffix_unavailable")
}

func TestAgreedRetirementPrerequisites(t *testing.T) {
	id := Identity{Cluster: "c", Epoch: 7, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	state := newTransactions()
	state.floor, state.sequence = 3, 3
	for _, member := range id.Voters {
		origin := Origin{Member: member, Epoch: 7, Generation: "pg"}
		state.readiness[member] = Readiness{Origin: origin, Ready: true, Watermark: 3}
		if member < 3 {
			state.baselines[member] = retentionBaseline{origin, "cp", 2}
		}
	}
	third := state.readiness[3]
	third.Watermark = 1
	state.readiness[3] = third
	for i, tx := range []protocol.TransactionID{"first", "second", "third"} {
		material := []byte(tx)
		state.records[tx] = transactionRecord{TransactionOutcome: TransactionOutcome{ID: tx, Sequence: uint64(i + 1), Released: true, Decision: Commit},
			Key: TransactionKey{Scope: TransactionScope{Database: "db"}}, Material: material, MaterialSize: len(material), Fingerprint: sha256.Sum256(material)}
	}
	state.checkpoints["cp"] = CertifiedCheckpoint{Manifest: CheckpointManifest{ID: "cp", Database: "db", Position: 2, TailStart: 3},
		CertifiedIndex: 10, AvailableIndex: 11, Copies: [3]Origin{state.readiness[1].Origin, state.readiness[2].Origin}}
	request := TransactionRequest{Operation: RetireMWS, Origin: state.readiness[1].Origin, Lifecycle: &LifecycleRequest{ID: "retire", Database: "db", Checkpoint: "cp", Through: 2}}
	for _, item := range []struct {
		label, want string
		mutate      func(*transactionState)
	}{
		{"uncertified", "retention_checkpoint", func(s *transactionState) { c := s.checkpoints["cp"]; c.CertifiedIndex = 0; s.checkpoints["cp"] = c }},
		{"missing-baseline", "retention_baseline_missing", func(s *transactionState) { delete(s.baselines, 2) }},
		{"one-copy", "retention_copies", func(s *transactionState) { c := s.checkpoints["cp"]; c.Copies[1] = Origin{}; s.checkpoints["cp"] = c }},
		{"completion-reserve", "retention_capacity", func(s *transactionState) { s.historyBytes = developmentHistoryBudget - (1 << 20) }},
		{"pending", "retention_conflict", func(s *transactionState) { s.active = "pending" }},
		{"maintenance", "retention_conflict", func(s *transactionState) { s.maintenance = &MaintenanceLease{ID: "other"} }},
		{"missing-suffix", "retention_suffix", func(s *transactionState) { delete(s.records, "third") }},
		{"protected-pin", "retention_pin", func(s *transactionState) { s.pins["protected"] = RecoveryPin{Certified: true, TailStart: 2} }},
	} {
		t.Run(item.label, func(t *testing.T) {
			copy := state.clone()
			item.mutate(copy)
			if _, reason, changed := copy.retentionTransition(id, 12, request, false); reason != item.want || changed ||
				copy.materialFloor != 0 || len(copy.records["first"].Material) == 0 {
				t.Fatalf("retirement прошёл недопустимый срез: %q, changed=%t", reason, changed)
			}
		})
	}
	oldID := strings.Repeat("a", 64)
	before := state.clone()
	old := before.checkpoints["cp"]
	old.Manifest.ID, old.Manifest.Position, old.Manifest.TailStart = oldID, 1, 2
	before.checkpoints[oldID] = old
	pinRequest := TransactionRequest{Operation: PinRecovery, Origin: request.Origin,
		Lifecycle: &LifecycleRequest{ID: "old-pin", Checkpoint: oldID, Receiver: third.Origin, Certified: true}}
	if _, reason, changed := before.lifecycle(id, 12, pinRequest); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	if _, reason, changed := before.retentionTransition(id, 13, request, false); reason != "retention_pin" || changed {
		t.Fatal(reason, changed)
	}
	release := pinRequest
	release.Operation, release.Origin = CancelRecovery, third.Origin
	if _, reason, changed := before.lifecycle(id, 14, release); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	if _, reason, changed := before.retentionTransition(id, 15, request, false); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	pinRequest.Lifecycle.ID = "old-pin-again"
	if _, reason, changed := before.lifecycle(id, 16, pinRequest); reason != "required_recovery_material" || changed {
		t.Fatal(reason, changed)
	}
	state.pins["compatible"] = RecoveryPin{Certified: true, TailStart: 3}
	if _, reason, changed := state.retentionTransition(id, 12, request, false); reason != "" || !changed {
		t.Fatal(reason, changed)
	}
	if state.retirement.Through != 2 || state.retirement.MWSBytes != 11 || len(state.records["first"].Material) != 0 ||
		state.records["first"].Decision != Commit || string(state.records["third"].Material) != "third" ||
		state.delivery[3].Through != 2 || state.readiness[3].Ready {
		t.Fatal("нарушена граница retirement")
	}
	if _, reason, changed := state.retentionTransition(id, 13, request, false); reason != "retention_conflict" || changed {
		t.Fatal("принята немонотонная граница", reason)
	}
}
