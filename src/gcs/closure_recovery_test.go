package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"testing"

	"mmdb/protocol"
)

func TestManagedRestartCloseGuard(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	s := newTransactions()
	s.atomicRetries = make(map[protocol.MemberID]atomicRetrySlot)
	s.executionPermissions = make(map[protocol.MemberID][executionDomains]executionSlot)
	a, b, c := Origin{1, id.Epoch, "a"}, Origin{2, id.Epoch, "b"}, Origin{3, id.Epoch, "c"}
	for _, o := range []Origin{a, b, c} {
		s.readiness[o.Member] = Readiness{Origin: o, Ready: true, Watermark: 1}
	}
	s.floor, s.sequence = 1, 1
	auth := StopAuthority{Incarnation: "runtime", Runtime: 10, Postmaster: 946684800000100}
	s.atomicRetries[a.Member] = atomicRetrySlot{Owner: a, Runtime: 10, RuntimeIntent: sha256.Sum256([]byte("mmdb-runtime-incarnation-v1\x00runtime"))}
	token := ExecutionToken{Owner: a, Runtime: 10, Domain: 1, Allocation: 11, Intent: [32]byte{1}}
	s.executionPermissions[a.Member] = [executionDomains]executionSlot{{Owner: a, Runtime: 10, Number: 11, Intent: token.Intent, Granted: 12, Postmaster: 100}}
	health := []Readiness{s.readiness[b.Member], s.readiness[c.Member]}
	s.records["commit"] = transactionRecord{TransactionOutcome: TransactionOutcome{ID: "commit", Decision: Commit, Released: true, Sequence: 1, DecisionIndex: 13, SplitFloor: SplitFloorBinding{Execution: token}}}
	check := func(want string, allocations [2]uint64) {
		t.Helper()
		if got := s.restartClosePrerequisites(id, a, auth, health, allocations); got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
	check("", [2]uint64{11})
	for _, stale := range []Origin{{Member: a.Member, Epoch: a.Epoch, Generation: "old"}, {Member: a.Member, Epoch: a.Epoch + 1, Generation: a.Generation}} {
		if got := s.restartClosePrerequisites(id, stale, auth, health, [2]uint64{11}); got != "stale_stop_authority" {
			t.Fatalf("устаревшая generation/epoch получила право recovery: %q", got)
		}
	}
	check("restart_close_evidence_insufficient", [2]uint64{12})
	if s.quiescent() {
		t.Fatal("обычный prepare-stop не должен пропускать открытый домен")
	}
	s.active = "commit"
	check("operation_pending", [2]uint64{11})
	s.active = ""
	auth.Postmaster++
	check("restart_close_evidence_insufficient", [2]uint64{11})
	auth.Postmaster--
	q := TransactionRequest{Operation: MaintainRestartClose, Origin: a, Lifecycle: &LifecycleRequest{ID: "restart-close-test", Stop: auth, Health: health, RecoveryAllocations: [2]uint64{11}}}
	if _, reject, _ := s.lifecycle(id, 20, q); reject != "" {
		t.Fatal(reject)
	}
	if s.maintenance == nil || !s.maintenance.RestartClose || s.maintenance.Phase != "STOP_EXECUTING" || !s.draining(a.Member) || s.executionMaintenance() {
		t.Fatal("неверное recovery окно")
	}
	if !s.memberExecutionBusy(a.Member) {
		t.Fatal("authorization не является closure")
	}
	check("maintenance_occupied", [2]uint64{11})
	// Snapshot сохраняет exceptional lease и точные открытые domains.
	body, err := json.Marshal(captureSnapshotTransactions(s))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot snapshotTransactions
	if err := json.Unmarshal(body, &snapshot); err != nil {
		t.Fatal(err)
	}
	restored := snapshot.restore(s.archive)
	if restored.maintenance == nil || *restored.maintenance != *s.maintenance || !restored.memberExecutionBusy(a.Member) {
		t.Fatal("snapshot потерял exceptional reservation или allocation")
	}
	competing := TransactionRequest{Operation: MaintainRestartClose, Origin: b, Lifecycle: &LifecycleRequest{ID: "restart-close-other", Stop: auth, RecoveryAllocations: [2]uint64{11}}}
	if _, reject, _ := restored.lifecycle(id, 21, competing); reject != "maintenance_occupied" {
		t.Fatalf("конкурирующий recovery после restore: %q", reject)
	}
	other := TransactionRequest{Operation: MaintainDrain, Origin: b, Lifecycle: &LifecycleRequest{ID: "stop-other", Stop: auth}}
	if _, reject, _ := s.lifecycle(id, 21, other); reject != "maintenance_occupied" {
		t.Fatalf("конкурирующая остановка: %q", reject)
	}
	q.Operation = MaintainCancel
	if _, reject, _ := s.lifecycle(id, 22, q); reject != "stop_already_executing" {
		t.Fatalf("отмена исполняемого recovery: %q", reject)
	}
	q.Operation = MaintainComplete
	if _, reject, _ := s.lifecycle(id, 23, q); reject != "stale_stop_authority" {
		t.Fatalf("closure со старой authority: %q", reject)
	}
	next := StopAuthority{Incarnation: "next-runtime", Runtime: 24, Postmaster: auth.Postmaster + 1}
	s.atomicRetries[a.Member] = atomicRetrySlot{Owner: a, Runtime: next.Runtime, RuntimeIntent: sha256.Sum256([]byte("mmdb-runtime-incarnation-v1\x00next-runtime"))}
	q.Lifecycle.Stop = next
	if _, reject, _ := s.lifecycle(id, 25, q); reject != "operation_pending" {
		t.Fatalf("освобождение lease до exact closure: %q", reject)
	}
	slots := s.executionPermissions[a.Member]
	slots[0].Closed = 26
	s.executionPermissions[a.Member] = slots
	if _, reject, _ := s.lifecycle(id, 27, q); reject != "" || s.maintenance != nil {
		t.Fatalf("завершение после closure: %q", reject)
	}
}
