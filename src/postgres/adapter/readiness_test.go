package adapter

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestAdvanceReadinessRequiresExactPredecessor(t *testing.T) {
	dir := t.TempDir()
	old := ReadinessEvidence{Generation: "pg-test", Recovery: 3, Watermark: 7, Epoch: 5, Member: 2, PostmasterStart: 10}
	if err := PublishReadiness(dir, old); err != nil {
		t.Fatal(err)
	}
	guard, err := os.Open(filepath.Join(dir, "mmdb-readiness"))
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	if err := syscall.Flock(int(guard.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := AdvanceReadiness(dir, old, 8); err == nil {
		t.Fatal("переписан guard под shared lock читателя")
	}
	if err := syscall.Flock(int(guard.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := AdvanceReadiness(dir, old, 8); err != nil {
			t.Fatal(err)
		}
	}
	stale := old
	stale.Recovery--
	if err := AdvanceReadiness(dir, stale, 8); err == nil {
		t.Fatal("принят старый P8 guard")
	}
	stale = old
	stale.Generation = "pg-other"
	if err := AdvanceReadiness(dir, stale, 8); err == nil {
		t.Fatal("принято другое поколение PGDATA")
	}
	stale = old
	stale.Epoch--
	if err := AdvanceReadiness(dir, stale, 8); err == nil {
		t.Fatal("принята устаревшая membership epoch")
	}
	stale = old
	stale.PostmasterStart--
	if err := AdvanceReadiness(dir, stale, 8); err == nil {
		t.Fatal("принято доказательство старого postmaster")
	}
	if err := AdvanceReadiness(dir, old, 9); err == nil {
		t.Fatal("допущен разрыв последовательности")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "mmdb-readiness"))
	if err != nil || strings.TrimSpace(string(raw)) != "P5/1 pg-test 3 8 5 2 10" {
		t.Fatalf("неверный итоговый guard: %q, %v", raw, err)
	}
	if err := InvalidateReadiness(dir); err != nil {
		t.Fatal(err)
	}
	if err := AdvanceReadiness(dir, old, 8); err == nil {
		t.Fatal("восстановлен guard после отзыва readiness")
	}
}

func TestObserveReadyMatchesExactGuard(t *testing.T) {
	dir := t.TempDir()
	e := ReadinessEvidence{Generation: "generation", Recovery: 1, Watermark: 2, Epoch: 1, Member: 1, PostmasterStart: 123}
	if ObserveReady(dir, e) {
		t.Fatal("missing guard")
	}
	if err := PublishReadiness(dir, e); err != nil {
		t.Fatal(err)
	}
	if !ObserveReady(dir, e) {
		t.Fatal("exact guard missing")
	}
	stale := e
	stale.PostmasterStart++
	if ObserveReady(dir, stale) {
		t.Fatal("stale postmaster accepted")
	}
	if err := PublishRecoveryEvidence(dir, e); err != nil {
		t.Fatal(err)
	}
	if ObserveReady(dir, e) {
		t.Fatal("recovery evidence accepted as READY")
	}
}
