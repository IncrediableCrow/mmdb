package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"mmdb/src/observability"
)

func TestStorageObservationBudget(t *testing.T) {
	path := t.TempDir()
	if err := os.WriteFile(filepath.Join(path, "segment-1"), []byte("1234"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(path), filepath.Join(path, "symlink")); err != nil {
		t.Fatal(err)
	}
	remaining := 10
	size, _, count, err := treeSize(context.Background(), path, "", "segment-", &remaining, 0)
	if size != 4 || count != 1 || err != nil {
		t.Fatal(size, count, err)
	}
	remaining = 0
	if _, _, _, err := treeSize(context.Background(), path, "", "", &remaining, 0); err != scanLimit {
		t.Fatal(err)
	}
}

func TestWaitingAndUnavailableObservations(t *testing.T) {
	collector := observability.New()
	waitingMetrics(collector)
	d := collector.Diagnostic()
	if d.Values["mmdb_runtime_up"] != 1 || d.Values["mmdb_cluster_initialized"] != 0 {
		t.Fatal(d)
	}
	if _, ok := d.Values["mmdb_cluster_quorum"]; ok {
		t.Fatal("quorum неизвестен")
	}
	runtime := &cluster{metrics: collector}
	runtime.sampleLocal(&memberRuntime{})
	d = collector.Diagnostic()
	if d.Values["mmdb_cluster_initialized"] != 1 || d.Values["mmdb_postgres_up"] != 0 || d.Values["mmdb_gcs_up"] != 0 {
		t.Fatal(d)
	}
	quorum := false
	runtime.recordAuthority(HealthReport{Quorum: &quorum})
	runtime.sampleLocal(&memberRuntime{})
	if q, ok := collector.Diagnostic().Values["mmdb_cluster_quorum"]; !ok || q != 0 {
		t.Fatal("потеря quorum отсутствует")
	}
}
