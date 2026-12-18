package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"mmdb/src/postgres/recovery"
)

func TestServiceHealthSeparatesObservedState(t *testing.T) {
	m := &memberRuntime{spec: Member{ID: 1}, last: recovery.Status{Phase: recovery.Ready, PostgreSQLOnline: true}}
	m.pgOnline.Store(true)
	r := &cluster{members: []*memberRuntime{m}}
	report := r.serviceHealth(context.Background(), false)
	if report.Authoritative || report.Quorum != nil || len(report.Members) != 1 || !report.Members[0].PostgreSQLObservedOnline || report.Members[0].AgreedReady != nil {
		t.Fatalf("неверное локальное наблюдение: %+v", report)
	}
	report = r.serviceHealth(context.Background(), true)
	if report.Authoritative || report.Quorum == nil || *report.Quorum || report.Members[0].Admission != "unknown" {
		t.Fatalf("нет quorum: %+v", report)
	}
	m.mu.Lock()
	report = r.serviceHealth(context.Background(), false)
	m.mu.Unlock()
	if report.Members[0].Reason != "local_state_busy" {
		t.Fatal(report)
	}
}

func TestServiceHealthIPCUnavailable(t *testing.T) {
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cfg := Config{IPC: filepath.Join(t.TempDir(), "absent")}
	if code := CheckServiceHealth(ctx, cfg, "health", &out); code != 1 {
		t.Fatal(code)
	}
	var report HealthReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.RuntimeInitialized || report.Reason != "runtime_unavailable" {
		t.Fatal(report, err)
	}
}
