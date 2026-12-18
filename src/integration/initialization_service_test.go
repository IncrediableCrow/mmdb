package integration

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInitializationWaitsWithoutBootstrap(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "mmdb-init-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	d := InitializationDefaults{
		StateRoot: filepath.Join(root, "state"), RuntimeRoot: filepath.Join(root, "run"),
		LegacyConfig: filepath.Join(root, "legacy.json"), PKIRoot: filepath.Join(root, "pki"),
		PeerPort: 57431, PostgresPort: 56431,
	}
	if err := os.Mkdir(d.StateRoot, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "config.json")
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- ServeInitializedNode(ctx, path) }()
	var conn net.Conn
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		conn, err = net.Dial("unix", filepath.Join(d.RuntimeRoot, "init.sock"))
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		State string `json:"state"`
	}
	if err := json.NewDecoder(conn).Decode(&report); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if report.State != "WAITING_FOR_INIT" {
		t.Fatalf("status: %s", report.State)
	}
	duplicate, stopDuplicate := context.WithTimeout(ctx, time.Second)
	defer stopDuplicate()
	if err := ServeInitializedNode(duplicate, path); err == nil {
		t.Fatal("второй supervisor получил тот же IPC")
	}
	entries, err := os.ReadDir(d.StateRoot)
	if err != nil || len(entries) != 0 {
		t.Fatalf("ожидание изменило durable state: %v, %v", entries, err)
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("ожидание init не завершилось")
	}
}

func TestInitializationLaunchPhases(t *testing.T) {
	d := InitializationDefaults{StateRoot: t.TempDir()}
	dir := filepath.Join(d.StateRoot, "initialization")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"prepare", "hold", "sequential", "multimaster", "invalid"} {
		value := initializationLaunch{Version: 1, Config: filepath.Join(dir, "config.json"), Phase: phase}
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "launch.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		got, err := readLaunch(d)
		if phase == "invalid" {
			if err == nil {
				t.Fatal("неизвестная фаза принята")
			}
		} else if err != nil || got != value {
			t.Fatalf("неверная фаза %s: %v", phase, err)
		}
	}
}
