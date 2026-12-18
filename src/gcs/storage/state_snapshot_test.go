package storage

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"mmdb/src/gcs"
)

func stateSnapshotFixtureLoader(dir string) gcs.SnapshotArchiveLoader {
	return func(pub gcs.OutcomeArchivePublication) ([]byte, error) {
		suffix := ".v1"
		if pub.Manifest.Version == 2 {
			suffix = ".v2-stage"
		}
		return os.ReadFile(filepath.Join(dir, "outcome-archive", pub.Manifest.Digest+suffix))
	}
}

func TestStateSnapshotCompactionCuts(t *testing.T) {
	fixture, image := os.Getenv("MMDB_STATE_SNAPSHOT_STORAGE"), os.Getenv("MMDB_STATE_SNAPSHOT_TEST_IMAGE")
	if fixture == "" || image == "" {
		t.Skip("требуются fixture v6 и эквивалентный снимок v7")
	}
	raw, err := os.ReadFile(image)
	if err != nil {
		t.Fatal(err)
	}
	load := stateSnapshotFixtureLoader(fixture)
	for _, phase := range []string{"segment.synced", "before-cleanup"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(dir, os.DirFS(filepath.Join(fixture, "raft"))); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "test-snapshot"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDurableStorageCrashChild$")
			child.Env = append(os.Environ(), "MMDB_P3_CHILD=compact", "MMDB_P3_DIR="+dir,
				"MMDB_P3_BACKEND="+Segmented, "MMDB_P3_CUT="+phase)
			if out, err := child.CombinedOutput(); err == nil || !strings.Contains(string(out), "CUT "+phase) {
				t.Fatalf("граница не достигнута: %v %s", err, out)
			}
			s, err := OpenWithArchive(dir, Segmented, load, load)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			snapshot, err := s.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			next := readSnapshotFixture(t, dir)
			if (phase == "before-cleanup") != bytes.Equal(snapshot.GetData(), next.GetData()) {
				t.Fatal("выбран неверный образ после прерывания")
			}
			if snapshot.GetMetadata().GetIndex() != next.GetMetadata().GetIndex() {
				t.Fatal("изменена согласованная граница")
			}
		})
	}
}
