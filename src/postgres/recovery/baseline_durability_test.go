package recovery

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestBaselinePublicationProcessCuts(t *testing.T) {
	const env = "MMDB_BASELINE_PUBLICATION_CUT"
	state := durableState{Version: 1, Cluster: "fixture", Member: 1, Epoch: 1, Database: "db",
		Current: &identity{Generation: "local-generation", SystemIdentifier: "123"}}
	childDir, phase := os.Getenv("MMDB_BASELINE_PUBLICATION_DIR"), os.Getenv(env)
	if phase != "" {
		state.Current.Baseline = strings.Repeat("a", 64)
		state.Current.AdoptedPosition = 3
		value, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		err = atomicWriteAt(childDir, "recovery.json", value, func(point string) {
			if point == phase {
				os.Exit(73)
			}
		})
		t.Fatalf("граница %s не достигнута: %v", phase, err)
	}
	for _, phase := range []string{"before-rename", "after-rename", "after-fsync"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			value, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err = atomicWrite(dir, "recovery.json", value); err != nil {
				t.Fatal(err)
			}
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBaselinePublicationProcessCuts$")
			child.Env = append(os.Environ(), env+"="+phase, "MMDB_BASELINE_PUBLICATION_DIR="+dir)
			output, err := child.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 73 {
				t.Fatalf("нет process cut: %v %s", err, output)
			}
			f, err := os.ReadFile(filepath.Join(dir, "recovery.json"))
			if err != nil {
				t.Fatal(err)
			}
			var restored durableState
			if err = json.Unmarshal(f, &restored); err != nil || restored.Current == nil {
				t.Fatal("неполная запись", err)
			}
			if restored.Current.Generation != state.Current.Generation || restored.Current.SystemIdentifier != state.Current.SystemIdentifier {
				t.Fatal("локальная identity изменилась")
			}
			if phase == "before-rename" {
				if restored.Current.AdoptedPosition != 0 || restored.Current.Baseline != "" {
					t.Fatal("частичный baseline опубликован")
				}
			} else if restored.Current.AdoptedPosition != 3 || restored.Current.Baseline != strings.Repeat("a", 64) {
				t.Fatal("потерян опубликованный baseline")
			}
		})
	}
}
