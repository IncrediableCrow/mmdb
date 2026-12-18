package recovery

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

func TestCheckpointCompatibilityAndRetention(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	c := &Controller{pg: remoteapply.Config{Cluster: "cluster", Database: "db", Origin: gcs.Origin{Member: 2, Epoch: 4},
		PGData: filepath.Join(t.TempDir(), "pgdata")}, checkpoints: root}
	base := checkpoint{Version: 1, Cluster: "cluster", Database: "db", Schema: schemaProfile,
		Donor: gcs.Origin{Member: 1, Epoch: 4, Generation: "original"}, DonorSystemIdentifier: "123", Index: 10, Term: 2, Prefix: prefixDigest(nil)}
	id, _, err := c.saveCheckpoint(base)
	if err != nil {
		t.Fatal(err)
	}
	view := gcs.RecoveryView{Index: 11, Term: 2, Members: [3]protocol.MemberID{1, 2, 3}}
	if saved, err := c.loadCheckpoint(id); err != nil || validateCheckpoint(saved, view) != nil {
		t.Fatal(saved, err)
	}
	raw, err := c.ExportCheckpoint(id)
	if err != nil {
		t.Fatal(err)
	}
	var incomplete *Failure
	if err := c.ImportCheckpoint(context.Background(), id, base.Donor.Member, raw[:len(raw)-1]); !errors.As(err, &incomplete) || incomplete.Operation != "checkpoint.digest" {
		t.Fatal("неполный transfer должен отклоняться до обращения к GCS", err)
	}
	for _, tc := range []struct {
		name   string
		modify func(*checkpoint)
	}{
		{"schema", func(cp *checkpoint) { cp.Schema = "unrecognized" }},
		{"cluster", func(cp *checkpoint) { cp.Cluster = "another" }},
		{"epoch", func(cp *checkpoint) { cp.Donor.Epoch++ }},
		{"donor", func(cp *checkpoint) { cp.Donor.Member = 99 }},
		{"position", func(cp *checkpoint) { cp.Index = 100 }},
		{"tail", func(cp *checkpoint) { cp.Watermark = 1 }},
		{"prefix", func(cp *checkpoint) { cp.Prefix[0] ^= 1 }},
		{"material", func(cp *checkpoint) { cp.Rows = []remoteapply.CheckpointRow{{Relation: 1}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modified := base
			tc.modify(&modified)
			badID, _, err := c.saveCheckpoint(modified)
			if err != nil || badID == id {
				t.Fatal(badID, err)
			}
			if bad, err := c.loadCheckpoint(badID); err == nil && validateCheckpoint(bad, view) == nil {
				t.Fatal("неправильный checkpoint признан допустимым")
			}
		})
	}
	if _, err := c.loadCheckpoint(id); err != nil {
		t.Fatal("новая публикация удалила предыдущий immutable checkpoint", err)
	}
	if _, err = c.loadCheckpoint(strings.Repeat("b", 64)); err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatal("отсутствующий checkpoint", err)
	}
	if err := os.WriteFile(filepath.Join(root, id+".s1"), []byte("несовместимое содержимое"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.loadCheckpoint(id); err == nil {
		t.Fatal("содержимое с другим digest прочитано")
	}
}

func TestRecoverySerializesLocalAttempts(t *testing.T) {
	c := &Controller{pg: remoteapply.Config{Cluster: "cluster", Database: "db", Origin: gcs.Origin{Member: 1, Epoch: 1}}, stateDir: t.TempDir()}
	lease, _, err := c.lockState()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	second, _, err := c.lockState()
	if second != nil {
		second.Close()
	}
	var held *Failure
	if !errors.As(err, &held) || held.Operation != "recovery.state.busy" {
		t.Fatal(err)
	}
}

func TestCheckpointRejectsSequenceGap(t *testing.T) {
	if err := remoteapply.ValidateCheckpointRows([]gcs.RecoveryDecision{{Outcome: gcs.TransactionOutcome{Sequence: 2}}}, nil); err == nil {
		t.Fatal("префикс начинается после неизвестной позиции")
	}
}
