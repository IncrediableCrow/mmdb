package storage

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

func TestRetirementRetirementCompactionCuts(t *testing.T) {
	c, start := startDynamicClusterWithForwarding(t, true)
	txBootstrap(c, 1)
	_, id := txRegister(c, 1, "retired")
	grant := txGrant(c, 1, 1, id, "retire-grant")
	commit := txCommit(grant)
	decision := transact(c, 1, "retire-commit", commit, "")
	for n := uint64(1); n <= 2; n++ {
		transact(c, 1, fmt.Sprintf("retire-receipt-%d", n), txProof(grant, decision, n), "")
	}
	transact(c, 1, "retire-release", gcs.TransactionRequest{Operation: gcs.ReleaseAdmission, ID: id, Token: grant, Origin: grant.Origin}, "")
	for n := uint64(1); n <= 3; n++ {
		txReady(c, 1, n, 1)
	}
	cp := gcs.CheckpointManifest{Version: 2, ID: fmt.Sprintf("%064x", 105), Database: "db", Schema: gcs.CheckpointSchema,
		Cluster: c.stores[1].current.Load().state.Identity.Cluster, Epoch: 1, Position: 1, TailStart: 2, Size: 128,
		SchemaDigest: gcs.CheckpointSchemaDigest(), Logical: [32]byte{1}, Metadata: [32]byte{2}}
	for n := uint64(1); n <= 2; n++ {
		for _, op := range []gcs.TransactionOperation{gcs.AttestCheckpoint, gcs.PublishCheckpointCopy} {
			transact(c, n, fmt.Sprintf("%s-%d", op, n), gcs.TransactionRequest{Operation: op, Origin: txOrigin(n), Checkpoint: &cp}, "")
		}
	}
	request := &gcs.LifecycleRequest{ID: "process-retirement", Database: "db", Checkpoint: cp.ID, Through: 1}
	for n := uint64(1); n <= 3; n++ {
		transact(c, n, fmt.Sprintf("baseline-%d", n), gcs.TransactionRequest{Operation: gcs.PublishRetentionBaseline, Origin: txOrigin(n), Lifecycle: request}, "")
	}
	transact(c, 1, "process-retirement", gcs.TransactionRequest{Operation: gcs.RetireMWS, Origin: txOrigin(1), Lifecycle: request}, "")
	c.until([]uint64{1, 2, 3}, func() bool {
		err := c.nodes[1].Compact(c.ctx)
		if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	snap, err := c.stores[1].Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	needle := base64.StdEncoding.EncodeToString(commit.Material)
	index := snap.GetMetadata().GetIndex()
	if !bytes.Contains(snap.GetData(), []byte(`"Version":4`)) || bytes.Contains(snap.GetData(), []byte(needle)) {
		t.Fatal("snapshot не представляет agreed retirement")
	}
	c.until([]uint64{1, 2, 3}, func() bool { return c.stores[2].current.Load().state.Hard.GetCommit() >= index })
	source := filepath.Join(c.root, "2")
	c.stop(2)
	items, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"segment.partial", "segment.synced", "manifest.renamed", "manifest.published", "before-cleanup", "cleanup.removed"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			for _, entry := range items {
				raw, err := os.ReadFile(filepath.Join(source, entry.Name()))
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(filepath.Join(dir, entry.Name()), raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := proto.Marshal(snap)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "test-snapshot"), raw, 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDurableStorageCrashChild$")
			cmd.Env = append(os.Environ(), "MMDB_P3_CHILD=compact", "MMDB_P3_DIR="+dir, "MMDB_P3_BACKEND="+Segmented, "MMDB_P3_CUT="+phase)
			if result, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(result), "CUT "+phase) {
				t.Fatalf("граница не достигнута: %v %s", err, result)
			}

			reopened := reopen(t, dir, Segmented)
			defer reopened.Close()
			current, err := reopened.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			wasPublished := !strings.HasPrefix(phase, "segment.")
			if (current.GetMetadata().GetIndex() == index) != wasPublished {
				t.Fatalf("неверная публикация на границе %s: %d", phase, current.GetMetadata().GetIndex())
			}
			if !wasPublished {
				// После process cut применяется та же compaction из прежнего WAL.
				if err := reopened.Compact(t.Context(), snap); err != nil {
					t.Fatal(err)
				}
			}
			current, err = reopened.Snapshot()
			if err != nil || current.GetMetadata().GetIndex() != index || bytes.Contains(current.GetData(), []byte(needle)) {
				t.Fatalf("потерян retirement snapshot: %v", err)
			}
			var chain []string
			if err := readValue(filepath.Join(dir, "CURRENT"), &chain); err != nil {
				t.Fatal(err)
			}
			active, err := filepath.Glob(filepath.Join(dir, "segment-*"))
			if err != nil || len(active) != len(chain) {
				t.Fatalf("остались obsolete segments: files=%v chain=%v err=%v", active, chain, err)
			}
		})
	}
	c.stop(1)
	start(2, false)
	nodes := []uint64{2, 3}
	var leader uint64
	c.until(nodes, func() bool {
		for _, n := range nodes {
			if status := c.nodes[n].Status(); status.Role == "StateLeader" && status.Applied >= index {
				leader = n
				return true
			}
		}
		return false
	})
	before, err := c.nodes[leader].LocalRetirement(c.ctx)
	if err != nil || before.Index == 0 || before.Published {
		t.Fatal("нет незавершённой reclamation после leader change", before, err)
	}
	c.until(nodes, func() bool {
		err := c.nodes[leader].Compact(c.ctx)
		if err != nil && foundation.Classify(err) != foundation.TemporaryUnavailable {
			t.Fatal(err)
		}
		return err == nil
	})
	after, err := c.nodes[leader].LocalRetirement(c.ctx)
	if err != nil || after.RetiredPrefix != before.RetiredPrefix || !after.Published {
		t.Fatal("reclamation не продолжилась", after, err)
	}
	t.Logf("новый лидер %d опубликовал границу %d, snapshot=%d", leader, after.Through, after.SnapshotIndex)
}
