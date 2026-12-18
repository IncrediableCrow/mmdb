package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

var candidates = []string{Image, Segmented, Bolt}

func id(member uint64) gcs.Identity {
	return gcs.Identity{Cluster: "storage-trial", Member: protocol.MemberID(member), Epoch: 1, Voters: [3]protocol.MemberID{1, 2, 3}, Version: 1}
}

func logEntry(index, term uint64, data []byte) *pb.Entry {
	return &pb.Entry{Index: new(index), Term: new(term), Data: data}
}
func hard(term, vote, commit uint64) *pb.HardState {
	return &pb.HardState{Term: new(term), Vote: new(vote), Commit: new(commit)}
}
func batch(index uint64) gcs.Batch {
	return gcs.Batch{HardState: hard(1, 1, index), Entries: []*pb.Entry{logEntry(index, 1, []byte("synthetic"))}, MustSync: true}
}

func create(t testing.TB, dir, kind string) *Store {
	t.Helper()
	s, err := Open(dir, kind, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Initialize(context.Background(), id(1)); err != nil {
		t.Fatal(err)
	}
	return s
}
func reopen(t testing.TB, dir, kind string) *Store {
	t.Helper()
	s, err := Open(dir, kind, false)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func save(t testing.TB, s *Store, b gcs.Batch) {
	t.Helper()
	if err := s.Save(context.Background(), b); err != nil {
		t.Fatal(err)
	}
}
func offsets(t testing.TB, s *Store, commit, last uint64) {
	t.Helper()
	h, _, err := s.InitialState()
	n, lastErr := s.LastIndex()
	if err != nil || lastErr != nil || h.GetCommit() != commit || n != last {
		t.Fatalf("commit=%d last=%d: %v %v", h.GetCommit(), n, err, lastErr)
	}
}

func TestDurableStorageContract(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			if s, err := Open(dir, kind, false); err == nil {
				_ = s.Close()
				t.Fatal("пустой restart")
			}
			s := create(t, dir, kind)
			if overlap, err := Open(dir, kind, false); err == nil {
				_ = overlap.Close()
				t.Fatal("два владельца")
			}
			generation := s.current.Load().state.Generation
			save(t, s, gcs.Batch{HardState: hard(1, 1, 1), Entries: []*pb.Entry{logEntry(1, 1, nil), logEntry(2, 1, nil), logEntry(3, 1, nil)}, MustSync: true})
			save(t, s, gcs.Batch{HardState: hard(2, 2, 1), Entries: []*pb.Entry{logEntry(2, 2, []byte("suffix"))}, MustSync: true})
			if err := s.Save(t.Context(), gcs.Batch{Entries: []*pb.Entry{logEntry(1, 2, nil)}}); err == nil {
				t.Fatal("заменён committed prefix")
			}
			if err := s.Save(t.Context(), gcs.Batch{HardState: hard(2, 3, 1)}); err == nil {
				t.Fatal("голос изменён в том же term")
			}
			if err := s.Save(t.Context(), gcs.Batch{HardState: hard(2, 2, 4)}); err == nil {
				t.Fatal("commit за пределами log")
			}
			for _, kind := range []pb.EntryType{pb.EntryConfChange, pb.EntryConfChangeV2} {
				entry := logEntry(3, 2, nil)
				entry.Type = kind.Enum()
				if err := s.Save(t.Context(), gcs.Batch{HardState: hard(2, 2, 3), Entries: []*pb.Entry{entry}, MustSync: true}); err == nil {
					t.Fatal("фиксированный storage принял изменение membership", kind)
				}
			}
			offsets(t, s, 1, 2)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = reopen(t, dir, kind)
			defer s.Close()
			offsets(t, s, 1, 2)
			h, _, _ := s.InitialState()
			entries, err := s.Entries(1, 3, 1<<20)
			if err != nil || len(entries) != 2 || entries[0].GetTerm() != 1 || !proto.Equal(entries[1], logEntry(2, 2, []byte("suffix"))) || h.GetVote() != 2 ||
				s.current.Load().state.Generation != generation {
				t.Fatal(h, entries, err)
			}
		})
	}
}

func TestDurableStorageSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	s := create(t, dir, Segmented)
	for i := uint64(1); i <= 12; i++ {
		save(t, s, batch(i))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var chain []string
	if err := readValue(filepath.Join(dir, "CURRENT"), &chain); err != nil || len(chain) != 13 {
		t.Fatal(chain, err)
	}
	s = reopen(t, dir, Segmented)
	offsets(t, s, 12, 12)
	s.Close()
	if err := os.Remove(filepath.Join(dir, chain[5])); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(dir, Segmented, false); err == nil {
		_ = s.Close()
		t.Fatal("пропущен отсутствующий сегмент")
	}
}

func TestDurableStorageInterruptedPersistence(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			phases := []string{"image.before", "image.partial", "image.written", "image.synced", "image.renamed", "image.published", "save.returned"}
			if kind == Segmented {
				phases = []string{"segment.partial", "segment.written", "segment.synced", "manifest.partial", "manifest.renamed", "manifest.published", "save.returned"}
			}
			if kind == Bolt {
				phases = []string{"bolt.before", "bolt.before-commit", "bolt.committed", "bolt-anchor.partial", "save.returned"}
			}
			for _, phase := range phases {
				t.Run(phase, func(t *testing.T) {
					dir := t.TempDir()
					s := create(t, dir, kind)
					save(t, s, batch(1))
					s.Close()
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableStorageCrashChild$")
					child.Env = append(os.Environ(), "MMDB_P3_CHILD=save", "MMDB_P3_DIR="+dir, "MMDB_P3_BACKEND="+kind, "MMDB_P3_CUT="+phase)
					if data, err := child.CombinedOutput(); err == nil || !strings.Contains(string(data), "CUT "+phase) {
						t.Fatalf("граница не достигнута: %v %s", err, data)
					}
					s = reopen(t, dir, kind)
					defer s.Close()
					want := uint64(1)
					if strings.HasSuffix(phase, ".renamed") || strings.HasSuffix(phase, ".published") || phase == "bolt.committed" || phase == "bolt-anchor.partial" || phase == "save.returned" {
						want = 2
					}
					offsets(t, s, want, want)
				})
			}
		})
	}
}

func TestDurableStorageCrashChild(t *testing.T) {
	mode := os.Getenv("MMDB_P3_CHILD")
	if mode == "" {
		t.Skip("процесс вызывается родительским тестом")
	}
	dir, kind, phase := os.Getenv("MMDB_P3_DIR"), os.Getenv("MMDB_P3_BACKEND"), os.Getenv("MMDB_P3_CUT")
	cut := func(p string) error {
		if p == phase {
			os.Stdout.WriteString("CUT " + p + "\n")
			return syscall.Kill(os.Getpid(), syscall.SIGKILL)
		}
		return nil
	}
	var s *Store
	var err error
	if fixture := os.Getenv("MMDB_STATE_SNAPSHOT_STORAGE"); fixture != "" {
		load := stateSnapshotFixtureLoader(fixture)
		s, err = OpenWithArchiveCut(dir, kind, load, load, cut)
	} else {
		s, err = open(dir, kind, false, cut)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if mode == "compact" {
		snapshot := readSnapshotFixture(t, dir)
		if err := s.Compact(t.Context(), snapshot); err != nil {
			t.Fatal(err)
		}
	} else {
		save(t, s, batch(2))
		if err := cut("save.returned"); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("пропущена граница")
}

func TestDurableStorageInjectedErrors(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			for _, fault := range []error{syscall.ENOSPC, syscall.EIO, io.ErrShortWrite} {
				t.Run(fault.Error(), func(t *testing.T) {
					dir := t.TempDir()
					s := create(t, dir, kind)
					save(t, s, batch(1))
					s.Close()
					phase := map[string]string{Image: "image.partial", Segmented: "segment.partial", Bolt: "bolt.before-commit"}[kind]
					s, err := open(dir, kind, false, func(p string) error {
						if p == phase {
							return fault
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					if err := s.Save(t.Context(), batch(2)); !errors.Is(err, fault) {
						t.Fatal(err)
					}
					if err := s.Save(t.Context(), batch(2)); foundation.Classify(err) != foundation.StorageFailure {
						t.Fatal("продолжена запись", err)
					}
					offsets(t, s, 1, 1)
					s.Close()
					s = reopen(t, dir, kind)
					defer s.Close()
					offsets(t, s, 1, 1)
				})
			}
		})
	}
}

func TestSegmentedSnapshotFilesystemENOSPC(t *testing.T) {
	root := os.Getenv("MMDB_TEST_PRIVATE_TMPFS")
	if root == "" {
		t.Skip("требуется отдельный ограниченный tmpfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != 0x01021994 || uint64(fs.Blocks)*uint64(fs.Bsize) > 16<<20 {
		t.Fatal("испытание требует отдельный tmpfs до 16 MiB")
	}
	dir, err := os.MkdirTemp(root, "segments-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	s := create(t, dir, Segmented)
	for i := uint64(1); i <= 4; i++ {
		save(t, s, batch(i))
	}
	s.Close()
	current := filepath.Join(dir, "CURRENT")
	before, err := os.ReadFile(current)
	if err != nil {
		t.Fatal(err)
	}
	filler, err := os.Create(filepath.Join(dir, "pressure"))
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()
	reached := false
	s, err = open(dir, Segmented, false, func(phase string) error {
		if phase != "segment.synced" {
			return nil
		}
		if err := syscall.Statfs(dir, &fs); err != nil {
			return err
		}
		if err := syscall.Fallocate(int(filler.Fd()), 0, 0, int64(fs.Bavail)*fs.Bsize); err != nil {
			return err
		}
		reached = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := snapshotFixture(t, 3, 1)
	err = s.Compact(t.Context(), want)
	s.Close()
	if !reached || !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("ожидался реальный ENOSPC перед публикацией CURRENT: %v", err)
	}
	after, err := os.ReadFile(current)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("CURRENT изменился после ENOSPC: %v", err)
	}
	if err := os.Remove(filler.Name()); err != nil {
		t.Fatal(err)
	}
	if err := filler.Close(); err != nil {
		t.Fatal(err)
	}
	s = reopen(t, dir, Segmented)
	defer s.Close()
	offsets(t, s, 4, 4)
	if err := s.Compact(t.Context(), want); err != nil {
		t.Fatal(err)
	}
	got, err := s.Snapshot()
	if err != nil || !bytes.Equal(got.GetData(), want.GetData()) ||
		got.GetMetadata().GetIndex() != want.GetMetadata().GetIndex() ||
		got.GetMetadata().GetTerm() != want.GetMetadata().GetTerm() {
		t.Fatalf("после освобождения места snapshot не опубликован: %v", err)
	}
}

func readSnapshotFixture(t *testing.T, dir string) *pb.Snapshot {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "test-snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := &pb.Snapshot{}
	if err := proto.Unmarshal(data, snapshot); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func snapshotFixture(t testing.TB, index, term uint64) *pb.Snapshot {
	t.Helper()
	body, err := json.Marshal(struct {
		Version     uint32
		Cluster     protocol.ClusterID
		Epoch       protocol.MembershipEpoch
		Index, Term uint64
		Records     []struct{}
	}{Version: gcs.StateVersion, Cluster: id(1).Cluster, Epoch: id(1).Epoch, Index: index, Term: term})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	return &pb.Snapshot{Data: append(sum[:], body...), Metadata: &pb.SnapshotMetadata{Index: new(index), Term: new(term),
		ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}
}

func TestDurableStorageCompactionCuts(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			phases := map[string][]string{
				Image:     {"image.synced", "image.published"},
				Segmented: {"segment.synced", "manifest.published", "before-cleanup", "cleanup.removed"},
				Bolt:      {"bolt.before-commit", "bolt.committed", "bolt-anchor.published"},
			}[kind]
			for _, phase := range phases {
				t.Run(phase, func(t *testing.T) {
					dir := t.TempDir()
					s := create(t, dir, kind)
					for i := uint64(1); i <= 4; i++ {
						save(t, s, batch(i))
					}
					valid := snapshotFixture(t, 3, 1)
					invalid := proto.CloneOf(valid)
					invalid.Data[0] ^= 0xff
					if err := s.Compact(t.Context(), invalid); err == nil {
						t.Fatal("принят повреждённый snapshot")
					}
					offsets(t, s, 4, 4)
					s.Close()
					data, err := proto.Marshal(valid)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(dir, "test-snapshot"), data, 0600); err != nil {
						t.Fatal(err)
					}
					child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDurableStorageCrashChild$")
					child.Env = append(os.Environ(), "MMDB_P3_CHILD=compact", "MMDB_P3_DIR="+dir, "MMDB_P3_BACKEND="+kind, "MMDB_P3_CUT="+phase)
					if data, err := child.CombinedOutput(); err == nil || !strings.Contains(string(data), "CUT "+phase) {
						t.Fatalf("граница не достигнута: %v %s", err, data)
					}
					s = reopen(t, dir, kind)
					defer s.Close()
					offsets(t, s, 4, 4)
					if kind == Segmented {
						var chain []string
						if err := readValue(filepath.Join(dir, "CURRENT"), &chain); err != nil {
							t.Fatal(err)
						}
						files, err := filepath.Glob(filepath.Join(dir, "segment-*"))
						if err != nil || len(files) != len(chain) {
							t.Fatalf("остатки публикации после restart: files=%v chain=%v err=%v", files, chain, err)
						}
						for _, name := range chain {
							if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
								t.Fatal(err)
							}
						}
					}
					first, _ := s.FirstIndex()
					want := uint64(4)
					if strings.HasSuffix(phase, ".synced") || phase == "bolt.before-commit" {
						want = 1
					}
					if first != want {
						t.Fatalf("first=%d, ожидается %d", first, want)
					}
					entries, err := s.Entries(4, 5, 1<<20)
					if err != nil || len(entries) != 1 || entries[0].GetIndex() != 4 {
						t.Fatal(entries, err)
					}
				})
			}
		})
	}
}

func TestSnapshotOwnership(t *testing.T) {
	dir := t.TempDir()
	s := create(t, dir, Segmented)
	save(t, s, batch(1))
	good := snapshotFixture(t, 1, 1)
	if err := s.Compact(t.Context(), good); err != nil {
		t.Fatal(err)
	}
	expected, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	copyOfSnapshot, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	copyOfSnapshot.Data[0] ^= 0xff
	save(t, s, batch(2))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = reopen(t, dir, Segmented)
	defer s.Close()
	restored, err := s.Snapshot()
	if err != nil || !proto.Equal(restored, expected) {
		t.Fatal("изменение копии затронуло установленный snapshot", err)
	}
	offsets(t, s, 2, 2)
	invalid := snapshotFixture(t, 2, 1)
	invalid.Data[0] ^= 0xff
	if err := s.Compact(t.Context(), invalid); err == nil {
		t.Fatal("повреждённый новый образ пропустил проверку")
	}
}

func TestDurableStorageCorruptionAndFormat(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			t.Run("version", func(t *testing.T) {
				dir := t.TempDir()
				s := create(t, dir, kind)
				next := s.current.Load().state
				next.Format++
				if err := s.driver.save(next, nil); err != nil {
					t.Fatal(err)
				}
				s.Close()
				if _, err := Open(dir, kind, false); foundation.Classify(err) != foundation.IncompatibleVersion {
					t.Fatal(err)
				}
			})
			t.Run("checksum", func(t *testing.T) {
				dir := t.TempDir()
				s := create(t, dir, kind)
				save(t, s, batch(1))
				s.Close()
				path := filepath.Join(dir, "CURRENT")
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				data[len(data)-1] ^= 1
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				if _, err := Open(dir, kind, false); err == nil {
					t.Fatal("принята повреждённая активация")
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if _, err := Open(dir, kind, false); err == nil {
					t.Fatal("пропущен отсутствующий файл")
				}
			})
		})
	}
}

func TestDurableStorageBoltRejectsOlderDatabase(t *testing.T) {
	dir := t.TempDir()
	s := create(t, dir, Bolt)
	save(t, s, batch(1))
	s.Close()
	path := filepath.Join(dir, "raft.db")
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s = reopen(t, dir, Bolt)
	save(t, s, batch(2))
	s.Close()
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Bolt, false); err == nil {
		t.Fatal("bbolt откатился за подтверждённый anchor")
	}
}

type shortWriter struct{ data []byte }

func (w *shortWriter) Write(p []byte) (int, error) {
	n := min(3, len(p))
	w.data = append(w.data, p[:n]...)
	return n, nil
}
func TestDurableStoragePartialWriteLoop(t *testing.T) {
	var writer shortWriter
	data := []byte("синтетический буфер")
	if err := writeAll(&writer, data); err != nil || string(writer.data) != string(data) {
		t.Fatal(err, writer.data)
	}
}

func TestDurableStorageSyncBoundaryError(t *testing.T) {
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			s := create(t, dir, kind)
			save(t, s, batch(1))
			s.Close()
			phase := map[string]string{Image: "image.written", Segmented: "segment.written", Bolt: "bolt-anchor.written"}[kind]
			s, err := open(dir, kind, false, func(p string) error {
				if p == phase {
					return syscall.EIO
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Save(t.Context(), batch(2)); !errors.Is(err, syscall.EIO) {
				t.Fatal(err)
			}
			offsets(t, s, 1, 1)
			s.Close()
			s = reopen(t, dir, kind)
			defer s.Close()
			want := uint64(1)
			if kind == Bolt {
				want = 2
			}
			offsets(t, s, want, want)
		})
	}
}

func TestSegmentPressureRepackPreservesDurableSuffix(t *testing.T) {
	for _, cut := range []string{"", "manifest.before", "manifest.published", "cleanup.removed"} {
		t.Run(cut, func(t *testing.T) {
			dir := t.TempDir()
			s := create(t, dir, Segmented)
			f := s.driver.(*files)
			f.segmentLimit = 8
			for i := uint64(1); i <= 5; i++ {
				save(t, s, batch(i))
			}
			if used, maximum := s.WALSegments(); used != 6 || maximum != 8 {
				t.Fatal(used, maximum)
			}
			f.cut = func(phase string) error {
				if phase == cut {
					return errors.New("прервана публикация на " + phase)
				}
				return nil
			}
			pending := batch(6)
			pending.HardState.Commit = new(uint64(5))
			err := s.Save(t.Context(), pending)
			if (err != nil) != (cut != "") {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = reopen(t, dir, Segmented)
			defer s.Close()
			if cut == "manifest.before" {
				offsets(t, s, 5, 5)
			} else {
				offsets(t, s, 5, 6)
				if used, _ := s.WALSegments(); used != 1 {
					t.Fatalf("repack оставил %d сегментов", used)
				}
			}
			first, _ := s.FirstIndex()
			if first != 1 {
				t.Fatalf("repack отбросил WAL без authoritative snapshot: %d", first)
			}
			entries, err := s.Entries(1, first+4, ^uint64(0))
			if err != nil || len(entries) != 4 {
				t.Fatal(entries, err)
			}
		})
	}
}

func TestCompactionCleanupPreservesConcurrentAppend(t *testing.T) {
	dir := t.TempDir()
	s := create(t, dir, Segmented)
	s.DeferCompactionCleanup()
	for i := uint64(1); i <= 4; i++ {
		save(t, s, batch(i))
	}
	f := s.driver.(*files)
	paused, resume := make(chan struct{}), make(chan struct{})
	resumed := false
	defer func() {
		if !resumed {
			close(resume)
		}
		_ = s.Close()
	}()
	f.cut = func(phase string) error {
		if phase == "cleanup.removed" {
			select {
			case <-paused:
			default:
				close(paused)
				<-resume
			}
		}
		return nil
	}
	compacted := make(chan error, 1)
	snapshot := snapshotFixture(t, 3, 1)
	go func() { compacted <- s.Compact(t.Context(), snapshot) }()
	select {
	case err := <-compacted:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("физическая очистка удержала compaction")
	}
	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("физическая очистка не запущена")
	}
	save(t, s, batch(5))
	offsets(t, s, 5, 5)
	close(resume)
	resumed = true
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = reopen(t, dir, Segmented)
	offsets(t, s, 5, 5)
	snap, err := s.Snapshot()
	if err != nil || snap.GetMetadata().GetIndex() != 3 {
		t.Fatal("restart потерял compacted base", err)
	}
	entries, err := filepath.Glob(filepath.Join(dir, "segment-*"))
	if err != nil || len(entries) != 2 {
		t.Fatal("после очистки требуется только новая база и suffix", entries, err)
	}
}

func TestCompactionCleanupRestartAfterRemovalError(t *testing.T) {
	dir := t.TempDir()
	s := create(t, dir, Segmented)
	s.DeferCompactionCleanup()
	for i := uint64(1); i <= 4; i++ {
		save(t, s, batch(i))
	}
	stopped := errors.New("прервана физическая очистка")
	s.driver.(*files).cut = func(phase string) error {
		if phase == "cleanup.removed" {
			return stopped
		}
		return nil
	}
	if err := s.Compact(t.Context(), snapshotFixture(t, 3, 1)); err != nil {
		t.Fatal(err)
	}
	save(t, s, batch(5))
	if err := s.Close(); !errors.Is(err, stopped) {
		t.Fatal("потеряна ошибка локальной очистки", err)
	}
	s = reopen(t, dir, Segmented)
	defer s.Close()
	offsets(t, s, 5, 5)
	names, err := filepath.Glob(filepath.Join(dir, "segment-*"))
	if err != nil || len(names) != 2 {
		t.Fatal("restart сохранил недействующие файлы WAL", names, err)
	}
}
