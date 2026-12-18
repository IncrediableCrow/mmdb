package gcs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

func TestSemanticReplayDifferential(t *testing.T) {
	dir := os.Getenv("MMDB_SEMANTIC_REPLAY_FIXTURE")
	if dir == "" {
		t.Skip("требуется сохранённый изолированный fixture snapshot v6")
	}
	read := func(path string) []byte {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	raft := filepath.Join(dir, "raft")
	var chain []string
	if err := json.Unmarshal(read(filepath.Join(raft, "CURRENT"))[32:], &chain); err != nil || len(chain) == 0 {
		t.Fatalf("неверный CURRENT: %v", err)
	}
	var segment struct {
		Base struct {
			Identity Identity
			Snapshot *pb.Snapshot
		}
	}
	if err := json.Unmarshal(read(filepath.Join(raft, chain[0]))[32:], &segment); err != nil {
		t.Fatal(err)
	}
	id, snapshot := segment.Base.Identity, segment.Base.Snapshot
	load := func(pub OutcomeArchivePublication) ([]byte, error) {
		suffix := ".v1"
		if pub.Manifest.Version == 2 {
			suffix = ".v2-stage"
		}
		return os.ReadFile(filepath.Join(dir, "outcome-archive", pub.Manifest.Digest+suffix))
	}
	state, err := decodeArchiveSnapshot(snapshot, deltaDependencySnapshotVersion)
	if err != nil || !state.DeltaRetired {
		t.Fatalf("fixture должен содержать retired v6: %v", err)
	}
	t.Run("closed-retry-archive-delta", func(t *testing.T) {
		raw, err := load(deltaSnapshotPublication(*state.Delta))
		if err != nil {
			t.Fatal(err)
		}
		testClosedRetryArchiveDelta(t, raw)
	})
	disk, diskErr := restoreArchiveReplay(id, snapshot, load, false, true, nil)
	memory, memoryErr := restoreArchiveReplay(id, snapshot, load, false, false, nil)
	if diskErr != nil || memoryErr != nil {
		t.Fatalf("disk replay: %v; исходный replay: %v", diskErr, memoryErr)
	}
	memory.transactions.projectedArchive = nil
	if disk.applied != memory.applied || !reflect.DeepEqual(disk.records, memory.records) ||
		!reflect.DeepEqual(disk.transactions, memory.transactions) || !reflect.DeepEqual(disk.membership, memory.membership) ||
		!reflect.DeepEqual(disk.configHistory, memory.configHistory) {
		t.Fatal("disk replay изменил согласованное состояние")
	}
	t.Run("authoritative-state", func(t *testing.T) {
		testAuthoritativeStateSnapshot(t, id, snapshot, state, disk, load)
	})
	if len(state.Records) == 0 {
		t.Fatal("fixture требует active command")
	}
	for i := range state.Records {
		if state.Records[i].Command.Type != transactionCommand {
			continue
		}
		state.Records[i].Result.Value = "несовместимый исход"
		forged, err := encodeArchiveSnapshot(state, snapshot.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		for _, mode := range []bool{false, true} {
			if _, err := restoreArchiveReplay(id, forged, load, false, mode, nil); err == nil {
				t.Fatal("принят изменённый результат перехода при корректном checksum")
			}
		}
		state.Records[i].Result.Value = ""
		break
	}
	t.Run("closed-retry-still-needs-release", func(t *testing.T) {
		for i, item := range state.Records {
			if item.Command.Type != transactionCommand {
				continue
			}
			q, err := decodeTransaction(item.Command.Value)
			if err != nil || q.Operation != ReleaseAdmission {
				continue
			}
			cut := state
			// Закрытый retry исключён из активной записи. Archive commitments сохранены.
			cut.Records = slices.Delete(slices.Clone(state.Records), i, i+1)
			forged, err := encodeArchiveSnapshot(cut, snapshot.GetMetadata())
			if err != nil {
				t.Fatal(err)
			}
			got, err := restoreArchiveReplay(id, forged, load, false, true, nil)
			if err == nil && reflect.DeepEqual(got.transactions, disk.transactions) {
				t.Fatal("snapshot восстановил исходное состояние без RELEASE")
			}
			t.Logf("удаление RELEASE на Raft index %d: эквивалентное восстановление невозможно, ошибка=%v",
				item.Result.Index, err)
			return
		}
		t.Skip("fixture не содержит активной записи RELEASE")
	})
	if raw := os.Getenv("MMDB_SEMANTIC_REPLAY_PREFIX"); raw != "" {
		cut, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		prefix := semanticReplayPrefix(t, id, snapshot, state, load, cut)
		measureSemanticReplay(t, id, prefix, load)
		measureSemanticReplay(t, id, snapshot, load)
	}
	// Канонический snapshot с правильным checksum и недопустимой Raft позицией.
	state.Records[0].Result.Term = state.Term + 1
	invalid, err := encodeArchiveSnapshot(state, snapshot.GetMetadata())
	if err != nil {
		t.Fatal(err)
	}
	missing := func(pub OutcomeArchivePublication) ([]byte, error) {
		if pub.Manifest.Version == 2 && pub.Delta.Version == 0 {
			return nil, fmt.Errorf("отсутствует predecessor")
		}
		return load(pub)
	}
	for _, disk := range []bool{false, true} {
		if _, err := restoreArchiveReplay(id, invalid, load, false, disk, nil); err == nil {
			t.Fatal("принята недопустимая команда с корректным checksum")
		}
		if _, err := restoreArchiveReplay(id, snapshot, missing, false, disk, nil); err == nil {
			t.Fatal("принята незамкнутая цепочка predecessor")
		}
	}
}

func semanticReplayPrefix(t *testing.T, id Identity, snap *pb.Snapshot, state snapshotState, load SnapshotArchiveLoader, cut uint64) *pb.Snapshot {
	t.Helper()
	deps, err := SnapshotArchiveDependencies(id, snap)
	if err != nil || len(deps) != 2 {
		t.Fatal("fixture требует два обязательства v6", err)
	}
	store, err := openSnapshotReplayStore(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	state.Version = 4
	add := func(records []snapshotRecord) {
		t.Helper()
		if err := store.add(id, state, records); err != nil {
			t.Fatal(err)
		}
	}
	add(state.Records)
	anchor, err := load(deps[0])
	if err != nil {
		t.Fatal(err)
	}
	base, _, err := decodeOutcomeArchive(anchor)
	if err != nil {
		t.Fatal(err)
	}
	add(base.Commands)
	raw, err := load(deps[1])
	if err != nil {
		t.Fatal(err)
	}
	err = VisitArchiveDeltaChain(state.CatalogAnchorRoot, raw, func(digest string) ([]byte, error) {
		d := deps[1]
		d.Manifest.Digest, d.Delta = digest, ArchiveDeltaManifest{}
		return load(d)
	}, func(_ ArchiveDeltaManifest, raw []byte) error {
		segment, err := decodeDeltaPayload(raw)
		if err != nil {
			return err
		}
		return store.add(id, state, segment.Commands)
	})
	if err != nil {
		t.Fatal(err)
	}
	for len(state.Configuration) > 0 && state.Configuration[len(state.Configuration)-1].Index > cut {
		state.Configuration = state.Configuration[:len(state.Configuration)-1]
	}
	state.Index = cut
	next := store.reader()
	prefix := func() (snapshotRecord, bool, error) {
		item, ok, err := next()
		return item, ok && item.Result.Index <= cut, err
	}
	conf, err := recoverConfiguration(id, state)
	if err != nil {
		t.Fatal(err)
	}
	m := newMachine(id)
	m.semanticReplay = store
	var term uint64
	if err := replayMembershipRecords(m, state, conf.conf(), func() (snapshotRecord, bool, error) {
		item, ok, err := prefix()
		if ok {
			term = item.Result.Term
		}
		return item, ok, err
	}); err != nil {
		t.Fatal(err)
	}
	if m.applied != cut || m.transactions.archiveRetirementIndex != cut || m.transactions.activeArchive.Manifest.Version != 2 {
		t.Fatalf("позиция %d не является согласованным incremental retirement", cut)
	}
	state.Version, state.Term = deltaDependencySnapshotVersion, term
	state.Archive, state.Delta = &m.transactions.archive, &m.transactions.deltaAgreement
	state.CatalogAnchorRoot, state.DeltaRetired = m.transactions.archiveAnchor.Root, true
	state.Records = snapshotRecords(m.records)
	result, err := encodeArchiveSnapshot(state, &pb.SnapshotMetadata{
		Index: &state.Index, Term: &state.Term, ConfState: conf.conf(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func measureSemanticReplay(t *testing.T, id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader) {
	t.Helper()
	var bytes int
	var initial runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&initial)
	m, err := restoreArchiveReplay(id, snap, func(p OutcomeArchivePublication) ([]byte, error) {
		raw, err := load(p)
		bytes += len(raw)
		return raw, err
	}, false, true, func(phase string) {
		if phase != "semantic-replay.complete" {
			return
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		status, _ := os.ReadFile("/proc/self/status")
		t.Logf("index=%d logical_archive_read=%d heap_alloc=%d heap_inuse=%d heap_sys=%d allocated=%d",
			snap.GetMetadata().GetIndex(), bytes, ms.HeapAlloc, ms.HeapInuse, ms.HeapSys, ms.TotalAlloc-initial.TotalAlloc)
		var fileBytes, mapBytes int64
		entries, _ := os.ReadDir(os.TempDir())
		for _, path := range entries {
			if strings.HasPrefix(path.Name(), ".mmdb-semantic-replay-") {
				if info, err := path.Info(); err == nil {
					fileBytes = max(fileBytes, info.Size())
				}
			}
		}
		maps, _ := os.ReadFile("/proc/self/maps")
		for _, line := range strings.Split(string(maps), "\n") {
			if !strings.Contains(line, "/.mmdb-semantic-replay-") {
				continue
			}
			address, _, _ := strings.Cut(line, " ")
			from, to, ok := strings.Cut(address, "-")
			if ok {
				start, _ := strconv.ParseInt(from, 16, 64)
				end, _ := strconv.ParseInt(to, 16, 64)
				mapBytes += end - start
			}
		}
		t.Logf("temporary_replay_file=%d mmap_bytes_at_completion=%d", fileBytes, mapBytes)
		for _, line := range strings.Split(string(status), "\n") {
			name, _, _ := strings.Cut(line, ":")
			switch name {
			case "VmRSS", "VmHWM", "RssAnon", "RssFile":
				t.Log(line)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("replay до applied=%d, coverage=%d", m.applied, m.transactions.activeArchive.Manifest.Size)
}

func TestAppliedArchiveSnapshotBindsExactImage(t *testing.T) {
	id := Identity{Cluster: "test", Member: 1}
	index, term := uint64(71), uint64(3)
	snapshot := &pb.Snapshot{
		Data:     []byte("snapshot"),
		Metadata: &pb.SnapshotMetadata{Index: &index, Term: &term},
	}
	proof := &AppliedArchiveSnapshot{
		identity: id,
		snapshot: &pb.Snapshot{
			Data:     []byte("snapshot"),
			Metadata: &pb.SnapshotMetadata{Index: new(uint64), Term: new(uint64)},
		},
	}
	*proof.snapshot.Metadata.Index, *proof.snapshot.Metadata.Term = index, term
	if !proof.Matches(id, snapshot) {
		t.Fatal("proof отклонил точный snapshot")
	}
	snapshot.Data[0] = 'S'
	if proof.Matches(id, snapshot) {
		t.Fatal("proof принял другие bytes")
	}
	snapshot.Data[0] = 's'
	index++
	if proof.Matches(id, snapshot) {
		t.Fatal("proof принял другую Raft позицию")
	}
}
