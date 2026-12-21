// Package storage содержит проверяемые кандидаты хранилища P3.
package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
)

const (
	Image            = "full-image"
	Segmented        = "segmented-wal"
	Bolt             = "bbolt"
	format           = 1
	membershipFormat = 2
	maxEntry         = 1 << 20
	maxFrame         = 128 << 20
)

type state struct {
	Format     int
	Backend    string
	Generation [16]byte
	Identity   gcs.Identity
	Hard       *pb.HardState
	Snapshot   *pb.Snapshot
	Entries    []*pb.Entry
}

type view struct {
	state state
	log   *raft.MemoryStorage
}

type driver interface {
	load() (state, error)
	save(state, *gcs.Batch) error
	close() error
}

type Store struct {
	archive  gcs.SnapshotArchiveLoader
	mu       sync.Mutex
	current  atomic.Pointer[view]
	driver   driver
	lock     *os.File
	kind     string
	poisoned bool
	closed   bool
}

// Open требует подготовленного каталога. Bootstrap и restart различаются
// явно; backend не создаёт историю при открытии отсутствующего файла.
func Open(dir, kind string, bootstrap bool) (*Store, error) {
	return open(dir, kind, bootstrap, nil)
}

func open(dir, kind string, bootstrap bool, cut func(string) error) (*Store, error) {
	return openWithArchive(dir, kind, bootstrap, cut, nil, nil)
}

func OpenWithArchive(dir, kind string, load, startup gcs.SnapshotArchiveLoader) (*Store, error) {
	return openWithArchive(dir, kind, false, nil, load, startup)
}

// OpenWithArchiveCut передаёт наблюдатель существующим границам storage.
func OpenWithArchiveCut(dir, kind string, load, startup gcs.SnapshotArchiveLoader, cut func(string) error) (*Store, error) {
	return openWithArchive(dir, kind, false, cut, load, startup)
}

func openWithArchive(dir, kind string, bootstrap bool, cut func(string) error, load, startup gcs.SnapshotArchiveLoader) (*Store, error) {
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = lock.Close()
		}
	}()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, err
	}
	items, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if bootstrap && (len(items) != 1 || items[0].Name() != "lock") {
		return nil, foundation.Wrap(foundation.InvalidIdentity, "storage.bootstrap.nonempty", nil)
	}
	var d driver
	switch kind {
	case Image, Segmented:
		d = &files{dir: dir, segmented: kind == Segmented, cut: cut}
	case Bolt:
		d, err = openBolt(dir, bootstrap, cut)
	default:
		err = fmt.Errorf("неизвестный backend %q", kind)
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if !keep {
			_ = d.close()
		}
	}()
	s := state{}
	if !bootstrap {
		s, err = d.load()
		if err != nil {
			return nil, err
		}
		wantFormat := format
		if s.Identity.DynamicMembership && kind == Segmented {
			wantFormat = membershipFormat
		}
		if s.Format != wantFormat || s.Backend != kind || s.Identity.DynamicMembership && kind != Segmented {
			return nil, foundation.Wrap(foundation.IncompatibleVersion, "storage.format", nil)
		}
		if s.Generation == ([16]byte{}) || s.Identity.Cluster == "" || s.Identity.Member == 0 ||
			s.Identity.Epoch == 0 || s.Identity.Version == 0 {
			return nil, foundation.Wrap(foundation.IntegrityViolation, "storage.identity", nil)
		}
	}
	v, err := buildView(s, nil, startup)
	if err != nil {
		return nil, err
	}
	// Удаляем остатки незавершённой публикации только после полной
	// проверки CURRENT, snapshot и всей цепочки под storage lock.
	if f, ok := d.(*files); !bootstrap && ok && f.segmented {
		// После падения наблюдаемый rename CURRENT мог ещё не пройти fsync.
		if err := syncDir(f.dir); err != nil {
			return nil, err
		}
		if err := f.cleanup(false); err != nil {
			return nil, err
		}
	}
	store := &Store{archive: load, driver: d, lock: lock, kind: kind}
	store.current.Store(v)
	keep = true
	return store, nil
}

func (s *Store) PersistentCandidate() string { return s.kind }

// DeferCompactionCleanup разгружает append worker интегрированного runtime.
// Вызывается до передачи Store в Raft.
func (s *Store) DeferCompactionCleanup() {
	if f, ok := s.driver.(*files); ok && f.segmented {
		f.deferCompactionCleanup = true
	}
}

// WALSegments возвращает число файлов в опубликованном CURRENT.
func (s *Store) WALSegments() (used, limit int) {
	if f, ok := s.driver.(*files); ok && f.segmented {
		return int(f.segments.Load()), f.limit()
	}
	return 0, 0
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.driver.close(), s.lock.Close())
}

func (s *Store) Initialize(ctx context.Context, id gcs.Identity) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(ctx); err != nil {
		return err
	}
	if s.current.Load().state.Format != 0 || id.Cluster == "" || id.Member == 0 || id.Epoch == 0 || id.Version == 0 {
		return foundation.Wrap(foundation.InvalidIdentity, "storage.initialize", nil)
	}
	next := state{Format: format, Backend: s.kind, Identity: id}
	if id.DynamicMembership {
		if s.kind != Segmented {
			return foundation.Wrap(foundation.UnsupportedCapability, "storage.membership.backend", nil)
		}
		next.Format = membershipFormat
	}
	if _, err := rand.Read(next.Generation[:]); err != nil {
		return err
	}
	return s.publish(next, nil)
}

func (s *Store) available(ctx context.Context) error {
	if s.closed || s.poisoned {
		return foundation.Wrap(foundation.StorageFailure, "storage.unavailable", nil)
	}
	return ctx.Err()
}

func (s *Store) publish(next state, batch *gcs.Batch, applied ...*gcs.AppliedArchiveSnapshot) error {
	v, err := buildView(next, s.current.Load(), s.archive, applied...)
	if err != nil {
		return err
	}
	if err := s.driver.save(next, batch); err != nil {
		s.poisoned = true
		return err
	}
	s.current.Store(v)
	return nil
}

func (s *Store) Save(ctx context.Context, batch gcs.Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(ctx); err != nil {
		return err
	}
	next, err := splice(s.current.Load().state, batch)
	if err != nil {
		return err
	}
	return s.publish(next, &batch)
}

func (s *Store) Compact(ctx context.Context, snap *pb.Snapshot) error {
	return s.compact(ctx, snap)
}

func (s *Store) CompactAppliedArchive(ctx context.Context, snap *pb.Snapshot, proof *gcs.AppliedArchiveSnapshot) error {
	return s.compact(ctx, snap, proof)
}

func (s *Store) compact(ctx context.Context, snap *pb.Snapshot, applied ...*gcs.AppliedArchiveSnapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.available(ctx); err != nil {
		return err
	}
	if raft.IsEmptySnap(snap) {
		return fmt.Errorf("пустое состояние compaction")
	}
	current := s.current.Load()
	next := current.state
	index := snap.GetMetadata().GetIndex()
	term, err := current.log.Term(index)
	if err != nil || term != snap.GetMetadata().GetTerm() || index > next.Hard.GetCommit() || index < current.state.Snapshot.GetMetadata().GetIndex() {
		return fmt.Errorf("недопустимая позиция compaction %d", index)
	}
	base := next.Snapshot.GetMetadata().GetIndex()
	next.Snapshot = proto.CloneOf(snap)
	next.Entries = append([]*pb.Entry(nil), next.Entries[index-base:]...)
	return s.publish(next, nil, applied...)
}

func (s *Store) Identity() (gcs.Identity, error) { return s.current.Load().state.Identity, nil }
func (s *Store) InitialState() (*pb.HardState, *pb.ConfState, error) {
	v := s.current.Load()
	hs, _, err := v.log.InitialState()
	if v.state.Format == 0 {
		return hs, nil, err
	}
	vs := v.state.Identity.Voters
	if v.state.Identity.DynamicMembership {
		if conf := v.state.Snapshot.GetMetadata().GetConfState(); conf != nil {
			return proto.CloneOf(hs), proto.CloneOf(conf), err
		}
		if !slices.Contains(vs[:], v.state.Identity.Member) {
			return proto.CloneOf(hs), &pb.ConfState{}, err
		}
	}
	return proto.CloneOf(hs), &pb.ConfState{Voters: []uint64{uint64(vs[0]), uint64(vs[1]), uint64(vs[2])}}, err
}
func (s *Store) Entries(lo, hi, max uint64) ([]*pb.Entry, error) {
	return s.current.Load().log.Entries(lo, hi, max)
}
func (s *Store) Term(idx uint64) (uint64, error) { return s.current.Load().log.Term(idx) }
func (s *Store) FirstIndex() (uint64, error)     { return s.current.Load().log.FirstIndex() }
func (s *Store) LastIndex() (uint64, error)      { return s.current.Load().log.LastIndex() }
func (s *Store) Snapshot() (*pb.Snapshot, error) { return s.current.Load().log.Snapshot() }

func encode(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(data) > maxFrame-sha256.Size {
		return nil, fmt.Errorf("превышен лимит storage frame")
	}
	sum := sha256.Sum256(data)
	return append(sum[:], data...), nil
}
func decode(data []byte, value any) error {
	if len(data) < sha256.Size || len(data) > maxFrame || sha256.Sum256(data[sha256.Size:]) != [sha256.Size]byte(data[:sha256.Size]) {
		return foundation.Wrap(foundation.IntegrityViolation, "storage.checksum", nil)
	}
	return json.Unmarshal(data[sha256.Size:], value)
}

// ValidateOffline проверяет существующий WAL и snapshot без cleanup и записи.
func ValidateOffline(dir string, id gcs.Identity, archive gcs.SnapshotArchiveLoader) error {
	return validateOffline(dir, id, archive, nil, 0)
}

// ValidateOfflineWindow дополнительно проверяет согласованное окно остановки.
func ValidateOfflineWindow(dir string, id gcs.Identity, archive gcs.SnapshotArchiveLoader, lease gcs.MaintenanceLease, release uint64) error {
	return validateOffline(dir, id, archive, &lease, release)
}

func validateOffline(dir string, id gcs.Identity, archive gcs.SnapshotArchiveLoader, lease *gcs.MaintenanceLease, release uint64) error {
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	f := &files{dir: dir, segmented: true}
	current, err := f.load()
	if err != nil {
		return err
	}
	want := format
	if id.DynamicMembership {
		want = membershipFormat
	}
	if current.Identity != id || current.Format != want || current.Backend != Segmented ||
		current.Generation == ([16]byte{}) {
		return foundation.Wrap(foundation.IncompatibleVersion, "storage.upgrade.identity", nil)
	}
	_, err = buildView(current, nil, archive)
	if err != nil || lease == nil {
		return err
	}
	return gcs.ValidateOfflineWindow(id, current.Snapshot, current.Entries, current.Hard.GetCommit(), archive, *lease, release)
}
