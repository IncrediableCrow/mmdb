package gcs

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	archiveSuffixRecords = []byte("outcome-archive-index-v2")
	archiveSuffixScopes  = []byte("outcome-archive-scopes-v2")
	archiveSuffixHead    = []byte("head")
)

type archiveIndexView interface {
	Get([]byte) []byte
	each(byte, func([]byte) error) error
}

type archiveScopedView struct {
	base, suffix *bolt.Bucket
	position     uint64
}

func (v archiveScopedView) Get(key []byte) []byte {
	if v.suffix != nil {
		if raw := v.suffix.Get(key); len(raw) >= 8 && binary.BigEndian.Uint64(raw) <= v.position {
			return raw[8:]
		}
	}
	return v.base.Get(key)
}

func (v archiveScopedView) each(kind byte, visit func([]byte) error) error {
	c := v.base.Cursor()
	for k, raw := c.Seek([]byte{kind}); len(k) != 0 && k[0] == kind; k, raw = c.Next() {
		if err := visit(raw); err != nil {
			return err
		}
	}
	if v.suffix != nil {
		c = v.suffix.Cursor()
		for k, raw := c.Seek([]byte{kind}); len(k) != 0 && k[0] == kind; k, raw = c.Next() {
			if len(raw) < 8 {
				return fmt.Errorf("повреждена запись incremental index")
			}
			if binary.BigEndian.Uint64(raw) <= v.position {
				if err := visit(raw[8:]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ArchiveIndexAppendStats разделяет логические записи и статистику bbolt.
type ArchiveIndexAppendStats struct {
	IndexedKeys, LogicalBytes       int
	FileBytesBefore, FileBytesAfter int64
	PageBytesAllocated, BoltWrites  int64
}

type incrementalArchiveScope struct {
	file     *incrementalArchiveFile
	manifest OutcomeArchiveManifest
	position uint64
	stats    ArchiveIndexAppendStats
}

type incrementalArchiveFile struct {
	mu   sync.RWMutex
	seal *archiveDiskIndex
	head incrementalArchiveScope
}

type incrementalArchiveMarker struct {
	Format      uint32
	Predecessor string
	Manifest    OutcomeArchiveManifest
	Position    uint64
}

func (s *incrementalArchiveScope) current() bool {
	s.file.mu.RLock()
	defer s.file.mu.RUnlock()
	return s.file.seal.current()
}

func (i *OutcomeArchiveIndex) diskView(fn func(archiveIndexView) error) error {
	return i.diskViewMeasured(nil, fn)
}

func (i *OutcomeArchiveIndex) diskViewMeasured(measure *archiveApplyMeasurement, fn func(archiveIndexView) error) error {
	defer runtime.KeepAlive(i)
	if i.replayDisk != nil {
		return i.replayDisk.archiveView(fn)
	}
	return i.disk.baseView(func(base *bolt.Bucket) error {
		measure.verified(i.disk.info.Size())
		if i.scope == nil {
			return fn(archiveScopedView{base: base})
		}
		s := i.scope
		s.file.mu.RLock()
		defer s.file.mu.RUnlock()
		return s.file.read(func(tx *bolt.Tx) error {
			measure.verified(s.file.seal.info.Size())
			return s.view(tx, base, fn)
		})
	})
}

func (s *incrementalArchiveScope) view(tx *bolt.Tx, base *bolt.Bucket, fn func(archiveIndexView) error) error {
	markers, records := tx.Bucket(archiveSuffixScopes), tx.Bucket(archiveSuffixRecords)
	var marker incrementalArchiveMarker
	if markers == nil || records == nil ||
		json.Unmarshal(markers.Get([]byte(s.manifest.Digest)), &marker) != nil ||
		marker.Format != 2 || marker.Manifest != s.manifest || marker.Position != s.position {
		return &archiveIndexError{"suffix-manifest", fmt.Errorf("incremental index не соответствует archive scope")}
	}
	return fn(archiveScopedView{base, records, s.position})
}

func (f *incrementalArchiveFile) read(fn func(*bolt.Tx) error) error {
	if err := f.verify(); err != nil {
		return err
	}
	return f.seal.openView(fn)
}

func (f *incrementalArchiveFile) verify() error {
	return f.seal.verify()
}

func (i *OutcomeArchiveIndex) deltaExtension(anchorRoot string, expected ArchiveDeltaManifest, raw []byte) (outcomeArchive, OutcomeArchiveManifest, error) {
	var zero OutcomeArchiveManifest
	if i == nil || i.disk == nil {
		return outcomeArchive{}, zero, fmt.Errorf("отсутствует дисковый predecessor index")
	}
	prior := i.disk.manifest
	if i.scope != nil {
		prior = i.scope.manifest
	}
	predecessor := prior.Digest
	if prior.Version == 1 {
		predecessor = anchorRoot
	}
	if expected.Predecessor != predecessor || expected.Segment.Cluster != prior.Cluster ||
		expected.Segment.Through <= prior.Through || expected.Segment.RetirementIndex <= prior.RetirementIndex {
		return outcomeArchive{}, zero, fmt.Errorf("delta не продолжает predecessor index")
	}
	actual, err := ValidateArchiveDelta(raw)
	if err != nil || actual != expected {
		return outcomeArchive{}, zero, fmt.Errorf("delta не соответствует согласованному manifest")
	}
	segment, err := decodeDeltaPayload(raw)
	next := actual.Segment
	next.Version, next.Digest = 2, actual.Digest
	next.Transactions += prior.Transactions
	next.Commands += prior.Commands
	next.Size = prior.Size + len(raw)
	if err != nil {
		return outcomeArchive{}, zero, err
	}
	return segment, next, checkArchiveIndexDeltaBytes(segment)
}

func checkArchiveIndexDeltaBytes(segment outcomeArchive) error {
	// Канонический delta уже ограничен по байтам. Отдельно ограничиваем
	// сериализованные записи вместе со всеми secondary keys.
	const maxIndexedDeltaBytes = 4 * MaxOutcomeArchiveBytes
	var size int
	return emitArchiveSegmentIndex(segment, func(key []byte, value any) error {
		encoded, err := json.Marshal(value)
		size += len(key) + 8 + len(encoded)
		if size > maxIndexedDeltaBytes {
			return fmt.Errorf("delta превышает байтовый бюджет incremental index")
		}
		return err
	})
}

// CanExtendArchiveIndex проверяет наличие локального predecessor для delta.
func (i *OutcomeArchiveIndex) CanExtendArchiveIndex(anchor ArchiveAnchorRef, delta ArchiveDeltaManifest) bool {
	if !i.usable() || i.disk == nil {
		return false
	}
	if i.scope != nil {
		return i.scope.manifest.Digest == delta.Predecessor
	}
	if i.disk.manifest.Version == 1 {
		return i.disk.manifest == anchor.Manifest && anchor.Root == delta.Predecessor
	}
	return i.disk.manifest.Digest == delta.Predecessor
}

// CheckArchiveIndexDelta проверяет новые ключи перед durable ACK без построения индекса кандидата.
func (i *OutcomeArchiveIndex) CheckArchiveIndexDelta(anchorRoot string, expected ArchiveDeltaManifest, raw []byte) error {
	segment, _, err := i.deltaExtension(anchorRoot, expected, raw)
	if err != nil {
		return err
	}
	return i.diskView(func(v archiveIndexView) error {
		return emitArchiveSegmentIndex(segment, func(key []byte, _ any) error {
			if v.Get(key) != nil {
				return fmt.Errorf("delta конфликтует с exact predecessor index")
			}
			return nil
		})
	})
}

// AppendStats возвращает локальные измерения подготовки scope.
func (i *OutcomeArchiveIndex) AppendStats() ArchiveIndexAppendStats {
	if i.scope == nil {
		return ArchiveIndexAppendStats{}
	}
	return i.scope.stats
}

// ExtendArchiveIndex добавляет один ограниченный immutable delta одной транзакцией.
// Ранее выданные представления продолжают читать только свою позицию.
func (i *OutcomeArchiveIndex) ExtendArchiveIndex(pub OutcomeArchivePublication, raw []byte, observe func(string)) (*OutcomeArchiveIndex, error) {
	defer runtime.KeepAlive(i)
	if !i.CanExtendArchiveIndex(pub.Anchor, pub.Delta) {
		return nil, fmt.Errorf("неверный predecessor для incremental index")
	}
	segment, next, err := i.deltaExtension(pub.Anchor.Root, pub.Delta, raw)
	if err != nil {
		return nil, err
	}
	if next != pub.Manifest {
		return nil, fmt.Errorf("incremental index не соответствует exact coverage")
	}
	f := &incrementalArchiveFile{}
	position := uint64(0)
	if i.scope != nil {
		f, position = i.scope.file, i.scope.position
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var path string
	var stats ArchiveIndexAppendStats
	if f.seal == nil {
		file, err := os.CreateTemp(filepath.Dir(i.disk.path), "archive-suffix-*.index-v2")
		if err != nil {
			return nil, err
		}
		path = file.Name()
		if err := file.Close(); err != nil {
			_ = os.Remove(path)
			return nil, err
		}
		defer func() {
			if f.seal == nil {
				_ = os.Remove(path)
			}
		}()
	} else {
		if f.head.position != position || f.head.manifest != i.scope.manifest {
			return nil, fmt.Errorf("incremental index уже имеет другой successor")
		}
		if err := f.verify(); err != nil {
			return nil, err
		}
		path = f.seal.path
		stats.FileBytesBefore = f.seal.info.Size()
	}

	if position == ^uint64(0) {
		return nil, fmt.Errorf("переполнение позиции incremental index")
	}
	marker := incrementalArchiveMarker{2, pub.Delta.Predecessor, next, position + 1}
	err = i.disk.baseView(func(base *bolt.Bucket) error {
		db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			return err
		}
		updateErr := db.Update(func(tx *bolt.Tx) error {
			records, err := tx.CreateBucketIfNotExists(archiveSuffixRecords)
			if err != nil {
				return err
			}
			scopes, err := tx.CreateBucketIfNotExists(archiveSuffixScopes)
			if err != nil {
				return err
			}
			if position != 0 && string(scopes.Get(archiveSuffixHead)) != marker.Predecessor {
				return fmt.Errorf("неверный durable predecessor incremental index")
			}
			if err := emitArchiveSegmentIndex(segment, func(key []byte, value any) error {
				if base.Get(key) != nil || records.Get(key) != nil {
					return fmt.Errorf("delta конфликтует с exact predecessor index")
				}
				encoded, err := json.Marshal(value)
				if err != nil {
					return err
				}
				stats.IndexedKeys++
				stats.LogicalBytes += len(key) + 8 + len(encoded)
				return records.Put(key, append(binary.BigEndian.AppendUint64(nil, marker.Position), encoded...))
			}); err != nil {
				return err
			}
			if err := putArchiveIndexRecord(scopes, []byte(next.Digest), marker); err != nil {
				return err
			}
			if err := scopes.Put(archiveSuffixHead, []byte(next.Digest)); err != nil {
				return err
			}
			if observe != nil {
				observe("archive-delta.incremental-transaction")
			}
			return nil
		})
		measurement := db.Stats()
		stats.PageBytesAllocated = measurement.TxStats.GetPageAlloc()
		stats.BoltWrites = measurement.TxStats.GetWrite()
		closeErr := db.Close()
		if updateErr != nil {
			return updateErr
		}
		return closeErr
	})
	if err != nil {
		return nil, err
	}
	digest, err := archiveIndexDigest(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if position == 0 {
		directory, err := os.Open(filepath.Dir(path))
		if err != nil {
			return nil, err
		}
		err = directory.Sync()
		_ = directory.Close()
		if err != nil {
			return nil, err
		}
	}
	f.seal = &archiveDiskIndex{path: path, info: info, digest: digest}
	stats.FileBytesAfter = info.Size()
	f.head = incrementalArchiveScope{file: f, manifest: next, position: marker.Position, stats: stats}
	scope := f.head
	if observe != nil {
		observe("archive-delta.incremental-complete")
	}
	return &OutcomeArchiveIndex{disk: i.disk, scope: &scope}, nil
}
