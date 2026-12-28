package gcs

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// Дисковый индекс производен от проверенного сегмента. При первой загрузке
// поколения в процессе индекс строится заново, включая все secondary keys.
var archiveIndexBucket = []byte("outcome-archive-v1")

func archiveIndexKey(kind byte, key string) []byte {
	return append([]byte{kind}, key...)
}

func archiveSequenceKey(sequence uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{'s'}, sequence)
}

func BuildOutcomeArchiveDisk(dir string, data []byte, expected OutcomeArchiveManifest) (*OutcomeArchiveIndex, error) {
	return BuildOutcomeArchiveDiskObserved(dir, data, expected, nil)
}

func BuildOutcomeArchiveDiskObserved(dir string, data []byte, expected OutcomeArchiveManifest, observe func(string) error) (*OutcomeArchiveIndex, error) {
	segment, manifest, err := decodeOutcomeArchive(data)
	if err != nil {
		return nil, err
	}
	if manifest != expected {
		return nil, fmt.Errorf("archive index не соответствует согласованному manifest")
	}
	return buildOutcomeArchiveDisk(dir, observe, func(add func(outcomeArchive) error) (OutcomeArchiveManifest, error) {
		return manifest, add(segment)
	})
}

// BuildArchiveDeltaCandidateDisk строит проверочный индекс первого перехода
// из двух immutable объектов. Индекс не обслуживает authoritative lookup.
func BuildArchiveDeltaCandidateDisk(dir string, anchor ArchiveAnchor, anchorBytes []byte, expected ArchiveDeltaManifest, deltaBytes []byte, load ...func(string) ([]byte, error)) error {
	candidate, err := os.MkdirTemp(dir, "candidate-")
	if err != nil {
		return err
	}
	_, err = BuildArchiveDeltaDisk(candidate, anchor, anchorBytes, expected, deltaBytes, load...)
	return errors.Join(err, os.RemoveAll(candidate))
}

func BuildArchiveDeltaDisk(dir string, anchor ArchiveAnchor, anchorBytes []byte, expected ArchiveDeltaManifest, deltaBytes []byte, load ...func(string) ([]byte, error)) (*OutcomeArchiveIndex, error) {
	base, baseManifest, err := decodeOutcomeArchive(anchorBytes)
	if err != nil || baseManifest != anchor.Publication.Manifest {
		return nil, fmt.Errorf("неверный anchor для индекса delta")
	}
	actual, err := ValidateArchiveDelta(deltaBytes)
	if err != nil || actual != expected {
		return nil, fmt.Errorf("неверный digest для индекса delta")
	}
	var reader func(string) ([]byte, error)
	if len(load) != 0 {
		reader = load[0]
	}
	return buildOutcomeArchiveDisk(dir, nil, func(add func(outcomeArchive) error) (OutcomeArchiveManifest, error) {
		indexManifest := actual.Segment
		indexManifest.Version, indexManifest.Digest = 2, actual.Digest
		indexManifest.Transactions, indexManifest.Commands, indexManifest.Size = baseManifest.Transactions, baseManifest.Commands, baseManifest.Size
		if err := add(base); err != nil {
			return OutcomeArchiveManifest{}, err
		}
		err := VisitArchiveDeltaChain(anchor.Root, deltaBytes, reader, func(meta ArchiveDeltaManifest, data []byte) error {
			if meta.Segment.Cluster != baseManifest.Cluster || meta.Segment.RetirementIndex <= baseManifest.RetirementIndex ||
				meta.Segment.Through <= baseManifest.Through {
				return fmt.Errorf("граница delta не продолжает anchor")
			}
			segment, err := decodeDeltaPayload(data)
			if err != nil {
				return err
			}
			indexManifest.Transactions += len(segment.Transactions)
			indexManifest.Commands += len(segment.Commands)
			indexManifest.Size += len(data)
			return add(segment)
		})
		return indexManifest, err
	})
}

const archiveIndexBatchRecords = 256

func buildOutcomeArchiveDisk(dir string, observe func(string) error, fill func(func(outcomeArchive) error) (OutcomeArchiveManifest, error)) (*OutcomeArchiveIndex, error) {
	candidate, err := os.CreateTemp(dir, ".archive-index-")
	if err != nil {
		return nil, err
	}
	defer os.Remove(candidate.Name())
	if err := candidate.Close(); err != nil {
		return nil, err
	}
	db, err := bolt.Open(candidate.Name(), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket(archiveIndexBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	manifest, writeErr := fill(func(segment outcomeArchive) error {
		return writeArchiveIndexSegment(db, segment)
	})
	if writeErr == nil {
		writeErr = db.Update(func(tx *bolt.Tx) error {
			if err := putArchiveIndexRecord(tx.Bucket(archiveIndexBucket), []byte("manifest"), manifest); err != nil {
				return err
			}
			if observe != nil {
				return observe("archive.index-transaction")
			}
			return nil
		})
	}
	closeErr := db.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	digest, err := archiveIndexDigest(candidate.Name())
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(candidate.Name())
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, manifest.Digest+".index-v1")
	if err := os.Rename(candidate.Name(), path); err != nil {
		return nil, err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return nil, err
	}
	return sealPublishedArchive(path, info, manifest, digest)
}

// До публикации связываем материал с проверенным исходным digest.
// Идентичность для всех readers устанавливается один раз по конечному имени
// после fsync каталога. Повторно привязывать уже установленный индекс нельзя.
func sealPublishedArchive(path string, candidate os.FileInfo, manifest OutcomeArchiveManifest, digest [32]byte) (*OutcomeArchiveIndex, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode() != candidate.Mode() || info.Size() != candidate.Size() || !info.ModTime().Equal(candidate.ModTime()) {
		return nil, &ArchiveValidationError{Reason: "publication_metadata_mismatch", Source: "publication", Path: path, Expected: manifest, ExpectedSize: candidate.Size(), ActualSize: info.Size(), ExpectedMtime: candidate.ModTime().UnixNano(), ActualMtime: info.ModTime().UnixNano()}
	}
	d := &archiveDiskIndex{path: path, info: info, manifest: manifest, digest: digest}
	if err = d.verify(); err != nil {
		var cause *archiveIndexError
		reason := "seal_mismatch"
		if errors.As(err, &cause) {
			reason = cause.stage
		}
		return nil, errors.Join(&ArchiveValidationError{Reason: reason, Source: "publication", Path: path, Expected: manifest}, err)
	}
	return &OutcomeArchiveIndex{disk: d}, nil
}

// Индекс остаётся под временным именем до записи полного manifest.
func writeArchiveIndexSegment(db *bolt.DB, segment outcomeArchive) error {
	for records := range slices.Chunk(segment.Transactions, archiveIndexBatchRecords) {
		if err := db.Update(func(tx *bolt.Tx) error {
			return emitArchiveIndexRecords(records, nil, func(key []byte, value any) error {
				return putArchiveIndexRecord(tx.Bucket(archiveIndexBucket), key, value)
			})
		}); err != nil {
			return err
		}
	}
	for records := range slices.Chunk(segment.Commands, archiveIndexBatchRecords) {
		if err := db.Update(func(tx *bolt.Tx) error {
			return emitArchiveIndexRecords(nil, records, func(key []byte, value any) error {
				return putArchiveIndexRecord(tx.Bucket(archiveIndexBucket), key, value)
			})
		}); err != nil {
			return err
		}
	}
	if segment.ledger != nil {
		for batch := range slices.Chunk(segment.ledger.Certificates, archiveIndexBatchRecords) {
			if err := writeArchiveLedgerBatch(db, checkpointLedger{Certificates: batch}); err != nil {
				return err
			}
		}
		for batch := range slices.Chunk(segment.ledger.Retirements, archiveIndexBatchRecords) {
			if err := writeArchiveLedgerBatch(db, checkpointLedger{Retirements: batch}); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeArchiveLedgerBatch(db *bolt.DB, ledger checkpointLedger) error {
	return db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(archiveIndexBucket)
		return ledger.emit(func(key []byte, value any) error {
			return putArchiveIndexRecord(bucket, key, value)
		})
	})
}

func emitArchiveSegmentIndex(segment outcomeArchive, put func([]byte, any) error) error {
	if err := emitArchiveIndexRecords(segment.Transactions, segment.Commands, put); err != nil {
		return err
	}
	return segment.ledger.emit(put)
}

func emitArchiveIndexRecords(transactions []transactionRecord, commands []snapshotRecord, put func([]byte, any) error) error {
	for _, r := range transactions {
		if err := put(archiveIndexKey('t', string(r.ID)), r); err != nil {
			return err
		}
		key, err := json.Marshal(r.Key)
		if err != nil {
			return err
		}
		if err := put(archiveIndexKey('k', string(key)), r.ID); err != nil {
			return err
		}
		if r.Sequence != 0 {
			if err := put(archiveSequenceKey(r.Sequence), r.ID); err != nil {
				return err
			}
		}
	}
	for _, r := range commands {
		if err := put(archiveIndexKey('c', string(r.Command.ID)), r); err != nil {
			return err
		}
	}
	return nil
}

func putArchiveIndexRecord(b *bolt.Bucket, key []byte, value any) error {
	if b.Get(key) != nil {
		return fmt.Errorf("повтор exact identity в покрытии archive index")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.Put(key, raw)
}

// archiveIndexError помечает этап локальной проверки для диагностики fail-closed.
type archiveIndexError struct {
	stage string
	cause error
}

func (e *archiveIndexError) Error() string { return e.stage + ": " + e.cause.Error() }
func (e *archiveIndexError) Unwrap() error { return e.cause }

type archiveDiskIndex struct {
	path     string
	info     os.FileInfo
	manifest OutcomeArchiveManifest
	digest   [32]byte
	retired  atomic.Bool
}

// RetireDerivedGeneration передаёт очистке только поколение с другим
// base. Все incremental scopes одного поколения удерживают тот же base.
// Вызывающий публикует и синхронизирует successor до этого вызова.
func (i *OutcomeArchiveIndex) RetireDerivedGeneration(successor *OutcomeArchiveIndex, reclaim func(string)) {
	if i == nil || i.disk == nil || successor == nil || successor.disk == nil ||
		i.disk == successor.disk || filepath.Dir(i.disk.path) == filepath.Dir(successor.disk.path) ||
		!successor.Usable() || !i.disk.retired.CompareAndSwap(false, true) {
		return
	}
	runtime.AddCleanup(i.disk, reclaim, filepath.Dir(i.disk.path))
}

func (d *archiveDiskIndex) current() bool {
	return d.validateStat("base") == nil
}

func archiveIndexDigest(path string) (sum [32]byte, err error) {
	file, err := os.Open(path)
	if err != nil {
		return sum, err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return sum, err
	}
	copy(sum[:], digest.Sum(nil))
	return sum, nil
}

func (d *archiveDiskIndex) baseView(fn func(*bolt.Bucket) error) error {
	if err := d.verify(); err != nil {
		return err
	}
	return d.openBaseView(fn)
}

func (d *archiveDiskIndex) verify() error {
	if !d.current() {
		return &archiveIndexError{"seal-stat", fmt.Errorf("archive index изменён или отсутствует")}
	}
	// Проверяем именно индекс, заново построенный из verified archive.
	// При чтении digest не заменяет проверку покрытия исходного сегмента.
	digest, err := archiveIndexDigest(d.path)
	if err != nil {
		return &archiveIndexError{"seal-read", err}
	}
	if !d.current() {
		return &archiveIndexError{"seal-stat", fmt.Errorf("archive index изменён при чтении digest")}
	}
	if digest != d.digest {
		return &archiveIndexError{"seal-digest", fmt.Errorf("archive index повреждён")}
	}
	return nil
}

func (d *archiveDiskIndex) openView(fn func(*bolt.Tx) error) error {
	defer runtime.KeepAlive(d)
	if !d.current() {
		return &archiveIndexError{"seal-stat", fmt.Errorf("archive index изменён или отсутствует")}
	}
	db, err := bolt.Open(d.path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return &archiveIndexError{"bolt-open", err}
	}
	defer db.Close()
	if !d.current() {
		return &archiveIndexError{"seal-stat", fmt.Errorf("archive index изменён во время открытия")}
	}
	return db.View(fn)
}

func (d *archiveDiskIndex) openBaseView(fn func(*bolt.Bucket) error) error {
	return d.openView(func(tx *bolt.Tx) error {
		b := tx.Bucket(archiveIndexBucket)
		var manifest OutcomeArchiveManifest
		if b == nil || json.Unmarshal(b.Get([]byte("manifest")), &manifest) != nil || manifest != d.manifest {
			return &archiveIndexError{"base-manifest", fmt.Errorf("archive index не соответствует manifest")}
		}
		return fn(b)
	})
}

func readIndexRecord[T any](b archiveIndexView, key []byte, out *T) (bool, error) {
	raw := b.Get(key)
	if raw == nil {
		return false, nil
	}
	return true, json.Unmarshal(raw, out)
}

func (i *OutcomeArchiveIndex) usable() bool {
	defer runtime.KeepAlive(i)
	return i != nil && (i.disk == nil || i.disk.current()) && (i.scope == nil || i.scope.current())
}

// Usable проверяет, что производный файл не был заменён с момента построения.
func (i *OutcomeArchiveIndex) Usable() bool { return i.usable() }

// MatchesManifest используется до установки производной projection.
func (i *OutcomeArchiveIndex) MatchesManifest(expected OutcomeArchiveManifest) bool {
	return i.ValidateManifest(expected) == nil
}

func readArchiveIndexTransaction(b archiveIndexView, id protocol.TransactionID) (transactionRecord, bool, error) {
	var r transactionRecord
	found, err := readIndexRecord(b, archiveIndexKey('t', string(id)), &r)
	if found && err == nil && r.ID != id {
		err = fmt.Errorf("несовместимая identity archive index")
	}
	return r, found, err
}

func (i *OutcomeArchiveIndex) resolveID(id protocol.TransactionID) (r transactionRecord, found bool, err error) {
	if i.disk == nil && i.replayDisk == nil {
		r, found = i.transactions[id]
		return
	}
	err = i.diskView(func(b archiveIndexView) error {
		var readErr error
		r, found, readErr = readArchiveIndexTransaction(b, id)
		return readErr
	})
	return
}

func (i *OutcomeArchiveIndex) resolveLookup(scope TransactionScope, key string, id protocol.TransactionID) (r transactionRecord, found bool, err error) {
	if key == "" || i.disk == nil && i.replayDisk == nil {
		if key != "" {
			id = i.keys[TransactionKey{Scope: scope, Key: key}]
		}
		r, found, err = i.resolveID(id)
		return r, found && r.Key.Scope == scope && (key == "" || r.Key.Key == key), err
	}
	k, err := json.Marshal(TransactionKey{Scope: scope, Key: key})
	if err != nil {
		return r, false, err
	}
	err = i.diskView(func(b archiveIndexView) error {
		bound, readErr := readIndexRecord(b, archiveIndexKey('k', string(k)), &id)
		if readErr != nil || !bound {
			return readErr
		}
		r, found, readErr = readArchiveIndexTransaction(b, id)
		if readErr == nil && (!found || r.Key.Scope != scope || r.Key.Key != key) {
			return fmt.Errorf("archive index содержит неполную привязку K5")
		}
		return readErr
	})
	return
}

func (i *OutcomeArchiveIndex) resolveSequence(seq uint64) (r transactionRecord, found bool, err error) {
	if i.disk == nil && i.replayDisk == nil {
		return i.resolveID(i.sequences[seq])
	}
	err = i.diskView(func(b archiveIndexView) error {
		var readErr error
		r, found, readErr = readArchiveIndexSequence(b, seq)
		return readErr
	})
	return
}

func readArchiveIndexSequence(b archiveIndexView, seq uint64) (r transactionRecord, found bool, err error) {
	var id protocol.TransactionID
	bound, readErr := readIndexRecord(b, archiveSequenceKey(seq), &id)
	if readErr != nil || !bound {
		return r, false, readErr
	}
	r, found, readErr = readArchiveIndexTransaction(b, id)
	if readErr == nil && (!found || r.Sequence != seq) {
		return r, false, fmt.Errorf("archive index содержит неполную привязку sequence")
	}
	return r, found, readErr
}

func readArchiveIndexCommand(b archiveIndexView, id CommandID) (record, bool, error) {
	var r snapshotRecord
	found, err := readIndexRecord(b, archiveIndexKey('c', string(id)), &r)
	if err == nil && found && (r.Command.ID != id || r.Result.ID != id) {
		err = fmt.Errorf("archive index содержит неверную command identity")
	}
	return record{command: r.Command, result: r.Result, summary: r.Summary}, found, err
}

func (i *OutcomeArchiveIndex) resolveCommand(id CommandID) (r record, found bool, err error) {
	if i.disk == nil && i.replayDisk == nil {
		r, found = i.commands[id]
		return
	}
	err = i.diskView(func(b archiveIndexView) error {
		var readErr error
		r, found, readErr = readArchiveIndexCommand(b, id)
		return readErr
	})
	return
}

// resolveApply проверяет command identity, transaction binding и archived
// RetireMWS identity в одном scope. Exact replay команды имеет приоритет.
func (i *OutcomeArchiveIndex) resolveApply(id CommandID, tx protocol.TransactionID, operation string, kind TransactionOperation) (
	original record, found bool, archived *transactionRecord, retiredOperation bool, err error) {
	if i.disk == nil && i.replayDisk == nil {
		original, found = i.commands[id]
		if !found && tx != "" {
			if r, ok := i.transactions[tx]; ok {
				archived = &r
			}
		}
		if !found && operation != "" {
			for _, r := range i.retirements {
				if r.Operation == operation {
					retiredOperation = true
					break
				}
			}
		}
		return
	}
	measure := beginArchiveApplyMeasurement(kind)
	err = i.diskViewMeasured(measure, func(b archiveIndexView) error {
		var err error
		measure.point()
		original, found, err = readArchiveIndexCommand(b, id)
		if err != nil || found {
			return err
		}
		if operation != "" {
			measure.point()
			retiredOperation = b.Get(archiveIndexKey('o', operation)) != nil
		}
		if tx != "" {
			measure.point()
			r, ok, err := readArchiveIndexTransaction(b, tx)
			if ok && err == nil {
				archived = &r
			}
			return err
		}
		return nil
	})
	measure.finish(err)
	return
}

// visitTransactions проверяет готовый индекс один раз на согласованный recovery view.
func (i *OutcomeArchiveIndex) visitTransactions(visit func(transactionRecord) error) error {
	if i.disk == nil && i.replayDisk == nil {
		for _, record := range i.transactions {
			if err := visit(record); err != nil {
				return err
			}
		}
		return nil
	}
	err := i.diskView(func(b archiveIndexView) error {
		return b.each('t', func(value []byte) error {
			var record transactionRecord
			if err := json.Unmarshal(value, &record); err != nil {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.archive_record", err)
			}
			return visit(record)
		})
	})
	return err
}
