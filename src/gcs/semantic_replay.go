package gcs

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	bolt "go.etcd.io/bbolt"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	replayOrder = []byte("replay-order-v1")
	replayIDs   = []byte("replay-identities-v1")
)

type snapshotReplayStore struct {
	db       *bolt.DB
	path     string
	observer func(string)
}

func (s *snapshotReplayStore) close() error {
	return errors.Join(s.db.Close(), os.Remove(s.path))
}

func openSnapshotReplayStore(observer func(string)) (*snapshotReplayStore, error) {
	f, err := os.CreateTemp("", ".mmdb-semantic-replay-")
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return nil, err
	}
	db, err := bolt.Open(f.Name(), 0600, &bolt.Options{NoSync: true})
	if err != nil {
		_ = os.Remove(f.Name())
		return nil, err
	}
	store := &snapshotReplayStore{db, f.Name(), observer}
	// Новый сеанс всегда создаёт собственную базу; архивные исходы
	// разрешаются только после полного воспроизведения команд.
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{replayOrder, replayIDs, archiveIndexBucket} {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = store.close()
		return nil, err
	}
	return store, nil
}

func (s *snapshotReplayStore) observe(phase string) {
	if s.observer != nil {
		s.observer(phase)
	}
}

// Очередь сравнивает ID независимо от порядка Raft. В каждом вызове
// удерживается один ранее проверенный immutable объект или сам snapshot.
func (s *snapshotReplayStore) add(id Identity, state snapshotState, records []snapshotRecord) error {
	const maxBatchBytes = 1 << 20
	for start := 0; start < len(records); {
		if err := s.db.Update(func(tx *bolt.Tx) error {
			order, ids := tx.Bucket(replayOrder), tx.Bucket(replayIDs)
			used := 0
			for n := 0; start < len(records) && n < archiveIndexBatchRecords; n++ {
				item := records[start]
				if err := validateSnapshotRecord(id, state, item, ""); err != nil {
					return err
				}
				raw, err := json.Marshal(item)
				if err != nil {
					return err
				}
				key := binary.BigEndian.AppendUint64(nil, item.Result.Index)
				cost := len(raw) + len(key) + len(item.Command.ID)
				if used > 0 && used+cost > maxBatchBytes {
					break
				}
				if order.Get(key) != nil || ids.Get([]byte(item.Command.ID)) != nil {
					return fmt.Errorf("повтор команды или Raft позиции в replay")
				}
				if err := order.Put(key, raw); err != nil {
					return err
				}
				if err := ids.Put([]byte(item.Command.ID), key); err != nil {
					return err
				}
				used += cost
				start++
			}
			s.observe("semantic-replay.transaction")
			return nil
		}); err != nil {
			return err
		}
		s.observe("semantic-replay.batch")
	}
	return nil
}

func (s *snapshotReplayStore) reader() snapshotRecordReader {
	var position uint64
	return func() (item snapshotRecord, ok bool, err error) {
		if position == ^uint64(0) {
			return
		}
		err = s.db.View(func(tx *bolt.Tx) error {
			key, raw := tx.Bucket(replayOrder).Cursor().Seek(binary.BigEndian.AppendUint64(nil, position+1))
			if key == nil {
				return nil
			}
			position, ok = binary.BigEndian.Uint64(key), true
			return json.Unmarshal(raw, &item)
		})
		return
	}
}

func (s *snapshotReplayStore) archiveView(fn func(archiveIndexView) error) error {
	return s.db.View(func(tx *bolt.Tx) error {
		return fn(archiveScopedView{base: tx.Bucket(archiveIndexBucket)})
	})
}

func (s *snapshotReplayStore) retire(segment outcomeArchive, replace bool) (*OutcomeArchiveIndex, error) {
	if replace {
		if err := s.db.Update(func(tx *bolt.Tx) error {
			if err := tx.DeleteBucket(archiveIndexBucket); err != nil {
				return err
			}
			_, err := tx.CreateBucket(archiveIndexBucket)
			return err
		}); err != nil {
			return nil, err
		}
	}
	if err := writeArchiveIndexSegment(s.db, segment); err != nil {
		return nil, err
	}
	return &OutcomeArchiveIndex{replayDisk: s}, nil
}

func validateDiskArchiveSnapshot(id Identity, snap *pb.Snapshot, state snapshotState, publication OutcomeArchivePublication,
	material []byte, store *snapshotReplayStore) (*machine, error) {
	segment, manifest, err := decodeOutcomeArchive(material)
	if err != nil {
		return nil, err
	}
	if manifest != publication.Manifest {
		return nil, fmt.Errorf("archive material не соответствует snapshot")
	}
	state.Archive, state.Version, state.Records = nil, 4, nil
	if err := store.add(id, state, segment.Commands); err != nil {
		return nil, err
	}
	m := newMachine(id)
	m.semanticReplay = store
	if err := replayMembershipRecords(m, state, snap.GetMetadata().GetConfState(), store.reader()); err != nil {
		return nil, err
	}
	if err := validateDecisionSummaryRecords(m, state.Version, store.reader()); err != nil {
		return nil, err
	}
	if m.transactions.archive != publication {
		return nil, fmt.Errorf("archive commitment расходится с agreed replay")
	}
	m.applied = state.Index
	return m, nil
}

// stageReplayPublication читает active commands и проверенную projection
// по частям. Модель воспроизводится до конца даже при ранней публикации.
func stageReplayPublication(id Identity, state snapshotState, index *OutcomeArchiveIndex, store *snapshotReplayStore) error {
	state.Version = 4
	if err := store.add(id, state, state.Records); err != nil || index == nil {
		return err
	}
	if index.disk == nil && index.replayDisk == nil {
		for _, r := range index.commands {
			if err := store.add(id, state, []snapshotRecord{{Command: r.command, Result: r.result, Summary: r.summary}}); err != nil {
				return err
			}
		}
		return nil
	}
	return index.diskView(func(view archiveIndexView) error {
		var batch []snapshotRecord
		size := 0
		flush := func() error {
			err := store.add(id, state, batch)
			clear(batch)
			batch, size = batch[:0], 0
			return err
		}
		if err := view.each('c', func(raw []byte) error {
			if len(batch) >= archiveIndexBatchRecords || len(batch) != 0 && size+len(raw) > 1<<20 {
				if err := flush(); err != nil {
					return err
				}
			}
			var item snapshotRecord
			if err := json.Unmarshal(raw, &item); err != nil {
				return err
			}
			batch, size = append(batch, item), size+len(raw)
			return nil
		}); err != nil {
			return err
		}
		return flush()
	})
}
