package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/src/gcs"
)

type boltStore struct {
	db     *bolt.DB
	dir    string
	cut    func(string) error
	anchor boltAnchor
}

type boltAnchor struct {
	Sequence uint64
	Hash     [32]byte
}

type boltHeader struct {
	Sequence uint64
	Parent   [32]byte
	State    state
	Count    int
}

var (
	metaBucket = []byte("meta")
	logBucket  = []byte("log")
	activeKey  = []byte("active")
)

func openBolt(dir string, bootstrap bool, cut func(string) error) (*boltStore, error) {
	path := filepath.Join(dir, "raft.db")
	if !bootstrap {
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, fmt.Errorf("отсутствует база bbolt")
		}
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	return &boltStore{db: db, dir: dir, cut: cut}, nil
}
func (b *boltStore) close() error { return b.db.Close() }
func (b *boltStore) check(phase string) error {
	if b.cut != nil {
		return b.cut(phase)
	}
	return nil
}
func (b *boltStore) load() (state, error) {
	var header boltHeader
	var persisted boltAnchor
	if err := readValue(filepath.Join(b.dir, "CURRENT"), &persisted); err != nil {
		return state{}, err
	}
	if persisted.Sequence == 0 {
		return state{}, fmt.Errorf("пустой anchor bbolt")
	}
	var hash [32]byte
	err := b.db.View(func(tx *bolt.Tx) error {
		meta, log := tx.Bucket(metaBucket), tx.Bucket(logBucket)
		if meta == nil || log == nil {
			return fmt.Errorf("отсутствует bucket bbolt")
		}
		active := meta.Get(activeKey)
		hash = sha256.Sum256(active)
		if err := decode(active, &header); err != nil {
			return err
		}
		if len(header.State.Entries) != 0 {
			return fmt.Errorf("некорректный заголовок bbolt")
		}
		if err := log.ForEach(func(key, value []byte) error {
			var entry pb.Entry
			if len(key) != 8 {
				return fmt.Errorf("некорректный ключ журнала")
			}
			if err := decode(value, &entry); err != nil {
				return err
			}
			if binary.BigEndian.Uint64(key) != entry.GetIndex() {
				return fmt.Errorf("некорректный индекс записи")
			}
			header.State.Entries = append(header.State.Entries, &entry)
			return nil
		}); err != nil {
			return err
		}
		if len(header.State.Entries) != header.Count {
			return fmt.Errorf("неполная база bbolt")
		}
		return nil
	})
	if err != nil {
		return state{}, err
	}
	found := boltAnchor{Sequence: header.Sequence, Hash: hash}
	if found != persisted {
		if header.Sequence != persisted.Sequence+1 || header.Parent != persisted.Hash {
			return state{}, fmt.Errorf("база bbolt отстаёт или не соответствует опубликованному anchor")
		}
		if header.State.Format != format || header.State.Backend != Bolt || header.State.Generation == ([16]byte{}) {
			return state{}, fmt.Errorf("несовместимое поколение bbolt")
		}
		if _, err := buildView(header.State, nil, nil); err != nil {
			return state{}, err
		}
		// После прерывания между транзакцией и anchor подтверждаем только
		// проверенное следующее состояние; назад переходить нельзя.
		f := files{dir: b.dir}
		if err := f.replace("CURRENT", "bolt-anchor", found); err != nil {
			return state{}, err
		}
	}
	b.anchor = found
	return header.State, nil
}
func (b *boltStore) save(s state, batch *gcs.Batch) error {
	if err := b.check("bolt.before"); err != nil {
		return err
	}
	header := boltHeader{State: s, Count: len(s.Entries), Sequence: b.anchor.Sequence + 1, Parent: b.anchor.Hash}
	header.State.Entries = nil
	data, err := encode(header)
	if err != nil {
		return err
	}
	err = b.db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(metaBucket)
		if err != nil {
			return err
		}
		log, err := tx.CreateBucketIfNotExists(logBucket)
		if err != nil {
			return err
		}
		entries := s.Entries
		cursor := log.Cursor()
		if batch != nil && batch.Snapshot.GetMetadata().GetIndex() == 0 {
			entries = batch.Entries
			if len(entries) > 0 {
				key := binary.BigEndian.AppendUint64(nil, entries[0].GetIndex())
				for next, _ := cursor.Seek(key); next != nil; next, _ = cursor.Seek(key) {
					if err := cursor.Delete(); err != nil {
						return err
					}
				}
			}
		} else {
			for key, _ := cursor.First(); key != nil; key, _ = cursor.First() {
				if err := cursor.Delete(); err != nil {
					return err
				}
			}
		}
		for _, entry := range entries {
			key := binary.BigEndian.AppendUint64(nil, entry.GetIndex())
			value, err := encode(entry)
			if err != nil {
				return err
			}
			if err := log.Put(key, value); err != nil {
				return err
			}
		}
		if err := meta.Put(activeKey, data); err != nil {
			return err
		}
		return b.check("bolt.before-commit")
	})
	if err != nil {
		return err
	}
	if batch == nil {
		if err := syncDir(b.dir); err != nil {
			return err
		}
	}
	if err := b.check("bolt.committed"); err != nil {
		return err
	}
	next := boltAnchor{Sequence: header.Sequence, Hash: sha256.Sum256(data)}
	f := files{dir: b.dir, cut: b.cut}
	if err := f.replace("CURRENT", "bolt-anchor", next); err != nil {
		return err
	}
	b.anchor = next
	if batch == nil {
		return f.cleanup(true)
	}
	return nil
}
