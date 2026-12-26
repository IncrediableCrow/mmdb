package writeset

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"
)

func certificationInsert(id uint64, floor uint64) ReleasedPosition {
	raw, binding := example()
	binding.Floor = floor
	binary.BigEndian.PutUint64(raw[100:108], floor)
	keyOffset := 108 + len(binding.Generation) + 1 + 2 + 1 + 32 + 1 + 1
	binary.BigEndian.PutUint64(raw[keyOffset:], id)
	return ReleasedPosition{Binding: binding, Bytes: raw, Digest: sha256.Sum256(raw)}
}

func TestCertification(t *testing.T) {
	candidate := certificationInsert(123, 3)
	previous := certificationInsert(124, 3)
	previous.Sequence = 4
	noop := ReleasedPosition{Sequence: 5, NoEffect: true}
	earlier := ReadDependency{Cut: 3, Relation: 2, ID: 124, Shard: 4}
	later := earlier
	later.Cut = 4
	whole := ReadDependency{Cut: 3, Relation: 2, WholeRelation: true}
	sameKey := certificationInsert(123, 3)
	sameKey.Sequence = 4
	// INSERT и DELETE снова оставляют ключ 124 отсутствующим.
	deletion := certificationInsert(124, 4)
	deletion.Sequence = 5
	kindOffset := 108 + len(deletion.Binding.Generation) + 1 + 2 + 1 + 32
	deletion.Bytes[kindOffset] = 3
	deletion.Digest = sha256.Sum256(deletion.Bytes)
	moved := certificationInsert(124, 3)
	moved.Sequence = 4
	kind := 108 + 1 + len(moved.Binding.Generation) + 2 + 1 + 32
	moved.Bytes[kind] = 2
	newRow := append([]byte(nil), moved.Bytes[kind+1:]...)
	binary.BigEndian.PutUint64(newRow[1:], 125)
	moved.Bytes = append(moved.Bytes, newRow...)
	moved.Digest = sha256.Sum256(moved.Bytes)
	newKey := earlier
	newKey.ID = 125
	tampered := previous
	tampered.Digest[0] ^= 1
	for _, test := range []struct {
		name   string
		floor  uint64
		reads  []ReadDependency
		suffix []ReleasedPosition
		want   error
	}{
		{"same floor", 3, nil, nil, nil},
		{"different keys", 5, nil, []ReleasedPosition{previous, noop}, nil},
		{"same key", 4, nil, []ReleasedPosition{sameKey}, ErrCertificationConflict},
		{"negative read dependency", 4, []ReadDependency{earlier}, []ReleasedPosition{previous}, ErrCertificationConflict},
		{"predicate", 4, []ReadDependency{whole}, []ReleasedPosition{previous}, ErrCertificationConflict},
		{"later cut", 4, []ReadDependency{later}, []ReleasedPosition{previous}, nil},
		{"older cut survives", 4, []ReadDependency{earlier, later}, []ReleasedPosition{previous}, ErrCertificationConflict},
		{"ABA", 5, []ReadDependency{earlier}, []ReleasedPosition{previous, deletion}, ErrCertificationConflict},
		{"old key of UPDATE", 4, []ReadDependency{earlier}, []ReleasedPosition{moved}, ErrCertificationConflict},
		{"new key of UPDATE", 4, []ReadDependency{newKey}, []ReleasedPosition{moved}, ErrCertificationConflict},
		{"gap", 4, nil, []ReleasedPosition{noop}, ErrCertificationEvidence},
		{"bad digest", 4, nil, []ReleasedPosition{tampered}, ErrCertificationEvidence},
		{"outside history limit", 260, nil, nil, ErrCertificationEvidence},
		{"outside dependency budget", 3, make([]ReadDependency, 65), nil, ErrCertificationEvidence},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := Certify(candidate.Bytes, candidate.Digest, candidate.Binding, test.floor, test.reads, test.suffix)
			if !errors.Is(err, test.want) {
				t.Fatalf("получено %v, ожидалось %v", err, test.want)
			}
		})
	}
}

func TestPointInsertFullHistory(t *testing.T) {
	insert := func(id, seq uint64) ReleasedPosition {
		r := certificationInsert(id, 3)
		offset := 111 + len(r.Binding.Generation)
		r.Bytes[offset] = 1
		copy(r.Bytes[offset+1:], schema[1][:])
		r.Digest = sha256.Sum256(r.Bytes)
		r.Sequence = seq
		return r
	}
	candidate := insert(101, 0)
	negative := ReadDependency{Relation: 1, ID: 101, Cut: 3}
	other := insert(102, 4)
	whole := ReadDependency{Relation: 1, WholeRelation: true, Cut: 3}
	aux := certificationInsert(101, 3)
	aux.Sequence = 4
	deleted := insert(101, 5)
	deleted.Bytes[144+len(deleted.Binding.Generation)] = 3
	deleted.Digest = sha256.Sum256(deleted.Bytes)
	gap := insert(100, 6)
	for _, tc := range []struct {
		name    string
		reads   []ReadDependency
		entries []ReleasedPosition
		want    error
		class   ConflictClass
	}{
		{"independent", []ReadDependency{negative}, []ReleasedPosition{other, insert(103, 5)}, nil, ""},
		{"same id other relation", []ReadDependency{negative}, []ReleasedPosition{aux}, nil, ""},
		{"earlier predicate", []ReadDependency{whole, negative}, []ReleasedPosition{other}, ErrCertificationConflict, "relation_read"},
		{"negative ABA", []ReadDependency{negative}, []ReleasedPosition{insert(101, 4), deleted, gap}, ErrCertificationConflict, "exact_read"},
		{"missing position", []ReadDependency{negative}, []ReleasedPosition{other, gap}, ErrCertificationEvidence, ""},
		{"write defense", []ReadDependency{{Relation: 1, ID: 103, Cut: 3}}, []ReleasedPosition{insert(101, 4)}, ErrCertificationConflict, "write_write"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reason ConflictClass
			err := CertifyObserved(candidate.Bytes, candidate.Digest, candidate.Binding, 3+uint64(len(tc.entries)), tc.reads, tc.entries, &reason)
			if !errors.Is(err, tc.want) || reason != tc.class {
				t.Fatalf("результат %v, причина %q", err, reason)
			}
		})
	}
}
