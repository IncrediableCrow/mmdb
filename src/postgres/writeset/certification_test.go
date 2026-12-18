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
