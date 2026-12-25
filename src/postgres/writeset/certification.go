package writeset

import (
	"errors"
	"fmt"
)

const (
	MaxCertificationPositions = 256
	MaxReadDependencies       = 64
)

var (
	ErrCertificationConflict = errors.New("конфликт certification")
	ErrCertificationEvidence = errors.New("недостаточное evidence для certification")
)

// ReadDependency фиксирует самый ранний доказанный cut для ключа или отношения.
// Для accounts канонический ключ содержит ID, для accounts_aux также Shard.
type ReadDependency struct {
	Cut           uint64
	ID            int64
	Shard         int32
	Relation      uint8
	WholeRelation bool
}

// ReleasedPosition описывает ранее согласованную и выпущенную позицию.
// Вызывающая сторона обязана получить её из authoritative operational state.
type ReleasedPosition struct {
	Sequence uint64
	NoEffect bool
	Binding  Binding
	Bytes    []byte
	Digest   [32]byte
}

// Certify проверяет bounded suffix. До вызова требуется доказать полноту reads
// через backend evidence, право execution и владение finalization slot.
// Cut каждой зависимости проверяется отдельно, включая отрицательные чтения.
type ConflictClass string

func Certify(candidate []byte, digest [32]byte, original Binding, floor uint64, reads []ReadDependency, suffix []ReleasedPosition) error {
	return CertifyObserved(candidate, digest, original, floor, reads, suffix, nil)
}

// CertifyObserved сообщает первый найденный конфликт после проверки всего suffix.
func CertifyObserved(candidate []byte, digest [32]byte, original Binding, floor uint64, reads []ReadDependency, suffix []ReleasedPosition, observed *ConflictClass) error {
	if original.Floor > floor || floor-original.Floor > MaxCertificationPositions ||
		uint64(len(suffix)) != floor-original.Floor || len(reads) > MaxReadDependencies {
		return ErrCertificationEvidence
	}
	material, err := Validate(candidate, digest, original)
	if err != nil {
		return fmt.Errorf("%w: candidate: %v", ErrCertificationEvidence, err)
	}
	for _, read := range reads {
		if read.Relation < 1 || read.Relation > 2 || read.Cut < original.Floor || read.Cut > floor ||
			(read.WholeRelation && (read.ID != 0 || read.Shard != 0)) ||
			(read.Relation == 1 && read.Shard != 0) {
			return ErrCertificationEvidence
		}
	}
	// Каждая затронутая запись защищается от исходного execution floor.
	// OLD и NEW учитываются отдельно при переносе ключа, INSERT защищает
	// отсутствие прежней записи. Проверка не сравнивает конечные изображения.
	writes := make([]ReadDependency, 0, len(material.Operations)*2)
	for _, op := range material.Operations {
		for _, row := range [2]*Row{op.Old, op.New} {
			if row == nil {
				continue
			}
			dependency := ReadDependency{Cut: original.Floor, Relation: op.Relation, ID: row.ID}
			if op.Relation == 2 {
				dependency.Shard = row.Shard
			}
			writes = append(writes, dependency)
		}
	}
	var conflict ConflictClass
	for i, entry := range suffix {
		if entry.Sequence != original.Floor+uint64(i)+1 {
			return ErrCertificationEvidence
		}
		if entry.NoEffect {
			if len(entry.Bytes) != 0 || entry.Digest != ([32]byte{}) || entry.Binding != (Binding{}) {
				return ErrCertificationEvidence
			}
			continue
		}
		if entry.Binding.Floor >= entry.Sequence {
			return ErrCertificationEvidence
		}
		previous, err := Validate(entry.Bytes, entry.Digest, entry.Binding)
		if err != nil {
			return fmt.Errorf("%w: position %d: %v", ErrCertificationEvidence, entry.Sequence, err)
		}
		for _, op := range previous.Operations {
			if matched, relation := intersects(entry.Sequence, op, reads); matched {
				if conflict == "" {
					conflict = "exact_read"
					if relation {
						conflict = "relation_read"
					}
				}
			} else if matched, _ := intersects(entry.Sequence, op, writes); matched && conflict == "" {
				conflict = "write_write"
			}
		}
	}
	if conflict != "" {
		if observed != nil {
			*observed = conflict
		}
		return ErrCertificationConflict
	}
	return nil
}

func intersects(sequence uint64, op Operation, dependencies []ReadDependency) (matched, relation bool) {
	for _, dep := range dependencies {
		if dep.Relation != op.Relation || dep.Cut >= sequence {
			continue
		}
		if dep.WholeRelation {
			return true, true
		}
		for _, row := range [2]*Row{op.Old, op.New} {
			if row != nil && dep.ID == row.ID && (op.Relation == 1 || dep.Shard == row.Shard) {
				return true, false
			}
		}
	}
	return false, false
}
