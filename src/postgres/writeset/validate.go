// Package writeset проверяет канонический MWS без доступа к PostgreSQL.
package writeset

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"unicode/utf8"
)

const (
	MaxBytes      = 4096
	MaxOperations = 64
	MaxValueBytes = 2048
)

var schema = [3][32]byte{
	{},
	sha256.Sum256([]byte("MWS/schema/1/public.accounts/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id")),
	sha256.Sum256([]byte("MWS/schema/1/public.accounts_aux/id:i8!/shard:i4!/amount:i2/enabled:b/note:utf8:C/body:x/token:u/pk:id,shard")),
}

type Binding struct {
	ID                                             string
	Grant, Member, Epoch, FullTransactionID, Floor uint64
	Generation                                     string
}

type Row struct {
	ID      int64
	Shard   int32
	Amount  *int16
	Enabled *bool
	Note    *string
	Body    []byte
	UUID    *[16]byte
}

type Operation struct {
	Relation uint8
	Kind     uint8
	Old, New *Row
}

type Material struct {
	Binding            Binding
	Operations         []Operation
	LogicalFingerprint [32]byte
}

type parser struct {
	data []byte
	err  error
}

func (p *parser) take(size int) []byte {
	if p.err != nil {
		return nil
	}
	if size > len(p.data) || size < 0 {
		p.err = fmt.Errorf("обрезанный Write Set")
		return nil
	}
	field := p.data[:size]
	p.data = p.data[size:]
	return field
}

func (p *parser) uint(width int) uint64 {
	var value uint64
	for _, digit := range p.take(width) {
		value = value<<8 | uint64(digit)
	}
	return value
}

func (p *parser) present(required bool) bool {
	flag := p.uint(1)
	if flag > 1 || (flag == 0 && required) {
		if p.err == nil {
			p.err = fmt.Errorf("несовместимый признак NULL")
		}
	}
	return flag == 1
}

func (p *parser) variable() []byte {
	size := int(p.uint(2))
	if size > MaxValueBytes {
		p.err = fmt.Errorf("превышен предел значения")
		return nil
	}
	return p.take(size)
}

func (p *parser) row() *Row {
	row := &Row{}
	p.present(true)
	row.ID = int64(p.uint(8))
	p.present(true)
	row.Shard = int32(p.uint(4))
	if p.present(false) {
		value := int16(p.uint(2))
		row.Amount = &value
	}
	if p.present(false) {
		flag := p.uint(1)
		if flag > 1 {
			p.err = fmt.Errorf("несовместимый boolean")
		}
		value := flag == 1
		row.Enabled = &value
	}
	if p.present(false) {
		field := p.variable()
		if !utf8.Valid(field) || bytes.IndexByte(field, 0) >= 0 {
			p.err = fmt.Errorf("несовместимый UTF-8")
		}
		value := string(field)
		row.Note = &value
	}
	if p.present(false) {
		// Пустой BYTEA сохраняет отличие от NULL.
		row.Body = append([]byte{}, p.variable()...)
	}
	if p.present(false) {
		value := [16]byte{}
		copy(value[:], p.take(len(value)))
		row.UUID = &value
	}
	return row
}

// Validate связывает байты с ожидаемыми данными решения и возвращает копию
// материала. Порядок применяется ровно как записан, без сортировки или coalescing.
func Validate(data []byte, fingerprint [32]byte, expected Binding) (Material, error) {
	if len(data) > MaxBytes || sha256.Sum256(data) != fingerprint {
		return Material{}, fmt.Errorf("несовместимый размер или fingerprint")
	}
	p := parser{data: data}
	if string(p.take(4)) != "MWS\x01" {
		return Material{}, fmt.Errorf("несовместимая версия Write Set")
	}
	id := string(p.take(64))
	binding := Binding{ID: id, Grant: p.uint(8), Member: p.uint(8),
		Epoch: p.uint(8), FullTransactionID: p.uint(8), Floor: p.uint(8)}
	size := p.uint(1)
	binding.Generation = string(p.take(int(size)))
	if p.err != nil || len(id) != 64 || id != string(bytes.ToLower([]byte(id))) ||
		binding != expected || binding.Grant == 0 || binding.Member == 0 ||
		binding.Epoch == 0 || size == 0 || size > 96 || !utf8.ValidString(binding.Generation) ||
		bytes.IndexByte([]byte(binding.Generation), 0) >= 0 {
		return Material{}, fmt.Errorf("несовместимый binding")
	}
	if _, err := hex.DecodeString(id); err != nil {
		return Material{}, fmt.Errorf("несовместимый global transaction ID")
	}
	if len(p.data) < 2 {
		return Material{}, fmt.Errorf("отсутствует количество операций")
	}
	logical := p.data
	count := int(binary.BigEndian.Uint16(p.take(2)))
	if count > MaxOperations || (count > 0 && uint32(binding.FullTransactionID) < 3) {
		return Material{}, fmt.Errorf("несовместимое число операций или XID")
	}
	result := Material{Binding: binding, LogicalFingerprint: sha256.Sum256(logical)}
	for i := 0; i < count; i++ {
		relation := uint8(p.uint(1))
		if relation < 1 || relation > 2 || !bytes.Equal(schema[relation][:], p.take(32)) {
			return Material{}, fmt.Errorf("несовместимый schema fingerprint на позиции %d", i+1)
		}
		operation := Operation{Relation: relation, Kind: uint8(p.uint(1))}
		switch operation.Kind {
		case 1:
			operation.New = p.row()
		case 2:
			operation.Old, operation.New = p.row(), p.row()
		case 3:
			operation.Old = p.row()
		default:
			return Material{}, fmt.Errorf("несовместимая операция на позиции %d", i+1)
		}
		if p.err != nil {
			return Material{}, p.err
		}
		result.Operations = append(result.Operations, operation)
	}
	if len(p.data) != 0 {
		return Material{}, fmt.Errorf("лишние байты после операций")
	}
	return result, nil
}
