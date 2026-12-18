package writeset

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func example() ([]byte, Binding) {
	b := Binding{ID: strings.Repeat("a", 64), Grant: 12, Member: 2, Epoch: 9,
		FullTransactionID: 1<<32 | 100, Floor: 3, Generation: "pg-fixture"}
	body := append([]byte("MWS\x01"), b.ID...)
	for _, n := range []uint64{b.Grant, b.Member, b.Epoch, b.FullTransactionID, b.Floor} {
		body = binary.BigEndian.AppendUint64(body, n)
	}
	body = append(body, byte(len(b.Generation)))
	body = append(body, b.Generation...)
	body = append(body, 0, 1, 2)
	body = append(body, schema[2][:]...)
	body = append(body, 1, 1)
	body = binary.BigEndian.AppendUint64(body, 123)
	body = append(body, 1)
	body = binary.BigEndian.AppendUint32(body, 4)
	// NULL amount, true, пустой TEXT, пустой BYTEA, NULL UUID.
	return append(body, 0, 1, 1, 1, 0, 0, 1, 0, 0, 0), b
}

func TestValidation(t *testing.T) {
	data, binding := example()
	fingerprint := sha256.Sum256(data)
	result, err := Validate(data, fingerprint, binding)
	if err != nil || len(result.Operations) != 1 {
		t.Fatal(result, err)
	}
	row := result.Operations[0].New
	if row.ID != 123 || row.Shard != 4 || row.Amount != nil || row.Enabled == nil ||
		!*row.Enabled || row.Note == nil || *row.Note != "" || row.Body == nil ||
		len(row.Body) != 0 || row.UUID != nil {
		t.Fatal(row)
	}
	for length := range len(data) {
		truncated := data[:length]
		if _, err := Validate(truncated, sha256.Sum256(truncated), binding); err == nil {
			t.Fatalf("принят обрезанный материал длиной %d", length)
		}
	}
	tests := []struct {
		name   string
		change func([]byte) []byte
	}{
		{"version", func(d []byte) []byte { d[3]++; return d }},
		{"schema", func(d []byte) []byte { d[112+len(binding.Generation)] ^= 1; return d }},
		{"length", func(d []byte) []byte { d[len(d)-3] = 255; return d }},
		{"type", func(d []byte) []byte { d[len(d)-8] = 99; return d }},
		{"trailing", func(d []byte) []byte { return append(d, 0) }},
		{"budget", func(d []byte) []byte { return append(d, make([]byte, MaxBytes)...) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			modified := tt.change(bytes.Clone(data))
			if _, err := Validate(modified, sha256.Sum256(modified), binding); err == nil {
				t.Fatal("принят несовместимый материал")
			}
		})
	}
	for _, stale := range []Binding{
		{ID: binding.ID}, bindChange(binding, func(b *Binding) { b.Grant++ }),
		bindChange(binding, func(b *Binding) { b.Generation = "old" }),
		bindChange(binding, func(b *Binding) { b.FullTransactionID++ }),
		bindChange(binding, func(b *Binding) { b.Epoch++ }),
	} {
		if _, err := Validate(data, fingerprint, stale); err == nil {
			t.Fatal("принят stale binding")
		}
	}
	if _, err := Validate(data, [32]byte{}, binding); err == nil {
		t.Fatal("принят неверный fingerprint")
	}
}

func bindChange(b Binding, change func(*Binding)) Binding {
	change(&b)
	return b
}

func FuzzValidate(f *testing.F) {
	data, binding := example()
	f.Add(data)
	f.Add([]byte("MWS\x02"))
	f.Fuzz(func(t *testing.T, payload []byte) {
		if len(payload) > 2*MaxBytes {
			return
		}
		hash := sha256.Sum256(payload)
		result, err := Validate(payload, hash, binding)
		if err == nil && (result.Binding != binding || len(result.Operations) > MaxOperations ||
			len(payload) > MaxBytes) {
			t.Fatal("принят недопустимый материал")
		}
	})
}

func BenchmarkValidate(b *testing.B) {
	data, binding := example()
	sum := sha256.Sum256(data)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Validate(data, sum, binding); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFingerprint(b *testing.B) {
	for _, size := range []int{128, 1024, MaxBytes} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			data := make([]byte, size)
			b.SetBytes(int64(size))
			for b.Loop() {
				_ = sha256.Sum256(data)
			}
		})
	}
}
