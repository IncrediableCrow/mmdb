package remoteapply

import (
	"context"
	"errors"
	"testing"
)

func TestBaselineBatchOwnsValues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := baselineBatch{ctx: ctx}
	var row CheckpointRow
	if b.add(row) == nil {
		t.Fatal("нулевая relation")
	}
	row.Relation = 1
	n := int16(9)
	flag := true
	note := "пример"
	row.Value.Amount = &n
	row.Value.Enabled = &flag
	row.Value.Note = &note
	row.Value.Body = []byte{42}
	if err := b.add(row); err != nil {
		t.Fatal(err)
	}
	n = 0
	flag = false
	note = ""
	row.Value.Body[0] = 0
	if b.args[2] != int16(9) || b.args[3] != true || b.args[4] != "пример" || b.args[5].([]byte)[0] != 42 {
		t.Fatal("поток изменил пакет")
	}
	row.Value.Body = []byte{}
	if err := b.add(row); err != nil {
		t.Fatal(err)
	}
	row.Value.Body = nil
	if err := b.add(row); err != nil {
		t.Fatal(err)
	}
	if b.args[12].([]byte) == nil || b.args[19] != nil {
		t.Fatal("NULL и пустое значение")
	}
	cancel()
	if !errors.Is(b.add(row), context.Canceled) {
		t.Fatal("отмена")
	}
}
