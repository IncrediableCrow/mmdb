package remoteapply

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type baselineBatch struct {
	ctx    context.Context
	tx     *sql.Tx
	tables [3]string
	rel    uint8
	args   []any
	size   int
}

func (b *baselineBatch) flush() error {
	n := len(b.args) / 7
	if n == 0 {
		return nil
	}
	var sql strings.Builder
	fmt.Fprintf(&sql, "INSERT INTO %s (id,shard,amount,enabled,note,body,token) VALUES ", b.tables[b.rel])
	for i := 0; i < n; i++ {
		if i > 0 {
			sql.WriteByte(',')
		}
		k := i * 7
		fmt.Fprintf(&sql, "($%d,$%d,$%d,$%d,$%d,$%d,$%d)", k+1, k+2, k+3, k+4, k+5, k+6, k+7)
	}
	result, err := b.tx.ExecContext(b.ctx, sql.String(), b.args...)
	if err != nil {
		return classifySQL(err)
	}
	affected, err := result.RowsAffected()
	if err != nil || affected != int64(n) {
		return fail(Integrity, "baseline.batch.count", err)
	}
	clear(b.args)
	b.args = b.args[:0]
	b.size = 0
	return nil
}
func (b *baselineBatch) add(row CheckpointRow) error {
	if row.Relation == 0 || int(row.Relation) >= len(b.tables) {
		return fail(Integrity, "baseline.row.relation", nil)
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	r := row.Value
	size := len(r.Body)
	if r.Note != nil {
		size += len(*r.Note)
	}
	if b.rel != row.Relation || len(b.args) >= 7*64 || b.size+size > 256*1024 {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if size > 256*1024 {
		return insertBaselineRow(b.ctx, b.tx, b.tables, row)
	}
	b.rel = row.Relation
	b.size += size
	// Поток имеет право переиспользовать буфер после возврата.
	f := fields(&r)
	if r.Amount != nil {
		f[2] = *r.Amount
	}
	if r.Enabled != nil {
		f[3] = *r.Enabled
	}
	if r.Note != nil {
		f[4] = strings.Clone(*r.Note)
	}
	if r.Body != nil {
		f[5] = bytes.Clone(r.Body)
	}
	b.args = append(b.args, f...)
	return nil
}
