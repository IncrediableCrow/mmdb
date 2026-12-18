package remoteapply

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"reflect"
	"strconv"
	"time"

	"mmdb/src/postgres/writeset"
)

var relations = [3]string{"", "public.accounts", "public.accounts_aux"}

func relationsNeeded(operations []writeset.Operation) (needed [3]bool) {
	for _, operation := range operations {
		needed[operation.Relation] = true
	}
	return needed
}

func keyWhere(relation uint8) string {
	if relation == 1 {
		return "id=$1"
	}
	return "id=$1 AND shard=$2"
}

func keyOf(relation uint8, r *writeset.Row) []any {
	if relation == 1 {
		return []any{r.ID}
	}
	return []any{r.ID, r.Shard}
}

func rowProjection() string {
	// Проверяем длину до получения данных от сервера, включая чужую
	// oversized строку с несовместимым локальным состоянием.
	bound := strconv.Itoa(writeset.MaxValueBytes)
	return "id,shard,amount,enabled," +
		"CASE WHEN octet_length(note)<=" + bound + " THEN note END," +
		"CASE WHEN octet_length(body)<=" + bound + " THEN body END," +
		"replace(token::text,'-',''), COALESCE(octet_length(note)>" + bound + ",false) OR " +
		"COALESCE(octet_length(body)>" + bound + ",false)"
}

func oldRow(ctx context.Context, tx *sql.Tx, table string, relation uint8, key *writeset.Row) (*writeset.Row, error) {
	query := "SELECT " + rowProjection() + " FROM " + table + " WHERE " + keyWhere(relation) + " FOR UPDATE"
	return scanRow(tx.QueryRowContext(ctx, query, keyOf(relation, key)...))
}

func scanRow(source interface{ Scan(...any) error }) (*writeset.Row, error) {
	row := new(writeset.Row)
	var amount sql.NullInt16
	var enabled sql.NullBool
	var note, token sql.NullString
	var oversized bool
	err := source.Scan(&row.ID, &row.Shard, &amount, &enabled, &note, &row.Body, &token, &oversized)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if oversized {
		return nil, fail(Mismatch, "apply.row.size", nil)
	}
	if amount.Valid {
		row.Amount = &amount.Int16
	}
	if enabled.Valid {
		row.Enabled = &enabled.Bool
	}
	if note.Valid {
		row.Note = &note.String
	}
	if token.Valid {
		row.UUID = new([16]byte)
		if n, err := hex.Decode(row.UUID[:], []byte(token.String)); err != nil || n != len(row.UUID) {
			return nil, fail(Integrity, "apply.row.uuid", err)
		}
	}
	return row, nil
}

func fields(r *writeset.Row) []any {
	var token, body any
	if r.UUID != nil {
		token = hex.EncodeToString(r.UUID[:])
	}
	if r.Body != nil {
		body = r.Body
	}
	return []any{r.ID, r.Shard, r.Amount, r.Enabled, r.Note, body, token}
}

func applyOperation(ctx context.Context, tx *sql.Tx, op writeset.Operation, m *Metrics) error {
	return applyTableOperation(ctx, tx, relations[op.Relation], op, m)
}

func applyTableOperation(ctx context.Context, tx *sql.Tx, table string, op writeset.Operation, m *Metrics) error {
	key := op.Old
	if key == nil {
		key = op.New
	}
	start := time.Now()
	current, err := oldRow(ctx, tx, table, op.Relation, key)
	m.Old += time.Since(start)
	if err != nil {
		return err
	}
	// Все значения сравниваются в типизированной форме MWS, включая
	// отсутствие значения и пустой BYTEA. Совпадение NEW не заменяет marker.
	if !reflect.DeepEqual(current, op.Old) {
		return fail(Mismatch, "apply.row.old", nil)
	}
	start = time.Now()
	var query string
	var args []any
	switch op.Kind {
	case 1:
		query = "INSERT INTO " + table + " (id,shard,amount,enabled,note,body,token) VALUES($1,$2,$3,$4,$5,$6,$7)"
		args = fields(op.New)
	case 2:
		query = "UPDATE " + table + " SET id=$1,shard=$2,amount=$3,enabled=$4,note=$5,body=$6,token=$7 WHERE id=$8"
		args = append(fields(op.New), keyOf(op.Relation, op.Old)...)
		if op.Relation == 2 {
			query += " AND shard=$9"
		}
	case 3:
		query = "DELETE FROM " + table + " WHERE " + keyWhere(op.Relation)
		args = keyOf(op.Relation, op.Old)
	}
	changed, err := tx.ExecContext(ctx, query, args...)
	m.SQL += time.Since(start)
	if err != nil {
		var state interface{ SQLState() string }
		if errors.As(err, &state) && state.SQLState() == "23505" {
			return fail(Mismatch, "apply.row.key", err)
		}
		return err
	}
	if n, err := changed.RowsAffected(); err != nil || n != 1 {
		return fail(Mismatch, "apply.row.count", err)
	}
	return nil
}
