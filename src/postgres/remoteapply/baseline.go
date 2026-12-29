package remoteapply

import (
	"context"
	"database/sql"
	"mmdb/src/observability"
	"os"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

// BaselineStream открывает заново проверяемый поток certified строк.
type BaselineStream struct {
	ID       string
	Position uint64
	Rows     func(func(CheckpointRow) error) error
}

const baselineTable = "mmdb_apply.local_baseline_v3"

const baselineDDL = `CREATE TABLE IF NOT EXISTS mmdb_apply.local_baseline_v3 (
	checkpoint text PRIMARY KEY,
	cluster text NOT NULL, member bigint NOT NULL, generation text NOT NULL,
	system_identifier text NOT NULL, position bigint NOT NULL
)`

func (w *Worker) baselineEvidence(ctx context.Context, tx *sql.Tx, system string, stream *BaselineStream, publish bool, previous string) error {
	if publish {
		if _, err := tx.ExecContext(ctx, baselineDDL); err != nil {
			return classifySQL(err)
		}
	}
	if _, err := tx.ExecContext(ctx, "LOCK TABLE "+baselineTable+" IN ROW SHARE MODE"); err != nil {
		return fail(Integrity, "baseline.local.missing", err)
	}
	var logged bool
	err := tx.QueryRowContext(ctx, `SELECT c.relkind='r' AND c.relpersistence='p' AND a.amname='heap'
		AND NOT (c.relhasrules OR c.relhastriggers OR c.relrowsecurity OR c.relispartition OR c.relhassubclass)
		FROM pg_catalog.pg_class c JOIN pg_catalog.pg_am a ON a.oid=c.relam
		WHERE c.oid='mmdb_apply.local_baseline_v3'::regclass`).Scan(&logged)
	if err != nil || !logged {
		return fail(Integrity, "baseline.local.schema", err)
	}
	args := []any{w.cfg.Cluster, w.cfg.Origin.Member, w.cfg.Origin.Generation, system, stream.ID, stream.Position}
	if publish {
		if _, err := tx.ExecContext(ctx, "SELECT mmdb_apply.require_durable_commit()"); err != nil {
			return classifySQL(err)
		}
		// Предыдущая граница остаётся доступной до durable переключения
		// controller state. Идемпотентный повтор не меняет provenance.
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+baselineTable+" WHERE checkpoint<>$1 AND checkpoint<>$2", previous, stream.ID); err != nil {
			return classifySQL(err)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO mmdb_apply.local_baseline_v3
			(cluster,member,generation,system_identifier,checkpoint,position)
			VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT (checkpoint) DO NOTHING`, args...)
		if err != nil {
			return classifySQL(err)
		}
	}
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mmdb_apply.local_baseline_v3
		WHERE cluster=$1 AND member=$2 AND generation=$3 AND system_identifier=$4 AND checkpoint=$5 AND position=$6)`, args...).Scan(&logged)
	if err != nil || !logged {
		return fail(Integrity, "baseline.local.binding", err)
	}
	return nil
}

func scanBaselineRows(ctx context.Context, tx *sql.Tx, tables [3]string, visit func(CheckpointRow) error) error {
	for i := 1; i < len(tables); i++ {
		rows, err := tx.QueryContext(ctx, "SELECT "+rowProjection()+" FROM "+tables[i]+" ORDER BY id,shard")
		if err != nil {
			return classifySQL(err)
		}
		for rows.Next() {
			row, err := scanRow(rows)
			if err == nil {
				err = visit(CheckpointRow{uint8(i), *row})
			}
			if err != nil {
				rows.Close()
				return err
			}
		}
		if err := rows.Close(); err != nil {
			return classifySQL(err)
		}
		if err := rows.Err(); err != nil {
			return classifySQL(err)
		}
	}
	return nil
}

func insertBaselineRow(ctx context.Context, tx *sql.Tx, tables [3]string, row CheckpointRow) error {
	if row.Relation == 0 || int(row.Relation) >= len(tables) {
		return fail(Integrity, "baseline.row.relation", nil)
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO "+tables[row.Relation]+" (id,shard,amount,enabled,note,body,token) VALUES($1,$2,$3,$4,$5,$6,$7)", fields(&row.Value)...)
	return classifySQL(err)
}

// Проверяем логическое состояние посредством disk-backed таблиц PostgreSQL.
// Размер Go heap не зависит от числа строк в baseline.
func (w *Worker) checkBaselineRows(ctx context.Context, tx *sql.Tx, view gcs.RecoveryView, state CheckpointState, end uint64) error {
	started := time.Now()
	defer func() { observability.FromContext(ctx).Observe("checkpoint_validation", time.Since(started)) }()
	tables := [3]string{"", "pg_temp.mmdb_baseline_accounts", "pg_temp.mmdb_baseline_aux"}
	for i := 1; i < len(tables); i++ {
		if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE "+tables[i]+" (LIKE "+relations[i]+" INCLUDING INDEXES) ON COMMIT DROP"); err != nil {
			return classifySQL(err)
		}
	}
	add := func(row CheckpointRow) error { return insertBaselineRow(ctx, tx, tables, row) }
	batch := baselineBatch{ctx: ctx, tx: tx, tables: tables}
	if os.Getenv("MMDB_CHECKPOINT_VALIDATION") == "batch" {
		add = batch.add
	}
	if state.Stream != nil {
		if err := state.Stream.Rows(add); err != nil {
			return err
		}
	} else {
		for _, row := range state.Rows {
			if err := add(row); err != nil {
				return err
			}
		}
	}
	if err := batch.flush(); err != nil {
		return err
	}
	if err := view.ValidateDecisions(ctx, view.Base+1, end, func(d gcs.RecoveryDecision) error {
		material, _, err := prepare(d.Outcome.ID, d, &Metrics{})
		if err != nil {
			return err
		}
		for _, op := range material.Operations {
			if err := applyTableOperation(ctx, tx, tables[op.Relation], op, &Metrics{}); err != nil {
				return classifySQL(err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// SortSetOp может выгружать сортировку на диск. HashSetOp не нужен
	// для проверки, поскольку его таблица зависит от общего числа строк.
	if _, err := tx.ExecContext(ctx, "SET LOCAL enable_hashagg=off"); err != nil {
		return classifySQL(err)
	}
	for i := 1; i < len(tables); i++ {
		columns := "SELECT id,shard,amount,enabled,note COLLATE \"C\",body,token FROM "
		actual, expected := columns+relations[i], columns+tables[i]
		var unequal bool
		err := tx.QueryRowContext(ctx, "SELECT EXISTS(("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+expected+" EXCEPT ALL "+actual+"))").Scan(&unequal)
		if err != nil || unequal {
			return fail(Mismatch, "baseline.rows", err)
		}
	}
	_, err := tx.ExecContext(ctx, "DROP TABLE "+tables[1]+", "+tables[2])
	return classifySQL(err)
}

func (w *Worker) checkBaselineMarkers(ctx context.Context, tx *sql.Tx, inherited, end uint64, view gcs.RecoveryView, state CheckpointState) error {
	first := uint64(1)
	if state.Stream != nil {
		first = view.Base + 1
	}
	// Сверка cardinality ограничена диапазоном suffix и ловит лишние markers.
	var count uint64
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM mmdb_apply.applied WHERE sequence >= $1", first).Scan(&count); err != nil {
		return classifySQL(err)
	}
	if count != end+1-first {
		return fail(Integrity, "baseline.suffix.count", nil)
	}
	return view.ValidateDecisions(ctx, first, end, func(d gcs.RecoveryDecision) error {
		var marker CheckpointMarker
		if d.Outcome.Sequence <= view.Base {
			if d.Outcome.Sequence > uint64(len(state.Markers)) {
				return fail(Integrity, "baseline.legacy.marker", nil)
			}
			marker = state.Markers[d.Outcome.Sequence-1]
			binding, err := EncodeMarker(d.Outcome, d.FullTransactionID)
			if err != nil || string(binding) != string(marker.Binding) || marker.Fingerprint != d.Fingerprint {
				return fail(Integrity, "baseline.legacy.binding", err)
			}
		} else {
			material, binding, err := prepare(d.Outcome.ID, d, &Metrics{})
			if err != nil {
				return err
			}
			marker = CheckpointMarker{d.Outcome.Sequence, d.Outcome.ID, d.Outcome.DecisionIndex, binding, d.Fingerprint, material.LogicalFingerprint}
		}
		return w.validateRecoveryMarker(ctx, tx, d, marker, end, inherited)
	})
}

func (w *Worker) assessStream(ctx context.Context, system string, inherited uint64, view gcs.RecoveryView, prior protocol.MembershipEpoch, stream *BaselineStream) (Assessment, error) {
	if w.cfg.QualifiedServerSHA256 == "" || stream.Position != view.Base {
		return Assessment{}, fail(NotReady, "baseline.assess.identity", nil)
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return Assessment{}, classifySQL(err)
	}
	defer tx.Rollback()
	a, err := w.recoveryBackend(ctx, tx, system)
	if err != nil {
		return a, err
	}
	if prior != 0 {
		_, err = tx.ExecContext(ctx, `UPDATE mmdb_apply.prefix SET epoch=$1 WHERE singleton AND format=2
			AND cluster=$2 AND member=$3 AND generation=$4 AND epoch=$5 AND watermark=$6`,
			w.cfg.Origin.Epoch, w.cfg.Cluster, w.cfg.Origin.Member, w.cfg.Origin.Generation, prior, view.Released)
		if err != nil {
			return a, classifySQL(err)
		}
	}
	a.Watermark, err = w.prefix(ctx, tx, localEvidence{})
	if err != nil {
		return a, classifySQL(err)
	}
	if a.Watermark < view.Base || a.Watermark > view.End() || inherited > view.Base || prior != 0 && a.Watermark != view.Released {
		return a, fail(Integrity, "baseline.assess.position", nil)
	}
	if err = w.baselineEvidence(ctx, tx, system, stream, false, ""); err != nil {
		return a, err
	}
	state := CheckpointState{Stream: stream}
	if err = w.checkBaselineMarkers(ctx, tx, inherited, a.Watermark, view, state); err != nil {
		return a, err
	}
	if err = w.checkBaselineRows(ctx, tx, view, state, a.Watermark); err != nil {
		return a, err
	}
	if _, err = tx.ExecContext(ctx, "SELECT mmdb_apply.flush_observed_wal($1)", w.cfg.QualifiedServerSHA256); err != nil {
		return a, classifySQL(err)
	}
	if prior != 0 {
		return a, classifySQL(tx.Commit())
	}
	return a, nil
}

// CaptureBaseline сверяет обе координаты в одном PostgreSQL snapshot.
// При adoption дополнительно доказывает, что certified поток совпадает
// с уже проверенными локальными данными.
func (w *Worker) CaptureBaseline(ctx context.Context, system string, inherited uint64, view gcs.RecoveryView, state CheckpointState, visit func(CheckpointRow) error, adopt *BaselineStream) error {
	if w.cfg.QualifiedServerSHA256 == "" {
		return fail(NotReady, "baseline.capture.qualification", nil)
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return classifySQL(err)
	}
	defer tx.Rollback()
	if _, err := w.recoveryBackend(ctx, tx, system); err != nil {
		return err
	}
	end, err := w.prefix(ctx, tx, localEvidence{})
	if err != nil {
		return classifySQL(err)
	}
	if end != view.Released || end != view.End() || inherited > view.Base {
		return fail(NotReady, "baseline.capture.position", nil)
	}
	if state.Stream != nil {
		if state.Stream.Position != view.Base {
			return fail(Integrity, "baseline.capture.boundary", nil)
		}
		if err := w.baselineEvidence(ctx, tx, system, state.Stream, false, ""); err != nil {
			return err
		}
	}
	if err := w.checkBaselineMarkers(ctx, tx, inherited, end, view, state); err != nil {
		return err
	}
	if err := w.checkBaselineRows(ctx, tx, view, state, end); err != nil {
		return err
	}
	if adopt != nil {
		if adopt.Position != end {
			return fail(Integrity, "baseline.adopt.position", nil)
		}
		// Строки current PGDATA сравниваются с точным certified образом.
		if err := w.checkBaselineRows(ctx, tx, gcs.RecoveryView{Base: end}, CheckpointState{Stream: adopt}, end); err != nil {
			return err
		}
		var previous string
		if state.Stream != nil {
			previous = state.Stream.ID
		}
		if err := w.baselineEvidence(ctx, tx, system, adopt, true, previous); err != nil {
			return err
		}
	} else if err := scanBaselineRows(ctx, tx, relations, visit); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "SELECT mmdb_apply.flush_observed_wal($1)", w.cfg.QualifiedServerSHA256); err != nil {
		return classifySQL(err)
	}
	if adopt != nil {
		return classifySQL(tx.Commit())
	}
	return nil
}

func (w *Worker) installStream(ctx context.Context, system string, position uint64, stream *BaselineStream, observe func(string)) error {
	if w.cfg.QualifiedServerSHA256 == "" || stream.Position != position {
		return fail(NotReady, "baseline.install.identity", nil)
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return classifySQL(err)
	}
	defer tx.Rollback()
	if _, err = w.recoveryBackend(ctx, tx, system); err != nil {
		return err
	}
	var initialized bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM mmdb_apply.prefix)").Scan(&initialized); err != nil {
		return classifySQL(err)
	}
	if initialized {
		return w.baselineEvidence(ctx, tx, system, stream, false, "")
	}
	var nonempty bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mmdb_apply.applied UNION ALL
		SELECT 1 FROM public.accounts UNION ALL SELECT 1 FROM public.accounts_aux)`).Scan(&nonempty); err != nil || nonempty {
		return fail(Mismatch, "baseline.install.nonempty", err)
	}
	if err := stream.Rows(func(row CheckpointRow) error { return insertBaselineRow(ctx, tx, relations, row) }); err != nil {
		return err
	}
	if observe != nil {
		observe("baseline.install-before-evidence")
	}
	if err := w.baselineEvidence(ctx, tx, system, stream, true, ""); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO mmdb_apply.prefix(singleton,format,cluster,member,epoch,generation,watermark)
		VALUES(true,2,$1,$2,$3,$4,$5)`, w.cfg.Cluster, w.cfg.Origin.Member, w.cfg.Origin.Epoch, w.cfg.Origin.Generation, position)
	if err != nil {
		return classifySQL(err)
	}
	return classifySQL(tx.Commit())
}
