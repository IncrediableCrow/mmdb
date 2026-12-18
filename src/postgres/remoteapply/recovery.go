package remoteapply

import (
	"bytes"
	"context"
	"database/sql"
	"reflect"
	"strconv"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/writeset"
)

type CheckpointRow struct {
	Relation uint8
	Value    writeset.Row
}

type Assessment struct {
	SystemIdentifier string
	PostmasterStart  int64
	Watermark        uint64
	Rows             []CheckpointRow
}

const recoveryRowLimit = 16384

type rowKey struct {
	Relation uint8
	ID       int64
	Shard    int32
}

func rowIdentity(relation uint8, row *writeset.Row) rowKey {
	k := rowKey{Relation: relation, ID: row.ID}
	if relation == 2 {
		k.Shard = row.Shard
	}
	return k
}

// ValidateCheckpointRows проверяет S1 для ограниченного профиля с пустым
// исходным состоянием. Материал COMMIT и полный OLD берутся из P4 истории.
func ValidateCheckpointRows(decisions []gcs.RecoveryDecision, rows []CheckpointRow) error {
	return validateCheckpointRowsFrom(nil, 0, decisions, rows)
}

func validateCheckpointRowsFrom(base []CheckpointRow, position uint64, decisions []gcs.RecoveryDecision, rows []CheckpointRow) error {
	return validateCheckpointRowsBy(base, position, rows, func(visit func(gcs.RecoveryDecision) error) error {
		for _, d := range decisions {
			if err := visit(d); err != nil {
				return err
			}
		}
		return nil
	})
}

func validateCheckpointRowsBy(base []CheckpointRow, position uint64, rows []CheckpointRow, read func(func(gcs.RecoveryDecision) error) error) error {
	expected := make(map[rowKey]*writeset.Row)
	for _, r := range base {
		row := r.Value
		expected[rowIdentity(r.Relation, &row)] = &row
	}
	err := read(func(decision gcs.RecoveryDecision) error {
		position++
		if decision.Outcome.Sequence != position {
			return fail(Integrity, "recovery.decision.gap", nil)
		}
		material, _, err := prepare(decision.Outcome.ID, decision, &Metrics{})
		if err != nil {
			return err
		}
		for _, op := range material.Operations {
			if op.Old != nil {
				key := rowIdentity(op.Relation, op.Old)
				if !reflect.DeepEqual(expected[key], op.Old) {
					return fail(Mismatch, "recovery.history.old", nil)
				}
				delete(expected, key)
			}
			if op.New != nil {
				key := rowIdentity(op.Relation, op.New)
				if expected[key] != nil {
					return fail(Integrity, "recovery.history.key", nil)
				}
				expected[key] = op.New
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(rows) > recoveryRowLimit || len(expected) != len(rows) {
		return fail(Mismatch, "recovery.rows.count", nil)
	}
	for _, row := range rows {
		key := rowIdentity(row.Relation, &row.Value)
		if !reflect.DeepEqual(expected[key], &row.Value) {
			return fail(Mismatch, "recovery.rows.value", nil)
		}
		delete(expected, key)
	}
	return nil
}

func (w *Worker) recoveryBackend(ctx context.Context, tx *sql.Tx, systemIdentifier string) (Assessment, error) {
	var a Assessment
	err := tx.QueryRowContext(ctx, `SELECT system_identifier::text,
		(extract(epoch FROM (pg_catalog.pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint
		FROM pg_catalog.pg_control_system()`).Scan(&a.SystemIdentifier, &a.PostmasterStart)
	if err != nil {
		return a, classifySQL(err)
	}
	if systemIdentifier == "" || a.SystemIdentifier != systemIdentifier {
		return a, fail(NotReady, "recovery.system_identifier", nil)
	}
	if err = w.checkBackend(ctx, tx, localEvidence{start: a.PostmasterStart}); err != nil {
		return a, classifySQL(err)
	}
	if _, err = tx.ExecContext(ctx, "SELECT pg_catalog.pg_advisory_xact_lock(1296909378,5)"); err != nil {
		return a, classifySQL(err)
	}
	if err := validateMetadata(ctx, tx); err != nil {
		return a, classifySQL(err)
	}
	for i := 1; i < len(relations); i++ {
		var found int
		if err := tx.QueryRowContext(ctx, "SELECT mmdb_apply.validate_relation($1::pg_catalog.regclass)", relations[i]).Scan(&found); err != nil || found != i {
			return a, fail(Invalid, "recovery.schema", err)
		}
	}
	return a, nil
}

// AssessRecovery сверяет всю ограниченную историю, marker и строки одним
// ownership. Доверенный lifecycle сохраняет неизменными schema и PGDATA.
func (w *Worker) AssessRecovery(ctx context.Context, systemIdentifier string, inherited uint64, view gcs.RecoveryView) (Assessment, error) {
	return w.assessRecovery(ctx, systemIdentifier, inherited, view, 0, CheckpointState{})
}

// AdoptRecoveryEpoch сверяет новую регистрацию через GCS и обновляет только
// epoch локального prefix. Исторические applied markers остаются прежними.
func (w *Worker) AdoptRecoveryEpoch(ctx context.Context, systemIdentifier string, inherited uint64, prior protocol.MembershipEpoch) error {
	if prior == 0 || prior >= w.cfg.Origin.Epoch {
		return fail(Invalid, "recovery.epoch.prior", nil)
	}
	view, err := w.gcs.ReadRecoveryCursor(ctx, w.cfg.Cluster, w.cfg.Database, w.cfg.Origin.Member, w.cfg.Origin.Epoch, "", false)
	if err != nil {
		return err
	}
	if view.Target.Origin != w.cfg.Origin || view.Active.ID != "" {
		return fail(NotReady, "recovery.epoch.registry", nil)
	}
	return w.AdoptRecoveryEpochFrom(ctx, systemIdentifier, inherited, prior, view, CheckpointState{})
}

func (w *Worker) AdoptRecoveryEpochFrom(ctx context.Context, systemIdentifier string, inherited uint64, prior protocol.MembershipEpoch, view gcs.RecoveryView, baseline CheckpointState) error {
	if prior == 0 || prior >= w.cfg.Origin.Epoch || view.Target.Origin != w.cfg.Origin || view.Active.ID != "" {
		return fail(NotReady, "recovery.epoch.registry", nil)
	}
	_, err := w.assessRecovery(ctx, systemIdentifier, inherited, view, prior, baseline)
	return err
}

func (w *Worker) AssessRecoveryFrom(ctx context.Context, systemIdentifier string, inherited uint64, view gcs.RecoveryView, baseline CheckpointState) (Assessment, error) {
	return w.assessRecovery(ctx, systemIdentifier, inherited, view, 0, baseline)
}

func (w *Worker) assessRecovery(ctx context.Context, systemIdentifier string, inherited uint64, view gcs.RecoveryView, prior protocol.MembershipEpoch, baseline CheckpointState) (Assessment, error) {
	if baseline.Stream != nil {
		return w.assessStream(ctx, systemIdentifier, inherited, view, prior, baseline.Stream)
	}
	if w.cfg.QualifiedServerSHA256 == "" {
		return Assessment{}, fail(NotReady, "recovery.qualification", nil)
	}
	// Prefix, markers и пользовательские строки читаются из одной версии PGDATA.
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return Assessment{}, classifySQL(err)
	}
	defer tx.Rollback()
	a, err := w.recoveryBackend(ctx, tx, systemIdentifier)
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
	if prior != 0 && a.Watermark != view.Released || a.Watermark < view.Base || a.Watermark > view.End() || inherited > a.Watermark || inherited > view.Released {
		return a, fail(Integrity, "recovery.prefix", nil)
	}
	var markers uint64
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM mmdb_apply.applied").Scan(&markers); err != nil {
		return a, classifySQL(err)
	}
	if markers != a.Watermark {
		return a, fail(Integrity, "recovery.marker.count", nil)
	}
	if view.Base != 0 || len(baseline.Rows) != 0 || len(baseline.Markers) != 0 {
		if err := baseline.Validate(view.Base); err != nil {
			return a, err
		}
	}
	err = view.ValidateDecisions(ctx, 1, a.Watermark, func(decision gcs.RecoveryDecision) error {
		seq := decision.Outcome.Sequence
		var marker CheckpointMarker
		if seq <= view.Base {
			marker = baseline.Markers[seq-1]
			binding, err := EncodeMarker(decision.Outcome, decision.FullTransactionID)
			if err != nil || marker.ID != decision.Outcome.ID || marker.Sequence != seq ||
				marker.DecisionIndex != decision.Outcome.DecisionIndex || marker.Fingerprint != decision.Fingerprint ||
				!bytes.Equal(marker.Binding, binding) {
				return fail(Integrity, "recovery.baseline.binding", err)
			}
		} else {
			m, binding, err := prepare(decision.Outcome.ID, decision, &Metrics{})
			if err != nil {
				return err
			}
			marker = CheckpointMarker{seq, decision.Outcome.ID, decision.Outcome.DecisionIndex, binding, decision.Fingerprint, m.LogicalFingerprint}
		}
		return w.validateRecoveryMarker(ctx, tx, decision, marker, a.Watermark, inherited)
	})
	if err != nil {
		return a, err
	}

	a.Rows, err = checkpointRows(ctx, tx)
	if err != nil {
		return a, err
	}
	if err = validateCheckpointRowsBy(baseline.Rows, view.Base, a.Rows, func(visit func(gcs.RecoveryDecision) error) error {
		return view.ValidateDecisions(ctx, view.Base+1, a.Watermark, visit)
	}); err != nil {
		return a, err
	}
	if _, err = tx.ExecContext(ctx, "SELECT mmdb_apply.flush_observed_wal($1)", w.cfg.QualifiedServerSHA256); err != nil {
		return a, classifySQL(err)
	}
	if prior != 0 {
		if err := tx.Commit(); err != nil {
			return a, classifySQL(err)
		}
	}
	return a, nil
}

func (w *Worker) validateRecoveryMarker(ctx context.Context, tx *sql.Tx, decision gcs.RecoveryDecision, marker CheckpointMarker, watermark, inherited uint64) error {
	ok, err := checkMarker(ctx, tx, decision, marker.Binding, marker.Logical, watermark)
	if err != nil || !ok {
		return fail(Integrity, "recovery.marker.binding", err)
	}
	var generation, localXID string
	var origin, shape bool
	err = tx.QueryRowContext(ctx, `SELECT local_generation,origin_commit,local_xid::text,
			(local_xid::text::numeric % 4294967296)::text=xmin::text
			FROM mmdb_apply.applied WHERE sequence=$1`, marker.Sequence).Scan(&generation, &origin, &localXID, &shape)
	if err != nil {
		return classifySQL(err)
	}
	if !shape || (marker.Sequence <= inherited && (generation == w.cfg.Origin.Generation || origin)) ||
		(marker.Sequence > inherited && generation != w.cfg.Origin.Generation) {
		return fail(Integrity, "recovery.marker.generation", nil)
	}
	if origin {
		owner := decision.Outcome.Grant.Origin
		if decision.Outcome.Decision != gcs.Commit || owner.Member != w.cfg.Origin.Member ||
			owner.Generation != w.cfg.Origin.Generation || owner.Epoch == 0 || owner.Epoch > w.cfg.Origin.Epoch ||
			localXID != strconv.FormatUint(decision.FullTransactionID, 10) {
			return fail(Integrity, "recovery.marker.origin", nil)
		}
	}
	return nil
}

// InstallCheckpoint устанавливает проверенный S1 на пустом target. Наличие
// prefix после прерывания обрабатывает последующий полный AssessRecovery.
func (w *Worker) InstallCheckpoint(ctx context.Context, systemIdentifier, donorGeneration string, decisions []gcs.RecoveryDecision, rows []CheckpointRow) error {
	if w.cfg.QualifiedServerSHA256 == "" || donorGeneration == "" || donorGeneration == w.cfg.Origin.Generation {
		return fail(NotReady, "recovery.restore.identity", nil)
	}
	if err := ValidateCheckpointRows(decisions, rows); err != nil {
		return err
	}
	state := CheckpointState{Rows: rows}
	for _, d := range decisions {
		m, binding, err := prepare(d.Outcome.ID, d, &Metrics{})
		if err != nil {
			return err
		}
		state.Markers = append(state.Markers, CheckpointMarker{d.Outcome.Sequence, d.Outcome.ID, d.Outcome.DecisionIndex, binding, d.Fingerprint, m.LogicalFingerprint})
	}
	return w.installCheckpointState(ctx, systemIdentifier, donorGeneration, state)
}

func (w *Worker) InstallCertifiedCheckpoint(ctx context.Context, systemIdentifier, source string, position uint64, state CheckpointState, observe func(string)) error {
	if state.Stream != nil {
		return w.installStream(ctx, systemIdentifier, position, state.Stream, observe)
	}
	if err := state.Validate(position); err != nil {
		return err
	}
	return w.installCheckpointState(ctx, systemIdentifier, source, state)
}

func (w *Worker) installCheckpointState(ctx context.Context, systemIdentifier, donorGeneration string, state CheckpointState) error {
	if w.cfg.QualifiedServerSHA256 == "" || donorGeneration == "" || donorGeneration == w.cfg.Origin.Generation {
		return fail(NotReady, "recovery.restore.identity", nil)
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return classifySQL(err)
	}
	defer tx.Rollback()
	if _, err := w.recoveryBackend(ctx, tx, systemIdentifier); err != nil {
		return err
	}
	var existing bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM mmdb_apply.prefix)").Scan(&existing); err != nil {
		return classifySQL(err)
	}
	if existing {
		return nil
	}
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mmdb_apply.applied UNION ALL
		SELECT 1 FROM public.accounts UNION ALL SELECT 1 FROM public.accounts_aux)`).Scan(&existing); err != nil || existing {
		return fail(Mismatch, "recovery.restore.nonempty", err)
	}
	if _, err := tx.ExecContext(ctx, "SELECT mmdb_apply.require_durable_commit()"); err != nil {
		return classifySQL(err)
	}
	for _, row := range state.Rows {
		_, err := tx.ExecContext(ctx, "INSERT INTO "+relations[row.Relation]+" (id,shard,amount,enabled,note,body,token) VALUES($1,$2,$3,$4,$5,$6,$7)", fields(&row.Value)...)
		if err != nil {
			return classifySQL(err)
		}
	}
	for _, marker := range state.Markers {
		_, err = tx.ExecContext(ctx, `INSERT INTO mmdb_apply.applied
			(sequence,global_id,decision_index,binding,fingerprint,logical_fingerprint,local_xid,local_generation,origin_commit)
			VALUES($1,$2,$3,$4,$5,$6,pg_catalog.pg_current_xact_id(),$7,false)`,
			marker.Sequence, marker.ID, marker.DecisionIndex, marker.Binding, marker.Fingerprint[:], marker.Logical[:], donorGeneration)
		if err != nil {
			return classifySQL(err)
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO mmdb_apply.prefix(singleton,format,cluster,member,epoch,generation,watermark)
		VALUES(true,2,$1,$2,$3,$4,$5)`, w.cfg.Cluster, w.cfg.Origin.Member, w.cfg.Origin.Epoch, w.cfg.Origin.Generation, len(state.Markers))
	if err != nil {
		return classifySQL(err)
	}
	return classifySQL(tx.Commit())
}

// AssessStoredPrefix проверяет сохранённые bindings без выдачи MWS.
// Полную проверку строк целевого PostgreSQL выполняет обычный P8 после SST.
func (w *Worker) AssessStoredPrefix(ctx context.Context, systemIdentifier string, view gcs.RecoveryView, checkpoint string) (uint64, error) {
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return 0, classifySQL(err)
	}
	defer tx.Rollback()
	if _, err := w.recoveryBackend(ctx, tx, systemIdentifier); err != nil {
		return 0, err
	}
	watermark, err := w.prefix(ctx, tx, localEvidence{})
	if err != nil {
		return 0, err
	}
	first := uint64(1)
	if view.StreamBaseline() {
		stream := &BaselineStream{ID: checkpoint, Position: view.Base}
		if err := w.baselineEvidence(ctx, tx, systemIdentifier, stream, false, ""); err != nil {
			return 0, err
		}
		first = view.Base + 1
	}
	var count uint64
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM mmdb_apply.applied WHERE sequence >= $1", first).Scan(&count); err != nil {
		return 0, classifySQL(err)
	}
	if watermark < first-1 || count != watermark+1-first || watermark > view.End() {
		return 0, fail(Integrity, "recovery.delivery.prefix", nil)
	}
	err = view.ValidateDecisions(ctx, first, watermark, func(d gcs.RecoveryDecision) error {
		binding, err := EncodeMarker(d.Outcome, d.FullTransactionID)
		if err != nil {
			return err
		}
		var valid bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mmdb_apply.applied
			WHERE sequence=$1 AND global_id=$2 AND decision_index=$3 AND fingerprint=$4 AND binding=$5
			AND (local_xid::text::numeric % 4294967296)::text=xmin::text)`,
			d.Outcome.Sequence, d.Outcome.ID, d.Outcome.DecisionIndex, d.Fingerprint[:], binding).Scan(&valid)
		if err != nil || !valid {
			return fail(Integrity, "recovery.delivery.marker", err)
		}
		return nil
	})
	return watermark, err
}
