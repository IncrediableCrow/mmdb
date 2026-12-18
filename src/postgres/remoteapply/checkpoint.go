package remoteapply

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"strconv"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

// MaxCheckpointBytes ограничивает сохраняемый canonical S1.
const MaxCheckpointBytes = 4 << 20

type CheckpointMarker struct {
	Sequence             uint64
	ID                   protocol.TransactionID
	DecisionIndex        uint64
	Binding              []byte
	Fingerprint, Logical [32]byte
}

type CheckpointState struct {
	Rows    []CheckpointRow
	Markers []CheckpointMarker
	Stream  *BaselineStream `json:"-"`
}

func (s CheckpointState) Digests() (logical, metadata [32]byte, err error) {
	type markerIdentity struct {
		Sequence, DecisionIndex uint64
		ID                      protocol.TransactionID
		Logical                 [32]byte
	}
	logicalMarkers := make([]markerIdentity, len(s.Markers))
	for i, m := range s.Markers {
		logicalMarkers[i] = markerIdentity{m.Sequence, m.DecisionIndex, m.ID, m.Logical}
	}
	raw, err := json.Marshal(struct {
		Rows    []CheckpointRow
		Markers []markerIdentity
	}{s.Rows, logicalMarkers})
	if err != nil {
		return logical, metadata, err
	}
	markers, err := json.Marshal(s.Markers)
	if err != nil {
		return logical, metadata, err
	}
	return sha256.Sum256(raw), sha256.Sum256(markers), nil
}

func (s CheckpointState) Validate(position uint64) error {
	if uint64(len(s.Markers)) != position || len(s.Rows) > recoveryRowLimit {
		return fail(Integrity, "checkpoint.state.size", nil)
	}
	for i, m := range s.Markers {
		if m.Sequence != uint64(i+1) || !validID(m.ID) || m.DecisionIndex == 0 || len(m.Binding) == 0 {
			return fail(Integrity, "checkpoint.marker.shape", nil)
		}
	}
	for i, row := range s.Rows {
		if row.Relation == 0 || int(row.Relation) >= len(relations) {
			return fail(Integrity, "checkpoint.relation", nil)
		}
		if i > 0 {
			old := rowIdentity(s.Rows[i-1].Relation, &s.Rows[i-1].Value)
			key := rowIdentity(row.Relation, &row.Value)
			if old.Relation > key.Relation || old.Relation == key.Relation &&
				(old.ID > key.ID || old.ID == key.ID && old.Shard >= key.Shard) {
				return fail(Integrity, "checkpoint.rows.order", nil)
			}
		}
	}
	return nil
}

// CaptureCheckpointState захватывает одну версию prefix, markers и строк.
// MWS не входит в authoritative view, сверяются исходные bindings и fingerprint.
func (w *Worker) CaptureCheckpointState(ctx context.Context, system string, view gcs.RecoveryView) (CheckpointState, error) {
	var state CheckpointState
	if w.cfg.QualifiedServerSHA256 == "" {
		return state, fail(NotReady, "recovery.qualification", nil)
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return state, classifySQL(err)
	}
	defer tx.Rollback()
	if _, err = w.recoveryBackend(ctx, tx, system); err != nil {
		return state, err
	}
	watermark, err := w.prefix(ctx, tx, localEvidence{})
	if err != nil {
		return state, classifySQL(err)
	}
	if watermark != view.Released || view.End() != watermark {
		return state, fail(NotReady, "checkpoint.exact_position", nil)
	}
	r, err := tx.QueryContext(ctx, `SELECT sequence,global_id,decision_index,binding,fingerprint,logical_fingerprint
	      FROM mmdb_apply.applied ORDER BY sequence`)
	if err != nil {
		return state, classifySQL(err)
	}
	defer r.Close()
	var markerBytes int
	err = view.ValidateDecisions(ctx, 1, watermark, func(d gcs.RecoveryDecision) error {
		if !r.Next() {
			return fail(Integrity, "checkpoint.marker.count", r.Err())
		}
		var row CheckpointMarker
		var fp, logical []byte
		if err = r.Scan(&row.Sequence, &row.ID, &row.DecisionIndex, &row.Binding, &fp, &logical); err != nil {
			return classifySQL(err)
		}
		if len(fp) != 32 || len(logical) != 32 {
			return fail(Integrity, "checkpoint.marker.count", nil)
		}
		copy(row.Fingerprint[:], fp)
		copy(row.Logical[:], logical)
		binding, err := EncodeMarker(d.Outcome, d.FullTransactionID)
		if err != nil || row.Sequence != d.Outcome.Sequence || row.ID != d.Outcome.ID ||
			row.DecisionIndex != d.Outcome.DecisionIndex || row.Fingerprint != d.Fingerprint || string(row.Binding) != string(binding) {
			return fail(Integrity, "checkpoint.marker.authority", err)
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return err
		}
		markerBytes += len(raw)
		if markerBytes > MaxCheckpointBytes {
			return fail(Integrity, "checkpoint.marker.size", nil)
		}
		state.Markers = append(state.Markers, row)
		return nil
	})
	if err != nil {
		return state, err
	}
	if r.Next() {
		return state, fail(Integrity, "checkpoint.marker.count", nil)
	}

	if err = r.Err(); err != nil {
		return state, classifySQL(err)
	}
	if err = r.Close(); err != nil {
		return state, classifySQL(err)
	}
	state.Rows, err = checkpointRows(ctx, tx)
	if err != nil {
		return state, err
	}
	if err = state.Validate(watermark); err != nil {
		return state, err
	}
	if _, err = tx.ExecContext(ctx, "SELECT mmdb_apply.flush_observed_wal($1)", w.cfg.QualifiedServerSHA256); err != nil {
		return state, classifySQL(err)
	}
	return state, nil
}

func checkpointRows(ctx context.Context, tx *sql.Tx) ([]CheckpointRow, error) {
	var result []CheckpointRow
	for i := 1; i < len(relations); i++ {
		rows, err := tx.QueryContext(ctx, "SELECT "+rowProjection()+" FROM "+relations[i]+" ORDER BY id,shard LIMIT "+strconv.Itoa(recoveryRowLimit+1))
		if err != nil {
			return nil, classifySQL(err)
		}
		for rows.Next() && len(result) <= recoveryRowLimit {
			row, err := scanRow(rows)
			if err != nil {
				rows.Close()
				return nil, classifySQL(err)
			}
			result = append(result, CheckpointRow{uint8(i), *row})
		}
		err = rows.Err()
		rows.Close()
		if err != nil || len(result) > recoveryRowLimit {
			return nil, fail(Integrity, "recovery.rows.limit", err)
		}
	}
	return result, nil
}
