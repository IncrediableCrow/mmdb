// Package remoteapply применяет подтверждённое решение в одной локальной транзакции.
package remoteapply

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lib/pq"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/writeset"
)

//go:embed metadata.sql
var metadataDDL string

// MetadataDDL возвращает DDL для однократной установки владельцем схемы.
func MetadataDDL() string { return metadataDDL }

type Status string

const (
	Applied        Status = "APPLIED"
	AlreadyApplied Status = "ALREADY_APPLIED"
	NoPosition     Status = "NO_POSITION"
	NotApplied     Status = "NOT_APPLIED"
	Retryable      Status = "RETRYABLE"
	NotReady       Status = "NOT_READY"
	Invalid        Status = "INVALID_MATERIAL"
	Mismatch       Status = "STATE_MISMATCH"
	Integrity      Status = "INTEGRITY_ERROR"
)

// Result описывает только локальную попытку. Потерянный ответ COMMIT
// разрешается повтором с тем же ID и проверкой durable marker.
type Result struct {
	Status    Status
	Decision  gcs.Decision
	Released  bool
	Watermark uint64
	Metrics   Metrics
	Candidate *ReceiptCandidate
}

// ReceiptCandidate описывает совпавший local marker. Публикация
// согласованного receipt остаётся за отдельным квалифицированным контуром.
type ReceiptCandidate struct {
	ID                                 protocol.TransactionID
	Local                              gcs.Origin
	Sequence, DecisionIndex, Watermark uint64
	Fingerprint, LogicalFingerprint    [32]byte
}

type Metrics struct {
	Total, Authority, Validation, Decode, Old, SQL, Metadata, Commit time.Duration
	MaterialBytes, Operations                                        int
}

type Failure struct {
	Status Status
	Phase  string
	cause  error
}

func (e *Failure) Error() string { return e.Phase + ": " + string(e.Status) }
func (e *Failure) Unwrap() error { return e.cause }
func fail(status Status, phase string, err error) error {
	return &Failure{status, phase, err}
}

type Config struct {
	Cluster                           protocol.ClusterID
	Origin                            gcs.Origin // Локальный участник, выполняющий apply.
	Database, User, PGData, SocketDir string
	Port                              uint16
	LockTimeout                       time.Duration
	// Пустое значение оставляет публикацию durable evidence недоступной.
	QualifiedServerSHA256 string
}

type Worker struct {
	cfg Config
	gcs *gcs.Service
	db  *sql.DB
}

func Open(cfg Config, authority *gcs.Service) (*Worker, error) {
	if authority == nil || cfg.Cluster == "" || cfg.Origin.Member == 0 ||
		cfg.Origin.Epoch == 0 || cfg.Origin.Generation == "" ||
		cfg.Database == "" || cfg.User == "" || !filepath.IsAbs(cfg.PGData) ||
		!filepath.IsAbs(cfg.SocketDir) || strings.Contains(cfg.SocketDir, ",") ||
		cfg.Port == 0 || cfg.LockTimeout < time.Millisecond || cfg.LockTimeout > time.Minute ||
		(cfg.QualifiedServerSHA256 != "" && !validID(protocol.TransactionID(cfg.QualifiedServerSHA256))) {
		return nil, fail(NotReady, "apply.config", nil)
	}
	path, err := filepath.EvalSymlinks(cfg.PGData)
	if err != nil {
		return nil, fail(NotReady, "apply.pgdata", err)
	}
	cfg.PGData = path
	query := url.Values{
		"host": {cfg.SocketDir}, "port": {strconv.Itoa(int(cfg.Port))},
		"sslmode": {"disable"}, "client_encoding": {"UTF8"}, "connect_timeout": {"3"},
	}
	dsn := url.URL{Scheme: "postgresql", User: url.User(cfg.User), Path: "/" + cfg.Database, RawQuery: query.Encode()}
	connector, err := pq.NewConnector(dsn.String())
	if err != nil {
		return nil, fail(NotReady, "apply.connect", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	return &Worker{cfg, authority, db}, nil
}

func (w *Worker) Close() error { return w.db.Close() }

type localEvidence struct {
	recovery, watermark uint64
	start               int64
	recovering          bool
}

func (w *Worker) holdReadiness() (*os.File, localEvidence, error) {
	fd, err := syscall.Open(filepath.Join(w.cfg.PGData, "mmdb-readiness"),
		syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, localEvidence{}, fail(NotReady, "apply.readiness.open", err)
	}
	file := os.NewFile(uintptr(fd), "mmdb-readiness")
	valid := false
	defer func() {
		if !valid {
			_ = file.Close()
		}
	}()
	st, err := file.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 ||
		st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, localEvidence{}, fail(NotReady, "apply.readiness.file", err)
	}
	if err := syscall.Flock(fd, syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return nil, localEvidence{}, fail(NotReady, "apply.readiness.lock", err)
	}
	raw, err := io.ReadAll(io.LimitReader(file, 233))
	var e localEvidence
	var profile, generation string
	var epoch, member uint64
	n, scan := fmt.Sscanf(string(raw), "%s %s %d %d %d %d %d\n",
		&profile, &generation, &e.recovery, &e.watermark, &epoch, &member, &e.start)
	if err != nil || scan != nil || n != 7 || len(raw) >= 233 ||
		(profile != "P5/1" && profile != "P8/1") ||
		string(raw) != fmt.Sprintf("%s %s %d %d %d %d %d\n", profile, generation, e.recovery, e.watermark, epoch, member, e.start) ||
		e.recovery == 0 || e.start <= 0 || generation != w.cfg.Origin.Generation ||
		epoch != uint64(w.cfg.Origin.Epoch) || member != uint64(w.cfg.Origin.Member) {
		return nil, localEvidence{}, fail(NotReady, "apply.readiness.binding", err)
	}
	valid = true
	e.recovering = profile == "P8/1"
	return file, e, nil
}

type markerBinding struct {
	SplitFloor        gcs.SplitFloorBinding `json:",omitzero"`
	Grant             gcs.GrantToken
	Decision          gcs.Decision
	Reason            string
	Floor             uint64
	FullTransactionID uint64
}

// EncodeMarker сохраняет одинаковый immutable binding для origin и replay.
func EncodeMarker(out gcs.TransactionOutcome, xid uint64) ([]byte, error) {
	return json.Marshal(markerBinding{SplitFloor: out.SplitFloor, Grant: out.Grant, Decision: out.Decision, Reason: out.Reason, Floor: out.RequiredWatermark, FullTransactionID: xid})
}

func validID(id protocol.TransactionID) bool {
	if len(id) != 64 || string(id) != strings.ToLower(string(id)) {
		return false
	}
	var decoded [32]byte
	_, err := hex.Decode(decoded[:], []byte(id))
	return err == nil
}

func prepare(id protocol.TransactionID, d gcs.RecoveryDecision, m *Metrics) (writeset.Material, []byte, error) {
	begin := time.Now()
	o := d.Outcome
	if !validID(id) ||
		o.ID != id || o.Grant.ID != id || o.Grant.Index == 0 || o.DecisionIndex <= o.Grant.Index ||
		o.DecisionIndex > math.MaxInt64 || o.Grant.Origin.Member == 0 || o.Grant.Origin.Epoch == 0 || o.Grant.Origin.Generation == "" {
		return writeset.Material{}, nil, fail(Invalid, "apply.identity", nil)
	}
	var material writeset.Material
	switch o.Decision {
	case gcs.Commit:
		if !o.ValidSplitFloor() || o.SplitFloor != (gcs.SplitFloorBinding{}) && o.SplitFloor.FullTransactionID != d.FullTransactionID {
			return material, nil, fail(Invalid, "apply.split_floor", nil)
		}
		if o.Reason != "" || uint32(d.FullTransactionID) < 3 || len(d.Material) == 0 {
			return material, nil, fail(Invalid, "apply.commit", nil)
		}
		from := o.Grant.Origin
		m.Validation = time.Since(begin)
		decode := time.Now()
		var err error
		material, err = writeset.Validate(d.Material, d.Fingerprint, writeset.Binding{
			ID: string(id), Grant: o.MaterialGrant(), Member: uint64(from.Member), Epoch: uint64(from.Epoch),
			FullTransactionID: d.FullTransactionID, Floor: o.MaterialFloor(), Generation: from.Generation,
		})
		m.Decode = time.Since(decode)
		if err != nil {
			return material, nil, fail(Invalid, "apply.material", err)
		}
	case gcs.Abort:
		if len(d.Material) != 0 || d.FullTransactionID != 0 || d.Fingerprint != [32]byte{} {
			return material, nil, fail(Invalid, "apply.abort.material", nil)
		}
		if o.Reason == "REVOKED" && o.Sequence == 0 && o.Released {
			return material, nil, nil
		}
		if o.Reason != "ROLLBACK" && o.Reason != "CERTIFICATION" {
			return material, nil, fail(Invalid, "apply.abort.reason", nil)
		}
	default:
		return material, nil, fail(NotReady, "apply.decision", nil)
	}
	if o.Sequence == 0 || o.Sequence > math.MaxInt64 || o.RequiredWatermark+1 != o.Sequence {
		return material, nil, fail(Invalid, "apply.sequence", nil)
	}
	binding, err := EncodeMarker(o, d.FullTransactionID)
	if err != nil {
		return material, nil, fail(Invalid, "apply.binding", err)
	}
	m.MaterialBytes, m.Operations = len(d.Material), len(material.Operations)
	m.Validation = time.Since(begin) - m.Decode
	return material, binding, nil
}

func (w *Worker) Apply(ctx context.Context, id protocol.TransactionID) (Result, error) {
	return w.run(ctx, id, false)
}

// InspectApplied проверяет тот же binding под ownership, без изменения данных.
func (w *Worker) InspectApplied(ctx context.Context, id protocol.TransactionID) (Result, error) {
	return w.run(ctx, id, true)
}

func (w *Worker) run(ctx context.Context, id protocol.TransactionID, inspectOnly bool) (result Result, err error) {
	started := time.Now()
	defer func() {
		result.Metrics.Total = time.Since(started)
		if err != nil {
			var f *Failure
			if !errors.As(err, &f) {
				err = classifySQL(err)
				errors.As(err, &f)
			}
			result.Status = f.Status
			result.Watermark = 0
		}
	}()
	if !validID(id) {
		return result, fail(Invalid, "apply.identity", nil)
	}
	lock, evidence, err := w.holdReadiness()
	if err != nil {
		return result, err
	}
	defer lock.Close()
	start := time.Now()
	d, err := w.gcs.ReadApplyDecision(ctx, w.cfg.Cluster, w.cfg.Database, w.cfg.Origin, id)
	result.Metrics.Authority = time.Since(start)
	if err != nil {
		status := NotReady
		switch foundation.Classify(err) {
		case foundation.UnknownOutcome, foundation.TemporaryUnavailable:
			status = Retryable
		case foundation.IntegrityViolation, foundation.StorageFailure:
			status = Integrity
		}
		return result, fail(status, "apply.authority", err)
	}
	result.Decision, result.Released = d.Outcome.Decision, d.Outcome.Released
	material, binding, err := prepare(id, d, &result.Metrics)
	if err != nil {
		return result, err
	}
	if d.Outcome.Sequence == 0 {
		result.Status = NoPosition
		return result, nil
	}
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	if err = w.checkBackend(ctx, tx, evidence); err != nil {
		return result, err
	}
	start = time.Now()
	watermark, err := w.lockValidatedPrefix(ctx, tx, evidence)
	if err != nil {
		return result, err
	}
	duplicate, err := checkMarker(ctx, tx, d, binding, material.LogicalFingerprint, watermark)
	result.Metrics.Metadata = time.Since(start)
	if err != nil {
		return result, err
	}
	if duplicate {
		result.Status, result.Watermark = AlreadyApplied, watermark
		if d.Outcome.Decision == gcs.Commit {
			result.Candidate = &ReceiptCandidate{ID: id, Local: w.cfg.Origin,
				Sequence: d.Outcome.Sequence, DecisionIndex: d.Outcome.DecisionIndex,
				Watermark: watermark, Fingerprint: d.Fingerprint, LogicalFingerprint: material.LogicalFingerprint}
		}
		return result, nil
	}
	if inspectOnly {
		result.Status, result.Watermark = NotApplied, watermark
		return result, nil
	}
	if watermark+1 != d.Outcome.Sequence {
		return result, fail(NotReady, "apply.gap", nil)
	}
	if _, err = tx.ExecContext(ctx, "SELECT mmdb_apply.require_durable_commit()"); err != nil {
		return result, err
	}
	if err = validateRelations(ctx, tx, material); err != nil {
		return result, err
	}
	for _, operation := range material.Operations {
		if err = applyOperation(ctx, tx, operation, &result.Metrics); err != nil {
			return result, err
		}
	}
	start = time.Now()
	_, err = tx.ExecContext(ctx, `INSERT INTO mmdb_apply.applied
		(sequence,global_id,decision_index,binding,fingerprint,logical_fingerprint,local_xid,local_generation,origin_commit)
		VALUES($1,$2,$3,$4,$5,$6,pg_catalog.pg_current_xact_id(),$7,false)`, d.Outcome.Sequence, id, d.Outcome.DecisionIndex, binding,
		d.Fingerprint[:], material.LogicalFingerprint[:], w.cfg.Origin.Generation)
	if err != nil {
		return result, err
	}
	updated, err := tx.ExecContext(ctx, "UPDATE mmdb_apply.prefix SET watermark=$1 WHERE singleton AND watermark=$2", d.Outcome.Sequence, watermark)
	if err != nil {
		return result, err
	}
	if n, err := updated.RowsAffected(); err != nil || n != 1 {
		return result, fail(Integrity, "apply.watermark", err)
	}
	result.Metrics.Metadata += time.Since(start)
	start = time.Now()
	err = tx.Commit()
	result.Metrics.Commit = time.Since(start)
	if err != nil {
		// Потерянный ответ оставляет локальный исход неопределённым для caller.
		return result, classifySQL(err)
	}
	result.Status, result.Watermark = Applied, d.Outcome.Sequence
	return result, nil
}

func validateRelations(ctx context.Context, tx *sql.Tx, material writeset.Material) error {
	for relation, needed := range relationsNeeded(material.Operations) {
		if !needed {
			continue
		}
		var found int
		err := tx.QueryRowContext(ctx, "SELECT mmdb_apply.validate_relation($1::pg_catalog.regclass)", relations[relation]).Scan(&found)
		if err == nil && found == relation {
			continue
		}
		if err != nil {
			var pg *pq.Error
			if !errors.As(err, &pg) || (pg.Code != "0A000" && pg.Code != "42P01" && pg.Code != "42704") {
				return err
			}
		}
		return fail(Invalid, "apply.schema", err)
	}
	return nil
}

func (w *Worker) lockValidatedPrefix(ctx context.Context, tx *sql.Tx, e localEvidence) (uint64, error) {
	if _, err := tx.ExecContext(ctx, "SELECT pg_catalog.pg_advisory_xact_lock(1296909378,5)"); err != nil {
		return 0, err
	}
	if err := validateMetadata(ctx, tx); err != nil {
		return 0, err
	}
	return w.prefix(ctx, tx, e)
}

func (w *Worker) checkBackend(ctx context.Context, tx *sql.Tx, e localEvidence) error {
	var path, db, user string
	var start int64
	var local, primary, fsync bool
	err := tx.QueryRowContext(ctx, `SELECT pg_catalog.current_setting('data_directory'),
		pg_catalog.current_database(), current_user,
		(extract(epoch FROM (pg_catalog.pg_postmaster_start_time() - TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::bigint,
		pg_catalog.inet_server_addr() IS NULL, NOT pg_catalog.pg_is_in_recovery(),
		pg_catalog.current_setting('fsync') = 'on'`).Scan(&path, &db, &user, &start, &local, &primary, &fsync)
	if err != nil {
		return err
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil || real != w.cfg.PGData || db != w.cfg.Database || user != w.cfg.User ||
		start != e.start || !local || !primary || !fsync {
		return fail(NotReady, "apply.backend", err)
	}
	_, err = tx.ExecContext(ctx, `SELECT pg_catalog.set_config('synchronous_commit','on',true),
		pg_catalog.set_config('search_path','pg_catalog',true),
		pg_catalog.set_config('lock_timeout',$1,true)`, strconv.FormatInt(w.cfg.LockTimeout.Milliseconds(), 10))
	return err
}

// Держим локальные relation locks до COMMIT. Формат provisioning
// предполагает обычные logged таблицы, принадлежащие администратору схемы.
func validateMetadata(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "LOCK TABLE mmdb_apply.prefix, mmdb_apply.applied IN ROW SHARE MODE"); err != nil {
		return err
	}
	var count int
	err := tx.QueryRowContext(ctx, `SELECT count(*) FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_am a ON a.oid=c.relam
		WHERE c.oid IN ('mmdb_apply.prefix'::regclass, 'mmdb_apply.applied'::regclass)
		AND c.relkind='r' AND c.relpersistence='p' AND a.amname='heap'
		AND NOT (c.relhasrules OR c.relhastriggers OR c.relrowsecurity OR c.relispartition OR c.relhassubclass)`).Scan(&count)
	if err != nil {
		return err
	}
	if count != 2 {
		return fail(Integrity, "apply.metadata.schema", nil)
	}
	return nil
}

func (w *Worker) prefix(ctx context.Context, tx *sql.Tx, e localEvidence) (uint64, error) {
	var cluster, generation string
	var member, epoch, watermark uint64
	row := tx.QueryRowContext(ctx, `SELECT cluster,member,epoch,generation,watermark
		FROM mmdb_apply.prefix WHERE singleton AND format=2 FOR UPDATE`)
	if err := row.Scan(&cluster, &member, &epoch, &generation, &watermark); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fail(NotReady, "apply.prefix", err)
		}
		return 0, err
	}
	if cluster != string(w.cfg.Cluster) || member != uint64(w.cfg.Origin.Member) ||
		epoch != uint64(w.cfg.Origin.Epoch) || generation != w.cfg.Origin.Generation ||
		e.watermark > watermark {
		return 0, fail(NotReady, "apply.prefix.binding", nil)
	}
	return watermark, nil
}

func checkMarker(ctx context.Context, tx *sql.Tx, d gcs.RecoveryDecision, binding []byte, logical [32]byte, watermark uint64) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT sequence,global_id,decision_index,binding,fingerprint,logical_fingerprint
		FROM mmdb_apply.applied WHERE global_id=$1 OR sequence=$2 OR decision_index=$3`,
		d.Outcome.ID, d.Outcome.Sequence, d.Outcome.DecisionIndex)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var seq, index uint64
		var id string
		var stored, fingerprint, digest []byte
		if err = rows.Scan(&seq, &id, &index, &stored, &fingerprint, &digest); err != nil {
			return false, err
		}
		if found || seq != d.Outcome.Sequence || id != string(d.Outcome.ID) || index != d.Outcome.DecisionIndex ||
			seq > watermark || !bytes.Equal(stored, binding) || !bytes.Equal(fingerprint, d.Fingerprint[:]) ||
			!bytes.Equal(digest, logical[:]) {
			return false, fail(Integrity, "apply.marker.conflict", nil)
		}
		found = true
	}
	if err = rows.Err(); err != nil {
		return false, err
	}
	if !found && d.Outcome.Sequence <= watermark {
		return false, fail(Integrity, "apply.marker.missing", nil)
	}
	return found, nil
}

func classifySQL(err error) error {
	if err == nil {
		return nil
	}
	var existing *Failure
	if errors.As(err, &existing) {
		return err
	}
	var pg *pq.Error
	if errors.As(err, &pg) {
		switch pg.Code {
		case "40P01", "55P03", "40001", "57014", "57P01", "57P02", "57P03", "53300":
			return fail(Retryable, "apply.postgres.retry", err)
		case "0A000":
			return fail(NotReady, "apply.configuration", err)
		case "23505", "23503", "23514":
			return fail(Integrity, "apply.constraint", err)
		}
		if strings.HasPrefix(string(pg.Code), "08") {
			return fail(Retryable, "apply.postgres.connection", err)
		}
	}
	var network net.Error
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, sql.ErrTxDone) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &network) {
		return fail(Retryable, "apply.local.retry", err)
	}
	return fail(Integrity, "apply.postgres", err)
}
