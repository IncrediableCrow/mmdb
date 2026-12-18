//go:build mmdb_archive_apply_measure

package gcs

import (
	"log/slog"
	"os"
	"time"
)

var archiveApplyMeasurementLog = slog.New(slog.NewJSONHandler(os.Stderr, nil))

type archiveApplyMeasurement struct {
	start       time.Time
	kind        TransactionOperation
	scans, gets int
	digestBytes int64
}

func beginArchiveApplyMeasurement(kind TransactionOperation) *archiveApplyMeasurement {
	if os.Getenv("MMDB_MEASURE_ARCHIVE_APPLY") != "1" {
		return nil
	}
	return &archiveApplyMeasurement{start: time.Now(), kind: kind}
}

// Считаем только полностью проверенные файлы. Успешный digest читает каждый байт.
func (m *archiveApplyMeasurement) verified(size int64) {
	if m != nil {
		m.scans++
		m.digestBytes += size
	}
}

func (m *archiveApplyMeasurement) point() {
	if m != nil {
		m.gets++
	}
}

func (m *archiveApplyMeasurement) finish(err error) {
	if m != nil {
		archiveApplyMeasurementLog.Info("archive_apply_measurement", "operation", m.kind, "verified_files", m.scans, "digest_bytes", m.digestBytes,
			"point_keys", m.gets, "elapsed_ns", time.Since(m.start).Nanoseconds(), "ok", err == nil)
	}
}

// Наблюдает фактические committed переходы typed retry отдельно от archive I/O.
func beginOperationalApplyMeasurement(phase, admission string) func() {
	if os.Getenv("MMDB_MEASURE_ARCHIVE_APPLY") != "1" {
		return func() {}
	}
	started := time.Now()
	q, _ := decodeTransaction(admission)
	return func() {
		archiveApplyMeasurementLog.Info("operational_apply_measurement", "phase", phase, "operation", q.Operation,
			"elapsed_ns", time.Since(started).Nanoseconds())
	}
}
