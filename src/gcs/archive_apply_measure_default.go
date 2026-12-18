//go:build !mmdb_archive_apply_measure

package gcs

// Обычная сборка не публикует измерения каждой команды.
type archiveApplyMeasurement struct{}

func beginArchiveApplyMeasurement(TransactionOperation) *archiveApplyMeasurement { return nil }
func (*archiveApplyMeasurement) verified(int64)                                  {}
func (*archiveApplyMeasurement) point()                                          {}
func (*archiveApplyMeasurement) finish(error)                                    {}

func beginOperationalApplyMeasurement(string, string) func() { return func() {} }
