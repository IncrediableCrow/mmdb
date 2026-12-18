//go:build !mmdb_snapshot_fixture

package gcs

func prepareSummaryFixture(_ *transactionState, _ map[CommandID]record) error { return nil }
