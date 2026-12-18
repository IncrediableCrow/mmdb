//go:build !mmdb_archive_transfer_fixture

package gcs

import "log/slog"

func observeP123Applied(*slog.Logger, *transactionState, uint64, *record)             {}
func observeP123Suffix(*slog.Logger, *transactionState, uint64, RecoveryView, string) {}
