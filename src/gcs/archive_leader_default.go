//go:build !mmdb_archive_transfer_fixture

package gcs

func allowArchiveFixtureTimeoutNow() bool { return false }
