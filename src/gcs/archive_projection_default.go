//go:build !mmdb_archive_projection_fixture

package gcs

func projectValidatedArchiveFixture(*machine, OutcomeArchivePublication, []byte) error {
	return nil
}
