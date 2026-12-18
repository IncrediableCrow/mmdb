//go:build mmdb_archive_projection_fixture

package gcs

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

// Проекция включается только в изолированной квалификационной сборке.
// При обычной сборке освобождение записей требует согласованного C5.
func projectValidatedArchiveFixture(m *machine, pub OutcomeArchivePublication, material []byte) error {
	if os.Getenv("MMDB_ARCHIVE_PROJECTION_MEMBER") != strconv.FormatUint(uint64(m.identity.Member), 10) {
		return nil
	}
	dir := os.Getenv("MMDB_ARCHIVE_PROJECTION_DIR")
	if dir == "" {
		return fmt.Errorf("не задан каталог archive projection fixture")
	}
	dir = filepath.Join(dir, strconv.FormatUint(uint64(m.identity.Member), 10))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	index, err := BuildOutcomeArchiveDisk(dir, material, pub.Manifest)
	if err != nil {
		return err
	}
	segment, _, err := decodeOutcomeArchive(material)
	if err != nil {
		return err
	}
	for _, r := range segment.Transactions {
		delete(m.transactions.records, r.ID)
	}
	for _, r := range segment.Commands {
		delete(m.records, r.Command.ID)
	}
	m.transactions.projectedArchive = index
	return nil
}
