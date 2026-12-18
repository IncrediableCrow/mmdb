//go:build mmdb_archive_transfer_fixture

package remoteapply

import (
	"fmt"
	"os"
	"path/filepath"
)

// Перехватывает ответ только после успешного applied результата.
func (w *Worker) dropCompletionReply(operation string) bool {
	directory := os.Getenv("MMDB_TEST_P12_COMPLETION_REPLY")
	if directory == "" {
		return false
	}
	path := filepath.Join(directory, fmt.Sprintf("%s-%d", operation, w.cfg.Origin.Member))
	return os.Rename(path, path+".reached") == nil
}
