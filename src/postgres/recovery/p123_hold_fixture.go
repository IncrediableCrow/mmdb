//go:build mmdb_archive_transfer_fixture

package recovery

import (
	"context"
	"errors"
	"os"
	"time"
)

// Пауза находится до получения suffix. Raft, ordered apply и receipts работают штатно.
func p123BeforeRestoreSuffix(ctx context.Context) error {
	path := os.Getenv("MMDB_TEST_P123_RESTORE_CUT")
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := os.WriteFile(path+".reached", nil, 0600); err != nil {
		return err
	}
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
				return nil
			} else if err != nil {
				return err
			}
		}
	}
}
