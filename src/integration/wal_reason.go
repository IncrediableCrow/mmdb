package integration

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"syscall"

	"mmdb/src/foundation"
)

// Учитываем вложенную причину, а не только внешний класс ошибки проверки snapshot.
func walReason(err error) string {
	var path *fs.PathError
	reason := "other"
	for e := err; e != nil; e = errors.Unwrap(e) {
		if x, ok := e.(*foundation.Error); ok {
			if x.Kind == foundation.IntegrityViolation {
				return "integrity"
			}
			switch x.Operation {
			case "gcs.compact.append_inflight", "gcs.compact.no_applied", "gcs.compact.archive_pending", "gcs.compact.no_progress", "gcs.compact.append_full", "gcs.compact.stale_snapshot", "gcs.compact.installing":
				reason = strings.TrimPrefix(x.Operation, "gcs.compact.")
			case "gcs.snapshot.state_validation":
				reason = "validation"
			case "gcs.snapshot.state_boundary":
				reason = "snapshot"
			case "gcs.snapshot.state_archive_required":
				reason = "archive_required"
			case "gcs.inbox.full":
				reason = "inbox_full"
			}
		}
	}
	switch {
	case errors.Is(err, syscall.ENOSPC):
		return "enospc"
	case errors.As(err, &path):
		return "filesystem"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	}
	return reason
}
