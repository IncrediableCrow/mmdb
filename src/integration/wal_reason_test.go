package integration

import (
	"context"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"syscall"
	"testing"
)

func TestCompactionBudget(t *testing.T) {
	for err, reason := range map[error]string{
		foundation.Wrap(foundation.TemporaryUnavailable, "gcs.compact.append_inflight", nil):                                                            "append_inflight",
		foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_validation", foundation.Wrap(foundation.IntegrityViolation, "test", nil)): "integrity",
		foundation.Wrap(foundation.StorageFailure, "publish", syscall.ENOSPC):                                                                           "enospc",
		context.DeadlineExceeded: "deadline", syscall.EINVAL: "other"} {
		if walReason(err) != reason {
			t.Fatal(err)
		}
	}
	st := gcs.Status{Applied: 20, PendingAppend: 1}
	if deferWAL(8, 64, st, 0, "") != "append_inflight" || deferWAL(16, 64, st, 20, "no_progress") != "" {
		t.Fatal("неверный запас")
	}
	st.PendingAppend = 0
	if deferWAL(8, 64, st, 20, "no_progress") == "" || deferWAL(8, 64, st, 19, "no_progress") != "" || deferWAL(8, 64, st, 20, "integrity") != "" {
		t.Fatal("повтор")
	}
}
