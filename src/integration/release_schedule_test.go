package integration

import (
	"testing"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

func TestReleaseScheduleBoundedFallback(t *testing.T) {
	now := time.Now()
	out := gcs.TransactionOutcome{Grant: gcs.GrantToken{Index: 5}, DecisionIndex: 6}
	var schedule releaseSchedule
	check := func(at time.Time, preferred uint64, expected string) {
		t.Helper()
		got := schedule.attempt(at, out, 2, protocol.MemberID(preferred))
		if got != expected {
			t.Fatalf("ожидали %s, получили %s", expected, got)
		}
	}
	check(now, 1, "deferred")
	check(now.Add(releaseFallbackDelay/2), 3, "deferred")
	check(now.Add(releaseFallbackDelay), 3, "fallback")
	check(now, 2, "preferred")
	check(now, 0, "uncoordinated")
	out.DecisionIndex++
	check(now.Add(time.Second), 1, "deferred")
}
