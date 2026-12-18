//go:build mmdb_snapshot_fixture

package storage

import "testing"

func TestLearnerRecoveryLearnerSummaryInstallation(t *testing.T) {
	qualificationMembership(t, 3, true)
}
