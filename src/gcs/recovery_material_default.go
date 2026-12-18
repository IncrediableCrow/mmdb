//go:build !mmdb_recovery_fixture

package gcs

func fixtureWithholdRecoveryMaterial(Identity, Origin, string, bool, uint64) bool {
	return false
}
