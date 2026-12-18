package gcs

// recoveryMaterial копирует immutable payload перед возвратом recovery view.
func recoveryMaterial(identity Identity, target Origin, checkpoint string, pinned bool, sequence uint64, payload []byte) []byte {
	if fixtureWithholdRecoveryMaterial(identity, target, checkpoint, pinned, sequence) {
		return nil
	}
	return append([]byte(nil), payload...)
}
