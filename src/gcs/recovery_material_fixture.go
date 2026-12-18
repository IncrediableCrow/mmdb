//go:build mmdb_recovery_fixture

package gcs

import (
	"encoding/json"
	"os"

	"mmdb/protocol"
)

// Локальный fixture скрывает выдачу payload после barrier. Согласованные записи
// и metadata не изменяются. В обычной сборке чтения файла нет.
func fixtureWithholdRecoveryMaterial(identity Identity, target Origin, checkpoint string, pinned bool, sequence uint64) bool {
	if !identity.DynamicMembership || target.Member == 0 || sequence == 0 {
		return false
	}
	raw, err := os.ReadFile(os.Getenv("MMDB_RECOVERY_FIXTURE"))
	if err != nil {
		return false
	}
	var cut struct {
		Cluster    protocol.ClusterID
		Member     protocol.MemberID
		Sequence   uint64
		Checkpoint string
		Unpinned   bool
	}
	return json.Unmarshal(raw, &cut) == nil && cut.Cluster == identity.Cluster &&
		cut.Member == target.Member && cut.Sequence == sequence && cut.Checkpoint == checkpoint &&
		(checkpoint == "" || pinned || cut.Unpinned)
}
