package gcs

import (
	"fmt"

	pb "go.etcd.io/raft/v3/raftpb"
)

// ValidateOfflineWindow сверяет durable committed состояние с ранее
// подготовленным окном. Снимок должен содержать согласованный lease:
// неподтверждённый локальный журнал не является полномочием.
func ValidateOfflineWindow(id Identity, snapshot *pb.Snapshot, entries []*pb.Entry, commit uint64,
	load SnapshotArchiveLoader, expected MaintenanceLease, release uint64) error {
	m, err := restoreWithArchive(id, snapshot, load)
	if err != nil {
		return err
	}
	if expected.Phase != "STOP_ALLOWED" || expected.Stop == (StopAuthority{}) ||
		m.applied < expected.Index || m.transactions.maintenance == nil ||
		*m.transactions.maintenance != expected {
		return fmt.Errorf("offline_window: snapshot не содержит applicable lease")
	}
	for _, entry := range entries {
		if entry.GetIndex() > commit {
			break
		}
		if _, err := m.apply(entry); err != nil {
			return err
		}
	}
	t := m.transactions
	if m.applied != commit || !t.quiescent() || t.floor != release || t.sequence != release ||
		t.maintenance == nil || *t.maintenance != expected || len(t.pins) != 0 ||
		m.membership.Epoch != expected.Target.Epoch || m.membership.Learner != 0 {
		return fmt.Errorf("offline_window: committed состояние расходится с подготовленным окном")
	}
	return nil
}
