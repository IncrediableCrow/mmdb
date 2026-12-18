package storage

import (
	"fmt"
	"slices"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

func buildView(s state, previous *view, load gcs.SnapshotArchiveLoader, applied ...*gcs.AppliedArchiveSnapshot) (*view, error) {
	m := raft.NewMemoryStorage()
	base := s.Snapshot.GetMetadata().GetIndex()
	term := s.Snapshot.GetMetadata().GetTerm()
	if base != 0 {
		// Обычный WAL append сохраняет тот же закрытый snapshot. Чтение
		// с диска, установка и compaction проверяют образ заново.
		if previous == nil || previous.state.Snapshot != s.Snapshot || previous.state.Identity != s.Identity {
			switch {
			case len(applied) != 0:
				if !applied[0].Matches(s.Identity, s.Snapshot) {
					return nil, fmt.Errorf("compaction вне проверенного applied snapshot")
				}
			default:
				if err := gcs.ValidateSnapshotWithArchive(s.Identity, s.Snapshot, load); err != nil {
					return nil, err
				}
			}
		}
		if err := m.ApplySnapshot(s.Snapshot); err != nil {
			return nil, err
		}
	}
	for i, e := range s.Entries {
		if e == nil || e.GetIndex() != base+uint64(i)+1 || e.GetTerm() == 0 || e.GetTerm() < term ||
			e.GetTerm() > s.Hard.GetTerm() || len(e.GetData()) > maxEntry {
			return nil, fmt.Errorf("некорректная log entry %d", e.GetIndex())
		}
		if e.GetType() != pb.EntryNormal {
			if _, _, err := gcs.DecodeConfigurationEntry(s.Identity, e); err != nil {
				return nil, err
			}
		}
		term = e.GetTerm()
	}
	if s.Hard.GetCommit() < base || s.Hard.GetCommit() > base+uint64(len(s.Entries)) ||
		s.Hard.GetTerm() < term || (s.Hard.GetVote() != 0 && (s.Hard.GetTerm() == 0 ||
		s.Hard.GetVote() >= raft.LocalApplyThread || !s.Identity.DynamicMembership &&
		!slices.Contains(s.Identity.Voters[:], protocol.MemberID(s.Hard.GetVote())))) {
		return nil, fmt.Errorf("несовместимый HardState")
	}
	if err := m.Append(s.Entries); err != nil {
		return nil, err
	}
	if s.Hard != nil {
		if err := m.SetHardState(s.Hard); err != nil {
			return nil, err
		}
	}
	return &view{state: s, log: m}, nil
}

func splice(old state, b gcs.Batch) (state, error) {
	if old.Format == 0 {
		return old, fmt.Errorf("storage не инициализирован")
	}
	next := old
	if !raft.IsEmptyHardState(b.HardState) {
		term, vote := b.HardState.GetTerm(), b.HardState.GetVote()
		if term < old.Hard.GetTerm() || b.HardState.GetCommit() < old.Hard.GetCommit() ||
			term == old.Hard.GetTerm() && old.Hard.GetVote() != 0 && vote != old.Hard.GetVote() {
			return old, fmt.Errorf("откат HardState")
		}
		next.Hard = proto.CloneOf(b.HardState)
	}
	base := old.Snapshot.GetMetadata().GetIndex()
	if !raft.IsEmptySnap(b.Snapshot) {
		index := b.Snapshot.GetMetadata().GetIndex()
		if index <= base || index <= old.Hard.GetCommit() {
			return old, fmt.Errorf("устаревший snapshot")
		}
		next.Snapshot = proto.CloneOf(b.Snapshot)
		next.Entries = nil
		base = index
	}
	if len(b.Entries) > 0 {
		first := b.Entries[0].GetIndex()
		if first <= base || first <= old.Hard.GetCommit() || first-base-1 > uint64(len(next.Entries)) {
			return old, fmt.Errorf("замена committed prefix или разрыв log")
		}
		next.Entries = append(slices.Clone(next.Entries[:first-base-1]), cloneEntries(b.Entries)...)
	}
	return next, nil
}

func cloneEntries(entries []*pb.Entry) []*pb.Entry {
	result := make([]*pb.Entry, len(entries))
	for i, e := range entries {
		result[i] = proto.CloneOf(e)
	}
	return result
}
