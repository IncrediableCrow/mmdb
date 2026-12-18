package gcs

import (
	"context"
	"fmt"
	"net"
	"strconv"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
)

// LearnerEnrollment задаёт доверенную deployment границу первого snapshot.
type LearnerEnrollment struct {
	WitnessBindings [2]MemberBinding `json:",omitzero"`
	Cluster         protocol.ClusterID
	Member          protocol.MemberID
	Authorization   uint64
	Epoch           protocol.MembershipEpoch
	Survivors       [2]protocol.MemberID
	Endpoint        string
	Certificate     string
}

func (e LearnerEnrollment) Valid() bool {
	host, port, err := net.SplitHostPort(e.Endpoint)
	number, portErr := strconv.ParseUint(port, 10, 16)
	return err == nil && host != "" && portErr == nil && number >= 1024 && shaTextDigest(e.Certificate) &&
		e.Cluster != "" && e.Member != 0 && e.Authorization > 0 && uint64(e.Epoch) > e.Authorization &&
		e.Survivors[0] != 0 && e.Survivors[0] < e.Survivors[1] &&
		e.Member != e.Survivors[0] && e.Member != e.Survivors[1]
}

func (e LearnerEnrollment) hasSurvivor(id protocol.MemberID) bool {
	return id == e.Survivors[0] || id == e.Survivors[1]
}

func (e LearnerEnrollment) matches(cluster protocol.ClusterID, m Membership, lease *MaintenanceLease) bool {
	for i, survivor := range e.Survivors {
		for slot, member := range m.Voters {
			if member == survivor && m.Bindings[slot] != e.WitnessBindings[i] {
				return false
			}
		}
	}
	q := m.Operation
	return e.Valid() && e.Cluster == cluster && m.Epoch == e.Epoch && m.Learner == e.Member &&
		m.voter(e.Survivors[0]) && m.voter(e.Survivors[1]) &&
		(m.Voters[0] == 0 || m.Voters[1] == 0 || m.Voters[2] == 0) &&
		q.Phase == AddLearner && q.NewMember == e.Member && q.Authorization == e.Authorization &&
		(q.Binding == (MemberBinding{}) || q.Binding == (MemberBinding{Endpoint: e.Endpoint, Certificate: e.Certificate})) &&
		replacementLeaseMatches(lease, q)
}

// CheckEnrollmentSnapshot проверяет binding до получения archive dependencies.
func CheckEnrollmentSnapshot(id Identity, e LearnerEnrollment, sender protocol.MemberID, snap *pb.Snapshot) error {
	meta := snap.GetMetadata()
	state, err := decodeStateSnapshot(snap)
	if err != nil || !id.DynamicMembership || id.Member != e.Member || !e.hasSurvivor(sender) ||
		state.Index != meta.GetIndex() || state.Term == 0 || state.Term != meta.GetTerm() ||
		state.Index < uint64(e.Epoch) || state.Cluster != id.Cluster || state.Epoch != id.Epoch {
		return fmt.Errorf("snapshot вне согласованной enrollment границы")
	}
	m, err := recoverConfiguration(id, state.snapshotState)
	if err != nil || !e.matches(id.Cluster, m, state.Transactions.Maintenance) ||
		meta.GetConfState() == nil || meta.GetConfState().Equivalent(m.conf()) != nil {
		return fmt.Errorf("snapshot не подтверждает согласованное назначение learner")
	}
	return nil
}

// ConfirmLearnerEnrollment подтверждает актуальность lease в одном applied
// срезе после barrier. Старый voter без quorum не может подтвердить запрос.
func (s *Service) ConfirmLearnerEnrollment(ctx context.Context, e LearnerEnrollment) error {
	if !e.Valid() || !e.hasSurvivor(s.config.Member) || e.Cluster != s.config.Cluster || !s.config.DynamicMembership {
		return fmt.Errorf("неверный scope подтверждения enrollment")
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return err
	}
	_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
		if !e.matches(s.config.Cluster, l.membership, l.transactions.maintenance) {
			return struct{}{}, fmt.Errorf("назначение learner устарело")
		}
		return struct{}{}, nil
	})
	return err
}
