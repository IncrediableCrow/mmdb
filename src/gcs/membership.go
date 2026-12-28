package gcs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const MaxReplacementSteps = 96

type ReplacementRequest struct {
	Binding       MemberBinding `json:",omitzero"`
	ID            string
	Expected      Origin
	NewMember     protocol.MemberID
	Phase         string
	Health        [2]Readiness
	Authorization uint64 `json:",omitempty"`
}

const (
	RemoveVoter = "remove"
	AddLearner  = "learner"
	Promote     = "promote"
)

type Membership struct {
	AllocationHighWater protocol.MemberID `json:",omitempty"`
	Bindings            [3]MemberBinding  `json:",omitzero"`
	Voters              [3]protocol.MemberID
	Learner             protocol.MemberID
	Epoch               protocol.MembershipEpoch
	Retired             []protocol.MemberID
	Operation           ReplacementRequest
}

type membershipEntry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

func genesis(id Identity) Membership { return Membership{Voters: id.Voters, Epoch: id.Epoch} }

func (m Membership) voter(id protocol.MemberID) bool {
	return id != 0 && slices.Contains(m.Voters[:], id)
}
func (m Membership) has(id protocol.MemberID) bool      { return m.voter(id) || id != 0 && m.Learner == id }
func (m Membership) Contains(id protocol.MemberID) bool { return m.has(id) }
func (m Membership) identity(genesis Identity) Identity {
	genesis.Voters, genesis.Epoch = m.Voters, m.Epoch
	genesis.learner = m.Learner
	for i, binding := range m.Bindings {
		if binding != (MemberBinding{}) {
			genesis.allocated[i] = m.Voters[i]
		}
	}
	if m.Learner != 0 && m.Operation.Binding != (MemberBinding{}) {
		genesis.allocated[3] = m.Learner
	}
	return genesis
}

// Смена epoch переносит регистрацию поколения, а READY требует нового evidence.
func rebindReadiness(t *transactionState, next Membership) {
	if next.Operation.Binding != (MemberBinding{}) && next.Operation.Phase == RemoveVoter {
		delete(t.baselines, next.Operation.Expected.Member)
		delete(t.delivery, next.Operation.Expected.Member)
	}
	clear(t.atomicRetries)
	for member, prior := range t.readiness {
		if !next.voter(member) {
			delete(t.readiness, member)
			continue
		}
		prior.Origin.Epoch = next.Epoch
		t.readiness[member] = Readiness{Origin: prior.Origin}
	}
}

func (m Membership) conf() *pb.ConfState {
	var ids []uint64
	for _, id := range m.Voters {
		if id != 0 {
			ids = append(ids, uint64(id))
		}
	}
	slices.Sort(ids)
	conf := &pb.ConfState{Voters: ids}
	if m.Learner != 0 {
		conf.Learners = []uint64{uint64(m.Learner)}
	}
	return conf
}

func replacementChange(q ReplacementRequest) (*pb.ConfChange, error) {
	if !validName(q.ID) || q.Expected.Member == 0 || q.Expected.Epoch == 0 ||
		!validName(q.Expected.Generation) || q.NewMember == 0 || uint64(q.NewMember) >= raft.LocalApplyThread ||
		(q.Binding != (MemberBinding{}) && (!q.Binding.Valid() || q.Authorization == 0)) {
		return nil, fmt.Errorf("неверный binding replacement")
	}
	member := uint64(q.NewMember)
	var kind pb.ConfChangeType
	switch q.Phase {
	case RemoveVoter:
		member, kind = uint64(q.Expected.Member), pb.ConfChangeRemoveNode
	case AddLearner:
		kind = pb.ConfChangeAddLearnerNode
	case Promote:
		kind = pb.ConfChangeAddNode
	default:
		return nil, fmt.Errorf("неверная фаза replacement")
	}
	body, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	return &pb.ConfChange{Type: &kind, NodeId: &member, Context: body}, nil
}

func DecodeConfigurationEntry(id Identity, e *pb.Entry) (*pb.ConfChange, ReplacementRequest, error) {
	var q ReplacementRequest
	invalid := fmt.Errorf("несовместимый configuration entry")
	if !id.DynamicMembership || e.GetType() != pb.EntryConfChange || len(e.GetData()) > 1024 {
		return nil, q, invalid
	}
	cc := new(pb.ConfChange)
	if proto.Unmarshal(e.GetData(), cc) != nil || json.Unmarshal(cc.GetContext(), &q) != nil {
		return nil, q, invalid
	}
	expected, err := replacementChange(q)
	if err != nil {
		return nil, q, invalid
	}
	encoded, err := proto.Marshal(expected)
	if err != nil || !bytes.Equal(e.GetData(), encoded) {
		return nil, q, invalid
	}
	return cc, q, nil
}

func (m Membership) next(q ReplacementRequest, index uint64) (Membership, error) {
	slot := slices.Index(m.Voters[:], q.Expected.Member)
	prior := m.Operation
	prior.Phase = q.Phase
	if index <= uint64(m.Epoch) {
		return m, fmt.Errorf("недопустимый индекс replacement")
	}
	switch {
	case q.Phase == RemoveVoter && slot >= 0 && m.Learner == 0 &&
		(m.Operation.Phase == "" || m.Operation.Phase == Promote) &&
		q.Expected.Epoch == m.Epoch && !m.has(q.NewMember) && !slices.Contains(m.Retired, q.NewMember):
		m.Voters[slot] = 0
		if m.Bindings[slot] == (MemberBinding{}) {
			m.Retired = append(slices.Clone(m.Retired), q.Expected.Member)
		}
		m.Bindings[slot] = MemberBinding{}
	case q.Phase == AddLearner && m.Operation.Phase == RemoveVoter && prior == q:
		m.Learner = q.NewMember
	case q.Phase == Promote && m.Operation.Phase == AddLearner && prior == q && m.Learner == q.NewMember:
		empty := slices.Index(m.Voters[:], 0)
		if empty < 0 {
			return m, fmt.Errorf("нет свободного слота promotion")
		}
		m.Voters[empty], m.Learner = m.Learner, 0
		m.Bindings[empty] = q.Binding
	default:
		return m, fmt.Errorf("переход replacement противоречит текущему составу")
	}
	m.Epoch = protocol.MembershipEpoch(index)
	m.Operation = q
	return m, nil
}

func (s *Service) CurrentMembership(ctx context.Context) (Membership, error) {
	return call(s, ctx, false, func(l *loop) (Membership, error) {
		cur := l.membership
		cur.AllocationHighWater = l.transactions.memberHighWater
		cur.Retired = slices.Clone(cur.Retired)
		return cur, nil
	})
}

// Устаревшие entries из предыдущего development-профиля допускаются при replay.
func removalPrerequisites(id Identity, t *transactionState, q ReplacementRequest) bool {
	lease := t.maintenance
	bound := q.Authorization == 0 && lease == nil
	if q.Authorization != 0 {
		bound = replacementLeaseMatches(lease, q)
	}
	return bound && t.quiescent() && len(t.pins) == 0 &&
		t.readiness[q.Expected.Member].Origin == q.Expected && t.eligibleSurvivors(id, q.Expected, q.Health[:])
}

func replacementLeaseMatches(lease *MaintenanceLease, q ReplacementRequest) bool {
	return q.Authorization != 0 && lease != nil && lease.Phase == "REPLACEMENT_AUTHORIZED" && lease.ID == q.ID &&
		lease.Target == q.Expected && lease.NewMember == q.NewMember && lease.Index == q.Authorization && lease.Binding == q.Binding
}

func containsReplacement(id Identity, history []membershipEntry, operation string) bool {
	for _, entry := range history {
		_, q, err := DecodeConfigurationEntry(id, &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: entry.Data})
		if err != nil || q.ID == operation {
			return true
		}
	}
	return false
}

func (s *Service) EnsureLearnerSnapshot(ctx context.Context, epoch protocol.MembershipEpoch) error {
	exists, err := call(s, ctx, false, func(l *loop) (bool, error) {
		if l.membership.Epoch != epoch || l.membership.Learner == 0 {
			return false, unavailable()
		}
		snapshot, err := l.storage.Snapshot()
		return snapshot.GetMetadata().GetIndex() >= uint64(epoch), err
	})
	if exists || err != nil {
		return err
	}
	return s.Compact(ctx)
}

// ProposeReplacement использует отдельный согласованный ConfChange. Результат
// означает принятие proposal, применение проверяется по operation и epoch.
func (s *Service) ProposeReplacement(ctx context.Context, q ReplacementRequest, health []Readiness) error {
	if !s.config.DynamicMembership {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.replacement.profile", nil)
	}
	if q.Phase == Promote && q.Authorization == 0 {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.replacement.postgres_proof", nil)
	}
	if q.Phase == RemoveVoter {
		if len(health) != len(q.Health) {
			return foundation.Wrap(foundation.InvalidConfiguration, "gcs.replacement.health", nil)
		}
		copy(q.Health[:], health)
	}
	cc, err := replacementChange(q)
	if err != nil {
		return err
	}
	_, err = call(s, ctx, true, func(l *loop) (struct{}, error) {
		last, err := l.storage.LastIndex()
		if err != nil {
			return struct{}{}, err
		}
		var gate string
		switch {
		case l.raw.BasicStatus().RaftState != raft.StateLeader:
			gate = "leader_changed"
		case l.configPending:
			gate = "proposal_pending"
		case l.inflight != 0:
			gate = "inflight"
		case l.applied < l.initialCommit:
			gate = "initial_commit"
		case last != l.applied:
			gate = "unapplied_tail"
		case len(l.pending) != 0:
			gate = "pending_commands"
		case l.raw.HasReady():
			gate = "raft_ready"
		}
		if gate != "" {
			return struct{}{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.replacement."+gate, nil)
		}
		if l.membership.Operation == q {
			return struct{}{}, nil
		}
		for _, entry := range l.configHistory {
			_, prior, err := DecodeConfigurationEntry(s.config.Identity, &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: entry.Data})
			if err != nil {
				return struct{}{}, err
			}
			if prior == q {
				return struct{}{}, nil
			}
			if prior.ID == q.ID && (q.Phase == RemoveVoter || prior.Expected != q.Expected || prior.NewMember != q.NewMember) {
				return struct{}{}, foundation.Wrap(foundation.InvalidIdentity, "gcs.replacement.operation", nil)
			}
		}
		if q.Binding == (MemberBinding{}) && len(l.configHistory) >= MaxReplacementSteps {
			return struct{}{}, unavailable()
		}
		if _, err := l.membership.next(q, l.applied+1); err != nil {
			return struct{}{}, err
		}
		if !l.transactions.quiescent() {
			return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.replacement.active", nil)
		}
		if q.Authorization != 0 && len(l.transactions.pins) != 0 {
			return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.replacement.recovery_dependency", nil)
		}
		if q.Phase == RemoveVoter {
			if q.Authorization == 0 || q.Expected.Member == s.config.Member ||
				!removalPrerequisites(l.membership.identity(s.config.Identity), l.transactions, q) {
				return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.replacement.prerequisites", nil)
			}
		}
		if q.Phase == Promote {
			if !replacementLeaseMatches(l.transactions.maintenance, q) ||
				!l.transactions.recoveredLearner(l.membership.identity(s.config.Identity)) {
				return struct{}{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.replacement.postgres_proof", nil)
			}
			caughtUp := false
			l.raw.WithProgress(func(id uint64, typ raft.ProgressType, pr tracker.Progress) {
				if id == uint64(q.NewMember) {
					caughtUp = typ == raft.ProgressTypeLearner && pr.RecentActive && pr.Match >= l.applied
				}
			})
			if !caughtUp {
				return struct{}{}, unavailable()
			}
		}
		if err := l.raw.ProposeConfChange(cc); err != nil {
			return struct{}{}, err
		}
		l.configPending = true
		return struct{}{}, nil
	})
	return err
}

// TransferReplacement передаёт только лидерство. Состав меняет новый
// лидер после повторной проверки обоих выживших на актуальной позиции.
func (s *Service) TransferReplacement(ctx context.Context, q ReplacementRequest, health []Readiness) error {
	if !s.config.DynamicMembership || q.Expected.Member != s.config.Member || q.Phase != RemoveVoter || q.Authorization == 0 || len(health) != 2 {
		return foundation.Wrap(foundation.InvalidConfiguration, "gcs.replacement.transfer", nil)
	}
	copy(q.Health[:], health)
	_, err := call(s, ctx, false, func(l *loop) (struct{}, error) {
		raw := l.raw.BasicStatus()
		if raw.RaftState != raft.StateLeader || l.configPending || l.applied < l.initialCommit || l.applied < q.Authorization || q.Expected.Epoch != l.membership.Epoch ||
			!removalPrerequisites(l.membership.identity(s.config.Identity), l.transactions, q) {
			return struct{}{}, foundation.Wrap(foundation.StaleState, "gcs.replacement.transfer_guard", nil)
		}
		var target uint64
		l.raw.WithProgress(func(id uint64, typ raft.ProgressType, pr tracker.Progress) {
			if typ != raft.ProgressTypeLearner && pr.RecentActive && pr.Match >= l.applied &&
				(id == uint64(q.Health[0].Origin.Member) || id == uint64(q.Health[1].Origin.Member)) && (target == 0 || id < target) {
				target = id
			}
		})
		if target == 0 {
			return struct{}{}, unavailable()
		}
		l.raw.TransferLeader(target)
		return struct{}{}, nil
	})
	return err
}

func (l *loop) replacementTransferAllowed(sender protocol.MemberID, term uint64) bool {
	cfg := l.service.config
	raw := l.raw.BasicStatus()
	lease := l.transactions.maintenance
	return cfg.DynamicMembership && raw.RaftState == raft.StateFollower && raw.GetTerm() == term && raw.Lead == uint64(sender) &&
		lease != nil && lease.Phase == "REPLACEMENT_AUTHORIZED" && lease.Target.Member == sender && lease.Target.Epoch == l.membership.Epoch &&
		lease.Target == l.transactions.readiness[sender].Origin && l.applied >= lease.Index && lease.Index != 0 &&
		l.membership.voter(sender) && l.membership.voter(cfg.Member) && l.transactions.quiescent() && len(l.transactions.pins) == 0
}
