package gcs

import (
	"context"
	"crypto/rand"
	"time"

	"go.etcd.io/raft/v3"
	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/observability"
)

// Единственная позиция принадлежит Raft loop. После отмены ждём
// ReadState либо смены term, не накапливая запросы внутри RawNode.
type safeRead struct {
	nonce       [16]byte
	term, index uint64
	epoch       protocol.MembershipEpoch
	done        chan error
}

func (l *loop) finishRead(running bool) {
	p := l.read
	if p == nil {
		return
	}
	st := l.raw.BasicStatus()
	switch {
	case !running || st.RaftState != raft.StateLeader || st.GetTerm() != p.term:
		p.done <- unavailable()
	case p.index == 0 || l.applied < p.index:
		return
	case l.membership.Epoch != p.epoch || l.configPending || l.installing || !l.membership.has(l.service.config.Member):
		p.done <- unavailable()
	default:
		p.done <- nil
	}
	l.read = nil
}

func (s *Service) tryReadIndex(ctx context.Context) (bool, error) {
	if !s.config.LeaderReadIndex || !s.config.ExecutionTrial || s.config.VariantBTrial || s.Status().Role != "StateLeader" {
		return false, nil
	}
	if _, ok := ctx.Deadline(); !ok && s.config.TransactionTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.config.TransactionTimeout)
		defer cancel()
	}
	p := &safeRead{done: make(chan error, 1)}
	if _, err := rand.Read(p.nonce[:]); err != nil {
		return false, nil
	}
	started, err := call(s, ctx, false, func(l *loop) (bool, error) {
		st := l.raw.BasicStatus()
		if st.RaftState != raft.StateLeader || l.read != nil || l.installing || l.configPending || l.applied == 0 || l.applied < l.initialCommit || !l.membership.has(s.config.Member) {
			return false, nil
		}
		term, err := l.storage.Term(l.applied)
		if err != nil || term != st.GetTerm() {
			return false, nil
		}
		p.term, p.epoch = term, l.membership.Epoch
		l.read = p
		l.raw.ReadIndex(p.nonce[:])
		return true, nil
	})
	if err == nil && !started {
		return false, nil
	}
	if err == nil {
		select {
		case err = <-p.done:
		case <-ctx.Done():
			err = ctx.Err()
		case <-s.ctx.Done():
			err = unavailable()
		}
	}
	if err != nil {
		s.metrics.Add(observability.ConsensusEvents, "index_unknown", 1)
		return true, foundation.Wrap(foundation.UnknownOutcome, "gcs.read_index", err)
	}
	s.metrics.Add(observability.ConsensusEvents, "index_success", 1)
	return true, nil
}

// Предварительная проверка роли нужна лишь для выбора пути.
func (s *Service) dataBarrier(ctx context.Context, purpose string) error {
	s.metrics.Add(observability.ConsensusEvents, purpose, 1)
	start := time.Now()
	defer func() { s.metrics.Observe("data_barrier", time.Since(start)) }()
	if used, err := s.tryReadIndex(ctx); used {
		return err
	}
	return s.transactionBarrier(ctx)
}

func (s *Service) CoalesceClosures() bool {
	return s.config.SingleClosure && s.config.ExecutionTrial && !s.config.VariantBTrial
}
