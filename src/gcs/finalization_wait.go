package gcs

import (
	"context"
	"os"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// finalizationSignal содержит только данные, изменение которых может
// разблокировать локальную попытку. Канал принадлежит циклу RSM.
type finalizationSignal struct {
	frontier, release uint64
	active            protocol.TransactionID
	receipts          [3]ApplyReceipt
	permissions       [executionDomains]executionSlot
	runtime           uint64
	epoch             protocol.MembershipEpoch
	window            bool
}

func (l *loop) publishFinalizationChange(before finalizationSignal, restored bool) {
	if l.finalizationChanged != nil && (restored || before != l.finalizationSignal()) {
		close(l.finalizationChanged)
		l.finalizationChanged = nil
	}
}

func (l *loop) finalizationSignal() finalizationSignal {
	t := l.transactions
	member := l.service.config.Member
	signal := finalizationSignal{
		frontier: t.sequence, release: t.floor, active: t.active,
		permissions: t.executionPermissions[member], runtime: t.atomicRetries[member].Runtime,
		epoch: l.membership.Epoch, window: t.readyPublicationActive(l.membership.identity(l.service.config.Identity), l.applied),
	}
	if depth := t.sequence - t.floor; depth > 0 && depth <= pendingLimit {
		signal.receipts = t.records[t.pending[depth-1]].Receipts
	}
	return signal
}

// FinalizationNotifications включает эксперимент только для Variant B.
func (s *Service) FinalizationNotifications() bool {
	return s.config.VariantBTrial && witnessNotifications
}

var witnessNotifications = os.Getenv("MMDB_P12_WITNESS_WAIT") == "1"

// ExecutionFinalizationWait возвращает локальную подсказку или канал
// изменения. Наблюдение и получение канала выполняются в одном вызове
// цикла RSM. Канал не создаёт право на GRANT или Decide.
func (s *Service) ExecutionFinalizationWait(ctx context.Context, token ExecutionToken) (<-chan struct{}, error) {
	if !s.config.VariantBTrial || token.Owner.Member != s.config.Member {
		return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.pending.wait", nil)
	}
	return call(s, ctx, false, func(l *loop) (<-chan struct{}, error) {
		t := l.transactions
		id := l.membership.identity(s.config.Identity)
		if _, ok := t.liveExecution(id, token); !ok {
			return nil, foundation.Wrap(foundation.StaleState, "gcs.pending.execution", nil)
		}
		w := t.predecessorHint(token.Owner)
		if t.active == "" && !t.readyPublicationActive(id, l.applied) && t.pendingWitness(id, token.Owner, w) == "" {
			return nil, nil
		}
		if l.finalizationChanged == nil {
			l.finalizationChanged = make(chan struct{})
		}
		return l.finalizationChanged, nil
	})
}
