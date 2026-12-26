package adapter

import (
	"context"
	"net"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
)

// Не удерживаем retry slot во время выбора. Один наблюдатель на активный
// домен прерывает только ожидание подсказки при потере backend.
func (p *Probe) fairFinalize(ctx context.Context, conn *net.UnixConn, node *gcs.Service, scope gcs.TransactionScope, token gcs.ExecutionToken, xid uint64, refusals map[foundation.Kind]int) (gcs.TransactionOutcome, error) {
	stale := func() bool {
		return p.Leader() != node || node.OperationalRuntime(token.Owner) != token.Runtime || adapterPeerClosed(conn)
	}
	var empty gcs.TransactionOutcome
	last := foundation.Wrap("timeout", "adapter.finalize.hint", nil)
	for attempt := 0; ctx.Err() == nil; attempt++ {
		if stale() {
			return empty, foundation.Wrap(foundation.StaleState, "adapter.finalize.authority", nil)
		}
		st := node.Status()
		wait, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(25 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-wait.Done():
					return
				case <-tick.C:
					now := node.Status()
					if now.Term != st.Term || now.Leader != st.Leader || stale() {
						cancel()
						return
					}
				}
			}
		}()
		selected := p.FinalizeTurn != nil && p.FinalizeTurn(wait, node, token)
		cancel()
		<-done
		if ctx.Err() != nil {
			break
		}
		if stale() {
			return empty, foundation.Wrap(foundation.StaleState, "adapter.finalize.authority", nil)
		}
		now := node.Status()
		if now.Leader != st.Leader || now.Term != st.Term {
			select {
			case <-ctx.Done():
			case <-time.After(25 * time.Millisecond):
			}
			continue
		}
		if !selected {
			p.Metrics.Add(observability.FinalizeEvents, "fallback", 1)
			return p.waitFinalizationChange(ctx, conn, node, scope, token, xid, last, refusals)
		}
		if attempt > 0 {
			p.Metrics.Add(observability.FinalizeEvents, "retry", 1)
		}
		out, err := p.observedFinalize(ctx, conn, node, scope, token, xid)
		code := foundation.Classify(err)
		if refusals != nil && code != "" {
			refusals[code]++
		}
		if !retryableFinalization(code) {
			return out, err
		}
		last = err
	}
	p.Metrics.Add(observability.FinalizeEvents, "expired", 1)
	return empty, last
}
