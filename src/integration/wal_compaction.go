package integration

import (
	"context"
	"mmdb/src/observability"
	"time"
)

// compactLocalWAL обслуживает локальный CURRENT независимо от Raft leadership.
func (r *cluster) compactLocalWAL(m *memberRuntime) {
	tick := time.NewTicker(r.c.ticker())
	defer tick.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
			if !m.mu.TryLock() {
				continue
			}
			store, node := m.store, m.node.Load()
			m.mu.Unlock()
			if store == nil || node == nil {
				continue
			}
			used, limit := store.WALSegments()
			if limit == 0 || used < limit/8 {
				continue
			}
			start := time.Now()
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			err := node.Compact(ctx)
			cancel()
			r.metrics.Observe("wal_compaction", time.Since(start))
			if err == nil {
				r.metrics.Add(observability.Compactions, "ok", 1)
				remaining, _ := store.WALSegments()
				r.log.Info("automatic_wal_compaction", "member", m.spec.ID, "segments_before", used,
					"segments_after", remaining, "elapsed", time.Since(start))
			} else {
				r.metrics.Add(observability.Compactions, "error", 1)
			}
		}
	}
}
