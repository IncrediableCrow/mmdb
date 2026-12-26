package integration

import (
	"context"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/observability"
)

// До четверти лимита пропускаем тик при известной занятости append.
// Порог запуска остаётся 1/8. Граница защитной перепаковки в storage — 3/4.
// Status служит только подсказкой. Проверка GCS остаётся обязательной.
func deferWAL(used, limit int, st gcs.Status, last uint64, reason string) string {
	if used >= limit/4 {
		return ""
	}
	if reason == "no_progress" && last == st.Applied {
		return "no_progress"
	}
	if st.PendingAppend != 0 {
		return "append_inflight"
	}
	return ""
}

// compactLocalWAL обслуживает локальный CURRENT независимо от Raft leadership.
func (r *cluster) compactLocalWAL(m *memberRuntime) {
	tick := time.NewTicker(r.c.ticker())
	defer tick.Stop()
	var previous *gcs.Service
	var lastApplied uint64
	var reason string
	var last time.Time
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
			if previous != node || limit == 0 || used < limit/8 {
				previous = node
				reason = ""
				last = time.Time{}
				if limit == 0 || used < limit/8 {
					continue
				}
			}
			st := node.Status()
			if skip := deferWAL(used, limit, st, lastApplied, reason); skip != "" {
				r.metrics.Add(observability.CompactionDeferred, skip, 1)
				continue
			}
			start := time.Now()
			interval := int64(0)
			if !last.IsZero() {
				interval = start.Sub(last).Microseconds()
			}
			last = start
			lastApplied = st.Applied
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			err := node.Compact(ctx)
			cancel()
			elapsed := time.Since(start)
			r.metrics.Observe("wal_compaction", elapsed)
			left, _ := store.WALSegments()
			var snapshot any
			if o := node.Observation(); o != nil {
				snapshot = o.Snapshot
			}
			attrs := []any{"member", m.spec.ID, "term", st.Term, "applied", st.Applied, "snapshot", snapshot, "segments_before", used, "segments_after", left, "elapsed_us", elapsed.Microseconds(), "interval_us", interval}
			reason = ""
			if err == nil {
				r.metrics.Add(observability.Compactions, "ok", 1)
				r.log.Info("automatic_wal_compaction", append(attrs, "elapsed", elapsed)...)
			} else {
				reason = walReason(err)
				r.metrics.Add(observability.Compactions, "error", 1)
				r.metrics.Add(observability.CompactionReasons, reason, 1)
				r.log.Warn("automatic_wal_failure", append(attrs, "reason", reason)...)
			}
		}
	}
}
