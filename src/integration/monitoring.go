package integration

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	gometrics "runtime/metrics"
	"strings"
	"syscall"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/recovery"
)

func waitingMetrics(metrics *observability.Recorder) {
	if metrics == nil {
		return
	}
	sample := observability.Sample{}
	sample.Set("cluster_initialized", "Local runtime has loaded cluster configuration.", 0)
	sample.Set("postgres_up", "Local PostgreSQL availability observed by the runtime.", 0)
	sample.Set("gcs_up", "Local GCS loop running.", 0)
	metrics.Publish(sample, false)
}

func (r *cluster) monitor(m *memberRuntime) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	goHeap := []gometrics.Sample{{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/heap/allocs:objects"}}
	for {
		gometrics.Read(goHeap)
		r.metrics.UpdateGoHeap(goHeap[0].Value.Uint64(), goHeap[1].Value.Uint64())
		r.sampleLocal(m)
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (r *cluster) sampleLocal(m *memberRuntime) {
	sample := observability.Sample{}
	sample.Set("cluster_initialized", "Local runtime has loaded cluster configuration.", 1)
	sample.Set("go_goroutines", "Live goroutines in the MMDB process.", float64(runtime.NumGoroutine()))
	sample.Bool("postgres_up", "Local PostgreSQL availability observed by the runtime.", m.pgOnline.Load())
	var observed *gcs.Observation
	if node := m.node.Load(); node != nil {
		observed = node.Observation()
	}
	if observed != nil {
		age := time.Since(observed.At)
		sample.Set("raft_observation_age_seconds", "Age of locally published Raft state.", age.Seconds())
		if age > 5*time.Second {
			observed = nil
		}
	}
	sample.Bool("raft_observation_available", "Local Raft observation exists within its freshness limit.", observed != nil)
	// Отдельно различаем отсутствие GCS от просроченного наблюдения.
	if observed != nil || m.node.Load() == nil {
		sample.Bool("gcs_up", "Local GCS loop running.", observed != nil && observed.Raft.State == "running")
	}
	a := r.authorityObservation.Load()
	freshAuthority := a != nil && time.Since(a.at) <= 5*time.Second
	sample.Bool("authority_observation_available", "An explicit readiness observation is available within its freshness limit.", freshAuthority)
	if a != nil {
		sample.Set("authority_observation_age_seconds", "Age of last explicit readiness observation.", time.Since(a.at).Seconds())
	}
	if freshAuthority {
		sample.Bool("cluster_quorum", "Quorum result from a recent explicit authoritative readiness check.", a.quorum)
		if a.ready != nil {
			sample.Bool("node_ready", "Local agreed READY at last explicit readiness check.", *a.ready)
		}
		if a.admission != nil {
			sample.Bool("node_admission_available", "Local eligibility at last explicit readiness check.", *a.admission)
		}
	}
	if observed != nil {
		o := observed
		sample.Bool("raft_is_leader", "Local Raft role is leader.", o.Raft.State == "running" && o.Raft.Role == "StateLeader")
		sample.Bool("raft_leader_known", "Local Raft has a known leader. Does not prove quorum.", o.Raft.State == "running" && o.Raft.Leader != 0)
		sample.Set("raft_term", "Last locally observed term.", float64(o.Raft.Term))
		sample.Set("raft_commit_index", "Locally known Raft commit index.", float64(o.Raft.Committed))
		sample.Set("raft_applied_index", "Local applied Raft index.", float64(o.Raft.Applied))
		sample.Set("raft_apply_lag_entries", "Local commit minus applied index.", distance(o.Raft.Committed, o.Raft.Applied))
		sample.Set("raft_pending_proposals", "Entries in the local submission deduplication map.", float64(o.Raft.Pending))
		sample.Set("raft_snapshot_index", "Last successfully installed local Raft snapshot index.", float64(o.Snapshot))
		sample.Set("cluster_membership_epoch", "Locally applied membership epoch.", float64(o.Raft.Epoch))
		sample.Set("cluster_voters", "Voters in locally applied membership.", float64(o.Voters))
		if o.Voters > 0 {
			sample.Set("cluster_required_voters", "Majority of locally applied voter set.", float64(o.Voters/2+1))
		}
		sample.Set("release_position", "Locally applied strict RELEASE floor.", float64(o.Release))
		sample.Set("agreed_frontier", "Locally applied decision sequence.", float64(o.Frontier))
		sample.Set("release_lag_positions", "Locally applied decision frontier minus RELEASE.", distance(o.Frontier, o.Release))
		sample.Set("immutable_pending", "Local immutable commits awaiting RELEASE.", float64(o.ImmutablePending))
		sample.Set("pending_decisions", "Locally applied pending decision depth.", float64(o.PendingDecisions))
		sample.Set("archive_through", "Locally applied authoritative archive coverage.", float64(o.ArchiveThrough))
		sample.Set("retention_material_floor", "Locally agreed retired material floor.", float64(o.MaterialFloor))
		sample.Set("registration_slots_used", "Active transaction registration records.", float64(o.SlotsUsed))
		sample.Set("registration_slots_capacity", "Active transaction registration limit.", float64(o.SlotsCapacity))
		sample.Set("recovery_pins", "Recovery pins in applied state.", float64(o.Pins))
		sample.Bool("stop_reservations", "Applied stop reservation exists.", o.Stop)
		sample.Bool("replacement_active", "Applied replacement is active.", o.Replacement)
		sample.Bool("maintenance_active", "Applied maintenance lease exists.", o.Maintenance)
		sample.Bool("managed_recovery_active", "Applied exceptional restart-close lease exists.", o.RestartClose)
		sample.Bool("node_draining", "Applied drain targets the local voter.", o.Draining)
		if r.executionTrial {
			sample.Set("execution_domains_in_use", "Local voter execution allocations not closed.", float64(o.ExecutionUsed))
			sample.Set("execution_domains_capacity", "Supported execution domains per voter.", float64(o.ExecutionCapacity))
			sample.Set("revoked_unclosed_allocations", "Local revoked allocations awaiting closure. Not proof of lost evidence.", float64(o.RevokedUnclosed))
			sample.Bool("finalization_slot_occupied", "Applied global serializer slot occupied.", o.Finalizer)
		}
	}
	sample.Set("retention_gate", "Local retention gate, 0 open, 1 preparing, 2 hard hold.", float64(m.retentionAdmissionHeld.Load()))
	if r.peer != nil {
		depth, capacity, active := r.peer.transportObservation()
		sample.Set("transport_queue_depth", "Queued outgoing Raft frames across active routes.", float64(depth))
		sample.Set("transport_queue_capacity", "Total queue capacity across active routes.", float64(capacity))
		sample.Set("transport_rpc_in_flight", "Outgoing Raft HTTP requests in flight.", float64(active))
	}
	if m.mu.TryLock() {
		if m.store != nil {
			current, _ := m.store.WALSegments()
			sample.Set("gcs_wal_segments", "Segments in the active GCS WAL generation.", float64(current))
		}
		if m.last.PostgreSQLChecked && m.last.PostgreSQLOnline && m.pgOnline.Load() {
			sample.Set("local_applied_position", "Most recent locally verified PostgreSQL prefix.", float64(m.last.LocalWatermark))
			if observed != nil {
				sample.Set("replication_lag_positions", "Locally observed RELEASE minus PostgreSQL prefix.", distance(observed.Release, m.last.LocalWatermark))
			}
		}
		switch m.last.Phase {
		case recovery.Assessing, recovery.Reconciling, recovery.CatchingUp, recovery.RestoreRequired, recovery.Restoring, recovery.Validating, recovery.ReadyPending:
			sample.Set("recovery_active", "Local recovery phase requires or performs work.", 1)
		case recovery.Ready, recovery.LearnerRecovered:
			sample.Set("recovery_active", "Local recovery phase requires or performs work.", 0)
		}
		m.mu.Unlock()
	}
	if r.peer != nil {
		v := r.peer.replacement.Load()
		r.metrics.Replacement(v)
		sample.Bool("replacement_observed", "Leader has observed an outstanding replacement.", v != nil)
		if v != nil {
			sample.Set("replacement_last_progress_age_seconds", "Age of last locally observed replacement phase transition.", max(0, time.Since(v.Progress).Seconds()))
		}
	}
	r.metrics.Publish(sample, false)
}

type authoritySample struct {
	at               time.Time
	quorum           bool
	ready, admission *bool
}

func (r *cluster) recordAuthority(report HealthReport) {
	if r.metrics == nil || report.Quorum == nil {
		return
	}
	s := &authoritySample{at: time.Now(), quorum: *report.Quorum}
	if len(report.Members) == 1 {
		m := report.Members[0]
		s.ready = m.AgreedReady
		if m.AgreedReady != nil && m.Admission != "unknown" {
			eligible := m.Admission == "eligible_at_observation"
			s.admission = &eligible
		}
	}
	r.authorityObservation.Store(s)
}

func distance(high, low uint64) float64 {
	return float64(max(high, low) - low)
}

func (r *cluster) monitorStorage(m *memberRuntime) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
		r.sampleStorage(ctx, m)
		cancel()
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (r *cluster) sampleStorage(ctx context.Context, m *memberRuntime) {
	sample := observability.Sample{}
	var stat syscall.Statfs_t
	if syscall.Statfs(r.c.Directory, &stat) == nil {
		sample.Set("storage_available_bytes", "Bytes available to the runtime on its state filesystem.", float64(stat.Bavail)*float64(stat.Bsize))
	}
	remaining := 20000
	for _, item := range []struct{ path, metric, skip, prefix string }{
		{"raft", "gcs_wal", "", "segment-"},
		{"data/pg_wal", "postgres_wal", "", ""},
		{"data", "postgres_data", "pg_wal", ""},
		{"outcome-archive", "archive", "active", ""},
		{"outcome-archive/active", "derived_index", "", ""},
	} {
		size, blocks, objects, err := treeSize(ctx, r.c.memberPath(m.spec, item.path), item.skip, item.prefix, &remaining, 0)
		sample.Bool(item.metric+"_measurement_available", "Filesystem scan completed within budget.", err == nil)
		if err == nil {
			sample.Set(item.metric+"_bytes", "Observed logical size of regular files in this storage class.", float64(size))
			sample.Set(item.metric+"_allocated_bytes", "Observed allocated file blocks in this storage class.", float64(blocks))
			if item.metric == "archive" {
				sample.Set("archive_objects", "Regular files in the local archive tree, including staging material.", float64(objects))
			}
		}
	}
	r.metrics.Publish(sample, true)
}

var scanLimit = errors.New("превышен бюджет обхода хранилища")

func treeSize(ctx context.Context, path, skip, prefix string, remaining *int, depth int) (size, blocks, count int64, err error) {
	if ctx.Err() != nil || depth > 12 || *remaining <= 0 {
		return 0, 0, 0, scanLimit
	}
	dir, err := os.Open(path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer dir.Close()
	for {
		entries, readErr := dir.ReadDir(64)
		for _, e := range entries {
			*remaining--
			if ctx.Err() != nil || *remaining < 0 {
				return 0, 0, 0, scanLimit
			}
			if e.Name() == skip || e.Type()&os.ModeSymlink != 0 {
				continue
			}
			if e.IsDir() {
				a, b, c, err := treeSize(ctx, filepath.Join(path, e.Name()), "", prefix, remaining, depth+1)
				if err != nil {
					return 0, 0, 0, err
				}
				size, blocks, count = size+a, blocks+b, count+c
			} else if strings.HasPrefix(e.Name(), prefix) {
				info, err := e.Info()
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					return 0, 0, 0, err
				}
				if info.Mode().IsRegular() {
					size += info.Size()
					if raw, ok := info.Sys().(*syscall.Stat_t); ok {
						blocks += raw.Blocks * 512
					}
					count++
				}
			}
		}
		if readErr == io.EOF {
			return size, blocks, count, nil
		}
		if readErr != nil {
			return 0, 0, 0, readErr
		}
	}
}
