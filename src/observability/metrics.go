// Package observability содержит локальные недолговечные измерения.
package observability

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

type family struct {
	name, help, label string
	values            []string
	histogram         bool
}

type Metric uint8

const (
	AdmissionAttempts Metric = iota
	AdmissionRefusals
	Unknown
	Completion
	Stages
	Proposals
	ProposalFailures
	LeaderChanges
	Elections
	AppliedDecisions
	Releases
	OrderedApply
	Compactions
	TransportFrames
	TransportDrops
	Certification
	RetentionCycles
	CertificationDependencies
	CertificationConflicts
	DurableReceipts
	ExecutionRevocations
	ManagedRecovery
	TransportRPC
	TransportBytes
	TransportOverflow
	RecoveryOperations
	RecoveryBytes
	RecoveryPositions
	AdmissionWaitReasons
	GoHeapAllocationBytes
	GoHeapAllocationObjects
	BackendEvents
	BackendErrors
	BackendStageFailures
	BackendLoss
	BackendRefusals
	FinalizationFailures
	ReadinessTransitions
	Barriers
	QueueEvents
	ReserveOne
	ReserveTwo
	DomainTransitions
	CompactionReasons
	CompactionDeferred
	FinalizeEvents
	FinalizeGates
	InsertEvents
	CertificationSuffix
	AppliedGrants
	ReplacementBlocked
	RecoveryEvents
	CompletionEvents
	ConsensusEvents
	ProposalKinds
	AppliedKinds
	MaintenanceEvents
)

func counter(name, help, label, values string) family {
	return family{name, help, label, strings.Fields(values), false}
}

const reserveResults = "budget local_busy pending_unknown boundary_occupied agreed_occupied reserved unknown authority unavailable other"

var families = [...]family{
	InsertEvents:         counter("insert_certification_total", "Backend INSERT proof boundaries, accepted means matching capture before Decide.", "result", "attempt fallback negative accepted mismatch"),
	CertificationSuffix:  counter("certification_suffix_positions_total", "Positions in locally submitted certification checks.", "", ""),
	AppliedGrants:        counter("finalization_grants_total", "New grants applied by this voter, including grants without a decision.", "", ""),
	FinalizeEvents:       counter("finalize_events_total", "Local origin requests and leader scheduler events. Grants are observed at origin.", "event", "candidate call retry grant eligible selected competing repeated bypass cancelled fallback expired term_changed rejected"),
	FinalizeGates:        counter("finalize_gate_total", "Leader eligibility gate transitions by bounded reason.", "reason", "admission_occupied insufficient_watermark insufficient_healthy_participants stale_execution ready_publication_occupied participant_draining membership_transition other"),
	CompactionReasons:    counter("gcs_wal_compaction_errors_total", "Automatic WAL compaction calls that returned an error.", "reason", "append_inflight no_applied archive_pending no_progress append_full stale_snapshot installing validation snapshot archive_required inbox_full integrity enospc filesystem deadline cancelled other"),
	CompactionDeferred:   counter("gcs_wal_compaction_deferred_total", "Local WAL scheduler ticks skipped before Compact.", "reason", "append_inflight no_progress"),
	QueueEvents:          counter("admission_queue_events_total", "Local FIFO transitions and rechecks.", "event", "queued dequeued overflow timeout cancelled signal fallback retry"),
	ReserveOne:           counter("reserve_domain_1_total", "Local reserve checks for domain one.", "result", reserveResults),
	ReserveTwo:           counter("reserve_domain_2_total", "Local reserve checks for domain two.", "result", reserveResults),
	DomainTransitions:    counter("execution_transitions_total", "Origin adapter execution boundaries, not proof of client receipt.", "phase", "permission_sent sql_observed finalize decision_pending post_lock revoke"),
	BackendEvents:        counter("backend_events_total", "Received backend boundaries. Begin counts frontend entries, ack is IPC evidence only.", "event", "begin step ack error insert"),
	BackendErrors:        counter("backend_errors_total", "Managed errors observed at the PostgreSQL log hook.", "sqlstate", "57P03 55P03 40001 40003 08006 57P01 57014 55000 23505 23502 0A000 other"),
	BackendStageFailures: counter("backend_stage_failures_total", "Managed backend errors by last observed stage.", "stage", BackendStages),
	BackendRefusals:      counter("backend_refusals_total", "Observed 57P03 by backend check.", "stage", BackendStages),
	BackendLoss:          counter("backend_event_losses_total", "Reported earlier send failures or invalid local events. Lower bound.", "cause", "send invalid consumer"),
	ReadinessTransitions: counter("applied_readiness_transitions_total", "Local member readiness at the applied RELEASE floor, including replay.", "to", "ready behind"),
	ReplacementBlocked:   counter("replacement_checks_total", "Leader coordination checks by bounded reason.", "reason", "active_transaction pending_release pending_execution_closure waiting_pin_release waiting_promotion waiting_snapshot waiting_recovery_evidence waiting_completion waiting_leader_transfer membership_epoch_changed lease_phase_changed membership_read_failed inspect_admission_failed survivor_health_failed proposal_pending proposal_rejected proposal_unknown"),
	RecoveryEvents:       counter("recovery_events_total", "Local recovery and lookup observations.", "event", "archive_rebuild archive_build archive_published archive_reclaimed archive_cleanup_failed archive_validation_failed archive_build_failed replacement_retry replacement_progress outcome_commit outcome_abort outcome_unresolved"),
	CompletionEvents:     counter("completion_events_total", "Local worker calls, exact receipt observations and advisory scheduling events.", "event", "reuse reuse_rejected memo_invalid publish repeat_receipt release_call repeat_release skip publisher deferred fallback ack_wait ack_fallback wake"),
	ConsensusEvents:      counter("consensus_events_total", "Local authority calls, ReadIndex outcomes and suppressed concurrent close attempts.", "event", "read_authority apply_authority index_success index_unknown duplicate_close"),
	ProposalKinds:        counter("consensus_proposals_total", "Local Raft proposal submissions by operation.", "kind", consensusKinds),
	AppliedKinds:         counter("consensus_applied_total", "Applied records per replica including rejected commands.", "kind", consensusKinds),
	Barriers:             counter("transaction_barriers_total", "Calls of the explicit transaction barrier on this service.", "", ""),
	FinalizationFailures: counter("finalization_failures_total", "Failed origin FINALIZE requests by cause.", "reason", "no_leader insufficient_watermark insufficient_healthy_participants stale_retry stale_state stale_execution unknown_command_outcome admission_occupied ready_publication_occupied pending_predecessor_unproven pending_capacity pending_frontier_changed pending_origin_occupied timeout other"),
	AdmissionAttempts:    counter("admission_attempts_total", "Authenticated split-floor execution opens on this origin.", "", ""),
	AdmissionRefusals: counter("admission_refusals_total", "Explicit busy outcomes chosen on the split-floor execution path.", "reason",
		"no_leader runtime_pending revoke_drain reserve_readiness_changed reserve_domains_changed runtime_changed retention_hard retention_soft maintenance_authority origin_changed delivery_pending readiness_pending readiness_below_release readiness_above_release execution_domains_full revoked_pending_closure waiter_occupied queue_full reserve_budget execute_budget reserve_unknown execute_unknown execute_unavailable admission_timeout admission_observation timeout other"),
	Unknown:                   counter("transaction_unknown_total", "Server-observed UNKNOWN and uncertain IPC delivery.", "stage", "reserve grant decision_authority decision_lookup decision_reply completion ipc_response other"),
	Completion:                counter("transaction_completion_total", "Original ACK evidence and Unix IPC write outcomes on this origin.", "result", "evidence written write_failed"),
	MaintenanceEvents:         counter("maintenance_events_total", "Local retention and recovery events.", "reason", "soft_start hard_start delta_reclose pressure_reclose post_cut_check ready_lag ready_ahead ready_withdrawn ready_origin ready_evidence catching_up replay_error"),
	Stages:                    {"transaction_stage_duration_seconds", "Local intervals on observed execution and completion paths.", "stage", strings.Fields("release_to_ack_ipc ack_ipc_to_close completion_pass receipt_observation completion_hint_wait data_barrier finalize_scheduler finalize_forwarded finalize_hint admission admission_wait queue_wait domain_wait reserve_pending execute_permission domain_hold release_to_closure domain_reuse reserve grant execution decide decision_lookup ack_evidence ipc_response ordered_apply receipt release certification raft_submit wal_compaction retention retention_soft_gate retention_drain checkpoint_capture checkpoint_copy checkpoint_validation checkpoint_adopt retirement archive_build archive_holder_ack archive_activation recovery_publish retention_first_permission retention_first_ack raft_rpc transport_queue management_request recovery durable_authority observed_wal_flush grant_to_slot_exit decision_to_first_receipt decision_to_second_receipt second_receipt_to_release local_request forwarded_request " + BackendStages), true},
	Proposals:                 counter("raft_proposals_total", "Successfully submitted Raft service commands including forwarded commands and barriers.", "route", "local forwarded"),
	ProposalFailures:          counter("raft_proposal_failures_total", "Errors returned by local command submission.", "", ""),
	LeaderChanges:             counter("raft_leader_changes_total", "Locally observed changes to announced leader, including loss.", "", ""),
	Elections:                 counter("raft_elections_total", "Local transitions into candidate, excluding pre-vote.", "", ""),
	AppliedDecisions:          counter("transaction_decisions_total", "Decisions newly applied locally. Aggregate one voter only.", "decision", "commit abort certification_abort other"),
	Releases:                  counter("release_total", "Positions advanced by locally applied RELEASE, excluding snapshot install.", "", ""),
	OrderedApply:              counter("ordered_apply_total", "Local ordered apply calls by result.", "result", "ok error"),
	Compactions:               counter("gcs_wal_compactions_total", "Local automatic WAL compaction calls by result.", "result", "ok error"),
	TransportFrames:           counter("transport_frames_total", "Outgoing Raft frames offered to the transport.", "type", "heartbeat heartbeat_response append empty_append append_response proposal snapshot other"),
	TransportDrops:            counter("transport_queue_drops_total", "Outgoing Raft frames rejected by transport.", "", ""),
	Certification:             counter("certification_attempts_total", "Local apply certification calls by result.", "result", "pass conflict invalid stale"),
	RetentionCycles:           counter("retention_cycles_total", "Locally applied changes advancing the active archive boundary.", "", ""),
	CertificationDependencies: counter("certification_dependencies_total", "Locally checked dependencies by captured shape.", "type", "relation exact_key"),
	CertificationConflicts:    counter("certification_aborts_total", "Certification conflicts by first proven dependency class.", "reason", "relation_read exact_read write_write"),
	DurableReceipts:           counter("durable_receipt_publications_total", "Locally confirmed receipt publication calls, including idempotent confirmations.", "", ""),
	ExecutionRevocations:      counter("execution_revocations_total", "Newly applied revocations for the local voter.", "", ""),
	ManagedRecovery:           counter("managed_recovery_total", "Newly applied managed restart-close reservations.", "", ""),
	TransportRPC:              counter("transport_rpc_total", "Outbound Raft HTTP calls and inbound management requests by result.", "result", "raft_ok raft_error raft_timeout management_authorized management_rejected"),
	TransportBytes:            counter("transport_payload_bytes_total", "Raft protobuf payload bytes offered for HTTP transmission.", "direction", "sent received"),
	TransportOverflow:         counter("transport_queue_overflow_total", "Raft outgoing frames refused because a queue was full.", "", ""),
	RecoveryOperations:        counter("recovery_operations_total", "Local bounded baseline recovery calls by result.", "result", "ok error"),
	RecoveryBytes:             counter("recovery_transfer_bytes_total", "Bytes of successfully imported S1 checkpoints.", "", ""),
	RecoveryPositions:         counter("recovery_replayed_positions_total", "Positions replayed by local baseline recovery calls.", "", ""),
	AdmissionWaitReasons:      counter("admission_waits_total", "Origin admission waits by the initial observed blocker.", "reason", "retention_soft delivery_pending readiness_pending readiness_below_release readiness_above_release execution_domains_full revoked_pending_closure other"),
	GoHeapAllocationBytes:     counter("go_heap_allocated_bytes_total", "Cumulative Go heap allocations in bytes since process start.", "", ""),
	GoHeapAllocationObjects:   counter("go_heap_allocated_objects_total", "Cumulative Go heap allocations in objects since process start.", "", ""),
}

var buckets = [...]float64{.0001, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

type instrument struct {
	count atomic.Uint64
	sum   atomic.Uint64
	bins  [len(buckets)]atomic.Uint64
}

type gauge struct {
	help  string
	value float64
}

type snapshot struct {
	at     time.Time
	values Sample
}

type completionClock struct {
	number       uint64
	release, ack time.Time
}

func (r *Recorder) Replacement(p *ReplacementProgress) {
	if r != nil {
		r.replacement.Store(p)
	}
}

type Recorder struct {
	replacement                atomic.Pointer[ReplacementProgress]
	workers                    atomic.Int64
	clocks                     [2]atomic.Pointer[completionClock]
	queueDepth, queueCapacity  atomic.Int64
	finalizeDepth, finalizeAge atomic.Int64
	start                      time.Time
	data                       [len(families)][]instrument
	local                      atomic.Pointer[snapshot]
	disk                       atomic.Pointer[snapshot]
}

type contextKey struct{}

func WithRecorder(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, contextKey{}, r)
}

func FromContext(ctx context.Context) *Recorder {
	r, _ := ctx.Value(contextKey{}).(*Recorder)
	return r
}

func New() *Recorder {
	r := &Recorder{start: time.Now()}
	for i, f := range families {
		r.data[i] = make([]instrument, max(1, len(f.values)))
	}
	return r
}

func (r *Recorder) instrument(m Metric, label string) *instrument {
	if r == nil {
		return nil
	}
	f := families[m]
	idx := 0
	if len(f.values) != 0 {
		idx = slices.Index(f.values, label)
		if idx < 0 {
			idx = slices.Index(f.values, "other")
			if idx < 0 {
				return nil
			}
		}
	}
	return &r.data[m][idx]
}

func (r *Recorder) Add(m Metric, label string, n uint64) {
	if value := r.instrument(m, label); value != nil {
		value.count.Add(n)
	}
}

func (r *Recorder) Observe(stage string, elapsed time.Duration) {
	if value := r.instrument(Stages, stage); value != nil {
		bin := sort.SearchFloat64s(buckets[:], elapsed.Seconds())
		value.sum.Add(uint64(max(0, elapsed)))
		if bin == len(buckets) {
			value.count.Add(1)
		} else {
			value.bins[bin].Add(1)
		}
	}
}

// UpdateGoHeap получает встроенные монотонные счётчики процесса.
func (r *Recorder) UpdateGoHeap(bytes, objects uint64) {
	r.data[GoHeapAllocationBytes][0].count.Store(bytes)
	r.data[GoHeapAllocationObjects][0].count.Store(objects)
}

// Sample принадлежит одному фоновому сборщику до публикации.
type Sample map[string]gauge

func (s Sample) Set(name, help string, value float64) {
	s["mmdb_"+name] = gauge{help, value}
}

func (s Sample) Bool(name, help string, value bool) {
	n := 0.
	if value {
		n = 1
	}
	s.Set(name, help, n)
}

func (r *Recorder) Publish(s Sample, disk bool) {
	p := &snapshot{at: time.Now(), values: maps.Clone(s)}
	if disk {
		r.disk.Store(p)
	} else {
		r.local.Store(p)
	}
}

const localTTL = 5 * time.Second
const diskTTL = 3 * time.Minute

type Observation struct {
	Source     string   `json:"source"`
	AgeSeconds *float64 `json:"age_seconds"`
	Available  bool     `json:"available"`
}

type ReplacementProgress struct {
	Operation, Phase, LastConfirmed, Next, Reason, Detail string
	Index, Epoch                                          uint64
	Started, Progress, Summary                            time.Time
}
type Diagnostic struct {
	Replacement   *ReplacementProgress `json:"replacement,omitempty"`
	Version       int                  `json:"version"`
	Authoritative bool                 `json:"authoritative"`
	Sources       []Observation        `json:"sources"`
	Values        map[string]float64   `json:"values"`
}

func (r *Recorder) Queue(depth, capacity int) {
	if r != nil {
		r.queueCapacity.Store(int64(capacity))
		r.queueDepth.Store(int64(depth))
	}
}
func (r *Recorder) Finalizers(n int, age time.Duration) {
	if r != nil {
		r.finalizeDepth.Store(int64(n))
		r.finalizeAge.Store(int64(age))
	}
}
func (r *Recorder) gauges(now time.Time) (Sample, []Observation) {
	out := Sample{}
	out.Set("completion_workers_active", "Workers currently in a completion pass.", float64(r.workers.Load()))
	if limit := r.queueCapacity.Load(); limit > 0 {
		out.Set("admission_queue_capacity", "Bound on local FIFO including its head.", float64(limit))
		out.Set("admission_queue_depth", "Local admission entries including head.", float64(r.queueDepth.Load()))
	}
	out.Set("finalize_queue_depth", "Live requests in the local leader advisory queue.", float64(r.finalizeDepth.Load()))
	out.Set("finalize_oldest_eligible_seconds", "Oldest locally eligible queued request at last scheduler observation.", time.Duration(r.finalizeAge.Load()).Seconds())
	out.Set("runtime_up", "MMDB service process serving this exporter.", 1)
	out.Set("runtime_uptime_seconds", "Time since the exporter was enabled in this process.", now.Sub(r.start).Seconds())
	observations := make([]Observation, 0, 2)
	for _, source := range []struct {
		name   string
		sample *snapshot
		ttl    time.Duration
	}{{"local", r.local.Load(), localTTL}, {"storage", r.disk.Load(), diskTTL}} {
		observation := Observation{Source: source.name}
		if source.sample != nil {
			age := max(0, now.Sub(source.sample.at).Seconds())
			observation.AgeSeconds = &age
			out.Set(source.name+"_observation_age_seconds", "Age of last successful observation.", age)
			if now.Sub(source.sample.at) <= source.ttl {
				maps.Copy(out, source.sample.values)
				observation.Available = true
			}
		}
		out.Bool(source.name+"_observation_available", "Observation exists and is within the freshness limit.", observation.Available)
		observations = append(observations, observation)
	}
	return out, observations
}

func (r *Recorder) Diagnostic() Diagnostic {
	values, sources := r.gauges(time.Now())
	result := Diagnostic{Replacement: r.replacement.Load(), Version: 1, Sources: sources, Values: make(map[string]float64, len(values))}
	for key, value := range values {
		result.Values[key] = value.value
	}
	for _, metric := range []Metric{ReplacementBlocked, RecoveryEvents, CompletionEvents, ConsensusEvents, BackendEvents, BackendErrors, BackendRefusals, BackendLoss, FinalizationFailures, QueueEvents, ReserveOne, ReserveTwo, DomainTransitions, AdmissionRefusals, CompactionReasons, CompactionDeferred, FinalizeEvents, FinalizeGates, InsertEvents, Certification, CertificationDependencies, CertificationConflicts, AppliedDecisions} {
		for i, label := range families[metric].values {
			result.Values["mmdb_"+families[metric].name+"."+label] = float64(r.data[metric][i].count.Load())
		}
	}
	return result
}

func (r *Recorder) render() []byte {
	var out bytes.Buffer
	sample, _ := r.gauges(time.Now())
	for _, name := range slices.Sorted(maps.Keys(sample)) {
		v := sample[name]
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", name, v.help, name, name, v.value)
	}
	for i, f := range families {
		name := "mmdb_" + f.name
		kind := "counter"
		if f.histogram {
			kind = "histogram"
		}
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n", name, f.help, name, kind)
		for j := range r.data[i] {
			v := &r.data[i][j]
			labels := ""
			if f.label != "" {
				labels = fmt.Sprintf("%s=%q", f.label, f.values[j])
			}
			if !f.histogram {
				if labels != "" {
					labels = "{" + labels + "}"
				}
				fmt.Fprintf(&out, "%s%s %d\n", name, labels, v.count.Load())
				continue
			}
			var count uint64
			for b, le := range buckets {
				count += v.bins[b].Load()
				fmt.Fprintf(&out, "%s_bucket{%s,le=%q} %d\n", name, labels, fmt.Sprint(le), count)
			}
			count += v.count.Load()
			fmt.Fprintf(&out, "%s_bucket{%s,le=\"+Inf\"} %d\n%s_sum{%s} %g\n%s_count{%s} %d\n",
				name, labels, count, name, labels, float64(v.sum.Load())/float64(time.Second), name, labels, count)
		}
	}
	return out.Bytes()
}

const consensusKinds = "barrier retry_reserve retry_close domain_reserve domain_execute domain_close register-admit-v1 decision receipt release readiness other"

// Парные измерения ограничены двумя локальными доменами. Смена поколения
// отбрасывает незаконченный интервал. ACK означает запись в IPC.
func (r *Recorder) Worker(delta int64) {
	if r != nil {
		r.workers.Add(delta)
	}
}
func (r *Recorder) CompletionReleased(i int, number uint64) {
	if r != nil && i >= 0 && i < len(r.clocks) && number != 0 {
		r.clocks[i].Store(&completionClock{number: number, release: time.Now()})
	}
}
func (r *Recorder) CompletionACK(i int, number uint64) {
	if r == nil || i < 0 || i >= len(r.clocks) {
		return
	}
	p := r.clocks[i].Load()
	if p == nil || p.number != number || !p.ack.IsZero() {
		return
	}
	next := *p
	next.ack = time.Now()
	if r.clocks[i].CompareAndSwap(p, &next) {
		r.Observe("release_to_ack_ipc", next.ack.Sub(p.release))
	}
}
func (r *Recorder) CompletionClosed(i int, number uint64) {
	if r == nil || i < 0 || i >= len(r.clocks) {
		return
	}
	p := r.clocks[i].Load()
	if p != nil && p.number == number && r.clocks[i].CompareAndSwap(p, nil) && !p.ack.IsZero() {
		r.Observe("ack_ipc_to_close", time.Since(p.ack))
	}
}
