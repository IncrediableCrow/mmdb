package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/postgres/adapter"
	"mmdb/src/postgres/recovery"
)

// HealthReport различает наблюдение runtime и согласованную проверку.
// Локальный probe не выполняет quorum barrier и не читает историю исходов.
type HealthReport struct {
	Version            int            `json:"version"`
	Check              string         `json:"check"`
	RuntimeInitialized bool           `json:"runtime_initialized"`
	Authoritative      bool           `json:"authoritative"`
	Quorum             *bool          `json:"quorum"`
	Members            []HealthMember `json:"members"`
	Reason             string         `json:"reason"`
}

type HealthMember struct {
	Member                   uint64 `json:"member"`
	GCSOperational           bool   `json:"gcs_operational"`
	PostgreSQLObservedOnline bool   `json:"postgresql_observed_online"`
	RecoveryPhase            string `json:"recovery_phase"`
	AgreedReady              *bool  `json:"agreed_ready"`
	Admission                string `json:"admission"`
	Reason                   string `json:"reason"`
}

func (r *cluster) serviceHealth(ctx context.Context, authoritative bool) HealthReport {
	report := HealthReport{Version: 1, Check: "health", RuntimeInitialized: true, Reason: "local_observation", Members: []HealthMember{}}
	var global gcs.AdmissionStatus
	var authoritativeNode *gcs.Service
	if authoritative {
		report.Check = "readiness"
		quorum := false
		if node := r.leader(); node != nil {
			check, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
			var err error
			global, err = node.InspectLifecycle(check)
			cancel()
			quorum = err == nil
			if quorum {
				authoritativeNode = node
			}
		}
		report.Quorum = &quorum
		report.Authoritative = quorum
		report.Reason = "quorum_unavailable"
		if quorum {
			report.Reason = "observed"
		}
	}
	for _, m := range r.members {
		if r.c.Node != nil && r.c.Node.Member != m.spec.ID {
			continue
		}
		item := HealthMember{Member: uint64(m.spec.ID), Admission: "unknown", Reason: "local_state_busy", PostgreSQLObservedOnline: m.pgOnline.Load()}
		if n := m.node.Load(); n != nil {
			item.GCSOperational = n.Status().State == "running"
		}
		if m.mu.TryLock() {
			item.PostgreSQLObservedOnline = m.pgOnline.Load() && m.last.PostgreSQLOnline
			item.RecoveryPhase = string(m.last.Phase)
			item.Reason = "local_observation"
			if authoritative && !report.Authoritative {
				item.Reason = "quorum_unavailable"
			}
			if report.Authoritative {
				registered := readinessOf(global, m.spec.ID)
				agreed := registered.Ready && registered.Origin == m.last.Local &&
					registered.Watermark == global.RequiredWatermark
				item.AgreedReady = &agreed
				ready := agreed && item.GCSOperational && item.PostgreSQLObservedOnline &&
					m.last.Phase == recovery.Ready && m.last.LocalWatermark == registered.Watermark
				if m.probe != nil && m.probe.AtomicAUTO {
					node := m.node.Load()
					ready = ready && node != nil && registered.Runtime != 0 &&
						node.OperationalRuntime(m.last.Local) == registered.Runtime
				}
				item.Admission, item.Reason = "blocked", "readiness_pending"
				if ready {
					evidence := adapter.ReadinessEvidence{Generation: m.last.Local.Generation, Recovery: m.last.LocalRecoveryVersion,
						Watermark: m.last.LocalWatermark, Epoch: uint64(m.last.Local.Epoch), Member: uint64(m.last.Local.Member),
						PostmasterStart: m.start.UnixMicro() - time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()}
					if !adapter.ObserveReady(r.c.memberPath(m.spec, "data"), evidence) {
						item.Reason = "local_guard_unavailable"
					} else {
						check, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
						reason, err := authoritativeNode.ObserveAdmissionAvailability(check, m.last.Local, registered.Runtime, global.RequiredWatermark, r.executionTrial)
						cancel()
						if err != nil {
							item.Admission, item.Reason = "unknown", "authority_unavailable"
						} else if reason != "" {
							item.Reason = reason
						} else {
							item.Admission, item.Reason = "eligible_at_observation", "ready"
						}
					}
				}
				if lease := global.Lifecycle.Maintenance; lease != nil && lease.Target.Member == m.spec.ID {
					item.Admission, item.Reason = "blocked", "maintenance"
				}
				if m.retentionAdmissionHeld.Load() != 0 {
					item.Admission, item.Reason = "blocked", "retention"
				}
			}
			m.mu.Unlock()
		}
		report.Members = append(report.Members, item)
	}
	r.recordAuthority(report)
	return report
}

// CheckServiceHealth ограничивает ожидание IPC независимо от operation timeout.
// 0 — IPC доступен (health) или наблюдается готовность (readiness);
// 2 — недостаточно evidence; 1 — IPC недоступен или ответ повреждён.
func CheckServiceHealth(ctx context.Context, c Config, check string, out io.Writer) int {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var raw bytes.Buffer
	report := HealthReport{Version: 1, Check: check, Reason: "runtime_unavailable", Members: []HealthMember{}}
	code := 1
	if err := Admin(ctx, c, Request{Action: check}, &raw); err == nil {
		if err := json.Unmarshal(raw.Bytes(), &report); err == nil && report.Version == 1 && report.RuntimeInitialized {
			code = 0
			if check == "readiness" {
				if !report.Authoritative || len(report.Members) == 0 {
					code = 2
				}
				for _, member := range report.Members {
					if member.Admission != "eligible_at_observation" {
						code = 2
					}
				}
			}
		} else {
			report = HealthReport{Version: 1, Check: check, Reason: "invalid_response", Members: []HealthMember{}}
		}
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		return 1
	}
	return code
}
