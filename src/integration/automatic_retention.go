package integration

import (
	"context"
	"fmt"
	"slices"
	"time"

	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/recovery"
)

const (
	retentionPreparation uint32 = 1
	retentionHardHold    uint32 = 2
)

// retentionWindow даёт подготовке и публикации архива ограниченные окна
// при уже согласованном давлении на admission.
type retentionWindow struct {
	end, retryAt time.Time
}

func (w *retentionWindow) hold(now time.Time, prepare bool, budget time.Duration) bool {
	if !prepare {
		*w = retentionWindow{}
		return false
	}
	if !w.end.IsZero() {
		if now.Before(w.end) {
			return true
		}
		w.end, w.retryAt = time.Time{}, now.Add(budget)
	}
	if now.Before(w.retryAt) {
		return false
	}
	w.end = now.Add(3 * budget)
	return true
}

func retentionPressure(state gcs.RetentionAssessment) bool {
	slots := state.ActiveRegistrations + state.RemainingRegistrations
	return state.ActiveRegistrations >= slots/4 || state.ActiveHistoryBytes >= state.AdmissionBudgetBytes/4
}

// automaticRetention выбирает работу по applied state. После перезапуска
// незавершённый шаг определяется из certificate, baseline или delta agreement.
func (r *cluster) automaticRetention(m *memberRuntime) {
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	var previous uint64
	var opened, drain time.Time
	var priorArchive uint64
	var hadWindow bool
	var recheck bool
	var stableSince time.Time
	var window retentionWindow
	var prepared gcs.ArchiveDeltaManifest
	for {
		// Однократная локальная переоценка после подтверждённого cutover.
		// Любая следующая итерация вновь требует штатного тика.
		immediate := recheck
		recheck = false
		if !immediate {
			select {
			case <-r.ctx.Done():
				return
			case <-tick.C:
			}
		}
		if r.ctx.Err() != nil {
			return
		}
		{
			node := r.leader()
			if node == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			state, err := node.LocalRetentionAssessment(ctx)
			cancel()
			if err != nil || state.ActiveArchiveVersion != 2 {
				continue
			}
			slots := state.ActiveRegistrations + state.RemainingRegistrations
			// До предела остаётся четверть admission. При смене состава
			// local throttle уступает место действующему recovery lifecycle.
			held := !state.MembershipOrMaintenance && (state.ActiveRegistrations >= slots*3/4 ||
				state.ActiveHistoryBytes >= state.AdmissionBudgetBytes*3/4)
			now := time.Now()
			pending := state.Retirement.Through > state.ArchiveThrough
			refresh := pending && state.Retirement.Epoch != state.Epoch
			deltaPending := pending && !refresh && !state.MembershipOrMaintenance &&
				(state.DeltaAgreement.AgreedIndex == 0 || state.DeltaAgreement.Manifest.Segment.RetirementIndex != state.Retirement.Index)
			if !deltaPending || prepared.Segment.RetirementIndex != state.Retirement.Index {
				prepared = gcs.ArchiveDeltaManifest{}
			}
			// До activation регистрации ещё занимают слоты. Без паузы
			// active GRANT вытесняет обработку delta даже после RetireMWS.
			prepare := !state.MembershipOrMaintenance && (refresh ||
				retentionPressure(state) && (pending || state.Released > state.MaterialFloor))
			// Подготовка delta работает с retirement boundary. Длительное
			// чтение и построение candidate не занимают admission window.
			if deltaPending && prepared.Digest == "" && !held {
				prepare = false
			}
			soft := window.hold(now, prepare, r.c.timeout())
			var gate uint32
			if held {
				gate = retentionHardHold
			} else if soft {
				gate = retentionPreparation
				end := window.end
				m.retentionPreparationEnd.Store(&end)
			}
			if old := m.retentionAdmissionHeld.Swap(gate); old != gate {
				if old == retentionPreparation {
					r.metrics.Observe("retention_soft_gate", now.Sub(opened))
				}
				if gate == 0 {
					m.retentionPermission.Store(&now)
					m.retentionAck.Store(&now)
					drain = time.Time{}
				} else {
					m.retentionPermission.Store(nil)
					m.retentionAck.Store(nil)
					opened = now
					drain = now
					reason := "soft_start"
					if gate == retentionHardHold {
						reason = "hard_start"
					} else if hadWindow && priorArchive == state.ActiveArchiveIndex {
						if pending {
							reason = "delta_reclose"
						} else {
							reason = "pressure_reclose"
						}
					}
					priorArchive = state.ActiveArchiveIndex
					hadWindow = true
					r.metrics.Add(observability.MaintenanceEvents, reason, 1)
				}
				r.log.Info("automatic_retention_admission", "member", m.spec.ID, "held", held || soft,
					"hard", held, "slots", state.ActiveRegistrations, "floor", state.Released)
			}
			if !drain.IsZero() && !state.ActiveTransaction {
				r.metrics.Observe("retention_drain", now.Sub(drain))
				drain = time.Time{}
			}
			if previous != state.Released || state.ActiveTransaction {
				previous, stableSince = state.Released, time.Now()
			}
			quiet := time.Since(stableSince) >= 800*time.Millisecond
			if deltaPending && prepared.Digest == "" {
				ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
				phaseStart := time.Now()
				candidate, err := r.prepareArchiveDeltaACK(ctx, m, node)
				r.metrics.Observe("archive_build", time.Since(phaseStart))

				cancel()
				if err != nil {
					r.log.Debug("automatic_archive_prepare_pending", "member", m.spec.ID, "error", err)
				} else if candidate.Segment.RetirementIndex == state.Retirement.Index {
					prepared = candidate
				}
				continue
			}
			if !m.mu.TryLock() {
				continue
			}
			if m.controller != nil && m.probe != nil && m.last.Phase == recovery.Ready && m.probe.Origin.Epoch == state.Epoch {
				// Потоковая локальная работа может занимать время, зависящее
				// от user data. Каждый GCS agreement имеет штатный timeout.
				started := time.Now()
				advanced := false
				r.advanceRetention(r.ctx, m, node, state, quiet, &prepared, &advanced)
				if !immediate && m.retentionRecheck && advanced {
					recheck = true
					r.metrics.Add(observability.MaintenanceEvents, "post_cut_check", 1)
				}
				r.metrics.Observe("retention", time.Since(started))
			}
			m.mu.Unlock()
		}
	}
}

func (r *cluster) advanceRetention(ctx context.Context, m *memberRuntime, node *gcs.Service, state gcs.RetentionAssessment, quiet bool, prepared *gcs.ArchiveDeltaManifest, advanced *bool) {
	if state.ActiveTransaction || state.MembershipOrMaintenance {
		return
	}
	localLeader := node.Status().Leader == m.spec.ID
	bounded, cancel := context.WithTimeout(ctx, r.c.timeout())
	defer cancel()

	pendingArchive := state.Retirement.Through > state.ArchiveThrough
	refresh := pendingArchive && state.Retirement.Epoch != state.Epoch
	if pendingArchive && !refresh {
		agreement := state.DeltaAgreement
		if agreement.AgreedIndex != 0 && agreement.Manifest.Segment.RetirementIndex == state.Retirement.Index {
			if localLeader {
				phaseStart := time.Now()
				got, err := r.retireActiveArchive(bounded, m)
				r.metrics.Observe("archive_activation", time.Since(phaseStart))

				if err == nil && got.ActiveArchiveIndex > state.ActiveArchiveIndex {
					*advanced = true
					r.log.Info("automatic_retirement_complete", "index", got.ActiveArchiveIndex,
						"through", got.ArchiveThrough, "registrations_before", state.ActiveRegistrations,
						"registrations_after", got.ActiveRegistrations, "mws_covered_bytes", state.Retirement.MWSBytes)
				}
			}
		} else if prepared.Digest != "" {
			phaseStart := time.Now()
			_, err := r.publishArchiveDeltaACK(bounded, node, m.probe.Origin, *prepared)
			r.metrics.Observe("archive_holder_ack", time.Since(phaseStart))
			if err != nil {
				switch foundation.Classify(err) {
				case "archive_delta_coverage", "archive_delta_predecessor":
					*prepared = gcs.ArchiveDeltaManifest{}
				}
				r.log.Debug("automatic_archive_ack_pending", "member", m.spec.ID, "error", err)
			}
		}
		return
	}

	// Четверть slots или admission bytes оставляет три четверти для
	// записи во время подготовки, при отдельном maintenance reserve.
	pressure := retentionPressure(state)
	var candidate *gcs.RetentionCandidate
	for i := range state.Candidates {
		c := &state.Candidates[i]
		if c.Manifest.Version == 3 && c.RetiredIndex == 0 &&
			c.Manifest.Epoch == state.Epoch && c.Manifest.Position == state.Released &&
			(c.Manifest.Position > state.MaterialFloor || refresh && c.Manifest.Position == state.MaterialFloor) {
			candidate = c
			break
		}
	}
	if quiet && (refresh || pressure && state.Released > state.MaterialFloor) {
		if candidate == nil {
			if localLeader {
				phaseStart := time.Now()
				capture, err := captureRetention(ctx, m, "")
				r.metrics.Observe("checkpoint_capture", time.Since(phaseStart))

				if err == nil {
					r.log.Info("automatic_checkpoint_capture", "member", m.spec.ID,
						"checkpoint", capture.Manifest.ID, "position", capture.Manifest.Position, "bytes", capture.Manifest.Size)
				}
			}
			return
		}
		c := *candidate
		if !slices.Contains(c.EligibleCopies, m.spec.ID) {
			controller := m.controller
			phaseStart := time.Now()
			_, err := captureRetention(ctx, m, c.Manifest.ID)
			r.metrics.Observe("checkpoint_copy", time.Since(phaseStart))

			if err == nil && c.CertifiedIndex != 0 && m.controller == controller {
				m.mu.Unlock()
				_, err = controller.ConfirmCheckpointCopy(ctx, c.Manifest.ID)
				m.mu.Lock()
			}
			if err != nil {
				r.log.Debug("automatic_checkpoint_copy_pending", "member", m.spec.ID, "error", err)
			}
			return
		}
		if c.CertifiedIndex == 0 || c.AvailableIndex == 0 {
			return
		}
		if !slices.Contains(c.BaselineOwners, m.spec.ID) {
			phaseStart := time.Now()
			err := r.adoptAutomaticBaseline(ctx, m, node, c.Manifest.ID)
			r.metrics.Observe("checkpoint_adopt", time.Since(phaseStart))
			if err != nil {
				r.log.Debug("automatic_baseline_pending", "member", m.spec.ID, "error", err)
			}
			return
		}
		if localLeader && len(c.Blocking) == 0 {
			op := gcs.RetireMWS
			if refresh {
				op = gcs.RefreshRetention
			}
			*advanced = r.proposeAutomaticRetirement(bounded, m, node, op, c.Manifest)
		}
		return
	}

	if localLeader && state.Retirement.Index != 0 {
		for _, c := range state.Candidates {
			if c.RetiredIndex == 0 && c.CertifiedIndex != 0 && c.AvailableIndex != 0 &&
				c.Manifest.Position < state.Retirement.Through {
				r.proposeAutomaticRetirement(bounded, m, node, gcs.RetireCheckpoint, c.Manifest)
				return
			}
		}
	}
}

// Capture использует собственную блокировку recovery state. Долгое чтение
// пользовательских данных не удерживает mutex интеграционного runtime.
func captureRetention(ctx context.Context, m *memberRuntime, expected string) (recovery.CheckpointCapture, error) {
	controller := m.controller
	m.mu.Unlock()
	defer m.mu.Lock()
	return controller.CaptureRetentionCheckpoint(ctx, expected)
}

func (r *cluster) adoptAutomaticBaseline(ctx context.Context, m *memberRuntime, node *gcs.Service, checkpoint string) error {
	controller, origin := m.controller, m.probe.Origin
	m.mu.Unlock()
	defer m.mu.Lock()
	position, err := controller.AdoptCheckpointBaseline(ctx, checkpoint)
	if err != nil {
		return err
	}
	if _, err := controller.ConfirmCheckpointCopy(ctx, checkpoint); err != nil {
		return err
	}
	_, err = r.agreeRetentionBaseline(ctx, node, origin, checkpoint, position)
	return err
}

func (r *cluster) proposeAutomaticRetirement(ctx context.Context, m *memberRuntime, node *gcs.Service,
	op gcs.TransactionOperation, checkpoint gcs.CheckpointManifest) bool {
	started := time.Now()
	defer func() { r.metrics.Observe("retirement", time.Since(started)) }()
	id := fmt.Sprintf("auto-%s-%s", op, checkpoint.ID)
	_, err := node.Transact(ctx, gcs.CommandID(id), gcs.TransactionRequest{
		Operation: op, Origin: m.probe.Origin,
		Lifecycle: &gcs.LifecycleRequest{ID: id, Database: checkpoint.Database, Checkpoint: checkpoint.ID, Through: checkpoint.Position},
	})
	if err == nil {
		r.log.Info("automatic_retirement_agreed", "operation", op, "checkpoint", checkpoint.ID, "position", checkpoint.Position)
	}
	return err == nil
}
