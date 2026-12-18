package integration

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
)

func (r *cluster) publishRetentionBaseline(ctx context.Context, m *memberRuntime, checkpoint string) (uint64, error) {
	if !r.c.Dynamic || m.probe == nil || m.last.Phase != recovery.Ready {
		return 0, errors.New("retention baseline требует dynamic READY участника")
	}
	position, err := m.controller.AdoptCheckpointBaseline(ctx, checkpoint)
	if err != nil {
		return 0, err
	}
	if _, err := m.controller.ConfirmCheckpointCopy(ctx, checkpoint); err != nil {
		return 0, err
	}
	node := r.leader()
	if node == nil {
		return 0, errors.New("нет лидера для публикации retention baseline")
	}
	return r.agreeRetentionBaseline(ctx, node, m.probe.Origin, checkpoint, position)
}

func (r *cluster) agreeRetentionBaseline(ctx context.Context, node *gcs.Service, o gcs.Origin, checkpoint string, position uint64) (uint64, error) {
	key := sha256.Sum256([]byte(fmt.Sprintf("%d/%d/%s/%s", o.Member, o.Epoch, o.Generation, checkpoint)))
	_, err := node.Transact(ctx, gcs.CommandID(fmt.Sprintf("retention-baseline-%x", key)), gcs.TransactionRequest{
		Operation: gcs.PublishRetentionBaseline, Origin: o,
		Lifecycle: &gcs.LifecycleRequest{ID: "baseline", Database: r.c.Database, Checkpoint: checkpoint, Through: position},
	})
	return position, err
}

func (r *cluster) startRetirement(ctx context.Context, req Request) (gcs.RetiredPrefix, error) {
	if !r.c.Dynamic || r.c.Node == nil {
		return gcs.RetiredPrefix{}, errors.New("retention требует независимого dynamic участника")
	}
	m := r.member(r.c.Node.Member)
	m.mu.Lock()
	defer m.mu.Unlock()
	node := r.leader()
	if node == nil || m.probe == nil || m.last.Phase != recovery.Ready {
		return gcs.RetiredPrefix{}, errors.New("retention требует READY участника и quorum")
	}
	assessment, err := node.InspectRetention(ctx)
	if err != nil {
		return gcs.RetiredPrefix{}, err
	}
	if req.Action == "retention-start" {
		prior, err := node.LookupRetirement(ctx, req.Operation)
		if err != nil {
			return gcs.RetiredPrefix{}, err
		}
		if prior.Index != 0 {
			if prior.Checkpoint != req.Checkpoint || prior.Epoch != req.Epoch {
				return gcs.RetiredPrefix{}, errors.New("operation ID уже согласован с другой границей")
			}
			return prior, nil
		}
	}
	if assessment.Epoch != req.Epoch || req.Epoch != m.probe.Origin.Epoch {
		return gcs.RetiredPrefix{}, errors.New("retention assessment устарел")
	}
	for _, candidate := range assessment.Candidates {
		if candidate.Manifest.ID != req.Checkpoint {
			continue
		}
		key := sha256.Sum256([]byte(req.Operation))
		op := gcs.RetireMWS
		if req.Action == "retention-prune" {
			op = gcs.RetireCheckpoint
		}
		_, err := node.Transact(ctx, gcs.CommandID(fmt.Sprintf("%s-%x", op, key)), gcs.TransactionRequest{
			Operation: op, Origin: m.probe.Origin,
			Lifecycle: &gcs.LifecycleRequest{ID: req.Operation, Database: r.c.Database, Checkpoint: req.Checkpoint, Through: candidate.Manifest.Position},
		})
		if err != nil {
			return gcs.RetiredPrefix{}, err
		}
		if op == gcs.RetireCheckpoint {
			result, err := node.InspectRetention(ctx)
			return result.Retirement, err
		}
		prior, err := node.LookupRetirement(ctx, req.Operation)
		if err != nil {
			return gcs.RetiredPrefix{}, err
		}
		if prior.Index != 0 && prior.Checkpoint == req.Checkpoint && prior.Epoch == req.Epoch {
			return prior, nil
		}
		return gcs.RetiredPrefix{}, errors.New("согласованная операция retention не найдена")
	}
	return gcs.RetiredPrefix{}, errors.New("неизвестный retention checkpoint")
}

func (r *cluster) reclaimRetirement(m *memberRuntime) {
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	var cleaned uint64
	var confirmed struct {
		checkpoint string
		origin     gcs.Origin
	}
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
			node := m.node.Load()
			if node == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(r.ctx, r.c.timeout())
			progress, err := node.LocalRetirementProgress(ctx)
			if err == nil && progress.RequiredIndex != 0 && !progress.Published {
				r.archiveProcessCut(m, "retirement.agreed-before-publication")
				if err = node.Compact(ctx); err == nil {
					r.log.Info("retirement_published", "member", m.spec.ID, "index", progress.RequiredIndex, "logical_mws_bytes", progress.MWSBytes)
				}
			}
			if err == nil && progress.Published && progress.Index != 0 && m.mu.TryLock() {
				if m.probe != nil && m.controller != nil && m.last.Phase == recovery.Ready &&
					(confirmed.checkpoint != progress.Checkpoint || confirmed.origin != m.probe.Origin) {
					if cert, e := node.Checkpoint(ctx, progress.Checkpoint); e == nil {
						if cert.HasCopy(m.probe.Origin) {
							confirmed.checkpoint, confirmed.origin = progress.Checkpoint, m.probe.Origin
						} else if _, e = m.controller.ConfirmCheckpointCopy(ctx, progress.Checkpoint); e == nil {
							confirmed.checkpoint, confirmed.origin = progress.Checkpoint, m.probe.Origin
						}
					}
				}
				if m.controller != nil && cleaned < progress.RequiredIndex {
					if sweep := m.controller.VisitCheckpointFiles(ctx, func(id string) error {
						retired, err := node.LocalCheckpointRetired(ctx, id, progress.SnapshotIndex)
						if err != nil {
							return err
						}
						if retired {
							if err := m.controller.ReclaimCheckpoint(ctx, id); err != nil {
								return err
							}
							r.log.Info("checkpoint_reclaimed", "member", m.spec.ID, "checkpoint", id)
							return nil
						}
						if removed, err := m.controller.ReclaimUncertifiedCheckpoint(ctx, id, progress.Through); err != nil {
							return err
						} else if removed {
							r.log.Info("uncertified_checkpoint_reclaimed", "member", m.spec.ID, "checkpoint", id)
						}
						return nil
					}); sweep == nil {
						cleaned = progress.RequiredIndex
					}
				}
				m.mu.Unlock()
			}
			cancel()
		}
	}
}
