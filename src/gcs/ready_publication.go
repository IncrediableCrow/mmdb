package gcs

import (
	"context"
	"encoding/json"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// Окно действует в пределах согласованных позиций. После исчерпания
// бюджета следующий GRANT применим даже при потере владельца окна.
const readyPublicationSpan = 24
const readyPublicationSpacing = 48

type readyPublication struct {
	Owner   Origin
	Runtime uint64
	Index   uint64
	Floor   uint64
	Version uint64
	Intent  [32]byte
	Closed  bool
}

type ReadyPublicationTarget struct {
	Index    uint64
	Floor    uint64
	Decision protocol.TransactionID
}

func (s *transactionState) readyPublicationActive(id Identity, index uint64) bool {
	w := s.readyPublication
	runtime := s.atomicRetries[w.Owner.Member]
	return w.Index != 0 && !w.Closed && index >= w.Index && index-w.Index < readyPublicationSpan &&
		validOrigin(id, w.Owner) && runtime.Owner == w.Owner && runtime.Runtime == w.Runtime
}

func (m *machine) applyReadyPublication(id Identity, index uint64, req atomicRetryRequest, result *record, reject func(string) (*record, error)) (*record, error) {
	s := m.transactions
	w := s.readyPublication
	current := s.atomicRetries[req.Owner.Member]
	if current.Runtime != req.Runtime || current.Owner != req.Owner || req.Runtime == 0 {
		return reject("stale_producer")
	}
	switch req.Phase {
	case "ready-open":
		ready := s.readiness[req.Owner.Member]
		if s.readyPublicationActive(id, index) || w.Index != 0 && index-w.Index < readyPublicationSpacing {
			return reject("ready_publication_occupied")
		}
		if s.maintenance != nil || s.draining(req.Owner.Member) || s.deliveryBlocks(req.Owner.Member) {
			return reject("admission_occupied")
		}
		if ready.Ready || ready.EvidenceVersion != req.Slot || req.Previous > s.floor || s.floor-req.Previous > 1 {
			return reject("stale_readiness")
		}
		target := ReadyPublicationTarget{Index: index, Floor: s.floor}
		if s.pending[1] != "" || s.pending[0] != "" && s.active != "" {
			return reject("admission_occupied")
		}
		if s.active != "" || s.pending[0] != "" {
			active := s.records[s.active]
			if s.pending[0] != "" {
				active = s.records[s.pending[0]]
			}
			if active.Decision == "" || active.SplitFloor.CaptureGrant == 0 ||
				active.Sequence != req.Previous+1 || req.Previous != s.floor {
				return reject("admission_occupied")
			}
			target.Floor, target.Decision = active.Sequence, active.ID
		} else if s.floor != req.Previous {
			for tx, row := range s.records {
				if row.Released && row.Sequence == s.floor && (row.Decision != Commit || !row.RetiredMaterial) {
					target.Decision = tx
					break
				}
			}
			if target.Decision == "" {
				return reject("required_recovery_material")
			}
		}
		body, err := json.Marshal(target)
		if err != nil {
			return nil, err
		}
		s.readyPublication = readyPublication{Owner: req.Owner, Runtime: req.Runtime,
			Index: index, Floor: target.Floor, Version: req.Slot, Intent: req.Intent}
		result.result.Value = string(body)
	case "ready-publish", "ready-close":
		if w.Owner != req.Owner || w.Runtime != req.Runtime || w.Index != req.Slot || w.Intent != req.Intent {
			return reject("stale_readiness")
		}
		if req.Phase == "ready-close" {
			s.readyPublication.Closed = true
			break
		}
		if !s.readyPublicationActive(id, index) || s.floor != w.Floor || req.Previous != w.Floor || s.active != "" || s.pending[0] != "" {
			return reject("stale_readiness")
		}
		out, reason, changed := s.updateReadiness(id, TransactionRequest{Operation: PublishReadiness,
			Origin: w.Owner, Watermark: w.Floor, EvidenceVersion: w.Version + 1, Ready: true})
		if reason != "" {
			return reject(reason)
		}
		if changed {
			ready := s.readiness[w.Owner.Member]
			ready.Runtime = w.Runtime
			s.readiness[w.Owner.Member] = ready
		}
		result.result.Transaction = &out
	}
	m.applied = index
	return result, nil
}

func (s *Service) BeginReadyPublication(ctx context.Context, owner Origin, runtime, prefix, version uint64, intent [32]byte) (ReadyPublicationTarget, error) {
	var target ReadyPublicationTarget
	if !s.config.ExecutionTrial || owner.Member != s.config.Member || runtime == 0 || version == 0 {
		return target, foundation.Wrap(foundation.UnsupportedCapability, "gcs.ready_publication", nil)
	}
	out, err := s.atomicRetry(ctx, atomicRetryRequest{Phase: "ready-open", Owner: owner, Runtime: runtime,
		Previous: prefix, Slot: version, Intent: intent})
	if err != nil {
		return target, err
	}
	if err := json.Unmarshal([]byte(out.Value), &target); err != nil || target.Index != out.Index {
		return target, foundation.Wrap(foundation.IntegrityViolation, "gcs.ready_publication.result", err)
	}
	return target, nil
}

// AwaitReadyPublication ждёт только уже согласованный RELEASE, сохраняя
// apply и receipts владельцев незавершённого решения.
func (s *Service) AwaitReadyPublication(ctx context.Context, owner Origin, runtime uint64, target ReadyPublicationTarget, intent [32]byte) error {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		ready, err := call(s, ctx, false, func(l *loop) (bool, error) {
			t := l.transactions
			w := t.readyPublication
			if w.Owner != owner || w.Runtime != runtime || w.Index != target.Index || w.Intent != intent ||
				!t.readyPublicationActive(l.membership.identity(s.config.Identity), l.applied) || t.floor > target.Floor {
				return false, foundation.Wrap("stale_readiness", "gcs.ready_publication.wait", nil)
			}
			return t.floor == target.Floor && t.active == "" && t.pending[0] == "", nil
		})
		if ready || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (s *Service) PublishReadyInWindow(ctx context.Context, owner Origin, runtime uint64, target ReadyPublicationTarget, intent [32]byte) error {
	_, err := s.atomicRetry(ctx, atomicRetryRequest{Phase: "ready-publish", Owner: owner, Runtime: runtime,
		Slot: target.Index, Previous: target.Floor, Intent: intent})
	return err
}

func (s *Service) CloseReadyPublication(ctx context.Context, owner Origin, runtime uint64, target ReadyPublicationTarget, intent [32]byte) error {
	_, err := s.atomicRetry(ctx, atomicRetryRequest{Phase: "ready-close", Owner: owner, Runtime: runtime,
		Slot: target.Index, Intent: intent})
	return err
}
