package gcs

import (
	"context"
	"fmt"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// RecoveryBatchRecords ограничивает количество декодированных bindings.
const RecoveryBatchRecords = 32

type recoveryCursor struct {
	end                  uint64
	archiveThrough       uint64
	streamBaseline       bool
	active               map[uint64]transactionRecord
	archive              *OutcomeArchiveIndex
	database             string
	identity             Identity
	checkpoint           string
	pinned, metadataOnly bool
	observe              func(string)
}

// ReadRecoveryCursor фиксирует applied scope после authoritative barrier.
// Retired index хранит исходный scope при добавлении новых delta.
func (s *Service) ReadRecoveryCursor(ctx context.Context, cluster protocol.ClusterID, database string, target protocol.MemberID, epoch protocol.MembershipEpoch, checkpoint string, metadataOnly bool) (RecoveryView, error) {
	return s.readRecoveryView(ctx, cluster, database, target, epoch, checkpoint, metadataOnly, true)
}

func (t *transactionState) recoveryCursor(id Identity, v RecoveryView, database string, target protocol.MemberID, checkpoint string, metadataOnly bool) (RecoveryView, error) {
	base, end, err := t.recoveryBounds(v, database, target, checkpoint, metadataOnly)
	if err != nil {
		return RecoveryView{}, err
	}
	active := make(map[uint64]transactionRecord, len(t.records))
	for tx, r := range t.records {
		if r.Sequence == 0 && tx != t.active {
			continue
		}
		if r.Key.Scope.Database != database {
			return RecoveryView{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.recovery.view.database", nil)
		}
		if tx == t.pending[0] || t.pending[0] == "" && tx == t.active {
			r.ReceiptCount = t.receiptCount(id, r)
			v.Active = r.TransactionOutcome
		}
		if r.Sequence == 0 || metadataOnly && r.Sequence > end {
			continue
		}
		if r.Sequence > end || active[r.Sequence].ID != "" || r.Released != (r.Sequence <= v.Released) {
			return RecoveryView{}, foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.decision", nil)
		}
		active[r.Sequence] = r
	}
	v.Base = base
	v.cursor = &recoveryCursor{end: end, archiveThrough: t.activeArchive.Manifest.Through,
		streamBaseline: t.checkpoints[checkpoint].Manifest.Version == 3, active: active, archive: t.projectedArchive,
		database: database, identity: id, checkpoint: checkpoint, pinned: t.certifiedPin(target).Certified, metadataOnly: metadataOnly}
	return v, nil
}

func (v RecoveryView) StreamBaseline() bool {
	return v.cursor != nil && v.cursor.streamBaseline
}

func (v RecoveryView) End() uint64 {
	if v.cursor != nil {
		return v.cursor.end
	}
	return v.Base + uint64(len(v.Decisions))
}

// VisitDecisions читает inclusive диапазон в исходном scope. PostgreSQL
// вызывается только после закрытия локальной bbolt read transaction.
func (v RecoveryView) VisitDecisions(ctx context.Context, first, last uint64, visit func(RecoveryDecision) error) error {
	return v.visitDecisions(ctx, first, last, visit, nil)
}

// ValidateDecisions предназначен для проверки без внешних эффектов.
// Успех возвращается только после повторной сверки целостности index.
func (v RecoveryView) ValidateDecisions(ctx context.Context, first, last uint64, check func(RecoveryDecision) error) error {
	if v.cursor == nil || first > last || v.cursor.activeSuffix(first) {
		return v.VisitDecisions(ctx, first, last, check)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	scope, err := beginRecoveryIndexValidation(v.cursor.archive)
	if err != nil {
		return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.recovery.archive_binding", err)
	}
	return v.visitDecisions(ctx, first, last, check, scope)
}

func (v RecoveryView) visitDecisions(ctx context.Context, first, last uint64, visit func(RecoveryDecision) error, validation *recoveryIndexValidation) error {
	if first == 0 || last > v.End() {
		return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.cursor.range", nil)
	}
	// Фазы относятся к проверке префикса, включая завершённые callbacks PostgreSQL.
	var observe func(string)
	if v.cursor != nil && !v.cursor.metadataOnly && first == 1 {
		observe = v.cursor.observe
	}
	if observe != nil {
		observe("recovery.cursor.begin")
	}
	for first <= last {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(first+RecoveryBatchRecords-1, last)
		var batch [RecoveryBatchRecords]RecoveryDecision
		err := v.readRecoveryBatch(first, end, batch[:end-first+1], validation)
		if err != nil {
			return err
		}
		for _, d := range batch[:end-first+1] {
			if err := visit(d); err != nil {
				return err
			}
		}
		first = end + 1
		if observe != nil {
			observe("recovery.cursor.batch")
		}
	}
	if validation != nil {
		if err := validation.verify(); err != nil {
			return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.recovery.archive_binding", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if observe != nil {
		observe("recovery.cursor.complete")
	}
	return nil
}

// Область agreed archive заканчивается на Through. После certified v3
// baseline запрос целиком за этой границей сверяется по applied RSM;
// отсутствие в active set по-прежнему считается gap.
func (c *recoveryCursor) activeSuffix(first uint64) bool {
	return c.streamBaseline && first > c.archiveThrough
}

func (v RecoveryView) readRecoveryBatch(first, last uint64, batch []RecoveryDecision, validation *recoveryIndexValidation) error {
	c := v.cursor
	if c == nil {
		for seq := first; seq <= last; seq++ {
			if seq <= v.Base {
				if seq > uint64(len(v.BaselineHistory)) {
					return fmt.Errorf("неполный recovery baseline")
				}
				batch[seq-first] = v.BaselineHistory[seq-1]
			} else {
				batch[seq-first] = v.Decisions[seq-v.Base-1]
			}
		}
		return nil
	}
	fill := func(b archiveIndexView) error {
		for seq := first; seq <= last; seq++ {
			r, active := c.active[seq]
			var history transactionRecord
			var archived bool
			var err error
			if b != nil {
				history, archived, err = readArchiveIndexSequence(b, seq)
			} else if c.archive != nil && !c.activeSuffix(first) {
				history, archived, err = c.archive.resolveSequence(seq)
			}
			if err != nil {
				return err
			}
			if archived {
				if active {
					return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.archive_duplicate", fmt.Errorf("sequence %d", seq))
				}
				r = history
			}
			if r.ID == "" || r.Sequence != seq || r.Key.Scope.Database != c.database || r.Released != (seq <= v.Released) {
				return foundation.Wrap(foundation.IntegrityViolation, "gcs.recovery.view.gap", nil)
			}
			var material []byte
			if seq > v.Base && !c.metadataOnly {
				material = recoveryMaterial(c.identity, v.Target.Origin, c.checkpoint, c.pinned, seq, r.Material)
			}
			d := RecoveryDecision{r.TransactionOutcome, material, r.Fingerprint, r.FullTransactionID}
			if err := validateRecoveryTailFrom([]RecoveryDecision{d}, seq-1, c.metadataOnly || seq <= v.Base); err != nil {
				return err
			}
			batch[seq-first] = d
		}
		return nil
	}
	if c.archive != nil && !c.activeSuffix(first) && (c.archive.disk != nil || c.archive.replayDisk != nil) {
		var err error
		if validation == nil {
			err = c.archive.diskView(fill)
		} else {
			err = validation.view(fill)
		}
		if err != nil && foundation.Classify(err) != foundation.IntegrityViolation {
			return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.recovery.archive_binding", err)
		}
		return err
	}
	return fill(nil)
}
