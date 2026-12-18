package gcs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const (
	AttestCheckpoint          TransactionOperation = "checkpoint-attest-v2"
	AttestRetentionCheckpoint TransactionOperation = "retention-checkpoint-attest-v3"
	PublishCheckpointCopy     TransactionOperation = "checkpoint-copy-v2"
	CheckpointSchema                               = "p6-accounts-mws1-metadata2"
)

type CheckpointManifest struct {
	Version                         int
	ID, Database, Schema            string
	Cluster                         protocol.ClusterID
	Epoch                           protocol.MembershipEpoch
	Position, Size, TailStart       uint64
	SchemaDigest, Logical, Metadata [32]byte
}

type CertifiedCheckpoint struct {
	Manifest       CheckpointManifest
	Attesters      [2]Origin
	Copies         [3]Origin
	CertifiedIndex uint64
	AvailableIndex uint64
	RetiredIndex   uint64 `json:",omitzero"`
}

// CheckpointSchemaDigest связывает неизменяемый профиль проверенной схемы.
func CheckpointSchemaDigest() [32]byte {
	return sha256.Sum256([]byte(CheckpointSchema))
}

func validCheckpointManifest(m *CheckpointManifest) bool {
	if m == nil {
		return false
	}
	raw, err := hex.DecodeString(m.ID)
	return err == nil && len(raw) == 32 && hex.EncodeToString(raw) == m.ID &&
		(m.Version == 2 && m.Size <= 4<<20 || m.Version == 3 && m.Size < 1<<63-1) && m.Epoch != 0 && m.TailStart > m.Position && m.TailStart == m.Position+1 && m.Schema == CheckpointSchema && m.SchemaDigest == CheckpointSchemaDigest() && validName(m.Database) && m.Size > 0 &&
		m.Logical != ([32]byte{}) && m.Metadata != ([32]byte{})
}

func checkpointOperation(op TransactionOperation) bool {
	return op == AttestCheckpoint || op == AttestRetentionCheckpoint || op == PublishCheckpointCopy
}

func (s *transactionState) expiredCheckpointCandidate(c CertifiedCheckpoint, id Identity) bool {
	return c.Manifest.Version == 3 && c.RetiredIndex == 0 && c.CertifiedIndex == 0 &&
		c.AvailableIndex == 0 && (c.Manifest.Position < s.floor || c.Manifest.Epoch < id.Epoch)
}

func (s *transactionState) checkpointTransition(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	return s.checkpointTransitionKnown(id, index, q, false)
}

func (s *transactionState) checkpointTransitionKnown(id Identity, index uint64, q TransactionRequest, archived bool) (TransactionOutcome, string, bool) {
	var empty TransactionOutcome
	m := q.Checkpoint
	if !id.DynamicMembership || !validCheckpointManifest(m) || m.Cluster != id.Cluster {
		return empty, "invalid_checkpoint_manifest", false
	}
	if !validOrigin(id, q.Origin) || !s.eligible(q.Origin) || s.draining(q.Origin.Member) || m.Position > s.floor {
		return empty, "checkpoint_position_or_origin", false
	}
	current, exists := s.checkpoints[m.ID]
	if current.RetiredIndex != 0 || archived {
		return empty, "checkpoint_retired", false
	}
	if exists && current.Manifest != *m {
		return empty, "checkpoint_manifest_conflict", false
	}
	if s.historyBytes >= developmentHistoryBudget-maintenanceReserve {
		return empty, "checkpoint_capacity", false
	}
	automatic := q.Operation == AttestRetentionCheckpoint
	if automatic && (m.Version != 3 || s.activeArchive.Manifest.Version != 2 || m.Position != s.floor || m.Epoch != id.Epoch) {
		return empty, "checkpoint_position_or_origin", false
	}
	if !exists {
		// Retirement оставляет tombstone для exact identity и cleanup.
		// Бюджет одновременных certificates расходуют только живые записи.
		live := 0
		for _, cert := range s.checkpoints {
			if cert.RetiredIndex == 0 && !(automatic && s.expiredCheckpointCandidate(cert, id)) {
				live++
			}
		}
		if live >= 32 {
			return empty, "checkpoint_capacity", false
		}
	}
	switch q.Operation {
	case AttestCheckpoint, AttestRetentionCheckpoint:
		if s.executionBusy() || s.pending[0] != "" {
			return empty, "execution_occupied", false
		}
		if m.Epoch != id.Epoch || m.Position != s.floor {
			return empty, "checkpoint_position_or_origin", false
		}
		first := current.Attesters[0]
		if first.Member == q.Origin.Member || current.Attesters[1].Member == q.Origin.Member {
			return empty, "duplicate_checkpoint_attester", false
		}
		if current.CertifiedIndex != 0 {
			return empty, "checkpoint_already_certified", false
		}
		current.Manifest = *m
		if first.Member == 0 || !validOrigin(id, first) || !s.eligible(first) || s.draining(first.Member) {
			current.Attesters[0] = q.Origin
		} else {
			current.Attesters[1] = q.Origin
			current.CertifiedIndex = index
		}
	case PublishCheckpointCopy:
		if !exists || current.CertifiedIndex == 0 && current.Attesters[0] != q.Origin {
			return empty, "checkpoint_uncertified", false
		}
		var updated [3]Origin
		count := 0
		for i, voter := range id.Voters {
			if voter == 0 {
				continue
			}
			o := s.readiness[voter].Origin
			if o == q.Origin {
				updated[i] = o
			} else if validOrigin(id, o) {
				updated[i] = current.copyFor(o)
			}
			if updated[i].Epoch == id.Epoch {
				count++
			}
		}
		if current.AvailableIndex == 0 && current.CertifiedIndex != 0 && count >= 2 {
			current.AvailableIndex = index
		}
		if current.Copies == updated && current.AvailableIndex == s.checkpoints[m.ID].AvailableIndex {
			return empty, "", false
		}
		current.Copies = updated
	}
	if automatic {
		// Старая позиция уже не может получить независимую аттестацию.
		// Сертифицированные кандидаты обслуживает обычный RetireCheckpoint.
		for key, prior := range s.checkpoints {
			if s.expiredCheckpointCandidate(prior, id) {
				delete(s.checkpoints, key)
			}
		}
	}
	s.checkpoints[m.ID] = current
	return empty, "", true
}

func (s *Service) Checkpoint(ctx context.Context, id string) (CertifiedCheckpoint, error) {
	if err := s.transactionBarrier(ctx); err != nil {
		return CertifiedCheckpoint{}, err
	}
	return call(s, ctx, false, func(l *loop) (CertifiedCheckpoint, error) {
		c, ok, err := l.transactions.resolveCertificate(id)
		if err != nil {
			return c, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.checkpoint.archive", err)
		}
		if !ok {
			return c, foundation.Wrap(foundation.StaleState, "gcs.checkpoint.missing", nil)
		}
		return c, nil
	})
}

// HasCopy проверяет поколение, а допуск и наличие файла проверяются отдельно.
func (c CertifiedCheckpoint) HasCopy(origin Origin) bool {
	return c.copyFor(origin).Member != 0
}
func (c CertifiedCheckpoint) copyFor(origin Origin) Origin {
	for _, copy := range c.Copies {
		if copy.Member != 0 && copy.Member == origin.Member && copy.Generation == origin.Generation {
			return copy
		}
	}
	return Origin{}
}
