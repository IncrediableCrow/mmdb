package gcs

import (
	"context"
	"encoding/json"
	"fmt"

	"mmdb/protocol"
)

const (
	PublishRetentionBaseline TransactionOperation = "retention-baseline"
	RetireMWS                TransactionOperation = "retire-mws"
	RefreshRetention         TransactionOperation = "refresh-retention"
	RetireCheckpoint         TransactionOperation = "retire-checkpoint"
)

type RetiredPrefix struct {
	Operation, Checkpoint, Database string
	Through, Index                  uint64
	Epoch                           protocol.MembershipEpoch
	MWSBytes                        int
}

type retentionBaseline struct {
	Origin     Origin
	Checkpoint string
	Position   uint64
}

func (s *transactionState) retentionTransition(id Identity, index uint64, q TransactionRequest, replay bool) (TransactionOutcome, string, bool) {
	reject := func(reason string) (TransactionOutcome, string, bool) { return TransactionOutcome{}, reason, false }
	l := q.Lifecycle
	if !id.DynamicMembership || !id.DevelopmentCapacity || !validOrigin(id, q.Origin) || !s.eligible(q.Origin) || l == nil || !validName(l.ID) {
		return reject("retention_origin")
	}
	cert := s.checkpoints[l.Checkpoint]
	m := cert.Manifest
	if cert.CertifiedIndex == 0 || cert.AvailableIndex == 0 || cert.RetiredIndex != 0 || m.Position != l.Through ||
		m.Position == 0 || m.Position > s.floor || m.Database != l.Database {
		return reject("retention_checkpoint")
	}
	if s.historyBytes >= developmentHistoryBudget-maintenanceReserve {
		return reject("retention_capacity")
	}
	if q.Operation == PublishRetentionBaseline {
		proof := retentionBaseline{q.Origin, m.ID, m.Position}
		old := s.baselines[q.Origin.Member]
		if old == proof {
			return reject("")
		}
		if old.Origin == q.Origin && old.Position > proof.Position {
			return reject("retention_baseline_regression")
		}
		s.baselines[q.Origin.Member] = proof
		return TransactionOutcome{}, "", true
	}
	if q.Operation == RetireCheckpoint {
		return s.retireCheckpoint(id, index, q, cert)
	}
	refresh := q.Operation == RefreshRetention
	if refresh && (s.activeArchive.Manifest.Version != 2 || s.retirement.Index == 0 ||
		s.retirement.Epoch >= id.Epoch || s.retirement.Through <= s.activeArchive.Manifest.Through || m.Epoch != id.Epoch) {
		return reject("retention_refresh_scope")
	}
	if !s.quiescent() || s.maintenance != nil || id.learner != 0 || m.Position < s.materialFloor ||
		m.Position == s.materialFloor && !refresh || s.retirement.Index == 0 && s.materialFloor != 0 || s.lifecycleUsed(l.ID) {
		return reject("retention_conflict")
	}
	for _, pin := range s.pins {
		if !pin.Certified || pin.TailStart <= m.Position {
			return reject("retention_pin")
		}
	}
	copies := 0
	for _, member := range id.Voters {
		if member == 0 {
			continue
		}
		ready := s.readiness[member]
		if s.baselines[member] == (retentionBaseline{ready.Origin, m.ID, m.Position}) && validOrigin(id, ready.Origin) {
			if s.eligible(ready.Origin) && cert.HasCopy(ready.Origin) {
				copies++
			}
			continue
		}
		if !validOrigin(id, ready.Origin) || ready.Watermark >= m.Position || s.deliveryBlocks(member) {
			return reject("retention_baseline_missing")
		}
	}
	if copies < 2 {
		return reject("retention_copies")
	}
	if !s.retentionSuffixIntactForReplay(m, replay) {
		return reject("retention_suffix")
	}
	operation := RetiredPrefix{Operation: l.ID, Checkpoint: m.ID, Database: m.Database, Through: m.Position, Index: index, Epoch: id.Epoch}
	for _, r := range s.records {
		if r.Decision != Commit || !r.Released || r.Sequence <= s.materialFloor || r.Sequence > m.Position {
			continue
		}
		if r.Key.Scope.Database != m.Database || r.MaterialSize == 0 {
			return reject("retention_prefix")
		}
		operation.MWSBytes += r.MaterialSize
	}
	if operation.MWSBytes == 0 {
		if !refresh || m.Position != s.materialFloor || s.retirement.MWSBytes == 0 {
			return reject("retention_empty")
		}
		// Это покрытие уже освобождённого префикса, а не повторное
		// освобождение байт. Новый certificate связывает текущий состав.
		operation.MWSBytes = s.retirement.MWSBytes
	}
	if refresh && s.deltaAgreement.Manifest.Segment.Epoch != id.Epoch {
		// Отзыв только незавершённого кандидата. Активный каталог
		// и его immutable manifest хранятся отдельно в activeArchive.
		s.deltaAgreement = ArchiveDeltaAgreement{}
	}
	for tx, r := range s.records {
		if r.Decision == Commit && r.Released && r.Sequence > s.materialFloor && r.Sequence <= m.Position {
			r.Material, r.RetiredMaterial = nil, true
			s.records[tx] = r
		}
	}
	for _, member := range id.Voters {
		if member == 0 {
			continue
		}
		ready := s.readiness[member]
		if s.baselines[member] != (retentionBaseline{ready.Origin, m.ID, m.Position}) {
			s.delivery[member] = RecoveryDelivery{l.ID, ready.Origin, m.Database, m.Position, index}
			ready.Ready = false
			s.readiness[member] = ready
		}
	}
	s.materialFloor, s.retirement = m.Position, operation
	s.retirements[index] = operation
	s.usedLifecycle[l.ID] = true
	return TransactionOutcome{}, "", true
}

func (m *machine) summarizeRetirement(prior uint64) error {
	if m.transactions.materialFloor == prior {
		return nil
	}
	cut := m.transactions.retirement
	for id, entry := range m.records {
		if entry.command.Type != transactionCommand {
			continue
		}
		q, err := decodeTransaction(entry.command.Value)
		if err != nil {
			return err
		}
		r := m.transactions.records[q.ID]
		if q.Operation != ChooseDecision || q.Decision != Commit || r.Sequence <= prior || r.Sequence > cut.Through {
			continue
		}
		if entry.summary != nil {
			if entry.summary.Retirement != cut.Index || entry.summary.Checkpoint != cut.Checkpoint {
				return fmt.Errorf("summary не соответствует согласованному retirement")
			}
			continue
		}
		if m.replaying {
			return fmt.Errorf("snapshot сохраняет material согласованного retirement")
		}
		entry.summary = &decisionSummary{Checkpoint: cut.Checkpoint, Size: len(q.Material), Retirement: cut.Index}
		q.Material = nil
		body, err := json.Marshal(q)
		if err != nil {
			return err
		}
		entry.command.Value = string(body)
		m.records[id] = entry
	}
	return nil
}

type RetirementProgress struct {
	RetiredPrefix
	Published     bool
	SnapshotIndex uint64
	SnapshotBytes int
	RequiredIndex uint64
	Checkpoints   map[string]uint64
}

// LocalRetirement показывает публикацию локальной активной цепочки.
func (s *Service) LocalRetirement(ctx context.Context) (RetirementProgress, error) {
	return s.localRetirement(ctx, true)
}

// LocalRetirementProgress сохраняет границу compaction без копии tombstones.
func (s *Service) LocalRetirementProgress(ctx context.Context) (RetirementProgress, error) {
	return s.localRetirement(ctx, false)
}

func (s *Service) LocalCheckpointRetired(ctx context.Context, id string, snapshotIndex uint64) (bool, error) {
	return call(s, ctx, false, func(l *loop) (bool, error) {
		cert, _, err := l.transactions.resolveCertificate(id)
		return cert.RetiredIndex != 0 && cert.RetiredIndex <= snapshotIndex, err
	})
}

func (s *Service) localRetirement(ctx context.Context, includeCheckpoints bool) (RetirementProgress, error) {
	return call(s, ctx, false, func(l *loop) (RetirementProgress, error) {
		p := RetirementProgress{RetiredPrefix: l.transactions.retirement, RequiredIndex: l.transactions.retirement.Index}
		for key, cert := range l.transactions.checkpoints {
			if cert.RetiredIndex != 0 {
				if includeCheckpoints {
					if p.Checkpoints == nil {
						p.Checkpoints = make(map[string]uint64)
					}
					p.Checkpoints[key] = cert.RetiredIndex
				}
				p.RequiredIndex = max(p.RequiredIndex, cert.RetiredIndex)
			}
		}
		if p.RequiredIndex == 0 {
			return p, nil
		}
		snap, err := l.storage.Snapshot()
		if err != nil {
			return p, err
		}
		p.SnapshotIndex, p.SnapshotBytes = snap.GetMetadata().GetIndex(), len(snap.GetData())
		p.Published = p.SnapshotIndex >= p.RequiredIndex
		return p, nil
	})
}

func (s *transactionState) retireCheckpoint(id Identity, index uint64, q TransactionRequest, old CertifiedCheckpoint) (TransactionOutcome, string, bool) {
	reject := func(reason string) (TransactionOutcome, string, bool) { return TransactionOutcome{}, reason, false }
	latest := s.checkpoints[s.retirement.Checkpoint]
	if !s.quiescent() || s.maintenance != nil || id.learner != 0 || s.lifecycleUsed(q.Lifecycle.ID) ||
		s.retirement.Index == 0 || latest.Manifest.Position <= old.Manifest.Position || latest.RetiredIndex != 0 {
		return reject("checkpoint_retirement_conflict")
	}
	for _, pin := range s.pins {
		if !pin.Certified || pin.Checkpoint == old.Manifest.ID {
			return reject("retention_pin")
		}
	}
	copies := 0
	for _, member := range id.Voters {
		origin := s.readiness[member].Origin
		if !validOrigin(id, origin) || s.baselines[member] != (retentionBaseline{origin, latest.Manifest.ID, latest.Manifest.Position}) {
			return reject("retention_baseline_missing")
		}
		if s.eligible(origin) && latest.HasCopy(origin) {
			copies++
		}
	}
	if copies < 2 {
		return reject("retention_copies")
	}
	old.RetiredIndex = index
	s.checkpoints[old.Manifest.ID] = old
	s.usedLifecycle[q.Lifecycle.ID] = true
	return TransactionOutcome{}, "", true
}

// CanReclaimUncertifiedCheckpoint разрешает локальную очистку только при
// проверенном отсутствии certificate после durable retirement. UNKNOWN
// или повреждённый архив не дают права на удаление.
func (s *Service) CanReclaimUncertifiedCheckpoint(ctx context.Context, manifest CheckpointManifest) (bool, error) {
	return call(s, ctx, false, func(l *loop) (bool, error) {
		t := l.transactions
		if t.activeArchive.Manifest.Version != 2 || t.projectedArchive == nil ||
			manifest.Version != 3 || !validCheckpointManifest(&manifest) || manifest.Cluster != s.config.Cluster ||
			manifest.Position >= t.retirement.Through || manifest.Epoch > l.membership.Epoch {
			return false, nil
		}
		snapshot, err := l.storage.Snapshot()
		if err != nil || snapshot.GetMetadata().GetIndex() < t.retirement.Index {
			return false, err
		}
		for _, pin := range t.pins {
			if !pin.Certified || pin.Checkpoint == manifest.ID {
				return false, nil
			}
		}
		_, found, err := t.resolveCertificate(manifest.ID)
		return !found && err == nil, err
	})
}
