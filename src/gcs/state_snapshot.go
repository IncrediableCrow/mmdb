package gcs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

// stateSnapshotVersion хранит состояние на применённой позиции отдельно от ответов.
const stateSnapshotVersion = 7

// atomicStateSnapshotVersion явно ограждает снимок с новым admission от старого loader.
const atomicStateSnapshotVersion = 8

// retryStateSnapshotVersion сохраняет agreed allocation и открытый ответ.
const retryStateSnapshotVersion = 9
const fencedRetryStateSnapshotVersion = 10

// memberAllocationSnapshotVersion сохраняет невозвратную границу ID.
const memberAllocationSnapshotVersion = 11
const releaseFreshnessSnapshotVersion = 12
const executionSnapshotVersion = 13
const splitFloorSnapshotVersion = 14
const readyPublicationSnapshotVersion = 15
const pendingSnapshotVersion = 16

type stateSnapshot struct {
	snapshotState
	Transactions snapshotTransactions
}

type snapshotTransactions struct {
	VariantB               bool                                                  `json:",omitempty"`
	ReadyPublication       readyPublication                                      `json:",omitzero"`
	ExecutionPermissions   map[protocol.MemberID][executionDomains]executionSlot `json:",omitempty"`
	MemberHighWater        protocol.MemberID                                     `json:",omitempty"`
	AtomicRetries          map[protocol.MemberID]atomicRetrySlot                 `json:",omitempty"`
	Anchor                 ArchiveAnchor
	DeltaAgreement         ArchiveDeltaAgreement
	ActiveArchive          OutcomeArchivePublication
	ArchiveRetirementIndex uint64
	Baselines              map[protocol.MemberID]retentionBaseline
	Retirement             RetiredPrefix
	Retirements            map[uint64]RetiredPrefix
	HistoryBytes           int
	Maintenance            *MaintenanceLease
	Pins                   map[string]RecoveryPin
	UsedLifecycle          map[string]bool
	UsedGenerations        map[string]bool
	Active                 protocol.TransactionID
	Floor, Sequence        uint64
	MaterialFloor          uint64
	Readiness              map[protocol.MemberID]Readiness
	Records                map[protocol.TransactionID]transactionRecord
	Checkpoints            map[string]CertifiedCheckpoint
	Delivery               map[protocol.MemberID]RecoveryDelivery
}

func captureSnapshotTransactions(s *transactionState) snapshotTransactions {
	retries := s.atomicRetries
	if len(retries) == 0 {
		retries = nil
	}
	return snapshotTransactions{
		VariantB:         s.variantB,
		ReadyPublication: s.readyPublication, AtomicRetries: retries, ExecutionPermissions: s.executionPermissions, MemberHighWater: s.memberHighWater, Anchor: s.archiveAnchor, DeltaAgreement: s.deltaAgreement, ActiveArchive: s.activeArchive,
		ArchiveRetirementIndex: s.archiveRetirementIndex, Baselines: s.baselines, Retirement: s.retirement,
		Retirements: s.retirements, HistoryBytes: s.historyBytes, Maintenance: s.maintenance, Pins: s.pins,
		UsedLifecycle: s.usedLifecycle, UsedGenerations: s.usedGenerations, Active: s.active,
		Floor: s.floor, Sequence: s.sequence, MaterialFloor: s.materialFloor, Readiness: s.readiness,
		Records: s.records, Checkpoints: s.checkpoints, Delivery: s.delivery,
	}
}

func (s snapshotTransactions) restore(archive OutcomeArchivePublication) *transactionState {
	t := &transactionState{
		variantB:         s.VariantB,
		readyPublication: s.ReadyPublication, atomicRetries: s.AtomicRetries, executionPermissions: s.ExecutionPermissions, memberHighWater: s.MemberHighWater, archiveAnchor: s.Anchor, deltaAgreement: s.DeltaAgreement, activeArchive: s.ActiveArchive,
		archiveRetirementIndex: s.ArchiveRetirementIndex, archive: archive, baselines: s.Baselines,
		retirement: s.Retirement, retirements: s.Retirements, historyBytes: s.HistoryBytes,
		maintenance: s.Maintenance, pins: s.Pins, usedLifecycle: s.UsedLifecycle, usedGenerations: s.UsedGenerations,
		active: s.Active, floor: s.Floor, sequence: s.Sequence, materialFloor: s.MaterialFloor, readiness: s.Readiness,
		records: s.Records, checkpoints: s.Checkpoints, delivery: s.Delivery,
	}
	if t.variantB {
		for tx, row := range t.records {
			if row.VariantB && row.Sequence > t.floor && row.Sequence-t.floor <= pendingLimit {
				t.pending[row.Sequence-t.floor-1] = tx
			}
		}
	}
	return t
}

func stateSnapshotFormat(snap *pb.Snapshot) uint32 {
	data := snap.GetData()
	if len(data) <= sha256.Size {
		return 0
	}
	switch body := data[sha256.Size:]; {
	case bytes.HasPrefix(body, []byte(`{"Version":7,`)):
		return stateSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":16,`)):
		return pendingSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":15,`)):
		return readyPublicationSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":14,`)):
		return splitFloorSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":13,`)):
		return executionSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":12,`)):
		return releaseFreshnessSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":11,`)):
		return memberAllocationSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":10,`)):
		return fencedRetryStateSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":9,`)):
		return retryStateSnapshotVersion
	case bytes.HasPrefix(body, []byte(`{"Version":8,`)):
		return atomicStateSnapshotVersion
	default:
		return 0
	}
}

func isStateSnapshot(snap *pb.Snapshot) bool {
	return stateSnapshotFormat(snap) != 0
}

// IsAuthoritativeStateSnapshot проверяет наличие явной state boundary для trial AUTO.
func IsAuthoritativeStateSnapshot(snap *pb.Snapshot) bool {
	return isStateSnapshot(snap)
}

func encodeStateSnapshot(state stateSnapshot, m *pb.SnapshotMetadata) (*pb.Snapshot, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxSnapshotBytes-sha256.Size {
		return nil, fmt.Errorf("превышен размер GCS state snapshot")
	}
	sum := sha256.Sum256(data)
	return &pb.Snapshot{Data: append(sum[:], data...), Metadata: m}, nil
}

func decodeStateSnapshot(snap *pb.Snapshot) (stateSnapshot, error) {
	var state stateSnapshot
	data := snap.GetData()
	if !isStateSnapshot(snap) || len(data) > MaxSnapshotBytes {
		return state, fmt.Errorf("несовместимый GCS state snapshot")
	}
	sum := sha256.Sum256(data[sha256.Size:])
	if !bytes.Equal(sum[:], data[:sha256.Size]) || json.Unmarshal(data[sha256.Size:], &state) != nil {
		return state, fmt.Errorf("повреждён GCS state snapshot")
	}
	encoded, err := json.Marshal(state)
	if err != nil || !bytes.Equal(encoded, data[sha256.Size:]) {
		return state, fmt.Errorf("неканонический GCS state snapshot")
	}
	return state, nil
}

func restoreStateSnapshot(id Identity, snap *pb.Snapshot, state stateSnapshot, load SnapshotArchiveLoader) (*machine, error) {
	deps, err := archiveSnapshotDependencies(id, snap, state.snapshotState, deltaDependencySnapshotVersion)
	if err != nil {
		return nil, err
	}
	if !state.DeltaRetired || load == nil {
		return nil, fmt.Errorf("state snapshot требует согласованный incremental archive")
	}
	if state.Version < retryStateSnapshotVersion && len(state.Transactions.AtomicRetries) != 0 {
		return nil, fmt.Errorf("state snapshot не поддерживает retry slots")
	}
	active, tx := state.Transactions.ActiveArchive, state.Transactions
	if active.Manifest.Version != 2 || active.Manifest.Cluster != id.Cluster ||
		active.Manifest.Digest != deps[1].Manifest.Digest || active.Delta != deps[1].Delta ||
		active.Copies != deps[1].Copies || active.PublishedIndex != deps[1].PublishedIndex ||
		tx.Anchor.Root != state.CatalogAnchorRoot || !shaTextDigest(tx.Anchor.Root) || active.Anchor.Root != tx.Anchor.Root ||
		active.Anchor.Manifest != deps[0].Manifest || tx.Anchor.Publication != deps[0] ||
		tx.Anchor.Index <= deps[0].PublishedIndex || tx.Anchor.Index >= active.PublishedIndex ||
		tx.ArchiveRetirementIndex <= active.PublishedIndex || tx.ArchiveRetirementIndex > state.Index {
		return nil, fmt.Errorf("state snapshot расходится с agreed archive")
	}
	base, err := load(deps[0])
	if err != nil {
		return nil, err
	}
	manifest, err := ValidateOutcomeArchive(base)
	if err != nil || manifest != deps[0].Manifest {
		return nil, fmt.Errorf("неверный anchor state snapshot")
	}
	raw, err := load(deps[1])
	if err != nil {
		return nil, err
	}
	actual, err := ValidateArchiveDelta(raw)
	if err != nil || actual != active.Delta {
		return nil, fmt.Errorf("неверная вершина state snapshot")
	}
	size, transactions, commands := manifest.Size, manifest.Transactions, manifest.Commands
	err = VisitArchiveDeltaChain(tx.Anchor.Root, raw, func(digest string) ([]byte, error) {
		dep := deps[1]
		dep.Manifest.Digest, dep.Manifest.Size, dep.Delta = digest, 0, ArchiveDeltaManifest{}
		return load(dep)
	}, func(segment ArchiveDeltaManifest, _ []byte) error {
		if segment.Segment.Cluster != id.Cluster || segment.Segment.Through <= manifest.Through ||
			segment.Segment.RetirementIndex <= manifest.RetirementIndex {
			return fmt.Errorf("delta вне scope state snapshot")
		}
		size += segment.Size
		transactions += segment.Segment.Transactions
		commands += segment.Segment.Commands
		return nil
	})
	expected := deps[1].Manifest
	expected.Size, expected.Transactions, expected.Commands = size, transactions, commands
	if err != nil || active.Manifest != expected {
		return nil, fmt.Errorf("неполное покрытие state snapshot: %v", err)
	}
	if state.Version < retryStateSnapshotVersion {
		for _, row := range tx.Records {
			if row.AtomicAllocation != 0 || row.AtomicDecision != 0 {
				return nil, fmt.Errorf("state snapshot не поддерживает operational binding")
			}
		}
	}
	head := tx.Records[tx.Active]
	if tx.VariantB {
		for _, row := range tx.Records {
			if row.VariantB && row.Sequence == tx.Floor+1 && !row.Released {
				head = row
				break
			}
		}
	}
	if w := tx.ReadyPublication; w != (readyPublication{}) &&
		(state.Version < readyPublicationSnapshotVersion || w.Index == 0 || w.Index > state.Index ||
			w.Runtime == 0 || w.Runtime >= w.Index || w.Owner.Member == 0 || w.Owner.Epoch == 0 ||
			w.Owner.Generation == "" || w.Intent == ([32]byte{}) || (w.Floor > tx.Floor && (w.Floor-tx.Floor != 1 || head.Sequence != w.Floor)) || w.Version == 0) {
		return nil, fmt.Errorf("неверное окно READY publication в snapshot")
	}
	if tx.VariantB != (state.Version == pendingSnapshotVersion) {
		return nil, fmt.Errorf("несовместимая версия pending state")
	}
	if err := tx.validateTransactions(id, state.Index); err != nil {
		return nil, err
	}
	m := newMachine(id)
	m.membership, err = recoverConfiguration(id, state.snapshotState)
	if err != nil {
		return nil, err
	}
	if (tx.MemberHighWater != 0) != (state.CompactMembership != nil) {
		return nil, fmt.Errorf("несовместимая граница member allocation")
	}
	for member, ready := range tx.Readiness {
		if ready.Runtime != 0 && (state.Version < releaseFreshnessSnapshotVersion || !ready.Ready ||
			ready.EvidenceVersion == 0 || ready.Watermark > tx.Floor ||
			tx.AtomicRetries[member].Runtime != ready.Runtime || tx.AtomicRetries[member].Owner != ready.Origin) ||
			ready.ReleaseReceipt != "" && (ready.Runtime == 0 || !validName(ready.ReleaseReceipt)) {
			return nil, fmt.Errorf("неверная runtime READY в snapshot")
		}
	}
	for txid, row := range tx.Records {
		for i, proof := range row.Freshness {
			if proof == (ReceiptFreshness{}) {
				continue
			}
			receipt := row.Receipts[i]
			if state.Version < releaseFreshnessSnapshotVersion || row.Released || txid != tx.Active && !(tx.VariantB && row.VariantB && row.Sequence > tx.Floor) ||
				row.AtomicAllocation == 0 || row.Decision != Commit ||
				proof.Runtime == 0 || proof.EvidenceVersion == 0 || proof.Previous != row.RequiredWatermark ||
				row.Sequence <= proof.Previous || row.Sequence-proof.Previous != 1 || !validName(receipt.ID) ||
				receipt.Sequence != row.Sequence || receipt.Watermark != row.Sequence ||
				receipt.DecisionIndex != row.DecisionIndex || receipt.Fingerprint != row.Fingerprint {
				return nil, fmt.Errorf("неверное доказательство freshness в snapshot")
			}
		}
	}

	if err := validateMemberAllocation(tx, m.membership, state.Records); err != nil {
		return nil, err
	}
	if len(tx.AtomicRetries) > len(m.membership.Voters) {
		return nil, fmt.Errorf("превышено число retry slots")
	}
	for member, slot := range tx.AtomicRetries {
		if !m.membership.voter(member) || slot.Owner.Member != member || slot.Owner != tx.Readiness[member].Origin ||
			slot.Version != 0 && slot.Version != 2 || slot.Runtime != 0 && slot.Version != 2 ||
			slot.Runtime > slot.Number || (slot.Runtime == 0) != (slot.RuntimeIntent == ([32]byte{})) ||
			slot.Runtime != 0 && state.Version < fencedRetryStateSnapshotVersion || slot.Number == 0 || slot.Number > state.Index || slot.Intent == ([32]byte{}) ||
			slot.Closed && slot.Result != nil || slot.Result != nil &&
			(slot.Result.Index <= slot.Number || slot.Result.Index > state.Index || slot.Result.Transaction == nil) {
			return nil, fmt.Errorf("неверный retry slot state snapshot")
		}
	}
	for _, row := range tx.Records {
		if row.SplitFloor != (SplitFloorBinding{}) &&
			(state.Version < splitFloorSnapshotVersion || !row.ValidSplitFloor() ||
				row.Decision == Commit && row.FullTransactionID != row.SplitFloor.FullTransactionID) {
			return nil, fmt.Errorf("неверный split-floor binding в snapshot")
		}
	}
	if err := validateExecutionSnapshot(tx, m.membership, state.Version, state.Index); err != nil {
		return nil, err
	}
	previous := CommandID("")
	recordScope := state.snapshotState
	recordScope.Version = 4
	for _, r := range state.Records {
		if err := validateSnapshotRecord(id, recordScope, r, previous); err != nil {
			return nil, err
		}
		previous = r.Command.ID
		m.records[previous] = record{command: r.Command, result: r.Result, summary: r.Summary}
	}
	m.applied, m.configHistory, m.transactions, m.replayedArchive = state.Index, state.Configuration, tx.restore(deps[0]), raw
	return m, nil
}

func (s snapshotTransactions) validateTransactions(id Identity, index uint64) error {
	through := s.ActiveArchive.Manifest.Through
	limit := uint64(1)
	if s.VariantB {
		limit = pendingLimit
	}
	if s.Floor > s.Sequence || through > s.MaterialFloor || s.MaterialFloor > s.Floor ||
		s.Retirement.Through != s.MaterialFloor || s.Retirement.Index > index || s.HistoryBytes < 0 || s.Sequence-s.Floor > limit ||
		s.Sequence-through > uint64(len(s.Records)) ||
		s.Records == nil || s.Readiness == nil || s.Baselines == nil || s.Retirements == nil || s.Pins == nil ||
		s.UsedLifecycle == nil || s.UsedGenerations == nil || s.Checkpoints == nil || s.Delivery == nil {
		return fmt.Errorf("несовместимая граница state snapshot")
	}
	seen := make(map[uint64]bool)
	pendingOrigins := make(map[protocol.MemberID]bool, pendingLimit)
	for tx, r := range s.Records {
		granted := r.Grant.Index != 0
		pending := s.VariantB && r.VariantB && !r.Released && r.Sequence > s.Floor
		if r.VariantB && (!s.VariantB || !granted || r.SplitFloor.CaptureGrant == 0 ||
			r.PendingPredecessor.Frontier != r.RequiredWatermark ||
			r.Sequence != 0 && r.Sequence-1 != r.RequiredWatermark) {
			return fmt.Errorf("неверный binding pending state")
		}
		if pending && r.Decision == Commit {
			if pendingOrigins[r.Grant.Origin.Member] || len(r.Material) > 4096 {
				return fmt.Errorf("превышена квота pending state")
			}
			pendingOrigins[r.Grant.Origin.Member] = true
		}
		if tx != r.ID || r.bindingID(id.Cluster) != tx || r.AtomicAllocation != 0 && (!granted || r.AtomicAllocation >= r.Grant.Index) || r.Grant.Index > index || r.DecisionIndex > index ||
			r.AtomicDecision != 0 && (r.AtomicAllocation == 0 || r.AtomicDecision <= r.Grant.Index || r.AtomicDecision > r.DecisionIndex) ||
			r.RequiredWatermark > s.Floor && !(s.VariantB && r.VariantB && r.RequiredWatermark <= s.Sequence) ||
			(!granted && r.Sequence != 0) ||
			(r.Decision == "") != (r.DecisionIndex == 0) || r.Decision != "" && r.Decision != Abort && r.Decision != Commit ||
			granted && (r.Grant.ID != tx || (!r.Released && s.Active != tx && !pending)) ||
			r.Sequence != 0 && (r.Sequence <= through || r.Sequence > s.Sequence || seen[r.Sequence] ||
				r.Released != (r.Sequence <= s.Floor)) {
			return fmt.Errorf("конфликт регистрации state snapshot")
		}
		if r.Sequence != 0 {
			seen[r.Sequence] = true
		}
		if r.Decision == Commit && (r.Sequence == 0 || !granted || r.FullTransactionID < 3 ||
			r.RetiredMaterial && (!r.Released || r.Sequence > s.MaterialFloor || len(r.Material) != 0) ||
			!r.RetiredMaterial && (len(r.Material) == 0 || len(r.Material) != r.MaterialSize || sha256.Sum256(r.Material) != r.Fingerprint)) {
			return fmt.Errorf("неполный COMMIT state snapshot")
		}
	}
	if uint64(len(seen)) != s.Sequence-through {
		return fmt.Errorf("пропуск позиции state snapshot")
	}
	for pinID, pin := range s.Pins {
		if pin.ID != pinID || pin.Index == 0 || pin.Index > index {
			return fmt.Errorf("неверный recovery pin state snapshot")
		}
		if pin.Certified {
			cert := s.Checkpoints[pin.Checkpoint]
			if cert.AvailableIndex == 0 || cert.AvailableIndex > index || cert.RetiredIndex != 0 ||
				cert.Manifest.TailStart != pin.TailStart || pin.TailStart <= s.MaterialFloor {
				return fmt.Errorf("отсутствует сертифицированный checkpoint для recovery pin")
			}
		}
	}
	if s.Active != "" {
		r, ok := s.Records[s.Active]
		if !ok || r.Released || r.Grant.Index == 0 || r.VariantB && r.Decision != "" {
			return fmt.Errorf("потерян active GRANT state snapshot")
		}
	}
	return nil
}

func sameSnapshotState(a, b *machine) bool {
	return a.applied == b.applied && reflect.DeepEqual(a.membership, b.membership) &&
		reflect.DeepEqual(a.configHistory, b.configHistory) &&
		reflect.DeepEqual(captureSnapshotTransactions(a.transactions), captureSnapshotTransactions(b.transactions)) &&
		reflect.DeepEqual(snapshotRecords(a.records), snapshotRecords(b.records))
}

func prepareStateSnapshot(id Identity, job *compactJob, load SnapshotArchiveLoader) (*pb.Snapshot, error) {
	version := uint32(stateSnapshotVersion)
	if job.stateFormat == atomicStateSnapshotVersion || job.delta.Manifest.Version == 4 || archiveDeltaVersion(job.state, job.records) == 4 {
		version = atomicStateSnapshotVersion
	}
	if job.stateFormat == retryStateSnapshotVersion || job.delta.Manifest.Version == 5 || len(job.state.atomicRetries) != 0 {
		version = retryStateSnapshotVersion
	}
	if job.stateFormat == fencedRetryStateSnapshotVersion {
		version = fencedRetryStateSnapshotVersion
	}
	for _, slot := range job.state.atomicRetries {
		if slot.Runtime != 0 {
			version = fencedRetryStateSnapshotVersion
		}
	}
	if job.state.memberHighWater != 0 {
		version = memberAllocationSnapshotVersion
	}
	if job.stateFormat == releaseFreshnessSnapshotVersion {
		version = releaseFreshnessSnapshotVersion
	}
	for _, ready := range job.state.readiness {
		if ready.Runtime != 0 {
			version = releaseFreshnessSnapshotVersion
			break
		}
	}
	if job.state.records[job.state.active].Freshness != ([3]ReceiptFreshness{}) {
		version = releaseFreshnessSnapshotVersion
	}

	if job.stateFormat == executionSnapshotVersion || len(job.state.executionPermissions) != 0 {
		version = executionSnapshotVersion
	}

	for _, domains := range job.state.executionPermissions {
		for _, slot := range domains {
			if slot.Postmaster != 0 {
				version = splitFloorSnapshotVersion
			}
		}
	}
	if job.stateFormat == splitFloorSnapshotVersion {
		version = splitFloorSnapshotVersion
	}
	for _, row := range job.state.records {
		if row.SplitFloor != (SplitFloorBinding{}) {
			version = splitFloorSnapshotVersion
			break
		}
	}

	if job.stateFormat == readyPublicationSnapshotVersion || job.state.readyPublication.Index != 0 {
		version = readyPublicationSnapshotVersion
	}
	if job.state.variantB {
		version = pendingSnapshotVersion
	}
	header := snapshotState{
		Version: version, Cluster: id.Cluster, Epoch: id.Epoch,
		DevelopmentCapacity: id.DevelopmentCapacity, Index: job.index, Term: job.term,
		Records: snapshotRecords(job.records), Configuration: job.configuration, Genesis: id.Voters[:],
		Archive: &job.archive, Delta: &job.delta, DeltaRetired: true, CatalogAnchorRoot: job.anchorRoot,
	}
	if job.state.memberHighWater != 0 {
		header.CompactMembership = &job.membership
	}
	meta := &pb.SnapshotMetadata{Index: &job.index, Term: &job.term, ConfState: job.membership.conf()}
	image := stateSnapshot{header, captureSnapshotTransactions(job.state)}
	snap, err := encodeStateSnapshot(image, meta)
	if err != nil || !job.firstState {
		return snap, err
	}
	header.Version = deltaDependencySnapshotVersion
	legacy, err := encodeArchiveSnapshot(header, meta)
	if err != nil {
		return nil, err
	}
	replayed, err := restoreWithArchive(id, legacy, load)
	if err != nil {
		return nil, err
	}
	restored, err := restoreWithArchive(id, snap, load)
	if err != nil {
		return nil, err
	}
	if !sameSnapshotState(replayed, restored) {
		return nil, fmt.Errorf("state snapshot расходится с legacy replay")
	}
	return snap, nil
}

func (l *loop) compactState(ctx context.Context, job *compactJob) error {
	current, err := l.storage.Snapshot()
	if err != nil {
		return err
	}
	if current.GetMetadata().GetIndex() >= job.index {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_position_advanced", nil)
	}
	snap := job.snapshot
	if snap == nil {
		var err error
		snap, err = prepareStateSnapshot(l.service.config.Identity, job, l.service.config.SnapshotArchive)
		if err != nil {
			return foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_boundary", err)
		}
	}
	if compactor, ok := l.storage.(appliedArchiveCompactor); ok && job.stateProof != nil {
		return compactor.CompactAppliedArchive(ctx, snap, job.stateProof)
	}
	return l.storage.(PersistentStorage).Compact(ctx, snap)
}
