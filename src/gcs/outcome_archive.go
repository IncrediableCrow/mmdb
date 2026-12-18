package gcs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const AcknowledgeOutcomeArchive TransactionOperation = "outcome-archive-ack"

// ArchiveServiceHistory согласует покрытие служебных результатов в archive v1.
const ArchiveServiceHistory = "archive-service-history"

const MaxOutcomeArchiveBytes = 8 << 20

type OutcomeArchiveManifest struct {
	Version                      uint32
	Cluster                      protocol.ClusterID
	Epoch                        protocol.MembershipEpoch
	RetirementIndex, Through     uint64
	Checkpoint                   string
	Digest                       string
	Size, Transactions, Commands int
	ServiceHistory               bool `json:",omitempty"`
}

type outcomeArchive struct {
	ledger                   *checkpointLedger
	Version                  uint32
	Cluster                  protocol.ClusterID
	Epoch                    protocol.MembershipEpoch
	RetirementIndex, Through uint64
	Checkpoint               string
	Transactions             []transactionRecord
	Commands                 []snapshotRecord
	ServiceHistory           bool `json:",omitempty"`
}

type OutcomeArchivePublication struct {
	Manifest       OutcomeArchiveManifest
	Copies         [3]Origin
	PublishedIndex uint64
	Delta          ArchiveDeltaManifest `json:",omitzero"`
	Anchor         ArchiveAnchorRef     `json:",omitzero"`
}

func archiveEligible(r transactionRecord, cut RetiredPrefix) bool {
	return r.Released && r.DecisionIndex != 0 && r.DecisionIndex <= cut.Index &&
		r.Sequence <= cut.Through && r.Key.Scope.Database == cut.Database &&
		(r.Decision == Abort || r.Decision == Commit && r.RetiredMaterial)
}

// archiveServiceCommand распознаёт сохранённый результат служебного
// перехода. Его действующее состояние остаётся в соответствующих RSM maps.
func archiveServiceCommand(q TransactionRequest) bool {
	switch q.Operation {
	case RegisterGeneration, PublishReadiness, AttestLearner, AttestCheckpoint, AttestRetentionCheckpoint, PublishCheckpointCopy:
		return true
	default:
		return lifecycleOperation(q.Operation)
	}
}

func captureOutcomeArchive(id Identity, t *transactionState, records map[CommandID]record, cut RetiredPrefix, serviceHistory ...bool) (OutcomeArchiveManifest, []byte, error) {
	return captureOutcomeArchivePayload(id, t, records, cut, len(serviceHistory) != 0 && serviceHistory[0], false, false, false)
}

func captureOutcomeArchivePayload(id Identity, t *transactionState, records map[CommandID]record, cut RetiredPrefix, extended, cancellation, atomic, terminal bool) (OutcomeArchiveManifest, []byte, error) {
	var zero OutcomeArchiveManifest
	if !id.DynamicMembership || cut.Index == 0 || cut.Epoch != id.Epoch {
		return zero, nil, foundation.Wrap(foundation.StaleState, "gcs.archive.retirement", nil)
	}
	if t.projectedArchive != nil && t.activeArchive.Manifest.Version == 2 {
		return zero, nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.archive.incremental_required", nil)
	}
	a := outcomeArchive{ServiceHistory: extended, Version: 1, Cluster: id.Cluster, Epoch: id.Epoch, RetirementIndex: cut.Index, Through: cut.Through, Checkpoint: cut.Checkpoint}
	selected := make(map[protocol.TransactionID]bool)
	for tx, r := range t.records {
		if archiveEligible(r, cut) {
			a.Transactions = append(a.Transactions, r)
			selected[tx] = true
		}
	}
	var archivedCommands map[CommandID]record
	if t.projectedArchive != nil {
		archivedTransactions, commands, err := t.projectedArchive.archiveRecords()
		if err != nil {
			return zero, nil, err
		}
		archivedCommands = commands
		for tx, r := range archivedTransactions {
			if _, duplicate := t.records[tx]; duplicate || !archiveEligible(r, cut) {
				return zero, nil, fmt.Errorf("предыдущая archive projection не входит в новую границу")
			}
			a.Transactions = append(a.Transactions, r)
			selected[tx] = true
		}
	}
	slices.SortFunc(a.Transactions, func(x, y transactionRecord) int { return bytes.Compare([]byte(x.ID), []byte(y.ID)) })
	for _, r := range records {
		if r.result.Index > cut.Index || r.result.Transaction == nil {
			continue
		}
		if !selected[r.result.Transaction.ID] {
			if !extended || r.result.Transaction.ID != "" {
				continue
			}
			q, err := decodeTransaction(r.command.Value)
			if err != nil || !archiveServiceCommand(q) {
				continue
			}
		}
		a.Commands = append(a.Commands, snapshotRecord{Command: r.command, Result: r.result, Summary: r.summary})
	}
	for id, r := range archivedCommands {
		if _, duplicate := records[id]; duplicate || (r.result.Transaction.ID != "" && !selected[r.result.Transaction.ID]) || (!extended && r.result.Transaction.ID == "") {
			return zero, nil, fmt.Errorf("предыдущий command result не входит в новую archive coverage")
		}
		a.Commands = append(a.Commands, snapshotRecord{Command: r.command, Result: r.result, Summary: r.summary})
	}
	slices.SortFunc(a.Commands, func(x, y snapshotRecord) int {
		if x.Result.Index < y.Result.Index {
			return -1
		}
		if x.Result.Index > y.Result.Index {
			return 1
		}
		return 0
	})
	data, err := json.Marshal(a)
	if err != nil {
		return zero, nil, err
	}
	_, manifest, err := decodeOutcomeArchivePayload(data, cancellation, atomic, terminal)
	return manifest, data, err
}

func isArchivedUngrantedCancellation(r transactionRecord) bool {
	return r.Grant == (GrantToken{}) && r.Cancellation.Owner != (Origin{}) &&
		r.Cancellation.Commitment != ([32]byte{}) && r.Decision == Abort && r.Reason == "REVOKED" &&
		r.Sequence == 0 && r.RequiredWatermark == 0 && r.ReceiptCount == 0
}

// ValidateOutcomeArchive проверяет целостность кодирования, scope и ссылки.
// Полноту относительно RSM отдельно проверяет согласованное применение ACK.
func ValidateOutcomeArchive(data []byte) (OutcomeArchiveManifest, error) {
	_, manifest, err := decodeOutcomeArchive(data)
	return manifest, err
}

func decodeOutcomeArchive(data []byte) (outcomeArchive, OutcomeArchiveManifest, error) {
	return decodeOutcomeArchivePayload(data, false, false, false)
}

func decodeOutcomeArchivePayload(data []byte, cancellation, atomic, terminal bool) (outcomeArchive, OutcomeArchiveManifest, error) {
	var a outcomeArchive
	var zero OutcomeArchiveManifest
	if len(data) > MaxOutcomeArchiveBytes || json.Unmarshal(data, &a) != nil || a.Version != 1 || a.Cluster == "" ||
		a.Epoch == 0 || a.RetirementIndex == 0 || a.Through == 0 || !shaTextDigest(a.Checkpoint) || len(a.Transactions) == 0 {
		return outcomeArchive{}, zero, fmt.Errorf("неверный формат outcome archive")
	}
	canonical, err := json.Marshal(a)
	if err != nil || !bytes.Equal(data, canonical) {
		return outcomeArchive{}, zero, fmt.Errorf("неканонический outcome archive")
	}
	tx := make(map[protocol.TransactionID]transactionRecord, len(a.Transactions))
	positions := make(map[uint64]bool)
	previous := protocol.TransactionID("")
	for _, r := range a.Transactions {
		cancelled := isArchivedUngrantedCancellation(r)
		if binding := r.Cancellation; binding != (RegistrationCancellation{}) &&
			(!cancellation || binding.Owner.Member == 0 || binding.Owner.Epoch == 0 ||
				!validName(binding.Owner.Generation) || binding.Commitment == ([32]byte{})) {
			return outcomeArchive{}, zero, fmt.Errorf("неверный archive registration owner")
		}
		if !validTransactionKey(r.Key) || r.ID <= previous || r.ID != r.bindingID(a.Cluster) ||
			r.AtomicAllocation != 0 && (!terminal || r.AtomicAllocation >= r.Grant.Index || r.Grant.Index >= r.DecisionIndex) ||
			r.Intent == ([32]byte{}) || !r.Released || r.DecisionIndex == 0 || r.DecisionIndex > a.RetirementIndex ||
			r.Sequence > a.Through || len(r.Material) != 0 || !cancelled && r.Grant.ID != r.ID ||
			r.Decision != Commit && r.Decision != Abort {
			return outcomeArchive{}, zero, fmt.Errorf("неверный outcome binding")
		}
		if r.AtomicDecision != 0 && (!terminal || r.AtomicAllocation == 0 ||
			r.AtomicDecision <= r.Grant.Index || r.AtomicDecision > r.DecisionIndex) {
			return outcomeArchive{}, zero, fmt.Errorf("неверная operational decision boundary")
		}
		if r.Decision == Commit && (!r.RetiredMaterial || r.Sequence == 0 || r.Fingerprint == ([32]byte{}) || r.FullTransactionID < 3 || r.ReceiptCount < 2) ||
			r.Decision == Abort && (r.Fingerprint != ([32]byte{}) || r.FullTransactionID != 0 || r.RetiredMaterial ||
				(r.Sequence == 0) != (r.Reason == "REVOKED")) {
			return outcomeArchive{}, zero, fmt.Errorf("неверный terminal outcome")
		}
		if r.Sequence != 0 {
			if positions[r.Sequence] {
				return outcomeArchive{}, zero, fmt.Errorf("повтор позиции outcome")
			}
			positions[r.Sequence] = true
		}
		previous = r.ID
		tx[r.ID] = r
	}
	seen := make(map[CommandID]bool)
	registered := make(map[protocol.TransactionID]bool)
	decided := make(map[protocol.TransactionID]bool)
	for _, row := range a.Transactions {
		if row.AtomicAllocation != 0 {
			registered[row.ID] = true
		}
		if row.AtomicDecision != 0 {
			decided[row.ID] = true
		}
	}
	var index uint64
	for _, r := range a.Commands {
		out := r.Result.Transaction
		if out == nil || r.Command.ID == "" || r.Command.ID != r.Result.ID || seen[r.Result.ID] ||
			r.Command.Envelope.Cluster != a.Cluster || r.Command.Type != transactionCommand || r.Result.Rejection != "" ||
			r.Result.Index <= index || r.Result.Index > a.RetirementIndex || r.Result.Term == 0 {
			return outcomeArchive{}, zero, fmt.Errorf("неверный archive command result")
		}
		q, err := decodeTransaction(r.Command.Value)
		if a.ServiceHistory && out.ID == "" && err == nil && archiveServiceCommand(q) &&
			*out == (TransactionOutcome{}) && r.Summary == nil && r.Result.Value == "" {
			index, seen[r.Result.ID] = r.Result.Index, true
			continue
		}
		final, ok := tx[out.ID]
		if !ok || err != nil || len(q.Material) != 0 {
			return outcomeArchive{}, zero, fmt.Errorf("неверный archive command binding")
		}
		if q.Operation == RegisterAndAdmit {
			admitted := TransactionOutcome{ID: final.ID, Grant: final.Grant, RequiredWatermark: final.RequiredWatermark, SplitFloor: final.SplitFloor}
			if !atomic || q.Origin != final.Grant.Origin || q.Origin.Member != r.Command.Envelope.Member ||
				final.Grant.Index != r.Result.Index || r.Result.Index >= final.DecisionIndex || *out != admitted {
				return outcomeArchive{}, zero, fmt.Errorf("неверный archive atomic admission")
			}
		}
		if q.Operation == RegisterTransaction || q.Operation == RegisterAndAdmit {
			if q.Key != final.Key || q.Intent != final.Intent || registered[out.ID] ||
				final.Cancellation != (RegistrationCancellation{}) &&
					final.Cancellation != (RegistrationCancellation{Owner: q.Origin, Commitment: q.CancellationCommitment}) {
				return outcomeArchive{}, zero, fmt.Errorf("неверная archive registration")
			}
			registered[out.ID] = true
		} else if q.ID != out.ID {
			return outcomeArchive{}, zero, fmt.Errorf("неверная archive transaction identity")
		}
		if isArchivedUngrantedCancellation(final) && r.Result.Index == final.DecisionIndex &&
			(q.Operation != CancelUngrantedRegistration || q.Origin != final.Cancellation.Owner ||
				q.CancellationProof == ([32]byte{}) || CancellationCommitment(a.Cluster, final.Key, q.Origin, q.CancellationProof) != final.Cancellation.Commitment ||
				*out != final.TransactionOutcome) {
			return outcomeArchive{}, zero, fmt.Errorf("неверный archive cancellation binding")
		}
		if r.Result.Index == final.DecisionIndex {
			if out.Decision != final.Decision || out.Sequence != final.Sequence || out.Reason != final.Reason {
				return outcomeArchive{}, zero, fmt.Errorf("несовместимое archive decision")
			}
			if final.Decision == Commit && (r.Summary == nil || r.Summary.Size != final.MaterialSize || q.Fingerprint != final.Fingerprint ||
				q.FullTransactionID != final.FullTransactionID) {
				return outcomeArchive{}, zero, fmt.Errorf("несовместимый archive fingerprint")
			}
			decided[out.ID] = true
		}
		index = r.Result.Index
		seen[r.Result.ID] = true
	}
	if len(registered) != len(tx) || len(decided) != len(tx) {
		return outcomeArchive{}, zero, fmt.Errorf("неполное покрытие archive records")
	}
	sum := sha256.Sum256(data)
	return a, OutcomeArchiveManifest{a.Version, a.Cluster, a.Epoch, a.RetirementIndex, a.Through, a.Checkpoint,
		hex.EncodeToString(sum[:]), len(data), len(a.Transactions), len(a.Commands), a.ServiceHistory}, nil
}

func (s *Service) PrepareOutcomeArchive(ctx context.Context) (OutcomeArchiveManifest, []byte, error) {
	if !s.config.DynamicMembership || !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return OutcomeArchiveManifest{}, nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.archive.storage", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return OutcomeArchiveManifest{}, nil, err
	}
	// Фиксируем immutable срез после barrier. Чтение индекса и encoding
	// выполняются вне Raft loop, чтобы размер архива не задерживал heartbeat.
	type candidate struct {
		id      Identity
		state   *transactionState
		records map[CommandID]record
	}
	got, err := call(s, ctx, false, func(l *loop) (candidate, error) {
		return candidate{l.membership.identity(s.config.Identity), l.transactions.clone(), cloneRecords(l.results)}, nil
	})
	if err != nil {
		return OutcomeArchiveManifest{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return OutcomeArchiveManifest{}, nil, err
	}
	return captureOutcomeArchive(got.id, got.state, got.records, got.state.retirement, true)
}

func (m *machine) acknowledgeOutcomeArchive(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	l, t := q.Lifecycle, m.transactions
	out := TransactionOutcome{}
	if t.activeArchive.Manifest.Version == 2 || l == nil || !validOrigin(id, q.Origin) || !t.eligible(q.Origin) || t.draining(q.Origin.Member) ||
		t.maintenance != nil || id.learner != 0 || t.historyBytes >= developmentHistoryBudget-maintenanceReserve ||
		l.Through != t.retirement.Index || (t.activeArchive.Manifest.ServiceHistory && l.ID != ArchiveServiceHistory) {
		return out, "archive_prerequisites", false
	}
	// Каждый ACK сравнивается с полным набором из того же applied RSM.
	// Локальный файл или индекс не участвуют в проверке покрытия.
	manifest, material, err := captureOutcomeArchive(id, t, m.records, t.retirement, l.ID == ArchiveServiceHistory)
	if err != nil {
		if t.projectedArchive != nil {
			m.archiveApplyError = err
		}
		return out, "archive_material", false
	}
	if manifest.Digest != l.Checkpoint {
		return out, "archive_digest", false
	}
	pub := t.archive
	if pub.Manifest != manifest {
		pub = OutcomeArchivePublication{Manifest: manifest}
	}
	copies := 0
	var current [3]Origin
	for i, member := range id.Voters {
		if member == 0 {
			continue
		}
		origin := t.readiness[member].Origin
		// В расширенном согласованном режиме durable ACK переживает
		// временную потерю READY той же PGDATA generation. Active retirement
		// отдельно перепроверяет eligibility и quorum copies.
		if origin == q.Origin || origin == pub.Copies[i] && validOrigin(id, origin) &&
			(manifest.ServiceHistory || t.eligible(origin)) {
			current[i] = origin
			copies++
		}
	}
	if copies >= 2 && pub.PublishedIndex == 0 {
		pub.PublishedIndex = index
	}
	pub.Copies = current
	if pub == t.archive {
		return out, "", false
	}
	t.archive = pub
	if m.watchArchiveDigest == pub.Manifest.Digest && pub.PublishedIndex != 0 {
		m.watchArchive = pub
		m.watchArchiveMaterial = material
	}
	return out, "", true
}

func (s *Service) InspectOutcomeArchive(ctx context.Context) (OutcomeArchivePublication, error) {
	if !s.config.DynamicMembership || !s.config.StorageTrial || s.Status().Storage != "segmented-wal" {
		return OutcomeArchivePublication{}, foundation.Wrap(foundation.UnsupportedCapability, "gcs.archive.storage", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return OutcomeArchivePublication{}, err
	}
	return call(s, ctx, false, func(l *loop) (OutcomeArchivePublication, error) {
		return l.transactions.archive, nil
	})
}

// InspectArchivePublication восстанавливает только нужную историческую
// публикацию из согласованного replay. Каталог в active maps не добавляется.
func (s *Service) InspectArchivePublication(ctx context.Context, digest string) (OutcomeArchivePublication, error) {
	pub, _, err := s.inspectArchivePublication(ctx, digest, false)
	return pub, err
}

// ReconstructArchivePublication выдаёт точные bytes старой публикации,
// только пока донор может проверить их по применённой истории.
func (s *Service) ReconstructArchivePublication(ctx context.Context, digest string) (OutcomeArchivePublication, []byte, error) {
	return s.inspectArchivePublication(ctx, digest, true)
}

func (s *Service) inspectArchivePublication(ctx context.Context, digest string, reconstruct bool) (OutcomeArchivePublication, []byte, error) {
	if !shaTextDigest(digest) || !s.config.DynamicMembership || !s.config.StorageTrial {
		return OutcomeArchivePublication{}, nil, foundation.Wrap(foundation.InvalidConfiguration, "gcs.archive.publication", nil)
	}
	if err := s.transactionBarrier(ctx); err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	type view struct {
		projection    *OutcomeArchiveIndex
		latest        OutcomeArchivePublication
		index, term   uint64
		records       map[CommandID]record
		configuration []membershipEntry
	}
	v, err := call(s, ctx, false, func(l *loop) (view, error) {
		latest := l.transactions.archive
		if latest.Manifest.Digest == digest && latest.PublishedIndex != 0 && !reconstruct {
			return view{latest: latest}, nil
		}
		anchor := l.transactions.archiveAnchor.Publication
		if anchor.Manifest.Digest == digest && anchor.PublishedIndex != 0 && !reconstruct {
			return view{latest: anchor}, nil
		}
		if l.transactions.memberHighWater != 0 {
			// После compact boundary точные старые artifacts получают
			// по согласованному manifest, без legacy configuration replay.
			return view{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.archive.publication.compact_membership", nil)
		}

		if l.transactions.projectedArchive != nil && l.transactions.archiveRetirementIndex == 0 {
			return view{}, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.archive.publication.projection", nil)
		}
		term, err := l.storage.Term(l.applied)
		if err != nil {
			return view{}, err
		}
		return view{projection: l.transactions.projectedArchive, index: l.applied, term: term, records: cloneRecords(l.results), configuration: slices.Clone(l.configHistory)}, nil
	})
	if err != nil || v.records == nil {
		return v.latest, nil, err
	}

	id := s.config.Identity
	state := snapshotState{
		Version: 3, Cluster: id.Cluster, Epoch: id.Epoch, DevelopmentCapacity: id.DevelopmentCapacity,
		Index: v.index, Term: v.term, Records: snapshotRecords(v.records),
		Configuration: v.configuration, Genesis: id.Voters[:],
	}

	membership, err := recoverConfiguration(id, state)
	if err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	m := newMachine(id)
	m.watchArchiveDigest = digest
	if !s.archiveReplayBusy.CompareAndSwap(false, true) {
		return OutcomeArchivePublication{}, nil, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.archive.replay_busy", nil)
	}
	defer s.archiveReplayBusy.Store(false)
	store, err := openSnapshotReplayStore(nil)
	if err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	defer store.close()
	if err := stageReplayPublication(id, state, v.projection, store); err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	// Повторяем исходный переход публикации со связанными ConfChange.
	m.semanticReplay = store
	if err := replayMembershipRecords(m, state, membership.conf(), store.reader()); err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	if err := validateDecisionSummaryRecords(m, 3, store.reader()); err != nil {
		return OutcomeArchivePublication{}, nil, err
	}
	return m.watchArchive, m.watchArchiveMaterial, nil
}

// DeriveHistoricalArchive восстанавливает только точные bytes старой
// зависимости из более нового кумулятивного сегмента.
func DeriveHistoricalArchive(data []byte, current, expected OutcomeArchiveManifest) ([]byte, error) {
	segment, manifest, err := decodeOutcomeArchive(data)
	if err != nil {
		return nil, err
	}
	if manifest != current || expected.Version != current.Version || expected.Cluster != current.Cluster ||
		expected.RetirementIndex >= current.RetirementIndex || expected.Through >= current.Through ||
		!shaTextDigest(expected.Checkpoint) || !shaTextDigest(expected.Digest) {
		return nil, fmt.Errorf("несовместимое покрытие кумулятивного архива")
	}
	candidate := outcomeArchive{
		Version: expected.Version, Cluster: expected.Cluster, Epoch: expected.Epoch,
		RetirementIndex: expected.RetirementIndex, Through: expected.Through, Checkpoint: expected.Checkpoint, ServiceHistory: expected.ServiceHistory,
	}
	selected := make(map[protocol.TransactionID]bool)
	for _, r := range segment.Transactions {
		if r.DecisionIndex <= expected.RetirementIndex && r.Sequence <= expected.Through {
			candidate.Transactions = append(candidate.Transactions, r)
			selected[r.ID] = true
		}
	}
	for _, r := range segment.Commands {
		if r.Result.Index <= expected.RetirementIndex && (selected[r.Result.Transaction.ID] || expected.ServiceHistory && r.Result.Transaction.ID == "") {
			candidate.Commands = append(candidate.Commands, r)
		}
	}
	raw, err := json.Marshal(candidate)
	if err != nil {
		return nil, err
	}
	derived, err := ValidateOutcomeArchive(raw)
	if err != nil || derived != expected {
		return nil, fmt.Errorf("кумулятивный архив не восстанавливает точное старое содержимое")
	}
	return raw, nil
}
