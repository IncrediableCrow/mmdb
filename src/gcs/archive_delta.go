package gcs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"mmdb/src/foundation"
)

const RecordArchiveAnchor TransactionOperation = "archive-anchor"

type ArchiveAnchor struct {
	Publication OutcomeArchivePublication
	Index       uint64
	Root        string
}

func (s *transactionState) recordArchiveAnchor(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	out := TransactionOutcome{}
	request, publication := q.Lifecycle, s.activeArchive
	if request == nil || !id.DynamicMembership || !id.DevelopmentCapacity ||
		publication.Manifest.Version != 1 || publication.PublishedIndex == 0 ||
		s.archiveRetirementIndex <= publication.PublishedIndex ||
		request.Checkpoint != publication.Manifest.Digest || request.Through != publication.PublishedIndex {
		return out, "archive_anchor_publication", false
	}
	if s.archiveAnchor.Index != 0 {
		if s.archiveAnchor.Publication.Manifest == publication.Manifest &&
			s.archiveAnchor.Publication.PublishedIndex == publication.PublishedIndex {
			return out, "", false
		}
		return out, "archive_anchor_conflict", false
	}
	if !s.quiescent() || s.maintenance != nil || id.learner != 0 ||
		s.historyBytes >= developmentHistoryBudget-maintenanceReserve ||
		!validOrigin(id, q.Origin) || !s.eligible(q.Origin) ||
		!s.eligibleSurvivors(id, Origin{}, request.Health) {
		return out, "archive_anchor_prerequisites", false
	}
	anchor := ArchiveAnchor{Publication: publication, Index: index}
	raw, err := json.Marshal(anchor)
	if err != nil {
		return out, "archive_anchor_encoding", false
	}
	sum := sha256.Sum256(raw)
	anchor.Root = hex.EncodeToString(sum[:])
	s.archiveAnchor = anchor
	return out, "", true
}

// ArchiveDeltaManifest описывает staged segment. Digest связывает весь
// envelope, включая predecessor, а Segment описывает только новые записи.
type ArchiveDeltaManifest struct {
	Version     uint32
	Predecessor string
	Segment     OutcomeArchiveManifest
	Digest      string
	Size        int
}

type archiveDelta struct {
	Version     uint32
	Predecessor string
	Payload     json.RawMessage
	Ledger      *checkpointLedger `json:",omitempty"`
}

func (d archiveDelta) validVersion() bool {
	return d.Version == 2 && d.Ledger == nil || (d.Version == 3 || d.Version == 4 || d.Version == 5) && d.Ledger != nil
}

func ValidateArchiveDelta(data []byte) (ArchiveDeltaManifest, error) {
	var zero ArchiveDeltaManifest
	var delta archiveDelta
	if len(data) > MaxOutcomeArchiveBytes || json.Unmarshal(data, &delta) != nil ||
		!delta.validVersion() || !shaTextDigest(delta.Predecessor) {
		return zero, fmt.Errorf("неверный envelope archive delta")
	}
	canonical, err := json.Marshal(delta)
	if err != nil || !bytes.Equal(canonical, data) {
		return zero, fmt.Errorf("неканонический archive delta")
	}
	_, segment, err := decodeOutcomeArchivePayload(delta.Payload, delta.Version >= 3, delta.Version >= 4, delta.Version == 5)
	if err != nil || !segment.ServiceHistory {
		return zero, fmt.Errorf("неверное покрытие archive delta: %v", err)
	}
	if delta.Ledger != nil {
		if err := delta.Ledger.validate(segment); err != nil {
			return zero, err
		}
	}
	digest := sha256.Sum256(data)
	return ArchiveDeltaManifest{delta.Version, delta.Predecessor, segment, hex.EncodeToString(digest[:]), len(data)}, nil
}

func (s *Service) PrepareArchiveDelta(ctx context.Context) (ArchiveDeltaManifest, ArchiveAnchor, []byte, error) {
	var zero ArchiveDeltaManifest
	if err := s.transactionBarrier(ctx); err != nil {
		return zero, ArchiveAnchor{}, nil, err
	}
	type view struct {
		identity Identity
		state    *transactionState
		records  map[CommandID]record
	}
	got, err := call(s, ctx, false, func(l *loop) (view, error) {
		t := l.transactions
		if !t.canPrepareArchiveDelta() {
			return view{}, foundation.Wrap(foundation.StaleState, "gcs.archive.delta.predecessor", nil)
		}
		return view{l.membership.identity(s.config.Identity), t.clone(), cloneRecords(l.results)}, nil
	})
	if err != nil {
		return zero, ArchiveAnchor{}, nil, err
	}
	manifest, raw, err := captureArchiveDelta(got.identity, got.state, got.records, archiveDeltaVersion(got.state, got.records))
	return manifest, got.state.archiveAnchor, raw, err
}

func (s *transactionState) canPrepareArchiveDelta() bool {
	a := s.archiveAnchor
	if a.Index == 0 || s.archive.Manifest != a.Publication.Manifest ||
		s.archive.PublishedIndex != a.Publication.PublishedIndex ||
		s.retirement.Index <= s.archiveRetirementIndex || s.retirement.Through <= s.activeArchive.Manifest.Through {
		return false
	}
	return s.activeArchive.Manifest.Version == 2 ||
		s.activeArchive.Manifest == a.Publication.Manifest &&
			s.activeArchive.PublishedIndex == a.Publication.PublishedIndex &&
			s.retirement.Index > a.Index
}

func (s *transactionState) archivePredecessor() string {
	if s.activeArchive.Manifest.Version == 2 {
		return s.activeArchive.Manifest.Digest
	}
	return s.archiveAnchor.Root
}

// archiveDeltaVersion сохраняет v3 для прежнего набора ответов.
func archiveDeltaVersion(state *transactionState, records map[CommandID]record) uint32 {
	for _, row := range state.records {
		if row.AtomicAllocation != 0 && archiveEligible(row, state.retirement) {
			return 5
		}
	}
	for _, r := range records {
		if r.command.Type == transactionCommand {
			q, err := decodeTransaction(r.command.Value)
			if err == nil && q.Operation == RegisterAndAdmit {
				return 4
			}
		}
	}
	return 3
}

func captureArchiveDelta(id Identity, t *transactionState, records map[CommandID]record, version ...uint32) (ArchiveDeltaManifest, []byte, error) {
	// Индекс anchor не участвует в сериализации delta.
	active := *t
	active.projectedArchive = nil
	ledgerVersion := len(version) != 0 && version[0] >= 3
	atomic := len(version) != 0 && version[0] >= 4
	terminal := len(version) != 0 && version[0] == 5
	_, payload, err := captureOutcomeArchivePayload(id, &active, records, t.retirement, true, ledgerVersion, atomic, terminal)
	if err != nil {
		return ArchiveDeltaManifest{}, nil, err
	}
	delta := archiveDelta{Version: 2, Predecessor: t.archivePredecessor(), Payload: payload}
	if ledgerVersion {
		delta.Version, delta.Ledger = version[0], selectCheckpointLedger(t)
	}
	raw, err := json.Marshal(delta)
	if err != nil {
		return ArchiveDeltaManifest{}, nil, err
	}
	manifest, err := ValidateArchiveDelta(raw)
	return manifest, raw, err
}

const AcknowledgeArchiveDelta TransactionOperation = "archive-delta-ack"

// ArchiveDeltaAgreement фиксирует результат проверки delta и durable ACK.
// CandidateRoot готовит переход каталога. Authoritative lookup сохраняет v1,
// пока retirement и восстановление нового scope не подключены.
type ArchiveDeltaAgreement struct {
	Manifest      ArchiveDeltaManifest
	Copies        [3]Origin
	AgreedIndex   uint64
	CandidateRoot string
}

func (m *machine) acknowledgeArchiveDelta(id Identity, index uint64, q TransactionRequest) (TransactionOutcome, string, bool) {
	t, req := m.transactions, q.Lifecycle
	out := TransactionOutcome{}
	if req == nil || req.ArchiveDeltaVersion != 0 && req.ArchiveDeltaVersion != 3 && req.ArchiveDeltaVersion != 4 && req.ArchiveDeltaVersion != 5 || !t.canPrepareArchiveDelta() || !t.quiescent() || t.maintenance != nil || id.learner != 0 ||
		t.historyBytes >= developmentHistoryBudget-maintenanceReserve || !validOrigin(id, q.Origin) ||
		!t.eligible(q.Origin) || t.draining(q.Origin.Member) || req.Through != t.retirement.Index {
		return out, "archive_delta_prerequisites", false
	}
	if req.ID != t.archivePredecessor() {
		return out, "archive_delta_predecessor", false
	}
	manifest, _, err := captureArchiveDelta(id, t, m.records, req.ArchiveDeltaVersion)
	if err != nil || manifest.Digest != req.Checkpoint {
		return out, "archive_delta_coverage", false
	}
	prior := t.deltaAgreement
	if prior.AgreedIndex > t.archiveRetirementIndex {
		if prior.Manifest != manifest {
			return out, "archive_delta_conflict", false
		}
		return out, "", false
	}
	next := ArchiveDeltaAgreement{Manifest: manifest}
	copies := 0
	for i, member := range id.Voters {
		origin := t.readiness[member].Origin
		if origin == q.Origin || prior.Manifest == manifest && prior.Copies[i] == origin && validOrigin(id, origin) {
			next.Copies[i] = origin
			copies++
		}
	}
	if copies >= 2 {
		// Digest envelope уже связывает predecessor и точный новый payload.
		next.AgreedIndex, next.CandidateRoot = index, manifest.Digest
	}
	if prior == next {
		return out, "", false
	}
	t.deltaAgreement = next
	return out, "", true
}

const ActivateArchiveDelta TransactionOperation = "archive-delta-activate"

// ArchiveAnchorRef хранит immutable привязку v1 без рекурсивной publication.
type ArchiveAnchorRef struct {
	Manifest OutcomeArchiveManifest
	Root     string
}

func (m *machine) activateArchiveDelta(id Identity, index uint64, q TransactionRequest) (string, bool, error) {
	t, req := m.transactions, q.Lifecycle
	d := t.deltaAgreement
	if req == nil || !validName(req.ID) || t.lifecycleUsed(req.ID) || !t.canPrepareArchiveDelta() ||
		d.AgreedIndex == 0 || req.Checkpoint != d.CandidateRoot || req.Through != d.AgreedIndex ||
		d.Manifest.Segment.Epoch != id.Epoch || d.Manifest.Segment.RetirementIndex != t.retirement.Index ||
		!t.quiescent() || t.maintenance != nil || id.learner != 0 ||
		!validOrigin(id, q.Origin) || !t.eligible(q.Origin) || t.draining(q.Origin.Member) {
		return "archive_delta_activation", false, nil
	}
	cert := t.checkpoints[d.Manifest.Segment.Checkpoint]
	if cert.AvailableIndex == 0 || cert.RetiredIndex != 0 || cert.Manifest.Position != d.Manifest.Segment.Through ||
		!t.retentionSuffixIntactForReplay(cert.Manifest, m.replaying) ||
		len(req.Health) != 2 || req.Health[0].Origin.Member == req.Health[1].Origin.Member {
		return "archive_delta_availability", false, nil
	}
	for _, proof := range req.Health {
		if proof.ArchiveDigest != d.CandidateRoot {
			return "archive_delta_availability", false, nil
		}
		proof.ArchiveDigest = ""
		if !validOrigin(id, proof.Origin) || proof != t.readiness[proof.Origin.Member] ||
			!t.eligible(proof.Origin) || t.draining(proof.Origin.Member) {
			return "archive_delta_availability", false, nil
		}
	}
	for _, pin := range t.pins {
		if !pin.Certified || pin.TailStart <= cert.Manifest.Position {
			return "archive_retirement_pin", false, nil
		}
	}
	manifest, raw, err := captureArchiveDelta(id, t, m.records, d.Manifest.Version)
	if err != nil || manifest != d.Manifest {
		return "archive_retirement_coverage", false, nil
	}
	segment, err := decodeDeltaPayload(raw)
	if err != nil {
		return "", false, err
	}
	pub := deltaSnapshotPublication(d)
	a := t.archiveAnchor
	pub.Anchor = ArchiveAnchorRef{a.Publication.Manifest, a.Root}
	pub.Manifest.Transactions += t.activeArchive.Manifest.Transactions
	pub.Manifest.Commands += t.activeArchive.Manifest.Commands
	pub.Manifest.Size += t.activeArchive.Manifest.Size
	return m.applyArchiveRetirement(index, req.ID, pub, raw, segment)
}

func decodeDeltaPayload(data []byte) (outcomeArchive, error) {
	var envelope archiveDelta
	if err := json.Unmarshal(data, &envelope); err != nil {
		return outcomeArchive{}, err
	}
	if !envelope.validVersion() {
		return outcomeArchive{}, fmt.Errorf("несовместимая версия archive delta")
	}
	segment, _, err := decodeOutcomeArchivePayload(envelope.Payload, envelope.Version >= 3, envelope.Version >= 4, envelope.Version == 5)
	segment.ledger = envelope.Ledger
	return segment, err
}

// VisitArchiveDeltaChain обходит цепочку от вершины к anchor с одним
// сегментом на шаг. Строго убывающие границы исключают циклы.
func VisitArchiveDeltaChain(anchorRoot string, newest []byte, load func(string) ([]byte, error),
	visit func(ArchiveDeltaManifest, []byte) error) error {
	var previous ArchiveDeltaManifest
	for {
		meta, err := ValidateArchiveDelta(newest)
		if err != nil {
			return err
		}
		if previous.Version != 0 && (meta.Digest != previous.Predecessor ||
			meta.Segment.Cluster != previous.Segment.Cluster ||
			meta.Segment.RetirementIndex >= previous.Segment.RetirementIndex ||
			meta.Segment.Through >= previous.Segment.Through) {
			return fmt.Errorf("неверный immutable predecessor delta")
		}
		if visit != nil {
			if err := visit(meta, newest); err != nil {
				return err
			}
		}
		if meta.Predecessor == anchorRoot {
			return nil
		}
		if load == nil {
			return fmt.Errorf("нет predecessor delta %s", meta.Predecessor)
		}
		previous = meta
		newest, err = load(meta.Predecessor)
		if err != nil {
			return err
		}
	}
}
