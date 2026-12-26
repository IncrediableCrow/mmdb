package gcs

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/protocol"
	"mmdb/src/foundation"
)

const MaxSnapshotBytes = 8 << 20

type PersistentStorage interface {
	Storage
	PersistentCandidate() string
	Compact(context.Context, *pb.Snapshot) error
}

type snapshotRecord struct {
	Command Command
	Result  Result
	Summary *decisionSummary `json:",omitempty"`
}

type snapshotState struct {
	Version             uint32
	CompactMembership   *Membership `json:",omitempty"`
	Cluster             protocol.ClusterID
	Epoch               protocol.MembershipEpoch
	DevelopmentCapacity bool `json:",omitempty"`
	Index               uint64
	Term                uint64
	Records             []snapshotRecord
	Configuration       []membershipEntry          `json:",omitempty"`
	Genesis             []protocol.MemberID        `json:",omitempty"`
	Archive             *OutcomeArchivePublication `json:",omitempty"`
	Delta               *ArchiveDeltaAgreement     `json:",omitempty"`
	DeltaRetired        bool                       `json:",omitempty"`
	CatalogAnchorRoot   string                     `json:",omitempty"`
}

// В development profile учитываем фактическое кодирование snapshot records.
func retainedTransactionBytes(id Identity, command Command, result Result) int {
	if id.DevelopmentCapacity {
		data, err := json.Marshal(snapshotRecord{Command: command, Result: result})
		if err != nil {
			panic(err) // Поля snapshotRecord имеют только JSON-совместимые типы.
		}
		return len(data) + 1
	}
	return len(command.Value) + len(command.ID) + len(command.Envelope.Request) + 512
}

func snapshotFor(id Identity, index, term uint64, records map[CommandID]record) (*pb.Snapshot, error) {
	return snapshotForConfiguration(id, index, term, records, nil)
}

func snapshotForConfiguration(id Identity, index, term uint64, records map[CommandID]record, configuration []membershipEntry) (*pb.Snapshot, error) {
	state := snapshotState{Version: StateVersion, Cluster: id.Cluster, Epoch: id.Epoch, DevelopmentCapacity: id.DevelopmentCapacity, Index: index, Term: term}
	state.Records = snapshotRecords(records)
	for _, r := range state.Records {
		if r.Command.Type == transactionCommand {
			state.Version = 2
			break
		}
	}
	conf := fixedConf(id)
	if id.DynamicMembership {
		state.Version = 3
		for _, r := range state.Records {
			if r.Summary != nil {
				state.Version = 4
				break
			}
		}
		state.Genesis = id.Voters[:]
		state.Configuration = configuration
		membership, err := recoverConfiguration(id, state)
		if err != nil {
			return nil, err
		}
		conf = membership.conf()
	}
	body, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxSnapshotBytes-sha256.Size {
		return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.size", nil)
	}
	checksum := sha256.Sum256(body)
	return &pb.Snapshot{Data: append(checksum[:], body...), Metadata: &pb.SnapshotMetadata{
		Index: new(index), Term: new(term), ConfState: conf,
	}}, nil
}

func snapshotRecords(records map[CommandID]record) []snapshotRecord {
	var result []snapshotRecord
	if len(records) != 0 {
		result = make([]snapshotRecord, 0, len(records))
	}
	for _, r := range records {
		result = append(result, snapshotRecord{r.command, r.result, r.summary})
	}
	sortSnapshotCommands(result)
	return result
}

func fixedConf(id Identity) *pb.ConfState {
	return &pb.ConfState{Voters: []uint64{uint64(id.Voters[0]), uint64(id.Voters[1]), uint64(id.Voters[2])}}
}

func restore(id Identity, snap *pb.Snapshot) (*machine, error) {
	m := newMachine(id)
	index, term := snap.GetMetadata().GetIndex(), snap.GetMetadata().GetTerm()
	if index == 0 {
		return m, nil
	}
	c := snap.GetMetadata().GetConfState()
	if term == 0 || (!id.DynamicMembership && (!slices.Equal(c.GetVoters(), fixedConf(id).GetVoters()) ||
		len(c.GetVotersOutgoing()) != 0 || len(c.GetLearners()) != 0 || len(c.GetLearnersNext()) != 0 || c.GetAutoLeave())) {
		return nil, fmt.Errorf("несовместимый ConfState snapshot")
	}
	data := snap.GetData()
	if len(data) < sha256.Size || len(data) > MaxSnapshotBytes {
		return nil, fmt.Errorf("неверный размер snapshot")
	}
	sum := sha256.Sum256(data[sha256.Size:])
	if !bytes.Equal(sum[:], data[:sha256.Size]) {
		return nil, fmt.Errorf("неверный checksum snapshot")
	}
	var state snapshotState
	if err := json.Unmarshal(data[sha256.Size:], &state); err != nil {
		return nil, err
	}
	if state.Version == archiveSnapshotVersion || state.Version == deltaDependencySnapshotVersion {
		return nil, foundation.Wrap(foundation.IncompatibleVersion, "gcs.snapshot.archive_dependency", nil)
	}
	if state.Version >= 2 {
		canonical, err := json.Marshal(state)
		if err != nil || !bytes.Equal(canonical, data[sha256.Size:]) {
			return nil, fmt.Errorf("несовместимое кодирование snapshot транзакций")
		}
	}
	m, err := replaySnapshotState(m, state, snap.GetMetadata())
	if err == nil && m.transactions.activeArchive.Manifest.Version == 2 {
		return nil, fmt.Errorf("incremental retirement требует snapshot v6")
	}
	return m, err
}

// replaySnapshotState применяет семантические проверки к уже проверенной
// canonical оболочке. Внешний архив v5 не требует повторного JSON-кодирования.
func replaySnapshotState(m *machine, state snapshotState, metadata *pb.SnapshotMetadata) (*machine, error) {
	id := m.identity
	index, term, c := metadata.GetIndex(), metadata.GetTerm(), metadata.GetConfState()
	if index == 0 || term == 0 {
		return nil, fmt.Errorf("неверная позиция snapshot")
	}
	if state.CompactMembership != nil || state.Archive != nil || state.Delta != nil || state.DeltaRetired || state.CatalogAnchorRoot != "" || (id.DynamicMembership && (state.Version != 3 && state.Version != 4 || state.Version == 4 && !id.DevelopmentCapacity) || !id.DynamicMembership && (state.Version != StateVersion && state.Version != 2 ||
		len(state.Genesis) != 0 || len(state.Configuration) != 0)) || state.Cluster != id.Cluster || state.Epoch != id.Epoch ||
		state.DevelopmentCapacity != id.DevelopmentCapacity || state.Index != index || state.Term != term {
		return nil, fmt.Errorf("несовместимая identity snapshot")
	}
	previous := CommandID("")
	for _, r := range state.Records {
		entry := r.Result
		if err := validateSnapshotRecord(id, state, r, previous); err != nil {
			return nil, err
		}
		previous = r.Command.ID
		if !id.DynamicMembership {
			m.records[entry.ID] = record{command: r.Command, result: entry}
		}
	}
	// После проверки canonical порядка по CommandID срез принадлежит replay.
	ordered := state.Records
	slices.SortFunc(ordered, func(a, b snapshotRecord) int {
		return cmp.Compare(a.Result.Index, b.Result.Index)
	})
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].Result.Index == ordered[i].Result.Index {
			return nil, fmt.Errorf("повтор индекса команды snapshot")
		}
	}
	if id.DynamicMembership {
		if err := replayMembershipSnapshot(m, ordered, state, c); err != nil {
			return nil, err
		}
		m.applied = index
		return m, nil
	}
	for _, r := range ordered {
		if r.Command.Type != transactionCommand {
			continue
		}
		q, _ := decodeTransaction(r.Command.Value)
		out, code, changed := m.transactions.transition(m.identity, r.Result.Index, q)
		if !changed || code != "" || !reflect.DeepEqual(r.Result.Transaction, &out) || r.Result.Value != "" || r.Result.Rejection != "" {
			return nil, fmt.Errorf("несовместимое состояние транзакций snapshot")
		}
		m.transactions.historyBytes += retainedTransactionBytes(id, r.Command, r.Result)
	}

	m.applied = index
	return m, nil
}

func validateSnapshotRecord(id Identity, state snapshotState, r snapshotRecord, previous CommandID) error {
	entry := r.Result
	if !id.DynamicMembership {
		if err := validate(id, r.Command); err != nil {
			return err
		}
	}
	if r.Summary != nil && (state.Version != 4 || r.Command.Type != transactionCommand) || r.Command.ID <= previous || entry.ID != r.Command.ID || (r.Command.Type == RecordProbe && (entry.Value != r.Command.Value || entry.Transaction != nil || entry.Rejection != "")) ||
		r.Command.Type == readBarrier || (state.Version == StateVersion && r.Command.Type == transactionCommand) ||
		entry.Index == 0 || entry.Index > state.Index || entry.Term == 0 || entry.Term > state.Term {
		return fmt.Errorf("несовместимый результат snapshot")
	}
	return nil
}

// Повторяем команды вместе с ConfChange, иначе evidence было бы проверено
// по неверному составу или epoch.
func replayMembershipSnapshot(m *machine, ordered []snapshotRecord, state snapshotState, conf *pb.ConfState) error {
	i := 0
	next := func() (snapshotRecord, bool, error) {
		if i == len(ordered) {
			return snapshotRecord{}, false, nil
		}
		item := ordered[i]
		i++
		return item, true, nil
	}
	if err := replayMembershipRecords(m, state, conf, next); err != nil {
		return err
	}
	return validateDecisionSummaries(m, ordered, state.Version)
}

type snapshotRecordReader func() (snapshotRecord, bool, error)

func replayMembershipRecords(m *machine, state snapshotState, conf *pb.ConfState, next snapshotRecordReader) error {
	expected, err := recoverConfiguration(m.identity, state)
	if err != nil {
		return err
	}
	if err := conf.Equivalent(expected.conf()); err != nil {
		return err
	}
	m.membership = genesis(m.identity)
	m.replaying = true
	defer func() { m.replaying = false }()
	item, ok, err := next()
	for j := 0; err == nil && (ok || j < len(state.Configuration)); {
		if j < len(state.Configuration) && (!ok || state.Configuration[j].Index <= item.Result.Index) {
			change := state.Configuration[j]
			if change.Index <= m.applied {
				return fmt.Errorf("повтор индекса конфигурации %d", change.Index)
			}
			m.applied = change.Index - 1
			if _, err := m.apply(&pb.Entry{Index: &change.Index, Term: &change.Term,
				Type: pb.EntryConfChange.Enum(), Data: change.Data}); err != nil {
				return err
			}
			j++
			continue
		}
		index, term := item.Result.Index, item.Result.Term
		if index <= m.applied {
			return fmt.Errorf("повтор индекса команды %d", index)
		}
		body, err := encode(m.membership.identity(m.identity), item.Command)
		if err != nil {
			return err
		}
		m.applied = index - 1
		actual, err := m.applySnapshotEntry(&pb.Entry{Index: &index, Term: &term, Data: body}, item.Summary)
		if err != nil {
			return err
		}
		if actual == nil || actual.transient || !reflect.DeepEqual(actual.result, item.Result) {
			return fmt.Errorf("несовместимое состояние snapshot на позиции %d", index)
		}
		item, ok, err = next()
	}
	return err
}

func recoverConfiguration(id Identity, state snapshotState) (Membership, error) {
	m := genesis(id)
	if !slices.Equal(state.Genesis, id.Voters[:]) || len(state.Configuration) > MaxReplacementSteps {
		return m, fmt.Errorf("несовместимый genesis")
	}
	if state.Version == memberAllocationSnapshotVersion || state.Version >= releaseFreshnessSnapshotVersion && state.CompactMembership != nil {
		if state.CompactMembership == nil || !validCompactMembership(id, *state.CompactMembership, state.Index) {
			return m, fmt.Errorf("неверная compact membership boundary")
		}
		return *state.CompactMembership, nil
	}
	if state.CompactMembership != nil {
		return m, fmt.Errorf("legacy snapshot содержит compact membership")
	}
	seen := make(map[string]bool)
	var priorTerm uint64
	for _, entry := range state.Configuration {
		_, q, err := DecodeConfigurationEntry(id, &pb.Entry{Type: pb.EntryConfChange.Enum(), Data: entry.Data})
		if err != nil || entry.Index > state.Index || entry.Term == 0 || entry.Term < priorTerm || entry.Term > state.Term ||
			(q.Phase == RemoveVoter && seen[q.ID]) {
			return m, fmt.Errorf("неверная конфигурационная история")
		}
		m, err = m.next(q, entry.Index)
		if err != nil {
			return m, err
		}
		seen[q.ID], priorTerm = true, entry.Term
	}
	return m, nil
}

// ValidateSnapshot сверяет данные и метаданные с договорённостью GCS P3.
func ValidateSnapshot(id Identity, snap *pb.Snapshot) error {
	_, err := restore(id, snap)
	return err
}

func (s *Service) Compact(ctx context.Context) error {
	return s.compact(ctx, false)
}

// CompactState явно активирует локальную запись state snapshot.
func (s *Service) CompactState(ctx context.Context) error {
	return s.compact(ctx, true)
}

func (s *Service) compact(ctx context.Context, activateState bool) error {
	if !s.config.StorageTrial {
		return foundation.Wrap(foundation.UnsupportedCapability, "gcs.compact", nil)
	}
	job, err := call(s, ctx, false, func(l *loop) (*compactJob, error) {
		switch {
		case l.applied == 0:
			return nil, compactBlocked("no_applied")
		case l.installing:
			return nil, compactBlocked("installing")
		case l.inflight != 0:
			return nil, compactBlocked("append_inflight")
		case l.transactions.projectedArchive != nil && l.transactions.archiveRetirementIndex == 0:
			return nil, compactBlocked("archive_pending")
		}
		snapshot, err := l.storage.Snapshot()
		if err != nil {
			return nil, err
		}
		if l.applied <= snapshot.GetMetadata().GetIndex() {
			return nil, compactBlocked("no_progress")
		}
		term, err := l.storage.Term(l.applied)
		if err != nil {
			return nil, err
		}
		// Копия состоит из неизменяемых значений, сериализация вне event loop.
		records := make(map[CommandID]record, len(l.results))
		for id, r := range l.results {
			records[id] = r
		}
		if err := prepareSummaryFixture(l.transactions, records); err != nil {
			return nil, err
		}
		if s.config.DynamicMembership && !l.membership.has(s.config.Member) {
			return nil, unavailable()
		}
		delta := l.transactions.deltaAgreement
		if active := l.transactions.activeArchive; active.Manifest.Version == 2 {
			delta = ArchiveDeltaAgreement{Manifest: active.Delta, Copies: active.Copies,
				AgreedIndex: active.PublishedIndex, CandidateRoot: active.Manifest.Digest}
		}
		job := appendJob{compact: &compactJob{delta: delta, anchorRoot: l.transactions.archiveAnchor.Root, projection: l.transactions.projectedArchive, retiredArchive: l.transactions.activeArchive.Manifest, archive: l.transactions.archive, index: l.applied, term: term, records: records, configuration: slices.Clone(l.configHistory), done: make(chan error, 1)}}
		if activateState || isStateSnapshot(snapshot) || l.transactions.memberHighWater != 0 {
			if l.transactions.activeArchive.Manifest.Version != 2 || s.config.SnapshotArchive == nil {
				return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_archive_required", nil)
			}
			job.compact.stateFormat = stateSnapshotFormat(snapshot)
			job.compact.state = l.transactions.clone()
			job.compact.firstState = !isStateSnapshot(snapshot) && l.transactions.memberHighWater == 0
			job.compact.membership = l.membership
			return job.compact, nil
		}
		l.submitAppend(job)
		return job.compact, nil
	})
	if err != nil {
		return err
	}
	if job.state != nil {
		// Сериализация state и проверка legacy oracle не занимают worker записи.
		job.snapshot, err = prepareStateSnapshot(s.config.Identity, job, s.config.SnapshotArchive)
		if err != nil {
			return foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_boundary", err)
		}
		if !job.firstState {
			if err := ValidateSnapshotWithArchive(s.config.Identity, job.snapshot, s.config.SnapshotArchive); err != nil {
				return foundation.Wrap(foundation.UnsupportedCapability, "gcs.snapshot.state_validation", err)
			}
		}
		job.stateProof = &AppliedArchiveSnapshot{identity: s.config.Identity, snapshot: job.snapshot}
		_, err = call(s, ctx, false, func(l *loop) (struct{}, error) {
			current, err := l.storage.Snapshot()
			if err != nil {
				return struct{}{}, err
			}
			switch {
			case l.installing:
				return struct{}{}, compactBlocked("installing")
			case l.inflight >= appendLimit:
				return struct{}{}, compactBlocked("append_full")
			case current.GetMetadata().GetIndex() >= job.index:
				return struct{}{}, compactBlocked("stale_snapshot")
			}
			l.submitAppend(appendJob{compact: job})
			return struct{}{}, nil
		})
		if err != nil {
			return err
		}
	}
	select {
	case err := <-job.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return unavailable()
	}
}

func compactBlocked(reason string) error {
	return foundation.Wrap(foundation.TemporaryUnavailable, "gcs.compact."+reason, unavailable())
}
