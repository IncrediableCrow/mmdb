package gcs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/src/foundation"
)

// archiveSnapshotVersion описывает образ с одной внешней зависимостью.
// Он не публикуется компактацией до включения контракта зависимого apply.
const archiveSnapshotVersion = 5
const deltaDependencySnapshotVersion = 6

func decodeArchiveSnapshot(snap *pb.Snapshot, version uint32) (snapshotState, error) {
	var state snapshotState
	data := snap.GetData()
	if len(data) < sha256.Size || len(data) > MaxSnapshotBytes {
		return state, fmt.Errorf("неверный размер snapshot")
	}
	body := data[sha256.Size:]
	digest := sha256.Sum256(body)
	if !bytes.Equal(digest[:], data[:sha256.Size]) {
		return state, fmt.Errorf("неверный checksum snapshot")
	}
	if err := json.Unmarshal(body, &state); err != nil {
		return state, err
	}
	canonical, err := json.Marshal(state)
	if err != nil || !bytes.Equal(body, canonical) || state.Version != version {
		return state, fmt.Errorf("несовместимое кодирование archive snapshot")
	}
	return state, nil
}

func encodeArchiveSnapshot(state snapshotState, metadata *pb.SnapshotMetadata) (*pb.Snapshot, error) {
	body, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxSnapshotBytes-sha256.Size {
		return nil, foundation.Wrap(foundation.UnsupportedCapability, "gcs.archive.snapshot.size", nil)
	}
	digest := sha256.Sum256(body)
	return &pb.Snapshot{Data: append(digest[:], body...), Metadata: metadata}, nil
}

// projectArchiveSnapshot выносит только те команды, которые входят в уже
// согласованный immutable сегмент. Остальные команды, включая ACK, остаются.
func projectArchiveSnapshot(id Identity, original *pb.Snapshot, material []byte) (*pb.Snapshot, error) {
	state, err := decodeArchiveSnapshot(original, 4)
	if err != nil {
		return nil, err
	}
	m, err := restore(id, original)
	if err != nil {
		return nil, err
	}
	segment, manifest, err := decodeOutcomeArchive(material)
	if err != nil {
		return nil, err
	}
	publication := m.transactions.archive
	if publication.PublishedIndex == 0 || publication.Manifest != manifest {
		return nil, fmt.Errorf("snapshot не подтверждает публикацию archive")
	}
	active, archived := state.Records, slices.Clone(segment.Commands)
	sortSnapshotCommands(archived)
	state.Records = nil
	for _, r := range active {
		if len(archived) != 0 && archived[0].Command.ID == r.Command.ID {
			if !reflect.DeepEqual(archived[0], r) {
				return nil, fmt.Errorf("archive изменяет исходную команду snapshot")
			}
			archived = archived[1:]
			continue
		}
		state.Records = append(state.Records, r)
	}
	if len(archived) != 0 {
		return nil, fmt.Errorf("archive содержит команды вне исходного snapshot")
	}
	state.Archive, state.Version = &publication, archiveSnapshotVersion
	return encodeArchiveSnapshot(state, original.GetMetadata())
}

// compactArchiveProjection формирует v5 прямо из agreed active state.
// Storage заново семантически проверяет внешнюю зависимость перед публикацией.
func compactArchiveProjection(id Identity, job *compactJob) (*pb.Snapshot, error) {
	state := snapshotState{
		Version: archiveSnapshotVersion, Cluster: id.Cluster, Epoch: id.Epoch,
		DevelopmentCapacity: id.DevelopmentCapacity, Index: job.index, Term: job.term,
		Records: snapshotRecords(job.records), Configuration: job.configuration,
		Genesis: id.Voters[:], Archive: &job.archive,
	}
	membership, err := recoverConfiguration(id, state)
	if err != nil {
		return nil, err
	}
	return encodeArchiveSnapshot(state, &pb.SnapshotMetadata{
		Index: &state.Index, Term: &state.Term, ConfState: membership.conf(),
	})
}

func sortSnapshotCommands(records []snapshotRecord) {
	slices.SortFunc(records, func(a, b snapshotRecord) int {
		return strings.Compare(string(a.Command.ID), string(b.Command.ID))
	})
}

// validateArchiveSnapshot требует внешние bytes и сохраняет semantic replay v4.
// Временное состояние replay по-прежнему материализует historical records.
func validateArchiveSnapshot(id Identity, snapshot *pb.Snapshot, material []byte) (*machine, error) {
	state, err := decodeArchiveSnapshot(snapshot, archiveSnapshotVersion)
	if err != nil {
		return nil, err
	}
	return validateArchiveSnapshotState(id, snapshot, state, material)
}

func validateArchiveSnapshotState(id Identity, snapshot *pb.Snapshot, state snapshotState, material []byte) (*machine, error) {
	publication := state.Archive
	if state.Delta != nil || state.DeltaRetired || state.CatalogAnchorRoot != "" || !id.DynamicMembership || publication == nil || publication.Manifest.Cluster != id.Cluster ||
		publication.PublishedIndex <= publication.Manifest.RetirementIndex || publication.PublishedIndex > state.Index {
		return nil, fmt.Errorf("неверная зависимость archive snapshot")
	}
	if len(material) == 0 {
		return nil, foundation.Wrap(foundation.TemporaryUnavailable, "gcs.archive.snapshot.dependency", nil)
	}
	segment, manifest, err := decodeOutcomeArchive(material)
	if err != nil {
		return nil, err
	}
	if manifest != publication.Manifest {
		return nil, fmt.Errorf("archive material не соответствует snapshot")
	}
	for i := 1; i < len(state.Records); i++ {
		if state.Records[i-1].Command.ID >= state.Records[i].Command.ID {
			return nil, fmt.Errorf("active commands вне канонического порядка")
		}
	}
	state.Records = append(state.Records, segment.Commands...)
	sortSnapshotCommands(state.Records)
	state.Archive, state.Version = nil, 4
	m, err := replaySnapshotState(newMachine(id), state, snapshot.GetMetadata())
	if err != nil {
		return nil, err
	}
	if m.transactions.archive != *publication {
		return nil, fmt.Errorf("archive commitment расходится с agreed replay")
	}
	return m, nil
}

// SnapshotArchiveDependencies проверяет оболочку до запроса внешнего материала.
func SnapshotArchiveDependencies(id Identity, snap *pb.Snapshot) ([]OutcomeArchivePublication, error) {
	data := snap.GetData()
	if len(data) < sha256.Size || len(data) > MaxSnapshotBytes {
		return nil, fmt.Errorf("неверный размер snapshot")
	}
	var header struct{ Version uint32 }
	if err := json.Unmarshal(data[sha256.Size:], &header); err != nil {
		return nil, err
	}
	if isStateSnapshot(snap) {
		state, err := decodeStateSnapshot(snap)
		if err != nil {
			return nil, err
		}
		return archiveSnapshotDependencies(id, snap, state.snapshotState, deltaDependencySnapshotVersion)
	}
	if header.Version != archiveSnapshotVersion && header.Version != deltaDependencySnapshotVersion {
		return nil, nil
	}
	state, err := decodeArchiveSnapshot(snap, header.Version)
	if err != nil {
		return nil, err
	}
	return archiveSnapshotDependencies(id, snap, state, header.Version)
}

func archiveSnapshotDependencies(id Identity, snap *pb.Snapshot, state snapshotState, version uint32) ([]OutcomeArchivePublication, error) {
	p := state.Archive
	m := snap.GetMetadata()
	if !id.DynamicMembership || !id.DevelopmentCapacity || state.Cluster != id.Cluster || state.Epoch != id.Epoch ||
		state.Index != m.GetIndex() || state.Term != m.GetTerm() || state.Term == 0 || p == nil ||
		p.Manifest.Cluster != id.Cluster || p.Manifest.Version != 1 || p.Manifest.Epoch == 0 ||
		p.Manifest.Size <= 0 || p.Manifest.Size > MaxOutcomeArchiveBytes || !shaTextDigest(p.Manifest.Digest) ||
		p.PublishedIndex <= p.Manifest.RetirementIndex || p.PublishedIndex > state.Index {
		return nil, fmt.Errorf("неверная зависимость archive snapshot")
	}
	membership, err := recoverConfiguration(id, state)
	if err != nil {
		return nil, err
	}
	if err = m.GetConfState().Equivalent(membership.conf()); err != nil {
		return nil, err
	}
	dependencies := []OutcomeArchivePublication{*p}
	if version == deltaDependencySnapshotVersion {
		if state.Delta == nil {
			return nil, fmt.Errorf("snapshot v6 без delta dependency")
		}
		d := *state.Delta
		mf := d.Manifest
		if d.AgreedIndex <= mf.Segment.RetirementIndex || d.AgreedIndex > state.Index ||
			(mf.Version != 2 && mf.Version != 3 && mf.Version != 4 && mf.Version != 5) || mf.Segment.Cluster != id.Cluster ||
			mf.Segment.RetirementIndex <= p.Manifest.RetirementIndex || mf.Segment.Through <= p.Manifest.Through ||
			mf.Size <= 0 || mf.Size > MaxOutcomeArchiveBytes || !shaTextDigest(mf.Digest) ||
			!shaTextDigest(mf.Predecessor) || d.CandidateRoot != mf.Digest {
			return nil, fmt.Errorf("неверная delta dependency snapshot v6")
		}
		dependencies = append(dependencies, deltaSnapshotPublication(d))
	} else if state.Delta != nil || state.DeltaRetired || state.CatalogAnchorRoot != "" {
		return nil, fmt.Errorf("snapshot v5 содержит delta dependency")
	}
	return dependencies, nil
}

func deltaSnapshotPublication(agreement ArchiveDeltaAgreement) OutcomeArchivePublication {
	manifest := agreement.Manifest.Segment
	manifest.Version, manifest.Size, manifest.Digest = 2, agreement.Manifest.Size, agreement.Manifest.Digest
	return OutcomeArchivePublication{
		Manifest: manifest, Copies: agreement.Copies, PublishedIndex: agreement.AgreedIndex,
		Delta: agreement.Manifest,
	}
}

func bindSnapshotDelta(snapshot *pb.Snapshot, agreement ArchiveDeltaAgreement, retired bool, anchorRoot string) (*pb.Snapshot, error) {
	state, err := decodeArchiveSnapshot(snapshot, archiveSnapshotVersion)
	if err != nil {
		return nil, err
	}
	state.Version, state.Delta, state.DeltaRetired = deltaDependencySnapshotVersion, &agreement, retired
	state.CatalogAnchorRoot = anchorRoot
	return encodeArchiveSnapshot(state, snapshot.GetMetadata())
}

type SnapshotArchiveLoader func(OutcomeArchivePublication) ([]byte, error)

func restoreWithArchive(id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader) (*machine, error) {
	return restoreArchive(id, snap, load, false)
}

func restoreRuntimeWithArchive(id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader, install ActiveArchiveInstaller, observe func(string)) (*machine, error) {
	m, err := restoreArchiveReplay(id, snap, load, true, true, observe)
	if err != nil {
		return nil, err
	}
	m.installActiveArchive = install
	if m.transactions.archiveRetirementIndex != 0 {
		if install == nil {
			return nil, fmt.Errorf("не настроено восстановление обязательного archive index")
		}
		index, err := install(m.transactions.activeArchive, m.replayedArchive)
		if err != nil {
			return nil, err
		}
		m.transactions.projectedArchive = index
		m.replayedArchive, m.removedArchiveCommands = nil, nil
	}
	return m, nil
}

func restoreArchive(id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader, runtime bool) (*machine, error) {
	return restoreArchiveReplay(id, snap, load, runtime, true, nil)
}

// Модель со срезом сохраняется как дифференциальный oracle.
func restoreArchiveReplay(id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader, runtime, diskReplay bool, observe func(string)) (*machine, error) {
	if isStateSnapshot(snap) {
		state, err := decodeStateSnapshot(snap)
		if err != nil {
			return nil, err
		}
		return restoreStateSnapshot(id, snap, state, load)
	}
	if load == nil || snap.GetMetadata().GetIndex() == 0 {
		return restore(id, snap)
	}
	dependencies, err := SnapshotArchiveDependencies(id, snap)
	if err != nil {
		return nil, err
	}
	if len(dependencies) == 0 {
		return restore(id, snap)
	}
	dependency := dependencies[0]
	material, err := load(dependency)
	if err != nil {
		return nil, err
	}
	var replayState *snapshotState
	var replay *snapshotReplayStore
	var agreement *ArchiveDeltaAgreement
	var retired bool
	var anchorRoot string
	if len(dependencies) == 2 {
		raw, err := load(dependencies[1])
		if err != nil {
			return nil, err
		}
		manifest, err := ValidateArchiveDelta(raw)
		if err != nil || manifest != dependencies[1].Delta {
			return nil, fmt.Errorf("delta material не соответствует snapshot v6")
		}
		state, err := decodeArchiveSnapshot(snap, deltaDependencySnapshotVersion)
		if err != nil {
			return nil, err
		}
		agreement, retired, anchorRoot = state.Delta, state.DeltaRetired, state.CatalogAnchorRoot
		if anchorRoot == "" {
			// Первые v6 связывали единственную delta прямо с anchor.
			anchorRoot = agreement.Manifest.Predecessor
		}
		if !shaTextDigest(anchorRoot) {
			return nil, fmt.Errorf("неверный catalog anchor root")
		}
		if retired {
			for i := 1; i < len(state.Records); i++ {
				if state.Records[i-1].Command.ID >= state.Records[i].Command.ID {
					return nil, fmt.Errorf("active snapshot v6 вне canonical порядка")
				}
			}
			if diskReplay {
				replay, err = openSnapshotReplayStore(observe)
				if err != nil {
					return nil, err
				}
				defer replay.close()
				replay.observe("semantic-replay.begin")
				state.Version = 4
				if err := replay.add(id, state, state.Records); err != nil {
					return nil, err
				}
			}
			err := VisitArchiveDeltaChain(anchorRoot, raw, func(digest string) ([]byte, error) {
				dependency := dependencies[1]
				dependency.Manifest.Digest, dependency.Manifest.Size = digest, 0
				dependency.Delta = ArchiveDeltaManifest{}
				return load(dependency)
			}, func(_ ArchiveDeltaManifest, data []byte) error {
				segment, err := decodeDeltaPayload(data)
				if err != nil {
					return err
				}
				if replay != nil {
					return replay.add(id, state, segment.Commands)
				}
				state.Records = append(state.Records, segment.Commands...)
				return nil
			})
			if err != nil {
				return nil, err
			}
			if replay == nil {
				sortSnapshotCommands(state.Records)
			}
		}
		state.Version, state.Delta, state.DeltaRetired, state.CatalogAnchorRoot = archiveSnapshotVersion, nil, false, ""
		replayState = &state
	}
	var m *machine
	if replay != nil {
		m, err = validateDiskArchiveSnapshot(id, snap, *replayState, dependency, material, replay)
	} else if replayState == nil {
		m, err = validateArchiveSnapshot(id, snap, material)
	} else {
		m, err = validateArchiveSnapshotState(id, snap, *replayState, material)
	}
	if err != nil {
		return nil, err
	}
	if agreement != nil {
		t := m.transactions
		if t.archiveAnchor.Root != anchorRoot || retired != (t.activeArchive.Manifest.Version == 2) ||
			retired && (t.activeArchive.Delta != agreement.Manifest || t.activeArchive.PublishedIndex != agreement.AgreedIndex ||
				t.activeArchive.Copies != agreement.Copies || t.activeArchive.Manifest.Digest != agreement.CandidateRoot) ||
			!retired && t.deltaAgreement != *agreement {
			return nil, fmt.Errorf("delta snapshot расходится с agreed replay")
		}
	}
	if agreement == nil && m.transactions.activeArchive.Manifest.Version == 2 {
		return nil, fmt.Errorf("incremental retirement требует snapshot v6")
	}
	if replay != nil {
		// Временная база никогда не участвует в READY или live lookup.
		replay.observe("semantic-replay.complete")
		m.semanticReplay, m.transactions.projectedArchive = nil, nil
	}
	if runtime && m.transactions.archiveRetirementIndex == 0 {
		if err := projectValidatedArchiveFixture(m, dependency, material); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func ValidateSnapshotWithArchive(id Identity, snap *pb.Snapshot, load SnapshotArchiveLoader) error {
	_, err := restoreWithArchive(id, snap, load)
	return err
}

// AppliedArchiveSnapshot связывает точные bytes локальной compaction с
// уже применённой RSM. Доказательство живёт только до публикации этого образа.
type AppliedArchiveSnapshot struct {
	identity Identity
	snapshot *pb.Snapshot
}

func (a *AppliedArchiveSnapshot) Matches(id Identity, snap *pb.Snapshot) bool {
	return a != nil && a.identity == id && proto.Equal(a.snapshot, snap)
}

type appliedArchiveCompactor interface {
	CompactAppliedArchive(context.Context, *pb.Snapshot, *AppliedArchiveSnapshot) error
}

func certifyAppliedArchiveCompaction(id Identity, snap *pb.Snapshot, job *compactJob, anchor []byte, load SnapshotArchiveLoader) (*AppliedArchiveSnapshot, error) {
	deps, err := SnapshotArchiveDependencies(id, snap)
	if err != nil {
		return nil, err
	}
	if len(deps) != 2 || !job.projection.MatchesManifest(job.retiredArchive) ||
		deps[1].Manifest.Digest != job.retiredArchive.Digest || deps[0] != job.archive {
		return nil, fmt.Errorf("compaction не соответствует применённому архиву")
	}
	anchorManifest, err := ValidateOutcomeArchive(anchor)
	if err != nil || anchorManifest != deps[0].Manifest {
		return nil, fmt.Errorf("неверный anchor compaction")
	}
	raw, err := load(deps[1])
	if err != nil {
		return nil, err
	}
	manifest, err := ValidateArchiveDelta(raw)
	if err != nil || manifest != deps[1].Delta {
		return nil, fmt.Errorf("неверная вершина архива compaction")
	}
	// Согласованное покрытие уже проверено при apply. Отдельно проверяем
	// текущую доступность immutable цепочки перед записью snapshot.
	err = VisitArchiveDeltaChain(job.anchorRoot, raw, func(digest string) ([]byte, error) {
		dep := deps[1]
		dep.Manifest.Digest, dep.Manifest.Size = digest, 0
		dep.Delta = ArchiveDeltaManifest{}
		return load(dep)
	}, nil)
	if err != nil {
		return nil, err
	}
	return &AppliedArchiveSnapshot{identity: id, snapshot: proto.CloneOf(snap)}, nil
}
