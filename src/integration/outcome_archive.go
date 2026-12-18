package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/postgres/recovery"
)

// persistOutcomeArchive сохраняет immutable segment. При повторе то же имя
// сверяется с существующими bytes, после чего снова фиксируется каталог.
func persistOutcomeArchive(dir string, manifest gcs.OutcomeArchiveManifest, data []byte) error {
	return publishOutcomeArchive(dir, manifest, data, false)
}

func publishOutcomeArchive(dir string, manifest gcs.OutcomeArchiveManifest, data []byte, repair bool) error {
	return publishOutcomeArchiveObserved(dir, manifest, data, repair, nil)
}

func publishOutcomeArchiveObserved(dir string, manifest gcs.OutcomeArchiveManifest, data []byte, repair bool, observe func(string)) error {
	valid, err := gcs.ValidateOutcomeArchive(data)
	if err != nil || manifest != valid {
		return fmt.Errorf("неверный outcome archive manifest: %v", err)
	}
	return persistImmutableArchiveFile(dir, manifest.Digest+".v1", data, repair, observe)
}

func persistImmutableArchiveFile(dir, name string, data []byte, repair bool, observe func(string)) error {
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := syncFallbackDir(filepath.Dir(dir)); err != nil {
		return err
	}
	prefix := ".candidate-"
	if repair {
		prefix = ".snapshot-candidate-"
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), prefix) {
				if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
					return err
				}
			}
		}
	}
	candidate, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return err
	}
	defer os.Remove(candidate.Name())
	_, err = candidate.Write(data)
	if err == nil && observe != nil {
		observe("before-sync")
	}
	if err = errors.Join(err, candidate.Sync(), candidate.Close()); err != nil {
		return err
	}
	path := filepath.Join(dir, name)
	if repair {
		// Только проверенные bytes того же digest могут заменить повреждённый файл.
		if err := os.Rename(candidate.Name(), path); err != nil {
			return err
		}
		return syncFallbackDir(dir)
	}
	if err := os.Link(candidate.Name(), path); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, gcs.MaxOutcomeArchiveBytes+1))
	if err = errors.Join(readErr, f.Close()); err != nil {
		return err
	}
	if !bytes.Equal(raw, data) {
		return errors.New("повреждён immutable outcome archive segment")
	}
	if err = os.Remove(candidate.Name()); err != nil {
		return err
	}
	return syncFallbackDir(dir)
}

type outcomeArchiveStatus struct {
	Manifest    gcs.OutcomeArchiveManifest
	Publication gcs.OutcomeArchivePublication
}

func (r *cluster) stageOutcomeArchive(ctx context.Context, m *memberRuntime) (outcomeArchiveStatus, error) {
	var result outcomeArchiveStatus
	node := r.leader()
	if !r.c.Dynamic || r.c.Node == nil || node == nil || m.probe == nil || m.last.Phase != recovery.Ready {
		return result, errors.New("archive требует независимого dynamic READY участника и quorum")
	}
	manifest, data, err := node.PrepareOutcomeArchive(ctx)
	if err != nil {
		return result, err
	}
	o := m.probe.Origin
	if o.Epoch != manifest.Epoch {
		return result, errors.New("archive epoch устарела")
	}
	result.Manifest = manifest
	if err = publishOutcomeArchiveObserved(r.c.memberPath(m.spec, "outcome-archive"), manifest, data, false, func(phase string) {
		r.archiveProcessCut(m, "archive.copy-"+phase)
	}); err != nil {
		return result, err
	}
	r.archiveProcessCut(m, "archive.copy-durable")
	operation := gcs.CommandID(fmt.Sprintf("outcome-archive-%d-%d-%s", manifest.Epoch, o.Member, manifest.Digest))
	_, err = node.Transact(ctx, operation, gcs.TransactionRequest{Operation: gcs.AcknowledgeOutcomeArchive, Origin: o,
		Lifecycle: &gcs.LifecycleRequest{ID: gcs.ArchiveServiceHistory, Checkpoint: manifest.Digest, Through: manifest.RetirementIndex}})
	if err != nil {
		return result, err
	}
	r.archiveProcessCut(m, "archive.ack-applied")
	status, err := node.InspectRetention(ctx)
	result.Publication = status.Archive
	return result, err
}

func readOutcomeArchive(dir string, manifest gcs.OutcomeArchiveManifest) ([]byte, error) {
	// Путь формируется только из digest авторитетного manifest.
	f, err := os.Open(filepath.Join(dir, manifest.Digest+".v1"))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, gcs.MaxOutcomeArchiveBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	got, err := gcs.ValidateOutcomeArchive(raw)
	if err != nil || got != manifest {
		return nil, errors.New("archive segment не соответствует manifest")
	}
	return raw, nil
}

func (p *peerNetwork) serveOutcomeArchive(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.authenticate(r); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	select {
	case p.transfers <- struct{}{}:
		defer func() { <-p.transfers }()
	default:
		http.Error(w, "исчерпан лимит передач", http.StatusServiceUnavailable)
		return
	}
	var digest string
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 96)).Decode(&digest); err != nil {
		http.Error(w, "нужен digest archive", http.StatusBadRequest)
		return
	}
	node := p.self.node.Load()
	if node == nil {
		http.Error(w, "GCS недоступен", http.StatusServiceUnavailable)
		return
	}
	var pub gcs.OutcomeArchivePublication
	var raw []byte
	var err error
	reconstruct := r.URL.Path == "/v1/outcome-archive-reconstruct"
	if reconstruct && archiveReplayUnavailableFixture() {
		http.Error(w, "источник replay недоступен", http.StatusServiceUnavailable)
		return
	}
	if reconstruct {
		pub, raw, err = node.ReconstructArchivePublication(r.Context(), digest)
	} else {
		pub, err = node.InspectArchivePublication(r.Context(), digest)
	}
	if err != nil || pub.PublishedIndex == 0 || pub.Manifest.Digest != digest {
		http.Error(w, "archive publication не подтверждена", http.StatusConflict)
		return
	}
	if !slices.ContainsFunc(pub.Copies[:], func(origin gcs.Origin) bool { return origin.Member == p.self.spec.ID }) {
		retention, err := node.InspectRetention(r.Context())
		if err != nil || (retention.ActiveArchiveDigest != digest && retention.ArchiveAnchor.Publication.Manifest.Digest != digest) {
			http.Error(w, "архив не входит в применённую проекцию донора", http.StatusConflict)
			return
		}
	}
	if reconstruct && len(raw) != pub.Manifest.Size {
		http.Error(w, "archive publication не подтверждена", http.StatusConflict)
		return
	}
	if !reconstruct {
		raw, err = readOutcomeArchive(p.r.c.memberPath(p.self.spec, "outcome-archive"), pub.Manifest)
	}
	if err != nil || len(raw) != pub.Manifest.Size {
		http.Error(w, "archive segment недоступен", http.StatusServiceUnavailable)
		return
	}
	if err := p.waitArchiveTransferFixture(r.Context(), digest); err != nil {
		http.Error(w, "передача прервана", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	_, _ = w.Write(raw)
}

func (r *cluster) fetchOutcomeArchive(ctx context.Context, m *memberRuntime) (gcs.OutcomeArchiveManifest, error) {
	var zero gcs.OutcomeArchiveManifest
	node := r.leader()
	if node == nil || r.peer == nil {
		return zero, errors.New("archive transfer требует quorum и независимого runtime")
	}
	pub, err := node.InspectOutcomeArchive(ctx)
	if err != nil {
		return zero, err
	}
	if pub.PublishedIndex == 0 {
		return zero, errors.New("archive ещё не опубликован")
	}
	dir := r.c.memberPath(m.spec, "outcome-archive")
	if _, err := readOutcomeArchive(dir, pub.Manifest); err == nil {
		return pub.Manifest, nil
	}
	request, err := json.Marshal(pub.Manifest.Digest)
	if err != nil {
		return zero, err
	}
	for _, copy := range pub.Copies {
		link := r.peer.link(copy.Member)
		if link == nil || copy.Member == m.spec.ID {
			continue
		}
		res, err := r.peer.request(ctx, link, "/v1/outcome-archive", request)
		if err != nil {
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(res.Body, gcs.MaxOutcomeArchiveBytes+1))
		err = errors.Join(readErr, res.Body.Close())
		if err != nil || res.StatusCode != http.StatusOK || int64(len(raw)) != res.ContentLength {
			continue
		}
		current, err := node.InspectOutcomeArchive(ctx)
		if err != nil {
			return zero, err
		}
		if current.Manifest != pub.Manifest || current.PublishedIndex != pub.PublishedIndex {
			return zero, errors.New("archive publication изменилась во время передачи")
		}
		if err := persistOutcomeArchive(dir, pub.Manifest, raw); err != nil {
			return zero, err
		}
		return pub.Manifest, nil
	}
	return zero, errors.New("нет доступной подтверждённой archive copy")
}

// Индекс производный. После restart он строится заново из проверенных bytes.
// Локальное наличие файла не влияет на применение согласованных команд.
type localOutcomeArchiveIndex struct {
	mu       sync.Mutex
	dir      string
	manifest gcs.OutcomeArchiveManifest
	index    *gcs.OutcomeArchiveIndex
}

func (c *localOutcomeArchiveIndex) load(ctx context.Context, manifest gcs.OutcomeArchiveManifest) (*gcs.OutcomeArchiveIndex, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.index.Usable() && c.manifest == manifest {
		return c.index, nil
	}
	data, err := readOutcomeArchive(c.dir, manifest)
	if err != nil {
		return nil, err
	}
	index, err := gcs.BuildOutcomeArchiveDisk(c.dir, data, manifest)
	if err != nil {
		return nil, err
	}
	c.manifest, c.index = manifest, index
	return index, nil
}

// acquireSnapshotArchive использует descriptor снимка только для подготовки
// материала. Согласованность публикации проверяет последующий semantic replay.
func (p *peerNetwork) acquireSnapshotArchive(ctx context.Context, pub gcs.OutcomeArchivePublication) error {
	dir := p.r.c.memberPath(p.self.spec, "outcome-archive")
	if _, err := readSnapshotArchiveMaterial(dir, pub); err == nil {
		return nil
	}
	select {
	case p.archiveAcquisition <- struct{}{}:
		defer func() { <-p.archiveAcquisition }()
	default:
		return errors.New("подготовка archive dependency уже выполняется")
	}
	if _, err := readSnapshotArchiveMaterial(dir, pub); err == nil {
		return nil
	}
	p.r.archiveProcessCut(p.self, "snapshot.descriptor")
	request, err := json.Marshal(pub.Manifest.Digest)
	if err != nil {
		return err
	}
	donors := make([]protocol.MemberID, 0, len(p.peerIDs()))
	for _, copy := range pub.Copies {
		if copy.Member != 0 && p.link(copy.Member) != nil {
			donors = append(donors, copy.Member)
		}
	}
	var alternatives []protocol.MemberID
	for _, member := range p.peerIDs() {
		if !slices.Contains(donors, member) {
			alternatives = append(alternatives, member)
		}
	}
	slices.Sort(alternatives)
	donors = append(donors, alternatives...)
	routes := []string{"/v1/outcome-archive", "/v1/outcome-archive-reconstruct", "/v1/outcome-archive-derive"}
	if pub.Manifest.Version == 2 {
		routes = []string{"/v2/outcome-archive-delta"}
	}
	for _, route := range routes {
		body := request
		if route == "/v1/outcome-archive-derive" {
			body, err = json.Marshal(pub.Manifest)
			if err != nil {
				return err
			}
		}
		for _, donor := range donors {
			link := p.link(donor)
			if link == nil {
				continue
			}
			start := time.Now()
			res, err := p.request(ctx, link, route, body)
			if err != nil {
				continue
			}
			limit := pub.Manifest.Size
			if limit == 0 {
				limit = gcs.MaxOutcomeArchiveBytes
			}
			raw, readErr := p.readSnapshotArchiveBody(res.Body, int64(limit)+1)
			err = errors.Join(readErr, res.Body.Close())
			if err != nil || res.StatusCode != http.StatusOK || len(raw) == 0 ||
				pub.Manifest.Size != 0 && len(raw) != pub.Manifest.Size {
				continue
			}
			p.r.archiveProcessCut(p.self, "snapshot.bytes-before-validation")
			if err := publishSnapshotArchiveMaterial(dir, pub, raw, func(phase string) {
				p.r.archiveProcessCut(p.self, "snapshot."+phase)
			}); err != nil {
				continue
			}
			p.r.log.Info("archive_dependency_staged", "digest", pub.Manifest.Digest, "donor", donor,
				"bytes", len(raw), "route", route, "elapsed", time.Since(start))
			return p.waitStagedArchiveFixture(ctx, pub.Manifest.Digest)
		}
	}
	return foundation.Wrap(foundation.TemporaryUnavailable, "archive.snapshot.acquire", nil)
}

func (r *cluster) retireActiveArchive(ctx context.Context, m *memberRuntime) (gcs.RetentionAssessment, error) {
	var zero gcs.RetentionAssessment
	node := r.leader()
	if !r.c.Dynamic || r.c.Node == nil || node == nil || m.probe == nil || m.last.Phase != recovery.Ready {
		return zero, errors.New("retirement требует согласованного READY")
	}
	status, err := node.InspectRetention(ctx)
	if err != nil {
		return zero, err
	}
	d := status.DeltaAgreement
	if d.AgreedIndex != 0 {
		if status.ActiveArchiveDigest == d.CandidateRoot {
			return status, nil
		}
		var pending []chan gcs.Readiness
		for _, holder := range d.Copies {
			if holder.Member == 0 {
				continue
			}
			done := make(chan gcs.Readiness, 1)
			pending = append(pending, done)
			go func() {
				start := time.Now()
				proof, err := r.peer.deltaHealthFrom(ctx, holder.Member)
				if err != nil || proof.Origin != holder || proof.ArchiveDigest != d.CandidateRoot {
					proof = gcs.Readiness{}
				}
				r.log.Info("archive_delta_holder_check", "holder", holder.Member, "elapsed", time.Since(start), "valid", proof.Origin.Member != 0)
				done <- proof
			}()
		}
		var health []gcs.Readiness
		for _, done := range pending {
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case proof := <-done:
				if proof.Origin.Member != 0 {
					health = append(health, proof)
				}
			}
		}
		if len(health) != 2 {
			return zero, errors.New("нужны два актуальных подтверждения полного delta coverage")
		}
		operation := "activate-" + d.CandidateRoot
		_, err = node.Transact(ctx, gcs.CommandID(operation), gcs.TransactionRequest{
			Operation: gcs.ActivateArchiveDelta, Origin: m.probe.Origin,
			Lifecycle: &gcs.LifecycleRequest{ID: operation, Checkpoint: d.CandidateRoot, Through: d.AgreedIndex, Health: health},
		})
		if err != nil {
			return zero, err
		}
		return node.InspectRetention(ctx)
	}
	pub, err := node.InspectOutcomeArchive(ctx)
	if err != nil {
		return zero, err
	}
	if pub.PublishedIndex == 0 {
		return zero, errors.New("archive ещё не опубликован")
	}
	operation := fmt.Sprintf("active-%s", pub.Manifest.Digest)
	_, err = node.Transact(ctx, gcs.CommandID(operation), gcs.TransactionRequest{
		Operation: gcs.RetireActiveArchive, Origin: m.probe.Origin,
		Lifecycle: &gcs.LifecycleRequest{ID: operation, Checkpoint: pub.Manifest.Digest, Through: pub.PublishedIndex},
	})
	if err != nil {
		return zero, err
	}
	return node.InspectRetention(ctx)
}

func (p *peerNetwork) deltaHealthFrom(ctx context.Context, id protocol.MemberID) (gcs.Readiness, error) {
	if id == p.self.spec.ID {
		return p.deltaHealth(ctx)
	}
	peer := p.link(id)
	if peer == nil {
		return gcs.Readiness{}, errors.New("маршрут holder отсутствует")
	}
	reply, err := p.request(ctx, peer, "/v2/archive-delta-health", nil)
	if err != nil {
		return gcs.Readiness{}, err
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return gcs.Readiness{}, errors.New("holder не подтвердил delta coverage")
	}
	var proof gcs.Readiness
	err = json.NewDecoder(io.LimitReader(reply.Body, 2048)).Decode(&proof)
	return proof, err
}

// serveDerivedArchive работает по текущей публикации и не требует replay
// исторической команды публикации Archive-1.
func (p *peerNetwork) serveDerivedArchive(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.authenticate(r); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	if archiveDeriveUnavailableFixture() {
		http.Error(w, "кумулятивный источник недоступен", http.StatusServiceUnavailable)
		return
	}
	select {
	case p.transfers <- struct{}{}:
		defer func() { <-p.transfers }()
	default:
		http.Error(w, "исчерпан лимит передач", http.StatusServiceUnavailable)
		return
	}
	var expected gcs.OutcomeArchiveManifest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048)).Decode(&expected); err != nil {
		http.Error(w, "нужен manifest archive", http.StatusBadRequest)
		return
	}
	node := p.self.node.Load()
	if node == nil {
		http.Error(w, "GCS недоступен", http.StatusServiceUnavailable)
		return
	}
	pub, err := node.InspectOutcomeArchive(r.Context())
	if err != nil || pub.PublishedIndex == 0 {
		http.Error(w, "archive publication не подтверждена", http.StatusServiceUnavailable)
		return
	}
	raw, err := readOutcomeArchive(p.r.c.memberPath(p.self.spec, "outcome-archive"), pub.Manifest)
	if err == nil {
		raw, err = gcs.DeriveHistoricalArchive(raw, pub.Manifest, expected)
	}
	if err != nil {
		http.Error(w, "точная archive dependency недоступна", http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	_, _ = w.Write(raw)
}

func (r *cluster) recordArchiveAnchor(ctx context.Context, m *memberRuntime) (gcs.ArchiveAnchor, error) {
	var zero gcs.ArchiveAnchor
	node := r.leader()
	if r.peer == nil || node == nil {
		return zero, errors.New("archive anchor требует dynamic membership и quorum")
	}
	state, err := node.InspectRetention(ctx)
	if err != nil {
		return zero, err
	}
	if state.ArchiveAnchor.Index != 0 {
		return state.ArchiveAnchor, nil
	}
	pub := state.Archive
	if pub.PublishedIndex == 0 || state.ActiveArchiveDigest != pub.Manifest.Digest {
		return zero, errors.New("нужна согласованная и применённая archive publication v1")
	}
	local := m.node.Load()
	if local == nil {
		return zero, errors.New("локальный GCS недоступен")
	}
	membership, err := local.CurrentMembership(ctx)
	if err != nil {
		return zero, err
	}
	var health []gcs.Readiness
	for _, target := range membership.Voters {
		if target == 0 || target == m.spec.ID {
			continue
		}
		health, err = r.peer.survivorHealth(ctx, target)
		if err == nil && len(health) == 2 {
			break
		}
	}
	if err != nil || len(health) != 2 {
		return zero, errors.New("две копии anchor не подтверждены")
	}
	var origin gcs.Origin
	for _, proof := range health {
		if proof.Origin.Member == m.spec.ID {
			origin = proof.Origin
		}
	}
	_, err = node.Transact(ctx, gcs.CommandID(fmt.Sprintf("archive-anchor-%d-%s", m.spec.ID, rand.Text())),
		gcs.TransactionRequest{Operation: gcs.RecordArchiveAnchor, Origin: origin,
			Lifecycle: &gcs.LifecycleRequest{ID: "archive-anchor", Checkpoint: pub.Manifest.Digest, Through: pub.PublishedIndex, Health: health}})
	if err != nil {
		return zero, err
	}
	state, err = node.InspectRetention(ctx)
	return state.ArchiveAnchor, err
}

func (r *cluster) stageArchiveDelta(ctx context.Context, m *memberRuntime) (gcs.ArchiveDeltaManifest, error) {
	var zero gcs.ArchiveDeltaManifest
	node := r.leader()
	if r.peer == nil || node == nil || m.last.Phase != recovery.Ready {
		return zero, errors.New("archive delta требует dynamic READY и quorum")
	}
	return r.stageArchiveDeltaOn(ctx, m, node)
}

func (r *cluster) stageArchiveDeltaOn(ctx context.Context, m *memberRuntime, node *gcs.Service) (gcs.ArchiveDeltaManifest, error) {
	var zero gcs.ArchiveDeltaManifest
	manifest, anchor, raw, err := node.PrepareArchiveDelta(ctx)
	if err != nil {
		return zero, err
	}
	dir := r.c.memberPath(m.spec, "outcome-archive")
	if _, err := readOutcomeArchive(dir, anchor.Publication.Manifest); err != nil {
		return zero, err
	}
	if err := persistImmutableArchiveFile(dir, manifest.Digest+".v2-stage", raw, false, nil); err != nil {
		return zero, err
	}
	r.archiveProcessCut(m, "archive.delta-durable")
	return manifest, nil
}

func (r *cluster) acknowledgeArchiveDelta(ctx context.Context, m *memberRuntime) (gcs.ArchiveDeltaAgreement, error) {
	var zero gcs.ArchiveDeltaAgreement
	node := r.leader()
	if node == nil || m.probe == nil {
		return zero, errors.New("archive delta ACK требует текущую регистрацию и quorum")
	}
	if r.peer == nil || m.last.Phase != recovery.Ready {
		return zero, errors.New("archive delta требует dynamic READY")
	}
	manifest, err := r.prepareArchiveDeltaACK(ctx, m, node)
	if err != nil {
		return zero, err
	}
	return r.publishArchiveDeltaACK(ctx, node, m.probe.Origin, manifest)
}

// Подготовка читает только проверенные архивные объекты и фиксирует
// точный manifest. Право на ACK выбирает RSM при публикации.
func (r *cluster) prepareArchiveDeltaACK(ctx context.Context, m *memberRuntime, node *gcs.Service) (gcs.ArchiveDeltaManifest, error) {
	var zero gcs.ArchiveDeltaManifest
	manifest, err := r.stageArchiveDeltaOn(ctx, m, node)
	if err != nil {
		return zero, err
	}
	status, err := node.InspectRetention(ctx)
	if err != nil {
		return zero, err
	}
	dir := r.c.memberPath(m.spec, "outcome-archive")
	anchor := status.ArchiveAnchor
	staged, err := os.Open(filepath.Join(dir, manifest.Digest+".v2-stage"))
	if err != nil {
		return zero, err
	}
	delta, readErr := io.ReadAll(io.LimitReader(staged, gcs.MaxOutcomeArchiveBytes+1))
	if err = errors.Join(readErr, staged.Close()); err != nil {
		return zero, err
	}
	anchorRef := gcs.ArchiveAnchorRef{Manifest: anchor.Publication.Manifest, Root: anchor.Root}
	index := m.archiveIndex.Load()
	if index.CanExtendArchiveIndex(anchorRef, manifest) {
		// ACK подтверждает наличие исходных объектов независимо от derived index.
		if err := gcs.VisitArchiveDeltaChain(anchor.Root, delta, localDeltaLoader(dir), nil); err != nil {
			return zero, err
		}
		if err := index.CheckArchiveIndexDelta(anchor.Root, manifest, delta); err != nil {
			return zero, err
		}
	} else {
		base, err := readOutcomeArchive(dir, anchor.Publication.Manifest)
		if err != nil {
			return zero, err
		}
		indexDir := filepath.Join(dir, "delta-candidate")
		if err := os.MkdirAll(indexDir, 0700); err != nil {
			return zero, err
		}
		if err := gcs.BuildArchiveDeltaCandidateDisk(indexDir, anchor, base, manifest, delta, localDeltaLoader(dir)); err != nil {
			return zero, err
		}
	}
	return manifest, nil
}

func (r *cluster) publishArchiveDeltaACK(ctx context.Context, node *gcs.Service, origin gcs.Origin, manifest gcs.ArchiveDeltaManifest) (gcs.ArchiveDeltaAgreement, error) {
	var zero gcs.ArchiveDeltaAgreement
	binding, err := json.Marshal(origin)
	if err != nil {
		return zero, err
	}
	version := uint32(0)
	if manifest.Version >= 3 {
		version = manifest.Version
	}
	command := gcs.CommandID(fmt.Sprintf("delta-ack-%x", sha256.Sum256(append(binding, manifest.Digest...))))
	_, err = node.Transact(ctx, command, gcs.TransactionRequest{
		Operation: gcs.AcknowledgeArchiveDelta, Origin: origin,
		Lifecycle: &gcs.LifecycleRequest{ID: manifest.Predecessor, Checkpoint: manifest.Digest, Through: manifest.Segment.RetirementIndex, ArchiveDeltaVersion: version},
	})
	if err != nil {
		return zero, err
	}
	status, err := node.InspectRetention(ctx)
	return status.DeltaAgreement, err
}

func readSnapshotArchiveMaterial(dir string, pub gcs.OutcomeArchivePublication) ([]byte, error) {
	if pub.Manifest.Version != 2 {
		return readOutcomeArchive(dir, pub.Manifest)
	}
	raw, err := localDeltaLoader(dir)(pub.Manifest.Digest)
	if err != nil || pub.Delta.Version == 0 {
		return raw, err
	}
	actual, err := gcs.ValidateArchiveDelta(raw)
	if err != nil || actual != pub.Delta {
		return nil, errors.New("delta не соответствует snapshot dependency")
	}
	return raw, nil
}

func localDeltaLoader(dir string) func(string) ([]byte, error) {
	return func(digest string) ([]byte, error) {
		if len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
			return nil, errors.New("неверный digest delta dependency")
		}
		f, err := os.Open(filepath.Join(dir, digest+".v2-stage"))
		if err != nil {
			return nil, err
		}
		raw, readErr := io.ReadAll(io.LimitReader(f, gcs.MaxOutcomeArchiveBytes+1))
		if err = errors.Join(readErr, f.Close()); err != nil {
			return nil, err
		}
		actual, err := gcs.ValidateArchiveDelta(raw)
		if err != nil || actual.Digest != digest {
			return nil, errors.New("delta не соответствует digest")
		}
		return raw, nil
	}
}

func publishSnapshotArchiveMaterial(dir string, pub gcs.OutcomeArchivePublication, raw []byte, observe func(string)) error {
	if pub.Manifest.Version != 2 {
		return publishOutcomeArchiveObserved(dir, pub.Manifest, raw, true, observe)
	}
	actual, err := gcs.ValidateArchiveDelta(raw)
	if err != nil || actual.Digest != pub.Manifest.Digest || pub.Delta.Version != 0 && actual != pub.Delta {
		return errors.New("полученная delta не соответствует snapshot dependency")
	}
	return persistImmutableArchiveFile(dir, actual.Digest+".v2-stage", raw, true, observe)
}

func (p *peerNetwork) serveSnapshotDelta(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.authenticate(r); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	select {
	case p.transfers <- struct{}{}:
		defer func() { <-p.transfers }()
	default:
		http.Error(w, "исчерпан лимит передач", http.StatusServiceUnavailable)
		return
	}
	var digest string
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 96)).Decode(&digest); err != nil {
		http.Error(w, "нужен digest delta", http.StatusBadRequest)
		return
	}
	node := p.self.node.Load()
	if node == nil {
		http.Error(w, "GCS недоступен", http.StatusServiceUnavailable)
		return
	}
	status, err := node.InspectRetention(r.Context())
	if err != nil {
		http.Error(w, "delta dependency не согласована", http.StatusConflict)
		return
	}
	dir := p.r.c.memberPath(p.self.spec, "outcome-archive")
	load := localDeltaLoader(dir)
	var raw []byte
	roots := []string{status.ActiveArchiveDigest}
	if status.DeltaAgreement.AgreedIndex != 0 {
		roots = append(roots, status.DeltaAgreement.CandidateRoot)
	}
	for _, root := range roots {
		last, err := load(root)
		if err != nil {
			continue
		}
		var found []byte
		err = gcs.VisitArchiveDeltaChain(status.ArchiveAnchor.Root, last, load, func(meta gcs.ArchiveDeltaManifest, data []byte) error {
			if meta.Digest == digest {
				found = data
			}
			return nil
		})
		if err == nil {
			raw = found
		}
		if raw != nil {
			break
		}
	}
	if raw == nil {
		http.Error(w, "delta dependency недоступна", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	_, _ = w.Write(raw)
}

func (p *peerNetwork) deltaHealth(ctx context.Context) (gcs.Readiness, error) {
	var zero gcs.Readiness
	node := p.r.leader()
	if node == nil {
		return zero, errors.New("нет quorum")
	}
	state, err := node.InspectAdmission(ctx)
	if err != nil {
		return zero, err
	}
	ready := readinessOf(state, p.self.spec.ID)
	if !ready.Ready || ready.Watermark != state.RequiredWatermark {
		return zero, errors.New("нет актуальной readiness")
	}
	status, err := node.InspectRetention(ctx)
	if err != nil {
		return zero, err
	}
	if err := p.verifyDeltaMaterial(status, status.DeltaAgreement.CandidateRoot); err != nil {
		return zero, err
	}
	ready.ArchiveDigest = status.DeltaAgreement.CandidateRoot
	return ready, nil
}

func (p *peerNetwork) verifyDeltaMaterial(status gcs.RetentionAssessment, root string) error {
	if status.ArchiveAnchor.Index == 0 {
		return errors.New("нет согласованного anchor")
	}
	dir := p.r.c.memberPath(p.self.spec, "outcome-archive")
	if _, err := readOutcomeArchive(dir, status.ArchiveAnchor.Publication.Manifest); err != nil {
		return err
	}
	load := localDeltaLoader(dir)
	last, err := load(root)
	if err != nil {
		return err
	}
	return gcs.VisitArchiveDeltaChain(status.ArchiveAnchor.Root, last, load, nil)
}

func (p *peerNetwork) serveDeltaHealth(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.authenticate(r); !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	proof, err := p.deltaHealth(r.Context())
	if err != nil {
		http.Error(w, "delta coverage недоступно", http.StatusServiceUnavailable)
		return
	}
	_ = json.NewEncoder(w).Encode(proof)
}

func buildArchiveGeneration(parent string, manifest gcs.OutcomeArchiveManifest, build func(string) (*gcs.OutcomeArchiveIndex, error)) (*gcs.OutcomeArchiveIndex, error) {
	dir, err := os.MkdirTemp(parent, "generation-")
	if err != nil {
		return nil, err
	}
	index, err := build(dir)
	if err == nil && !index.MatchesManifest(manifest) {
		err = errors.New("поколение индекса не соответствует archive scope")
	}
	if err == nil {
		active := filepath.Dir(parent)
		err = errors.Join(syncFallbackDir(parent), syncFallbackDir(active), syncFallbackDir(filepath.Dir(active)))
	}
	if err != nil {
		return nil, errors.Join(err, reclaimOwnedArchiveGeneration(parent, dir))
	}
	return index, nil
}

func reclaimOwnedArchiveGeneration(parent, dir string) error {
	if filepath.Dir(dir) != parent || !strings.HasPrefix(filepath.Base(dir), "generation-") {
		return nil
	}
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !allDisposableArchiveIndexes(files) {
		return errors.New("каталог поколения содержит неизвестные файлы")
	}
	return errors.Join(os.RemoveAll(dir), syncFallbackDir(parent))
}

// reclaimArchiveIndexGenerations обслуживает только каталог производной
// проекции. Вызывающий удерживает runtime.lock и уже опубликовал successor.
func reclaimArchiveIndexGenerations(active, current string) error {
	// Публикация индекса синхронизирует его каталог. Здесь фиксируем
	// ссылку на новое поколение в родителе до удаления старого.
	if err := syncFallbackDir(active); err != nil {
		return err
	}
	entries, err := os.ReadDir(active)
	if err != nil {
		return err
	}
	var result error
	for _, entry := range entries {
		name := entry.Name()
		if name == current {
			continue
		}
		path := filepath.Join(active, name)
		if entry.IsDir() && strings.HasPrefix(name, "runtime-") {
			files, err := os.ReadDir(path)
			if err != nil {
				result = errors.Join(result, err)
				continue
			}
			for _, file := range files {
				if file.IsDir() && strings.HasPrefix(file.Name(), "generation-") {
					result = errors.Join(result, reclaimOwnedArchiveGeneration(path, filepath.Join(path, file.Name())))
				} else if disposableArchiveIndex(file) {
					result = errors.Join(result, os.Remove(filepath.Join(path, file.Name())))
				}
			}
			result = errors.Join(result, syncFallbackDir(path))
			if remaining, err := os.ReadDir(path); err == nil && len(remaining) == 0 {
				result = errors.Join(result, os.Remove(path))
			}
		} else if disposableArchiveIndex(entry) {
			result = errors.Join(result, os.Remove(path))
		}
	}
	return errors.Join(result, syncFallbackDir(active))
}

func allDisposableArchiveIndexes(files []os.DirEntry) bool {
	for _, file := range files {
		if !disposableArchiveIndex(file) {
			return false
		}
	}
	return true
}

func disposableArchiveIndex(file os.DirEntry) bool {
	if !file.Type().IsRegular() {
		return false
	}
	name := file.Name()
	if digest, ok := strings.CutSuffix(name, ".index-v1"); ok {
		return len(digest) == 64 && strings.Trim(digest, "0123456789abcdef") == ""
	}
	if suffix, ok := strings.CutPrefix(name, "archive-suffix-"); ok {
		number, ok := strings.CutSuffix(suffix, ".index-v2")
		return ok && number != "" && strings.Trim(number, "0123456789") == ""
	}
	if number, ok := strings.CutPrefix(name, ".archive-index-"); ok {
		return number != "" && strings.Trim(number, "0123456789") == ""
	}
	return false
}
