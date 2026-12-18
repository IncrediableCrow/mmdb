package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

type checkpointV2 struct {
	Version          int
	Cluster          protocol.ClusterID
	Database, Schema string
	Epoch            protocol.MembershipEpoch
	Position         uint64
	State            remoteapply.CheckpointState
}

func (p checkpointV2) manifest(raw []byte) (gcs.CheckpointManifest, error) {
	if err := p.State.Validate(p.Position); err != nil {
		return gcs.CheckpointManifest{}, err
	}
	logical, metadata, err := p.State.Digests()
	digest := sha256.Sum256(raw)
	return gcs.CheckpointManifest{Version: 2, ID: hex.EncodeToString(digest[:]), Database: p.Database, Schema: p.Schema, Cluster: p.Cluster,
		Epoch: p.Epoch, Position: p.Position, TailStart: p.Position + 1, Size: uint64(len(raw)), SchemaDigest: gcs.CheckpointSchemaDigest(), Logical: logical, Metadata: metadata}, err
}

type CheckpointCapture struct {
	gcs.CertifiedCheckpoint
	Snapshot, Digest, Persist, Attestation, Availability time.Duration
}

func (c *Controller) CaptureCheckpointV2(ctx context.Context, expected string) (captured CheckpointCapture, err error) {
	lease, s, err := c.lockState()
	if err != nil {
		return captured, err
	}
	defer lease.Close()
	if s.Current == nil || s.Pending != nil {
		return captured, problem(RestoreRequired, "checkpoint.donor.local", nil)
	}
	node := c.leader()
	if node == nil {
		return captured, problem(WaitingForQuorum, "checkpoint.authority", nil)
	}
	view, err := node.ReadRecoveryCursor(ctx, c.pg.Cluster, c.pg.Database, c.pg.Origin.Member, c.pg.Origin.Epoch, "", true)
	if err != nil {
		return captured, err
	}
	origin := c.origin(s.Current.Generation)
	if view.Learner || view.Target.Origin != origin || !view.Target.Ready || view.Target.Watermark != view.Released {
		return captured, problem(NotReady, "checkpoint.capture.readiness", nil)
	}
	w, err := c.worker(origin.Generation, node)
	if err != nil {
		return captured, err
	}
	defer w.Close()
	start := time.Now()
	state, err := w.CaptureCheckpointState(ctx, s.Current.SystemIdentifier, view)
	if err != nil {
		return captured, err
	}
	captured.Snapshot = time.Since(start)
	start = time.Now()
	p := checkpointV2{2, c.pg.Cluster, c.pg.Database, gcs.CheckpointSchema, origin.Epoch, view.Released, state}
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > MaxCheckpointBytes {
		return captured, problem(Failed, "checkpoint.size", err)
	}
	manifest, err := p.manifest(raw)
	if err != nil {
		return captured, err
	}
	captured.Digest = time.Since(start)
	if expected != "" && expected != manifest.ID {
		return captured, problem(Failed, "checkpoint.v2.independent_digest_mismatch", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return captured, err
	}
	start = time.Now()
	if err = storeCheckpointV2(dir, manifest.ID, raw); err != nil {
		return captured, err
	}
	captured.Persist = time.Since(start)
	return c.attestCheckpoint(ctx, node, origin, manifest, expected, captured, gcs.AttestCheckpoint)
}

func (c *Controller) attestCheckpoint(ctx context.Context, node *gcs.Service, origin gcs.Origin, manifest gcs.CheckpointManifest, expected string, captured CheckpointCapture, op gcs.TransactionOperation) (CheckpointCapture, error) {
	var err error
	captured.Manifest = manifest
	start := time.Now()
	if expected != "" {
		cert, err := node.Checkpoint(ctx, expected)
		if err != nil {
			return captured, err
		}
		if cert.Manifest != manifest {
			return captured, problem(Failed, "checkpoint.v2.manifest", nil)
		}
		if cert.CertifiedIndex != 0 {
			captured.CertifiedCheckpoint = cert
			return captured, nil
		}
	}
	err = command(ctx, node, gcs.TransactionRequest{Operation: op, Origin: origin, Checkpoint: &manifest})
	if err != nil {
		return captured, err
	}
	captured.Attestation = time.Since(start)
	start = time.Now()
	if err = command(ctx, node, gcs.TransactionRequest{Operation: gcs.PublishCheckpointCopy, Origin: origin, Checkpoint: &manifest}); err != nil {
		return captured, err
	}
	captured.Availability = time.Since(start)
	captured.CertifiedCheckpoint, err = node.Checkpoint(ctx, manifest.ID)
	return captured, err
}

func (c *Controller) decodeCheckpointV2(id string, raw []byte) (checkpointV2, gcs.CheckpointManifest, error) {
	var p checkpointV2
	var m gcs.CheckpointManifest
	if len(raw) > MaxCheckpointBytes || !shaText(id) {
		return p, m, problem(Failed, "checkpoint.v2.size", nil)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&p); err != nil {
		return p, m, problem(Failed, "checkpoint.v2.format", err)
	}
	canonical, err := json.Marshal(p)
	if err != nil || !bytes.Equal(canonical, raw) || p.Version != 2 || p.Cluster != c.pg.Cluster || p.Database != c.pg.Database ||
		p.Schema != gcs.CheckpointSchema || p.Epoch == 0 || p.Epoch > c.pg.Origin.Epoch {
		return p, m, problem(Failed, "checkpoint.v2.compatibility", err)
	}
	m, err = p.manifest(raw)
	if err != nil || m.ID != id {
		return p, m, problem(Failed, "checkpoint.v2.digest", err)
	}
	return p, m, nil
}

func (c *Controller) certifiedMaterial(ctx context.Context, node *gcs.Service, id string, raw []byte) (checkpointV2, error) {
	p, m, err := c.decodeCheckpointV2(id, raw)
	if err != nil {
		return p, err
	}
	cert, err := node.Checkpoint(ctx, id)
	if err != nil {
		return p, err
	}
	if cert.Manifest != m || cert.CertifiedIndex == 0 || cert.RetiredIndex != 0 {
		return p, problem(NotReady, "checkpoint.v2.certification", nil)
	}
	return p, nil
}

func (c *Controller) ExportCheckpointV2(ctx context.Context, id string) ([]byte, error) {
	if !shaText(id) {
		return nil, problem(Failed, "checkpoint.v2.identity", nil)
	}
	node := c.leader()
	if node == nil {
		return nil, problem(WaitingForQuorum, "checkpoint.authority", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, id+".s2"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, MaxCheckpointBytes+1))
	if err != nil {
		return nil, err
	}
	_, err = c.certifiedMaterial(ctx, node, id, raw)
	return raw, err
}

func (c *Controller) ImportCheckpointV2(ctx context.Context, id string, raw []byte) error {
	node := c.leader()
	if node == nil {
		return problem(WaitingForQuorum, "checkpoint.authority", nil)
	}
	if _, err := c.certifiedMaterial(ctx, node, id, raw); err != nil {
		return err
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return err
	}
	return storeCheckpointV2(dir, id, raw)
}

// Читает только suffix. Исторические markers поступают из pinned checkpoint.
func (c *Controller) readBaseline(ctx context.Context, id string) (*gcs.Service, gcs.RecoveryView, remoteapply.CheckpointState, error) {
	node := c.leader()
	if node == nil {
		return nil, gcs.RecoveryView{}, remoteapply.CheckpointState{}, problem(WaitingForQuorum, "checkpoint.authority", nil)
	}
	if id == "" {
		view, err := node.ReadRecoveryCursor(ctx, c.pg.Cluster, c.pg.Database, c.pg.Origin.Member, c.pg.Origin.Epoch, "", false)
		if err != nil {
			err = authorityFailure("recovery.authority.view", err)
		}
		return node, view, remoteapply.CheckpointState{}, err
	}
	manifest, err := c.baselineManifest(ctx, node, id)
	if err != nil {
		return node, gcs.RecoveryView{}, remoteapply.CheckpointState{}, err
	}
	if manifest.Version == 3 {
		view, err := node.ReadRecoveryCursor(ctx, c.pg.Cluster, c.pg.Database, c.pg.Origin.Member, c.pg.Origin.Epoch, id, false)
		if err != nil {
			return node, view, remoteapply.CheckpointState{}, err
		}
		if view.Base != manifest.Position {
			return node, view, remoteapply.CheckpointState{}, problem(Failed, "checkpoint.v3.boundary", nil)
		}
		stream, err := c.streamBaseline(ctx, manifest)
		if err != nil {
			return node, view, remoteapply.CheckpointState{}, problem(RestoreRequired, "checkpoint.v3.local_material", err)
		}
		return node, view, remoteapply.CheckpointState{Stream: stream}, nil
	}
	raw, err := c.ExportCheckpointV2(ctx, id)
	if err != nil {
		return node, gcs.RecoveryView{}, remoteapply.CheckpointState{}, err
	}
	p, _, err := c.decodeCheckpointV2(id, raw)
	if err != nil {
		return node, gcs.RecoveryView{}, remoteapply.CheckpointState{}, err
	}
	view, err := node.ReadRecoveryCursor(ctx, c.pg.Cluster, c.pg.Database, c.pg.Origin.Member, c.pg.Origin.Epoch, id, false)
	if err == nil && view.Base != p.Position {
		err = problem(Failed, "checkpoint.v2.boundary", nil)
	}
	return node, view, p.State, err
}

// Повторный fsync проверенной локальной копии не меняет аттестацию.
func (c *Controller) ConfirmCheckpointCopy(ctx context.Context, id string) (gcs.CertifiedCheckpoint, error) {
	lease, s, err := c.lockState()
	if err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	defer lease.Close()
	if s.Current == nil || s.Pending != nil {
		return gcs.CertifiedCheckpoint{}, problem(NotReady, "checkpoint.copy.identity", nil)
	}
	node := c.leader()
	canonical, err := c.baselineManifest(ctx, node, id)
	if err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	if canonical.Version == 3 {
		stream, err := c.streamBaseline(ctx, canonical)
		if err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		dir, err := c.checkpointDirectory()
		if err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		file, err := openBaselineFile(dir, canonical)
		if err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		d, err := os.Open(dir)
		if err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		if err := errors.Join(d.Sync(), d.Close()); err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		if err := stream.Rows(nil); err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		if err := command(ctx, node, gcs.TransactionRequest{Operation: gcs.PublishCheckpointCopy, Origin: c.origin(s.Current.Generation), Checkpoint: &canonical}); err != nil {
			return gcs.CertifiedCheckpoint{}, err
		}
		return node.Checkpoint(ctx, id)
	}
	raw, err := c.ExportCheckpointV2(ctx, id)
	if err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	_, manifest, err := c.decodeCheckpointV2(id, raw)
	if err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	if err = storeCheckpointV2(dir, id, raw); err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	if err = command(ctx, node, gcs.TransactionRequest{Operation: gcs.PublishCheckpointCopy, Origin: c.origin(s.Current.Generation), Checkpoint: &manifest}); err != nil {
		return gcs.CertifiedCheckpoint{}, err
	}
	return node.Checkpoint(ctx, id)
}

func storeCheckpointV2(dir, id string, raw []byte) error {
	const maxFiles = 64
	const maxStored = 64 << 20
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var files int
	var size int64
	name := id + ".s2"
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".s2" || entry.Name() == name {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files++
		size += info.Size()
	}
	if files >= maxFiles || size+int64(len(raw)) > maxStored {
		return problem(NotReady, "checkpoint.v2.local_capacity", nil)
	}
	return atomicWrite(dir, name, raw)
}

// AdoptCheckpointBaseline подтверждает точную certified позицию существующего
// PGDATA и сохраняет binding без установки checkpoint или изменения XID.
func (c *Controller) AdoptCheckpointBaseline(ctx context.Context, id string) (uint64, error) {
	lease, s, err := c.lockState()
	if err != nil {
		return 0, err
	}
	defer lease.Close()
	if s.Current == nil || s.Pending != nil || !shaText(id) {
		return 0, problem(NotReady, "checkpoint.baseline.identity", nil)
	}
	node, view, baseline, err := c.readBaseline(ctx, id)
	if err != nil {
		return 0, err
	}
	origin := c.origin(s.Current.Generation)
	if view.Learner || view.Target.Origin != origin || !view.Target.Ready || view.Target.Watermark != view.Released ||
		view.Base == 0 || view.Base < s.Current.Inherited ||
		s.Current.Baseline != id && (view.Base != view.Released || view.Active.ID != "") {
		return 0, problem(NotReady, "checkpoint.baseline.exact_position", nil)
	}
	worker, err := c.worker(origin.Generation, node)
	if err != nil {
		return 0, err
	}
	defer worker.Close()
	if baseline.Stream != nil && s.Current.Baseline != id {
		_, prior, earlier, err := c.readLocalBaseline(ctx, s.Current)
		if err != nil {
			return 0, err
		}
		if err = worker.CaptureBaseline(ctx, s.Current.SystemIdentifier, s.Current.Inherited, prior, earlier, nil, baseline.Stream); err != nil {
			return 0, err
		}
	} else {
		a, err := worker.AssessRecoveryFrom(ctx, s.Current.SystemIdentifier, s.Current.Inherited, view, baseline)
		if err != nil {
			return 0, err
		}
		if a.Watermark != view.Released {
			return 0, problem(NotReady, "checkpoint.baseline.watermark", nil)
		}
	}
	if s.Current.Baseline != id {
		if baseline.Stream != nil {
			c.baselinePhase("baseline.adoption-durable")
		}
		s.Current.Baseline = id
		s.Current.AdoptedPosition = view.Base
	}
	// Повтор закрепляет rename, который мог стать видимым до fsync
	// каталога при завершении предыдущего процесса.
	if err := c.saveState(s); err != nil {
		return 0, err
	}
	return view.Base, nil
}

func (c *Controller) readLocalBaseline(ctx context.Context, local *identity) (*gcs.Service, gcs.RecoveryView, remoteapply.CheckpointState, error) {

	node, view, baseline, err := c.readBaseline(ctx, local.Baseline)
	if err == nil && local.AdoptedPosition != 0 && local.AdoptedPosition != view.Base {
		err = problem(Failed, "checkpoint.baseline.local_position", nil)
	}
	return node, view, baseline, err
}

// VisitCheckpointFiles перечисляет локальный материал порциями по 32 имени.
func (c *Controller) VisitCheckpointFiles(ctx context.Context, visit func(string) error) error {
	dir, err := c.checkpointDirectory()
	if err != nil {
		return err
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := f.Readdirnames(32)
		for _, name := range names {
			id, ok := strings.CutSuffix(name, ".s2")
			if !ok {
				id, ok = strings.CutSuffix(name, ".s3")
			}
			if ok && shaText(id) {
				if err := visit(id); err != nil {
					return err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// ReclaimCheckpoint освобождает только файл с согласованным retirement.
func (c *Controller) ReclaimCheckpoint(ctx context.Context, id string) error {
	lease, state, err := c.lockRecoveryState(true)
	if err != nil {
		return err
	}
	defer lease.Close()
	if state.Current != nil && state.Current.Baseline == id || state.Pending != nil && state.Pending.Checkpoint == id {
		return problem(NotReady, "checkpoint.reclaim.local_dependency", nil)
	}
	node := c.leader()
	if node == nil || !shaText(id) {
		return problem(NotReady, "checkpoint.reclaim.binding", nil)
	}
	cert, err := node.Checkpoint(ctx, id)
	if err != nil {
		return err
	}
	if cert.RetiredIndex == 0 {
		return problem(NotReady, "checkpoint.reclaim.retirement", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return err
	}
	suffix := ".s2"
	if cert.Manifest.Version == 3 {
		suffix = ".s3"
	}
	c.baselinePhase("retention.checkpoint-before-remove")
	if err = os.Remove(filepath.Join(dir, id+suffix)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	c.baselinePhase("retention.checkpoint-removed")
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
