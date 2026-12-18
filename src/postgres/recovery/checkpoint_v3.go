package recovery

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

const checkpointFrameBytes = 16 << 10

type baselineHeader struct {
	Version          int
	Cluster          protocol.ClusterID
	Database, Schema string
	Epoch            protocol.MembershipEpoch
	Position         uint64
}

func (h baselineHeader) manifest(size uint64, digest [32]byte) gcs.CheckpointManifest {
	meta, _ := json.Marshal(h)
	return gcs.CheckpointManifest{Version: h.Version, ID: hex.EncodeToString(digest[:]),
		Database: h.Database, Schema: h.Schema, Cluster: h.Cluster, Epoch: h.Epoch, Position: h.Position,
		TailStart: h.Position + 1, Size: size, SchemaDigest: gcs.CheckpointSchemaDigest(), Logical: digest, Metadata: sha256.Sum256(meta)}
}

func writeBaselineFrame(out io.Writer, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(raw)+1 > checkpointFrameBytes {
		return problem(Failed, "checkpoint.v3.frame_size", nil)
	}
	_, err = out.Write(append(raw, '\n'))
	return err
}

func readBaselineFrame(in *bufio.Reader, value any) error {
	raw, err := in.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(raw) != 0 {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if err = json.Unmarshal(raw, value); err != nil {
		return err
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, raw[:len(raw)-1]) {
		return problem(Failed, "checkpoint.v3.canonical", err)
	}
	return nil
}

// verifyBaseline читает содержимое без выделения памяти под весь образ.
// Успех callback имеет силу только после сверки digest до EOF.
func verifyBaseline(ctx context.Context, source io.Reader, manifest gcs.CheckpointManifest, visit func(remoteapply.CheckpointRow) error) error {
	digest := sha256.New()
	bounded := &io.LimitedReader{R: source, N: int64(manifest.Size) + 1}
	in := bufio.NewReaderSize(io.TeeReader(bounded, digest), checkpointFrameBytes)
	var header baselineHeader
	if err := readBaselineFrame(in, &header); err != nil {
		return problem(Failed, "checkpoint.v3.header", err)
	}
	if header.Version != 3 || header.manifest(manifest.Size, manifest.Logical) != manifest {
		return problem(Failed, "checkpoint.v3.manifest", nil)
	}
	var previous remoteapply.CheckpointRow
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var row remoteapply.CheckpointRow
		err := readBaselineFrame(in, &row)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return problem(Failed, "checkpoint.v3.row", err)
		}
		if row.Relation < 1 || row.Relation > 2 || len(row.Value.Body) > writeset.MaxValueBytes ||
			row.Value.Note != nil && len(*row.Value.Note) > writeset.MaxValueBytes ||
			previous.Relation > row.Relation || previous.Relation == row.Relation &&
			(previous.Value.ID > row.Value.ID || previous.Value.ID == row.Value.ID &&
				(row.Relation == 1 || previous.Value.Shard >= row.Value.Shard)) {
			return problem(Failed, "checkpoint.v3.row_shape", nil)
		}
		previous = row
		if visit != nil {
			if err := visit(row); err != nil {
				return err
			}
		}
	}
	if bounded.N != 1 || !bytes.Equal(digest.Sum(nil), manifest.Logical[:]) {
		return problem(Failed, "checkpoint.v3.digest", nil)
	}
	return nil
}

func (c *Controller) CaptureCheckpointV3(ctx context.Context, expected string) (CheckpointCapture, error) {
	return c.captureCheckpointV3(ctx, expected, gcs.AttestCheckpoint)
}

func (c *Controller) CaptureRetentionCheckpoint(ctx context.Context, expected string) (CheckpointCapture, error) {
	return c.captureCheckpointV3(ctx, expected, gcs.AttestRetentionCheckpoint)
}

func (c *Controller) captureCheckpointV3(ctx context.Context, expected string, op gcs.TransactionOperation) (captured CheckpointCapture, err error) {
	lease, s, err := c.lockState()
	if err != nil {
		return captured, err
	}
	defer lease.Close()
	if s.Current == nil || s.Pending != nil {
		return captured, problem(RestoreRequired, "checkpoint.donor.local", nil)
	}
	node, view, baseline, err := c.readLocalBaseline(ctx, s.Current)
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
	dir, err := c.checkpointDirectory()
	if err != nil {
		return captured, err
	}
	file, err := c.openBaselineStage(dir, "capture")
	if err != nil {
		return captured, err
	}
	defer file.Close()
	digest := sha256.New()
	writer := bufio.NewWriterSize(io.MultiWriter(file, digest), 64<<10)
	header := baselineHeader{3, c.pg.Cluster, c.pg.Database, gcs.CheckpointSchema, origin.Epoch, view.Released}
	start := time.Now()
	if err := writeBaselineFrame(writer, header); err != nil {
		return captured, err
	}
	err = w.CaptureBaseline(ctx, s.Current.SystemIdentifier, s.Current.Inherited, view, baseline,
		func(row remoteapply.CheckpointRow) error {
			c.baselinePhase("baseline.capture-row")
			return writeBaselineFrame(writer, row)
		}, nil)
	if err != nil {
		return captured, err
	}
	if err := writer.Flush(); err != nil {
		return captured, err
	}
	info, err := file.Stat()
	if err != nil {
		return captured, err
	}
	manifest := header.manifest(uint64(info.Size()), [32]byte(digest.Sum(nil)))
	captured.Snapshot = time.Since(start)
	if expected != "" && expected != manifest.ID {
		return captured, problem(Failed, "checkpoint.v3.independent_digest_mismatch", nil)
	}
	start = time.Now()
	if err := c.publishBaselineFile(file, dir, manifest.ID); err != nil {
		return captured, err
	}
	captured.Persist = time.Since(start)
	return c.attestCheckpoint(ctx, node, origin, manifest, expected, captured, op)
}

// Один staging-файл на операцию и участника. После interruption следующий
// владелец lock переиспользует файл без накопления незавершённых копий.
func (c *Controller) openBaselineStage(dir, operation string) (*os.File, error) {
	name := filepath.Join(dir, fmt.Sprintf(".baseline-%d-%s", c.pg.Origin.Member, operation))
	fd, err := syscall.Open(name, syscall.O_RDWR|syscall.O_CREAT|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), name)
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, err
	}
	opened, statErr := file.Stat()
	current, pathErr := os.Lstat(name)
	if statErr != nil || pathErr != nil || !opened.Mode().IsRegular() || !os.SameFile(opened, current) {
		file.Close()
		return nil, problem(NotReady, "checkpoint.v3.staging_changed", errors.Join(statErr, pathErr))
	}
	if err := file.Truncate(0); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func (c *Controller) baselinePhase(phase string) {
	if c.observeBaseline != nil {
		c.observeBaseline(phase)
	}
}

func (c *Controller) publishBaselineFile(file *os.File, dir, id string) error {
	if err := file.Sync(); err != nil {
		return err
	}
	c.baselinePhase("baseline.before-publication")
	if err := os.Rename(file.Name(), filepath.Join(dir, id+".s3")); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func (c *Controller) baselineManifest(ctx context.Context, node *gcs.Service, id string) (gcs.CheckpointManifest, error) {
	if node == nil {
		return gcs.CheckpointManifest{}, problem(WaitingForQuorum, "checkpoint.authority", nil)
	}
	if !shaText(id) {
		return gcs.CheckpointManifest{}, problem(Failed, "checkpoint.identity", nil)
	}
	cert, err := node.Checkpoint(ctx, id)
	if err != nil {
		return gcs.CheckpointManifest{}, err
	}
	m := cert.Manifest
	if cert.CertifiedIndex == 0 || cert.RetiredIndex != 0 || m.ID != id ||
		m.Cluster != c.pg.Cluster || m.Database != c.pg.Database || m.Schema != gcs.CheckpointSchema ||
		m.SchemaDigest != gcs.CheckpointSchemaDigest() || m.Epoch == 0 || m.Epoch > c.pg.Origin.Epoch ||
		m.Size == 0 || m.Size >= uint64(1<<63-1) || m.TailStart != m.Position+1 {
		return gcs.CheckpointManifest{}, problem(NotReady, "checkpoint.certification", nil)
	}
	return m, nil
}

func openBaselineFile(dir string, manifest gcs.CheckpointManifest) (*os.File, error) {
	f, err := os.Open(filepath.Join(dir, manifest.ID+".s3"))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || uint64(info.Size()) != manifest.Size {
		f.Close()
		return nil, problem(Failed, "checkpoint.v3.size", err)
	}
	return f, nil
}

// OpenCertifiedCheckpoint поддерживает старый S1 v2 и поток S1 v3 на
// существующем authenticated peer transport.
func (c *Controller) OpenCertifiedCheckpoint(ctx context.Context, id string) (io.ReadCloser, int64, error) {
	m, err := c.baselineManifest(ctx, c.leader(), id)
	if err != nil {
		return nil, 0, err
	}
	if m.Version == 2 {
		raw, err := c.ExportCheckpointV2(ctx, id)
		return io.NopCloser(bytes.NewReader(raw)), int64(len(raw)), err
	}
	if m.Version != 3 {
		return nil, 0, problem(Failed, "checkpoint.version", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return nil, 0, err
	}
	f, err := openBaselineFile(dir, m)
	if err != nil {
		return nil, 0, err
	}
	return f, int64(m.Size), nil
}

func (c *Controller) ImportCertifiedCheckpoint(ctx context.Context, id string, size int64, reader io.Reader) error {
	m, err := c.baselineManifest(ctx, c.leader(), id)
	if err != nil {
		return err
	}
	if size < 0 || uint64(size) != m.Size {
		return problem(Failed, "checkpoint.transfer.size", nil)
	}
	if m.Version == 2 {
		raw, err := io.ReadAll(io.LimitReader(reader, MaxCheckpointBytes+1))
		if err != nil {
			return err
		}
		return c.ImportCheckpointV2(ctx, id, raw)
	}
	if m.Version != 3 {
		return problem(Failed, "checkpoint.version", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return err
	}
	file, err := c.openBaselineStage(dir, "transfer")
	if err != nil {
		return err
	}
	defer file.Close()
	if err := verifyBaseline(ctx, io.TeeReader(reader, file), m, func(remoteapply.CheckpointRow) error {
		c.baselinePhase("baseline.transfer-row")
		return nil
	}); err != nil {
		return err
	}
	if err := c.publishBaselineFile(file, dir, id); err != nil {
		return err
	}
	return nil
}

func (c *Controller) streamBaseline(ctx context.Context, m gcs.CheckpointManifest) (*remoteapply.BaselineStream, error) {
	dir, err := c.checkpointDirectory()
	if err != nil {
		return nil, err
	}
	rows := func(visit func(remoteapply.CheckpointRow) error) error {
		f, err := openBaselineFile(dir, m)
		if err != nil {
			return err
		}
		defer f.Close()
		return verifyBaseline(ctx, f, m, visit)
	}
	f, err := openBaselineFile(dir, m)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	return &remoteapply.BaselineStream{ID: m.ID, Position: m.Position, Rows: rows}, nil
}

// ReclaimUncertifiedCheckpoint проверяет identity файла и отсутствие
// authoritative certificate. Открытый recovery state защищает локальные
// baseline и незавершённую установку.
func (c *Controller) ReclaimUncertifiedCheckpoint(ctx context.Context, id string, through uint64) (bool, error) {
	if !shaText(id) || through == 0 {
		return false, nil
	}
	lease, state, err := c.lockRecoveryState(true)
	if err != nil {
		return false, err
	}
	defer lease.Close()
	if state.Current != nil && state.Current.Baseline == id || state.Pending != nil && state.Pending.Checkpoint == id {
		return false, nil
	}
	node := c.leader()
	if node == nil {
		return false, problem(NotReady, "checkpoint.reclaim.binding", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return false, err
	}
	path := filepath.Join(dir, id+".s3")
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return false, err
	}
	var header baselineHeader
	if err := readBaselineFrame(bufio.NewReaderSize(file, checkpointFrameBytes), &header); err != nil {
		return false, err
	}
	if header.Position >= through || header.Cluster != c.pg.Cluster || header.Database != c.pg.Database {
		return false, nil
	}
	var digest [32]byte
	if _, err := hex.Decode(digest[:], []byte(id)); err != nil {
		return false, err
	}
	manifest := header.manifest(uint64(info.Size()), digest)
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	if err := verifyBaseline(ctx, file, manifest, nil); err != nil {
		return false, err
	}
	safe, err := node.CanReclaimUncertifiedCheckpoint(ctx, manifest)
	if err != nil || !safe {
		return false, err
	}
	c.baselinePhase("retention.checkpoint-before-remove")
	if err := os.Remove(path); err != nil {
		return false, err
	}
	c.baselinePhase("retention.checkpoint-removed")
	d, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	return true, errors.Join(d.Sync(), d.Close())
}
