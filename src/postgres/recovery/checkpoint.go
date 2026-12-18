package recovery

import (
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
	"slices"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/postgres/remoteapply"
)

const MaxCheckpointBytes = remoteapply.MaxCheckpointBytes
const schemaProfile = "p6-accounts-mws1-metadata2"

type checkpoint struct {
	Version                int
	Cluster                protocol.ClusterID
	Database, Schema       string
	Donor                  gcs.Origin
	DonorSystemIdentifier  string
	Index, Term, Watermark uint64
	Prefix                 [32]byte
	Rows                   []remoteapply.CheckpointRow
}

// CaptureCheckpoint публикует локальный S1 из одного проверенного MVCC
// префикса. Свободный рост consensus после снятия снимка остаётся в tail P4.
func (c *Controller) CaptureCheckpoint(ctx context.Context) (id string, size int, err error) {
	lease, s, err := c.lockState()
	if err != nil {
		return "", 0, err
	}
	defer lease.Close()
	if s.Current == nil || s.Pending != nil {
		return "", 0, problem(RestoreRequired, "checkpoint.donor.local", nil)
	}
	node, view, err := c.read(ctx)
	if err != nil {
		return "", 0, err
	}
	if !view.Target.Ready || view.Target.Watermark != view.Released || view.Target.Origin != c.origin(s.Current.Generation) {
		return "", 0, problem(NotReady, "checkpoint.donor.registry", nil)
	}
	w, err := c.worker(s.Current.Generation, node)
	if err != nil {
		return "", 0, err
	}
	defer w.Close()
	a, err := w.AssessRecovery(ctx, s.Current.SystemIdentifier, s.Current.Inherited, view)
	if err != nil {
		return "", 0, err
	}
	if a.Watermark != view.Released {
		return "", 0, problem(NotReady, "checkpoint.donor.prefix", nil)
	}
	return c.saveCheckpoint(checkpoint{1, c.pg.Cluster, c.pg.Database, schemaProfile, view.Target.Origin,
		a.SystemIdentifier, view.Index, view.Term, a.Watermark, prefixDigest(view.Decisions[:a.Watermark]), a.Rows})
}

func prefixDigest(tail []gcs.RecoveryDecision) [32]byte {
	// Материал связан своим SHA. Служебный счётчик receipt может меняться,
	// поэтому fingerprint префикса вычисляется по неизменяемой части.
	type record struct {
		Outcome gcs.TransactionOutcome
		XID     uint64
		SHA     [32]byte
	}
	list := make([]record, 0, len(tail))
	for _, d := range tail {
		o := d.Outcome
		o.ReceiptCount = 0
		list = append(list, record{o, d.FullTransactionID, d.Fingerprint})
	}
	raw, _ := json.Marshal(list)
	return sha256.Sum256(raw)
}

func (c *Controller) saveCheckpoint(cp checkpoint) (string, int, error) {
	dir, err := c.checkpointDirectory()
	if err != nil {
		return "", 0, err
	}
	raw, err := json.Marshal(cp)
	if err != nil || len(raw) > MaxCheckpointBytes {
		return "", 0, problem(Failed, "checkpoint.size", err)
	}
	id := fmt.Sprintf("%x", sha256.Sum256(raw))
	return id, len(raw), atomicWrite(dir, id+".s1", raw)
}

func (c *Controller) checkpointDirectory() (string, error) {
	path, err := privateDirectory(c.checkpoints, c.pg.PGData)
	if err != nil {
		return "", problem(RestoreRequired, "checkpoint.directory", err)
	}
	return path, nil
}

func shaText(s string) bool {
	if len(s) != 64 {
		return false
	}
	decoded, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(decoded) == s
}

func (c *Controller) loadCheckpoint(id string) (checkpoint, error) {
	var cp checkpoint
	if !shaText(id) {
		return cp, problem(Failed, "checkpoint.identity", nil)
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return cp, err
	}
	f, err := os.Open(filepath.Join(dir, id+".s1"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cp, problem(RestoreRequired, "checkpoint.missing", err)
		}
		return cp, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, MaxCheckpointBytes+1))
	if err != nil {
		return cp, err
	}
	return c.decodeCheckpoint(id, raw)
}

func (c *Controller) decodeCheckpoint(id string, raw []byte) (checkpoint, error) {
	var cp checkpoint
	if len(raw) > MaxCheckpointBytes || fmt.Sprintf("%x", sha256.Sum256(raw)) != id {
		return cp, problem(Failed, "checkpoint.digest", nil)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cp); err != nil {
		return cp, problem(Failed, "checkpoint.format", err)
	}
	normalized, _ := json.Marshal(cp)
	if !bytes.Equal(raw, normalized) || cp.Version != 1 || cp.Cluster != c.pg.Cluster || cp.Database != c.pg.Database ||
		cp.Schema != schemaProfile || cp.Donor.Member == 0 || cp.Donor.Epoch != c.pg.Origin.Epoch || cp.Donor.Generation == "" ||
		!validSystemIdentifier(cp.DonorSystemIdentifier) || cp.Index == 0 || cp.Term == 0 {
		return cp, problem(Failed, "checkpoint.compatibility", nil)
	}
	return cp, nil
}

func validateCheckpoint(cp checkpoint, view gcs.RecoveryView) error {
	if !slices.Contains(view.Members[:], cp.Donor.Member) || cp.Watermark > view.Released || cp.Watermark > uint64(len(view.Decisions)) ||
		cp.Index > view.Index || cp.Term > view.Term || cp.Index == view.Index && cp.Term != view.Term ||
		cp.Prefix != prefixDigest(view.Decisions[:cp.Watermark]) {
		return problem(Failed, "checkpoint.position", nil)
	}
	if cp.Watermark > 0 && view.Decisions[cp.Watermark-1].Outcome.DecisionIndex > cp.Index {
		return problem(Failed, "checkpoint.boundary", nil)
	}
	if err := remoteapply.ValidateCheckpointRows(view.Decisions[:cp.Watermark], cp.Rows); err != nil {
		return problem(Failed, "checkpoint.rows", err)
	}
	return nil
}

// ExportCheckpoint выдаёт неизменяемый локальный S1 после проверки digest.
func (c *Controller) ExportCheckpoint(id string) ([]byte, error) {
	cp, err := c.loadCheckpoint(id)
	if err != nil {
		return nil, err
	}
	return json.Marshal(cp)
}

// ImportCheckpoint проверяет полную передачу и authoritative history до публикации.
func (c *Controller) ImportCheckpoint(ctx context.Context, id string, donor protocol.MemberID, raw []byte) error {
	cp, err := c.decodeCheckpoint(id, raw)
	if err != nil {
		return err
	}
	if cp.Donor.Member != donor {
		return problem(Failed, "checkpoint.transfer.donor", nil)
	}
	node, view, err := c.read(ctx)
	if err != nil {
		return err
	}
	source, err := node.ReadRecoveryView(ctx, c.pg.Cluster, c.pg.Database, donor, c.pg.Origin.Epoch)
	if err != nil {
		return err
	}
	if source.Target.Origin != cp.Donor || !source.Target.Ready || source.Target.Watermark != source.Released {
		return problem(NotReady, "checkpoint.transfer.readiness", nil)
	}
	if err := validateCheckpoint(cp, view); err != nil {
		return err
	}
	dir, err := c.checkpointDirectory()
	if err != nil {
		return err
	}
	return atomicWrite(dir, id+".s1", raw)
}
