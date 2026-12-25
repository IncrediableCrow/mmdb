package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/remoteapply"
	"mmdb/src/postgres/writeset"
)

const originFrameBytes = 2*writeset.MaxBytes + 256

// originDecision получает материал уже выполненной локальной транзакции.
// Только чтение committed решения разрешает продолжить исходный COMMIT.
func (p *Probe) originDecision(parent context.Context, conn *net.UnixConn, key, database string, live gcs.TransactionOutcome, frame []byte, allowEmpty bool, abandon func(), reads ...writeset.ReadDependency) uint64 {
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	fields := strings.Fields(string(frame))
	if len(fields) != 4 || fields[0] != "P7/1" || fields[1] != "DECIDE" ||
		fields[2] != hex.EncodeToString([]byte(p.OriginTrialCluster)) ||
		len(fields[3]) > 2*writeset.MaxBytes {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}
	data, err := hex.DecodeString(fields[3])
	if err != nil || len(data) < 111 {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}
	binding := writeset.Binding{
		ID: string(live.ID), Grant: live.MaterialGrant(), Member: uint64(p.Origin.Member),
		Epoch: uint64(p.Origin.Epoch), Generation: p.Origin.Generation,
		FullTransactionID: binary.BigEndian.Uint64(data[92:100]), Floor: live.MaterialFloor(),
	}
	fingerprint := sha256.Sum256(data)
	material, err := writeset.Validate(data, fingerprint, binding)
	if err != nil || (!allowEmpty && len(material.Operations) == 0) {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}

	// Короткий deadline отдельного proposal сохраняет время для lookup.
	proposal, cancel := context.WithTimeout(parent, time.Second)
	start := time.Now()
	node := p.Leader()
	var d gcs.RecoveryDecision
	if node != nil {
		decision := gcs.TransactionRequest{
			Operation: gcs.ChooseDecision, ID: live.ID, Token: live.Grant, Origin: p.Origin,
			Decision: gcs.Commit, Material: data, Fingerprint: fingerprint, FullTransactionID: binding.FullTransactionID,
		}
		if live.SplitFloor.CaptureGrant != 0 {
			out, err := node.DecideExecution(proposal, live, data, fingerprint, reads)
			if err == nil && out.ID == live.ID && out.Grant == live.Grant && out.SplitFloor == live.SplitFloor {
				d = gcs.RecoveryDecision{Outcome: out, Material: data, Fingerprint: fingerprint, FullTransactionID: binding.FullTransactionID}
			}
		} else if allowEmpty && p.AtomicAUTO {
			out, err := node.AtomicOperation(proposal, decision)
			if err == nil && out.Decision == gcs.Commit && out.ID == live.ID &&
				out.Grant == live.Grant && out.Sequence == live.RequiredWatermark+1 && out.DecisionIndex > live.Grant.Index {
				// Exact typed response подтверждает применение именно
				// этого intent, включая XID, fingerprint и MWS.
				d = gcs.RecoveryDecision{Outcome: out, Material: data,
					Fingerprint: fingerprint, FullTransactionID: binding.FullTransactionID}
				if p.ObserveAtomic != nil {
					p.ObserveAtomic("atomic-decision.committed")
				}
			}
		} else {
			_, _ = node.Transact(proposal, gcs.CommandID("p7-origin-"+key), decision)
		}
	}
	p.Metrics.Observe("decide", time.Since(start))
	proposalMicros := time.Since(start).Microseconds()
	cancel()
	var lookupMicros int64
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if d.Outcome.ID == "" {
		lookup, stop := context.WithTimeout(parent, time.Second)
		defer stop()
		start = time.Now()
		node = p.Leader()
		if node == nil {
			p.traceClientReply(conn, "decision_authority", key, live, nil)
			if abandon != nil {
				abandon()
			}
			_, _ = fmt.Fprintln(conn, "P7/1 UNKNOWN")
			return 0
		}
		d, err = node.ReadApplyDecision(lookup, p.OriginTrialCluster, database, p.Origin, live.ID)
		p.Metrics.Observe("decision_lookup", time.Since(start))
		if err != nil {
			p.traceClientReply(conn, "decision_lookup", key, live, err)
			if abandon != nil {
				abandon()
			}
			_, _ = fmt.Fprintln(conn, "P7/1 UNKNOWN")
			return 0
		}
		lookupMicros = time.Since(start).Microseconds()
	}
	if d.Outcome.ID != live.ID || d.Outcome.Grant != live.Grant || d.Outcome.SplitFloor != live.SplitFloor {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}
	if d.Outcome.Decision == gcs.Abort {
		status := "ABORT"
		if live.SplitFloor.CaptureGrant != 0 && d.Outcome.Reason == "CERTIFICATION" {
			status = "CERTIFICATION"
			if p.Logger != nil {
				p.Logger.Info("split_floor_abort", "allocation", live.SplitFloor.Execution.Allocation, "transaction", live.ID,
					"xid", live.SplitFloor.FullTransactionID, "execution_floor", live.MaterialFloor(),
					"predecessor", live.RequiredWatermark, "sequence", d.Outcome.Sequence, "reason", d.Outcome.Reason)
			}
		}
		if d.Outcome.Reason == "REVOKED" {
			status = "REVOKED"
		}
		_, _ = fmt.Fprintln(conn, "P7/1 "+status)
		return 0
	}
	if d.Outcome.Decision != gcs.Commit || d.Outcome.Sequence != live.RequiredWatermark+1 ||
		d.Outcome.DecisionIndex <= live.Grant.Index || d.FullTransactionID != binding.FullTransactionID ||
		d.Fingerprint != fingerprint || !bytes.Equal(d.Material, data) {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}
	marker, err := remoteapply.EncodeMarker(d.Outcome, d.FullTransactionID)
	if err != nil || len(marker) > 768 {
		_, _ = fmt.Fprintln(conn, "P7/1 INVALID")
		return 0
	}
	if p.Logger != nil {
		p.Logger.Debug("adapter_decision_confirmed", "transaction", live.ID, "member", p.Origin.Member,
			"sequence", d.Outcome.Sequence, "decision_index", d.Outcome.DecisionIndex,
			"proposal_us", proposalMicros, "lookup_us", lookupMicros)
	}
	if p.dropPendingReply(parent, node, live, d, reads) {
		p.Metrics.Add(observability.Unknown, "decision_reply", 1)
		_ = conn.Close()
		return 0
	}
	_, _ = fmt.Fprintf(conn, "P7/1 COMMIT %s %d %d %d %d %x %x %x %d %d\n",
		live.ID, live.Grant.Index, d.FullTransactionID, d.Outcome.Sequence, d.Outcome.DecisionIndex,
		fingerprint, material.LogicalFingerprint, marker, proposalMicros, lookupMicros)
	if live.SplitFloor.CaptureGrant != 0 && p.Logger != nil {
		p.Logger.Info("split_floor_decide", "allocation", live.SplitFloor.Execution.Allocation, "xid", d.FullTransactionID, "execution_floor", live.MaterialFloor(), "predecessor", live.RequiredWatermark, "sequence", d.Outcome.Sequence, "digest", fmt.Sprintf("%x", fingerprint))
	}
	return d.FullTransactionID
}
