package gcs

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCheckpointLedgerSelection(t *testing.T) {
	s := newTransactions()
	s.retirement = RetiredPrefix{Index: 30, Through: 2}
	for _, c := range []struct {
		id      string
		retired uint64
	}{
		{"live", 0}, {"pinned", 20}, {"retired", 20}, {"newer", 31},
	} {
		s.checkpoints[c.id] = CertifiedCheckpoint{Manifest: CheckpointManifest{ID: c.id}, RetiredIndex: c.retired}
	}
	s.pins["recover"] = RecoveryPin{Checkpoint: "pinned"}
	s.retirements[29] = RetiredPrefix{Index: 29, Through: 1, MWSBytes: 111}
	s.retirements[30] = s.retirement
	got := selectCheckpointLedger(s)
	if len(got.Certificates) != 1 || got.Certificates[0] != s.checkpoints["retired"] {
		t.Fatal(got.Certificates)
	}
	if len(got.Retirements) != 1 || got.Retirements[0] != s.retirements[29] {
		t.Fatal(got.Retirements)
	}
}

func TestArchiveUngrantedCancellation(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership = true
	s := newTransactions()
	owner := Origin{Member: 1, Epoch: id.Epoch, Generation: "pg"}
	s.readiness[1] = Readiness{Origin: owner, Ready: true, EvidenceVersion: 1}
	proof := [32]byte{1}
	reg := TransactionRequest{Operation: RegisterTransaction, Origin: owner, Intent: [32]byte{2},
		Key: TransactionKey{Scope: TransactionScope{Database: "db", Principal: "test"}, Key: "owned"}}
	reg.CancellationCommitment = CancellationCommitment(id.Cluster, reg.Key, owner, proof)
	out, code, _ := s.transition(id, 1, reg)
	if code != "" {
		t.Fatal(code)
	}
	cancel := TransactionRequest{Operation: CancelUngrantedRegistration, Origin: owner, ID: out.ID, CancellationProof: proof}
	final, code, _ := s.transition(id, 2, cancel)
	if code != "" {
		t.Fatal(code)
	}
	recordAt := func(i uint64, name string, req TransactionRequest, result TransactionOutcome) record {
		data, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		c := Command{ID: CommandID(name), Type: transactionCommand, Value: string(data)}
		c.Envelope.Cluster = id.Cluster
		return record{command: c, result: Result{ID: c.ID, Index: i, Term: 1, Transaction: &result}}
	}
	s.retirement = RetiredPrefix{Index: 3, Through: 1, Epoch: id.Epoch, Database: "db", Checkpoint: strings.Repeat("a", 64)}
	s.archiveAnchor.Root = strings.Repeat("b", 64)
	commands := map[CommandID]record{"register": recordAt(1, "register", reg, out), "cancel": recordAt(2, "cancel", cancel, final)}
	manifest, raw, err := captureArchiveDelta(id, s, commands, 3)
	if err != nil || manifest.Segment.Transactions != 1 {
		t.Fatal(manifest, err)
	}
	segment, err := decodeDeltaPayload(raw)
	if err != nil || segment.Transactions[0].TransactionOutcome != final {
		t.Fatal(segment, err)
	}
	cancel.CancellationProof[0]++
	commands["cancel"] = recordAt(2, "cancel", cancel, final)
	if _, _, err := captureArchiveDelta(id, s, commands, 3); err == nil {
		t.Fatal("принята отмена с изменённым доказательством")
	}
}
