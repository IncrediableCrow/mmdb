package gcs

import (
	"testing"

	"mmdb/protocol"
)

func TestRefreshRetentionAfterMembershipChange(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 21, Voters: [3]protocol.MemberID{1, 2, 4}, DynamicMembership: true, DevelopmentCapacity: true}
	s := newTransactions()
	s.floor, s.sequence, s.materialFloor = 2, 2, 2
	s.retirement = RetiredPrefix{Operation: "original", Checkpoint: "old", Database: "probe", Epoch: 11, Index: 20, Through: 2, MWSBytes: 120}
	s.retirements[20] = s.retirement
	s.activeArchive.Manifest.Version, s.activeArchive.Manifest.Through = 2, 1
	s.deltaAgreement = ArchiveDeltaAgreement{AgreedIndex: 21, Manifest: ArchiveDeltaManifest{Segment: OutcomeArchiveManifest{Epoch: 11}}}
	c := CertifiedCheckpoint{Manifest: CheckpointManifest{ID: "fresh", Version: 3, Position: 2, Epoch: id.Epoch, Database: "probe", TailStart: 3},
		CertifiedIndex: 30, AvailableIndex: 31}
	for i, member := range id.Voters {
		origin := Origin{Member: member, Epoch: id.Epoch, Generation: "current"}
		s.readiness[member] = Readiness{Origin: origin, Ready: true, EvidenceVersion: 1, Watermark: 2}
		s.baselines[member] = retentionBaseline{origin, c.Manifest.ID, c.Manifest.Position}
		c.Copies[i] = origin
	}
	s.checkpoints[c.Manifest.ID] = c
	request := TransactionRequest{Operation: RefreshRetention, Origin: c.Copies[0],
		Lifecycle: &LifecycleRequest{ID: "refresh", Database: "probe", Checkpoint: c.Manifest.ID, Through: 2}}
	s.pins["active"] = RecoveryPin{Checkpoint: "fresh", Certified: true, TailStart: 2}
	if _, code, _ := s.retentionTransition(id, 32, request, false); code != "retention_pin" {
		t.Fatal(code)
	}
	delete(s.pins, "active")
	stale := c
	stale.Copies[1].Epoch, stale.Copies[2].Epoch = 11, 11
	stale.Copies[1].Generation, stale.Copies[2].Generation = "retired", "retired"
	s.checkpoints[c.Manifest.ID] = stale
	if _, code, _ := s.retentionTransition(id, 32, request, false); code != "retention_copies" {
		t.Fatal(code)
	}
	s.checkpoints[c.Manifest.ID] = c
	if _, code, changed := s.retentionTransition(id, 32, request, false); code != "" || !changed {
		t.Fatal(code, changed)
	}
	if s.materialFloor != 2 || s.retirement.Index != 32 || s.retirement.Epoch != id.Epoch ||
		s.retirement.MWSBytes != 120 || s.deltaAgreement != (ArchiveDeltaAgreement{}) ||
		s.activeArchive.Manifest.Through != 1 || s.retirements[20].Operation != "original" {
		t.Fatal(s.retirement, s.deltaAgreement, s.activeArchive)
	}
	if ledger := selectCheckpointLedger(s); len(ledger.Retirements) != 0 {
		t.Fatal("в delta попала прежняя граница с той же Through", ledger)
	}
	if _, code, _ := s.retentionTransition(id, 33, request, false); code != "retention_refresh_scope" {
		t.Fatal(code)
	}
}
