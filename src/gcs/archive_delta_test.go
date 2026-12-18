package gcs

import (
	"strings"
	"testing"
)

func TestVerifiedArchiveAnchor(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	state := newTransactions()
	digest := strings.Repeat("a", 64)
	state.activeArchive = OutcomeArchivePublication{Manifest: OutcomeArchiveManifest{Version: 1, Digest: digest}, PublishedIndex: 5}
	state.archiveRetirementIndex = 8
	a, b := Origin{1, id.Epoch, "pg-a"}, Origin{2, id.Epoch, "pg-b"}
	for _, o := range []Origin{a, b} {
		state.readiness[o.Member] = Readiness{Origin: o, Ready: true, EvidenceVersion: 1}
	}
	proof := []Readiness{state.readiness[1], state.readiness[2]}
	q := TransactionRequest{Operation: RecordArchiveAnchor, Origin: a,
		Lifecycle: &LifecycleRequest{ID: "archive-anchor", Through: 5, Checkpoint: digest, Health: proof}}
	if _, code, changed := state.recordArchiveAnchor(id, 9, q); code != "archive_anchor_prerequisites" || changed {
		t.Fatal("anchor принят без копий", code)
	}
	for i := range proof {
		proof[i].ArchiveDigest = digest
	}
	q.Lifecycle.Through++
	if _, code, changed := state.recordArchiveAnchor(id, 9, q); code != "archive_anchor_publication" || changed {
		t.Fatal("anchor принят для другой publication", code)
	}
	q.Lifecycle.Through--
	if _, code, changed := state.recordArchiveAnchor(id, 9, q); code != "" || !changed {
		t.Fatal("подтверждённый anchor отклонён", code)
	}
	anchor := state.archiveAnchor
	if anchor.Publication != state.activeArchive || anchor.Index != 9 || !shaTextDigest(anchor.Root) {
		t.Fatal(anchor)
	}
	if _, code, changed := state.recordArchiveAnchor(id, 10, q); code != "" || changed || state.archiveAnchor != anchor {
		t.Fatal("повтор изменил anchor", code)
	}
	state.activeArchive.PublishedIndex++
	q.Lifecycle.Through++
	if _, code, changed := state.recordArchiveAnchor(id, 10, q); code == "" || changed {
		t.Fatal("замена anchor принята", code)
	}
}
