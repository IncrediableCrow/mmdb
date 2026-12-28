package main

import (
	"mmdb/src/gcs"
	"testing"
)

func TestExactOutcome(t *testing.T) {
	origin := gcs.Origin{Member: 1, Epoch: 1, Generation: "one"}
	d := gcs.TransactionOutcome{ID: "first", Decision: gcs.Abort, DecisionIndex: 18, Released: true, Reason: "REVOKED", Grant: gcs.GrantToken{ID: "first", Index: 12, Origin: origin}}
	d.SplitFloor.Execution = gcs.ExecutionToken{Allocation: 10, Owner: origin}
	if classifyOutcome(d, "first", 12, 10).Outcome != "ABORT_CONFIRMED" {
		t.Fatal("отзыв без sequence")
	}
	for _, got := range []resolution{classifyOutcome(d, "second", 12, 10), classifyOutcome(d, "first", 11, 10), classifyOutcome(d, "first", 12, 9)} {
		if got != (resolution{Outcome: "UNRESOLVED"}) {
			t.Fatal(got)
		}
	}
	d.Decision = gcs.Commit
	d.Sequence = 3
	d.Released = false
	d.Reason = ""
	if r := classifyOutcome(d, "first", 12, 10); r.Outcome != "COMMIT_CONFIRMED" || r.Released {
		t.Fatal(r)
	}
}
