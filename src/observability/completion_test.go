package observability

import "testing"

func TestCompletionTimingBinding(t *testing.T) {
	r := New()
	r.CompletionReleased(0, 54)
	r.CompletionReleased(0, 60)
	r.CompletionACK(0, 54)
	r.CompletionClosed(0, 54)
	r.CompletionACK(0, 60)
	r.CompletionACK(0, 60)
	r.CompletionClosed(0, 60)
	r.CompletionClosed(0, 60)
	for _, stage := range []string{"release_to_ack_ipc", "ack_ipc_to_close"} {
		v := r.instrument(Stages, stage)
		n := v.count.Load()
		for i := range v.bins {
			n += v.bins[i].Load()
		}
		if n != 1 {
			t.Fatal(stage)
		}
	}
	r.Worker(1)
	if r.Diagnostic().Values["mmdb_completion_workers_active"] != 1 {
		t.Fatal("worker")
	}
	r.Worker(-1)
	r.Add(CompletionEvents, "reuse", 2)
	if d := r.Diagnostic(); d.Values["mmdb_completion_workers_active"] != 0 || d.Values["mmdb_completion_events_total.reuse"] != 2 {
		t.Fatal("диагностика")
	}
}
