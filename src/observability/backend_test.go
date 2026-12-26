package observability

import (
	"strings"
	"testing"
)

func TestBackendBoundaries(t *testing.T) {
	r := New()
	const ids = " 123 11 22 3 0 0 0 0 0 0 0 0 1500 1000 2"
	e, ok := r.Backend("1 error guard_missing guard_missing 57P03" + ids)
	if !ok || e.Attempt != 3 || e.Allocation != 0 || e.StageUS != 1000 {
		t.Fatal(e)
	}
	if _, ok = r.Backend("1 error customer_secret none 57P03" + ids); ok {
		t.Fatal("неотфильтрованный label")
	}
	got := string(r.render())
	for _, part := range []string{`mmdb_backend_refusals_total{stage="guard_missing"} 1`, `mmdb_backend_event_losses_total{cause="send"} 2`, `mmdb_backend_event_losses_total{cause="invalid"} 1`, `mmdb_transaction_stage_duration_seconds_count{stage="guard_missing"} 1`} {
		if !strings.Contains(got, part) {
			t.Error(part)
		}
	}
	if strings.Contains(got, "customer_secret") || r.Diagnostic().Values["mmdb_backend_errors_total.57P03"] != 1 {
		t.Fatal("диагностика")
	}
}

func TestInsertEvidence(t *testing.T) {
	r := New()
	const ids = " 00000 123 11 22 3 0 0 0 0 0 0 0 0 1500 1000 0"
	for _, reason := range []string{"attempt", "fallback", "negative", "accepted", "mismatch"} {
		e, ok := r.Backend("1 insert executor " + reason + ids)
		if !ok || e.Insert != reason || r.Diagnostic().Values["mmdb_insert_certification_total."+reason] != 1 {
			t.Fatal(reason)
		}
	}
	if _, ok := r.Backend("1 insert executor user_input" + ids); ok || strings.Contains(string(r.render()), "user_input") {
		t.Fatal("произвольная метка")
	}
	if !strings.Contains(string(r.render()), "mmdb_transaction_stage_duration_seconds_count{stage=\"executor\"} 0") {
		t.Fatal("события INSERT изменили число интервалов")
	}
}
