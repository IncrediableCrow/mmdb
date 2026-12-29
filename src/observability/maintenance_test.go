package observability

import (
	"strings"
	"testing"
	"time"
)

func TestMaintenanceLabels(t *testing.T) {
	r := New()
	for _, s := range strings.Fields("retention_soft_gate retention_drain checkpoint_capture checkpoint_copy checkpoint_validation checkpoint_adopt retirement archive_build archive_holder_ack archive_activation recovery_publish retention_first_permission retention_first_ack") {
		if r.instrument(Stages, s) == nil {
			t.Fatal(s)
		}
		r.Observe(s, time.Millisecond)
	}
	r.Add(MaintenanceEvents, "delta_reclose", 1)
	r.Add(MaintenanceEvents, "unbounded_dummy", 1)
	text := string(r.render())
	if !strings.Contains(text, `mmdb_maintenance_events_total{reason="delta_reclose"} 1`) || strings.Contains(text, "unbounded_dummy") {
		t.Fatal("метки обслуживания")
	}
}
