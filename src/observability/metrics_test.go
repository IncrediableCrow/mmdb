package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSamplesAndFixedCardinality(t *testing.T) {
	r := New()
	before := string(r.render())
	for i := 0; i < 1000; i++ {
		r.Add(AdmissionRefusals, fmt.Sprintf("external-secret-%d", i), 1)
	}
	r.Add(AdmissionRefusals, "maintenance_authority", 1)
	r.Add(AdmissionRefusals, "origin_changed", 2)
	r.Add(AdmissionRefusals, "delivery_pending", 3)
	r.Observe("admission", time.Millisecond)
	r.Observe("admission", 2*time.Millisecond)
	sample := Sample{}
	sample.Set("release_position", "Local RELEASE position.", 23)
	r.Publish(sample, false)
	sample.Set("release_position", "Local RELEASE position.", 42)
	after := string(r.render())
	if strings.Contains(after, "external-secret") || strings.Count(after, "mmdb_admission_refusals_total{") != strings.Count(before, "mmdb_admission_refusals_total{") {
		t.Fatal("нарушена фиксированная cardinality")
	}
	for _, l := range []string{
		"mmdb_release_position 23",
		"mmdb_admission_refusals_total{reason=\"other\"} 1000",
		"mmdb_admission_refusals_total{reason=\"maintenance_authority\"} 1",
		"mmdb_admission_refusals_total{reason=\"origin_changed\"} 2",
		"mmdb_admission_refusals_total{reason=\"delivery_pending\"} 3",
		"mmdb_transaction_stage_duration_seconds_bucket{stage=\"admission\",le=\"0.001\"} 1",
		"mmdb_transaction_stage_duration_seconds_count{stage=\"admission\"} 2",
	} {
		if !strings.Contains(after, l+"\n") {
			t.Fatalf("отсутствует %s", l)
		}
	}
	fresh := r.Diagnostic()
	if fresh.Authoritative || fresh.Values["mmdb_release_position"] != 23 || fresh.Sources[1].Available || fresh.Sources[1].AgeSeconds != nil {
		t.Fatal(fresh)
	}
	old, _ := r.gauges(time.Now().Add(localTTL + time.Second))
	if _, ok := old["mmdb_release_position"]; ok || old["mmdb_local_observation_available"].value != 0 {
		t.Fatal("устаревшая метрика издана", old)
	}
	if reset := string(New().render()); !strings.Contains(reset, "mmdb_admission_refusals_total{reason=\"other\"} 0") {
		t.Fatal("counter пережил новый процесс")
	}
}

type blockedWriter struct {
	*httptest.ResponseRecorder
	entered chan<- struct{}
	done    <-chan struct{}
}

func (w blockedWriter) Write(body []byte) (int, error) {
	w.entered <- struct{}{}
	<-w.done
	return w.ResponseRecorder.Write(body)
}

func TestScrapeCapacityAndIsolation(t *testing.T) {
	r := New()
	handler := r.handler()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() { close(release); wg.Wait() })
	for range 2 {
		wg.Go(func() {
			w := blockedWriter{httptest.NewRecorder(), entered, release}
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		})
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("scrape не дошёл до записи")
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatal(w.Code)
	}
	r.Add(AppliedDecisions, "commit", 1)
	if n := r.instrument(AppliedDecisions, "commit").count.Load(); n != 1 {
		t.Fatal(n)
	}
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/diagnostics", nil))
}

func TestListenerDisconnectAndShutdown(t *testing.T) {
	disabled, stop, err := Start(Config{})
	stop()
	if disabled != nil || err != nil {
		t.Fatal(disabled, err)
	}
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := uint16(reserved.Addr().(*net.TCPAddr).Port)
	cfg := Config{Enabled: true, Port: port}
	refused, cancel, err := Start(cfg)
	cancel()
	if err == nil || refused != nil {
		t.Fatal("занятый порт не отклонён")
	}
	reserved.Close()
	r, closeServer, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeServer()
	r.Publish(Sample{}, false)
	ctx, cancelTest := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelTest()
	for range 12 {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", cfg.Address())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(conn, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
		_ = conn.Close()
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+cfg.Address()+"/diagnostics", nil)
	// Отключившиеся клиенты могут временно занимать оба scrape slots.
	// Проверяем освобождение slots, не требуя немедленного HTTP 200.
	for {
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode == http.StatusServiceUnavailable {
			_ = res.Body.Close()
			select {
			case <-ctx.Done():
				t.Fatal("scrape slots не освободились после отключения клиентов")
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		var report Diagnostic
		err = json.NewDecoder(res.Body).Decode(&report)
		_ = res.Body.Close()
		if res.StatusCode != http.StatusOK || err != nil || report.Version != 1 || report.Authoritative || report.Values["mmdb_runtime_up"] != 1 {
			t.Fatal(res.StatusCode, report, err)
		}
		break
	}
}

func BenchmarkRender(b *testing.B) {
	r := New()
	b.ReportAllocs()
	for range b.N {
		_ = r.render()
	}
}
