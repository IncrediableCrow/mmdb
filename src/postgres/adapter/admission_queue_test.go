package adapter

import (
	"bufio"
	"context"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mmdb/src/gcs"
	"mmdb/src/observability"
)

func TestBoundedAdmissionFIFO(t *testing.T) {
	for _, n := range []int{8, 16, 32, 64} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			for _, drop := range []int{0, n / 2, n - 1} {
				p := &Probe{AdmissionCapacity: n, Metrics: observability.New()}
				line := make([]*ticket, n)
				for i := range line {
					line[i] = p.enqueue()
					if line[i] == nil {
						t.Fatal(i)
					}
				}
				if p.enqueue() != nil {
					t.Fatal("переполнение")
				}
				p.leave(line[drop])
				for i, w := range line {
					if i == drop {
						continue
					}
					select {
					case <-w.turn:
					default:
						t.Fatal("пропуск головы", i)
					}
					for j := i + 1; j < len(line); j++ {
						select {
						case <-line[j].turn:
							t.Fatal("обгон", j)
						default:
						}
					}
					p.leave(w)
				}
				d := p.Metrics.Diagnostic().Values
				if len(p.queue.line) != 0 || d["mmdb_admission_queue_depth"] != 0 || d["mmdb_admission_queue_events_total.dequeued"] != float64(n) {
					t.Fatal(d)
				}
			}
		})
	}
}

func TestAdmissionHandoffRace(t *testing.T) {
	p := &Probe{AdmissionCapacity: 8}
	var wg sync.WaitGroup
	var active atomic.Int32
	for i := 0; i < 512; i++ {
		wg.Go(func() {
			w := p.enqueue()
			if w == nil {
				return
			}
			defer p.leave(w)
			<-w.turn
			if active.Add(1) != 1 {
				t.Error("две головы")
			}
			p.queue.next ^= 1
			active.Add(-1)
		})
	}
	wg.Wait()
	if len(p.queue.line) > 0 {
		t.Fatal("очередь не пуста")
	}
}

func TestAdmissionPeerAndBudget(t *testing.T) {
	for _, mode := range []string{"eof", "decline", "cancel", "timeout", "handoff", "overflow"} {
		t.Run(mode, func(t *testing.T) {
			addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "q"), Net: "unix"}
			l, err := net.ListenUnix("unix", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			peer, err := net.DialUnix("unix", nil, addr)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			c, err := l.AcceptUnix()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			p := &Probe{AdmissionCapacity: 2, Metrics: observability.New()}
			first := p.enqueue()
			if mode == "overflow" {
				p.AdmissionCapacity = 1
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			done := make(chan bool, 1)
			go func() { _, ok := p.queuedReserve(ctx, c, nil, gcs.ExecutionToken{}, 0); done <- ok }()
			if mode != "overflow" {
				deadline := time.Now().Add(time.Second)
				for p.Metrics.Diagnostic().Values["mmdb_admission_queue_depth"] != 2 {
					if time.Now().After(deadline) {
						t.Fatal("не поставлен в очередь")
					}
					time.Sleep(time.Millisecond)
				}
			}
			label := "cancelled"
			switch mode {
			case "decline":
				if _, err := peer.Write([]byte("DECLINE_OPEN\n")); err != nil {
					t.Fatal(err)
				}
			case "eof":
				peer.Close()
			case "cancel":
				cancel()
			case "handoff":
				cancel()
				p.leave(first)
			case "overflow":
				label = "overflow"
			case "timeout":
				label = "timeout"
			}
			select {
			case ok := <-done:
				if ok {
					t.Fatal("выдано право")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("зависание")
			}
			p.leave(first)
			if len(p.queue.line) != 0 || p.Metrics.Diagnostic().Values["mmdb_admission_queue_events_total."+label] != 1 {
				t.Fatal(mode)
			}
		})
	}
}

func TestAdmissionConfiguration(t *testing.T) {
	for _, bad := range []string{"0", "-1", "65", "x"} {
		if _, _, e := AdmissionConfig(bad, "event"); e == nil {
			t.Fatal(bad)
		}
	}
	if _, _, e := AdmissionConfig("8", "other"); e == nil {
		t.Fatal("режим")
	}
	for _, mode := range []string{"legacy", "event", "poll"} {
		n, poll, e := AdmissionConfig("16", mode)
		if e != nil || poll != (mode == "poll") || mode == "legacy" && n != 0 || mode != "legacy" && n != 16 {
			t.Fatal(mode)
		}
	}
}

func TestBusyReserveDoesNotStealIntent(t *testing.T) {
	p := &Probe{Metrics: observability.New()}
	for _, state := range []uint32{1, 2, 3} {
		p.executionReserveState[0].Store(state)
		pending := executionReserve{token: gcs.ExecutionToken{Domain: 1, Intent: [32]byte{4}}, previous: 22}
		p.executionReserves[0] = pending
		if _, e := p.reserveExecution(context.Background(), nil, gcs.ExecutionToken{Domain: 1}, 0, true); e == nil || p.executionReserves[0] != pending || p.executionReserveState[0].Load() != state {
			t.Fatal(state)
		}
	}
	if p.Metrics.Diagnostic().Values["mmdb_reserve_domain_1_total.pending_unknown"] != 2 {
		t.Fatal("классификация")
	}
}

func BenchmarkAdmissionCapacity(b *testing.B) {
	for _, n := range []int{8, 16, 32, 64} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			p := &Probe{AdmissionCapacity: n}
			// При одновременном приходе 16 клиентов, без освобождения головы.
			var rejected int
			b.ReportAllocs()
			for range b.N {
				for range 16 {
					if p.enqueue() == nil {
						rejected++
					}
				}
				for len(p.queue.line) > 0 {
					p.leave(p.queue.line[0])
				}
			}
			b.ReportMetric(float64(rejected)/float64(b.N), "rejected/burst")
		})
	}
}

func TestAbortAfterFailedReadReply(t *testing.T) {
	for _, tc := range []struct {
		frame string
		want  bool
	}{
		{"AFTER_ABORT 952\n", true}, {"AFTER_ABORT 951\n", false}, {"AFTER_ABORT 952", false},
		{"", false}, {"READ 0\nAFTER_ABORT 952\n", false}, {"DECLINE_OPEN\n", false},
	} {
		l, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "a"), Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		peer, err := net.DialUnix("unix", nil, l.Addr().(*net.UnixAddr))
		if err != nil {
			t.Fatal(err)
		}
		conn, err := l.AcceptUnix()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = peer.Write([]byte(tc.frame)); err != nil {
			t.Fatal(err)
		}
		peer.Close()
		if _, err = conn.Write([]byte("P9/1 EXEC_READ 832 8\n")); err == nil {
			t.Fatal("ожидалась ошибка записи")
		}
		got := readAbortAfterFailedReply(conn, bufio.NewReader(conn), time.Now().Add(time.Second), 952)
		conn.Close()
		l.Close()
		if got != tc.want {
			t.Fatalf("frame=%q got=%t", tc.frame, got)
		}
	}
}
