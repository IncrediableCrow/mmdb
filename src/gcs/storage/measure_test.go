package storage

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mmdb/src/gcs"
)

func disks(t testing.TB, dir string) (logical, allocated int64) {
	t.Helper()
	items, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		info, err := item.Info()
		if err != nil {
			t.Fatal(err)
		}
		logical += info.Size()
		allocated += info.Sys().(*syscall.Stat_t).Blocks * 512
	}
	return
}

func percentile(input []time.Duration, p float64) time.Duration {
	if len(input) == 0 {
		return 0
	}
	data := slices.Clone(input)
	slices.Sort(data)
	return data[max(0, int(math.Ceil(float64(len(data))*p))-1)]
}

func TestDurableStorageStorageMeasurements(t *testing.T) {
	if os.Getenv("MMDB_P3_MEASURE") != "1" {
		t.Skip("отдельная диагностическая матрица")
	}
	for _, kind := range candidates {
		for _, size := range []int{128, 1024, 16384, 65536, 262144, 524288, 1048576} {
			t.Run(fmt.Sprintf("%s/%d", kind, size), func(t *testing.T) {
				var samples, syncSamples, restart []time.Duration
				var peak, fileBytes, allocated, appBytes int64
				payload := bytes.Repeat([]byte("x"), size)
				for repeat := 0; repeat < 3; repeat++ {
					dir := t.TempDir()
					store := create(t, dir, kind)
					var syncStart time.Time
					store.Close()
					store, err := open(dir, kind, false, func(phase string) error {
						switch phase {
						case "image.written", "segment.written", "manifest.written", "bolt.before-commit", "bolt-anchor.written":
							syncStart = time.Now()
						case "image.synced", "segment.synced", "manifest.synced", "bolt.committed", "bolt-anchor.synced":
							syncSamples = append(syncSamples, time.Since(syncStart))
						}
						if phase == "image.written" || phase == "manifest.written" || phase == "bolt-anchor.written" {
							visible, _ := disks(t, dir)
							peak = max(peak, visible)
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					for i := uint64(1); i <= 10; i++ {
						start := time.Now()
						save(t, store, gcs.Batch{HardState: hard(1, 1, i), MustSync: true, Entries: []*pb.Entry{logEntry(i, 1, payload)}})
						samples = append(samples, time.Since(start))
						fileBytes, allocated = disks(t, dir)
						peak = max(peak, fileBytes)
						appBytes += int64(size)
					}
					store.Close()
					start := time.Now()
					store = reopen(t, dir, kind)
					restart = append(restart, time.Since(start))
					offsets(t, store, 10, 10)
					store.Close()
				}
				t.Logf("MEASURE backend=%s bytes=%d n=%d save_p50=%s save_p95=%s sync_boundary_p50=%s restart_p50=%s final_bytes=%d allocated=%d peak=%d input_bytes=%d",
					kind, size, len(samples), percentile(samples, .50), percentile(samples, .95), percentile(syncSamples, .50), percentile(restart, .50), fileBytes, allocated, peak, appBytes)
			})
		}
	}
}

func TestDurableStorageCompactionWorkload(t *testing.T) {
	if os.Getenv("MMDB_P3_MEASURE") != "1" {
		t.Skip("отдельная диагностическая матрица")
	}
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			c := newCluster(t, kind)
			c.leader(1)
			var startHeap, endHeap runtime.MemStats
			runtime.ReadMemStats(&startHeap)
			begin := time.Now()
			for cycle := 0; cycle < 3; cycle++ {
				elapsed := time.Now()
				for offset := 0; offset < 80; offset++ {
					cmd := probe(fmt.Sprintf("cycle-%d-command-%d", cycle, offset))
					c.submit(1, cmd)
					c.until([]uint64{1}, func() bool { return c.seen(1, cmd) })
				}
				c.until(nil, func() bool { return c.nodes[1].Status().PendingAppend == 0 })
				dir := filepath.Join(c.root, "1")
				before, _ := disks(t, dir)
				compactAt := time.Now()
				if err := c.nodes[1].Compact(c.ctx); err != nil {
					t.Fatal(err)
				}
				compact := time.Since(compactAt)
				after, allocated := disks(t, dir)
				snap, _ := c.stores[1].Snapshot()
				c.net.mu.Lock()
				queue := c.net.peak
				c.net.mu.Unlock()
				t.Logf("CYCLE backend=%s cycle=%d metadata_records=%d elapsed=%s compact=%s before=%d after=%d allocated=%d snapshot=%d transport_peak=%d",
					kind, cycle+1, (cycle+1)*80, time.Since(elapsed), compact, before, after, allocated, len(snap.GetData()), queue)
			}
			runtime.ReadMemStats(&endHeap)
			t.Logf("WORKLOAD backend=%s commands=240 elapsed=%s heap_before=%d heap_after=%d", kind, time.Since(begin), startHeap.HeapAlloc, endHeap.HeapAlloc)
		})
	}
}

func TestDurableStorageBoltPinnedReader(t *testing.T) {
	if os.Getenv("MMDB_P3_MEASURE") != "1" {
		t.Skip("отдельная диагностическая матрица")
	}
	dir := t.TempDir()
	s := create(t, dir, Bolt)
	defer s.Close()
	reader, err := s.driver.(*boltStore).db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback()
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		done <- s.Save(t.Context(), gcs.Batch{HardState: hard(1, 1, 1), MustSync: true,
			Entries: []*pb.Entry{logEntry(1, 1, bytes.Repeat([]byte("x"), 1<<20))}})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		t.Log("PINNED-READER Save завершён при открытом reader")
	case <-time.After(50 * time.Millisecond):
		if err := reader.Rollback(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("PINNED-READER Save оставался незавершённым при открытом reader; elapsed=%s", time.Since(start))
		case <-time.After(3 * time.Second):
			t.Fatal("Save не возобновился")
		}
	}
}

func TestDurableStorageBatchMeasurements(t *testing.T) {
	if os.Getenv("MMDB_P3_MEASURE") != "1" {
		t.Skip("отдельная диагностическая матрица")
	}
	for _, kind := range candidates {
		t.Run(kind, func(t *testing.T) {
			var times, overwrite []time.Duration
			for run := 0; run < 3; run++ {
				dir := t.TempDir()
				s := create(t, dir, kind)
				data := bytes.Repeat([]byte("x"), 1024)
				for i := uint64(0); i < 10; i++ {
					entries := make([]*pb.Entry, 4)
					for j := range entries {
						entries[j] = logEntry(4*i+uint64(j)+1, 1, data)
					}
					start := time.Now()
					save(t, s, gcs.Batch{HardState: hard(1, 1, i*4+2), Entries: entries, MustSync: true})
					times = append(times, time.Since(start))
				}
				start := time.Now()
				save(t, s, gcs.Batch{HardState: hard(2, 2, 40), Entries: []*pb.Entry{logEntry(39, 2, data), logEntry(40, 2, data)}, MustSync: true})
				overwrite = append(overwrite, time.Since(start))
				offsets(t, s, 40, 40)
				s.Close()
			}
			t.Logf("BATCH backend=%s n=%d p50=%s p95=%s suffix_p50=%s", kind, len(times), percentile(times, .50), percentile(times, .95), percentile(overwrite, .50))
		})
	}
}
