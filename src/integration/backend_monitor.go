package integration

import (
	"errors"
	"mmdb/src/observability"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Каталог уже защищён privateIPC и runtime.lock. Не удаляем чужие файлы.
func (r *cluster) monitorBackend(m *memberRuntime) {
	path := filepath.Join(r.c.socketDir(m.spec), "adapter.d")
	if st, err := os.Lstat(path); err == nil && st.Mode()&os.ModeSocket != 0 {
		_ = os.Remove(path)
	}
	c, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		r.log.Warn("backend_monitor_unavailable", "member", m.spec.ID)
		return
	}
	defer os.Remove(path)
	defer c.Close()
	detailed := os.Getenv("MMDB_BACKEND_TRACE") == "1"
	// Приём освобождает очередь ядра отдельно от JSON и журнала.
	type packet struct {
		n    int
		data [512]byte
	}
	packets := make(chan packet, 512)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for frame := range packets {
			e, ok := r.metrics.Backend(string(frame.data[:frame.n]))
			if ok && (detailed || e.Event == "error") {
				role := "unknown"
				if node := m.node.Load(); node != nil {
					if o := node.Observation(); o != nil && time.Since(o.At) < 5*time.Second && o.Raft.Leader != 0 {
						role = o.Raft.Role
					}
				}
				r.log.Info("backend_boundary", "member", m.spec.ID, "observed_role", role, "event", e)
			}
		}
	}()
	defer func() { close(packets); <-done }()
	var frame packet
	for r.ctx.Err() == nil {
		if c.SetReadDeadline(time.Now().Add(time.Second)) != nil {
			return
		}
		n, err := c.Read(frame.data[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			return
		}
		frame.n = n
		select {
		case packets <- frame:
		default:
			r.metrics.Add(observability.BackendLoss, "consumer", 1)
		}
	}
}
