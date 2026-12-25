package integration

import (
	"errors"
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
	var frame [512]byte
	for r.ctx.Err() == nil {
		if c.SetReadDeadline(time.Now().Add(time.Second)) != nil {
			return
		}
		n, err := c.Read(frame[:])
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		if err != nil {
			return
		}
		e, ok := r.metrics.Backend(string(frame[:n]))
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
}
