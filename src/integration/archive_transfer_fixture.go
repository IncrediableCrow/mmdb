//go:build mmdb_archive_transfer_fixture

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
)

// Fixture удерживает ответ после проверки содержимого, не блокируя Raft.
func (p *peerNetwork) waitArchiveTransferFixture(ctx context.Context, digest string) error {
	path := os.Getenv("MMDB_TEST_ARCHIVE_TRANSFER_GATE")
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	p.r.log.Info("archive_transfer_fixture_wait", "digest", digest)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
				p.r.log.Info("archive_transfer_fixture_resume", "digest", digest)
				return nil
			} else if err != nil {
				return err
			}
		}
	}
}

func archiveReplayUnavailableFixture() bool {
	path := os.Getenv("MMDB_TEST_ARCHIVE_REPLAY_GATE")
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

// Fixture останавливает получателя после fsync сегмента и до передачи MsgSnap в Raft.
func (p *peerNetwork) waitStagedArchiveFixture(ctx context.Context, digest string) error {
	path := os.Getenv("MMDB_TEST_ARCHIVE_STAGED_GATE")
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	p.r.log.Info("archive_staged_cut", "digest", digest)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
				return nil
			} else if err != nil {
				return err
			}
		}
	}
}

// archiveProcessCut убивает только процесс изолированного fixture.
func (r *cluster) archiveProcessCut(m *memberRuntime, phase string) {
	if phase == "ready.publication.open" {
		// Пауза удерживает callback восстановления. Raft и apply
		// продолжают работу, пока fixture изолирует текущего лидера.
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		_ = r.waitArchiveFixture(ctx, m, "MMDB_TEST_READY_PUBLICATION_GATES")
		r.observeStaleAuthorityFixture(ctx, m)
	}
	dir := os.Getenv("MMDB_TEST_ARCHIVE_PROCESS_CUTS")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, strconv.FormatUint(uint64(m.spec.ID), 10))
	raw, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(raw)) != phase {
		return
	}
	if err := os.Remove(path); err != nil {
		return
	}
	var committed, applied uint64
	if n := m.node.Load(); n != nil {
		status := n.Status()
		committed, applied = status.Committed, status.Applied
	}
	r.log.Info("archive_process_cut", "boundary", phase, "member", m.spec.ID, "committed", committed, "applied", applied)
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
}

// Fixture подаёт сохранённый серверный token в обычную проверку GCS
// после замены authority. Клиент PostgreSQL не получает этот интерфейс.
func (r *cluster) observeStaleAuthorityFixture(ctx context.Context, m *memberRuntime) {
	dir := os.Getenv("MMDB_TEST_STALE_EXECUTION_GATES")
	if dir == "" {
		return
	}
	path := filepath.Join(dir, strconv.FormatUint(uint64(m.spec.ID), 10))
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var saved struct {
		Token gcs.ExecutionToken
		Floor uint64
	}
	if err := json.Unmarshal(raw, &saved); err != nil || saved.Token.Owner.Member != m.spec.ID {
		r.log.Info("stale_execution_fixture_invalid", "member", m.spec.ID)
		return
	}
	node := m.node.Load()
	if node == nil {
		return
	}
	_, err = node.ReadExecutionAuthority(ctx, protocol.ClusterID(r.c.Cluster), saved.Token, saved.Floor)
	r.log.Info("stale_execution_fixture", "member", m.spec.ID, "epoch", saved.Token.Owner.Epoch,
		"generation", saved.Token.Owner.Generation, "runtime", saved.Token.Runtime,
		"allocation", saved.Token.Allocation, "error", err)
}

// Fixture задерживает rebuild конкретного участника, сохраняя quorum пары.
func (r *cluster) waitArchiveIndexFixture(ctx context.Context, m *memberRuntime) error {
	return r.waitArchiveFixture(ctx, m, "MMDB_TEST_ARCHIVE_INDEX_GATES")
}

func (r *cluster) waitRecoveryCursorFixture(ctx context.Context, m *memberRuntime) error {
	return r.waitArchiveFixture(ctx, m, "MMDB_TEST_RECOVERY_CURSOR_GATES")
}

func (r *cluster) waitArchiveFixture(ctx context.Context, m *memberRuntime, key string) error {
	dir := os.Getenv(key)
	if dir == "" {
		return nil
	}
	path := filepath.Join(dir, strconv.FormatUint(uint64(m.spec.ID), 10))
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	r.log.Info("archive_index_fixture_start", "member", m.spec.ID)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
				r.log.Info("archive_index_fixture_resume", "member", m.spec.ID)
				return nil
			} else if err != nil {
				return err
			}
		}
	}
}

func archiveDeriveUnavailableFixture() bool {
	path := os.Getenv("MMDB_TEST_ARCHIVE_REPLAY_GATE")
	if path == "" {
		return false
	}
	_, err := os.Stat(path + ".deny-derive")
	return err == nil
}

// Первая часть HTTP body ещё не является локальным архивом.
func (p *peerNetwork) readSnapshotArchiveBody(r io.Reader, limit int64) ([]byte, error) {
	limited := io.LimitReader(r, limit)
	var first [1]byte
	if _, err := io.ReadFull(limited, first[:]); err != nil {
		return nil, err
	}
	p.r.archiveProcessCut(p.self, "snapshot.transfer")
	rest, err := io.ReadAll(limited)
	return append(first[:], rest...), err
}

func (p *peerNetwork) archiveLeaderFixture() {
	dir := os.Getenv("MMDB_TEST_ARCHIVE_LEADER_GATES")
	n := p.self.node.Load()
	if dir == "" || n == nil || n.Status().Role != "StateLeader" {
		return
	}
	path := filepath.Join(dir, strconv.FormatUint(uint64(p.self.spec.ID), 10))
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	target, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || os.Remove(path) != nil {
		return
	}
	ctx, cancel := context.WithTimeout(p.r.ctx, p.r.c.timeout())
	defer cancel()
	if n.TransferArchiveFixtureLeader(ctx, target) == nil {
		p.r.log.Info("archive_fixture_leader_transfer", "target", target)
	}
}

// archiveIndexMemory снимает показатели только в изолированном fixture.
func (r *cluster) archiveIndexMemory(m *memberRuntime, phase string) {
	if os.Getenv("MMDB_TEST_ARCHIVE_INDEX_MEMORY") != "1" {
		return
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	args := []any{"member", m.spec.ID, "phase", phase, "heap_alloc", ms.HeapAlloc,
		"heap_inuse", ms.HeapInuse, "heap_sys", ms.HeapSys, "total_alloc", ms.TotalAlloc, "gc", ms.NumGC}
	if raw, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			name, data, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			switch name {
			case "VmRSS", "VmHWM", "RssAnon", "RssFile", "VmSize":
				args = append(args, name, strings.TrimSpace(data))
			}
		}
	}
	r.log.Info("archive_index_memory", args...)
}
