package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"

	"mmdb/src/gcs"
	"mmdb/src/gcs/storage"
)

func (c Config) lockOfflineRuntime() (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(c.Directory, "runtime.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("runtime уже запущен: %w", err)
	}
	return lock, nil
}

// UpgradeOffline меняет только локальную установку. Все участники должны
// находиться в одном административном окне остановки.
func UpgradeOffline(ctx context.Context, old, next Config, hashes [4]string) error {
	return upgradeOffline(ctx, old, next, hashes, true)
}

// CheckOfflineUpgrade проверяет остановленную установку без публикации record.
func CheckOfflineUpgrade(ctx context.Context, old, next Config, hashes [4]string) error {
	return upgradeOffline(ctx, old, next, hashes, false)
}

func upgradeOffline(ctx context.Context, old, next Config, hashes [4]string, publish bool) error {
	if os.Geteuid() == 0 {
		return errors.New("upgrade выполняется непривилегированным владельцем")
	}
	if err := errors.Join(old.Validate(), next.Validate()); err != nil {
		return err
	}
	want := old
	want.Postgres = next.Postgres
	if !reflect.DeepEqual(want, next) {
		return errors.New("upgrade допускает изменение только пути PostgreSQL")
	}
	if old.Postgres == next.Postgres {
		return errors.New("для upgrade требуется отдельный PostgreSQL prefix")
	}
	lock, err := old.lockOfflineRuntime()
	if err != nil {
		return err
	}
	defer lock.Close()

	saved, err := old.readInstallation()
	if err != nil {
		return err
	}
	prior, target := artifact{hashes[0], hashes[1]}, artifact{hashes[2], hashes[3]}
	// Этот scope сохраняет WAL qualification и сервер побайтово.
	if prior.Server != target.Server {
		return errors.New("в этом scope поддерживается только прежний SHA PostgreSQL server")
	}
	actualOld, err := old.artifact()
	if err != nil {
		return fmt.Errorf("проверка прежней установки: %w", err)
	}
	if actualOld != prior {
		return errors.New("прежние хеши не подтверждены")
	}
	actualNext, err := next.artifact()
	if err != nil {
		return fmt.Errorf("проверка новой установки: %w", err)
	}
	if actualNext != target {
		return errors.New("новые хеши не подтверждены")
	}
	for _, m := range old.localMembers() {
		if _, err := os.Lstat(old.memberPath(m, "data/postmaster.pid")); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("PGDATA участника %d не подтверждена как остановленная", m.ID)
		}
	}
	// Повтор после потери ответа сверяет ровно ту же пару артефактов.
	if saved.Version == 1 && reflect.DeepEqual(saved.Config, next) && saved.Artifact == target && saved.Previous == prior {
		return syncPath(old.Directory)
	}
	if !reflect.DeepEqual(saved.Config, old) || saved.Artifact != prior {
		return errors.New("прежняя установка не совпадает с заявленной")
	}
	for _, m := range old.localMembers() {
		load := func(pub gcs.OutcomeArchivePublication) ([]byte, error) {
			return readSnapshotArchiveMaterial(old.memberPath(m, "outcome-archive"), pub)
		}
		if err := storage.ValidateOffline(old.memberPath(m, "raft"), old.id(m), load); err != nil {
			return fmt.Errorf("несовместимое состояние участника %d: %w", m.ID, err)
		}
	}
	if err := probeUpgradeArtifact(ctx, next, target); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !publish {
		return nil
	}
	saved.Version, saved.Previous = 1, prior
	saved.Config, saved.Artifact = next, target
	return publishInstallation(old.Directory, saved)
}

// Проверяем реально загружаемую библиотеку на временной PGDATA.
func probeUpgradeArtifact(ctx context.Context, c Config, target artifact) error {
	stamp, err := c.postgresStamp()
	if err != nil {
		return err
	}
	work, err := os.MkdirTemp(c.Directory, ".upgrade-probe-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	data := filepath.Join(work, "data")
	run := exec.CommandContext(ctx, filepath.Join(c.Postgres, "bin/initdb"), "-D", data, "-A", "trust", "--no-locale", "--no-sync")
	if out, err := run.CombinedOutput(); err != nil {
		return fmt.Errorf("не удалось проверить target initdb: %w: %s", err, out)
	}
	run = exec.CommandContext(ctx, filepath.Join(c.Postgres, "bin/postgres"), "--single", "-D", data,
		"-c", "shared_preload_libraries=mmdb", "-c", "dynamic_shared_memory_type=mmap", "postgres")
	run.Stdin = strings.NewReader(fmt.Sprintf("CREATE EXTENSION mmdb;\nSELECT CASE WHEN (mmdb_build_info()::jsonb) @> jsonb_build_object('client_trial',true,'origin_trial',true,'hook_abi',%d,'postgres_version_num',180004,'patch_set','%s','server_sha256','%s') AND (mmdb_capabilities()::jsonb)->>'distributed_transaction_processing' = 'false' THEN 'MMDB_OFFLINE_OK' ELSE 'MMDB_OFFLINE_INVALID' END;\n", stamp.Patch.ABI, stamp.Patch.Name, target.Server))
	out, err := run.CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte(`"MMDB_OFFLINE_OK"`)) {
		return fmt.Errorf("target PostgreSQL не подтвердил ABI и capabilities: %v: %s", err, out)
	}
	return nil
}

func publishInstallation(dir string, saved installation) error {
	raw, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".installation-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(dir, "installation.json")); err != nil {
		return err
	}
	return syncPath(dir)
}

func syncPath(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// CheckOfflineWindow проверяет отсутствие runtime и postmaster и точное
// согласованное окно на всех локальных хранилищах.
func CheckOfflineWindow(c Config, lease gcs.MaintenanceLease, release uint64) error {
	lock, err := c.lockOfflineRuntime()
	if err != nil {
		return err
	}
	defer lock.Close()
	for _, m := range c.localMembers() {
		if _, err := os.Lstat(c.memberPath(m, "data/postmaster.pid")); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("PGDATA участника %d не остановлена", m.ID)
		}
		load := func(pub gcs.OutcomeArchivePublication) ([]byte, error) {
			return readSnapshotArchiveMaterial(c.memberPath(m, "outcome-archive"), pub)
		}
		if err := storage.ValidateOfflineWindow(c.memberPath(m, "raft"), c.id(m), load, lease, release); err != nil {
			return err
		}
	}
	return nil
}

// ProbeUpgradeInstallation проверяет фактическую загрузку target extension
// до согласованного прекращения admission. Рабочая PGDATA не используется.
func ProbeUpgradeInstallation(ctx context.Context, c Config) error {
	if os.Geteuid() == 0 {
		return errors.New("проверка выполняется непривилегированным владельцем")
	}
	target, err := c.artifact()
	if err != nil {
		return err
	}
	return probeUpgradeArtifact(ctx, c, target)
}
