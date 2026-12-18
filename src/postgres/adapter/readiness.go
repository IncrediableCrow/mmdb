package adapter

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// ReadinessEvidence описывает локальную проверку текущего экземпляра.
// PostmasterStart хранится в микросекундах от эпохи PostgreSQL.
type ReadinessEvidence struct {
	Generation                         string
	Recovery, Watermark, Epoch, Member uint64
	PostmasterStart                    int64
}

// PublishReadiness сериализует управляемую публикацию с запуском транзакции.
// Один inode содержит и локальное свидетельство, и flock. Смена имени или
// inode допустима только при полностью остановленном локальном экземпляре.
func PublishReadiness(pgdata string, e ReadinessEvidence) error {
	return publishEvidence(pgdata, "P5/1", e)
}

// PublishRecoveryEvidence открывает только replay, сохраняя закрытый frontend admission.
func PublishRecoveryEvidence(pgdata string, e ReadinessEvidence) error {
	return publishEvidence(pgdata, "P8/1", e)
}

func publishEvidence(pgdata, profile string, e ReadinessEvidence) error {
	if e.Generation == "" || len(e.Generation) > 96 || strings.ContainsAny(e.Generation, " \t\r\n\x00") ||
		e.Recovery == 0 || e.Epoch == 0 || e.Member == 0 || e.PostmasterStart <= 0 {
		return errors.New("некорректное readiness evidence")
	}
	record := fmt.Sprintf("%s %s %d %d %d %d %d\n", profile, e.Generation, e.Recovery, e.Watermark, e.Epoch, e.Member, e.PostmasterStart)
	return updateReadiness(pgdata, record)
}

// InvalidateReadiness снимает локальное свидетельство до recovery transition.
func InvalidateReadiness(pgdata string) error {
	return updateReadiness(pgdata, "")
}

// AdvanceReadiness заменяет только прежний READY того же postmaster и P8
// поколения. Повтор после согласованного или локального timeout идемпотентен.
func AdvanceReadiness(pgdata string, old ReadinessEvidence, next uint64) error {
	if old.Watermark == ^uint64(0) || next != old.Watermark+1 || old.PostmasterStart <= 0 ||
		old.Generation == "" || strings.ContainsAny(old.Generation, " \t\r\n\x00") ||
		old.Recovery == 0 || old.Epoch == 0 || old.Member == 0 {
		return errors.New("некорректное продвижение readiness")
	}
	line := func(watermark uint64) string {
		return fmt.Sprintf("P5/1 %s %d %d %d %d %d\n", old.Generation, old.Recovery, watermark, old.Epoch, old.Member, old.PostmasterStart)
	}
	return writeReadiness(pgdata, line(next), line(old.Watermark))
}

func updateReadiness(pgdata, record string) error {
	return writeReadiness(pgdata, record, "")
}

func writeReadiness(pgdata, record, expected string) error {
	fd, err := syscall.Open(filepath.Join(pgdata, "mmdb-readiness"), syscall.O_RDWR|syscall.O_CLOEXEC|
		syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CREAT, 0600)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), "mmdb-readiness")
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("несовместимый файл readiness")
	}
	if err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	if expected != "" {
		raw, err := io.ReadAll(io.LimitReader(file, 233))
		if err != nil {
			return err
		}
		if string(raw) == record {
			return file.Sync()
		}
		if string(raw) != expected {
			return errors.New("локальный readiness guard изменился")
		}
	}
	if err = file.Truncate(0); err != nil {
		return err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err = file.WriteString(record); err != nil {
		return err
	}
	return file.Sync()
}

// ObserveReady проверяет точную локальную запись без изменения inode
// и без ожидания занятого guard. Результат годится только для диагностики.
func ObserveReady(pgdata string, e ReadinessEvidence) bool {
	fd, err := syscall.Open(filepath.Join(pgdata, "mmdb-readiness"), syscall.O_RDONLY|syscall.O_CLOEXEC|
		syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false
	}
	file := os.NewFile(uintptr(fd), "mmdb-readiness")
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 ||
		info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return false
	}
	if syscall.Flock(fd, syscall.LOCK_SH|syscall.LOCK_NB) != nil {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(file, 233))
	want := fmt.Sprintf("P5/1 %s %d %d %d %d %d\n", e.Generation, e.Recovery, e.Watermark, e.Epoch, e.Member, e.PostmasterStart)
	return err == nil && string(raw) == want
}
