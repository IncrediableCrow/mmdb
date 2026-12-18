package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// StartupError обозначает ошибку, требующую исправления установки оператором.
type StartupError struct{ Cause error }

func (e *StartupError) Error() string { return e.Cause.Error() }
func (e *StartupError) Unwrap() error { return e.Cause }

// Проверяем выбранный оператором prefix и сохранённый путь PostgreSQL.
// Symlink активной версии не является частью persisted config.
func validateManagedConfig(c Config) error {
	if c.Node == nil {
		return errors.New("сервис требует независимый voter")
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	executable, err = filepath.EvalSymlinks(executable)
	if err != nil {
		return err
	}
	expected := filepath.Join(filepath.Dir(filepath.Dir(executable)), "pg")
	if c.Postgres != expected {
		return fmt.Errorf("postgres_prefix должен соответствовать активной версии: %s", expected)
	}
	return nil
}

// Отказ postmaster инициирует полный lifecycle restart с новой incarnation.
// pg_ctl status используется только для обнаружения отказа процесса.
func (r *cluster) observePostgresFailure(ctx context.Context, m *memberRuntime) {
	if !r.managed || r.ctx.Err() != nil || m.pgStopped.Load() {
		return
	}
	_, err := r.c.pg(ctx, "pg_ctl", "-D", r.c.memberPath(m.spec, "data"), "status")
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 3 {
		r.failRuntime(fmt.Errorf("postgres exited: %w", err))
	}
}

func (r *cluster) failRuntime(err error) {
	if r.failure.CompareAndSwap(nil, &err) {
		r.stop()
	}
}
