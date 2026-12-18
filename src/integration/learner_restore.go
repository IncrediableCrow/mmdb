package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mmdb/protocol"
)

const preparationFile = "learner-restore-preparation"

// Отдельный marker покрывает offline initdb до появления штатного durable
// intent P8. После появления recovery.json попытку продолжает только P8.
func (r *cluster) interruptedPreparation(m *memberRuntime) bool {
	if !r.c.replacementPeer(m.spec.ID) {
		return false
	}
	if _, err := os.Stat(r.c.memberPath(m.spec, "recovery/recovery.json")); !errors.Is(err, os.ErrNotExist) {
		return false
	}
	info, err := os.Lstat(r.c.memberPath(m.spec, preparationFile))
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm() == 0600
}

func (r *cluster) prepareSSTTarget(ctx context.Context, m *memberRuntime, checkpoint string, epoch protocol.MembershipEpoch) error {
	data := r.c.memberPath(m.spec, "data")
	dir := filepath.Dir(data)
	marker := r.c.memberPath(m.spec, preparationFile)
	binding := fmt.Sprintf("%d %s\n", epoch, checkpoint)
	raw, err := os.ReadFile(marker)
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(data); !errors.Is(err, os.ErrNotExist) {
			return errors.New("PGDATA существует без принадлежащей операции подготовки")
		}
		return writeNew(dir, preparationFile, []byte(binding))
	}
	if err != nil || string(raw) != binding || !r.interruptedPreparation(m) {
		return errors.New("привязка подготовки PGDATA расходится с согласованным SST")
	}
	if _, err := os.Lstat(data); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := r.c.stopPG(ctx, m.spec); err != nil {
		return err
	}
	// Прерванная offline копия остаётся в частном каталоге для диагностики.
	incomplete, err := os.MkdirTemp(dir, "incomplete-pgdata-")
	if err != nil {
		return err
	}
	if err := os.Rename(data, filepath.Join(incomplete, "data")); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
