package gcs

import (
	"fmt"
	"runtime"

	bolt "go.etcd.io/bbolt"
)

// recoveryIndexValidation закрепляет точно те поколения файлов, которые
// сверяются до и после read-only проверки P8. Между пачками участник Raft
// может публиковать новые scope. При смене seal проверка повторяется.
type recoveryIndexValidation struct {
	index  *OutcomeArchiveIndex
	suffix *archiveDiskIndex
}

func beginRecoveryIndexValidation(i *OutcomeArchiveIndex) (*recoveryIndexValidation, error) {
	if i == nil || i.disk == nil || i.replayDisk != nil {
		return nil, nil
	}
	v := &recoveryIndexValidation{index: i}
	if s := i.scope; s != nil {
		s.file.mu.RLock()
		v.suffix = s.file.seal
		s.file.mu.RUnlock()
		if v.suffix == nil {
			return nil, fmt.Errorf("отсутствует seal для incremental scope P8")
		}
	}
	if err := v.verify(); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *recoveryIndexValidation) verify() error {
	defer runtime.KeepAlive(v.index)
	if err := v.index.disk.verify(); err != nil {
		return err
	}
	if v.suffix != nil {
		s := v.index.scope
		s.file.mu.RLock()
		defer s.file.mu.RUnlock()
		if s.file.seal != v.suffix {
			return fmt.Errorf("поколение индекса изменилось во время P8")
		}
		return v.suffix.verify()
	}
	return nil
}

// view проверяет identity файлов и applicable markers в короткой транзакции.
func (v *recoveryIndexValidation) view(fn func(archiveIndexView) error) error {
	i := v.index
	return i.disk.openBaseView(func(base *bolt.Bucket) error {
		if v.suffix == nil {
			return fn(archiveScopedView{base: base})
		}
		s := i.scope
		s.file.mu.RLock()
		defer s.file.mu.RUnlock()
		if s.file.seal != v.suffix {
			return fmt.Errorf("поколение индекса изменилось во время P8")
		}
		return v.suffix.openView(func(tx *bolt.Tx) error {
			return s.view(tx, base, fn)
		})
	})
}
