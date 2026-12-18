package storage

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sync/atomic"

	"mmdb/src/gcs"
)

type files struct {
	dir                    string
	segmented              bool
	chain                  []string
	segments               atomic.Int64
	segmentLimit           int
	cut                    func(string) error
	deferCompactionCleanup bool
	compactionCleanup      chan error
}

type segment struct {
	Sequence   int
	Generation [16]byte
	Base       *state
	Batch      *gcs.Batch
}

const maxSegments = 32768

func (f *files) limit() int {
	if f.segmentLimit > 0 {
		return f.segmentLimit
	}
	return maxSegments
}

var segmentName = regexp.MustCompile(`^segment-[0-9]+$`)

func (f *files) check(phase string) error {
	if f.cut != nil {
		return f.cut(phase)
	}
	return nil
}
func (f *files) close() error {
	if f.compactionCleanup == nil {
		return nil
	}
	return <-f.compactionCleanup
}

func readValue(path string, target any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxFrame+1))
	if err != nil {
		return err
	}
	return decode(data, target)
}

func (f *files) load() (state, error) {
	var s state
	path := filepath.Join(f.dir, "CURRENT")
	if !f.segmented {
		err := readValue(path, &s)
		return s, err
	}
	var chain []string
	if err := readValue(path, &chain); err != nil {
		return s, err
	}
	if len(chain) == 0 || len(chain) > f.limit() {
		return s, fmt.Errorf("некорректный список сегментов")
	}
	seen := make(map[string]bool, len(chain))
	for i, name := range chain {
		if !segmentName.MatchString(name) || seen[name] {
			return s, fmt.Errorf("некорректное имя сегмента")
		}
		seen[name] = true
		var segment segment
		if err := readValue(filepath.Join(f.dir, name), &segment); err != nil {
			return s, err
		}
		if segment.Sequence != i {
			return s, fmt.Errorf("нарушен порядок сегментов")
		}
		if i == 0 {
			if segment.Base == nil || segment.Batch != nil || segment.Base.Generation != segment.Generation {
				return s, fmt.Errorf("некорректная база WAL")
			}
			s = *segment.Base
			continue
		}
		if segment.Batch == nil || segment.Base != nil || segment.Generation != s.Generation {
			return s, fmt.Errorf("некорректная идентичность сегмента WAL")
		}
		next, err := splice(s, *segment.Batch)
		if err != nil {
			return s, err
		}
		s = next
	}
	f.chain = chain
	f.segments.Store(int64(len(chain)))
	return s, nil
}

func (f *files) save(s state, batch *gcs.Batch) error {
	if !f.segmented {
		if err := f.replace("CURRENT", "image", s); err != nil {
			return err
		}
		if batch == nil {
			return f.cleanup(true)
		}
		return nil
	}
	previous := f.chain
	chain := previous
	part := segment{Generation: s.Generation, Batch: batch, Sequence: len(chain)}
	reset := batch == nil || batch.Snapshot.GetMetadata().GetIndex() > 0
	// При задержке snapshot перепаковываем тот же durable log. HardState,
	// snapshot и весь suffix остаются в новой базе, включая uncommitted entries.
	// Резерв даёт applied compaction время освободить префикс.
	repack := len(chain) >= f.limit()*3/4
	var data []byte
	var err error
	if reset || repack {
		data, err = encode(segment{Generation: s.Generation, Base: &s})
		if err == nil {
			reset, chain = true, nil
		} else if reset {
			return err
		}
	}
	if !reset {
		if len(chain) >= f.limit() {
			return fmt.Errorf("исчерпан лимит сегментов до compaction: %w", err)
		}
		data, err = encode(part)
		if err != nil {
			return err
		}
	}
	name, err := f.write("segment", "segment-", data)
	if err != nil {
		return err
	}
	if err := syncDir(f.dir); err != nil {
		return err
	}
	chain = append(chain, name)
	if err := f.replace("CURRENT", "manifest", chain); err != nil {
		return err
	}
	f.chain = chain
	f.segments.Store(int64(len(chain)))
	if reset {
		if f.compactionCleanup != nil {
			previousCleanup := f.compactionCleanup
			f.compactionCleanup = nil
			if err := <-previousCleanup; err != nil {
				// Ошибка прежнего удаления не меняет durable CURRENT.
				// Штатный проход повторно удаляет только недействующие файлы.
				return f.cleanup(true)
			}
		}
		if f.deferCompactionCleanup && batch == nil && len(previous) != 0 {
			if err := f.check("before-cleanup"); err != nil {
				return err
			}
			// Старый список уже не достижим из durable CURRENT. При
			// закрытии ждём удаления до освобождения storage lock.
			done := make(chan error, 1)
			f.compactionCleanup = done
			go func() { done <- f.removeCompactedSegments(previous) }()
			return nil
		}
		return f.cleanup(true)
	}
	return nil
}

var pendingName = regexp.MustCompile(`^\.pending-[0-9]+$`)

func (f *files) removeCompactedSegments(obsolete []string) error {
	for _, name := range obsolete {
		if err := os.Remove(filepath.Join(f.dir, name)); err != nil {
			return err
		}
		if err := f.check("cleanup.removed"); err != nil {
			return err
		}
	}
	return syncDir(f.dir)
}

func (f *files) cleanup(publishing bool) error {
	active := make(map[string]bool, len(f.chain))
	for _, name := range f.chain {
		active[name] = true
	}
	if publishing {
		if err := f.check("before-cleanup"); err != nil {
			return err
		}
	}
	items, err := os.ReadDir(f.dir)
	if err != nil {
		return err
	}
	for _, item := range items {
		name := item.Name()
		if pendingName.MatchString(name) || f.segmented && segmentName.MatchString(name) && !active[name] {
			if err := os.Remove(filepath.Join(f.dir, name)); err != nil {
				return err
			}
			if publishing {
				if err := f.check("cleanup.removed"); err != nil {
					return err
				}
			}
		}
	}
	return syncDir(f.dir)
}

func (f *files) replace(name, phase string, value any) error {
	if err := f.check(phase + ".before"); err != nil {
		return err
	}
	data, err := encode(value)
	if err != nil {
		return err
	}
	staging, err := f.write(phase, ".pending-", data)
	if err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(f.dir, staging), filepath.Join(f.dir, name)); err != nil {
		return err
	}
	if err := f.check(phase + ".renamed"); err != nil {
		return err
	}
	if err := syncDir(f.dir); err != nil {
		return err
	}
	return f.check(phase + ".published")
}

func (f *files) write(phase, prefix string, data []byte) (string, error) {
	file, err := os.CreateTemp(f.dir, prefix)
	if err != nil {
		return "", err
	}
	defer file.Close()
	half := len(data) / 2
	if err := writeAll(file, data[:half]); err != nil {
		return "", err
	}
	if err := f.check(phase + ".partial"); err != nil {
		return "", err
	}
	if err := writeAll(file, data[half:]); err != nil {
		return "", err
	}
	if err := f.check(phase + ".written"); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := f.check(phase + ".synced"); err != nil {
		return "", err
	}
	return filepath.Base(file.Name()), file.Close()
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
