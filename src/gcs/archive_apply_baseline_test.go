package gcs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Для stat-neutral контроля задаём mtime, который Chtimes может точно
// воспроизвести. Переустанавливаем baseline только на исходных байтах.
func normalizeArchiveTestMtime(t *testing.T, seal *archiveDiskIndex) {
	t.Helper()
	if err := seal.verify(); err != nil {
		t.Fatal(err)
	}
	exact := seal.info.ModTime().Truncate(time.Second)
	if err := os.Chtimes(seal.path, exact, exact); err != nil {
		t.Fatal(err)
	}
	current, err := os.Stat(seal.path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(seal.info, current) || seal.info.Size() != current.Size() || !current.ModTime().Equal(exact) {
		t.Fatal("не удалось подготовить прежние stat атрибуты")
	}
	seal.info = current
	if err := seal.verify(); err != nil {
		t.Fatal(err)
	}
}

func TestRetireDerivedGenerationWithDelayedReader(t *testing.T) {
	index := archiveApplyFixture(t, 3)
	next := archiveApplyFixture(t, 4)
	dir := filepath.Dir(index.disk.path)
	proceed := make(chan struct{})
	done := make(chan error, 1)
	go func(old *OutcomeArchiveIndex) {
		<-proceed
		_, found, err := old.resolveCommand("fixture-command-000001-0")
		if !found && err == nil {
			err = errors.New("запаздывающее чтение потеряло исход")
		}
		done <- err
	}(index)
	reclaimed := make(chan error, 1)
	index.RetireDerivedGeneration(next, func(path string) {
		reclaimed <- os.RemoveAll(path)
	})
	index = nil
	runtime.GC()
	_, statErr := os.Stat(dir)
	close(proceed)
	if err := <-done; err != nil || statErr != nil {
		t.Fatalf("поколение удалено до завершения читателя: %v, %v", err, statErr)
	}
	deadline := time.After(5 * time.Second)
	for {
		runtime.GC()
		select {
		case err := <-reclaimed:
			if err != nil || !next.Usable() {
				t.Fatalf("очистка повредила successor: %v", err)
			}
			return
		case <-deadline:
			t.Fatal("старое поколение осталось после завершения читателя")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func archiveApplyFixture(t testing.TB, count int) *OutcomeArchiveIndex {
	t.Helper()
	raw, manifest := archiveApplyMaterial(t, count)
	index, err := BuildOutcomeArchiveDisk(t.TempDir(), raw, manifest)
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func archiveApplyMaterial(t testing.TB, count int) ([]byte, OutcomeArchiveManifest) {
	t.Helper()
	segment := outcomeArchive{Version: 1, Cluster: "apply-test", Epoch: 1,
		Through: uint64(count), RetirementIndex: uint64(count) * 2, Checkpoint: strings.Repeat("a", 64)}
	for n := uint64(1); n <= uint64(count); n++ {
		key := TransactionKey{TransactionScope{"db", "role"}, fmt.Sprintf("key-%06d", n)}
		id := transactionID(segment.Cluster, key)
		intent := [32]byte{1}
		end := TransactionOutcome{ID: id, Sequence: n, Decision: Abort, Reason: "ABORT",
			DecisionIndex: 2 * n, Released: true, Grant: GrantToken{ID: id}}
		segment.Transactions = append(segment.Transactions, transactionRecord{
			TransactionOutcome: end, Key: key, Intent: intent,
		})
		for k, q := range []TransactionRequest{
			{Operation: RegisterTransaction, Key: key, Intent: intent},
			{Operation: ChooseDecision, ID: id, Decision: Abort},
		} {
			value, err := json.Marshal(q)
			if err != nil {
				t.Fatal(err)
			}
			command := Command{ID: CommandID(fmt.Sprintf("fixture-command-%06d-%d", n, k)),
				Type: transactionCommand, Value: string(value)}
			command.Envelope.Cluster = segment.Cluster
			out := end
			if k == 0 {
				out = TransactionOutcome{ID: id}
			}
			segment.Commands = append(segment.Commands, snapshotRecord{Command: command,
				Result: Result{ID: command.ID, Index: 2*n - 1 + uint64(k), Term: 1, Transaction: &out}})
		}
	}
	slices.SortFunc(segment.Transactions, func(a, b transactionRecord) int { return strings.Compare(string(a.ID), string(b.ID)) })
	raw, err := json.Marshal(segment)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := ValidateOutcomeArchive(raw)
	if err != nil {
		t.Fatal(err)
	}
	return raw, manifest
}

func BenchmarkArchiveApplyFullDigest(b *testing.B) {
	for _, count := range []int{32, 256, 1500} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			index := archiveApplyFixture(b, count)
			b.SetBytes(index.disk.info.Size())
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, found, _, _, err := index.resolveApply("new-command", "", "", RegisterTransaction)
				if err != nil || found {
					b.Fatalf("ожидалось отсутствие: %v, %v", found, err)
				}
			}
			b.StopTimer()
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			b.ReportMetric(float64(mem.HeapAlloc), "heap-end-B")
			b.ReportMetric(1, "digest/op")
			b.ReportMetric(float64(index.disk.info.Size()), "verified-B/op")
		})
	}
}

func TestArchiveApplyRejectsFalseMissingOnCorruptKey(t *testing.T) {
	index := archiveApplyFixture(t, 1)
	id := CommandID("fixture-command-000001-0")
	original, found, _, _, err := index.resolveApply(id, "", "", RegisterTransaction)
	if err != nil || !found || original.result.Index != 1 {
		seal := index.disk
		st, statErr := os.Stat(seal.path)
		if statErr == nil {
			t.Logf("seal stat до изменения: тот же inode=%v, размер=%d/%d, mtime=%s/%s",
				os.SameFile(st, seal.info), seal.info.Size(), st.Size(), seal.info.ModTime(), st.ModTime())
		} else {
			t.Logf("seal stat до изменения: %v", statErr)
		}
		t.Fatalf("потерян исходный результат: %v, %v", found, err)
	}

	seal := index.disk
	normalizeArchiveTestMtime(t, seal)
	raw, err := os.ReadFile(seal.path)
	if err != nil {
		t.Fatal(err)
	}
	key := archiveIndexKey('c', string(id))
	if !bytes.Contains(raw, key) {
		t.Fatal("не найден exact key для контроля")
	}
	f, err := os.OpenFile(seal.path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	// Повреждаем только байты ключа, включая копии в свободных страницах.
	// Размер, inode и manifest сохраняются.
	for offset := 0; offset < len(raw); {
		pos := bytes.Index(raw[offset:], key)
		if pos < 0 {
			break
		}
		offset += pos + len(key)
		if _, err = f.WriteAt([]byte{'/'}, int64(offset-1)); err != nil {
			break
		}
	}
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("повреждение fixture: %v, %v", err, closeErr)
	}
	if err := os.Chtimes(seal.path, seal.info.ModTime(), seal.info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if !seal.current() {
		after, statErr := os.Stat(seal.path)
		_, observedFound, _, _, observedErr := index.resolveApply(id, "", "", RegisterTransaction)
		if statErr == nil {
			t.Logf("stat: sameFile=%t size=%d→%d mtime=%s→%s", os.SameFile(seal.info, after), seal.info.Size(), after.Size(), seal.info.ModTime(), after.ModTime())
		} else {
			t.Logf("stat: %v", statErr)
		}
		t.Fatalf("контроль требует прежних stat атрибутов, exact lookup: found=%t err=%v", observedFound, observedErr)
	}
	err = seal.openBaseView(func(bucket *bolt.Bucket) error {
		_, found, err := readArchiveIndexCommand(archiveScopedView{base: bucket}, id)
		if found {
			t.Fatal("контроль требует ложного отсутствия при одной проверке manifest")
		}
		return err
	})
	if err != nil {
		t.Fatalf("контроль требует успешного открытия bbolt: %v", err)
	}
	_, _, _, _, err = index.resolveApply(id, "", "", RegisterTransaction)
	var stage *archiveIndexError
	if !errors.As(err, &stage) || stage.stage != "seal-digest" {
		t.Fatalf("штатный apply должен отклонить повреждённый exact scope на этапе digest: %v", err)
	}
}

// Ошибка подготовки до rename не должна уничтожать прежний usable scope.
func TestArchiveIndexENOSPCBeforePublication(t *testing.T) {
	index := archiveApplyFixture(t, 3)
	dir := filepath.Dir(index.disk.path)
	manifest := index.disk.manifest
	finish := func(func(outcomeArchive) error) (OutcomeArchiveManifest, error) {
		return manifest, nil
	}
	_, err := buildOutcomeArchiveDisk(dir, func(string) error { return syscall.ENOSPC }, finish)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("ожидался ENOSPC при подготовке: %v", err)
	}
	if _, found, err := index.resolveCommand("fixture-command-000001-0"); err != nil || !found {
		t.Fatalf("исходный scope стал недоступен: %t, %v", found, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(index.disk.path) {
		t.Fatalf("незавершённый candidate остался в каталоге: %v, %v", entries, err)
	}
}

// Ограничение ресурса задаёт ядро в отдельном tmpfs, а не observer индекса.
func TestArchiveIndexFilesystemENOSPC(t *testing.T) {
	root := os.Getenv("MMDB_TEST_PRIVATE_TMPFS")
	if root == "" {
		t.Skip("требуется отдельный ограниченный tmpfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != 0x01021994 || uint64(fs.Blocks)*uint64(fs.Bsize) > 16<<20 {
		t.Fatal("испытание требует отдельный tmpfs до 16 MiB")
	}
	dir, err := os.MkdirTemp(root, "index-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	raw, manifest := archiveApplyMaterial(t, 3)
	index, err := BuildOutcomeArchiveDisk(dir, raw, manifest)
	if err != nil {
		t.Fatal(err)
	}
	next, target := archiveApplyMaterial(t, 512)
	filler, err := os.Create(filepath.Join(dir, "pressure"))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	free := int64(fs.Bavail) * fs.Bsize
	const rebuildReserve = 64 << 10
	if free <= rebuildReserve {
		filler.Close()
		t.Fatal("испытательный tmpfs не вмещает подготовку")
	}
	if err := errors.Join(syscall.Fallocate(int(filler.Fd()), 0, 0, free-rebuildReserve), filler.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err := BuildOutcomeArchiveDisk(dir, next, target); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("ожидался реальный ENOSPC при rebuild: %v", err)
	}
	if _, found, err := index.resolveCommand("fixture-command-000001-0"); err != nil || !found {
		t.Fatalf("исходный scope недоступен: %t, %v", found, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatalf("после ENOSPC остался candidate: %v, %v", entries, err)
	}
	if err := os.Remove(filler.Name()); err != nil {
		t.Fatal(err)
	}
	built, err := BuildOutcomeArchiveDisk(dir, next, target)
	if err != nil || !built.MatchesManifest(target) {
		t.Fatalf("retry после освобождения места: %v", err)
	}
	for _, scope := range []*OutcomeArchiveIndex{index, built} {
		if _, found, err := scope.resolveCommand("fixture-command-000001-0"); err != nil || !found {
			t.Fatalf("exact lookup после retry: %t, %v", found, err)
		}
		stat := scope.disk.info.Sys().(*syscall.Stat_t)
		t.Logf("index bytes=%d allocated=%d", stat.Size, stat.Blocks*512)
	}
}
