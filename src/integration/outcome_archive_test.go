package integration

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestArchiveStagingFilesystemENOSPC(t *testing.T) {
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
	dir, err := os.MkdirTemp(root, "archive-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	old := []byte("ранее опубликованные bytes")
	if err := persistImmutableArchiveFile(dir, "current", old, false, nil); err != nil {
		t.Fatal(err)
	}
	filler, err := os.Create(filepath.Join(dir, "pressure"))
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()
	if err := syscall.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(syscall.Fallocate(int(filler.Fd()), 0, 0, int64(fs.Bavail)*fs.Bsize), filler.Close()); err != nil {
		t.Fatal(err)
	}
	newBytes := bytes.Repeat([]byte{1}, 4096)
	if err := persistImmutableArchiveFile(dir, "next", newBytes, false, nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("ожидался реальный ENOSPC при записи staging: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "current"))
	if err != nil || !bytes.Equal(got, old) {
		t.Fatalf("опубликованные данные изменились: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatalf("после ENOSPC остался candidate: %v, %v", entries, err)
	}
	if err := os.Remove(filler.Name()); err != nil {
		t.Fatal(err)
	}
	if err := persistImmutableArchiveFile(dir, "next", newBytes, false, nil); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(filepath.Join(dir, "next"))
	if err != nil || !bytes.Equal(got, newBytes) {
		t.Fatalf("ошибка публикации после освобождения места: %v", err)
	}
}

func TestReclaimArchiveIndexGenerations(t *testing.T) {
	active := t.TempDir()
	current := "runtime-CURRENT"
	old := "runtime-OLD"
	index := strings.Repeat("a", 64) + ".index-v1"
	survive := []string{filepath.Join(current, index), "unknown", filepath.Join("runtime-mixed", "unclassified")}
	remove := []string{index, "archive-suffix-123.index-v2", filepath.Join(old, index),
		filepath.Join(old, ".archive-index-123"), filepath.Join("runtime-mixed", index),
		filepath.Join(old, "generation-123", index)}
	for _, path := range append(survive, remove...) {
		path = filepath.Join(active, path)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 2; round++ {
		if err := reclaimArchiveIndexGenerations(active, current); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range survive {
		if raw, err := os.ReadFile(filepath.Join(active, path)); err != nil || string(raw) != "fixture" {
			t.Fatalf("потерян файл %s: %v", path, err)
		}
	}
	for _, path := range remove {
		if _, err := os.Stat(filepath.Join(active, path)); !os.IsNotExist(err) {
			t.Fatalf("устаревший файл %s остался: %v", path, err)
		}
	}
}
