package gcs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArchiveManifestFailureEvidence(t *testing.T) {
	dir := t.TempDir()
	manifest := OutcomeArchiveManifest{Version: 1, Through: 9, Digest: "scope"}
	check := func(i *OutcomeArchiveIndex, reason string) {
		t.Helper()
		var failure *ArchiveValidationError
		if err := i.ValidateManifest(manifest); !errors.As(err, &failure) || failure.Reason != reason || failure.Expected != manifest || i.MatchesManifest(manifest) {
			t.Fatalf("%s: %v", reason, err)
		}
	}
	check(nil, "nil_index")
	check(&OutcomeArchiveIndex{}, "missing_disk")
	disk := &archiveDiskIndex{path: filepath.Join(dir, "seal"), manifest: manifest}
	idx := &OutcomeArchiveIndex{disk: disk}
	check(idx, "missing_seal")
	save := func() {
		t.Helper()
		if err := os.WriteFile(disk.path, []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
		var err error
		if disk.info, err = os.Stat(disk.path); err != nil {
			t.Fatal(err)
		}
	}
	save()
	if !idx.MatchesManifest(manifest) {
		t.Fatal("не принят исходный manifest")
	}
	disk.manifest.Through++
	check(idx, "archive_boundary_mismatch")
	disk.manifest = manifest
	disk.manifest.Digest = "old"
	check(idx, "digest_mismatch")
	disk.manifest = manifest
	disk.manifest.Size++
	check(idx, "disk_manifest_mismatch")
	disk.manifest = manifest
	idx.scope = &incrementalArchiveScope{file: &incrementalArchiveFile{seal: disk}, manifest: manifest}
	idx.scope.manifest.Commands++
	check(idx, "scope_manifest_mismatch")
	idx.scope = nil
	at := disk.info.ModTime().Add(time.Hour)
	if err := os.Chtimes(disk.path, at, at); err != nil {
		t.Fatal(err)
	}
	check(idx, "mtime_mismatch")
	save()
	if err := os.Truncate(disk.path, 2); err != nil {
		t.Fatal(err)
	}
	check(idx, "size_mismatch")
	if err := os.Rename(disk.path, disk.path+".old"); err != nil {
		t.Fatal(err)
	}
	check(idx, "missing_generation")
	if err := os.WriteFile(disk.path, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	check(idx, "generation_identity_mismatch")
}

func TestArchivePublicationIdentity(t *testing.T) {
	dir := t.TempDir()
	stage, path := filepath.Join(dir, "stage"), filepath.Join(dir, "published")
	at := time.Unix(1600000000, 0)
	write := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(name, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(name, at, at); err != nil {
			t.Fatal(err)
		}
	}
	write(stage, "verified")
	original, err := os.Stat(stage)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := archiveIndexDigest(stage)
	if err != nil {
		t.Fatal(err)
	}
	m := OutcomeArchiveManifest{Through: 9}
	write(path, "tampered")
	if _, err = sealPublishedArchive(path, original, m, digest); err == nil {
		t.Fatal("не проверен digest после публикации")
	}
	write(path, "verified")
	info, err := os.Stat(path)
	if err != nil || os.SameFile(info, original) {
		t.Fatal("нужны два разных inode", err)
	}
	index, err := sealPublishedArchive(path, original, m, digest)
	if err != nil {
		t.Fatal(err)
	}
	if err = index.ValidateManifest(m); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(stage, path); err != nil {
		t.Fatal(err)
	}
	if index.MatchesManifest(m) {
		t.Fatal("нельзя подменять даже идентичный файл после установки seal")
	}
}
