package integration

import (
	"errors"
	"mmdb/src/gcs"
	"os"
	"testing"
)

func TestArchiveGenerationRejectsIncompleteBuild(t *testing.T) {
	parent := t.TempDir()
	expected := gcs.OutcomeArchiveManifest{Through: 9}
	var dir string
	_, err := buildArchiveGeneration(parent, expected, func(path string) (*gcs.OutcomeArchiveIndex, error) {
		dir = path
		return nil, nil
	})
	var v *gcs.ArchiveValidationError
	if !errors.As(err, &v) || v.Expected != expected || v.Reason != "nil_index" {
		t.Fatalf("ветка отсутствует: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("не удалён незавершённый каталог")
	}
}
