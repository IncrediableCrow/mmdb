package gcs

import (
	"fmt"
	"os"
	"runtime"
)

// Содержит только проверенные служебные поля, без значений ключей и записей.
type ArchiveValidationError struct {
	Reason, Source, Path                                 string
	Expected, Actual                                     OutcomeArchiveManifest
	ExpectedSize, ActualSize, ExpectedMtime, ActualMtime int64
}

func (v *ArchiveValidationError) Error() string {
	return fmt.Sprintf("archive generation reason=%s source=%s path=%q expected=%+v actual=%+v size=%d/%d mtime_ns=%d/%d", v.Reason, v.Source, v.Path, v.Expected, v.Actual, v.ExpectedSize, v.ActualSize, v.ExpectedMtime, v.ActualMtime)
}

func (d *archiveDiskIndex) validateStat(source string) *ArchiveValidationError {
	if d == nil {
		return &ArchiveValidationError{Reason: "missing_disk", Source: source}
	}
	if d.info == nil {
		return &ArchiveValidationError{Reason: "missing_seal", Source: source, Path: d.path}
	}
	info, err := os.Stat(d.path)
	if err == nil && os.SameFile(info, d.info) && info.Size() == d.info.Size() && info.ModTime().Equal(d.info.ModTime()) {
		return nil
	}
	e := &ArchiveValidationError{Source: source, Path: d.path, ExpectedSize: d.info.Size(), ExpectedMtime: d.info.ModTime().UnixNano()}
	if err != nil {
		e.Reason = "stat_failed"
		if os.IsNotExist(err) {
			e.Reason = "missing_generation"
		}
		return e
	}
	e.ActualSize = info.Size()
	e.ActualMtime = info.ModTime().UnixNano()
	switch {
	case !os.SameFile(info, d.info):
		e.Reason = "generation_identity_mismatch"
	case info.Size() != d.info.Size():
		e.Reason = "size_mismatch"
	default:
		e.Reason = "mtime_mismatch"
	}
	return e
}

// nil scope у базового индекса допустим. У delta сверяем manifest именно её scope.
func (i *OutcomeArchiveIndex) ValidateManifest(expected OutcomeArchiveManifest) error {
	defer runtime.KeepAlive(i)
	if i == nil {
		return &ArchiveValidationError{Reason: "nil_index", Expected: expected}
	}
	if e := i.disk.validateStat("base"); e != nil {
		e.Expected = expected
		if i.disk != nil {
			e.Actual = i.disk.manifest
		}
		return e
	}
	actual, source, path := i.disk.manifest, "disk", i.disk.path
	if s := i.scope; s != nil {
		if s.file == nil {
			return &ArchiveValidationError{Reason: "missing_scope_file", Source: "scope", Expected: expected, Actual: s.manifest}
		}
		s.file.mu.RLock()
		defer s.file.mu.RUnlock()
		if e := s.file.seal.validateStat("scope"); e != nil {
			e.Expected, e.Actual = expected, s.manifest
			return e
		}
		actual, source, path = s.manifest, "scope", s.file.seal.path
	}
	if expected == actual {
		return nil
	}
	reason := source + "_manifest_mismatch"
	if expected.Through != actual.Through || expected.RetirementIndex != actual.RetirementIndex {
		reason = "archive_boundary_mismatch"
	} else if expected.Digest != actual.Digest {
		reason = "digest_mismatch"
	}
	return &ArchiveValidationError{Reason: reason, Source: source, Path: path, Expected: expected, Actual: actual}
}
