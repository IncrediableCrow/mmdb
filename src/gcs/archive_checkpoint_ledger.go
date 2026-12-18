package gcs

import (
	"fmt"
	"slices"
	"strings"
)

// checkpointLedger хранит точные результаты, освобождённые при activation.
type checkpointLedger struct {
	Certificates []CertifiedCheckpoint `json:",omitempty"`
	Retirements  []RetiredPrefix       `json:",omitempty"`
}

func selectCheckpointLedger(s *transactionState) *checkpointLedger {
	ledger := &checkpointLedger{}
	for _, c := range s.checkpoints {
		if c.RetiredIndex == 0 || c.RetiredIndex > s.retirement.Index {
			continue
		}
		pinned := false
		for _, pin := range s.pins {
			if pin.Checkpoint == c.Manifest.ID {
				pinned = true
				break
			}
		}
		if pinned {
			continue
		}
		ledger.Certificates = append(ledger.Certificates, c)
	}
	for index, cut := range s.retirements {
		if index < s.retirement.Index && cut.Through < s.retirement.Through {
			ledger.Retirements = append(ledger.Retirements, cut)
		}
	}
	slices.SortFunc(ledger.Certificates, func(a, b CertifiedCheckpoint) int { return strings.Compare(a.Manifest.ID, b.Manifest.ID) })
	slices.SortFunc(ledger.Retirements, func(a, b RetiredPrefix) int {
		if a.Index < b.Index {
			return -1
		}
		if a.Index > b.Index {
			return 1
		}
		return 0
	})
	return ledger
}

func (l *checkpointLedger) validate(meta OutcomeArchiveManifest) error {
	prior := ""
	for _, c := range l.Certificates {
		if !validCheckpointManifest(&c.Manifest) || c.Manifest.Cluster != meta.Cluster ||
			c.Manifest.ID <= prior || c.CertifiedIndex == 0 || c.AvailableIndex <= c.CertifiedIndex ||
			c.RetiredIndex <= c.AvailableIndex || c.RetiredIndex > meta.RetirementIndex ||
			c.Manifest.Position > meta.Through || c.Manifest.ID == meta.Checkpoint {
			return fmt.Errorf("недопустимый archived certificate")
		}
		prior = c.Manifest.ID
	}
	var index uint64
	for _, r := range l.Retirements {
		if r.Index <= index || r.Index >= meta.RetirementIndex || r.Through >= meta.Through ||
			r.Through == 0 || r.Epoch == 0 || !shaTextDigest(r.Checkpoint) || !validName(r.Database) || !validName(r.Operation) || r.MWSBytes <= 0 {
			return fmt.Errorf("недопустимый archived retirement")
		}
		index = r.Index
	}
	return nil
}

func (l *checkpointLedger) emit(put func([]byte, any) error) error {
	if l == nil {
		return nil
	}
	for _, c := range l.Certificates {
		if err := put(archiveIndexKey('h', c.Manifest.ID), c); err != nil {
			return err
		}
	}
	for _, r := range l.Retirements {
		if err := put(retirementArchiveKey(r.Index), r); err != nil {
			return err
		}
		if err := put(archiveIndexKey('o', r.Operation), r); err != nil {
			return err
		}
	}
	return nil
}

func retirementArchiveKey(index uint64) []byte {
	return archiveIndexKey('w', fmt.Sprintf("%020d", index))
}

func (s *transactionState) resolveCertificate(id string) (c CertifiedCheckpoint, found bool, err error) {
	if c, found = s.checkpoints[id]; found || s.projectedArchive == nil {
		return
	}
	i := s.projectedArchive
	if i.disk == nil && i.replayDisk == nil {
		c, found = i.certificates[id]
		return
	}
	err = i.diskView(func(v archiveIndexView) error {
		found, err = readIndexRecord(v, archiveIndexKey('h', id), &c)
		return err
	})
	return
}

func (s *transactionState) resolveRetirement(index uint64) (r RetiredPrefix, found bool, err error) {
	if r, found = s.retirements[index]; found || s.projectedArchive == nil {
		return
	}
	i := s.projectedArchive
	if i.disk == nil && i.replayDisk == nil {
		r, found = i.retirements[index]
		return
	}
	err = i.diskView(func(v archiveIndexView) error {
		found, err = readIndexRecord(v, retirementArchiveKey(index), &r)
		return err
	})
	return
}
