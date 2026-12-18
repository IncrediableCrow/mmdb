package gcs

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"

	"mmdb/protocol"
)

const RetireActiveArchive TransactionOperation = "retire-active-archive"

type ActiveArchiveInstaller func(OutcomeArchivePublication, []byte) (*OutcomeArchiveIndex, error)

// archiveRecords восстанавливает временное представление для replay,
// компактации и согласования следующего кумулятивного сегмента.
func (i *OutcomeArchiveIndex) archiveRecords() (map[protocol.TransactionID]transactionRecord, map[CommandID]record, error) {
	if i.disk == nil && i.replayDisk == nil {
		return i.transactions, i.commands, nil
	}
	txs := make(map[protocol.TransactionID]transactionRecord)
	cmds := make(map[CommandID]record)
	err := i.diskView(func(b archiveIndexView) error {
		if err := b.each('t', func(raw []byte) error {
			var r transactionRecord
			if err := json.Unmarshal(raw, &r); err != nil {
				return err
			}
			txs[r.ID] = r
			return nil
		}); err != nil {
			return err
		}
		return b.each('c', func(raw []byte) error {
			var r snapshotRecord
			if err := json.Unmarshal(raw, &r); err != nil {
				return err
			}
			cmds[r.Command.ID] = record{command: r.Command, result: r.Result, summary: r.Summary}
			return nil
		})
	})
	return txs, cmds, err
}

func (m *machine) retireActiveArchive(id Identity, index uint64, q TransactionRequest) (string, bool, error) {
	t, l := m.transactions, q.Lifecycle
	pub := t.archive
	if q.Operation == ActivateArchiveDelta {
		return m.activateArchiveDelta(id, index, q)
	}
	if l == nil || !validName(l.ID) || !validOrigin(id, q.Origin) || !t.eligible(q.Origin) || t.draining(q.Origin.Member) ||
		t.lifecycleUsed(l.ID) || !id.DynamicMembership || !t.quiescent() || t.maintenance != nil || id.learner != 0 ||
		pub.PublishedIndex == 0 || l.Through != pub.PublishedIndex || l.Checkpoint != pub.Manifest.Digest ||
		pub.Manifest.RetirementIndex != t.retirement.Index || pub.Manifest.Epoch != id.Epoch ||
		t.activeArchive.PublishedIndex >= pub.PublishedIndex {
		return "archive_retirement_prerequisites", false, nil
	}
	copies := 0
	for _, copy := range pub.Copies {
		if validOrigin(id, copy) && t.eligible(copy) && !t.draining(copy.Member) {
			copies++
		}
	}
	cert := t.checkpoints[pub.Manifest.Checkpoint]
	if copies < 2 || cert.AvailableIndex == 0 || cert.RetiredIndex != 0 ||
		cert.Manifest.Position != pub.Manifest.Through || !t.retentionSuffixIntactForReplay(cert.Manifest, m.replaying) {
		return "archive_retirement_availability", false, nil
	}
	for _, pin := range t.pins {
		if !pin.Certified || pin.TailStart <= pub.Manifest.Through {
			return "archive_retirement_pin", false, nil
		}
	}
	manifest, material, err := captureOutcomeArchive(id, t, m.records, t.retirement, pub.Manifest.ServiceHistory)
	if err != nil {
		return "", false, err
	}
	if manifest != pub.Manifest {
		return "archive_retirement_coverage", false, nil
	}
	segment, _, err := decodeOutcomeArchive(material)
	if err != nil {
		return "", false, err
	}
	return m.applyArchiveRetirement(index, l.ID, pub, material, segment)
}

func (m *machine) applyArchiveRetirement(index uint64, operation string, pub OutcomeArchivePublication, material []byte, segment outcomeArchive) (string, bool, error) {
	t := m.transactions
	var released int
	for _, r := range segment.Commands {
		if stored, ok := m.records[r.Command.ID]; ok {
			released += retainedTransactionBytes(m.identity, stored.command, stored.result)
			if stored.summary != nil {
				released += base64.StdEncoding.EncodedLen(stored.summary.Size)
			}
		}
	}
	count, terminal := 0, 0
	for _, r := range segment.Transactions {
		if current, ok := t.records[r.ID]; ok {
			count++
			if r.AtomicAllocation != 0 && r.AtomicDecision != 0 {
				if !archiveEligible(current, t.retirement) || !reflect.DeepEqual(current, r) {
					return "archive_retirement_coverage", false, nil
				}
				terminal++
			}
		}
	}
	if count == 0 || released == 0 && terminal != count || released > t.historyBytes {
		return "archive_retirement_empty", false, nil
	}
	var err error
	var archive *OutcomeArchiveIndex
	if m.semanticReplay != nil {
		archive, err = m.semanticReplay.retire(segment, pub.Manifest.Version == 1)
	} else if m.replaying {
		if pub.Manifest.Version == 2 {
			archive, err = extendReplayArchive(t.projectedArchive, segment)
		} else {
			archive, err = IndexOutcomeArchive(material, pub.Manifest)
		}
	} else if m.installActiveArchive != nil {
		archive, err = m.installActiveArchive(pub, material)
	} else {
		err = fmt.Errorf("не настроена подготовка обязательного archive index")
	}
	if err != nil {
		return "", false, err
	}
	for _, r := range segment.Transactions {
		delete(t.records, r.ID)
	}
	for _, r := range segment.Commands {
		if _, found := m.records[r.Command.ID]; found {
			delete(m.records, r.Command.ID)
			if m.semanticReplay == nil {
				m.removedArchiveCommands = append(m.removedArchiveCommands, r.Command.ID)
			}
		}
	}
	if segment.ledger != nil {
		for _, c := range segment.ledger.Certificates {
			delete(t.checkpoints, c.Manifest.ID)
		}
		for _, r := range segment.ledger.Retirements {
			delete(t.retirements, r.Index)
			delete(t.usedLifecycle, r.Operation)
		}
	}
	t.historyBytes -= released
	t.activeArchive, t.projectedArchive = pub, archive
	t.archiveRetirementIndex = index
	t.usedLifecycle[operation] = true
	if m.replaying {
		m.replayedArchive = material
	}
	return "", true, nil
}

func mergeArchiveCommands(records map[CommandID]record, archive *OutcomeArchiveIndex) error {
	_, commands, err := archive.archiveRecords()
	if err != nil {
		return err
	}
	for id, r := range commands {
		if _, duplicate := records[id]; duplicate {
			return fmt.Errorf("archive command дублирует active record")
		}
		records[id] = r
	}
	return nil
}
