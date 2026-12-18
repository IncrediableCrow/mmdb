package gcs

import (
	"fmt"
	"maps"

	"mmdb/protocol"
)

// OutcomeArchiveIndex индексирует один проверенный immutable сегмент.
// Отсутствие ключа относится только к этому сегменту.
type OutcomeArchiveIndex struct {
	disk         *archiveDiskIndex
	replayDisk   *snapshotReplayStore
	scope        *incrementalArchiveScope
	transactions map[protocol.TransactionID]transactionRecord
	keys         map[TransactionKey]protocol.TransactionID
	sequences    map[uint64]protocol.TransactionID
	commands     map[CommandID]record
	certificates map[string]CertifiedCheckpoint
	retirements  map[uint64]RetiredPrefix
}

// IndexOutcomeArchive допускает к lookup только bytes согласованного manifest.
func IndexOutcomeArchive(data []byte, expected OutcomeArchiveManifest) (*OutcomeArchiveIndex, error) {
	segment, manifest, err := decodeOutcomeArchive(data)
	if err != nil {
		return nil, err
	}
	if manifest != expected {
		return nil, fmt.Errorf("archive index не соответствует согласованному manifest")
	}
	index := &OutcomeArchiveIndex{
		transactions: make(map[protocol.TransactionID]transactionRecord, len(segment.Transactions)),
		keys:         make(map[TransactionKey]protocol.TransactionID, len(segment.Transactions)),
		sequences:    make(map[uint64]protocol.TransactionID, len(segment.Transactions)),
		commands:     make(map[CommandID]record, len(segment.Commands)),
	}
	for _, r := range segment.Transactions {
		index.transactions[r.ID] = r
		index.keys[r.Key] = r.ID
		if r.Sequence != 0 {
			index.sequences[r.Sequence] = r.ID
		}
	}
	for _, r := range segment.Commands {
		index.commands[r.Command.ID] = record{command: r.Command, result: r.Result, summary: r.Summary}
	}
	return index, nil
}

func (i *OutcomeArchiveIndex) lookup(scope TransactionScope, key string, id protocol.TransactionID) (transactionRecord, bool) {
	if key != "" {
		id = i.keys[TransactionKey{Scope: scope, Key: key}]
	}
	r, ok := i.transactions[id]
	return r, ok && r.Key.Scope == scope
}

func (i *OutcomeArchiveIndex) binding(sequence uint64) (RecoveryDecision, bool) {
	r, ok := i.transactions[i.sequences[sequence]]
	return RecoveryDecision{r.TransactionOutcome, nil, r.Fingerprint, r.FullTransactionID}, ok
}

func (i *OutcomeArchiveIndex) command(c Command) (Result, bool, bool) {
	r, ok := i.commands[c.ID]
	return r.result, ok, ok && r.matches(c)
}

func extendReplayArchive(base *OutcomeArchiveIndex, delta outcomeArchive) (*OutcomeArchiveIndex, error) {
	if base == nil || base.disk != nil {
		return nil, fmt.Errorf("нет исходной projection для replay delta")
	}
	for _, r := range delta.Transactions {
		if _, ok := base.transactions[r.ID]; ok {
			return nil, fmt.Errorf("повтор transaction identity")
		}
		if _, ok := base.keys[r.Key]; ok {
			return nil, fmt.Errorf("повтор K5 identity")
		}
		if r.Sequence != 0 {
			if _, ok := base.sequences[r.Sequence]; ok {
				return nil, fmt.Errorf("повтор sequence")
			}
			base.sequences[r.Sequence] = r.ID
		}
		base.transactions[r.ID], base.keys[r.Key] = r, r.ID
	}
	for _, r := range delta.Commands {
		if _, ok := base.commands[r.Command.ID]; ok {
			return nil, fmt.Errorf("повтор command identity")
		}
		base.commands[r.Command.ID] = record{command: r.Command, result: r.Result, summary: r.Summary}
	}
	if delta.ledger != nil {
		certificates, retirements := maps.Clone(base.certificates), maps.Clone(base.retirements)
		if certificates == nil {
			certificates = make(map[string]CertifiedCheckpoint)
			retirements = make(map[uint64]RetiredPrefix)
		}
		for _, c := range delta.ledger.Certificates {
			if _, found := certificates[c.Manifest.ID]; found {
				return nil, fmt.Errorf("повтор certificate identity")
			}
			certificates[c.Manifest.ID] = c
		}
		for _, r := range delta.ledger.Retirements {
			if _, found := retirements[r.Index]; found {
				return nil, fmt.Errorf("повтор retirement identity")
			}
			retirements[r.Index] = r
		}
		base.certificates, base.retirements = certificates, retirements
	}
	return base, nil
}
