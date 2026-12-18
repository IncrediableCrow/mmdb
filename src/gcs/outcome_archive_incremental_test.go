package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestIncrementalArchiveIndexScopes(t *testing.T) {
	makeSegment := func(sequence uint64, keyName, commandName string) (outcomeArchive, transactionRecord) {
		key := TransactionKey{TransactionScope{"db", "principal"}, keyName}
		tx := transactionID("test", key)
		intent := sha256.Sum256([]byte("intent"))
		out := TransactionOutcome{ID: tx, Sequence: sequence, Decision: Abort, Reason: "ABORT",
			DecisionIndex: 2 * sequence, Released: true, Grant: GrantToken{ID: tx}}
		r := transactionRecord{TransactionOutcome: out, Key: key, Intent: intent}
		req := []TransactionRequest{
			{Operation: RegisterTransaction, Key: key, Intent: intent},
			{Operation: ChooseDecision, ID: tx, Decision: Abort},
		}
		segment := outcomeArchive{Version: 1, Cluster: "test", Epoch: 1, Through: sequence,
			RetirementIndex: 2 * sequence, Checkpoint: strings.Repeat("a", 64),
			Transactions: []transactionRecord{r}, ServiceHistory: true}
		for offset, q := range req {
			raw, err := json.Marshal(q)
			if err != nil {
				t.Fatal(err)
			}
			command := Command{ID: CommandID(fmt.Sprintf("%s-%d", commandName, offset)), Type: transactionCommand, Value: string(raw)}
			command.Envelope.Cluster = "test"
			result := Result{ID: command.ID, Index: 2*sequence - 1 + uint64(offset), Term: 1, Transaction: &out}
			segment.Commands = append(segment.Commands, snapshotRecord{Command: command, Result: result})
		}
		return segment, r
	}
	base, first := makeSegment(1, "first", "first")
	baseBytes, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	baseManifest, err := ValidateOutcomeArchive(baseBytes)
	if err != nil {
		t.Fatal(err)
	}
	root := strings.Repeat("b", 64)
	anchor := ArchiveAnchorRef{Manifest: baseManifest, Root: root}
	index, err := BuildOutcomeArchiveDisk(t.TempDir(), baseBytes, baseManifest)
	if err != nil {
		t.Fatal(err)
	}
	makeDelta := func(prior OutcomeArchiveManifest, predecessor string, segment outcomeArchive) (OutcomeArchivePublication, []byte) {
		t.Helper()
		payload, err := json.Marshal(segment)
		if err != nil {
			t.Fatal(err)
		}
		envelope := archiveDelta{Version: 2, Predecessor: predecessor, Payload: payload}
		if segment.ledger != nil {
			envelope.Version, envelope.Ledger = 3, segment.ledger
		}
		raw, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		delta, err := ValidateArchiveDelta(raw)
		if err != nil {
			t.Fatal(err)
		}
		manifest := delta.Segment
		manifest.Version, manifest.Digest = 2, delta.Digest
		manifest.Size = prior.Size + len(raw)
		manifest.Transactions += prior.Transactions
		manifest.Commands += prior.Commands
		return OutcomeArchivePublication{Manifest: manifest, Anchor: anchor, Delta: delta}, raw
	}
	check := func(index *OutcomeArchiveIndex, r transactionRecord, want bool) {
		t.Helper()
		got, found, err := index.resolveLookup(r.Key.Scope, r.Key.Key, r.ID)
		if err != nil || found != want || found && got.TransactionOutcome != r.TransactionOutcome {
			t.Fatalf("неверный результат lookup: %v, %v, %v", got, found, err)
		}
	}
	second, secondRecord := makeSegment(2, "second", "second")
	retired := RetiredPrefix{Operation: "original-retirement", Checkpoint: base.Checkpoint, Database: "db",
		Index: 2, Through: 1, Epoch: 1, MWSBytes: 127}
	second.ledger = &checkpointLedger{Retirements: []RetiredPrefix{retired}}
	pub2, raw2 := makeDelta(baseManifest, root, second)
	bad := pub2
	bad.Manifest.Commands++
	if _, err := index.ExtendArchiveIndex(bad, raw2, nil); err == nil {
		t.Fatal("принято неполное покрытие")
	}
	next, err := index.ExtendArchiveIndex(pub2, raw2, nil)
	if err != nil {
		t.Fatal(err)
	}
	index.RetireDerivedGeneration(next, func(string) {})
	if index.disk.retired.Load() {
		t.Fatal("общий base передан на очистку")
	}
	for _, fixture := range []struct {
		index *OutcomeArchiveIndex
		found bool
	}{{index, false}, {next, true}} {
		_, _, _, archivedLifecycle, err := fixture.index.resolveApply("new-command", "", retired.Operation, "")
		if err != nil || archivedLifecycle != fixture.found {
			t.Fatalf("неверный scope lifecycle identity: archived=%v err=%v", archivedLifecycle, err)
		}
		state := newTransactions()
		state.projectedArchive = fixture.index
		result, found, err := state.resolveRetirement(retired.Index)
		if err != nil || found != fixture.found || found && result != retired {
			t.Fatalf("потерян исходный retirement, result=%+v found=%v err=%v", result, found, err)
		}
	}
	check(index, first, true)
	check(index, secondRecord, false)
	check(next, secondRecord, true)
	conflict, _ := makeSegment(3, "third", "second")
	conflictPub, conflictRaw := makeDelta(pub2.Manifest, pub2.Manifest.Digest, conflict)
	if _, err := next.ExtendArchiveIndex(conflictPub, conflictRaw, nil); err == nil {
		t.Fatal("принят повтор command identity")
	}
	check(next, secondRecord, true)
	duplicateKey, _ := makeSegment(3, "second", "different-command")
	duplicateSequence, _ := makeSegment(2, "duplicate-sequence", "other-command")
	duplicateSequence.Through, duplicateSequence.RetirementIndex = 3, 6
	for _, conflict := range []outcomeArchive{duplicateKey, duplicateSequence} {
		pub, raw := makeDelta(pub2.Manifest, pub2.Manifest.Digest, conflict)
		if err := next.CheckArchiveIndexDelta(root, pub.Delta, raw); err == nil {
			t.Fatal("ACK не отклонил конфликт исторического ключа или sequence")
		}
	}
	validation, err := beginRecoveryIndexValidation(next)
	if err != nil || validation == nil {
		t.Fatalf("не удалось открыть scope проверки P8: %v", err)
	}
	if err := validation.view(func(archiveIndexView) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := validation.verify(); err != nil {
		t.Fatal(err)
	}
	third, thirdRecord := makeSegment(3, "third", "third")
	pub3, raw3 := makeDelta(pub2.Manifest, pub2.Manifest.Digest, third)
	entered, resume := make(chan struct{}), make(chan struct{})
	type extension struct {
		index *OutcomeArchiveIndex
		err   error
	}
	published := make(chan extension, 1)
	go func() {
		i, err := next.ExtendArchiveIndex(pub3, raw3, func(phase string) {
			if phase == "archive-delta.incremental-transaction" {
				close(entered)
				<-resume
			}
		})
		published <- extension{i, err}
	}()
	select {
	case early := <-published:
		t.Fatalf("update завершился до точки проверки: %v", early.err)
	case <-entered:
	}
	type lookup struct {
		found bool
		err   error
	}
	oldLookup := make(chan lookup, 1)
	go func() {
		_, found, err := next.resolveID(thirdRecord.ID)
		oldLookup <- lookup{found, err}
	}()
	close(resume)
	result := <-published
	newest, err := result.index, result.err
	if err != nil {
		t.Fatal(err)
	}
	if err := validation.view(func(archiveIndexView) error {
		t.Fatal("P8 принял следующую пачку из другого поколения индекса")
		return nil
	}); err == nil {
		t.Fatal("P8 не обнаружил смену поколения при чтении")
	}
	if err := validation.verify(); err == nil {
		t.Fatal("P8 принял результат после смены поколения индекса")
	}
	if old := <-oldLookup; old.err != nil || old.found {
		t.Fatalf("reader предыдущего scope увидел новый ключ: %v", old)
	}
	if newest.scope.file != next.scope.file || newest.disk != index.disk || !newest.MatchesManifest(pub3.Manifest) {
		t.Fatal("создан новый базовый индекс или потерян binding scope")
	}
	check(next, thirdRecord, false)
	check(newest, first, true)
	check(newest, secondRecord, true)
	check(newest, thirdRecord, true)
	r, found, err := newest.resolveSequence(3)
	if err != nil || !found || r.ID != thirdRecord.ID {
		t.Fatal("потеряна привязка sequence", err)
	}
	command, found, err := newest.resolveCommand("third-1")
	if err != nil || !found || command.result.Index != 6 {
		t.Fatal("потерян исходный command result", err)
	}
	seal := newest.scope.file.seal
	normalizeArchiveTestMtime(t, seal)
	validation, err = beginRecoveryIndexValidation(newest)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(seal.path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var tail [1]byte
	if _, err := file.ReadAt(tail[:], seal.info.Size()-1); err != nil {
		file.Close()
		t.Fatal(err)
	}
	tail[0] ^= 1
	_, writeErr := file.WriteAt(tail[:], seal.info.Size()-1)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("изменить файл индекса: %v, %v", writeErr, closeErr)
	}
	if err := os.Chtimes(seal.path, seal.info.ModTime(), seal.info.ModTime()); err != nil {
		t.Fatal(err)
	}
	verifyErr := validation.verify()
	if !seal.current() || verifyErr == nil {
		after, statErr := os.Stat(seal.path)
		_, observedFound, observedErr := newest.resolveID(thirdRecord.ID)
		if statErr == nil {
			t.Logf("stat: sameFile=%t size=%d→%d mtime=%s→%s", os.SameFile(seal.info, after), seal.info.Size(), after.Size(), seal.info.ModTime(), after.ModTime())
		} else {
			t.Logf("stat: %v", statErr)
		}
		t.Fatalf("финальная сверка P8 при прежнем stat: verify=%v, exact lookup: found=%t err=%v", verifyErr, observedFound, observedErr)
	}
	if err := os.Remove(newest.scope.file.seal.path); err != nil {
		t.Fatal(err)
	}
	if _, _, err := newest.resolveID(thirdRecord.ID); err == nil {
		t.Fatal("отсутствующий suffix привёл к ложному NOT_FOUND")
	}
}
