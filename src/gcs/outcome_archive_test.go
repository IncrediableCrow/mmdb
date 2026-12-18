package gcs

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"mmdb/protocol"
)

func TestOutcomeArchivePublication(t *testing.T) {
	id := Identity{Cluster: "test", Epoch: 1, Voters: [3]protocol.MemberID{1, 2, 3}, DynamicMembership: true, DevelopmentCapacity: true}
	m := newMachine(id)
	a, b := Origin{1, 1, "pg-a"}, Origin{2, 1, "pg-b"}
	m.transactions.readiness[1] = Readiness{Origin: a, Ready: true, Watermark: 1}
	m.transactions.readiness[2] = Readiness{Origin: b, Ready: true, Watermark: 1}
	m.transactions.floor = 1
	cp := strings.Repeat("a", 64)
	cut := RetiredPrefix{Checkpoint: cp, Database: "db", Epoch: 1, Index: 9, Through: 1}
	m.transactions.retirement = cut
	key := TransactionKey{TransactionScope{"db", "principal"}, "key"}
	tx := transactionID(id.Cluster, key)
	intent := sha256.Sum256([]byte("intent"))
	grant := GrantToken{ID: tx, Origin: a, Index: 2}
	fingerprint := sha256.Sum256([]byte("old MWS"))
	out := TransactionOutcome{ID: tx, Grant: grant, Decision: Commit, Sequence: 1, DecisionIndex: 3, Released: true, ReceiptCount: 2}
	m.transactions.records[tx] = transactionRecord{TransactionOutcome: out, Key: key, Intent: intent, FullTransactionID: 42,
		Fingerprint: fingerprint, RetiredMaterial: true, MaterialSize: 7}
	add := func(id CommandID, index uint64, q TransactionRequest, o TransactionOutcome, summary *decisionSummary) {
		t.Helper()
		raw, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		m.records[id] = record{command: Command{Envelope: protocol.Envelope{Cluster: "test"}, ID: id, Type: transactionCommand, Value: string(raw)},
			result: Result{ID: id, Index: index, Term: 1, Transaction: &o}, summary: summary}
	}
	add("register", 1, TransactionRequest{Operation: RegisterTransaction, Key: key, Intent: intent}, TransactionOutcome{ID: tx}, nil)
	add("commit", 3, TransactionRequest{Operation: ChooseDecision, ID: tx, Decision: Commit, Fingerprint: fingerprint, FullTransactionID: 42}, out,
		&decisionSummary{Checkpoint: cp, Size: 7, Retirement: 9})
	manifest, data, err := captureOutcomeArchive(id, m.transactions, m.records, cut)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("atomic-admission-needs-explicit-delta-version", func(t *testing.T) {
		active := m.transactions.clone()
		active.archiveAnchor.Root = strings.Repeat("b", 64)
		records := cloneRecords(m.records)
		registration := records["register"]
		req, err := decodeTransaction(registration.command.Value)
		if err != nil {
			t.Fatal(err)
		}
		req.Operation, req.Origin = RegisterAndAdmit, a
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		registration.command.Value = string(body)
		registration.command.Envelope.Member = a.Member
		registration.result.Index = grant.Index
		registration.result.Transaction = &TransactionOutcome{ID: tx, Grant: grant}
		records["register"] = registration
		if _, _, err := captureArchiveDelta(id, active, records, 3); err == nil {
			t.Fatal("legacy delta v3 принял atomic admission")
		}
		manifest, raw, err := captureArchiveDelta(id, active, records, 4)
		if err != nil || manifest.Version != 4 {
			t.Fatalf("delta v4 не сохранил atomic binding: %v", err)
		}
		got, err := ValidateArchiveDelta(raw)
		if err != nil || got != manifest {
			t.Fatalf("неверный manifest delta v4: %v", err)
		}
	})
	t.Run("closed-retry-blocks-archive-retirement", func(t *testing.T) {
		for _, command := range []CommandID{"register", "commit"} {
			t.Run(string(command), func(t *testing.T) {
				retained := cloneRecords(m.records)
				delete(retained, command)
				_, _, err := captureOutcomeArchive(id, m.transactions, retained, cut)
				if err == nil || !strings.Contains(err.Error(), "неполное покрытие archive records") {
					t.Fatalf("ожидался отказ retirement завершённой транзакции: %v", err)
				}
				if got := m.transactions.records[tx]; got.TransactionOutcome != out || got.Fingerprint != fingerprint {
					t.Fatal("проверка покрытия изменила согласованный outcome binding")
				}
			})
		}
		// Даже при успешном decode outcome-only сегмента старое apply
		// связывает освобождение slot с удалением command response.
		segment, _, err := decodeOutcomeArchive(data)
		if err != nil {
			t.Fatal(err)
		}
		segment.Commands = nil
		candidate := *m
		candidate.transactions = m.transactions.clone()
		candidate.transactions.historyBytes = 4096
		code, changed, err := candidate.applyArchiveRetirement(cut.Index+1, "closed-retry", OutcomeArchivePublication{}, nil, segment)
		if err != nil || changed || code != "archive_retirement_empty" {
			t.Fatalf("outcome-only retirement: code=%q changed=%v err=%v", code, changed, err)
		}
		if _, ok := candidate.transactions.records[tx]; !ok || candidate.transactions.historyBytes != 4096 {
			t.Fatal("неприменённый retirement изменил регистрацию или бюджет")
		}
	})
	m2, data2, err := captureOutcomeArchive(id, m.transactions, m.records, cut)
	if err != nil || manifest != m2 || !bytes.Equal(data, data2) {
		t.Fatal("недетерминированный archive", err)
	}
	newCut := cut
	newCut.Index++
	newCut.Through++
	newManifest, newData, err := captureOutcomeArchive(id, m.transactions, m.records, newCut)
	if err != nil {
		t.Fatal(err)
	}
	derived, err := DeriveHistoricalArchive(newData, newManifest, manifest)
	if err != nil || !bytes.Equal(derived, data) {
		t.Fatal("кумулятивный архив не восстановил прежние bytes", err)
	}
	add("maintenance", cut.Index, TransactionRequest{Operation: RetireMWS, Lifecycle: &LifecycleRequest{ID: "cut"}}, TransactionOutcome{}, nil)
	withService, serviceData, err := captureOutcomeArchive(id, m.transactions, m.records, newCut, true)
	if err != nil || !withService.ServiceHistory || withService.Commands != manifest.Commands+1 {
		t.Fatal("служебный command result не включён в архив", err)
	}
	root := strings.Repeat("a", 64)
	delta, err := json.Marshal(archiveDelta{Version: 2, Predecessor: root, Payload: serviceData})
	if err != nil {
		t.Fatal(err)
	}
	deltaManifest, err := ValidateArchiveDelta(delta)
	if err != nil || deltaManifest.Segment != withService || deltaManifest.Predecessor != root {
		t.Fatal("неверный staged delta", err)
	}
	for _, invalid := range [][]byte{
		bytes.Replace(delta, []byte(root), []byte("неверный predecessor"), 1),
		bytes.Replace(delta, []byte(`"ServiceHistory":true`), []byte(`"ServiceHistory":false`), 1),
		append(bytes.Clone(delta), '\n'),
	} {
		if _, err := ValidateArchiveDelta(invalid); err == nil {
			t.Fatal("принят неверный staged delta")
		}
	}
	var successorPayload outcomeArchive
	if err := json.Unmarshal(serviceData, &successorPayload); err != nil {
		t.Fatal(err)
	}
	successorPayload.RetirementIndex++
	successorPayload.Through++
	successorBody, err := json.Marshal(successorPayload)
	if err != nil {
		t.Fatal(err)
	}
	successor, err := json.Marshal(archiveDelta{Version: 2, Predecessor: deltaManifest.Digest, Payload: successorBody})
	if err != nil {
		t.Fatal(err)
	}
	if err := VisitArchiveDeltaChain(root, successor, nil, nil); err == nil {
		t.Fatal("принята цепочка без predecessor")
	}
	if err := VisitArchiveDeltaChain(root, successor, func(string) ([]byte, error) {
		return successor, nil
	}, nil); err == nil {
		t.Fatal("принят другой predecessor")
	}
	sameCut, err := json.Marshal(archiveDelta{Version: 2, Predecessor: deltaManifest.Digest, Payload: serviceData})
	if err != nil {
		t.Fatal(err)
	}
	if err := VisitArchiveDeltaChain(root, sameCut, func(string) ([]byte, error) {
		return delta, nil
	}, nil); err == nil {
		t.Fatal("принят predecessor с той же границей retirement")
	}
	var visited []string
	err = VisitArchiveDeltaChain(root, successor, func(string) ([]byte, error) {
		return delta, nil
	}, func(meta ArchiveDeltaManifest, _ []byte) error {
		visited = append(visited, meta.Digest)
		return nil
	})
	latest, latestErr := ValidateArchiveDelta(successor)
	if err != nil || latestErr != nil || len(visited) != 2 || visited[0] != latest.Digest || visited[1] != deltaManifest.Digest {
		t.Fatal("неверный canonical порядок delta", err)
	}
	derived, err = DeriveHistoricalArchive(serviceData, withService, manifest)
	if err != nil || !bytes.Equal(derived, data) {
		t.Fatal("расширенный архив не восстановил legacy projection", err)
	}
	dir := t.TempDir()
	missing := errors.New("отсутствует обязательный predecessor")
	_, err = buildOutcomeArchiveDisk(dir, nil, func(add func(outcomeArchive) error) (OutcomeArchiveManifest, error) {
		if err := add(successorPayload); err != nil {
			return OutcomeArchiveManifest{}, err
		}
		return OutcomeArchiveManifest{}, missing
	})
	files, readErr := os.ReadDir(dir)
	if !errors.Is(err, missing) || readErr != nil || len(files) != 0 {
		t.Fatalf("частичный индекс сохранился после ошибки обхода: %v, %v, %v", err, readErr, files)
	}
	serviceIndex, err := BuildOutcomeArchiveDisk(t.TempDir(), serviceData, withService)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := serviceIndex.resolveCommand("maintenance")
	if err != nil || !found || got.result.Index != cut.Index || *got.result.Transaction != (TransactionOutcome{}) {
		t.Fatal("потерян исходный служебный результат", got, err)
	}
	delete(m.records, "maintenance")
	wrongDigest := manifest
	wrongDigest.Digest = strings.Repeat("f", 64)
	if _, err := DeriveHistoricalArchive(newData, newManifest, wrongDigest); err == nil {
		t.Fatal("принята неправильная archive dependency")
	}
	index, err := IndexOutcomeArchive(data, manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, byKey := range []string{"", key.Key} {
		got, ok := index.lookup(key.Scope, byKey, tx)
		if !ok || got.TransactionOutcome != out || got.Intent != intent {
			t.Fatal("неверный поиск archive transaction")
		}
	}
	if _, ok := index.lookup(TransactionScope{"db", "other"}, key.Key, ""); ok {
		t.Fatal("поиск нарушил границу principal")
	}
	if got, ok := index.binding(1); !ok || got.Outcome != out || got.Fingerprint != fingerprint || got.FullTransactionID != 42 {
		t.Fatal("неверный archive binding")
	}
	registration := m.records["register"].command
	if got, ok, exact := index.command(registration); !ok || !exact || got.Index != 1 {
		t.Fatal("неверный archive command result")
	}
	registration.Value += " "
	if _, ok, exact := index.command(registration); !ok || exact {
		t.Fatal("принята изменённая команда")
	}
	changed := manifest
	changed.Transactions++
	if _, err := IndexOutcomeArchive(data, changed); err == nil {
		t.Fatal("индекс создан для другого manifest")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*outcomeArchive)
	}{
		{"missing-command", func(v *outcomeArchive) { v.Commands = v.Commands[:1] }},
		{"wrong-binding", func(v *outcomeArchive) { v.Transactions[0].Key.Scope.Principal = "other" }},
		{"wrong-fingerprint", func(v *outcomeArchive) { v.Transactions[0].Fingerprint[0]++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var v outcomeArchive
			if err := json.Unmarshal(data, &v); err != nil {
				t.Fatal(err)
			}
			tc.mutate(&v)
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ValidateOutcomeArchive(raw); err == nil {
				t.Fatal("ошибочный archive принят")
			}
		})
	}
	q := TransactionRequest{Operation: AcknowledgeOutcomeArchive, Origin: a, Lifecycle: &LifecycleRequest{Through: cut.Index, Checkpoint: strings.Repeat("b", 64)}}
	if _, why, changed := m.acknowledgeOutcomeArchive(id, 10, q); why != "archive_digest" || changed {
		t.Fatal(why, changed)
	}
	// Файл с правильной структурой может не совпадать с согласованным набором.
	var edited outcomeArchive
	if err := json.Unmarshal(data, &edited); err != nil {
		t.Fatal(err)
	}
	edited.Commands[0].Result.Term++
	editedBytes, err := json.Marshal(edited)
	if err != nil {
		t.Fatal(err)
	}
	editedManifest, err := ValidateOutcomeArchive(editedBytes)
	if err != nil || editedManifest.Transactions != manifest.Transactions || editedManifest.Commands != manifest.Commands {
		t.Fatal("контрольный файл должен пройти структурную проверку", err)
	}
	q.Lifecycle.Checkpoint = editedManifest.Digest
	if _, why, changed := m.acknowledgeOutcomeArchive(id, 10, q); why != "archive_digest" || changed {
		t.Fatal("принят изменённый набор результатов", why, changed)
	}
	q.Lifecycle.Checkpoint = manifest.Digest
	if _, why, changed := m.acknowledgeOutcomeArchive(id, 11, q); why != "" || !changed || m.transactions.archive.PublishedIndex != 0 {
		t.Fatal(why, changed)
	}
	if _, why, changed := m.acknowledgeOutcomeArchive(id, 12, q); why != "" || changed {
		t.Fatal(why, changed)
	}
	q.Origin = b
	if _, why, changed := m.acknowledgeOutcomeArchive(id, 13, q); why != "" || !changed || m.transactions.archive.PublishedIndex != 13 {
		t.Fatal(why, changed)
	}
	if original := m.transactions.records[tx]; original.TransactionOutcome != out {
		t.Fatal("публикация изменила исход")
	}
	extended, _, err := captureOutcomeArchive(id, m.transactions, m.records, cut, true)
	if err != nil {
		t.Fatal(err)
	}
	q.Lifecycle.ID, q.Lifecycle.Checkpoint = ArchiveServiceHistory, extended.Digest
	q.Origin = a
	m.transactions.historyBytes = developmentHistoryBudget - maintenanceReserve
	if _, code, changed := m.acknowledgeOutcomeArchive(id, 14, q); code != "archive_prerequisites" || changed {
		t.Fatal("исчерпанный резерв не остановил новую публикацию", code)
	}
	m.transactions.historyBytes = developmentAdmissionBudget
	if _, code, changed := m.acknowledgeOutcomeArchive(id, 15, q); code != "" || !changed || m.transactions.archive.PublishedIndex != 0 {
		t.Fatal("недопустимый результат первого ACK при заполненном admission", code)
	}
	m.transactions.readiness[1] = Readiness{Origin: a, Watermark: 1}
	q.Origin = b
	if _, code, changed := m.acknowledgeOutcomeArchive(id, 16, q); code != "" || !changed || m.transactions.archive.PublishedIndex != 16 {
		t.Fatal("потерян durable ACK при временной неготовности того же origin", code)
	}
	t.Run("delta-ack", func(t *testing.T) {
		state := m.transactions
		state.readiness[1] = Readiness{Origin: a, Watermark: 1, Ready: true}
		state.activeArchive = state.archive
		state.archiveAnchor = ArchiveAnchor{Publication: state.archive, Index: 20, Root: strings.Repeat("a", 64)}
		state.retirement.Index, state.retirement.Through = 30, 2
		deltaManifest, delta, err := captureArchiveDelta(id, state, m.records)
		if err != nil {
			t.Fatal(err)
		}
		if err := BuildArchiveDeltaCandidateDisk(t.TempDir(), state.archiveAnchor, data, deltaManifest, delta); err == nil {
			t.Fatal("принят anchor с другим manifest")
		}
		duplicate := state.archiveAnchor
		duplicate.Publication.Manifest = manifest
		if err := BuildArchiveDeltaCandidateDisk(t.TempDir(), duplicate, data, deltaManifest, delta); err == nil {
			t.Fatal("одна transaction identity принята дважды")
		}
		ack := TransactionRequest{Operation: AcknowledgeArchiveDelta, Origin: a,
			Lifecycle: &LifecycleRequest{ID: state.archiveAnchor.Root, Checkpoint: deltaManifest.Digest, Through: state.retirement.Index}}
		check := func(at uint64, reason string, changed bool) {
			t.Helper()
			_, got, applied := m.acknowledgeArchiveDelta(id, at, ack)
			if got != reason || applied != changed {
				t.Fatalf("delta ACK %d: %s %v", at, got, applied)
			}
		}
		t.Run("checkpoint-ledger-coverage", func(t *testing.T) {
			old := RetiredPrefix{Operation: "original", Checkpoint: state.retirement.Checkpoint,
				Database: state.retirement.Database, Index: 25, Through: 1, Epoch: id.Epoch, MWSBytes: 127}
			state.retirements[old.Index] = old
			defer delete(state.retirements, old.Index)
			for _, mutate := range []func(*checkpointLedger){
				func(l *checkpointLedger) { l.Retirements = nil },
				func(l *checkpointLedger) { l.Retirements[0].MWSBytes++ },
			} {
				_, raw, err := captureArchiveDelta(id, state, m.records, 3)
				if err != nil {
					t.Fatal(err)
				}
				var envelope archiveDelta
				if err := json.Unmarshal(raw, &envelope); err != nil {
					t.Fatal(err)
				}
				mutate(envelope.Ledger)
				raw, err = json.Marshal(envelope)
				if err != nil {
					t.Fatal(err)
				}
				modified, err := ValidateArchiveDelta(raw)
				if err != nil {
					t.Fatal("контрольный envelope должен пройти структурную проверку", err)
				}
				request := ack
				binding := *request.Lifecycle
				request.Lifecycle = &binding
				binding.ArchiveDeltaVersion, binding.Checkpoint = 3, modified.Digest
				if _, why, changed := m.acknowledgeArchiveDelta(id, 31, request); why != "archive_delta_coverage" || changed {
					t.Fatal("ACK принял изменённое ledger coverage", why)
				}
			}
		})
		ack.Lifecycle.ID = strings.Repeat("b", 64)
		check(31, "archive_delta_predecessor", false)
		ack.Lifecycle.ID = state.archiveAnchor.Root
		ack.Lifecycle.Checkpoint = strings.Repeat("c", 64)
		check(32, "archive_delta_coverage", false)
		ack.Lifecycle.Checkpoint = deltaManifest.Digest
		ack.Origin.Epoch++
		check(33, "archive_delta_prerequisites", false)
		ack.Origin = a
		check(34, "", true)
		check(35, "", false)
		if state.deltaAgreement.AgreedIndex != 0 {
			t.Fatal("один holder засчитан дважды")
		}
		ack.Origin = b
		check(36, "", true)
		if state.deltaAgreement.AgreedIndex != 36 || state.deltaAgreement.CandidateRoot != deltaManifest.Digest ||
			state.activeArchive != state.archiveAnchor.Publication || len(state.records) != 1 {
			t.Fatal("agreement изменил authoritative scope или capacity")
		}
		bad := TransactionRequest{Operation: ActivateArchiveDelta, Origin: a,
			Lifecycle: &LifecycleRequest{ID: "activation", Through: 36, Checkpoint: strings.Repeat("d", 64)}}
		if code, changed, err := m.activateArchiveDelta(id, 37, bad); code != "archive_delta_activation" || changed || err != nil {
			t.Fatal("принят неверный CandidateRoot", code, err)
		}
		bad.Lifecycle.Checkpoint = deltaManifest.Digest
		if code, changed, err := m.activateArchiveDelta(id, 37, bad); code != "archive_delta_availability" || changed || err != nil {
			t.Fatal("активация без availability", code, err)
		}
	})

}
