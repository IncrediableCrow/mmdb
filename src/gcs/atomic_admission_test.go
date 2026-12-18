package gcs

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func TestAtomicAdmissionDoesNotLeakUngrant(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b := Origin{1, id.Epoch, "atomic-a"}, Origin{2, id.Epoch, "atomic-b"}
	for _, origin := range []Origin{a, b} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	req := TransactionRequest{Operation: RegisterAndAdmit, Origin: a, Intent: [32]byte{1},
		Key: TransactionKey{TransactionScope{"db", "role"}, "auto-atomic-1"}}
	first := h.apply(req, "")
	if first.Grant.Index == 0 || first.Grant.ID != first.ID || first.Grant.Origin != a || h.a.transactions.active != first.ID {
		t.Fatal("RegisterAndAdmit не выдал согласованный GRANT", first)
	}
	// Повторяется уже согласованная команда, включая её исходный ID.
	originalID := CommandID(fmt.Sprintf("tx-%d", first.Grant.Index))
	original := h.a.records[originalID]
	repeat := func(c Command, want string) {
		t.Helper()
		data, err := encode(id, c)
		if err != nil {
			t.Fatal(err)
		}
		index := h.a.applied + 1
		for _, m := range []*machine{h.a, h.b} {
			r, err := m.apply(entry(index, data))
			if err != nil || r == nil || r.result.Rejection != want {
				t.Fatalf("повтор admission: %+v / %v", r, err)
			}
			if want == "" && (r.result.Index != first.Grant.Index || *r.result.Transaction != first) {
				t.Fatal("повтор изменил исходный результат")
			}
		}
	}
	repeat(original.command, "")
	conflict := original.command
	req.Intent = [32]byte{2}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	conflict.Value = string(raw)
	repeat(conflict, "conflicting_key")
	for i := range developmentTransactions {
		req.Key.Key = fmt.Sprintf("auto-atomic-rejected-%d", i)
		h.apply(req, "admission_occupied")
	}
	if len(h.a.transactions.records) != 1 {
		t.Fatal("отклонённый RegisterAndAdmit занял registration slots")
	}
	// Отказ процесса после agreement оставляет согласованный token
	// действующему recovery, который сериализуется с выбором COMMIT.
	resolved := h.apply(TransactionRequest{Operation: ResolveTransaction, ID: first.ID, Token: first.Grant, Origin: b}, "")
	if !resolved.Released || resolved.Reason != "REVOKED" || h.a.transactions.active != "" {
		t.Fatal("не завершён восстановленный GRANT", resolved)
	}
	h.apply(TransactionRequest{Operation: ChooseDecision, ID: first.ID, Token: first.Grant, Origin: a,
		Decision: Commit}, "stale_grant")
	next := h.apply(req, "")
	if next.Grant.Index <= first.Grant.Index || next.ID == first.ID || len(h.a.transactions.records) != 2 {
		t.Fatal("следующий запрос не получил отдельный GRANT", next)
	}
}

// Повторяет прежний сценарий отклонённого admission с новым выданным номером.
func TestAtomicRetryPreservesRejectedAdmission(t *testing.T) {
	id := fixtureConfig(1).Identity
	id.DynamicMembership, id.DevelopmentCapacity = true, true
	h := transactionMachineTest{t, newMachine(id), newMachine(id)}
	a, b := Origin{1, id.Epoch, "atomic-a"}, Origin{2, id.Epoch, "atomic-b"}
	for _, origin := range []Origin{a, b} {
		h.apply(TransactionRequest{Operation: RegisterGeneration, Origin: origin}, "")
		h.apply(TransactionRequest{Operation: PublishReadiness, Origin: origin, EvidenceVersion: 1, Ready: true}, "")
	}
	q := TransactionRequest{Operation: RegisterAndAdmit, Origin: a, Intent: [32]byte{1},
		Key: TransactionKey{TransactionScope{"db", "role"}, "auto-atomic-holding"}}
	held := h.apply(q, "")
	q.Key.Key = "auto-atomic-delayed"
	body, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	req := atomicRetryRequest{Phase: "reserve", Owner: a, Intent: sha256.Sum256(body)}
	apply := func(req atomicRetryRequest) Result {
		t.Helper()
		value, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		c := command(fmt.Sprintf("atomic-retry-%x", sha256.Sum256(value)), string(value))
		c.Type = atomicRetryCommand
		raw, err := encode(id, c)
		if err != nil {
			t.Fatal(err)
		}
		e := entry(h.a.applied+1, raw)
		left, err := h.a.apply(e)
		if err != nil || left == nil {
			t.Fatalf("apply: %v", err)
		}
		right, err := h.b.apply(e)
		if err != nil || !reflect.DeepEqual(left, right) || !reflect.DeepEqual(h.a.transactions, h.b.transactions) {
			t.Fatalf("apply не детерминирован: %v", err)
		}
		return left.result
	}
	unissued := req
	unissued.Phase, unissued.Slot, unissued.Admission = "execute", 1, string(body)
	if r := apply(unissued); r.Rejection != "stale_retry" {
		t.Fatal("принят невыданный номер", r)
	}
	reserved := apply(req)
	if reserved.Rejection != "" {
		t.Fatal(reserved)
	}
	execute := req
	execute.Phase, execute.Slot, execute.Admission = "execute", reserved.Index, string(body)
	closeReq := req
	closeReq.Phase, closeReq.Slot = "close", reserved.Index
	if r := apply(closeReq); r.Rejection != "retry_not_completed" {
		t.Fatal("закрыт неисполненный запрос", r)
	}
	rejected := apply(execute)
	if rejected.Rejection != "admission_occupied" {
		t.Fatal(rejected)
	}
	h.apply(TransactionRequest{Operation: ResolveTransaction, ID: held.ID, Token: held.Grant, Origin: b}, "")
	if replayed := apply(execute); !reflect.DeepEqual(rejected, replayed) || h.a.transactions.active != "" {
		t.Fatalf("изменён original rejection: %+v", replayed)
	}
	if r := apply(closeReq); r.Rejection != "" || h.a.transactions.atomicRetries[a.Member].Result != nil {
		t.Fatal("не освобождён закрытый ответ", r)
	}
	if r := apply(execute); r.Rejection != "stale_retry" {
		t.Fatal("принято закрытое исполнение", r)
	}
	if r := apply(req); r.Rejection != "stale_retry" {
		t.Fatal("старый reserve заново выдал номер", r)
	}
	if len(h.a.transactions.records) != 1 {
		t.Fatal("отказанный запрос изменил registration capacity")
	}
}
