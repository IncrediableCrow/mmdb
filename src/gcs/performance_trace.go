package gcs

import (
	"log/slog"
	"os"
	"runtime"
)

// Трасса разработки содержит типы операций и размеры, без пользовательского MWS.
var performanceTrace = os.Getenv("MMDB_TEST_P12_TRACE") == "1"

func tracePerformanceCommand(log *slog.Logger, stage string, cmd Command, index uint64, size int, rejection string) {
	if !performanceTrace || log == nil {
		return
	}
	var operation TransactionOperation
	var phase string
	var transaction string
	var allocation, slot uint64
	var owner uint64
	var execution uint8
	if cmd.Type == atomicRetryCommand {
		req, err := decodeAtomicRetry(cmd.Value)
		if err != nil {
			return
		}
		phase, slot, owner = req.Phase, req.Slot, uint64(req.Owner.Member)
		if req.Execution != 0 {
			execution = req.Execution
			allocation = req.Slot
		}
		if req.Admission != "" {
			q, err := decodeTransaction(req.Admission)
			if err == nil {
				operation, transaction = q.Operation, string(q.ID)
				if q.Execution != nil {
					allocation = q.Execution.Allocation
				}
			}
		}
	} else if cmd.Type == transactionCommand {
		q, err := decodeTransaction(cmd.Value)
		if err != nil {
			return
		}
		operation, transaction, owner = q.Operation, string(q.ID), uint64(q.Origin.Member)
	}
	log.Info("p12_command", "stage", stage, "id", cmd.ID, "type", cmd.Type, "index", index,
		"operation", operation, "transaction", transaction, "phase", phase, "allocation", allocation,
		"execution", execution, "owner", owner, "slot", slot, "bytes", size, "rejection", rejection)
}

// Место вызова различает барьеры клиента, apply и фоновых задач.
func tracePerformanceBarrier(log *slog.Logger, id CommandID) {
	if !performanceTrace || log == nil {
		return
	}
	pc, _, _, ok := runtime.Caller(2)
	if ok {
		log.Info("p12_barrier", "id", id, "caller", runtime.FuncForPC(pc).Name())
	}
}

// Наблюдение после передачи RegisterAndAdmit лидеру, до применения.
// Не использует запросов к хранилищу или дополнительных барьеров.
func (l *loop) traceFinalizeArrival(c Command) {
	if !performanceTrace || c.Type != atomicRetryCommand || l.service.config.Logger == nil {
		return
	}
	req, err := decodeAtomicRetry(c.Value)
	if err != nil || req.Phase != "execute" || req.Admission == "" {
		return
	}
	q, err := decodeTransaction(req.Admission)
	if err != nil || q.Operation != RegisterAndAdmit || q.Execution == nil {
		return
	}
	a := *q.Execution
	t := l.transactions
	slot, live := t.liveExecution(l.membership.identity(l.service.config.Identity), a)
	ready := t.readiness[a.Owner.Member]
	l.service.config.Logger.Info("finalize_arrival", "id", c.ID, "origin", a.Owner.Member, "allocation", a.Allocation, "domain", a.Domain, "runtime", a.Runtime, "epoch", a.Owner.Epoch, "xid", q.FullTransactionID, "floor", slot.Floor, "ready", ready.Ready, "watermark", ready.Watermark, "release", t.floor, "live", live, "active", t.records[t.active].Grant.Index, "maintenance", t.maintenance != nil, "gate", l.finalizeGate(a), "applied", l.applied, "term", l.service.Status().Term)
}

func consensusKind(c Command) string {
	if c.Type == readBarrier {
		return "barrier"
	}
	if c.Type == atomicRetryCommand {
		req, err := decodeAtomicRetry(c.Value)
		if err != nil {
			return "other"
		}
		if req.Execution != 0 {
			switch req.Phase {
			case "reserve", "execute", "close":
				return "domain_" + req.Phase
			}
		} else if req.Phase == "reserve" || req.Phase == "close" {
			return "retry_" + req.Phase
		} else if req.Phase == "execute" {
			q, err := decodeTransaction(req.Admission)
			if err == nil {
				switch string(q.Operation) {
				case "register-admit-v1", "decision", "receipt", "release", "readiness":
					return string(q.Operation)
				}
			}
		}
	}
	return "other"
}
