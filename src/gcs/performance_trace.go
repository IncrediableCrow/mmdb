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
