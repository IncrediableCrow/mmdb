package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/integration"
)

type resolution struct {
	Outcome       string
	DecisionIndex uint64 `json:",omitempty"`
	Released      bool   `json:",omitempty"`
	Sequence      uint64 `json:",omitempty"`
	Reason        string `json:",omitempty"`
}

func classifyOutcome(d gcs.TransactionOutcome, id protocol.TransactionID, grant, allocation uint64) resolution {
	unknown := resolution{Outcome: "UNRESOLVED"}
	if id == "" || d.ID != id || d.Grant.ID != id || grant == 0 || d.Grant.Index != grant || d.DecisionIndex <= grant || allocation == 0 ||
		d.SplitFloor.Execution.Allocation != allocation || d.SplitFloor.Execution.Owner != d.Grant.Origin {
		return unknown
	}
	result := resolution{DecisionIndex: d.DecisionIndex, Released: d.Released, Sequence: d.Sequence, Reason: d.Reason}
	switch d.Decision {
	case gcs.Abort:
		result.Outcome = "ABORT_CONFIRMED"
	case gcs.Commit:
		result.Outcome = "COMMIT_CONFIRMED"
	default:
		return unknown
	}
	return result
}

// Только локальный администратор через существующий защищённый сокет.
func lookupOutcome(ctx context.Context, c integration.Config, args []string, w io.Writer) error {
	if len(args) != 3 {
		return errors.New("ожидаются transaction ID, GRANT index и allocation")
	}
	id := protocol.TransactionID(args[0])
	decoded, err := hex.DecodeString(args[0])
	grant, e1 := strconv.ParseUint(args[1], 10, 64)
	allocation, e2 := strconv.ParseUint(args[2], 10, 64)
	if err != nil || len(decoded) != 32 || e1 != nil || e2 != nil || grant == 0 || allocation == 0 {
		return errors.New("недопустимая идентичность транзакции")
	}
	var buf bytes.Buffer
	var d gcs.TransactionOutcome
	if err := integration.Admin(ctx, c, integration.Request{Action: "transaction", Transaction: id}, &buf); err != nil {
		if writeErr := json.NewEncoder(w).Encode(resolution{Outcome: "UNRESOLVED"}); writeErr != nil {
			return writeErr
		}
		return err
	}
	if err := json.Unmarshal(buf.Bytes(), &d); err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(classifyOutcome(d, id, grant, allocation))
}
