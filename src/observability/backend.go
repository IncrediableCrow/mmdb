package observability

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

const BackendStages = "frontend admission_ipc permission exact_snapshot guard_missing guard_identity snapshot_stale key_capture relation_capture read_authority guard_lost guard_changed snapshot_ahead guard_ahead read_rejected executor mws finalization metadata_lock_check decide_ipc marker origin_wal_window post_commit completion_ipc ipc_timeout"

// BackendEvent содержит только границы исполнения и численные идентификаторы.
// Значения до получения соответствующего доказательства не заполняются.
type BackendEvent struct {
	Insert                                                                string `json:"Insert,omitempty"`
	Event, Stage, SQLState                                                string
	PID, Postmaster, BackendStart, Attempt                                uint64
	Allocation, Runtime, Domain, Floor, XID, Grant, Predecessor, Position uint64
	ElapsedUS, StageUS, Lost                                              uint64
}

func (r *Recorder) Backend(frame string) (BackendEvent, bool) {
	var e BackendEvent
	invalid := func() (BackendEvent, bool) { r.Add(BackendLoss, "invalid", 1); return BackendEvent{}, false }
	fields := strings.Fields(frame)
	if len(fields) != 20 || fields[0] != "1" || !slices.Contains(families[BackendEvents].values, fields[1]) || !slices.Contains(families[BackendRefusals].values, fields[2]) {
		return invalid()
	}
	e.Event, e.Stage, e.SQLState = fields[1], fields[2], fields[4]
	if !slices.Contains(families[BackendErrors].values, e.SQLState) && e.SQLState != "00000" {
		e.SQLState = "other"
	}
	for i, p := range []*uint64{&e.PID, &e.Postmaster, &e.BackendStart, &e.Attempt, &e.Allocation, &e.Runtime, &e.Domain, &e.Floor, &e.XID, &e.Grant, &e.Predecessor, &e.Position, &e.ElapsedUS, &e.StageUS, &e.Lost} {
		value, err := strconv.ParseUint(fields[i+5], 10, 64)
		if err != nil {
			return invalid()
		}
		*p = value
	}
	if e.PID == 0 || e.Attempt == 0 || e.StageUS > e.ElapsedUS || e.ElapsedUS > 1<<52 {
		return invalid()
	}
	if e.Event == "insert" {
		if !slices.Contains(families[InsertEvents].values, fields[3]) || e.SQLState != "00000" {
			return invalid()
		}
		e.Insert = fields[3]
		r.Add(InsertEvents, e.Insert, 1)
	}
	r.Add(BackendEvents, e.Event, 1)
	r.Add(BackendLoss, "send", e.Lost)
	if e.Event != "begin" && e.Event != "insert" {
		r.Observe(e.Stage, time.Duration(e.StageUS)*time.Microsecond)
	}
	if e.Event == "error" {
		r.Add(BackendErrors, e.SQLState, 1)
		r.Add(BackendStageFailures, e.Stage, 1)
		if e.SQLState == "57P03" {
			r.Add(BackendRefusals, e.Stage, 1)
		}
	}
	return e, true
}
