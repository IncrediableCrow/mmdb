package adapter

import (
	"context"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"net"
	"os"
	"time"
)

// Трассировка в рамках одного OPEN. Время монотонное в контроллере.
type admissionTraceKey struct{}
type admissionTrace struct {
	p          *Probe
	pid        int
	node       *gcs.Service
	start      time.Time
	ready      string
	domain     uint8
	allocation uint64
}

var traceAdmission = os.Getenv("MMDB_ADMISSION_TRACE") == "1"

func (p *Probe) tracedOpen(ctx context.Context, node *gcs.Service, conn *net.UnixConn) context.Context {
	if !traceAdmission || p.Logger == nil {
		return ctx
	}
	t := &admissionTrace{p: p, pid: int(adapterBackendPID(conn)), node: node, start: time.Now(), ready: "unobserved"}
	ctx = context.WithValue(ctx, admissionTraceKey{}, t)
	markAdmission(ctx, "open", 0, 0, nil)
	return gcs.WithExecutionTrace(ctx, t.pid)
}
func markAdmission(ctx context.Context, stage string, domain uint8, allocation uint64, err error) {
	t, _ := ctx.Value(admissionTraceKey{}).(*admissionTrace)
	if t == nil {
		return
	}
	if domain != 0 {
		t.domain = domain
	}
	if allocation != 0 {
		t.allocation = allocation
	}
	now := time.Now()
	d, _ := ctx.Deadline()
	st := t.node.Status()
	var maintenance any
	if obs := t.node.Observation(); obs != nil {
		maintenance = obs.Maintenance
	}
	t.p.Logger.Info("admission_boundary", "pid", t.pid, "stage", stage, "elapsed_us", now.Sub(t.start).Microseconds(), "remaining_us", d.Sub(now).Microseconds(), "domain", t.domain, "allocation", t.allocation, "result", foundation.Classify(err), "expired", ctx.Err() != nil, "leader", st.Leader, "role", st.Role, "pending", st.Pending, "last_gate", t.ready, "maintenance", maintenance)
}
