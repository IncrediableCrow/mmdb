// Package adapter связывает изолированные PostgreSQL probes с production GCS.
package adapter

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/observability"
)

const probeIntent = "mmdb-p5-read-only-probe-v1"

type Probe struct {
	FinalizeTurn            func(context.Context, *gcs.Service, gcs.ExecutionToken) bool
	FinalizeMode            string
	AdmissionCapacity       int
	AdmissionPoll           bool
	AdmissionMin            time.Duration
	window                  budgetWindow
	queue                   admissionQueue
	Metrics                 *observability.Recorder
	Logger                  *slog.Logger
	ObserveAtomic           func(string)
	RetentionAdmissionHeld  func() bool
	RetentionPreparing      func() bool
	PostRetention           func(bool)
	AtomicAUTO              bool
	Leader                  func() *gcs.Service
	Origin                  gcs.Origin
	Scope                   gcs.TransactionScope
	OriginTrialCluster      protocol.ClusterID
	Client                  *ClientTrial
	executionDrain          bool
	executionSessions       map[uint64]*executionBackend
	executionClosures       [2]gcs.ExecutionToken
	closing                 [2]gcs.ExecutionToken
	executionReserves       [2]executionReserve
	executionReserveState   [2]atomic.Uint32
	executionAdmissionWaits atomic.Int32
	mu                      sync.Mutex
	active                  map[string]bool
	confirming              map[int32]*net.UnixConn
	clientAttempts          atomic.Int32
	freshnessWait           atomic.Bool
	PublishReleasedGuard    func(*gcs.Service, gcs.Readiness) error
	abandoned               atomic.Pointer[AbandonedAdmission]
}

// AbandonedAdmission живёт только в исходном runtime после завершения
// обработки соединения backend. После restart действует согласованный fence.
type AbandonedAdmission struct {
	Grant   gcs.GrantToken
	Runtime uint64
}

func (p *Probe) AbandonedAdmission() *AbandonedAdmission { return p.abandoned.Load() }

func (p *Probe) ClearAbandonedAdmission(attempt *AbandonedAdmission) {
	p.abandoned.CompareAndSwap(attempt, nil)
}

// ClientActive защищает незавершённый ответ исходному backend.
func (p *Probe) ClientActive() bool { return p.clientAttempts.Load() != 0 }

// ServeProbe обслуживает только локальные probes. Listener создаёт изолированный
// владелец базы в приватном каталоге. Соединение принадлежит одной попытке.
func (p *Probe) ServeProbe(ctx context.Context, listener *net.UnixListener) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	defer listener.Close()
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	capacity := 8
	if p.AdmissionCapacity > 0 {
		capacity += p.AdmissionCapacity
		p.Metrics.Queue(0, p.AdmissionCapacity)
	}
	slots := make(chan struct{}, capacity)
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
			workers.Go(func() {
				defer func() { <-slots }()
				p.serve(ctx, conn)
			})
		default:
			_ = conn.Close()
		}
	}
}

func (p *Probe) serve(ctx context.Context, conn *net.UnixConn) {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(3500 * time.Millisecond))
	size := 64
	if p.OriginTrialCluster != "" || p.Client != nil {
		size = originFrameBytes
	}
	reader := bufio.NewReaderSize(conn, size)
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return
	}
	if strings.HasPrefix(string(line), "P9/1 EXEC_OPEN ") || strings.HasPrefix(string(line), "P9/1 EXEC_OPEN_SPLIT ") {
		p.serveExecution(ctx, conn, reader, strings.Fields(string(line)))
		return
	}
	if strings.HasPrefix(string(line), "P9/1 ") {
		if p.Client != nil {
			p.serveClient(ctx, conn, reader, strings.Fields(string(line)))
		}
		return
	}
	if p.Client != nil {
		return
	}
	const prefix = "P5/1 ADMIT "
	if !strings.HasPrefix(string(line), prefix) {
		return
	}
	key := string(line[len(prefix) : len(line)-1])
	if len(key) != 32 || strings.ContainsFunc(key, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f')
	}) {
		return
	}
	p.mu.Lock()
	if p.active[key] {
		p.mu.Unlock()
		return
	}
	if p.active == nil {
		p.active = map[string]bool{}
	}
	p.active[key] = true
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.active, key)
		p.mu.Unlock()
	}()

	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	node := p.Leader()
	if node == nil {
		return
	}
	registered, err := node.Transact(deadline, gcs.CommandID("p5-reg-"+key), gcs.TransactionRequest{
		Operation: gcs.RegisterTransaction, Key: gcs.TransactionKey{Scope: p.Scope, Key: key},
		Intent: sha256.Sum256([]byte(probeIntent)),
	})
	if err != nil {
		return
	}
	resolve := true
	defer func() {
		if resolve {
			p.resolve(ctx, key)
		}
	}()
	grant, err := node.Transact(deadline, gcs.CommandID("p5-grant-"+key), gcs.TransactionRequest{
		Operation: gcs.RequestAdmission, ID: registered.ID, Origin: p.Origin,
	})
	if err != nil {
		return
	}
	live, found, err := node.LookupOutcome(deadline, p.Scope, key, "")
	if err != nil || !found || live.Grant != grant.Grant || live.Decision != "" || live.Released {
		return
	}
	_, err = fmt.Fprintf(conn, "P5/1 GRANT %s %s %d %d %d %s %d\n",
		key, live.ID, live.Grant.Index, p.Origin.Epoch, p.Origin.Member, p.Origin.Generation, live.RequiredWatermark)
	if err != nil {
		return
	}
	start, err := reader.ReadSlice('\n')
	if err != nil || string(start) != "P5/1 START "+key+"\n" {
		return
	}
	if _, err = conn.Write(start); err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})
	if p.OriginTrialCluster != "" {
		if frame, err := reader.ReadSlice('\n'); err == nil {
			// От момента DECIDE EOF уже не считается сигналом к Resolve.
			resolve = false
			p.originDecision(ctx, conn, key, p.Scope.Database, live, frame, false, nil)
		}
		return
	}
	// В режиме проб следующий байт или EOF закрывает попытку. Outcome
	// всегда определяется порядком GCS, даже если backend прервался.
	_, _ = io.CopyN(io.Discard, reader, 1)
}

func (p *Probe) resolve(parent context.Context, key string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 2*time.Second)
	defer cancel()
	node := p.Leader()
	if node == nil {
		return
	}
	out, found, err := node.LookupOutcome(ctx, p.Scope, key, "")
	if err != nil || !found || out.Grant.Index == 0 || out.Decision != "" {
		return
	}
	_, _ = node.Transact(ctx, gcs.CommandID("p5-resolve-"+key), gcs.TransactionRequest{
		Operation: gcs.ResolveTransaction, ID: out.ID, Token: out.Grant, Origin: p.Origin,
	})
}
