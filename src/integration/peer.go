package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"mmdb/protocol"
	"mmdb/src/foundation"
	"mmdb/src/gcs"
	"mmdb/src/observability"
	"mmdb/src/postgres/recovery"
)

type peerFrame struct {
	message *pb.Message
	queued  time.Time
}

type peerLink struct {
	binding     gcs.MemberBinding
	ctx         context.Context
	cancel      context.CancelFunc
	address     string
	client      *http.Client
	raft        *http.Client
	hints       *http.Client
	normal      chan peerFrame
	replication chan peerFrame
	forward     chan peerFrame
	heartbeat   chan peerFrame
	snapshots   chan peerFrame
	inFlight    atomic.Int32
}

func (l *peerLink) close() {
	l.cancel()
	l.client.CloseIdleConnections()
	l.raft.CloseIdleConnections()
	if l.hints != nil {
		l.hints.CloseIdleConnections()
	}
}

func (l *peerLink) queue(kind pb.MessageType) chan peerFrame {
	switch kind {
	case pb.MsgSnap:
		return l.snapshots
	case pb.MsgApp, pb.MsgAppResp:
		return l.replication
	case pb.MsgHeartbeat, pb.MsgHeartbeatResp:
		return l.heartbeat
	case pb.MsgProp:
		return l.forward
	default:
		return l.normal
	}
}

type peerNetwork struct {
	replacement        atomic.Pointer[observability.ReplacementProgress]
	r                  *cluster
	self               *memberRuntime
	tls                *tls.Config
	peers              map[protocol.MemberID]*peerLink
	dynamic            atomic.Pointer[map[protocol.MemberID]*peerLink]
	server             *http.Server
	transfers          chan struct{}
	archiveAcquisition chan struct{}
}

func (p *peerNetwork) identity(id protocol.MemberID) string {
	return fmt.Sprintf("urn:mmdb:%s:%d", p.r.c.Cluster, id)
}

func peerHasIdentity(cert *x509.Certificate, want string) bool {
	return cert != nil && len(cert.URIs) == 1 && cert.URIs[0].String() == want
}

func (p *peerNetwork) hasIdentity(cert *x509.Certificate, id protocol.MemberID) bool {
	policy := p.r.c.Node.BootstrapPeers
	if len(policy) == 0 {
		return peerHasIdentity(cert, p.identity(id))
	}
	members := p.r.c.Members
	nodes := make([]string, len(members))
	for i, member := range members {
		host, _, _ := net.SplitHostPort(member.Peer)
		nodes[i] = host
	}
	member, err := infrastructureMember(cert, policy, nodes)
	return err == nil && protocol.MemberID(member) == id
}

func (p *peerNetwork) hasBinding(cert *x509.Certificate, id protocol.MemberID, binding gcs.MemberBinding) bool {
	policy := p.r.c.Node.BootstrapPeers
	if len(policy) != 0 && binding.Certificate != "" {
		return infrastructureBinding(cert, policy, binding)
	}
	return p.hasIdentity(cert, id) && (binding.Certificate == "" || enrollmentCertificate(cert.Raw) == binding.Certificate)
}

func newPeerNetwork(r *cluster) (*peerNetwork, error) {
	cfg := r.c.Node
	info, err := os.Stat(cfg.Key)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("TLS key требует права владельца")
	}
	cert, err := tls.LoadX509KeyPair(cfg.Certificate, cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("TLS identity: %w", err)
	}
	raw, err := os.ReadFile(cfg.CA)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(raw) {
		return nil, errors.New("неверный TLS CA")
	}
	p := &peerNetwork{r: r, self: r.member(cfg.Member), peers: make(map[protocol.MemberID]*peerLink), transfers: make(chan struct{}, 2), archiveAcquisition: make(chan struct{}, 1)}
	if cfg.Enrollment != nil {
		binding := gcs.MemberBinding{Endpoint: cfg.Enrollment.Endpoint, Certificate: cfg.Enrollment.Certificate}
		if !p.hasBinding(cert.Leaf, cfg.Member, binding) {
			return nil, errors.New("MEMBERSHIP_IDENTITY_MISMATCH: enrollment")
		}
	} else if !p.hasIdentity(cert.Leaf, cfg.Member) {
		return nil, errors.New("MEMBERSHIP_IDENTITY_MISMATCH: local certificate")
	}
	p.tls = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	for _, m := range r.c.peers() {
		if m.ID == cfg.Member {
			continue
		}
		p.peers[m.ID] = p.makeLink(m.ID, gcs.MemberBinding{Endpoint: m.Peer})
	}
	if cfg.Enrollment != nil {
		for i, witness := range cfg.Enrollment.Survivors {
			if binding := cfg.Enrollment.WitnessBindings[i]; binding.Valid() {
				p.peers[witness] = p.makeLink(witness, binding)
			}
		}
	}
	return p, nil
}

func (p *peerNetwork) makeLink(id protocol.MemberID, binding gcs.MemberBinding) *peerLink {
	host, _, _ := net.SplitHostPort(binding.Endpoint)
	config := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: p.tls.ClientCAs, Certificates: p.tls.Certificates,
		VerifyConnection: func(s tls.ConnectionState) error {
			if len(s.PeerCertificates) == 0 || !p.hasBinding(s.PeerCertificates[0], id, binding) {
				return errors.New("неверная TLS identity peer")
			}
			return nil
		}}
	if identity := p.r.c.Node.BootstrapPeers[host]; identity != "" {
		config.ServerName = identity
	}
	ctx, cancel := context.WithCancel(p.r.ctx)
	client := func(maxConnections int) *http.Client {
		return &http.Client{Timeout: p.r.c.timeout(),
			Transport:     &http.Transport{TLSClientConfig: config.Clone(), MaxConnsPerHost: maxConnections, IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return &peerLink{
		address: binding.Endpoint, binding: binding, ctx: ctx, cancel: cancel,
		normal: make(chan peerFrame, 16), replication: make(chan peerFrame, 32), forward: make(chan peerFrame, 16),
		heartbeat: make(chan peerFrame, 16), snapshots: make(chan peerFrame, 2),
		client: client(4), raft: client(7), hints: client(2),
	}
}

func (p *peerNetwork) link(id protocol.MemberID) *peerLink {
	if routes := p.dynamic.Load(); routes != nil {
		if link := (*routes)[id]; link != nil {
			return link
		}
	}
	link := p.peers[id]
	if link != nil && link.binding.Certificate != "" {
		if node := p.self.node.Load(); node != nil && node.Status().Applied != 0 {
			return nil
		}
	}
	return link
}

func (p *peerNetwork) peerIDs() []protocol.MemberID {
	ids := make([]protocol.MemberID, 0, len(p.peers))
	for id := range p.peers {
		ids = append(ids, id)
	}
	if routes := p.dynamic.Load(); routes != nil {
		for id := range *routes {
			if p.peers[id] == nil {
				ids = append(ids, id)
			}
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (p *peerNetwork) watchRoutes() {
	tick := time.NewTicker(p.r.c.ticker())
	defer tick.Stop()
	for {
		select {
		case <-p.r.ctx.Done():
			return
		case <-tick.C:
			node := p.self.node.Load()
			if node == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(p.r.ctx, p.r.c.timeout())
			m, err := node.CurrentMembership(ctx)
			cancel()
			if err != nil {
				continue
			}
			wanted := make(map[protocol.MemberID]gcs.MemberBinding, 4)
			for i, id := range m.Voters {
				if id != 0 && id != p.self.spec.ID && m.Bindings[i].Valid() {
					wanted[id] = m.Bindings[i]
				}
			}
			if m.Learner != 0 && m.Learner != p.self.spec.ID && m.Operation.Binding.Valid() {
				wanted[m.Learner] = m.Operation.Binding
			}
			var previous map[protocol.MemberID]*peerLink
			if routes := p.dynamic.Load(); routes != nil {
				previous = *routes
			}
			next := make(map[protocol.MemberID]*peerLink, len(wanted))
			changed := len(previous) != len(wanted)
			for id, binding := range wanted {
				link := previous[id]
				if link == nil || link.binding != binding {
					link = p.makeLink(id, binding)
					changed = true
				}
				next[id] = link
			}
			if !changed {
				continue
			}
			for id, link := range previous {
				if next[id] != link {
					p.r.archiveProcessCut(p.self, "membership.route-before-revocation")
					break
				}
			}
			p.r.archiveProcessCut(p.self, "membership.route-before-publication")
			p.dynamic.Store(&next)
			for id, link := range previous {
				if next[id] != link {
					link.close()
				}
			}
			for id, link := range next {
				if previous[id] != link {
					p.startLink(id, link)
				}
			}
		}
	}
}

func (p *peerNetwork) start() error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/raft", p.receiveRaft)
	mux.HandleFunc("POST /v1/finalize-hint", p.serveTurn)
	mux.HandleFunc("POST /v1/learner-enrollment", p.serveLearnerEnrollment)
	mux.HandleFunc("POST /v1/checkpoint", p.serveCheckpoint)
	mux.HandleFunc("POST /v1/checkpoint-v2", p.serveCheckpoint)
	mux.HandleFunc("POST /v1/checkpoint-v3", p.serveCheckpoint)
	mux.HandleFunc("POST /v1/outcome-archive", p.serveOutcomeArchive)
	mux.HandleFunc("POST /v2/outcome-archive-delta", p.serveSnapshotDelta)
	mux.HandleFunc("POST /v2/archive-delta-health", p.serveDeltaHealth)
	mux.HandleFunc("POST /v1/outcome-archive-reconstruct", p.serveOutcomeArchive)
	mux.HandleFunc("POST /v1/outcome-archive-derive", p.serveDerivedArchive)
	mux.HandleFunc("POST /v1/health", p.serveHealth)
	mux.HandleFunc("POST /v1/progress", p.serveProgress)
	listener, err := net.Listen("tcp", peerListenAddress(p.self.spec.Peer))
	if err != nil {
		return err
	}
	p.server = &http.Server{Handler: mux, TLSConfig: p.tls, ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: p.r.c.timeout(), WriteTimeout: p.r.c.timeout(), MaxHeaderBytes: 4096,
		BaseContext: func(net.Listener) context.Context { return p.r.ctx }}
	p.r.wg.Go(p.observeProgress)
	if p.r.c.Dynamic {
		p.r.wg.Go(p.continueReplacement)
		p.r.wg.Go(p.watchRoutes)
	}
	for id, link := range p.peers {
		p.startLink(id, link)
	}
	p.r.wg.Go(func() {
		stop := context.AfterFunc(p.r.ctx, func() { _ = p.server.Close() })
		defer stop()
		if err := p.server.ServeTLS(listener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			p.r.log.Error("peer_server", "error", err)
			p.r.stop()
		}
	})
	return nil
}

func (p *peerNetwork) close() {
	if routes := p.dynamic.Load(); routes != nil {
		for _, link := range *routes {
			link.close()
		}
	}
	for _, link := range p.peers {
		link.close()
	}
}

func (p *peerNetwork) TrySend(ctx context.Context, target gcs.Peer, message *pb.Message) error {
	link := p.link(target.Member)
	kind := message.GetType()
	if link == nil || link.ctx.Err() != nil {
		p.r.log.Debug("raft_transport_drop", "peer", target.Member, "type", kind.String(), "reason", "obsolete_route")
		return errors.New("неизвестный или отозванный peer")
	}
	if err := ctx.Err(); err != nil {
		p.r.log.Debug("raft_transport_drop", "peer", target.Member, "type", kind.String(), "reason", "cancelled")
		return err
	}
	queue := link.queue(kind)
	select {
	case queue <- peerFrame{message: message, queued: time.Now()}:
		return nil
	default:
		p.r.metrics.Add(observability.TransportOverflow, "", 1)
		p.r.log.Debug("raft_transport_drop", "peer", target.Member, "type", kind.String(), "reason", "queue_full",
			"queued", len(queue), "in_flight", link.inFlight.Load())
		return errors.New("очередь peer заполнена")
	}
}

func (p *peerNetwork) request(ctx context.Context, link *peerLink, route string, body []byte) (*http.Response, error) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(link.ctx, cancel)
	cleanup := func() { stop(); cancel() }
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+link.address+route, bytes.NewReader(body))
	if err != nil {
		cleanup()
		return nil, err
	}
	id := p.r.c.id(p.self.spec)
	req.Header.Set("X-MMDB-Protocol", strconv.FormatUint(uint64(id.Version), 10))
	req.Header.Set("X-MMDB-Development", strconv.FormatBool(id.DevelopmentCapacity))
	var reply *http.Response
	if route == "/v1/checkpoint-v3" {
		reply, err = p.requestBaseline(link, req)
	} else {
		if route == "/v1/raft" {
			reply, err = link.raft.Do(req)
		} else if route == "/v1/finalize-hint" {
			reply, err = link.hints.Do(req)
		} else {
			reply, err = link.client.Do(req)
		}
	}
	if err != nil {
		cleanup()
		return nil, err
	}
	reply.Body = &routeResponse{ReadCloser: reply.Body, cleanup: cleanup}
	return reply, nil
}

type routeResponse struct {
	io.ReadCloser
	cleanup func()
}

func (r *routeResponse) Close() error {
	defer r.cleanup()
	return r.ReadCloser.Close()
}

// Для S1 v3 timeout ограничивает отсутствие progress, а не размер
// образа при рабочем соединении. Контекст caller отменяет весь transfer.
func (p *peerNetwork) requestBaseline(link *peerLink, req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	timeout := p.r.c.timeout()
	timer := time.AfterFunc(timeout, cancel)
	client := *link.client
	client.Timeout = 0
	response, err := client.Do(req.WithContext(ctx))
	if err != nil {
		timer.Stop()
		cancel()
		return nil, err
	}
	response.Body = &baselineResponse{response.Body, timer, cancel, timeout}
	return response, nil
}

type baselineResponse struct {
	io.ReadCloser
	timer   *time.Timer
	cancel  context.CancelFunc
	timeout time.Duration
}

func (r *baselineResponse) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.timer.Reset(r.timeout)
	}
	return n, err
}

func (r *baselineResponse) Close() error {
	r.timer.Stop()
	r.cancel()
	return r.ReadCloser.Close()
}

func (p *peerNetwork) startLink(id protocol.MemberID, link *peerLink) {
	// Append ссылается на предыдущий index/term. При опережении
	// etcd Raft возвращает обычный reject и сам повторяет нужный диапазон.
	// Два RPC покрывают RTT немного больше одного tick без увеличения
	// размера очередей. Ответы используют то же окно транспорта: etcd Raft
	// монотонно обновляет Match и игнорирует запоздалый reject.
	// Окно Progress/Inflights остаётся в etcd Raft.
	for _, queue := range []<-chan peerFrame{link.normal, link.replication, link.replication, link.forward, link.heartbeat, link.heartbeat, link.snapshots} {
		p.r.wg.Go(func() { p.sendLoop(id, link, queue) })
	}
}

func (p *peerNetwork) sendLoop(id protocol.MemberID, link *peerLink, queue <-chan peerFrame) {
	for {
		select {
		case <-link.ctx.Done():
			return
		case frame := <-queue:
			if link.ctx.Err() != nil {
				return
			}
			message := frame.message
			kind := message.GetType()
			residence := time.Since(frame.queued)
			raw, err := proto.Marshal(message)
			ok := false
			reason := "encoding"
			var duration time.Duration
			var status int
			var active int32
			if err == nil {
				timeout := p.r.c.ticker() * 4
				if kind == pb.MsgSnap {
					timeout = p.r.c.timeout()
				}
				ctx, cancel := context.WithTimeout(link.ctx, timeout)
				start := time.Now()
				active = link.inFlight.Add(1)
				p.r.metrics.Add(observability.TransportBytes, "sent", uint64(len(raw)))
				res, requestErr := p.request(ctx, link, "/v1/raft", raw)
				switch {
				case requestErr == nil:
					status = res.StatusCode
					ok = status == http.StatusNoContent
					reason = "http_status"
					res.Body.Close()
				case link.ctx.Err() != nil:
					reason = "obsolete_route"
				case ctx.Err() != nil:
					reason = "deadline"
				default:
					reason = "rpc_error"
				}
				cancel()
				link.inFlight.Add(-1)
				duration = time.Since(start)
				p.r.metrics.Observe("raft_rpc", duration)
				outcome := "raft_error"
				if ok {
					outcome = "raft_ok"
				} else if reason == "deadline" {
					outcome = "raft_timeout"
				}
				p.r.metrics.Add(observability.TransportRPC, outcome, 1)
			}
			p.r.metrics.Observe("transport_queue", residence)
			if ok {
				reason = "delivered"
			}
			p.r.log.Debug("raft_transport_rpc", "peer", id, "type", kind.String(), "reason", reason,
				"queue_ns", residence.Nanoseconds(), "rpc_ns", duration.Nanoseconds(), "in_flight", active, "http_status", status, "bytes", len(raw),
				"term", message.GetTerm(), "index", message.GetIndex(), "entries", len(message.GetEntries()))
			if kind == pb.MsgSnap {
				if ok {
					p.r.log.Info("membership_snapshot_transferred", "member", id, "bytes", len(raw))
				}
				if node := p.self.node.Load(); node != nil {
					node.ReportSnapshotTransport(p.r.ctx, id, ok)
				}
			}
		}
	}
}

func (p *peerNetwork) authenticate(r *http.Request) (gcs.Peer, bool) {
	id := p.r.c.id(p.self.spec)
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 ||
		r.Header.Get("X-MMDB-Protocol") != strconv.FormatUint(uint64(id.Version), 10) ||
		r.Header.Get("X-MMDB-Development") != strconv.FormatBool(id.DevelopmentCapacity) {
		return gcs.Peer{}, false
	}
	var matched protocol.MemberID
	var matchedLink *peerLink
	for _, peer := range p.peerIDs() {
		link := p.link(peer)
		if link != nil && p.hasBinding(r.TLS.PeerCertificates[0], peer, link.binding) {
			if matched != 0 {
				return gcs.Peer{}, false
			}
			matched, matchedLink = peer, link
		}
	}
	if matchedLink != nil {
		node := p.self.node.Load()
		if p.r.c.Dynamic && (r.URL.Path != "/v1/raft" || matchedLink.binding.Certificate != "" &&
			(node == nil || node.Status().Applied != 0)) {
			if node == nil {
				return gcs.Peer{}, false
			}
			membership, err := node.CurrentMembership(r.Context())
			if err != nil || !membership.Contains(p.self.spec.ID) || !membership.Contains(matched) {
				return gcs.Peer{}, false
			}
		}
		return gcs.Peer{Cluster: id.Cluster, Member: matched, Epoch: id.Epoch, Version: id.Version}, true
	}

	return gcs.Peer{}, false
}

func (p *peerNetwork) receiveRaft(w http.ResponseWriter, r *http.Request) {
	peer, ok := p.authenticate(r)
	if !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	node := p.self.node.Load()
	if node == nil {
		http.Error(w, "участник запускается", http.StatusServiceUnavailable)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, gcs.MaxSnapshotBytes+1024))
	p.r.metrics.Add(observability.TransportBytes, "received", uint64(len(raw)))
	var message pb.Message
	if err != nil || proto.Unmarshal(raw, &message) != nil ||
		(message.GetType() != pb.MsgSnap && len(raw) > gcs.MaxMessageBytes) {
		http.Error(w, "кадр Raft отклонён", http.StatusBadRequest)
		return
	}
	if enrollment := p.r.c.Node.Enrollment; enrollment != nil && node.Status().Applied == 0 {
		// До первого snapshot разрешены только probes, которые не могут
		// заполнить пустой Raft log от bootstrap.
		if peer.Member != enrollment.Survivors[0] && peer.Member != enrollment.Survivors[1] ||
			message.GetFrom() != uint64(peer.Member) || message.GetTo() != uint64(enrollment.Member) {
			http.Error(w, "отправитель вне enrollment", http.StatusForbidden)
			return
		}
		switch {
		case message.GetType() == pb.MsgSnap:
			if p.confirmFirstSnapshot(r.Context(), peer.Member, *enrollment, message.GetSnapshot()) != nil {
				http.Error(w, "первый snapshot не подтверждён", http.StatusForbidden)
				return
			}
		case message.GetType() == pb.MsgApp && message.GetIndex() > 0:
		case message.GetType() == pb.MsgHeartbeat && message.GetCommit() == 0:
		default:
			http.Error(w, "ожидается подтверждённый первый snapshot", http.StatusForbidden)
			return
		}
	}
	if node.Receive(r.Context(), peer, &message) != nil {
		http.Error(w, "кадр Raft отклонён", http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (p *peerNetwork) pinnedCheckpoint(ctx context.Context, receiver protocol.MemberID, operation, certified string) (string, error) {
	if !p.self.mu.TryLock() {
		return "", errors.New("донор занят")
	}
	defer p.self.mu.Unlock()
	node := p.r.leader()
	if node == nil || p.self.db == nil || p.self.last.Phase != recovery.Ready {
		return "", errors.New("донор не READY")
	}
	s, err := node.InspectLifecycle(ctx)
	if err != nil {
		return "", err
	}
	if pin, exists := s.Lifecycle.Pins[operation]; exists {
		if pin.Receiver.Member != receiver || pin.Certified != (certified != "") || certified != "" && certified != pin.Checkpoint {
			return "", errors.New("binding transfer занят")
		}
		if pin.Donor == p.self.probe.Origin {
			return pin.Checkpoint, nil
		}
		if certified == "" {
			return "", errors.New("binding transfer занят")
		}
	}
	id := certified
	if id == "" {
		id, _, err = p.self.controller.CaptureCheckpoint(ctx)
		if err != nil {
			return "", err
		}
	} else {
		material, _, err := p.self.controller.OpenCertifiedCheckpoint(ctx, id)
		if err != nil {
			return "", err
		}
		material.Close()
	}
	_, err = node.Transact(ctx, gcs.CommandID("recovery-pin-"+rand.Text()), gcs.TransactionRequest{
		Operation: gcs.PinRecovery, Origin: p.self.probe.Origin, Lifecycle: &gcs.LifecycleRequest{
			ID: operation, Receiver: readinessOf(s, receiver).Origin, Checkpoint: id, Certified: certified != ""},
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

func (p *peerNetwork) serveCheckpoint(w http.ResponseWriter, r *http.Request) {
	peer, ok := p.authenticate(r)
	if !ok {
		http.Error(w, "неверная identity", http.StatusForbidden)
		return
	}
	select {
	case p.transfers <- struct{}{}:
		defer func() { <-p.transfers }()
	default:
		http.Error(w, "достигнут предел активных передач", http.StatusServiceUnavailable)
		return
	}
	var input checkpointTransferRequest
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256))
	d.DisallowUnknownFields()
	var err error
	stream := r.URL.Path == "/v1/checkpoint-v3"
	if stream || r.URL.Path == "/v1/checkpoint-v2" {
		err = d.Decode(&input)
		if input.Checkpoint == "" {
			err = errors.New("требуется certified checkpoint")
		}
	} else {
		err = d.Decode(&input.Operation)
	}
	if err != nil || input.Operation == "" || len(input.Operation) > 96 {
		http.Error(w, "требуется transfer identity", http.StatusBadRequest)
		return
	}
	if stream {
		node := p.r.leader()
		if node == nil {
			http.Error(w, "ожидание quorum", http.StatusServiceUnavailable)
			return
		}
		cert, err := node.Checkpoint(r.Context(), input.Checkpoint)
		if err != nil || cert.Manifest.Version != 3 {
			http.Error(w, "требуется manifest S1 v3", http.StatusConflict)
			return
		}
	}
	id, err := p.pinnedCheckpoint(r.Context(), peer.Member, input.Operation, input.Checkpoint)
	if err != nil {
		p.r.log.Info("checkpoint_transfer_rejected", "checkpoint", input.Checkpoint, "error", err.Error())
		http.Error(w, "checkpoint или pin не подтверждён", http.StatusConflict)
		return
	}
	var content io.ReadCloser
	var size int64
	if input.Checkpoint != "" {
		content, size, err = p.self.controller.OpenCertifiedCheckpoint(r.Context(), id)
	} else {
		var raw []byte
		raw, err = p.self.controller.ExportCheckpoint(id)
		content, size = io.NopCloser(bytes.NewReader(raw)), int64(len(raw))
	}
	if err != nil {
		http.Error(w, "материал checkpoint недоступен", http.StatusConflict)
		return
	}
	defer content.Close()
	w.Header().Set("X-MMDB-Checkpoint", id)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	if !stream {
		_, _ = io.Copy(w, content)
		return
	}
	response := http.NewResponseController(w)
	buf := make([]byte, 64<<10)
	for {
		n, readErr := content.Read(buf)
		if n > 0 {
			if err := response.SetWriteDeadline(time.Now().Add(p.r.c.timeout())); err != nil {
				return
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			if err := response.Flush(); err != nil {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}

type checkpointTransferRequest struct{ Operation, Checkpoint string }

func (p *peerNetwork) fetchCheckpoint(ctx context.Context, m *memberRuntime, specified protocol.MemberID, operation, certified string) (string, int, error) {
	node := p.r.leader()
	if node == nil {
		return "", 0, foundation.Wrap(foundation.TemporaryUnavailable, "sst.authority.leader", nil)
	}
	agreed, err := node.InspectLifecycle(ctx)
	if err != nil {
		return "", 0, err
	}
	target := readinessOf(agreed, m.spec.ID).Origin
	if target.Generation == "" {
		return "", 0, foundation.Wrap(foundation.StaleState, "sst.receiver.generation", nil)
	}
	var stream bool
	if certified != "" {
		cert, err := node.Checkpoint(ctx, certified)
		if err != nil {
			return "", 0, err
		}
		stream = cert.Manifest.Version == 3
	}
	if pin, found := agreed.Lifecycle.Pins[operation]; found {
		if pin.Receiver != target || pin.Certified != (certified != "") || certified != "" && pin.Checkpoint != certified {
			return "", 0, foundation.Wrap(foundation.StaleState, "sst.pin.binding", nil)
		}
		if !stream {
			if specified != 0 && specified != pin.Donor.Member {
				return "", 0, foundation.Wrap(foundation.StaleState, "sst.pin.binding", nil)
			}
			specified = pin.Donor.Member
		}
	}
	ctrl, err := p.r.controllerAt(m, target.Epoch)
	if err != nil {
		return "", 0, err
	}
	body, _ := json.Marshal(operation)
	route := "/v1/checkpoint"
	if certified != "" {
		route = "/v1/checkpoint-v2"
		if stream {
			route = "/v1/checkpoint-v3"
		}
		body, _ = json.Marshal(checkpointTransferRequest{operation, certified})
	}
	var rejected error
	for _, donor := range p.peerIDs() {
		link := p.link(donor)
		if link == nil || donor == target.Member || specified != 0 && specified != donor {
			continue
		}
		res, err := p.request(ctx, link, route, body)
		if err != nil {
			continue
		}
		id := res.Header.Get("X-MMDB-Checkpoint")
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			continue
		}
		agreed, err := node.InspectLifecycle(ctx)
		if err != nil {
			res.Body.Close()
			return "", 0, err
		}
		pin, found := agreed.Lifecycle.Pins[operation]
		if !found || pin.Checkpoint != id || pin.Certified != (certified != "") || certified != "" && certified != id || pin.Donor.Member != donor ||
			pin.Receiver != target || readinessOf(agreed, m.spec.ID).Origin != target {
			res.Body.Close()
			return "", 0, foundation.Wrap(foundation.StaleState, "sst.pin.confirm", nil)
		}
		if certified != "" {
			err = ctrl.ImportCertifiedCheckpoint(ctx, id, res.ContentLength, res.Body)
		} else {
			var raw []byte
			raw, err = io.ReadAll(io.LimitReader(res.Body, recovery.MaxCheckpointBytes+1))
			if err == nil && int64(len(raw)) != res.ContentLength {
				err = foundation.Wrap(foundation.IntegrityViolation, "sst.transfer.length", nil)
			}
			if err == nil {
				err = ctrl.ImportCheckpoint(ctx, id, donor, raw)
			}
		}
		res.Body.Close()
		if err != nil {
			rejected = err
			continue
		}
		if res.ContentLength >= 0 {
			p.r.metrics.Add(observability.RecoveryBytes, "", uint64(res.ContentLength))
		}
		return id, int(res.ContentLength), nil
	}
	if rejected != nil {
		return "", 0, rejected
	}
	return "", 0, foundation.Wrap(foundation.TemporaryUnavailable, "нет подтверждённого донора с полным S1 checkpoint", ctx.Err())
}

func (p *peerNetwork) transportObservation() (depth, capacity, active int) {
	for _, id := range p.peerIDs() {
		link := p.link(id)
		if link == nil || link.ctx.Err() != nil {
			continue
		}
		for _, q := range []chan peerFrame{link.normal, link.replication, link.forward, link.heartbeat, link.snapshots} {
			depth += len(q)
			capacity += cap(q)
		}
		active += int(link.inFlight.Load())
	}
	return
}
