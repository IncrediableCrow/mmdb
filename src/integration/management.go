package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mmdb/protocol"
	"mmdb/src/gcs"
	"mmdb/src/observability"
)

const managementLimit = 64 << 10

type managementPlan struct {
	BootstrapPeers map[string]string `json:"bootstrap_peers,omitempty"`
	Cluster        string
	Nodes          []string
	Generated      bool
	CA             string
}

type managementRequest struct {
	Nodes   []string        `json:"nodes"`
	Lock    bool            `json:"lock,omitempty"`
	Request json.RawMessage `json:"request,omitempty"`
}

func managementIdentity(cert *x509.Certificate) (string, int, error) {
	if cert == nil || len(cert.URIs) != 1 {
		return "", 0, errors.New("неверная TLS identity")
	}
	parts := strings.Split(cert.URIs[0].String(), ":")
	if len(parts) != 4 || parts[0] != "urn" || parts[1] != "mmdb" || !name.MatchString(parts[2]) {
		return "", 0, errors.New("неверная TLS identity")
	}
	id, err := strconv.Atoi(parts[3])
	if err != nil || id < 1 || strconv.Itoa(id) != parts[3] {
		return "", 0, errors.New("неверный initial member")
	}
	return parts[2], id, nil
}

func managementPKI(d InitializationDefaults) (string, string, string, error) {
	root := d.PKIRoot
	p, err := os.ReadFile(filepath.Join(d.StateRoot, "initialization", "plan.json"))
	if err == nil {
		var plan managementPlan
		if err = json.Unmarshal(p, &plan); err != nil {
			return "", "", "", err
		}
		if plan.Generated {
			_, deploymentErr := os.Stat(filepath.Join(d.StateRoot, "initialization", "deployment.json"))
			if errors.Is(deploymentErr, os.ErrNotExist) {
				root = filepath.Join(d.StateRoot, "initialization")
			} else if deploymentErr != nil {
				return "", "", "", deploymentErr
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", "", err
	}
	return filepath.Join(root, "ca.crt"), filepath.Join(root, "node.crt"), filepath.Join(root, "node.key"), nil
}

func managementTLS(d InitializationDefaults) (*tls.Config, error) {
	ca, certPath, key, err := managementPKI(d)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(key)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("management TLS key недоступен или имеет неверные права")
	}
	cert, err := tls.LoadX509KeyPair(certPath, key)
	if err != nil {
		return nil, err
	}
	if cert.Leaf == nil {
		return nil, errors.New("CERTIFICATE_CHAIN_INVALID")
	}
	raw, err := os.ReadFile(ca)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(raw) {
		return nil, errors.New("неверный management CA")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}, nil
}

func managementAuthorize(ctx context.Context, d InitializationDefaults, self, peer *x509.Certificate, req managementRequest) error {
	cluster, local, err := managementIdentity(self)
	remoteCluster, remote, remoteErr := managementIdentity(peer)
	infrastructure := self != nil && len(self.URIs) == 0
	if infrastructure {
		if len(d.BootstrapPeers) == 0 {
			return errors.New("BOOTSTRAP_POLICY_REQUIRED")
		}
		var candidate struct {
			Action     string
			Address    string
			Enrollment gcs.LearnerEnrollment
		}
		if !req.Lock && json.Unmarshal(req.Request, &candidate) == nil &&
			(candidate.Action == "candidate-info" || candidate.Action == "enroll") {
			return authorizeInfrastructureCandidate(d, self, peer, candidate.Action, candidate.Address, candidate.Enrollment)
		}
		if len(req.Nodes) == 0 && !req.Lock {
			// Только read-only liveness без согласованного результата.
			var observed struct{ Action string }
			if json.Unmarshal(req.Request, &observed) != nil || observed.Action != "observe" {
				return errors.New("PEER_NOT_AUTHORIZED")
			}
			for address := range d.BootstrapPeers {
				req.Nodes = append(req.Nodes, address)
			}
			slices.SortFunc(req.Nodes, func(a, b string) int {
				left, _ := netip.ParseAddr(a)
				right, _ := netip.ParseAddr(b)
				return left.Compare(right)
			})
		}
		local, err = infrastructureMember(self, d.BootstrapPeers, req.Nodes)
		if err != nil {
			return err
		}
		remote, err = infrastructureMember(peer, d.BootstrapPeers, req.Nodes)
		if err != nil {
			return err
		}
	} else if err != nil || remoteErr != nil || remoteCluster != cluster {
		return errors.New("MEMBERSHIP_IDENTITY_MISMATCH")
	}
	var operation struct {
		Action     string
		Address    string
		Enrollment gcs.LearnerEnrollment
	}
	if !req.Lock && json.Unmarshal(req.Request, &operation) == nil {
		if operation.Action == "observe" {
			// Liveness не содержит agreed evidence и не предоставляет полномочий.
			return nil
		}
		if operation.Action == "candidate-info" || operation.Action == "enroll" {
			if infrastructure || local <= 3 || self.VerifyHostname(operation.Address) != nil || local == remote {
				return errors.New("неверная candidate identity")
			}
			if operation.Action == "candidate-info" {
				return nil
			}
			e := operation.Enrollment
			fingerprint := sha256.Sum256(self.Raw)
			if !e.Valid() || e.Cluster != protocol.ClusterID(cluster) || e.Member != protocol.MemberID(local) ||
				e.Certificate != hex.EncodeToString(fingerprint[:]) || !slices.Contains(e.Survivors[:], protocol.MemberID(remote)) {
				return errors.New("неверное назначение learner")
			}
			for i, member := range e.Survivors {
				if member == protocol.MemberID(remote) && e.WitnessBindings[i].Valid() {
					host, _, _ := net.SplitHostPort(e.WitnessBindings[i].Endpoint)
					sum := sha256.Sum256(peer.Raw)
					if peer.VerifyHostname(host) != nil || e.WitnessBindings[i].Certificate != hex.EncodeToString(sum[:]) {
						return errors.New("неверный witness binding")
					}
				}
			}
			// Agent самостоятельно подтверждает exact enrollment у обоих voters.
			return nil
		}
	}
	if local > 3 || remote > 3 {
		return errors.New("initial bootstrap закрыт для replacement identity")
	}
	if len(req.Nodes) != 3 {
		return errors.New("требуется initial topology")
	}
	var previous netip.Addr
	for _, str := range req.Nodes {
		addr, e := netip.ParseAddr(str)
		if e != nil || !addr.Is4() || addr.String() != str || previous.IsValid() && previous.Compare(addr) >= 0 {
			return errors.New("неверная topology")
		}
		previous = addr
	}
	if !infrastructure && (self.VerifyHostname(req.Nodes[local-1]) != nil || peer.VerifyHostname(req.Nodes[remote-1]) != nil) {
		return errors.New("TLS SAN не соответствует initial member")
	}
	path := filepath.Join(d.StateRoot, "initialization", "plan.json")
	raw, err := os.ReadFile(path)
	var plan managementPlan
	if err == nil {
		if json.Unmarshal(raw, &plan) != nil || !slices.Equal(plan.Nodes, req.Nodes) ||
			!(infrastructure && maps.Equal(plan.BootstrapPeers, d.BootstrapPeers) || !infrastructure && len(plan.BootstrapPeers) == 0 && plan.Cluster == cluster) {
			return errors.New("несовместимый durable plan")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var fields struct {
		Action         string
		Nodes          []string
		Cluster        string
		CA             string
		BootstrapPeers map[string]string `json:"bootstrap_peers"`
		Generated      bool
		Plan           managementPlan
	}
	if !req.Lock {
		if json.Unmarshal(req.Request, &fields) != nil {
			return errors.New("неверный management request")
		}
		switch fields.Action {
		case "probe", "create", "reserve", "bootstrap", "prepare-final", "launch", "phase", "admin", "seed", "progress", "done":
		default:
			return errors.New("операция management запрещена")
		}
		if fields.Action == "probe" || fields.Action == "create" {
			if !slices.Equal(fields.Nodes, req.Nodes) {
				return errors.New("request topology mismatch")
			}
		}
		if fields.Action == "create" && len(raw) == 0 {
			if fields.Generated || fields.Cluster != cluster ||
				infrastructure && !maps.Equal(fields.BootstrapPeers, d.BootstrapPeers) ||
				!infrastructure && len(fields.BootstrapPeers) != 0 {
				return errors.New("native create требует локальную PKI")
			}
			ca, _, _, e := managementPKI(d)
			if e != nil {
				return e
			}
			pem, e := os.ReadFile(ca)
			if e != nil || fields.CA != string(pem) {
				return errors.New("CA mismatch")
			}
		}
		if fields.Action == "reserve" {
			if !slices.Equal(fields.Plan.Nodes, req.Nodes) ||
				infrastructure && (fields.Plan.Generated || !name.MatchString(fields.Plan.Cluster) || !maps.Equal(fields.Plan.BootstrapPeers, d.BootstrapPeers)) ||
				!infrastructure && (fields.Plan.Cluster != cluster || len(fields.Plan.BootstrapPeers) != 0 || fields.Plan.Generated && len(raw) == 0) {
				return errors.New("неверный reservation")
			}
			ca, _, _, e := managementPKI(d)
			if e != nil {
				return e
			}
			pem, e := os.ReadFile(ca)
			if e != nil || fields.Plan.CA != string(pem) {
				return errors.New("CA mismatch")
			}
		}
	}
	if _, err := os.Stat(filepath.Join(d.StateRoot, "initialization", "complete.json")); err == nil {
		// После bootstrap допустима только диагностика initial members,
		// подтверждённых текущим согласованным составом.
		if req.Lock || (fields.Action != "probe" && fields.Action != "phase" && fields.Action != "admin" && fields.Action != "done") {
			return errors.New("bootstrap закрыт")
		}
		cfg, e := ReadConfig(filepath.Join(d.StateRoot, "initialization", "config.json"))
		if e != nil {
			return e
		}
		var status bytes.Buffer
		if e = Admin(ctx, cfg, Request{Action: "replacement-status"}, &status); e != nil {
			return errors.New("membership authority недоступна")
		}
		var current replacementState
		if json.Unmarshal(status.Bytes(), &current) != nil || !slices.Contains(current.Membership.Voters[:], protocol.MemberID(remote)) || !slices.Contains(current.Membership.Voters[:], protocol.MemberID(local)) {
			return errors.New("member fenced")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

type managementOutput struct{ bytes.Buffer }

func (w *managementOutput) Write(p []byte) (int, error) {
	if len(p) > 4*1024*1024-w.Len() {
		return 0, errors.New("management response превышает лимит")
	}
	return w.Buffer.Write(p)
}

func managementError(conn net.Conn) {
	_, _ = io.WriteString(conn, "{\"error\":\"management request rejected\"}\n")
}

func serveManagementConnection(ctx context.Context, d InitializationDefaults, path string, raw net.Conn) {
	defer raw.Close()
	metrics := observability.FromContext(ctx)
	if metrics != nil {
		start := time.Now()
		defer func() { metrics.Observe("management_request", time.Since(start)) }()
	}
	_ = raw.SetDeadline(time.Now().Add(10 * time.Second))
	config, err := managementTLS(d)
	if err != nil {
		return
	}
	conn := tls.Server(raw, config)
	if err = conn.HandshakeContext(ctx); err != nil {
		metrics.Add(observability.TransportRPC, "management_rejected", 1)
		return
	}
	reader := bufio.NewReaderSize(conn, managementLimit+1)
	line, err := reader.ReadSlice('\n')
	if err != nil || len(line) > managementLimit {
		managementError(conn)
		return
	}
	var req managementRequest
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&req) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		managementError(conn)
		return
	}
	if err = managementAuthorize(ctx, d, config.Certificates[0].Leaf, conn.ConnectionState().PeerCertificates[0], req); err != nil {
		metrics.Add(observability.TransportRPC, "management_rejected", 1)
		response, _ := json.Marshal(map[string]string{"error": err.Error()})
		_, _ = conn.Write(append(response, '\n'))
		return
	}
	metrics.Add(observability.TransportRPC, "management_authorized", 1)
	var operation struct{ Action string }
	if !req.Lock && json.Unmarshal(req.Request, &operation) == nil && operation.Action == "observe" {
		_, _ = io.WriteString(conn, "{\"result\":{\"process_running\":true,\"authoritative\":false}}\n")
		return
	}
	if req.Lock {
		file, e := os.OpenFile(filepath.Join(d.RuntimeRoot, "coordinator.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
		if e != nil {
			managementError(conn)
			return
		}
		defer file.Close()
		if syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
			managementError(conn)
			return
		}
		if _, e = io.WriteString(conn, "LOCKED\n"); e != nil {
			return
		}
		for ctx.Err() == nil {
			_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			ping, e := reader.ReadSlice('\n')
			if e != nil || string(ping) != "PING\n" {
				return
			}
		}
		return
	}
	_ = conn.SetDeadline(time.Now().Add(300 * time.Second))
	exe, err := os.Executable()
	if err != nil {
		managementError(conn)
		return
	}
	requestCtx, cancel := context.WithTimeout(ctx, 295*time.Second)
	defer cancel()
	cmd := exec.CommandContext(requestCtx, exe, "init-agent", "--config", path)
	cmd.Stdin = bytes.NewReader(req.Request)
	var output managementOutput
	cmd.Stdout = &output
	// stderr может содержать локальные детали. Сетевой ответ не включает секреты.
	if err = cmd.Run(); err != nil {
		managementError(conn)
		return
	}
	if output.Len() > 4*1024*1024 {
		managementError(conn)
		return
	}
	_, _ = conn.Write(output.Bytes())
}

// Supervisor владеет endpoint на всём протяжении prepare/hold/READY.
func startManagement(ctx context.Context, d InitializationDefaults, path string) (func(), error) {
	host := d.ManagementAddress
	if host == "" {
		host = d.AdvertisedAddress
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(int(d.ManagementPort))))
	if err != nil {
		return nil, fmt.Errorf("management listener: %w", err)
	}
	var wg sync.WaitGroup
	active := make(chan struct{}, 16)
	connections := map[net.Conn]bool{}
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(ctx)
	wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			select {
			case active <- struct{}{}:
			default:
				_ = conn.Close()
				continue
			}
			mu.Lock()
			connections[conn] = true
			mu.Unlock()
			wg.Go(func() {
				defer func() { mu.Lock(); delete(connections, conn); mu.Unlock(); <-active }()
				serveManagementConnection(ctx, d, path, conn)
			})
		}
	})
	return func() {
		cancel()
		_ = listener.Close()
		mu.Lock()
		for conn := range connections {
			_ = conn.Close()
		}
		mu.Unlock()
		wg.Wait()
	}, nil
}

func authorizeInfrastructureCandidate(d InitializationDefaults, self, peer *x509.Certificate, action, address string, e gcs.LearnerEnrollment) error {
	if !slices.Contains(d.ReplacementAddresses, address) || !exactInfrastructureSAN(self, address) {
		return errors.New("PEER_NOT_AUTHORIZED: candidate address")
	}
	matches := 0
	for _, identity := range d.BootstrapPeers {
		if exactInfrastructureSAN(self, identity) {
			return errors.New("PEER_IDENTITY_AMBIGUOUS: candidate SAN")
		}
		if exactInfrastructureSAN(peer, identity) {
			matches++
		}
	}
	for _, ip := range d.ReplacementAddresses {
		if ip != address && exactInfrastructureSAN(self, ip) {
			return errors.New("PEER_IDENTITY_AMBIGUOUS: candidate SAN")
		}
		if ip != address && exactInfrastructureSAN(peer, ip) {
			matches++
		}
	}
	if matches != 1 {
		return errors.New("PEER_NOT_AUTHORIZED: candidate requester")
	}
	if action == "candidate-info" {
		return nil
	}
	host, _, err := net.SplitHostPort(e.Endpoint)
	if err != nil || host != address || !e.Valid() || !infrastructureBinding(self, d.BootstrapPeers, gcs.MemberBinding{Endpoint: e.Endpoint, Certificate: e.Certificate}) {
		return errors.New("MEMBERSHIP_IDENTITY_MISMATCH: enrollment")
	}
	nodes := make([]string, 0, 3)
	for ip := range d.BootstrapPeers {
		nodes = append(nodes, ip)
	}
	slices.SortFunc(nodes, func(a, b string) int {
		left, _ := netip.ParseAddr(a)
		right, _ := netip.ParseAddr(b)
		return left.Compare(right)
	})
	for i, id := range e.Survivors {
		if b := e.WitnessBindings[i]; b.Valid() {
			if infrastructureBinding(peer, d.BootstrapPeers, b) {
				return nil
			}
		} else if mapped, err := infrastructureMember(peer, d.BootstrapPeers, nodes); err == nil && protocol.MemberID(mapped) == id {
			return nil
		}
	}
	return errors.New("PEER_NOT_AUTHORIZED: enrollment witness")
}
