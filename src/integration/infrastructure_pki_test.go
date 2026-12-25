package integration

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net"
	"strings"
	"testing"
)

func infrastructureFixture(names ...string) *x509.Certificate {
	return &x509.Certificate{
		DNSNames:    names,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
}

func TestInfrastructureBootstrapAuthorization(t *testing.T) {
	nodes := []string{"192.0.2.11", "192.0.2.12", "192.0.2.13"}
	policy := map[string]string{nodes[0]: "db1.example.net", nodes[1]: "db2.example.net", nodes[2]: nodes[2]}
	self := infrastructureFixture("db1.example.net", "service.example.net")
	peer := infrastructureFixture("db2.example.net", "service.example.net")
	request := managementRequest{Nodes: nodes, Request: json.RawMessage(`{"action":"probe","nodes":["192.0.2.11","192.0.2.12","192.0.2.13"]}`)}
	d := InitializationDefaults{StateRoot: t.TempDir(), BootstrapPeers: policy}
	if err := managementAuthorize(context.Background(), d, self, peer, request); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		cert   *x509.Certificate
		reason string
	}{
		{"shared alias", infrastructureFixture("service.example.net"), "PEER_NOT_AUTHORIZED"},
		{"wildcard", infrastructureFixture("*.example.net"), "PEER_NOT_AUTHORIZED"},
		{"ambiguous", infrastructureFixture("db2.example.net", "db1.example.net"), "PEER_IDENTITY_AMBIGUOUS"},
		{"legacy", managementTestCert("other", "2", nodes[1]), "PEER_NOT_AUTHORIZED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := managementAuthorize(context.Background(), d, self, tc.cert, request)
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("ожидался %s, получено %v", tc.reason, err)
			}
		})
	}
	ip := infrastructureFixture()
	ip.IPAddresses = []net.IP{net.ParseIP(nodes[2])}
	if err := managementAuthorize(context.Background(), d, self, ip, request); err != nil {
		t.Fatal(err)
	}
	ip.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if err := managementAuthorize(context.Background(), d, self, ip, request); err == nil {
		t.Fatal("допущен сертификат без clientAuth")
	}
	d.BootstrapPeers = nil
	if err := managementAuthorize(context.Background(), d, self, peer, request); err == nil || !strings.Contains(err.Error(), "BOOTSTRAP_POLICY_REQUIRED") {
		t.Fatalf("ожидалась обязательная policy, получено %v", err)
	}
}
