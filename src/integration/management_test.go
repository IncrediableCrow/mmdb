package integration

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/url"
	"testing"
)

func managementTestCert(cluster, id, ip string) *x509.Certificate {
	uri, _ := url.Parse("urn:mmdb:" + cluster + ":" + id)
	return &x509.Certificate{URIs: []*url.URL{uri}, IPAddresses: []net.IP{net.ParseIP(ip)}}
}

func TestManagementInitialAuthorization(t *testing.T) {
	d := InitializationDefaults{StateRoot: t.TempDir()}
	self := managementTestCert("cluster-a", "1", "127.0.0.11")
	nodes := []string{"127.0.0.11", "127.0.0.12", "127.0.0.13"}
	body, _ := json.Marshal(map[string]any{"action": "probe", "nodes": nodes})
	req := managementRequest{Nodes: nodes, Request: body}
	for _, test := range []struct {
		name, cluster, member, ip string
		accepted                  bool
	}{
		{"applicable", "cluster-a", "2", "127.0.0.12", true},
		{"foreign-cluster", "cluster-b", "2", "127.0.0.12", false},
		{"wrong-san", "cluster-a", "2", "127.0.0.13", false},
		{"replacement", "cluster-a", "4", "127.0.0.14", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := managementAuthorize(context.Background(), d, self, managementTestCert(test.cluster, test.member, test.ip), req)
			if (err == nil) != test.accepted {
				t.Fatalf("authorization=%v, expected=%v", err, test.accepted)
			}
		})
	}
	req.Request = json.RawMessage(`{"action":"shell"}`)
	if managementAuthorize(context.Background(), d, self, managementTestCert("cluster-a", "2", "127.0.0.12"), req) == nil {
		t.Fatal("произвольная команда разрешена")
	}
}
