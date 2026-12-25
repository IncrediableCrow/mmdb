package integration

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"mmdb/src/gcs"
	"net"
	"net/netip"
	"slices"
	"strings"
)

// Только точный SAN делегирует полномочия участника.
func exactInfrastructureSAN(cert *x509.Certificate, identity string) bool {
	if cert == nil || len(cert.URIs) != 0 || strings.Contains(identity, "*") || cert.VerifyHostname(identity) != nil ||
		!slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) || !slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth) {
		return false
	}
	if expected, err := netip.ParseAddr(identity); err == nil {
		for _, ip := range cert.IPAddresses {
			if actual, ok := netip.AddrFromSlice(ip); ok && actual.Unmap() == expected.Unmap() {
				return true
			}
		}
		return false
	}
	for _, dns := range cert.DNSNames {
		if strings.EqualFold(dns, identity) {
			return true
		}
	}
	return false
}

func infrastructureMember(cert *x509.Certificate, policy map[string]string, nodes []string) (int, error) {
	if len(policy) != 3 || len(nodes) != 3 {
		return 0, errors.New("PEER_NOT_AUTHORIZED: bootstrap topology")
	}
	identities := make(map[string]bool, 3)
	member := 0
	for i, endpoint := range nodes {
		addr, err := netip.ParseAddr(endpoint)
		identity := policy[endpoint]
		normalized := strings.ToLower(identity)
		if err != nil || !addr.Is4() || identity == "" || identities[normalized] {
			return 0, errors.New("PEER_IDENTITY_AMBIGUOUS: bootstrap policy")
		}
		identities[normalized] = true
		if exactInfrastructureSAN(cert, identity) {
			if member != 0 {
				return 0, errors.New("PEER_IDENTITY_AMBIGUOUS: certificate SAN")
			}
			member = i + 1
		}
	}
	if member == 0 {
		return 0, errors.New("PEER_NOT_AUTHORIZED: certificate SAN")
	}
	return member, nil
}

// Для dynamic endpoint binding фиксирует точный SAN и публичный ключ.
// Перевыпуск leaf с тем же ключом сохраняет binding.
func infrastructureBinding(cert *x509.Certificate, policy map[string]string, binding gcs.MemberBinding) bool {
	host, _, err := net.SplitHostPort(binding.Endpoint)
	if err != nil {
		return false
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.Is4() || policy[host] != "" || !exactInfrastructureSAN(cert, host) {
		return false
	}
	for _, identity := range policy {
		if exactInfrastructureSAN(cert, identity) {
			return false
		}
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return binding.Certificate == hex.EncodeToString(sum[:])
}
