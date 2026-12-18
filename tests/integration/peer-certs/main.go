// Одноразовый CA для изолированного интеграционного стенда.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func write(dir, name, kind string, raw []byte) {
	if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: raw}), 0600); err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) < 3 || len(os.Args) > 4 {
		log.Fatal("ожидаются каталог, cluster ID и необязательное число участников")
	}
	count := int64(3)
	if len(os.Args) == 4 {
		var err error
		count, err = strconv.ParseInt(os.Args[3], 10, 64)
		if err != nil || count < 3 || count > 12 {
			log.Fatal("требуется от 3 до 12 участников")
		}
	}
	dir, cluster := os.Args[1], os.Args[2]
	now := time.Now()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	ca := &x509.Certificate{Subject: pkix.Name{CommonName: "MMDB lab CA"}, SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(2 * time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	raw, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		log.Fatal(err)
	}
	write(dir, "ca.pem", "CERTIFICATE", raw)
	for id := int64(1); id <= count; id++ {
		pub, secret, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			log.Fatal(err)
		}
		name, err := url.Parse(fmt.Sprintf("urn:mmdb:%s:%d", cluster, id))
		if err != nil {
			log.Fatal(err)
		}
		leaf := &x509.Certificate{Subject: pkix.Name{CommonName: fmt.Sprintf("MMDB lab peer %d", id)}, SerialNumber: big.NewInt(id + 1), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, URIs: []*url.URL{name},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
		raw, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		if err != nil {
			log.Fatal(err)
		}
		pk, err := x509.MarshalPKCS8PrivateKey(secret)
		if err != nil {
			log.Fatal(err)
		}
		write(dir, fmt.Sprintf("%d.pem", id), "CERTIFICATE", raw)
		write(dir, fmt.Sprintf("%d.key", id), "PRIVATE KEY", pk)
	}
}
