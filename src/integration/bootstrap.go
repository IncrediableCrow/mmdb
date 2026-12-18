package integration

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mmdb/src/gcs"
)

func Bootstrap(ctx context.Context, c Config) error {
	if os.Geteuid() == 0 {
		return errors.New("P10 запускается непривилегированным владельцем")
	}
	if err := c.Validate(); err != nil {
		return err
	}
	a, err := c.artifact()
	if err != nil {
		return err
	}
	if err := os.Mkdir(c.Directory, 0700); err != nil {
		return fmt.Errorf("bootstrap требует новый каталог: %w", err)
	}
	if err := os.Mkdir(c.IPC, 0700); err != nil {
		return fmt.Errorf("bootstrap требует новый IPC каталог: %w", err)
	}
	if err := os.Mkdir(filepath.Join(c.Directory, "checkpoints"), 0700); err != nil {
		return err
	}
	if err := loopbackCertificate(c.Directory); err != nil {
		return err
	}
	var label [16]byte
	if _, err := rand.Read(label[:]); err != nil {
		return err
	}
	saved := installation{Config: c, Artifact: a, Principal: hex.EncodeToString(label[:])}
	password := rand.Text()
	if c.Node != nil {
		saved.Principal = c.Node.Principal
		password = os.Getenv("MMDB_BOOTSTRAP_PASSWORD")
		if len(password) < 24 || strings.IndexFunc(password, func(c rune) bool {
			return !strings.ContainsRune("ABCDEFGHIJKLMNOPQRSTUVWXYZ234567", c)
		}) >= 0 {
			return errors.New("требуется MMDB_BOOTSTRAP_PASSWORD в base32 без padding, минимум 24 символа")
		}
	}
	var pass strings.Builder
	for _, m := range c.localMembers() {
		for _, dir := range []string{"", "raft", "recovery"} {
			if err := os.Mkdir(c.memberPath(m, dir), 0700); err != nil {
				return err
			}
		}
		if err := os.Mkdir(c.socketDir(m), 0700); err != nil {
			return err
		}
		if !c.replacementPeer(m.ID) {
			generation := fmt.Sprintf("pg-%d-initial", m.ID)
			systemID, err := c.preparePG(ctx, m, saved, password, generation)
			if err != nil {
				return err
			}
			ctrl, err := c.controller(m, generation, a.Server, func() *gcs.Service { return nil })
			if err != nil {
				return err
			}
			if err = ctrl.Initialize(systemID, generation); err != nil {
				return err
			}
		}
		if err = c.bootstrapStore(ctx, m); err != nil {
			return err
		}
		fmt.Fprintf(&pass, "127.0.0.1:%d:%s:%s:%s\n", m.Port, c.Database, sqlUser, password)
	}
	if err := writeNew(c.Directory, "client.pgpass", []byte(pass.String())); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return err
	}
	return writeNew(c.Directory, "installation.json", raw)
}

func writeNew(dir, name string, raw []byte) error {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(raw)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

// Сертификат применяется штатным PostgreSQL только на loopback стенда.
func loopbackCertificate(dir string) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(1, 0, 0),
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return err
	}
	if err := writeNew(dir, "server.key", pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})); err != nil {
		return err
	}
	return writeNew(dir, "server.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}))
}
