package tlsconf

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func selfSigned(t *testing.T) (certPEM, keyPEM string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
}

func TestConfigModes(t *testing.T) {
	for _, mode := range []string{"", ModeDisable} {
		if cfg, err := Config(Options{Mode: mode}); cfg != nil || err != nil {
			t.Fatalf("mode %q = %v, %v", mode, cfg, err)
		}
	}
	req, err := Config(Options{Mode: ModeRequire, Host: "db"})
	if err != nil || !req.InsecureSkipVerify || req.ServerName != "" {
		t.Fatalf("require = %+v, %v", req, err)
	}
	full, err := Config(Options{Mode: ModeVerifyFull, Host: "db"})
	if err != nil || full.InsecureSkipVerify || full.ServerName != "db" {
		t.Fatalf("verify-full = %+v, %v", full, err)
	}
	if _, err := Config(Options{Mode: "bogus"}); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("bogus mode err = %v", err)
	}
}

func TestConfigCertificates(t *testing.T) {
	certPEM, keyPEM := selfSigned(t)
	cfg, err := Config(Options{Mode: ModeVerifyCA, CACertificate: certPEM, ClientCertificate: certPEM + keyPEM})
	if err != nil || cfg.RootCAs == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("certificates = %+v, %v", cfg, err)
	}
	if _, err := Config(Options{Mode: ModeVerifyCA, CACertificate: "nope"}); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("bad CA err = %v", err)
	}
	if _, err := Config(Options{Mode: ModeVerifyCA, ClientCertificate: certPEM}); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("certificate without key err = %v", err)
	}
}
