// Package tlsconf builds a client tls.Config from the shared tls_mode,
// ca_certificate, and client-certificate connection fields.
package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// TLS modes offered by the tls_mode field, matching libpq sslmode semantics.
const (
	ModeDisable    = "disable"
	ModeRequire    = "require"
	ModeVerifyCA   = "verify-ca"
	ModeVerifyFull = "verify-full"
)

type Options struct {
	Mode              string
	Host              string
	CACertificate     string
	ClientCertificate string
}

// Config returns nil for a disabled mode. ClientCertificate is one PEM holding
// both the certificate and its private key.
func Config(opts Options) (*tls.Config, error) {
	switch opts.Mode {
	case "", ModeDisable:
		return nil, nil
	case ModeRequire, ModeVerifyCA, ModeVerifyFull:
	default:
		return nil, fmt.Errorf("%w: unsupported TLS mode %q", plugin.ErrInvalidInput, opts.Mode)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if opts.Mode == ModeRequire {
		cfg.InsecureSkipVerify = true //nolint:gosec // matches sslmode=require: encrypt without verifying.
	}
	if opts.Mode == ModeVerifyFull {
		cfg.ServerName = opts.Host
	}
	if opts.CACertificate != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(opts.CACertificate)) {
			return nil, fmt.Errorf("%w: CA certificate is not valid PEM", plugin.ErrInvalidInput)
		}
		cfg.RootCAs = pool
	}
	if opts.ClientCertificate != "" {
		cert, err := tls.X509KeyPair([]byte(opts.ClientCertificate), []byte(opts.ClientCertificate))
		if err != nil {
			return nil, fmt.Errorf("%w: client certificate credential must contain certificate and private key PEM", plugin.ErrInvalidInput)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
