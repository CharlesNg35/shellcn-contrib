// Package restconn reads the endpoint, authentication, TLS, timeout, and page
// limit settings of plugins that talk to an HTTP API.
package restconn

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Base holds the settings every HTTP API connection shares.
type Base struct {
	Endpoint  string
	Auth      searchrest.Auth
	TLSConfig *tls.Config
	Timeout   time.Duration
	PageLimit int
}

// Spec gives the defaults and the auth reader for Parse. TLS defaults to
// tlsconf.Config.
type Spec struct {
	Endpoint  string
	Timeout   time.Duration
	PageLimit int
	Auth      func(plugin.ConnectConfig) (searchrest.Auth, error)
	TLS       func(tlsconf.Options) (*tls.Config, error)
}

// Parse reads endpoint, timeout, page_limit, the auth settings, tls_mode, and
// ca_certificate. The endpoint must be an absolute URL.
func Parse(cfg plugin.ConnectConfig, spec Spec) (Base, error) {
	rawURL := strings.TrimSpace(cfg.String("endpoint"))
	if rawURL == "" {
		rawURL = spec.Endpoint
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return Base{}, fmt.Errorf("%w: endpoint must be an absolute URL", plugin.ErrInvalidInput)
	}
	base := Base{
		Endpoint:  strings.TrimRight(u.String(), "/"),
		Timeout:   configval.Duration(cfg.Config["timeout"], spec.Timeout),
		PageLimit: configval.Int(cfg.Config["page_limit"], spec.PageLimit, 1, plugin.MaxPageLimit),
	}
	if spec.Auth != nil {
		if base.Auth, err = spec.Auth(cfg); err != nil {
			return Base{}, err
		}
	}
	buildTLS := spec.TLS
	if buildTLS == nil {
		buildTLS = tlsconf.Config
	}
	base.TLSConfig, err = buildTLS(tlsconf.Options{
		Mode:          configval.String(cfg.Config["tls_mode"], "disable"),
		Host:          u.Hostname(),
		CACertificate: cfg.String("ca_certificate"),
	})
	if err != nil {
		return Base{}, err
	}
	return base, nil
}

// HTTPClient is an http.Client for b that dials through dialer, for plugins
// that speak their API with their own request code.
func (b Base) HTTPClient(dialer func(context.Context, string, string) (net.Conn, error)) *http.Client {
	transport := &http.Transport{TLSClientConfig: b.TLSConfig}
	if dialer != nil {
		transport.DialContext = dialer
	}
	return &http.Client{Transport: transport, Timeout: b.Timeout}
}

// Client opens a JSON client for b that dials through dialer.
func (b Base) Client(dialer func(context.Context, string, string) (net.Conn, error), headers map[string]string) *searchrest.Client {
	return searchrest.New(searchrest.Options{
		Endpoint:  b.Endpoint,
		Auth:      b.Auth,
		TLSConfig: b.TLSConfig,
		Timeout:   b.Timeout,
		Dialer:    dialer,
		Headers:   headers,
	})
}
