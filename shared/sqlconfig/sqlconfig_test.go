package sqlconfig

import (
	"errors"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func cfg(values map[string]any) plugin.ConnectConfig { return plugin.ConnectConfig{Config: values} }

func TestEndpoint(t *testing.T) {
	if _, _, err := Endpoint(cfg(nil), 1); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatal("host is required")
	}
	if _, _, err := Endpoint(cfg(map[string]any{"host": "h", "port": 70000}), 1); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatal("port is bounded")
	}
	if host, port, err := Endpoint(cfg(map[string]any{"host": " h "}), 5432); err != nil || host != "h" || port != 5432 {
		t.Fatalf("Endpoint = %q %d %v", host, port, err)
	}
}

func TestParseBehavior(t *testing.T) {
	l := Limits{Timeout: time.Second, RowLimit: 10, MaxConns: 2}
	b := ParseBehavior(cfg(map[string]any{"max_connections": 99, "row_limit": -1}), l)
	if !b.ReadOnly || !b.RequireConfirm || b.QueryTimeout != time.Second || b.RowLimit != 10 || b.MaxConns != MaxConnections || len(b.RedactPatterns) == 0 {
		t.Fatalf("behavior %+v", b)
	}
	g := Safety{Limits: l, Extra: []plugin.Field{{Key: "extra"}}}.Group()
	if g.Name != "Safety" || g.Fields[5].Key != "extra" || g.Fields[6].Key != "redact_columns" {
		t.Fatalf("group %+v", g)
	}
}

func TestCertAuth(t *testing.T) {
	a := CertAuth{Protocol: "x", CertUsername: true}
	if _, err := a.Parse(cfg(map[string]any{})); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatal("username is required")
	}
	c, err := a.Parse(cfg(map[string]any{"username": "u", "password": "p"}))
	if err != nil || c.Username != "u" || c.Password != "p" || c.TLSMode != "disable" || c.CertAuth {
		t.Fatalf("password auth %+v %v", c, err)
	}
	if _, err := a.Parse(cfg(map[string]any{"auth": AuthClientCert, "username": "u"})); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatal("certificate auth needs a certificate")
	}
	if g := (CertAuth{}).Group(); len(g.Fields) != 5 || g.Fields[1].VisibleWhen.AllOf == nil {
		t.Fatalf("certificate-only identity hides username outside password auth: %+v", g.Fields[1].VisibleWhen)
	}
	if g := a.TLSGroup("help"); g.Name != "TLS" || g.Fields[2].Help != "help" {
		t.Fatalf("tls group %+v", g)
	}
}
