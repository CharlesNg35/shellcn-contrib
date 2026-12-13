package etcd

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestManifestValidatesWithDirectAndAgent(t *testing.T) {
	p := New()
	plugintest.ValidatePlugin(t, p)
	plugintest.ValidateProjectionPanelConfigs(t, plugintest.Projection(t, p))

	m := p.Manifest()
	if m.Agent == nil {
		t.Fatal("etcd should declare an agent profile")
	}
	if len(m.SupportedTransports) != 2 {
		t.Fatalf("expected direct and agent transports, got %+v", m.SupportedTransports)
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindDBPassword) {
		t.Fatal("database password credential should support etcd")
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindTLSClientCert) {
		t.Fatal("TLS client certificate credential should support etcd")
	}
}

func TestKeysPanelDeclaresNamespaceDelimiter(t *testing.T) {
	m := New().Manifest()
	for _, tab := range m.Tabs {
		if tab.Key != "keys" {
			continue
		}
		cfg, ok := tab.Config.(plugin.KVConfig)
		if !ok {
			t.Fatalf("keys tab config is not a KVConfig: %T", tab.Config)
		}
		if cfg.Delimiter != "/" {
			t.Fatalf("keys tab must group by the etcd namespace delimiter, got %q", cfg.Delimiter)
		}
		return
	}
	t.Fatal("keys tab not found")
}

func TestParseOptionsDefaultsToNoAuthReadOnly(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{"host": "127.0.0.1"}})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "" || opts.Password != "" || opts.Port != defaultPort {
		t.Fatalf("unexpected auth defaults: %+v", opts)
	}
	if !opts.ReadOnly {
		t.Fatal("read-only should default on")
	}
	if opts.KeyPrefix != defaultKeyPrefix {
		t.Fatalf("unexpected key prefix: %q", opts.KeyPrefix)
	}
}

func TestParseOptionsUsesPasswordCredentialAndTLS(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{
		Config: map[string]any{
			"host":     "etcd.internal",
			"auth":     authCredential,
			"tls_mode": "require",
		},
		Credentials: plugin.NewResolvedCredentials(
			plugin.CredentialBinding{
				Field:      plugin.CredentialRefField,
				Credential: plugin.ResolvedCredential{Values: map[string]string{"username": "root", "password": "secret"}},
			},
			plugin.CredentialBinding{
				Field:      clientCertField,
				Credential: plugin.ResolvedCredential{Values: map[string]string{"certificate": "pem-material"}},
			},
		),
	})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "root" || opts.Password != "secret" {
		t.Fatalf("credential auth not applied: %+v", opts)
	}
	if opts.TLSMode != "require" || opts.ClientCertificate != "pem-material" {
		t.Fatalf("TLS material not applied: %+v", opts)
	}
}

func TestParseOptionsRejectsMissingHost(t *testing.T) {
	if _, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{}}); err == nil {
		t.Fatal("expected error for missing host")
	}
}

func TestEnsureWritableBlocksInReadOnly(t *testing.T) {
	if err := ensureWritable(&Session{opts: options{ReadOnly: true}}); err == nil {
		t.Fatal("read-only session should block writes")
	}
	if err := ensureWritable(&Session{opts: options{ReadOnly: false}}); err != nil {
		t.Fatalf("writable session should allow writes: %v", err)
	}
}

func TestDangerousRoutesAndActionsNameTheirTarget(t *testing.T) {
	p := New()
	byRoute := map[string]plugin.Route{}
	for _, r := range p.Routes() {
		byRoute[r.ID] = r
	}
	if r := byRoute["etcd.maintenance.compact"]; !r.Critical || r.Risk != plugin.RiskDestructive {
		t.Fatalf("compact must be a critical destructive route: %+v", r)
	}
	for _, id := range []string{"etcd.key.delete", "etcd.lease.revoke", "etcd.user.delete", "etcd.role.delete"} {
		if byRoute[id].Critical {
			t.Fatalf("%s deletes one object and must not be critical", id)
		}
	}
	for _, id := range []string{"etcd.user.grant_role", "etcd.user.revoke_role", "etcd.maintenance.defragment"} {
		if byRoute[id].Risk != plugin.RiskPrivileged {
			t.Fatalf("%s must be privileged, got %s", id, byRoute[id].Risk)
		}
	}
	want := map[string][2]string{
		"etcd.lease.revoke":           {"lease ${record.id}", ""},
		"etcd.user.grant_role":        {userTarget, "${record.username}"},
		"etcd.user.revoke_role":       {userTarget, "${record.username}"},
		"etcd.user.delete":            {userTarget, ""},
		"etcd.role.delete":            {"role ${record.name}", ""},
		"etcd.maintenance.defragment": {"", "defragment"},
	}
	for _, a := range p.Manifest().Actions {
		w, ok := want[a.ID]
		if !ok {
			continue
		}
		if a.Target != w[0] || a.ConfirmPhrase != w[1] {
			t.Fatalf("%s target/phrase = %q/%q, want %q/%q", a.ID, a.Target, a.ConfirmPhrase, w[0], w[1])
		}
		delete(want, a.ID)
	}
	if len(want) > 0 {
		t.Fatalf("actions missing: %v", want)
	}
}

func TestWatchNoticeIsMarkedAndEventsArePlainLines(t *testing.T) {
	var buf bytes.Buffer
	if err := plugin.WriteLogNotice(&buf, "Watching prefix %s", "/app/"); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(buf.String(), plugin.LogNoticeMark) {
		t.Fatalf("watch banner must be a notice: %q", buf.String())
	}
	buf.Reset()
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	lines := []string{eventLine(false, []byte("/app/a"), []byte("x\ny")), eventLine(true, []byte("/app/b"), nil)}
	if err := writeEventLines(&buf, lines, at); err != nil {
		t.Fatal(err)
	}
	want := "2026-01-02T03:04:05Z [PUT] /app/a = x\\ny\n2026-01-02T03:04:05Z [DELETE] /app/b\n"
	if buf.String() != want {
		t.Fatalf("events = %q, want %q", buf.String(), want)
	}
}
