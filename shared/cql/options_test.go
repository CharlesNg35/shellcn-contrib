package cql

import (
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var testProfile = Profile{Protocol: "cql", Product: "CQL", PortLabel: "Port", DefaultConns: 2, MaxConns: 16}

func parseName(name string) (string, error) {
	if name == "BOGUS" {
		return "", errors.New("bogus")
	}
	return name, nil
}

func TestParseOptionsDefaults(t *testing.T) {
	opts, err := ParseOptions(plugin.ConnectConfig{Config: map[string]any{"hosts": "127.0.0.1"}}, testProfile, parseName)
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "" || opts.Password != "" || opts.Port != DefaultPort || opts.Consistency != DefaultConsistency {
		t.Fatalf("unexpected defaults: %+v", opts)
	}
	if !opts.ReadOnly || !opts.RequireConfirm || opts.NumConns != 2 || opts.PageSize != DefaultPageSize || opts.RowLimit != DefaultRowLimit {
		t.Fatalf("unexpected safety defaults: %+v", opts)
	}
}

func TestParseOptionsUsesStoredCredentials(t *testing.T) {
	opts, err := ParseOptions(plugin.ConnectConfig{Config: map[string]any{
		"hosts":                "db1, db2\ndb1",
		"auth":                 authCredential,
		"tls_mode":             "require",
		"connections_per_host": float64(99),
		"consistency":          " ONE ",
	}, Credentials: plugin.NewResolvedCredentials(
		plugin.CredentialBinding{
			Field:      plugin.CredentialRefField,
			Credential: plugin.ResolvedCredential{Values: map[string]string{"username": "app", "password": "secret"}},
		},
		plugin.CredentialBinding{
			Field:      ClientCertField,
			Credential: plugin.ResolvedCredential{Values: map[string]string{"certificate": "pem-material"}},
		},
	)}, testProfile, parseName)
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "app" || opts.Password != "secret" || opts.ClientCertificate != "pem-material" {
		t.Fatalf("unexpected credential material: %+v", opts)
	}
	if !slices.Equal(opts.Hosts, []string{"db1", "db2"}) || opts.NumConns != 16 || opts.Consistency != "ONE" {
		t.Fatalf("unexpected cluster settings: %+v", opts)
	}
}

func TestParseOptionsRejects(t *testing.T) {
	for name, config := range map[string]map[string]any{
		"no hosts":         {"hosts": " , "},
		"bad port":         {"hosts": "db", "port": float64(70000)},
		"bad keyspace":     {"hosts": "db", "keyspace": "a-b"},
		"no username":      {"hosts": "db", "auth": authPassword},
		"unknown auth":     {"hosts": "db", "auth": "kerberos"},
		"bad consistency":  {"hosts": "db", "consistency": "BOGUS"},
		"cert without TLS": {"hosts": "db", "tls_mode": "disable"},
	} {
		cfg := plugin.ConnectConfig{Config: config}
		if name == "cert without TLS" {
			cfg.Credentials = plugin.NewResolvedCredentials(plugin.CredentialBinding{
				Field:      ClientCertField,
				Credential: plugin.ResolvedCredential{Values: map[string]string{"certificate": "pem"}},
			})
		}
		if _, err := ParseOptions(cfg, testProfile, parseName); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Errorf("%s: expected invalid input, got %v", name, err)
		}
	}
}

func TestOptionsAddressesAndTLS(t *testing.T) {
	opts := Options[string]{Hosts: []string{"10.0.0.1", "10.0.0.2:9999"}, Port: 9042, TLSMode: "disable"}
	if got := opts.Addresses(); !slices.Equal(got, []string{"10.0.0.1:9042", "10.0.0.2:9999"}) {
		t.Fatalf("addresses = %v", got)
	}
	if cfg, err := opts.TLSConfig(); err != nil || cfg != nil {
		t.Fatalf("disabled TLS must yield no config: %v %v", cfg, err)
	}
	opts.TLSMode = "verify-full"
	opts.Hosts = []string{"db.example:9042"}
	cfg, err := opts.TLSConfig()
	if err != nil || cfg == nil || cfg.ServerName != "db.example" || !opts.VerifyHostname() {
		t.Fatalf("verify-full must name the first contact point: %+v %v", cfg, err)
	}
}

func TestSchemaPlacesExtraGroupsAndSafetyFields(t *testing.T) {
	extra := plugin.Group{Name: "Extra"}
	schema := Schema(testProfile, []plugin.Group{extra}, ConnectionsField(testProfile, "help"))
	names := []string{}
	for _, g := range schema.Groups {
		names = append(names, g.Name)
	}
	if !slices.Equal(names[len(names)-2:], []string{"Extra", "Safety"}) {
		t.Fatalf("groups = %v", names)
	}
	safety := schema.Groups[len(schema.Groups)-1].Fields
	keys := []string{}
	for _, f := range safety {
		keys = append(keys, f.Key)
	}
	if keys[len(keys)-2] != "connections_per_host" || keys[len(keys)-1] != "redact_columns" {
		t.Fatalf("safety fields = %v", keys)
	}
	if visible := schema.VisibleSecretKeys(map[string]any{"auth": authPassword, "tls_mode": "disable"}, nil); !slices.Contains(visible, "password") {
		t.Fatalf("password must be a visible secret for password auth: %v", visible)
	}
}
