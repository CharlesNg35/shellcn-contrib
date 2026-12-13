package cassandra

import (
	"context"
	"errors"
	"testing"

	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestManifestRegistersAndStaysDirectOnly(t *testing.T) {
	p := New()
	m := p.Manifest()
	plugintest.ValidatePlugin(t, p)
	if m.Agent != nil {
		t.Fatal("Cassandra must not declare agent transport")
	}
	if len(m.SupportedTransports) != 1 || m.SupportedTransports[0] != plugin.TransportDirect {
		t.Fatalf("unexpected transports: %+v", m.SupportedTransports)
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindDBPassword) {
		t.Fatal("database password credential should support Cassandra")
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindTLSClientCert) {
		t.Fatal("TLS client certificate credential should support Cassandra")
	}
}

func TestParseOptionsDefaultsToNoAuth(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{"hosts": "127.0.0.1"}})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "" || opts.Password != "" || opts.Port != cql.DefaultPort || opts.Consistency != gocql.LocalQuorum {
		t.Fatalf("unexpected defaults: %+v", opts)
	}
}

func TestParseOptionsUsesPasswordCredentialAndTLSCredential(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{
		"hosts":    "db1, db2",
		"auth":     "credential",
		"tls_mode": "require",
	}, Credentials: plugin.NewResolvedCredentials(
		plugin.CredentialBinding{
			Field: plugin.CredentialRefField,
			Credential: plugin.ResolvedCredential{Values: map[string]string{
				"username": "cassandra",
				"password": "secret",
			}},
		},
		plugin.CredentialBinding{
			Field:      cql.ClientCertField,
			Credential: plugin.ResolvedCredential{Values: map[string]string{"certificate": "pem-material"}},
		},
	)})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.Username != "cassandra" || opts.Password != "secret" || opts.ClientCertificate != "pem-material" || len(opts.Hosts) != 2 {
		t.Fatalf("unexpected credential material: %+v", opts)
	}
}

func TestQuerySafetyStopsBeforeDatabase(t *testing.T) {
	_, err := executeQueryRequest(context.Background(), newSession(nil, options{ReadOnly: true}), sqldb.QueryRequest{Query: "insert into events (id) values (1)"})
	if !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("expected read-only forbidden error, got %v", err)
	}
	_, err = executeQueryRequest(context.Background(), newSession(nil, options{RequireConfirm: true}), sqldb.QueryRequest{Query: "truncate events"})
	if _, ok := errors.AsType[sqlconsole.ConfirmationError](err); !ok {
		t.Fatalf("expected confirmation error, got %v", err)
	}
	if got := sqlconsole.AuditResult(err); got != plugin.AuditDenied {
		t.Fatalf("confirmation should audit as denied, got %s", got)
	}
}

func TestStructuredArrayFields(t *testing.T) {
	p := New()
	assertArrayItemKeys(t, p, "cassandra.table.create", "columns", []string{"name", "type"})
	assertArrayItemKeys(t, p, "cassandra.type.create", "fields", []string{"name", "type"})
}

func TestKeyspaceDatacenterReplicationIsNumberMap(t *testing.T) {
	var schema *plugin.Schema
	for _, r := range New().Routes() {
		if r.ID == "cassandra.keyspace.create" {
			schema = r.Input
		}
	}
	if schema == nil {
		t.Fatal("cassandra.keyspace.create has no input schema")
	}
	var field *plugin.Field
	for _, g := range schema.Groups {
		for i := range g.Fields {
			if g.Fields[i].Key == "datacenter_replication" {
				field = &g.Fields[i]
			}
		}
	}
	if field == nil {
		t.Fatal("no datacenter_replication field")
	}
	if field.Type != plugin.FieldMap {
		t.Fatalf("datacenter_replication is %q, want map", field.Type)
	}
	if field.Item == nil || field.Item.Type != plugin.FieldNumber {
		t.Fatalf("datacenter_replication value item is not a number")
	}
}

func assertArrayItemKeys(t *testing.T, p plugin.Plugin, routeID, fieldKey string, wantKeys []string) {
	t.Helper()
	var schema *plugin.Schema
	for _, r := range p.Routes() {
		if r.ID == routeID {
			schema = r.Input
			break
		}
	}
	if schema == nil {
		t.Fatalf("route %q has no input schema", routeID)
	}
	var field *plugin.Field
	for _, g := range schema.Groups {
		for i := range g.Fields {
			if g.Fields[i].Key == fieldKey {
				field = &g.Fields[i]
			}
		}
	}
	if field == nil {
		t.Fatalf("%s: no %q field", routeID, fieldKey)
	}
	if field.Type != plugin.FieldArray {
		t.Fatalf("%s.%s is %q, want array", routeID, fieldKey, field.Type)
	}
	if field.Item == nil {
		t.Fatalf("%s.%s has no item", routeID, fieldKey)
	}
	if len(wantKeys) == 0 {
		if field.Item.Type != plugin.FieldText {
			t.Fatalf("%s.%s item is %q, want text", routeID, fieldKey, field.Item.Type)
		}
		return
	}
	if field.Item.Type != plugin.FieldObject {
		t.Fatalf("%s.%s item is %q, want object", routeID, fieldKey, field.Item.Type)
	}
	got := make([]string, 0, len(field.Item.Fields))
	for _, f := range field.Item.Fields {
		got = append(got, f.Key)
	}
	if len(got) != len(wantKeys) {
		t.Fatalf("%s.%s item keys = %v, want %v", routeID, fieldKey, got, wantKeys)
	}
	for i, k := range wantKeys {
		if got[i] != k {
			t.Fatalf("%s.%s item keys = %v, want %v", routeID, fieldKey, got, wantKeys)
		}
	}
}

func TestWideDestructiveRoutesAreCritical(t *testing.T) {
	routes := plugintest.RouteMap(New().Routes())
	critical := map[string]bool{}
	for id, rt := range routes {
		if rt.Critical {
			critical[id] = true
		}
	}
	want := []string{"cassandra.keyspace.drop", "cassandra.table.truncate", "cassandra.table.drop"}
	if len(critical) != len(want) {
		t.Fatalf("critical routes = %v, want %v", critical, want)
	}
	for _, id := range want {
		if !critical[id] {
			t.Fatalf("%s must be critical", id)
		}
	}
}

func TestDestructiveActionsNameTheirTarget(t *testing.T) {
	routes := plugintest.RouteMap(New().Routes())
	for _, a := range New().Manifest().Actions {
		if routes[a.RouteID].Risk == plugin.RiskDestructive && a.Target == "" {
			t.Errorf("destructive action %s has no target", a.ID)
		}
	}
}
