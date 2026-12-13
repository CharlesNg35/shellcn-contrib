package mssql

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestManifestRegistersAndStaysDirectOnly(t *testing.T) {
	p := New()
	m := p.Manifest()
	plugintest.ValidatePlugin(t, p)
	if m.Agent != nil {
		t.Fatal("MSSQL must not declare agent transport")
	}
	if len(m.SupportedTransports) != 1 || m.SupportedTransports[0] != plugin.TransportDirect {
		t.Fatalf("unexpected transports: %+v", m.SupportedTransports)
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindDBPassword) {
		t.Fatal("database password credential should support MSSQL")
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindTLSClientCert) {
		t.Fatal("TLS client certificate credential should support MSSQL transport TLS")
	}
}

func TestParseOptionsUsesTLSClientCertificateCredential(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{
		"host":     "sql.local",
		"database": "master",
		"username": "sa",
		"password": "secret",
		"encrypt":  "require",
	}, Credentials: plugin.NewResolvedCredentials(plugin.CredentialBinding{
		Field:      clientCertField,
		Credential: plugin.ResolvedCredential{Values: map[string]string{"certificate": "pem-material"}},
	})})
	if err != nil {
		t.Fatalf("parse options: %v", err)
	}
	if opts.ClientCertificate != "pem-material" || opts.Username != "sa" || opts.Password != "secret" {
		t.Fatalf("unexpected credential material: %+v", opts)
	}
}

func TestQuerySafetyStopsBeforeDatabase(t *testing.T) {
	_, err := executeQueryRequest(context.Background(), &Session{opts: optionsData{ReadOnly: true}}, "master", sqldb.QueryRequest{Query: "delete from dbo.accounts"})
	if !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("expected read-only forbidden error, got %v", err)
	}
	_, err = executeQueryRequest(context.Background(), &Session{opts: optionsData{RequireConfirm: true}}, "master", sqldb.QueryRequest{Query: "drop table dbo.accounts"})
	var confirmErr confirmationError
	if !errors.As(err, &confirmErr) {
		t.Fatalf("expected confirmation error, got %v", err)
	}
	if got := queryAuditResult(err); got != plugin.AuditDenied {
		t.Fatalf("confirmation should audit as denied, got %s", got)
	}
}

func TestMSSQLDDLColumnValidation(t *testing.T) {
	col, err := ddlColumn(sqldb.ColumnSpec{Name: "id", Type: "bigint identity(1,1)", Primary: true})
	if err != nil {
		t.Fatalf("valid column rejected: %v", err)
	}
	if col != "[id] bigint identity(1,1) NOT NULL PRIMARY KEY" {
		t.Fatalf("unexpected column: %q", col)
	}
	if _, err := ddlColumn(sqldb.ColumnSpec{Name: "bad:name", Type: "nvarchar(255)"}); err == nil {
		t.Fatal("invalid identifier accepted")
	}
	if _, err := ddlColumn(sqldb.ColumnSpec{Name: "name", Type: "nvarchar(255); drop table users"}); err == nil {
		t.Fatal("unsafe type accepted")
	}
}

func TestConstraintClauseGeneration(t *testing.T) {
	cases := []struct {
		name    string
		kind    string
		columns any
		check   string
		ref     string
		refcols string
		want    string
	}{
		{name: "pk_app", kind: "PRIMARY KEY", columns: []any{"id"}, want: "CONSTRAINT [pk_app] PRIMARY KEY ([id])"},
		{name: "uq_email", kind: "UNIQUE", columns: "email", want: "CONSTRAINT [uq_email] UNIQUE ([email])"},
		{name: "uq_pair", kind: "unique", columns: []any{"a", "b"}, want: "CONSTRAINT [uq_pair] UNIQUE ([a], [b])"},
		{name: "ck_age", kind: "CHECK", check: "[age] >= 0", want: "CONSTRAINT [ck_age] CHECK ([age] >= 0)"},
		{name: "fk_person", kind: "FOREIGN KEY", columns: "person_id", ref: "dbo.people", refcols: "id", want: "CONSTRAINT [fk_person] FOREIGN KEY ([person_id]) REFERENCES [dbo].[people] ([id])"},
	}
	for _, tc := range cases {
		got, err := constraintClause(tc.name, tc.kind, tc.columns, tc.check, tc.ref, tc.refcols)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}

func TestConstraintClauseRejectsUnsafe(t *testing.T) {
	if _, err := constraintClause("ck", "CHECK", nil, "1=1; DROP TABLE x", "", ""); err == nil {
		t.Fatal("unsafe check expression accepted")
	}
	if _, err := constraintClause("pk", "PRIMARY KEY", nil, "", "", ""); err == nil {
		t.Fatal("primary key without columns accepted")
	}
	if _, err := constraintClause("fk", "FOREIGN KEY", "a", "", "bad.ref.table", "id"); err == nil {
		t.Fatal("over-qualified referenced table accepted")
	}
	if _, err := constraintClause("bad:name", "UNIQUE", "a", "", "", ""); err == nil {
		t.Fatal("invalid constraint identifier accepted")
	}
	if _, err := constraintClause("c", "GIBBERISH", "a", "", "", ""); err == nil {
		t.Fatal("unknown constraint type accepted")
	}
}

func TestRefTableClause(t *testing.T) {
	if got, err := refTableClause("people"); err != nil || got != "[people]" {
		t.Fatalf("bare table: got %q err=%v", got, err)
	}
	if got, err := refTableClause("dbo.people"); err != nil || got != "[dbo].[people]" {
		t.Fatalf("qualified table: got %q err=%v", got, err)
	}
	if _, err := refTableClause(""); err == nil {
		t.Fatal("empty referenced table accepted")
	}
}

func TestSingleIdentValue(t *testing.T) {
	if got, err := singleIdentValue("name"); err != nil || got != "name" {
		t.Fatalf("string ident: got %q err=%v", got, err)
	}
	if got, err := singleIdentValue([]any{"name"}); err != nil || got != "name" {
		t.Fatalf("array ident: got %q err=%v", got, err)
	}
	if _, err := singleIdentValue([]any{"a", "b"}); err == nil {
		t.Fatal("multi-element array accepted")
	}
	if _, err := singleIdentValue("bad:name"); err == nil {
		t.Fatal("invalid identifier accepted")
	}
}

func TestObjectIDRoundTrip(t *testing.T) {
	id := objectID("app", "dbo", "people")
	database, schema, name, err := parseObjectID(id)
	if err != nil {
		t.Fatalf("parse object id: %v", err)
	}
	if database != "app" || schema != "dbo" || name != "people" {
		t.Fatalf("unexpected identity: %s %s %s", database, schema, name)
	}
	if _, _, _, err := parseObjectID("app:bad:name:extra"); err == nil {
		t.Fatal("accepted ambiguous object id")
	}
}

func TestGrantPermissionAllowList(t *testing.T) {
	for _, in := range []struct {
		raw  string
		want string
	}{
		{"select", "SELECT"},
		{" Execute ", "EXECUTE"},
		{"view definition", "VIEW DEFINITION"},
	} {
		got, err := grantPermission(in.raw)
		if err != nil || got != in.want {
			t.Fatalf("grantPermission(%q) = %q, %v; want %q", in.raw, got, err, in.want)
		}
	}
	for _, bad := range []string{"", "DROP", "SELECT; DROP TABLE x", "GRANT ALL"} {
		if _, err := grantPermission(bad); err == nil {
			t.Fatalf("grantPermission(%q) accepted an unsafe permission", bad)
		}
	}
}

func TestJobNameValidation(t *testing.T) {
	rc := func(name string) *plugin.RequestContext {
		return plugin.NewRequestContext(context.Background(), plugin.User{}, &Session{}, map[string]string{"name": name}, nil, nil)
	}
	if got, err := jobName(rc("  Nightly Backup  ")); err != nil || got != "Nightly Backup" {
		t.Fatalf("jobName trims and accepts arbitrary names: got %q err=%v", got, err)
	}
	if _, err := jobName(rc("")); err == nil {
		t.Fatal("empty job name accepted")
	}
	if _, err := jobName(rc("bad\x00name")); err == nil {
		t.Fatal("job name with NUL accepted")
	}
}

func TestPageRowsOmitsTotalWhenTheScanWasCut(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, url.Values{"limit": {"10"}}, nil)
	rows := make([]row, scanCap)
	for i := range rows {
		rows[i] = row{"name": strconv.Itoa(i)}
	}
	cut, err := pageRows(rc, rows)
	if err != nil {
		t.Fatalf("page rows: %v", err)
	}
	if cut.Total != nil {
		t.Fatalf("truncated scan reported %d as an authoritative total", *cut.Total)
	}
	whole, err := pageRows(rc, rows[:scanCap-1])
	if err != nil {
		t.Fatalf("page rows: %v", err)
	}
	if whole.Total == nil || *whole.Total != scanCap-1 {
		t.Fatalf("complete scan lost its total: %v", whole.Total)
	}
}

func TestRedactRowsMasksConfiguredColumns(t *testing.T) {
	rows := []row{{"id": int64(1), "access_token": "plain", "name": "alice"}}
	redactRows(rows, sqldb.DefaultRedactColumnPatterns())
	if rows[0]["access_token"] != sqldb.RedactedValue || rows[0]["name"] != "alice" {
		t.Fatalf("unexpected row redaction: %#v", rows)
	}
}

func TestTableDataGridIsEditable(t *testing.T) {
	p := New()
	m := p.Manifest()
	routeIDs := map[string]bool{}
	for _, r := range p.Routes() {
		routeIDs[r.ID] = true
	}
	var data plugin.Panel
	for _, res := range m.Resources {
		if res.Kind != "table" {
			continue
		}
		for _, tab := range res.Detail.Tabs {
			if tab.Key == "data" {
				data = tab
			}
		}
	}
	tc, ok := data.Config.(plugin.TableConfig)
	if data.Key == "" || !ok || !tc.Editable {
		t.Fatalf("table Data tab must be an editable grid: %#v", data.Config)
	}
	for key, ds := range map[string]*plugin.DataSource{"insert": tc.Insert, "update": tc.Update, "delete": tc.Delete} {
		if ds == nil {
			t.Fatalf("Data tab missing %q mutation source", key)
		}
		if !routeIDs[ds.RouteID] {
			t.Fatalf("Data tab %q points at missing route %q", key, ds.RouteID)
		}
	}
}

func TestTableCreateColumnsIsStructuredArray(t *testing.T) {
	assertColumnsArray(t, New(), "mssql.table.create", []string{"name", "type", "nullable", "primary", "unique", "default"})
}

func assertColumnsArray(t *testing.T, p plugin.Plugin, routeID string, wantKeys []string) {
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
	var columns *plugin.Field
	for _, g := range schema.Groups {
		for i := range g.Fields {
			if g.Fields[i].Key == "columns" {
				columns = &g.Fields[i]
			}
		}
	}
	if columns == nil {
		t.Fatalf("%s: no columns field", routeID)
	}
	if columns.Type != plugin.FieldArray {
		t.Fatalf("%s: columns is %q, want array", routeID, columns.Type)
	}
	if columns.Item == nil || columns.Item.Type != plugin.FieldObject {
		t.Fatalf("%s: columns item is not an object", routeID)
	}
	got := make([]string, 0, len(columns.Item.Fields))
	for _, f := range columns.Item.Fields {
		got = append(got, f.Key)
	}
	if len(got) != len(wantKeys) {
		t.Fatalf("%s: columns item keys = %v, want %v", routeID, got, wantKeys)
	}
	for i, k := range wantKeys {
		if got[i] != k {
			t.Fatalf("%s: columns item keys = %v, want %v", routeID, got, wantKeys)
		}
	}
}

func TestWideBlastRadiusRoutesAreCritical(t *testing.T) {
	critical := map[string]bool{}
	for _, r := range New().Routes() {
		critical[r.ID] = r.Critical
	}
	for _, id := range []string{"mssql.database.drop", "mssql.schema.drop", "mssql.table.truncate", "mssql.table.drop"} {
		if !critical[id] {
			t.Errorf("route %q must be critical", id)
		}
	}
	for _, id := range []string{"mssql.view.drop", "mssql.index.drop", "mssql.table.row.delete", "mssql.user.drop"} {
		if critical[id] {
			t.Errorf("route %q must not be critical", id)
		}
	}
}

func TestDangerousActionsNameTheirTarget(t *testing.T) {
	want := map[string]string{
		"mssql.table.drop":  "${resource.namespace}.${resource.name}",
		"mssql.schema.drop": "${resource.namespace}.${resource.name}",
		"mssql.column.drop": "${record.name}",
		"mssql.user.grant":  "user ${resource.name} in ${resource.namespace}",
	}
	for _, a := range New().Manifest().Actions {
		if target, ok := want[a.ID]; ok && a.Target != target {
			t.Errorf("action %q target = %q, want %q", a.ID, a.Target, target)
		}
	}
}
