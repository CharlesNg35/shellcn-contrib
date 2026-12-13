package cockroachdb

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconfig"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/sqlrows"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestManifestRegistersAndStaysDirectOnly(t *testing.T) {
	p := New()
	m := p.Manifest()
	plugintest.ValidatePlugin(t, p)
	if m.Agent != nil {
		t.Fatal("CockroachDB must not declare agent transport")
	}
	if len(m.SupportedTransports) != 1 || m.SupportedTransports[0] != plugin.TransportDirect {
		t.Fatalf("unexpected transports: %+v", m.SupportedTransports)
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindDBPassword) {
		t.Fatal("database password credential should support CockroachDB")
	}
	if !plugintest.CredentialKindSupported(m.Config, plugin.CredentialKindTLSClientCert) {
		t.Fatal("TLS client certificate credential should support CockroachDB")
	}
}

func TestQuerySafetyStopsBeforeDatabase(t *testing.T) {
	_, err := executeQueryRequest(context.Background(), &Session{opts: options{Behavior: sqlconfig.Behavior{ReadOnly: true}}}, sqldb.QueryRequest{Query: "delete from accounts"})
	if !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("expected read-only forbidden error, got %v", err)
	}
	_, err = executeQueryRequest(context.Background(), &Session{opts: options{Behavior: sqlconfig.Behavior{RequireConfirm: true}}}, sqldb.QueryRequest{Query: "drop table accounts"})
	var confirmErr sqlconsole.ConfirmationError
	if !errors.As(err, &confirmErr) {
		t.Fatalf("expected confirmation error, got %v", err)
	}
	if got := sqlconsole.AuditResult(err); got != plugin.AuditDenied {
		t.Fatalf("confirmation should audit as denied, got %s", got)
	}
}

func TestRedactRowsMasksConfiguredColumns(t *testing.T) {
	rows := []row{{"id": int64(1), "password": "plain", "name": "alice"}}
	sqlrows.Redact(rows, sqldb.DefaultRedactColumnPatterns())
	if rows[0]["password"] != sqldb.RedactedValue || rows[0]["name"] != "alice" {
		t.Fatalf("unexpected row redaction: %#v", rows)
	}
}

func TestRenameTableSQL(t *testing.T) {
	got, err := renameTableSQL("public", "people", "humans")
	if err != nil {
		t.Fatalf("renameTableSQL: %v", err)
	}
	if want := `ALTER TABLE "public"."people" RENAME TO "humans"`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := renameTableSQL("public", "people", "bad name"); err == nil {
		t.Fatal("renameTableSQL must reject an unsafe new name")
	}
}

func TestRenameColumnSQL(t *testing.T) {
	got, err := renameColumnSQL("public", "people", "name", "full_name")
	if err != nil {
		t.Fatalf("renameColumnSQL: %v", err)
	}
	if want := `ALTER TABLE "public"."people" RENAME COLUMN "name" TO "full_name"`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := renameColumnSQL("public", "people", "name", "1bad"); err == nil {
		t.Fatal("renameColumnSQL must reject an unsafe new name")
	}
}

func TestAlterColumnTypeSQL(t *testing.T) {
	got, err := alterColumnTypeSQL("public", "people", "age", "INT8", "")
	if err != nil {
		t.Fatalf("alterColumnTypeSQL: %v", err)
	}
	if want := `ALTER TABLE "public"."people" ALTER COLUMN "age" TYPE INT8`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	withUsing, err := alterColumnTypeSQL("public", "people", "age", "INT8", "age::INT8")
	if err != nil {
		t.Fatalf("alterColumnTypeSQL using: %v", err)
	}
	if want := `ALTER TABLE "public"."people" ALTER COLUMN "age" TYPE INT8 USING age::INT8`; withUsing != want {
		t.Fatalf("got %q, want %q", withUsing, want)
	}
	if _, err := alterColumnTypeSQL("public", "people", "age", "INT8; DROP TABLE people", ""); err == nil {
		t.Fatal("alterColumnTypeSQL must reject an unsafe type")
	}
}

func TestDropConstraintSQL(t *testing.T) {
	got, err := dropConstraintSQL("public", "people", "people_pkey")
	if err != nil {
		t.Fatalf("dropConstraintSQL: %v", err)
	}
	if want := `ALTER TABLE "public"."people" DROP CONSTRAINT "people_pkey"`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := dropConstraintSQL("public", "people", "bad name"); err == nil {
		t.Fatal("dropConstraintSQL must reject an unsafe name")
	}
}

func TestAddConstraintSQL(t *testing.T) {
	cases := []struct {
		name string
		req  constraintRequest
		want string
	}{
		{
			name: "primary key",
			req:  constraintRequest{Name: "people_pk", Type: constraintPrimaryKey, Columns: []any{"id"}},
			want: `ALTER TABLE "public"."people" ADD CONSTRAINT "people_pk" PRIMARY KEY ("id")`,
		},
		{
			name: "unique",
			req:  constraintRequest{Name: "people_email_uq", Type: constraintUnique, Columns: []any{"email"}},
			want: `ALTER TABLE "public"."people" ADD CONSTRAINT "people_email_uq" UNIQUE ("email")`,
		},
		{
			name: "check",
			req:  constraintRequest{Name: "people_age_ck", Type: constraintCheck, Check: "age > 0"},
			want: `ALTER TABLE "public"."people" ADD CONSTRAINT "people_age_ck" CHECK (age > 0)`,
		},
		{
			name: "foreign key",
			req:  constraintRequest{Name: "orders_fk", Type: constraintForeignKey, Columns: []any{"person_id"}, RefTable: "public.people", RefColumns: "id", OnDelete: "cascade"},
			want: `ALTER TABLE "public"."orders" ADD CONSTRAINT "orders_fk" FOREIGN KEY ("person_id") REFERENCES "public"."people" ("id") ON DELETE CASCADE`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table := "people"
			if tc.req.Type == constraintForeignKey {
				table = "orders"
			}
			got, err := addConstraintSQL("public", table, tc.req)
			if err != nil {
				t.Fatalf("addConstraintSQL: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}

	if _, err := addConstraintSQL("public", "people", constraintRequest{Name: "x", Type: "nope"}); err == nil {
		t.Fatal("addConstraintSQL must reject an unknown constraint type")
	}
	if _, err := addConstraintSQL("public", "people", constraintRequest{Name: "x", Type: constraintCheck, Check: "1; DROP TABLE people"}); err == nil {
		t.Fatal("addConstraintSQL must reject an unsafe check expression")
	}
	if _, err := addConstraintSQL("public", "orders", constraintRequest{Name: "x", Type: constraintForeignKey, Columns: []any{"person_id"}, RefTable: "public.people", RefColumns: "id", OnDelete: "BOGUS"}); err == nil {
		t.Fatal("addConstraintSQL must reject an unsupported ON DELETE action")
	}
}

func TestCancelSessionSQL(t *testing.T) {
	got, err := cancelSessionSQL("1530c309b1d8d5f00000000000000001")
	if err != nil {
		t.Fatalf("cancelSessionSQL: %v", err)
	}
	if want := `CANCEL SESSION '1530c309b1d8d5f00000000000000001'`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	for _, bad := range []string{"", "  ", "'; DROP TABLE x; --", "not-hex", "1530c309'"} {
		if _, err := cancelSessionSQL(bad); err == nil {
			t.Fatalf("cancelSessionSQL must reject %q", bad)
		}
	}
}

func TestCancelQuerySQL(t *testing.T) {
	got, err := cancelQuerySQL("1673f590433eaa000000000000000001")
	if err != nil {
		t.Fatalf("cancelQuerySQL: %v", err)
	}
	if want := `CANCEL QUERY '1673f590433eaa000000000000000001'`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := cancelQuerySQL("1; SELECT 1"); err == nil {
		t.Fatal("cancelQuerySQL must reject a non-token id")
	}
}

func TestCreateUserSQL(t *testing.T) {
	got, err := createUserSQL(userCreateRequest{Name: "max"})
	if err != nil {
		t.Fatalf("createUserSQL: %v", err)
	}
	if want := `CREATE USER "max"`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	withPw, err := createUserSQL(userCreateRequest{Name: "max", Password: "s'ecret"})
	if err != nil {
		t.Fatalf("createUserSQL password: %v", err)
	}
	if want := `CREATE USER "max" WITH PASSWORD 's''ecret'`; withPw != want {
		t.Fatalf("got %q, want %q", withPw, want)
	}
	if _, err := createUserSQL(userCreateRequest{Name: "1bad"}); err == nil {
		t.Fatal("createUserSQL must reject an unsafe username")
	}
}

func TestDropUserSQL(t *testing.T) {
	got, err := dropUserSQL("max")
	if err != nil {
		t.Fatalf("dropUserSQL: %v", err)
	}
	if want := `DROP USER "max"`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := dropUserSQL("bad name"); err == nil {
		t.Fatal("dropUserSQL must reject an unsafe username")
	}
}

func TestGrantSQL(t *testing.T) {
	cases := []struct {
		name string
		req  grantRequest
		want string
	}{
		{
			name: "role",
			req:  grantRequest{User: "priya", Target: grantTargetRole, Role: "analysts"},
			want: `GRANT "analysts" TO "priya"`,
		},
		{
			name: "role default target",
			req:  grantRequest{User: "priya", Role: "analysts"},
			want: `GRANT "analysts" TO "priya"`,
		},
		{
			name: "database privilege",
			req:  grantRequest{User: "max", Target: grantTargetDatabase, Privilege: "all", Object: "movr"},
			want: `GRANT ALL ON DATABASE "movr" TO "max"`,
		},
		{
			name: "table privilege qualified",
			req:  grantRequest{User: "max", Target: grantTargetTable, Privilege: "SELECT", Object: "public.orders"},
			want: `GRANT SELECT ON TABLE "public"."orders" TO "max"`,
		},
		{
			name: "schema privilege",
			req:  grantRequest{User: "max", Target: grantTargetSchema, Privilege: "USAGE", Object: "public"},
			want: `GRANT USAGE ON SCHEMA "public" TO "max"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := grantSQL(tc.req)
			if err != nil {
				t.Fatalf("grantSQL: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}

	if _, err := grantSQL(grantRequest{User: "bad name", Role: "analysts"}); err == nil {
		t.Fatal("grantSQL must reject an unsafe user")
	}
	if _, err := grantSQL(grantRequest{User: "max", Target: grantTargetDatabase, Privilege: "DROP TABLE", Object: "movr"}); err == nil {
		t.Fatal("grantSQL must reject an unknown privilege")
	}
	if _, err := grantSQL(grantRequest{User: "max", Target: "cluster", Privilege: "ALL", Object: "x"}); err == nil {
		t.Fatal("grantSQL must reject an unsupported target")
	}
	if _, err := grantSQL(grantRequest{User: "max", Target: grantTargetTable, Privilege: "SELECT", Object: "bad name"}); err == nil {
		t.Fatal("grantSQL must reject an unsafe object")
	}
}

func TestTableCreateColumnsIsStructuredArray(t *testing.T) {
	assertColumnsArray(t, New(), "cockroachdb.table.create", []string{"name", "type", "nullable", "primary", "unique", "default"})
}

func assertColumnsArray(t *testing.T, p plugin.Plugin, routeID string, wantKeys []string) {
	t.Helper()
	routes := p.Routes()
	at := slices.IndexFunc(routes, func(r plugin.Route) bool { return r.ID == routeID })
	if at < 0 || routes[at].Input == nil {
		t.Fatalf("route %q has no input schema", routeID)
	}
	var columns plugin.Field
	for _, g := range routes[at].Input.Groups {
		if k := slices.IndexFunc(g.Fields, func(f plugin.Field) bool { return f.Key == "columns" }); k >= 0 {
			columns = g.Fields[k]
		}
	}
	if columns.Type != plugin.FieldArray || columns.Item == nil || columns.Item.Type != plugin.FieldObject {
		t.Fatalf("%s: columns must be an array of objects, got %#v", routeID, columns)
	}
	got := make([]string, 0, len(columns.Item.Fields))
	for _, f := range columns.Item.Fields {
		got = append(got, f.Key)
	}
	if !slices.Equal(got, wantKeys) {
		t.Fatalf("%s: columns item keys = %v, want %v", routeID, got, wantKeys)
	}
}

func TestWideBlastRadiusRoutesAreCritical(t *testing.T) {
	byID := map[string]plugin.Route{}
	for _, r := range New().Routes() {
		byID[r.ID] = r
	}
	for _, id := range []string{"cockroachdb.database.drop", "cockroachdb.schema.drop", "cockroachdb.table.truncate", "cockroachdb.table.drop"} {
		if !byID[id].Critical {
			t.Errorf("route %q must be critical", id)
		}
	}
	for _, id := range []string{"cockroachdb.view.drop", "cockroachdb.index.drop", "cockroachdb.table.row.delete", "cockroachdb.user.drop"} {
		if byID[id].Critical {
			t.Errorf("route %q must not be critical", id)
		}
	}
	if byID["cockroachdb.session.cancel"].Risk != plugin.RiskPrivileged {
		t.Errorf("ending a session must be privileged, got %q", byID["cockroachdb.session.cancel"].Risk)
	}
	if byID["cockroachdb.query.cancel.id"].Risk != plugin.RiskDestructive {
		t.Errorf("cancelling a query must stay destructive, got %q", byID["cockroachdb.query.cancel.id"].Risk)
	}
}

func TestDangerousActionsNameTheirTarget(t *testing.T) {
	want := map[string]string{
		"cockroachdb.table.drop":      "${resource.namespace}.${resource.name}",
		"cockroachdb.view.drop":       "${resource.namespace}.${resource.name}",
		"cockroachdb.column.drop":     "${record.table}.${record.name}",
		"cockroachdb.session.cancel":  "session ${resource.name}",
		"cockroachdb.query.cancel.id": "query ${resource.name}",
		"cockroachdb.user.grant":      "user ${resource.name}",
	}
	for _, a := range New().Manifest().Actions {
		if target, ok := want[a.ID]; ok && a.Target != target {
			t.Errorf("action %q target = %q, want %q", a.ID, a.Target, target)
		}
	}
}
