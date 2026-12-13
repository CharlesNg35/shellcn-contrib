package cql

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type handler = func(*plugin.RequestContext) (any, error)

func handlerRoutes(db *fakeDB) Routes {
	return Routes{Session: func(*plugin.RequestContext) (Executor, error) { return db, nil }, GridColumns: []string{"_token"}}
}

func bodyRC(t *testing.T, params map[string]string, body any) *plugin.RequestContext {
	t.Helper()
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			t.Fatal(err)
		}
	}
	return plugin.NewRequestContext(context.Background(), plugin.User{}, nil, params, nil, raw)
}

func TestSchemaRoutesBuildQuotedStatements(t *testing.T) {
	table := map[string]string{"keyspace": "shop", "table": "orders"}
	for _, tc := range []struct {
		name   string
		route  func(Routes) handler
		params map[string]string
		body   any
		want   string
	}{
		{"drop keyspace", func(h Routes) handler { return h.DropKeyspace }, map[string]string{"keyspace": "shop"}, nil, `DROP KEYSPACE "shop"`},
		{"drop type", func(h Routes) handler { return h.DropType }, map[string]string{"keyspace": "shop", "name": "address"}, nil, `DROP TYPE "shop"."address"`},
		{"drop view", func(h Routes) handler { return h.DropView }, map[string]string{"keyspace": "shop", "view": "by_day"}, nil, `DROP MATERIALIZED VIEW "shop"."by_day"`},
		{"drop table", func(h Routes) handler { return h.DropTable }, table, nil, `DROP TABLE "shop"."orders"`},
		{"truncate", func(h Routes) handler { return h.TruncateTable }, table, nil, `TRUNCATE "shop"."orders"`},
		{"add column", func(h Routes) handler { return h.AddColumn }, table, map[string]any{"name": "note", "type": "list<text>"}, `ALTER TABLE "shop"."orders" ADD "note" list<text>`},
		{"drop column", func(h Routes) handler { return h.DropColumn }, map[string]string{"keyspace": "shop", "table": "orders", "name": "note"}, nil, `ALTER TABLE "shop"."orders" DROP "note"`},
		{
			"create keyspace", Create[KeyspaceRequest], nil,
			map[string]any{"name": "shop", "replication_class": "SimpleStrategy", "replication_factor": 3, "durable_writes": true, "if_not_exists": true},
			`CREATE KEYSPACE IF NOT EXISTS "shop" WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3} AND durable_writes = true`,
		},
		{
			"create table", Create[TableRequest],
			map[string]string{"keyspace": "shop"},
			map[string]any{"name": "orders", "columns": []any{map[string]any{"name": "id", "type": "uuid"}}, "primary_key": "id"},
			`CREATE TABLE "shop"."orders" ("id" uuid, PRIMARY KEY (id))`,
		},
		{
			"create type", Create[TypeRequest],
			map[string]string{"keyspace": "shop"},
			map[string]any{"name": "address", "fields": []any{map[string]any{"name": "street", "type": "text"}, map[string]any{"name": "zip", "type": "frozen<list<text>>"}}, "if_not_exists": true},
			`CREATE TYPE IF NOT EXISTS "shop"."address" ("street" text, "zip" frozen<list<text>>)`,
		},
		{"create index", Create[IndexRequest], table, map[string]any{"name": "ix", "column": "note"}, `CREATE INDEX "ix" ON "shop"."orders" ("note")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeDB{}
			res, err := tc.route(handlerRoutes(db))(bodyRC(t, tc.params, tc.body))
			if err != nil {
				t.Fatalf("handler: %v", err)
			}
			if res != (ActionResult{OK: true}) || !slices.Equal(db.execs, []string{tc.want}) {
				t.Fatalf("executed %v, want %q", db.execs, tc.want)
			}
		})
	}
}

func TestSchemaRoutesRefuseUnsafeRequests(t *testing.T) {
	h := handlerRoutes(&fakeDB{})
	if _, err := h.DropKeyspace(bodyRC(t, map[string]string{"keyspace": "system_auth"}, nil)); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("system keyspaces must not be dropped: %v", err)
	}
	if _, err := h.AddColumn(bodyRC(t, map[string]string{"keyspace": "shop", "table": "orders"}, map[string]any{"name": "x", "type": "text; drop"})); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("unsafe type accepted: %v", err)
	}
	if _, err := Create[TableRequest](h)(bodyRC(t, map[string]string{"keyspace": "shop"}, map[string]any{"name": "t", "columns": []any{map[string]any{"name": "id", "type": "int"}}, "primary_key": "id); drop"})); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("unsafe primary key accepted: %v", err)
	}
	readOnly := handlerRoutes(&fakeDB{ro: true})
	if _, err := readOnly.DropTable(bodyRC(t, map[string]string{"keyspace": "shop", "table": "orders"}, nil)); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("read-only sessions must refuse DDL: %v", err)
	}
}

func TestIndexTarget(t *testing.T) {
	req := IndexRequest{Name: "ix", Column: "note"}
	stmt, err := req.On(bodyRC(t, map[string]string{"keyspace": "shop", "table": "orders"}, nil), func(_, _, column string) (string, error) {
		return `("tenant"), "` + column + `"`, nil
	})
	if err != nil || stmt != `CREATE INDEX "ix" ON "shop"."orders" (("tenant"), "note")` {
		t.Fatalf("local index = %q, %v", stmt, err)
	}
}

func TestRowMutationsTargetExactlyOneRow(t *testing.T) {
	params := map[string]string{"keyspace": "shop", "table": "orders"}
	db := &fakeDB{rows: map[string][]row{"system_schema.columns": {{"column_name": "id", "kind": "partition_key", "position": 0}}}}
	h := handlerRoutes(db)
	if _, err := h.InsertRow(bodyRC(t, params, map[string]any{"values": map[string]any{"id": "u1", "total": 42, "_token": "9"}})); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := h.UpdateRow(bodyRC(t, params, map[string]any{"key": map[string]any{"id": "u1", "_token": "9"}, "values": map[string]any{"total": 7}})); err != nil {
		t.Fatalf("update: %v", err)
	}
	if _, err := h.DeleteRow(bodyRC(t, params, map[string]any{"key": map[string]any{"id": "u1"}})); err != nil {
		t.Fatalf("delete: %v", err)
	}
	want := []string{
		`INSERT INTO "shop"."orders" ("id", "total") VALUES (?, ?)`,
		`UPDATE "shop"."orders" SET "total" = ? WHERE "id" = ?`,
		`DELETE FROM "shop"."orders" WHERE "id" = ?`,
	}
	if !slices.Equal(db.execs, want) {
		t.Fatalf("executed %v", db.execs)
	}
	if len(db.args[1]) != 2 || db.args[1][1] != "u1" {
		t.Fatalf("update args = %#v", db.args[1])
	}
	if _, err := h.DeleteRow(bodyRC(t, params, map[string]any{"key": map[string]any{"name": "x"}})); err == nil {
		t.Fatal("a key that is not the primary key must be rejected")
	}
}
