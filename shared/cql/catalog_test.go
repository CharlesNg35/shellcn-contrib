package cql

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// catalogDB answers system_schema reads the way a cluster does: WHERE narrows
// by keyspace_name and the object-name column, and every read is capped, like
// Conn.Rows.
type catalogDB struct {
	tables map[string][]row
	cap    int
	stmts  []string
}

func (f *catalogDB) Rows(_ context.Context, stmt string, args ...any) ([]row, error) {
	f.stmts = append(f.stmts, stmt)
	for table, rows := range f.tables {
		if !strings.Contains(stmt, "FROM "+table) {
			continue
		}
		var filters []string
		if _, where, ok := strings.Cut(stmt, " WHERE "); ok {
			for _, clause := range strings.Split(where, " AND ") {
				column, _, _ := strings.Cut(clause, " = ")
				filters = append(filters, column)
			}
		}
		out := []row{}
		for _, r := range rows {
			match := true
			for i, column := range filters {
				match = match && fmt.Sprint(r[column]) == fmt.Sprint(args[i])
			}
			if match {
				out = append(out, r)
			}
			if len(out) == f.cap {
				break
			}
		}
		return out, nil
	}
	return nil, nil
}

func manyFunctions(n int) []row {
	rows := make([]row, 0, n+1)
	for i := range n {
		rows = append(rows, row{"keyspace_name": "app", "function_name": fmt.Sprintf("fn_%03d", i), "argument_names": []string{"x"}, "argument_types": []string{"int"}})
	}
	return append(rows, row{"keyspace_name": "app", "function_name": "fn_last", "argument_names": []string{"x"}, "argument_types": []string{"text"}})
}

func TestCatalogDetailsFindObjectsPastTheFirstPageAndTheCap(t *testing.T) {
	db := &catalogDB{cap: 100, tables: map[string][]row{
		"system_schema.functions": manyFunctions(400),
		"system_schema.types": append(manyRows(300, "type_name", "t_"),
			row{"keyspace_name": "app", "type_name": "t_last", "field_names": []string{"a"}, "field_types": []string{"int"}},
			row{"keyspace_name": "system_auth", "type_name": "t_000"}),
		"system_schema.views": append(manyRows(300, "view_name", "v_"),
			row{"keyspace_name": "app", "view_name": "v_last", "base_table_name": "orders"}),
	}}
	catalog := Catalog{Session: func(*plugin.RequestContext) (Querier, error) { return db, nil }, ScanCap: 100}

	list, err := catalog.ListFunctions(paramRC(nil, url.Values{"p.keyspace": {"app"}}))
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	for _, r := range list.(plugin.Page[row]).Items {
		if r["name"] == "fn_last" {
			t.Fatal("the fixture must put fn_last past the first page and the scan cap")
		}
	}

	fn, err := catalog.FunctionOverview(paramRC(map[string]string{"id": "app.fn_last(x text)"}, nil))
	if err != nil || fn.(row)["name"] != "fn_last" {
		t.Fatalf("function overview = %v, %v", fn, err)
	}
	if _, err := catalog.FunctionOverview(paramRC(map[string]string{"id": "app.fn_last(x int)"}, nil)); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("another overload's id must not match: %v", err)
	}
	typ, err := catalog.TypeOverview(paramRC(map[string]string{"keyspace": "app", "name": "t_last"}, nil))
	if err != nil || typ.(row)["fields"] != "a int" {
		t.Fatalf("type overview = %v, %v", typ, err)
	}
	view, err := catalog.ViewDefinition(paramRC(map[string]string{"keyspace": "app", "table": "v_last"}, nil))
	if err != nil || view.(row)["base_table"] != "orders" {
		t.Fatalf("view definition = %v, %v", view, err)
	}
	if _, err := catalog.ViewDefinition(paramRC(map[string]string{"keyspace": "app", "table": "missing"}, nil)); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("missing view = %v", err)
	}
	if _, err := catalog.TypeOverview(paramRC(map[string]string{"keyspace": "system_auth", "name": "t_000"}, nil)); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("system keyspaces stay hidden: %v", err)
	}
}

func manyRows(n int, nameColumn, prefix string) []row {
	rows := make([]row, 0, n)
	for i := range n {
		rows = append(rows, row{"keyspace_name": "app", nameColumn: fmt.Sprintf("%s%03d", prefix, i)})
	}
	return rows
}

func TestScopeWhere(t *testing.T) {
	for _, tc := range []struct {
		scope Scope
		where string
		args  int
	}{
		{Scope{}, "", 0},
		{Scope{Keyspace: "app"}, " WHERE keyspace_name = ?", 1},
		{Scope{Keyspace: "app", Name: "t"}, " WHERE keyspace_name = ? AND type_name = ?", 2},
	} {
		where, args := tc.scope.Where("type_name")
		if where != tc.where || len(args) != tc.args {
			t.Fatalf("%+v: where %q args %v", tc.scope, where, args)
		}
	}
}

func TestFunctionScope(t *testing.T) {
	scope, err := FunctionScope("app.add(a int, b int)")
	if err != nil || scope != (Scope{Keyspace: "app", Name: "add"}) {
		t.Fatalf("scope = %+v, %v", scope, err)
	}
	for _, id := range []string{"", "app", "app.add", "app.a-b()"} {
		if _, err := FunctionScope(id); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Fatalf("%q: expected invalid input, got %v", id, err)
		}
	}
}

func TestPagedServesPagesAndAllCarriesEveryRow(t *testing.T) {
	rows := manyRows(plugin.DefaultPageLimit+3, "column_name", "c")
	load := func(*plugin.RequestContext) ([]row, error) { return rows, nil }
	page, err := Paged(load, 1000)(paramRC(nil, nil))
	if err != nil || len(page.(plugin.Page[row]).Items) != plugin.DefaultPageLimit || page.(plugin.Page[row]).NextCursor == "" {
		t.Fatalf("paged = %v, %v", page, err)
	}
	if all := All(rows); len(all.Items) != len(rows) || *all.Total != len(rows) {
		t.Fatalf("all = %d items, total %v", len(all.Items), all.Total)
	}
}
