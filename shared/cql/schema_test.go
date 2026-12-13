package cql

import (
	"context"
	"testing"
)

func TestTypesSkipSystemKeyspaces(t *testing.T) {
	db := &fakeDB{rows: map[string][]row{"system_schema.types": {
		{"keyspace_name": "shop", "type_name": "address", "field_names": []string{"street"}, "field_types": []string{"text"}},
		{"keyspace_name": "crm", "type_name": "contact"},
		{"keyspace_name": "system_auth", "type_name": "x"},
	}}}
	all, err := Types(context.Background(), db, Scope{})
	if err != nil || len(all) != 2 || all[0]["fields"] != "street text" {
		t.Fatalf("types = %v, %v", all, err)
	}
}

func TestCompletionsDeduplicateTheSchema(t *testing.T) {
	db := &fakeDB{rows: map[string][]row{"system_schema.columns": {
		{"keyspace_name": "shop", "table_name": "orders", "column_name": "id"},
		{"keyspace_name": "shop", "table_name": "orders", "column_name": "total"},
		{"keyspace_name": "system", "table_name": "local", "column_name": "key"},
	}}}
	items, err := Completions(context.Background(), db, []string{"SELECT"})
	if err != nil {
		t.Fatalf("completions: %v", err)
	}
	if len(items) != 5 || items[0].Label != "SELECT" || items[2].Apply != `"shop"."orders"` {
		t.Fatalf("items = %+v", items)
	}
}
