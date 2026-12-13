package cql

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func paramRC(params map[string]string, query url.Values) *plugin.RequestContext {
	return plugin.NewRequestContext(context.Background(), plugin.User{}, nil, params, query, nil)
}

func TestReplicationMap(t *testing.T) {
	got, err := ReplicationMap("NetworkTopologyStrategy", 1, map[string]any{"dc1": float64(3), "dc2": float64(2)})
	if err != nil {
		t.Fatalf("replication map: %v", err)
	}
	if want := "{'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 2}"; got != want {
		t.Fatalf("ReplicationMap = %q, want %q", got, want)
	}
	if got, _ := ReplicationMap("SimpleStrategy", 0, nil); got != "{'class': 'SimpleStrategy', 'replication_factor': 1}" {
		t.Fatalf("simple strategy = %q", got)
	}
	for name, call := range map[string]func() (string, error){
		"factor too high": func() (string, error) { return ReplicationMap("SimpleStrategy", 21, nil) },
		"dc factor": func() (string, error) {
			return ReplicationMap("NetworkTopologyStrategy", 1, map[string]any{"dc1": float64(21)})
		},
		"unsafe dc": func() (string, error) {
			return ReplicationMap("NetworkTopologyStrategy", 1, map[string]any{"dc';drop": float64(1)})
		},
		"empty dcs":        func() (string, error) { return ReplicationMap("NetworkTopologyStrategy", 1, map[string]any{}) },
		"unknown strategy": func() (string, error) { return ReplicationMap("LocalStrategy", 1, nil) },
	} {
		if _, err := call(); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Errorf("%s: want ErrInvalidInput, got %v", name, err)
		}
	}
}

func TestParseColumnsAndSafeExpressions(t *testing.T) {
	cols, err := ParseColumns([]any{
		map[string]any{"name": "id", "type": "uuid"},
		map[string]any{"name": "payload", "type": "frozen<map<text, text>>"},
	})
	if err != nil {
		t.Fatalf("valid columns rejected: %v", err)
	}
	if len(cols) != 2 || cols[0] != `"id" uuid` || cols[1] != `"payload" frozen<map<text, text>>` {
		t.Fatalf("unexpected columns: %#v", cols)
	}
	if _, err := ParseColumns([]any{map[string]any{"name": "bad-name", "type": "text"}}); err == nil {
		t.Fatal("invalid identifier accepted")
	}
	if _, err := ParseColumns([]any{map[string]any{"name": "x", "type": "text; drop table users"}}); err == nil {
		t.Fatal("unsafe column type accepted")
	}
	if _, err := ParseColumns([]any{}); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("empty columns accepted: %v", err)
	}
	if SafePrimaryKey("id); DROP TABLE users") || SafePrimaryKey("id -- x") || !SafePrimaryKey(`(("tenant", bucket), created)`) {
		t.Fatal("primary key validation is wrong")
	}
	if SafeType("text /* x */") || !SafeType("map<text, frozen<list<int>>>") {
		t.Fatal("type validation is wrong")
	}
}

func TestTableIdentAndScopedKeyspace(t *testing.T) {
	if ks, table, err := TableIdent(paramRC(map[string]string{"keyspace": "shop", "table": "orders"}, nil)); err != nil || ks != "shop" || table != "orders" {
		t.Fatalf("TableIdent = %q %q %v", ks, table, err)
	}
	if _, _, err := TableIdent(paramRC(map[string]string{"keyspace": "shop", "table": "a b"}, nil)); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("unsafe table accepted: %v", err)
	}
	if ks, err := ScopedKeyspace(paramRC(nil, url.Values{"p.keyspace": {" shop "}})); err != nil || ks != "shop" {
		t.Fatalf("query scope = %q %v", ks, err)
	}
	if ks, err := ScopedKeyspace(paramRC(map[string]string{"keyspace": "app"}, nil)); err != nil || ks != "app" {
		t.Fatalf("path scope = %q %v", ks, err)
	}
	if ks, err := ScopedKeyspace(paramRC(nil, nil)); err != nil || ks != "" {
		t.Fatalf("no scope = %q %v", ks, err)
	}
	if !IsSystemKeyspace("system_schema") || IsSystemKeyspace("shop") {
		t.Fatal("system keyspace detection is wrong")
	}
}
