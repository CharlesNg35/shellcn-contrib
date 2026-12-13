package sqlrows

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestAttachKeys(t *testing.T) {
	rows := []plugin.TableRow{{"id": 1, "token": "x"}}
	AttachKeys(rows, nil, nil)
	if _, ok := rows[0][KeyField]; ok {
		t.Fatal("no key columns attaches no key")
	}
	AttachKeys(rows, []string{"token"}, sqldb.DefaultRedactColumnPatterns())
	if _, ok := rows[0][KeyField]; ok {
		t.Fatal("a redacted key column attaches no key")
	}
	AttachKeys(rows, []string{"id"}, sqldb.DefaultRedactColumnPatterns())
	if key, _ := rows[0][KeyField].(map[string]any); key["id"] != 1 {
		t.Fatalf("key %v", rows[0][KeyField])
	}
}

func TestRedactKeepsKey(t *testing.T) {
	rows := []plugin.TableRow{{"password": "p", "name": "n", "token": nil, KeyField: map[string]any{"id": 1}}}
	Redact(rows, []string{"password", "token", "_key"})
	if rows[0]["password"] != sqldb.RedactedValue || rows[0]["name"] != "n" || rows[0]["token"] != nil {
		t.Fatalf("redacted %v", rows[0])
	}
	if _, ok := rows[0][KeyField].(map[string]any); !ok {
		t.Fatal("the row key is never redacted")
	}
}

func TestAttachLinks(t *testing.T) {
	rows := []plugin.TableRow{{}}
	AttachLinks(rows, nil)
	if _, ok := rows[0][LinksField]; ok {
		t.Fatal("no links attached without foreign keys")
	}
	AttachLinks(rows, map[string]plugin.ResourceIdentity{"a": {Kind: "table"}})
	if rows[0][LinksField] == nil {
		t.Fatal("links attached")
	}
}

func TestPage(t *testing.T) {
	rows := []plugin.TableRow{{"n": 10}, {"n": 9}, {"n": 2}}
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, url.Values{"limit": {"2"}, "sort": {"n"}}, nil)
	page, err := Page(rc, rows, false)
	if err != nil || len(page.Items) != 2 || page.Items[0]["n"] != 2 || page.Items[1]["n"] != 9 || page.Total == nil || *page.Total != 3 || page.NextCursor != "2" {
		t.Fatalf("page %+v, %v", page, err)
	}
	page, err = Page(rc, rows, true)
	if err != nil || page.Total != nil {
		t.Fatalf("truncated page keeps no total: %+v", page)
	}
}

func TestAnnotateColumns(t *testing.T) {
	rows := []plugin.TableRow{{"name": "id", "type": "int"}, {"name": "secret_token", "type": "text"}, {"name": "seq", "type": "int"}, {"name": "note", "type": "text"}}
	AnnotateColumns(rows, map[string]any{"table": "t"}, []string{"id"}, sqldb.DefaultRedactColumnPatterns(), func(r plugin.TableRow) bool { return r["name"] == "seq" })
	for i, readOnly := range []bool{true, true, true, false} {
		want := plugin.TableRow{"name": rows[i]["name"], "type": rows[i]["type"], "table": "t"}
		sqldb.AnnotateTableColumn(want, fmt.Sprint(want["type"]), readOnly)
		if !reflect.DeepEqual(rows[i], want) {
			t.Fatalf("row %d = %v, want %v", i, rows[i], want)
		}
	}
}

func TestFirstAndStrings(t *testing.T) {
	rows := []plugin.TableRow{{"name": "a"}, {"name": 2}}
	if got := Strings(rows, "name"); !reflect.DeepEqual(got, []string{"a", "2"}) {
		t.Fatalf("Strings = %v", got)
	}
	if r, err := First(rows, nil); err != nil || r["name"] != "a" {
		t.Fatalf("First = %v, %v", r, err)
	}
	if _, err := First(nil, nil); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("First of nothing = %v", err)
	}
	sentinel := errors.New("boom")
	if _, err := First(rows, sentinel); !errors.Is(err, sentinel) {
		t.Fatalf("First keeps the error, got %v", err)
	}
}
