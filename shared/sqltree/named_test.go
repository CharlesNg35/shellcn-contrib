package sqltree

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestNamedBranches(t *testing.T) {
	page := plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{{"name": "public"}}, NextCursor: "1"}
	out := NamedBranches(page, "schema", "schema:", plugin.Icon{Value: "folder"}, "x.tables.tree", "schema")
	n := out.Items[0]
	if n.Key != "schema:public" || n.Label != "public" || n.Ref.Kind != "schema" || n.Ref.UID != "public" || n.Leaf {
		t.Fatalf("unexpected node: %#v", n)
	}
	if n.ChildrenSource.RouteID != "x.tables.tree" || n.ChildrenSource.Params["schema"] != "public" || out.NextCursor != "1" {
		t.Fatalf("unexpected children source: %#v", n.ChildrenSource)
	}
}

func TestScopedLeaves(t *testing.T) {
	ref := plugin.ResourceIdentity{Kind: "table", Name: "t", UID: "s.t"}
	page := plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{
		{"name": "t", "schema": "s", "ref": ref},
		{"name": "u", "schema": nil, "ref": plugin.ResourceIdentity{Kind: "table", Name: "u", UID: "u"}},
		{"name": "orphan"},
	}}
	out := ScopedLeaves(page, "tbl", "name", "schema", plugin.Icon{})
	if len(out.Items) != 2 {
		t.Fatalf("rows without a ref must be skipped: %#v", out.Items)
	}
	if out.Items[0].Key != "tbl:s.t" || out.Items[0].Label != "s.t" || !out.Items[0].Leaf {
		t.Fatalf("unexpected leaf: %#v", out.Items[0])
	}
	if out.Items[1].Label != "u" {
		t.Fatalf("nil scope must not prefix: %#v", out.Items[1])
	}
	if got := ScopedLeaves(page, "tbl", "name", "", plugin.Icon{}); got.Items[0].Label != "t" {
		t.Fatalf("empty scope key must not prefix: %#v", got.Items[0])
	}
}

func TestScopedBranches(t *testing.T) {
	ref := plugin.ResourceIdentity{Kind: "schema", Name: "s", UID: "db:s"}
	page := plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{{"name": "s", "database": "db", "ref": ref}, {"name": "x"}}}
	out := ScopedBranches(page, "schema:", "name", "database", "schema", plugin.Icon{}, "x.relations.tree")
	if len(out.Items) != 1 {
		t.Fatalf("rows without a ref must be skipped: %#v", out.Items)
	}
	n := out.Items[0]
	if n.Key != "schema:db:s" || n.Label != "s" || n.ChildrenSource.Params["database"] != "db" || n.ChildrenSource.Params["schema"] != "s" {
		t.Fatalf("unexpected branch: %#v", n)
	}
}
