package sqltree

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestPageOf(t *testing.T) {
	if _, err := PageOf(nil, plugin.ErrNotFound); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatal("listing error passes through")
	}
	if _, err := PageOf("nope", nil); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatal("unexpected result type is unavailable")
	}
	if page, err := PageOf(plugin.Page[plugin.TableRow]{NextCursor: "2"}, nil); err != nil || page.NextCursor != "2" {
		t.Fatalf("page %+v, %v", page, err)
	}
}

func TestNodesAndRelations(t *testing.T) {
	ref := plugin.ResourceIdentity{Kind: "table", Name: "t", UID: "db.t"}
	view := plugin.ResourceIdentity{Kind: "view", Name: "v", UID: "db.v"}
	total := 3
	page := plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{{"ref": ref, "name": "t"}, {"name": "orphan"}}, NextCursor: "c", Total: &total}
	nodes := Nodes(page, func(r plugin.TableRow) (plugin.TreeNode, bool) {
		ref, ok := Ref(r)
		return Leaf(ref, "x", plugin.Icon{}), ok
	})
	if len(nodes.Items) != 1 || nodes.Items[0].Key != "table:db.t" || !nodes.Items[0].Leaf || nodes.NextCursor != "c" || nodes.Total != &total {
		t.Fatalf("nodes %+v", nodes)
	}
	rel := Relations(page, plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{{"ref": view, "name": "v"}}}, plugin.Icon{Value: "t"}, plugin.Icon{Value: "v"})
	if len(rel.Items) != 2 || rel.Items[0].Label != "t" || rel.Items[1].Icon.Value != "v" || *rel.Total != 2 {
		t.Fatalf("relations %+v", rel)
	}
	b := Branch("db:x", "x", plugin.Icon{}, plugin.ResourceIdentity{Kind: "database"}, "p.tree", map[string]string{"database": "x"})
	if b.Leaf || b.ChildrenSource.RouteID != "p.tree" || b.Ref.Kind != "database" {
		t.Fatalf("branch %+v", b)
	}
}

func TestRelationsOf(t *testing.T) {
	list := func(kind string) func(*plugin.RequestContext) (any, error) {
		return func(*plugin.RequestContext) (any, error) {
			return plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{{"name": kind, "ref": plugin.ResourceIdentity{Kind: kind, UID: kind}}}}, nil
		}
	}
	res, err := RelationsOf(nil, list("table"), list("view"), plugin.Icon{}, plugin.Icon{})
	if err != nil || len(res.(plugin.Page[plugin.TreeNode]).Items) != 2 {
		t.Fatalf("RelationsOf = %v, %v", res, err)
	}
	failing := func(*plugin.RequestContext) (any, error) { return nil, plugin.ErrUnavailable }
	if _, err := RelationsOf(nil, list("table"), failing, plugin.Icon{}, plugin.Icon{}); err == nil {
		t.Fatal("a failing listing must fail the tree")
	}
}
