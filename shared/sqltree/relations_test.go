package sqltree

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestRelationLeaves(t *testing.T) {
	page := plugin.Page[plugin.TableRow]{Items: []plugin.TableRow{
		{"ref": plugin.ResourceIdentity{Kind: "table", Name: "t", UID: "c.s.t"}},
		{"ref": plugin.ResourceIdentity{Kind: "view", Name: "v", UID: "c.s.v"}},
		{"name": "orphan"},
	}, NextCursor: "n"}
	out := RelationLeaves(page, plugin.Icon{Value: "table"}, plugin.Icon{Value: "view"})
	if len(out.Items) != 2 || out.NextCursor != "n" {
		t.Fatalf("leaves %+v", out)
	}
	table, view := out.Items[0], out.Items[1]
	if table.Key != "table:c.s.t" || table.Label != "t" || table.Icon.Value != "table" || !table.Leaf {
		t.Fatalf("table leaf %+v", table)
	}
	if view.Key != "view:c.s.v" || view.Icon.Value != "view" {
		t.Fatalf("view leaf %+v", view)
	}
}
