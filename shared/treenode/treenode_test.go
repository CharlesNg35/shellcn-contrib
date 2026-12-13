package treenode

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestLeaves(t *testing.T) {
	icon := plugin.Icon{Type: plugin.IconLucide, Value: "table-2"}
	nodes := Leaves([]plugin.TableRow{{"name": "orders"}, {"name": 7}}, "table", "table:", icon)
	if len(nodes) != 2 {
		t.Fatalf("nodes = %+v", nodes)
	}
	n := nodes[0]
	if n.Key != "table:orders" || n.Label != "orders" || !n.Leaf || n.Icon != icon || n.Ref.Kind != "table" || n.Ref.UID != "orders" {
		t.Fatalf("node = %+v", n)
	}
	if nodes[1].Label != "7" {
		t.Fatalf("non-string name = %+v", nodes[1])
	}
	if got := Leaves[plugin.TableRow](nil, "table", "table:", icon); got == nil || len(got) != 0 {
		t.Fatalf("empty rows must give an empty, non-nil slice: %#v", got)
	}
}
