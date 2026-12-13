package listtree

import (
	"context"
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var icon = plugin.Icon{Type: plugin.IconLucide, Value: "tag"}

func rc() *plugin.RequestContext {
	return plugin.NewRequestContext(context.Background(), plugin.User{ID: "u"}, nil, nil, nil, nil)
}

func list(rows ...row) plugin.Handler {
	return func(*plugin.RequestContext) (any, error) {
		total := len(rows)
		return plugin.Page[row]{Items: rows, NextCursor: "2", Total: &total}, nil
	}
}

func TestLeaves(t *testing.T) {
	res, err := Leaves(list(row{"name": "a"}, row{"name": "b"}), "label", "label:", icon)(rc())
	if err != nil {
		t.Fatal(err)
	}
	page := res.(plugin.Page[plugin.TreeNode])
	if len(page.Items) != 2 || page.Items[1].Key != "label:b" || !page.Items[0].Leaf || page.NextCursor != "2" || *page.Total != 2 {
		t.Fatalf("page = %+v", page)
	}
}

func TestNodes(t *testing.T) {
	res, err := Nodes(list(row{"uid": "1", "title": "x"}), func(r row) plugin.TreeNode {
		return Leaf("alert", r["uid"].(string), r["title"].(string), icon)
	})(rc())
	if err != nil {
		t.Fatal(err)
	}
	n := res.(plugin.Page[plugin.TreeNode]).Items[0]
	if n.Key != "alert:1" || n.Label != "x" || n.Ref.Kind != "alert" || n.Ref.UID != "1" || n.Ref.Name != "x" || !n.Leaf {
		t.Fatalf("node = %+v", n)
	}
}

func TestNodesRejectsBadSources(t *testing.T) {
	boom := errors.New("boom")
	if _, err := Leaves(func(*plugin.RequestContext) (any, error) { return nil, boom }, "k", "k:", icon)(rc()); !errors.Is(err, boom) {
		t.Fatalf("list error = %v", err)
	}
	if _, err := Leaves(func(*plugin.RequestContext) (any, error) { return "x", nil }, "k", "k:", icon)(rc()); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("bad page error = %v", err)
	}
}

func TestNamedAndWithRefs(t *testing.T) {
	rows := Named([]string{"svc"}, "service")
	if rows[0]["name"] != "svc" || rows[0]["ref"] != Ref("service", "svc") {
		t.Fatalf("named = %+v", rows)
	}
	src := []row{{"name": "health", "description": "d"}}
	out := WithRefs(src, "status")
	if out[0]["ref"] != (plugin.ResourceIdentity{Kind: "status", Name: "health", UID: "health"}) || out[0]["description"] != "d" {
		t.Fatalf("with refs = %+v", out)
	}
	if _, ok := src[0]["ref"]; ok {
		t.Fatal("WithRefs must not modify its input")
	}
}
