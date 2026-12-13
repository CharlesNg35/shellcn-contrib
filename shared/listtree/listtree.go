// Package listtree builds resource-tree handlers on top of list handlers and
// the named rows those lists page.
package listtree

import (
	"fmt"

	"github.com/charlesng35/shellcn-contrib/shared/treenode"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type row = plugin.TableRow

// Page turns every row of page into a node, keeping the page's cursor and total.
func Page(page plugin.Page[row], node func(row) plugin.TreeNode) plugin.Page[plugin.TreeNode] {
	nodes := make([]plugin.TreeNode, 0, len(page.Items))
	for _, item := range page.Items {
		nodes = append(nodes, node(item))
	}
	return withNodes(page, nodes)
}

// PageLeaves turns page into treenode.Leaves, keeping its cursor and total.
func PageLeaves(page plugin.Page[row], kind, keyPrefix string, icon plugin.Icon) plugin.Page[plugin.TreeNode] {
	return withNodes(page, treenode.Leaves(page.Items, kind, keyPrefix, icon))
}

// Nodes is a tree handler that runs list, which must return a
// plugin.Page[plugin.TableRow], and turns each row into a node.
func Nodes(list plugin.Handler, node func(row) plugin.TreeNode) plugin.Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		page, err := listPage(rc, list)
		if err != nil {
			return nil, err
		}
		return Page(page, node), nil
	}
}

// Leaves is a tree handler that runs list and returns its PageLeaves.
func Leaves(list plugin.Handler, kind, keyPrefix string, icon plugin.Icon) plugin.Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		page, err := listPage(rc, list)
		if err != nil {
			return nil, err
		}
		return PageLeaves(page, kind, keyPrefix, icon), nil
	}
}

func listPage(rc *plugin.RequestContext, list plugin.Handler) (plugin.Page[row], error) {
	res, err := list(rc)
	if err != nil {
		return plugin.Page[row]{}, err
	}
	page, ok := res.(plugin.Page[row])
	if !ok {
		return plugin.Page[row]{}, fmt.Errorf("%w: tree source returned %T, not a row page", plugin.ErrUnavailable, res)
	}
	return page, nil
}

func withNodes(page plugin.Page[row], nodes []plugin.TreeNode) plugin.Page[plugin.TreeNode] {
	return plugin.Page[plugin.TreeNode]{Items: nodes, NextCursor: page.NextCursor, Total: page.Total}
}

// Leaf is a leaf node keyed kind:uid that opens the resource of kind.
func Leaf(kind, uid, label string, icon plugin.Icon) plugin.TreeNode {
	ref := plugin.ResourceIdentity{Kind: kind, Name: label, UID: uid}
	return plugin.TreeNode{Key: kind + ":" + uid, Label: label, Icon: icon, Ref: &ref, Leaf: true}
}

// Named makes one row per name, each referencing the resource of kind.
func Named(names []string, kind string) []plugin.TableRow {
	rows := make([]row, 0, len(names))
	for _, name := range names {
		rows = append(rows, row{"name": name, "ref": Ref(kind, name)})
	}
	return rows
}

// WithRefs copies rows, adding to each a reference to the resource of kind
// named by its "name" cell.
func WithRefs(rows []plugin.TableRow, kind string) []plugin.TableRow {
	out := make([]row, 0, len(rows))
	for _, item := range rows {
		next := make(row, len(item)+1)
		for k, v := range item {
			next[k] = v
		}
		next["ref"] = Ref(kind, fmt.Sprint(item["name"]))
		out = append(out, next)
	}
	return out
}

// Ref references the resource of kind whose name is also its UID.
func Ref(kind, name string) plugin.ResourceIdentity {
	return plugin.ResourceIdentity{Kind: kind, Name: name, UID: name}
}
