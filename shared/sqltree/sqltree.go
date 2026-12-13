// Package sqltree builds resource-tree pages from database listing pages.
package sqltree

import (
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// RefField is the listing cell that holds a row's resource identity.
const RefField = "ref"

// PageOf returns a listing handler's result as a row page.
func PageOf(res any, err error) (plugin.Page[plugin.TableRow], error) {
	if err != nil {
		return plugin.Page[plugin.TableRow]{}, err
	}
	page, ok := res.(plugin.Page[plugin.TableRow])
	if !ok {
		return plugin.Page[plugin.TableRow]{}, fmt.Errorf("%w: listing returned an unexpected result", plugin.ErrUnavailable)
	}
	return page, nil
}

// Ref returns the resource identity a listing row carries.
func Ref(r plugin.TableRow) (plugin.ResourceIdentity, bool) {
	ref, ok := r[RefField].(plugin.ResourceIdentity)
	return ref, ok && ref.Kind != ""
}

// Nodes maps each row to a node, skipping rows node rejects; the page's cursor
// and total carry over.
func Nodes(page plugin.Page[plugin.TableRow], node func(plugin.TableRow) (plugin.TreeNode, bool)) plugin.Page[plugin.TreeNode] {
	nodes := make([]plugin.TreeNode, 0, len(page.Items))
	for _, r := range page.Items {
		if n, ok := node(r); ok {
			nodes = append(nodes, n)
		}
	}
	return plugin.Page[plugin.TreeNode]{Items: nodes, NextCursor: page.NextCursor, Total: page.Total}
}

// Leaf is a node that opens ref.
func Leaf(ref plugin.ResourceIdentity, label string, icon plugin.Icon) plugin.TreeNode {
	return plugin.TreeNode{Key: ref.Kind + ":" + ref.UID, Label: label, Icon: icon, Ref: &ref, Leaf: true}
}

// Branch is a node that opens ref and expands into routeID's tree.
func Branch(key, label string, icon plugin.Icon, ref plugin.ResourceIdentity, routeID string, params map[string]string) plugin.TreeNode {
	return plugin.TreeNode{Key: key, Label: label, Icon: icon, Ref: &ref, ChildrenSource: &plugin.DataSource{RouteID: routeID, Params: params}}
}

// Relations lists tables then views as leaves labelled by their "name" cell.
func Relations(tables, views plugin.Page[plugin.TableRow], tableIcon, viewIcon plugin.Icon) plugin.Page[plugin.TreeNode] {
	nodes := []plugin.TreeNode{}
	for _, part := range []struct {
		rows []plugin.TableRow
		icon plugin.Icon
	}{{tables.Items, tableIcon}, {views.Items, viewIcon}} {
		for _, r := range part.rows {
			if ref, ok := Ref(r); ok {
				nodes = append(nodes, Leaf(ref, fmt.Sprint(r["name"]), part.icon))
			}
		}
	}
	total := len(nodes)
	return plugin.Page[plugin.TreeNode]{Items: nodes, Total: &total}
}

// RelationsOf loads the table and view listings and renders both as leaves.
func RelationsOf(rc *plugin.RequestContext, tables, views func(*plugin.RequestContext) (any, error), tableIcon, viewIcon plugin.Icon) (any, error) {
	t, err := PageOf(tables(rc))
	if err != nil {
		return nil, err
	}
	v, err := PageOf(views(rc))
	if err != nil {
		return nil, err
	}
	return Relations(t, v, tableIcon, viewIcon), nil
}
