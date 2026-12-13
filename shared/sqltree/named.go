package sqltree

import (
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// NamedBranches makes one expandable node per row, named by its "name" cell,
// that opens the kind resource of that name and expands into routeID's tree
// with the name passed as param. Keys are keyPrefix plus the name.
func NamedBranches(page plugin.Page[plugin.TableRow], kind, keyPrefix string, icon plugin.Icon, routeID, param string) plugin.Page[plugin.TreeNode] {
	return Nodes(page, func(r plugin.TableRow) (plugin.TreeNode, bool) {
		name := fmt.Sprint(r["name"])
		ref := plugin.ResourceIdentity{Kind: kind, Name: name, UID: name}
		return Branch(keyPrefix+name, name, icon, ref, routeID, map[string]string{param: name}), true
	})
}

// ScopedLeaves makes a leaf per row that carries a resource identity, keyed
// kind:uid and labelled by its labelKey cell, prefixed with its scopeKey cell
// (e.g. the schema) when that is set.
func ScopedLeaves(page plugin.Page[plugin.TableRow], kind, labelKey, scopeKey string, icon plugin.Icon) plugin.Page[plugin.TreeNode] {
	return Nodes(page, func(r plugin.TableRow) (plugin.TreeNode, bool) {
		ref, ok := Ref(r)
		label := fmt.Sprint(r[labelKey])
		if scope := fmt.Sprint(r[scopeKey]); scopeKey != "" && scope != "" && scope != "<nil>" {
			label = scope + "." + label
		}
		node := Leaf(ref, label, icon)
		node.Key = kind + ":" + ref.UID
		return node, ok
	})
}

// ScopedBranches makes one expandable node per row that carries a resource
// identity, keyed keyPrefix plus its uid and labelled by its nameKey cell. It
// expands into routeID's tree with the row's scopeKey cell and its name passed
// as the scopeKey and nameParam params.
func ScopedBranches(page plugin.Page[plugin.TableRow], keyPrefix, nameKey, scopeKey, nameParam string, icon plugin.Icon, routeID string) plugin.Page[plugin.TreeNode] {
	return Nodes(page, func(r plugin.TableRow) (plugin.TreeNode, bool) {
		ref, ok := Ref(r)
		name := fmt.Sprint(r[nameKey])
		params := map[string]string{scopeKey: fmt.Sprint(r[scopeKey]), nameParam: name}
		return Branch(keyPrefix+ref.UID, name, icon, ref, routeID, params), ok
	})
}
