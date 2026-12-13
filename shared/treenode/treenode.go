// Package treenode turns listing rows into resource-tree nodes.
package treenode

import (
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Leaves makes one leaf per row, named by its "name" cell, that opens the
// resource of kind with that name. Keys are keyPrefix plus the name.
func Leaves[R ~map[string]any](rows []R, kind, keyPrefix string, icon plugin.Icon) []plugin.TreeNode {
	nodes := make([]plugin.TreeNode, 0, len(rows))
	for _, item := range rows {
		name := fmt.Sprint(item["name"])
		ref := plugin.ResourceIdentity{Kind: kind, Name: name, UID: name}
		nodes = append(nodes, plugin.TreeNode{Key: keyPrefix + name, Label: name, Icon: icon, Ref: &ref, Leaf: true})
	}
	return nodes
}
