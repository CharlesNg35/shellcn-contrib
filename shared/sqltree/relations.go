package sqltree

import "github.com/charlesng35/shellcn/sdk/plugin"

// RelationLeaves renders one paged listing of tables and views as leaves
// labelled by name, keeping the listing's cursor, so a single cursor walks
// both kinds.
func RelationLeaves(page plugin.Page[plugin.TableRow], tableIcon, viewIcon plugin.Icon) plugin.Page[plugin.TreeNode] {
	return Nodes(page, func(r plugin.TableRow) (plugin.TreeNode, bool) {
		ref, ok := Ref(r)
		icon := tableIcon
		if ref.Kind == "view" {
			icon = viewIcon
		}
		return Leaf(ref, ref.Name, icon), ok
	})
}
