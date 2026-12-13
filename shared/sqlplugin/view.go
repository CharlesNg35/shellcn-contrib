package sqlplugin

import (
	"github.com/charlesng35/shellcn-contrib/shared/lucide"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ViewResource is a database view served by the plugin's <name>.views.list,
// <name>.view.rows, <name>.view.definition and <name>.view.drop routes.
type ViewResource struct {
	Name    string
	Columns []plugin.Column
	Header  string
	Params  map[string]string
	Query   plugin.Panel
}

// Resource returns the resource type.
func (v ViewResource) Resource() plugin.ResourceType {
	drop := []string{v.Name + ".view.drop"}
	return plugin.ResourceType{
		Kind: "view", Title: "Views",
		List: plugin.DataSource{RouteID: v.Name + ".views.list"}, Columns: v.Columns,
		Actions: plugin.ResourceActions{Row: drop, Detail: drop},
		Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: v.Header}, Tabs: []plugin.Panel{
			{Key: "data", Label: "Data", Icon: lucide.Icon("table-properties"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: v.Name + ".view.rows", Params: v.Params}},
			{Key: "definition", Label: "Definition", Icon: lucide.Icon("code"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: v.Name + ".view.definition", Params: v.Params}},
			v.Query,
		}},
	}
}
