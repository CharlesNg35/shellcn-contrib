// Package vectorui declares manifest resources shared by vector-database
// plugins.
package vectorui

import "github.com/charlesng35/shellcn/sdk/plugin"

// Records describes a plugin's embedded-record resource. For Kind "record"
// the plugin serves records.list, record.read, record.neighbors, and
// record.delete routes under RouteID.
type Records struct {
	Kind, Title string
	RouteID     func(suffix string) string
	Columns     []plugin.Column
	Params      func() map[string]string
	Detail      plugin.ObjectDetailConfig
	Neighbors   plugin.TableConfig
}

// RecordResource is the record resource: its detail and its nearest
// neighbors.
func RecordResource(r Records) plugin.ResourceType {
	icon := func(name string) plugin.Icon { return plugin.Icon{Type: plugin.IconLucide, Value: name} }
	return plugin.ResourceType{
		Kind: r.Kind, Title: r.Title,
		List:    plugin.DataSource{RouteID: r.RouteID(r.Kind + "s.list")},
		Columns: r.Columns,
		Actions: plugin.ResourceActions{
			Row:    []string{r.RouteID(r.Kind + ".delete")},
			Detail: []string{r.RouteID(r.Kind + ".delete")},
		},
		Detail: plugin.DetailView{
			Header:     plugin.HeaderSpec{Title: "${resource.name}"},
			DefaultTab: "overview",
			Tabs: []plugin.Panel{
				{
					Key: "overview", Label: "Record", Icon: icon("file-text"), Type: plugin.PanelObjectDetail,
					Source: &plugin.DataSource{RouteID: r.RouteID(r.Kind + ".read"), Params: r.Params()}, Config: r.Detail,
				},
				{
					Key: "neighbors", Label: "Nearest neighbors", Icon: icon("radar"), Type: plugin.PanelTable,
					Source: &plugin.DataSource{RouteID: r.RouteID(r.Kind + ".neighbors"), Params: r.Params()}, Config: r.Neighbors,
				},
			},
		},
	}
}
