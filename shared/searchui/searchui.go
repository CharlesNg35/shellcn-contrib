// Package searchui declares manifest resources shared by search-engine
// plugins.
package searchui

import "github.com/charlesng35/shellcn/sdk/plugin"

// DocumentResource describes a plugin's "document" resource. The plugin
// serves documents.list, document.read, document.update, and document.delete
// routes under RouteID.
type DocumentResource struct {
	RouteID func(suffix string) string
	Columns []plugin.Column
	Params  func() map[string]string
	// SaveMethod is the method of document.update.
	SaveMethod plugin.Method
	// RefreshField names the field of the update response the editor reloads
	// from, if any.
	RefreshField string
}

// Documents is the document resource: a raw JSON view and a JSON editor.
func Documents(d DocumentResource) plugin.ResourceType {
	icon := func(name string) plugin.Icon { return plugin.Icon{Type: plugin.IconLucide, Value: name} }
	return plugin.ResourceType{
		Kind: "document", Title: "Documents", List: plugin.DataSource{RouteID: d.RouteID("documents.list")},
		Columns: d.Columns,
		Actions: plugin.ResourceActions{
			Row:    []string{d.RouteID("document.delete")},
			Detail: []string{d.RouteID("document.delete")},
		},
		Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.namespace}/${resource.name}"}, DefaultTab: "editor", Tabs: []plugin.Panel{
			{Key: "document", Label: "Document", Icon: icon("file-json"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: d.RouteID("document.read"), Params: d.Params()}},
			{Key: "editor", Label: "Editor", Icon: icon("code"), Type: plugin.PanelCodeEditor, Source: &plugin.DataSource{RouteID: d.RouteID("document.read"), Params: d.Params()}, Config: plugin.CodeEditorConfig{
				Language: "json", SaveRouteID: d.RouteID("document.update"), SaveMethod: d.SaveMethod, SaveParams: d.Params(), RefreshField: d.RefreshField,
			}},
		}},
	}
}
