package sqlplugin

import (
	"github.com/charlesng35/shellcn-contrib/shared/lucide"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// QueryEditor is the SQL editor of the plugin called name, opened on initial.
func QueryEditor(name, initial string) plugin.QueryEditorConfig {
	return plugin.QueryEditorConfig{
		Language:          "sql",
		Label:             "SQL",
		ExecuteLabel:      "Run query",
		CancelLabel:       "Cancel query",
		RunningLabel:      "Running...",
		EmptyText:         "Run a query to see results.",
		InitialQuery:      initial,
		CancelRouteID:     name + ".query.cancel",
		CompletionRouteID: name + ".completion",
		Exportable:        true,
	}
}

// QueryPanel is a detail tab holding the plugin's query editor stream.
func QueryPanel(key, name string, params map[string]string, editor plugin.QueryEditorConfig) plugin.Panel {
	return plugin.Panel{Key: key, Label: "SQL", Icon: lucide.Icon("square-terminal"), Type: plugin.PanelQueryEditor, Source: &plugin.DataSource{RouteID: name + ".query", Method: plugin.MethodWS, Params: params}, Config: editor}
}

// DataGrid is the editable data grid of a table addressed by params.
func DataGrid(name string, params map[string]string) plugin.TableConfig {
	return plugin.TableConfig{
		Editable:      true,
		StagedEdits:   true,
		Exportable:    true,
		EmptyText:     "No rows.",
		Insert:        &plugin.DataSource{RouteID: name + ".table.row.insert", Method: plugin.MethodPost, Params: params},
		Update:        &plugin.DataSource{RouteID: name + ".table.row.update", Method: plugin.MethodPatch, Params: params},
		Delete:        &plugin.DataSource{RouteID: name + ".table.row.delete", Method: plugin.MethodDelete, Params: params},
		ColumnsSource: &plugin.DataSource{RouteID: name + ".table.columns", Params: params},
	}
}
