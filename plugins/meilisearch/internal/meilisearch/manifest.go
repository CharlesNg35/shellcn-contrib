package meilisearch

import (
	"github.com/charlesng35/shellcn-contrib/shared/lucide"
	"github.com/charlesng35/shellcn-contrib/shared/searchui"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// taskStatusSeverities colors a task's status badge by value.
var taskStatusSeverities = map[string]plugin.Severity{
	"succeeded":  plugin.SeveritySuccess,
	"enqueued":   plugin.SeverityInfo,
	"processing": plugin.SeverityWarn,
	"failed":     plugin.SeverityDanger,
	"canceled":   plugin.SeveritySecondary,
}

func rid(suffix string) string { return "meilisearch." + suffix }

func objectDetailConfig() plugin.ObjectDetailConfig {
	return plugin.ObjectDetailConfig{RawToggle: true}
}

func keyDetailConfig() plugin.ObjectDetailConfig {
	return plugin.ObjectDetailConfig{RawToggle: true, Sections: []plugin.ObjectDetailSection{
		{Title: "Key", Fields: []plugin.ObjectDetailField{
			{Key: "name", Label: "Name"},
			{Key: "uid", Label: "UID", Copy: true},
			{Key: "description", Label: "Description"},
			{Key: "key", Label: "Key", Redacted: true, Reveal: rid("key.reveal")},
		}},
		{Title: "Access", Fields: []plugin.ObjectDetailField{
			{Key: "actions", Label: "Actions", Type: plugin.ColumnJSON},
			{Key: "indexes", Label: "Indexes", Type: plugin.ColumnJSON},
			{Key: "expiresAt", Label: "Expires", Type: plugin.ColumnDateTime},
			{Key: "createdAt", Label: "Created", Type: plugin.ColumnDateTime},
			{Key: "updatedAt", Label: "Updated", Type: plugin.ColumnDateTime},
		}},
	}}
}

func tree() []plugin.TreeGroup {
	return []plugin.TreeGroup{
		{Key: "indexes", Label: "Indexes", Icon: lucide.Icon("database"), Source: plugin.DataSource{RouteID: rid("indexes.tree")}, ResourceKind: "index"},
		{Key: "tasks", Label: "Tasks", Icon: lucide.Icon("list-checks"), ResourceKind: "task"},
		{Key: "keys", Label: "API keys", Icon: lucide.Icon("key-round"), Source: plugin.DataSource{RouteID: rid("keys.tree")}, ResourceKind: "key"},
	}
}

func resources() []plugin.ResourceType {
	return []plugin.ResourceType{
		{
			Kind: "index", Title: "Indexes", List: plugin.DataSource{RouteID: rid("indexes.list")},
			Columns: indexColumns(),
			Actions: plugin.ResourceActions{
				Toolbar: []string{rid("index.create"), rid("dump.create"), rid("snapshot.create")},
				Row:     []string{rid("index.delete")},
				Detail: []string{
					rid("settings.update"), rid("index.update"), rid("documents.delete_all"), rid("index.delete"),
				},
			},
			Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.name}"}, Tabs: []plugin.Panel{
				{Key: "overview", Label: "Overview", Icon: lucide.Icon("info"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid("index.overview"), Params: indexParams()}, Config: objectDetailConfig()},
				{Key: "documents", Label: "Documents", Icon: lucide.Icon("file-json"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: rid("documents.list"), Params: indexParams()}, Config: plugin.TableConfig{Columns: documentColumns(), ActionIDs: []string{rid("document.upsert")}, RowActionIDs: []string{rid("document.delete")}, Exportable: true}},
				{Key: "search", Label: "Search", Icon: lucide.Icon("search"), Type: plugin.PanelQueryEditor, Source: &plugin.DataSource{RouteID: rid("search.query"), Method: plugin.MethodWS, Params: indexParams()}, Config: searchConfig()},
				{Key: "settings", Label: "Settings", Icon: lucide.Icon("settings"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: rid("settings.read"), Params: indexParams()}},
				{Key: "stats", Label: "Stats", Icon: lucide.Icon("chart-column"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid("index.stats"), Params: indexParams()}, Config: objectDetailConfig()},
				{Key: "tasks", Label: "Tasks", Icon: lucide.Icon("list-checks"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: rid("tasks.list"), Params: indexParams()}, Config: plugin.TableConfig{Columns: taskColumns(), RowActionIDs: []string{rid("task.cancel"), rid("task.delete")}, Exportable: true}},
			}},
		},
		searchui.Documents(searchui.DocumentResource{RouteID: rid, Columns: documentColumns(), Params: documentParams, SaveMethod: plugin.MethodPut}),
		{
			Kind: "task", Title: "Tasks", List: plugin.DataSource{RouteID: rid("tasks.list")},
			Columns: taskColumns(),
			Actions: plugin.ResourceActions{
				Row:    []string{rid("task.delete")},
				Detail: []string{rid("task.cancel"), rid("task.delete")},
			},
			Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "Task ${resource.name}", StatusField: "status", Severities: taskStatusSeverities}, Tabs: []plugin.Panel{
				{Key: "overview", Label: "Overview", Icon: lucide.Icon("info"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid("task.read"), Params: taskParams()}, Config: objectDetailConfig()},
			}},
		},
		{
			Kind: "key", Title: "API keys", List: plugin.DataSource{RouteID: rid("keys.list")},
			Columns: keyColumns(),
			Actions: plugin.ResourceActions{
				Toolbar: []string{rid("key.create")},
				Row:     []string{rid("key.delete")},
				Detail:  []string{rid("key.update"), rid("key.delete")},
			},
			Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.name}"}, Tabs: []plugin.Panel{
				{Key: "overview", Label: "Overview", Icon: lucide.Icon("key-round"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid("key.read"), Params: keyParams()}, Config: keyDetailConfig()},
			}},
		},
	}
}

func actions() []plugin.Action {
	return []plugin.Action{
		{ID: rid("index.create"), Label: "Create index", Icon: lucide.Icon("plus"), RouteID: rid("index.create")},
		{ID: rid("index.update"), Label: "Update primary key", Icon: lucide.Icon("key"), RouteID: rid("index.update"), Params: indexParams(), Confirm: true, ConfirmText: "Update this index primary key?"},
		{ID: rid("index.delete"), Label: "Delete", Icon: lucide.Icon("trash-2"), RouteID: rid("index.delete"), Params: indexParams(), Target: "index ${resource.name}", Confirm: true, ConfirmText: "Delete this index and its documents?", Bulk: true},
		{ID: rid("settings.update"), Label: "Update settings", Icon: lucide.Icon("settings"), RouteID: rid("settings.read"), Params: indexParams(), Open: plugin.OpenDialog, Panel: plugin.PanelCodeEditor, Config: plugin.CodeEditorConfig{Language: "json", SaveRouteID: rid("settings.update"), SaveMethod: plugin.MethodPatch, SaveParams: indexParams(), SaveBodyKey: "settings"}},
		{ID: rid("document.upsert"), Label: "Upsert document", Icon: lucide.Icon("plus"), RouteID: rid("document.upsert"), Params: indexParams(), Open: plugin.OpenDialog, Panel: plugin.PanelCodeEditor, Config: plugin.CodeEditorConfig{Language: "json", InitialContent: "{\n  \"id\": \"example\"\n}", SaveRouteID: rid("document.upsert"), SaveMethod: plugin.MethodPut, SaveParams: indexParams(), SaveBodyKey: "document"}},
		{ID: rid("document.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("document.delete"), Params: documentParams(), Target: "document ${resource.name} in ${resource.namespace}", Confirm: true, ConfirmText: "Delete this document?", Bulk: true},
		{ID: rid("documents.delete_all"), Label: "Delete all documents", Icon: lucide.Icon("eraser"), RouteID: rid("documents.delete_all"), Params: indexParams(), Target: "all documents in ${resource.name}", Confirm: true, ConfirmText: "Delete every document in this index? The index and its settings are kept."},
		{ID: rid("task.cancel"), Label: "Cancel", Icon: lucide.Icon("ban"), RouteID: rid("task.cancel"), Params: taskParams(), Target: "task ${resource.name}", Confirm: true, ConfirmText: "Cancel matching enqueued or processing tasks?", EnabledWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "status", Op: plugin.OpIn, Value: []string{"enqueued", "processing"}}}}, Bulk: true},
		{ID: rid("task.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("task.delete"), Params: taskParams(), Target: "task ${resource.name}", Confirm: true, ConfirmText: "Delete this finished task from history?", EnabledWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "status", Op: plugin.OpIn, Value: []string{"succeeded", "failed", "canceled"}}}}, Bulk: true},
		{ID: rid("key.create"), Label: "Create key", Icon: lucide.Icon("plus"), RouteID: rid("key.create"), Confirm: true, ConfirmText: "Create an API key with these actions and indexes?"},
		{ID: rid("key.update"), Label: "Edit", Icon: lucide.Icon("pencil"), RouteID: rid("key.update"), Params: keyParams()},
		{ID: rid("key.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("key.delete"), Params: keyParams(), Target: "API key ${record.name} (${resource.name})", Confirm: true, ConfirmText: "Delete this API key? Clients using it lose access immediately.", Bulk: true},
		{ID: rid("dump.create"), Label: "Create dump", Icon: lucide.Icon("archive"), RouteID: rid("dump.create"), Confirm: true, ConfirmText: "Create a Meilisearch dump?"},
		{ID: rid("snapshot.create"), Label: "Create snapshot", Icon: lucide.Icon("camera"), RouteID: rid("snapshot.create"), Confirm: true, ConfirmText: "Create a Meilisearch snapshot?"},
	}
}

func searchConfig() plugin.QueryEditorConfig {
	return plugin.QueryEditorConfig{
		Language:          "json",
		Label:             "Meilisearch query",
		ExecuteLabel:      "Search",
		RunningLabel:      "Searching...",
		EmptyText:         "Run a Meilisearch JSON search to see hits.",
		InitialQuery:      `{"q":"","limit":50}`,
		CompletionRouteID: rid("completion"),
		Exportable:        true,
	}
}

func indexParams() map[string]string { return map[string]string{"index": "${resource.name}"} }
func taskParams() map[string]string  { return map[string]string{"task": "${resource.name}"} }
func keyParams() map[string]string   { return map[string]string{"key": "${resource.name}"} }
func documentParams() map[string]string {
	return map[string]string{"index": "${resource.namespace}", "id": "${resource.name}"}
}

func indexColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "uid", Label: "Index", Sortable: true},
		{Key: "primaryKey", Label: "Primary key", Sortable: true},
		{Key: "numberOfDocuments", Label: "Documents", Type: plugin.ColumnNumber, Sortable: true},
		{Key: "isIndexing", Label: "Indexing", Type: plugin.ColumnBool},
		{Key: "createdAt", Label: "Created", Type: plugin.ColumnRelativeTime, Sortable: true},
		{Key: "updatedAt", Label: "Updated", Type: plugin.ColumnRelativeTime, Sortable: true},
	}
}

func documentColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "_id", Label: "ID", Sortable: true},
		{Key: "_index", Label: "Index", Sortable: true},
		{Key: "_source", Label: "Document", Type: plugin.ColumnJSON},
	}
}

func taskColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "uid", Label: "UID", Type: plugin.ColumnNumber, Sortable: true},
		{Key: "status", Label: "Status", Type: plugin.ColumnBadge, Sortable: true, Severities: taskStatusSeverities},
		{Key: "type", Label: "Type", Sortable: true},
		{Key: "indexUid", Label: "Index", Sortable: true},
		{Key: "duration", Label: "Duration"},
		{Key: "enqueuedAt", Label: "Enqueued", Type: plugin.ColumnRelativeTime, Sortable: true},
		{Key: "startedAt", Label: "Started", Type: plugin.ColumnRelativeTime},
		{Key: "finishedAt", Label: "Finished", Type: plugin.ColumnRelativeTime},
	}
}

func keyColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "uid", Label: "UID", Sortable: true},
		{Key: "name", Label: "Name", Sortable: true},
		{Key: "description", Label: "Description"},
		{Key: "actions", Label: "Actions", Type: plugin.ColumnJSON},
		{Key: "indexes", Label: "Indexes", Type: plugin.ColumnJSON},
		{Key: "expiresAt", Label: "Expires", Type: plugin.ColumnDateTime, Sortable: true},
	}
}
