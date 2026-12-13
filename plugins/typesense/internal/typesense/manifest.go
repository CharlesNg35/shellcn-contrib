package typesense

import (
	"github.com/charlesng35/shellcn-contrib/shared/lucide"
	"github.com/charlesng35/shellcn-contrib/shared/searchui"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

func rid(suffix string) string { return "typesense." + suffix }

func objectDetailConfig() plugin.ObjectDetailConfig {
	return plugin.ObjectDetailConfig{RawToggle: true}
}

func tree() []plugin.TreeGroup {
	return []plugin.TreeGroup{
		{Key: "collections", Label: "Collections", Icon: lucide.Icon("database"), Source: plugin.DataSource{RouteID: rid("collections.tree")}, ResourceKind: "collection"},
		{Key: "aliases", Label: "Aliases", Icon: lucide.Icon("tag"), Source: plugin.DataSource{RouteID: rid("aliases.tree")}, ResourceKind: "alias"},
		{Key: "keys", Label: "API keys", Icon: lucide.Icon("key-round"), Source: plugin.DataSource{RouteID: rid("keys.tree")}, ResourceKind: "key"},
	}
}

func resources() []plugin.ResourceType {
	return []plugin.ResourceType{
		{
			Kind: "collection", Title: "Collections", List: plugin.DataSource{RouteID: rid("collections.list")},
			Columns: collectionColumns(),
			Actions: plugin.ResourceActions{
				Toolbar: []string{rid("collection.create"), rid("collection.clone")},
				Row:     []string{rid("collection.delete")},
				Detail: []string{
					rid("collection.update"), rid("alias.upsert"), rid("collection.delete"),
				},
			},
			Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.name}"}, Tabs: []plugin.Panel{
				{Key: "overview", Label: "Overview", Icon: lucide.Icon("info"), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid("collection.overview"), Params: collectionParams()}, Config: objectDetailConfig()},
				{Key: "documents", Label: "Documents", Icon: lucide.Icon("file-json"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: rid("documents.list"), Params: collectionParams()}, Config: plugin.TableConfig{Columns: documentColumns(), ActionIDs: []string{rid("document.upsert"), rid("documents.import")}, RowActionIDs: []string{rid("document.delete")}, Exportable: true}},
				{Key: "search", Label: "Search", Icon: lucide.Icon("search"), Type: plugin.PanelQueryEditor, Source: &plugin.DataSource{RouteID: rid("search.query"), Method: plugin.MethodWS, Params: collectionParams()}, Config: searchConfig()},
				{Key: "synonyms", Label: "Synonym sets", Icon: lucide.Icon("replace"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: rid("synonyms.list")}, Config: plugin.TableConfig{Columns: synonymColumns(), ActionIDs: []string{rid("synonym.upsert")}, RowActionIDs: []string{rid("synonym.delete")}, Exportable: true}},
				{Key: "overrides", Label: "Curation sets", Icon: lucide.Icon("pin"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: rid("overrides.list")}, Config: plugin.TableConfig{Columns: overrideColumns(), ActionIDs: []string{rid("override.upsert")}, RowActionIDs: []string{rid("override.delete")}, Exportable: true}},
				{Key: "export", Label: "Export", Icon: lucide.Icon("download"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: rid("documents.export"), Params: collectionParams()}},
			}},
		},
		searchui.Documents(searchui.DocumentResource{RouteID: rid, Columns: documentColumns(), Params: documentParams, SaveMethod: plugin.MethodPatch, RefreshField: "content"}),
		managedResource("alias", "Aliases", "aliases", "alias.upsert", "tag", aliasColumns(), aliasParams()),
		managedResource("key", "API keys", "keys", "key.create", "key-round", keyColumns(), keyParams()),
	}
}

func actions() []plugin.Action {
	return []plugin.Action{
		{ID: rid("collection.create"), Label: "Create collection", Icon: lucide.Icon("plus"), RouteID: rid("collection.create")},
		{ID: rid("collection.clone"), Label: "Clone collection", Icon: lucide.Icon("copy"), RouteID: rid("collection.clone"), Confirm: true, ConfirmText: "Create a collection from an existing schema?"},
		{ID: rid("collection.update"), Label: "Update schema", Icon: lucide.Icon("columns-3"), RouteID: rid("collection.update"), Params: collectionParams(), Confirm: true, ConfirmText: "Update this collection schema?"},
		{ID: rid("collection.delete"), Label: "Delete", Icon: lucide.Icon("trash-2"), RouteID: rid("collection.delete"), Params: collectionParams(), Target: "collection ${resource.name}", Confirm: true, ConfirmText: "Delete this collection and all documents?", Bulk: true},
		{ID: rid("document.upsert"), Label: "Upsert document", Icon: lucide.Icon("plus"), RouteID: rid("document.upsert"), Params: collectionParams(), Open: plugin.OpenDialog, Panel: plugin.PanelCodeEditor, Config: plugin.CodeEditorConfig{Language: "json", InitialContent: "{\n  \"id\": \"example\"\n}", SaveRouteID: rid("document.upsert"), SaveMethod: plugin.MethodPost, SaveParams: collectionParams(), SaveBodyKey: "document", SaveExtra: map[string]any{"action": "upsert"}}},
		{ID: rid("documents.import"), Label: "Import JSONL", Icon: lucide.Icon("upload"), RouteID: rid("documents.import"), Params: collectionParams(), Confirm: true, ConfirmText: "Import these documents into the collection?"},
		{ID: rid("document.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("document.delete"), Params: documentParams(), Target: "document ${resource.name} in ${resource.namespace}", Confirm: true, ConfirmText: "Delete this document?", Bulk: true},
		{ID: rid("alias.upsert"), Label: "Upsert alias", Icon: lucide.Icon("tag"), RouteID: rid("alias.upsert")},
		{ID: rid("alias.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("alias.delete"), Params: aliasParams(), Target: "alias ${resource.name}", Confirm: true, ConfirmText: "Delete this alias? The collection it points to is kept.", Bulk: true},
		{ID: rid("synonym.upsert"), Label: "Upsert synonym set", Icon: lucide.Icon("replace"), RouteID: rid("synonym.upsert")},
		{ID: rid("synonym.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("synonym.delete"), Params: synonymParams(), Target: "synonym set ${record.name}", Confirm: true, ConfirmText: "Delete this synonym set?", Bulk: true},
		{ID: rid("override.upsert"), Label: "Upsert curation set", Icon: lucide.Icon("pin"), RouteID: rid("override.upsert")},
		{ID: rid("override.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("override.delete"), Params: overrideParams(), Target: "curation set ${record.name}", Confirm: true, ConfirmText: "Delete this curation set?", Bulk: true},
		{ID: rid("key.create"), Label: "Create key", Icon: lucide.Icon("plus"), RouteID: rid("key.create"), Confirm: true, ConfirmText: "Create an API key with these actions and collections?"},
		{ID: rid("key.delete"), Label: "Delete", Icon: lucide.Icon("trash"), RouteID: rid("key.delete"), Params: keyParams(), Target: "API key ${record.description} (${resource.name})", Confirm: true, ConfirmText: "Delete this API key? Clients using it lose access immediately.", Bulk: true},
	}
}

func searchConfig() plugin.QueryEditorConfig {
	return plugin.QueryEditorConfig{
		Language:          "json",
		Label:             "Typesense query",
		ExecuteLabel:      "Search",
		RunningLabel:      "Searching...",
		EmptyText:         "Run a Typesense JSON search to see hits.",
		InitialQuery:      `{"q":"*","per_page":50}`,
		CompletionRouteID: rid("completion"),
		Exportable:        true,
	}
}

func collectionParams() map[string]string { return map[string]string{"collection": "${resource.name}"} }
func aliasParams() map[string]string      { return map[string]string{"alias": "${resource.name}"} }
func keyParams() map[string]string        { return map[string]string{"key": "${resource.name}"} }
func documentParams() map[string]string {
	return map[string]string{"collection": "${resource.namespace}", "id": "${resource.name}"}
}

func synonymParams() map[string]string {
	return map[string]string{"synonym": "${record.name}"}
}

func overrideParams() map[string]string {
	return map[string]string{"override": "${record.name}"}
}

func collectionColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "name", Label: "Collection", Sortable: true},
		{Key: "num_documents", Label: "Documents", Type: plugin.ColumnNumber, Sortable: true},
		{Key: "fields", Label: "Fields", Type: plugin.ColumnJSON},
		{Key: "default_sorting_field", Label: "Default sort"},
		{Key: "created_at", Label: "Created", Type: plugin.ColumnNumber, Sortable: true},
	}
}

func documentColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "_id", Label: "ID", Sortable: true},
		{Key: "_collection", Label: "Collection", Sortable: true},
		{Key: "_text_match", Label: "Score", Type: plugin.ColumnNumber, Sortable: true},
		{Key: "_source", Label: "Document", Type: plugin.ColumnJSON},
	}
}

func aliasColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Alias", Sortable: true}, {Key: "collection_name", Label: "Collection", Sortable: true}}
}

func synonymColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Set", Sortable: true}, {Key: "items", Label: "Items", Type: plugin.ColumnJSON}}
}

func overrideColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Set", Sortable: true}, {Key: "items", Label: "Items", Type: plugin.ColumnJSON}}
}

func keyColumns() []plugin.Column {
	return []plugin.Column{
		{Key: "id", Label: "ID", Type: plugin.ColumnNumber, Sortable: true},
		{Key: "description", Label: "Description"},
		{Key: "actions", Label: "Actions", Type: plugin.ColumnJSON},
		{Key: "collections", Label: "Collections", Type: plugin.ColumnJSON},
		{Key: "expires_at", Label: "Expires", Type: plugin.ColumnNumber, Sortable: true},
	}
}

// managedResource is a resource created from the toolbar and deleted per row,
// with a single overview tab.
func managedResource(kind, title, plural, create, iconName string, columns []plugin.Column, params map[string]string) plugin.ResourceType {
	return plugin.ResourceType{
		Kind: kind, Title: title, List: plugin.DataSource{RouteID: rid(plural + ".list")},
		Columns: columns,
		Actions: plugin.ResourceActions{
			Toolbar: []string{rid(create)},
			Row:     []string{rid(kind + ".delete")},
			Detail:  []string{rid(kind + ".delete")},
		},
		Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.name}"}, Tabs: []plugin.Panel{
			{Key: "overview", Label: "Overview", Icon: lucide.Icon(iconName), Type: plugin.PanelObjectDetail, Source: &plugin.DataSource{RouteID: rid(kind + ".read"), Params: params}, Config: objectDetailConfig()},
		}},
	}
}
