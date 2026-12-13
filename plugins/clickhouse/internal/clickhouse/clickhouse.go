// Package clickhouse implements the ClickHouse protocol plugin.
package clickhouse

import (
	"context"

	"github.com/charlesng35/shellcn-contrib/shared/sqlplugin"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type Plugin struct{}

func New() *Plugin { return &Plugin{} }

const clickHouseIconSVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 150 150"><rect y="0" width="150" height="150" rx="18" fill="#ffcc01"/><path fill="#161616" d="M30,28.3c0-.6.5-1.1,1.1-1.1h8.4c.6,0,1.1.5,1.1,1.1v93.3c0,.6-.5,1.1-1.1,1.1h-8.4c-.6,0-1.1-.5-1.1-1.1V28.3Z"/><path fill="#161616" d="M51.2,28.3c0-.6.5-1.1,1.1-1.1h8.4c.6,0,1.1.5,1.1,1.1v93.3c0,.6-.5,1.1-1.1,1.1h-8.4c-.6,0-1.1-.5-1.1-1.1V28.3Z"/><path fill="#161616" d="M72.4,28.3c0-.6.5-1.1,1.1-1.1h8.4c.6,0,1.1.5,1.1,1.1v93.3c0,.6-.5,1.1-1.1,1.1h-8.4c-.6,0-1.1-.5-1.1-1.1V28.3Z"/><path fill="#161616" d="M93.7,28.3c0-.6.5-1.1,1.1-1.1h8.4c.6,0,1.1.5,1.1,1.1v93.3c0,.6-.5,1.1-1.1,1.1h-8.4c-.6,0-1.1-.5-1.1-1.1V28.3Z"/><path fill="#161616" d="M114.9,65.5c0-.6.5-1.1,1.1-1.1h8.4c.6,0,1.1.5,1.1,1.1v19c0,.6-.5,1.1-1.1,1.1h-8.4c-.6,0-1.1-.5-1.1-1.1v-19Z"/></svg>`

func (p *Plugin) Manifest() plugin.Manifest {
	return sqlplugin.Database{
		Name:         protocolName,
		Version:      version,
		Title:        "ClickHouse",
		Description:  "ClickHouse cockpit with databases, tables, views, dictionaries, mutations, merges, processes, users, SQL editor, DDL helpers, and safety controls.",
		Icon:         plugin.Icon{Type: plugin.IconSVG, Value: clickHouseIconSVG},
		Config:       configSchema(),
		Capabilities: []plugin.Capability{"sql", "schema", "tables", "query_editor", "analytics", "cluster"},
		Tree:         tree(),
		Resources:    resources(),
		Actions:      actions(),
	}.Manifest()
}

func (p *Plugin) Routes() []plugin.Route { return routes() }

func (p *Plugin) Connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	return connect(ctx, cfg)
}

func tree() []plugin.TreeGroup {
	return []plugin.TreeGroup{
		{Key: "databases", Label: "Databases", Icon: plugin.Lucide("database"), Source: plugin.DataSource{RouteID: "clickhouse.databases.tree"}, Ref: &plugin.ResourceIdentity{Kind: "server", Name: "Databases", UID: "server"}},
		{Key: "dictionaries", Label: "Dictionaries", Icon: plugin.Lucide("book-open"), Source: plugin.DataSource{RouteID: "clickhouse.dictionaries.tree"}, ResourceKind: "dictionary"},
		{Key: "mutations", Label: "Mutations", Icon: plugin.Lucide("git-compare-arrows"), ResourceKind: "mutation"},
		{Key: "merges", Label: "Merges", Icon: plugin.Lucide("merge"), ResourceKind: "merge"},
		{Key: "processes", Label: "Processes", Icon: plugin.Lucide("activity"), ResourceKind: "process"},
		{Key: "users", Label: "Users", Icon: plugin.Lucide("users"), Source: plugin.DataSource{RouteID: "clickhouse.users.tree"}, ResourceKind: "user"},
	}
}

func resources() []plugin.ResourceType {
	return []plugin.ResourceType{
		serverResource(),
		databaseResource(),
		tableResource(),
		viewResource(),
		dictionaryResource(),
		mutationResource(),
		mergeResource(),
		processResource(),
		userResource(),
	}
}

// serverResource is the connection-level view opened by clicking the Databases
// tree group: the database list plus a SQL console.
func serverResource() plugin.ResourceType {
	return plugin.ResourceType{
		Kind: "server", Title: "Databases",
		List: plugin.DataSource{RouteID: "clickhouse.databases.list"},
		Detail: plugin.DetailView{
			Header: plugin.HeaderSpec{Title: "Databases"},
			Tabs: []plugin.Panel{
				{Key: "databases", Label: "Databases", Icon: plugin.Lucide("database"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.databases.list"}, Config: plugin.TableConfig{ActionIDs: []string{"clickhouse.database.create"}, RowActionIDs: []string{"clickhouse.database.drop"}}},
				sqlplugin.QueryPanel("console", protocolName, nil, sqlplugin.QueryEditor(protocolName, "SELECT version();")),
			},
		},
	}
}

func databaseResource() plugin.ResourceType {
	return plugin.ResourceType{
		Kind: "database", Title: "Databases",
		List: plugin.DataSource{RouteID: "clickhouse.databases.list"},
		Actions: plugin.ResourceActions{
			Toolbar: []string{"clickhouse.database.create"},
			Row:     []string{"clickhouse.database.drop"},
			Detail:  []string{"clickhouse.database.drop"},
		},
		Columns: []plugin.Column{
			{Key: "name", Label: "Database", Sortable: true},
			{Key: "engine", Label: "Engine", Sortable: true},
			{Key: "tables", Label: "Tables", Type: plugin.ColumnNumber, Sortable: true},
			{Key: "views", Label: "Views", Type: plugin.ColumnNumber, Sortable: true},
			{Key: "size", Label: "Size", Type: plugin.ColumnBytes, Sortable: true},
			{Key: "comment", Label: "Comment"},
		},
		Detail: plugin.DetailView{
			Header: plugin.HeaderSpec{Title: "${resource.name}"},
			Tabs: []plugin.Panel{
				sqlplugin.OverviewPanel("clickhouse.database.overview", map[string]string{"database": "${resource.uid}"}),
				{Key: "tables", Label: "Tables", Icon: plugin.Lucide("table-2"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.tables.list", Params: map[string]string{"database": "${resource.uid}"}}, Config: plugin.TableConfig{Columns: tableColumns(), ActionIDs: []string{"clickhouse.table.create"}, RowActionIDs: []string{"clickhouse.table.truncate", "clickhouse.table.drop"}}},
				{Key: "views", Label: "Views", Icon: plugin.Lucide("panel-top"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.views.list", Params: map[string]string{"database": "${resource.uid}"}}, Config: plugin.TableConfig{Columns: viewColumns(), RowActionIDs: []string{"clickhouse.view.drop"}}},
				{Key: "dictionaries", Label: "Dictionaries", Icon: plugin.Lucide("book-open"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.dictionaries.list", Params: map[string]string{"database": "${resource.uid}"}}, Config: plugin.TableConfig{Columns: dictionaryColumns()}},
				{Key: "mutations", Label: "Mutations", Icon: plugin.Lucide("git-compare-arrows"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.mutations.list", Params: map[string]string{"database": "${resource.uid}"}}, Config: plugin.TableConfig{Columns: mutationColumns()}},
				sqlplugin.QueryPanel("query", protocolName, nil, sqlplugin.QueryEditor(protocolName, "SELECT version();")),
			},
		},
	}
}

func tableResource() plugin.ResourceType {
	return plugin.ResourceType{
		Kind: "table", Title: "Tables",
		List:    plugin.DataSource{RouteID: "clickhouse.tables.list"},
		Columns: tableColumns(),
		Actions: plugin.ResourceActions{
			Row:    []string{"clickhouse.table.truncate", "clickhouse.table.drop"},
			Detail: []string{"clickhouse.table.rename", "clickhouse.table.truncate", "clickhouse.table.drop"},
		},
		Detail: plugin.DetailView{
			Header: plugin.HeaderSpec{Title: "${resource.namespace}.${resource.name}"},
			Tabs: []plugin.Panel{
				{Key: "data", Label: "Data", Icon: plugin.Lucide("table-properties"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.table.rows", Params: tableParams()}, Config: dataGridConfig()},
				{Key: "columns", Label: "Columns", Icon: plugin.Lucide("columns-3"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.table.columns", Params: tableParams()}, Config: plugin.TableConfig{Columns: columnColumns(), ActionIDs: []string{"clickhouse.column.add"}, RowActionIDs: []string{"clickhouse.column.alter", "clickhouse.column.drop"}}},
				{Key: "indexes", Label: "Indexes", Icon: plugin.Lucide("key-round"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.table.indexes", Params: tableParams()}, Config: plugin.TableConfig{Columns: indexColumns(), ActionIDs: []string{"clickhouse.index.create"}, RowActionIDs: []string{"clickhouse.index.drop"}}},
				{Key: "constraints", Label: "Constraints", Icon: plugin.Lucide("shield-check"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.table.constraints", Params: tableParams()}, Config: plugin.TableConfig{Columns: constraintColumns(), ActionIDs: []string{"clickhouse.constraint.add"}, RowActionIDs: []string{"clickhouse.constraint.drop"}}},
				{Key: "mutations", Label: "Mutations", Icon: plugin.Lucide("git-compare-arrows"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.mutations.list", Params: tableParams()}, Config: plugin.TableConfig{Columns: mutationColumns()}},
				{Key: "definition", Label: "Definition", Icon: plugin.Lucide("code"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: "clickhouse.table.definition", Params: tableParams()}},
				sqlplugin.QueryPanel("query", protocolName, nil, sqlplugin.QueryEditor(protocolName, "SELECT * FROM `${resource.namespace}`.`${resource.name}` LIMIT 100;")),
			},
		},
	}
}

func viewResource() plugin.ResourceType {
	return plugin.ResourceType{
		Kind: "view", Title: "Views",
		List: plugin.DataSource{RouteID: "clickhouse.views.list"}, Columns: viewColumns(),
		Actions: plugin.ResourceActions{
			Row:    []string{"clickhouse.view.drop"},
			Detail: []string{"clickhouse.view.drop"},
		},
		Detail: plugin.DetailView{Header: plugin.HeaderSpec{Title: "${resource.namespace}.${resource.name}"}, Tabs: []plugin.Panel{
			{Key: "data", Label: "Data", Icon: plugin.Lucide("table-properties"), Type: plugin.PanelTable, Source: &plugin.DataSource{RouteID: "clickhouse.view.rows", Params: tableParams()}, Config: plugin.TableConfig{Exportable: true}},
			{Key: "definition", Label: "Definition", Icon: plugin.Lucide("code"), Type: plugin.PanelDocument, Source: &plugin.DataSource{RouteID: "clickhouse.view.definition", Params: tableParams()}},
			sqlplugin.QueryPanel("query", protocolName, nil, sqlplugin.QueryEditor(protocolName, "SELECT * FROM `${resource.namespace}`.`${resource.name}` LIMIT 100;")),
		}},
	}
}

func dictionaryResource() plugin.ResourceType {
	return sqlplugin.ObjectResource{
		Kind: "dictionary", Title: "Dictionaries", List: "clickhouse.dictionaries.list", Overview: "clickhouse.dictionary.overview",
		Columns: dictionaryColumns(), Header: "${resource.namespace}.${resource.name}", Params: tableParams(),
	}.Resource()
}

func mutationResource() plugin.ResourceType {
	return sqlplugin.ObjectResource{
		Kind: "mutation", Title: "Mutations", List: "clickhouse.mutations.list", Overview: "clickhouse.mutation.overview",
		Columns: mutationColumns(), Row: []string{"clickhouse.mutation.kill"}, Detail: []string{"clickhouse.mutation.kill"},
	}.Resource()
}

func mergeResource() plugin.ResourceType {
	return sqlplugin.ObjectResource{
		Kind: "merge", Title: "Merges", List: "clickhouse.merges.list", Overview: "clickhouse.merge.overview",
		Columns: mergeColumns(), Detail: []string{"clickhouse.merge.stop", "clickhouse.merge.start"},
	}.Resource()
}

func processResource() plugin.ResourceType {
	return sqlplugin.ObjectResource{
		Kind: "process", Title: "Processes", List: "clickhouse.processes.list", Overview: "clickhouse.process.overview",
		Columns: processColumns(), Row: []string{"clickhouse.process.kill"}, Detail: []string{"clickhouse.process.kill"},
	}.Resource()
}

func userResource() plugin.ResourceType {
	return sqlplugin.ObjectResource{
		Kind: "user", Title: "Users", List: "clickhouse.users.list", Overview: "clickhouse.user.overview",
		Columns: []plugin.Column{
			{Key: "user", Label: "User", Sortable: true},
			{Key: "auth_type", Label: "Auth"},
			{Key: "storage", Label: "Storage"},
		},
		Toolbar: []string{"clickhouse.user.create"},
		Row:     []string{"clickhouse.user.drop"},
		Detail:  []string{"clickhouse.user.grant", "clickhouse.user.drop"},
		Params:  map[string]string{"user": "${resource.name}"},
	}.Resource()
}

func tableParams() map[string]string {
	return map[string]string{"database": "${resource.namespace}", "table": "${resource.name}"}
}

// dataGridConfig makes the table Data tab editable. ClickHouse INSERTs are cheap,
// but UPDATE/DELETE become asynchronous ALTER mutations, so the renderer's
// confirmation flow guards them via the destructive route risk. Rows are targeted
// by the table's sorting key, which the rows handler attaches as _key; tables
// without a sorting key (ORDER BY tuple()) ship no key and stay read-only.
func dataGridConfig() plugin.TableConfig {
	return sqlplugin.DataGrid(protocolName, tableParams())
}

func tableColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Table", Sortable: true}, {Key: "database", Label: "Database", Sortable: true}, {Key: "engine", Label: "Engine"}, {Key: "rows", Label: "Rows", Type: plugin.ColumnNumber, Sortable: true}, {Key: "size", Label: "Size", Type: plugin.ColumnBytes, Sortable: true}, {Key: "modified", Label: "Modified", Type: plugin.ColumnDateTime}, {Key: "comment", Label: "Comment"}}
}

func viewColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "View", Sortable: true}, {Key: "database", Label: "Database", Sortable: true}, {Key: "engine", Label: "Engine"}, {Key: "modified", Label: "Modified", Type: plugin.ColumnDateTime}, {Key: "comment", Label: "Comment"}}
}

func dictionaryColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Dictionary", Sortable: true}, {Key: "database", Label: "Database", Sortable: true}, {Key: "status", Label: "Status"}, {Key: "type", Label: "Type"}, {Key: "origin", Label: "Origin"}, {Key: "bytes_allocated", Label: "Bytes", Type: plugin.ColumnBytes}, {Key: "element_count", Label: "Elements", Type: plugin.ColumnNumber}}
}

func mutationColumns() []plugin.Column {
	return []plugin.Column{{Key: "mutation_id", Label: "Mutation", Sortable: true}, {Key: "database", Label: "Database"}, {Key: "table", Label: "Table"}, {Key: "command", Label: "Command"}, {Key: "create_time", Label: "Created", Type: plugin.ColumnRelativeTime}, {Key: "is_done", Label: "Done", Type: plugin.ColumnBool}, {Key: "latest_fail_reason", Label: "Last failure"}}
}

func mergeColumns() []plugin.Column {
	return []plugin.Column{{Key: "id", Label: "Merge"}, {Key: "database", Label: "Database"}, {Key: "table", Label: "Table"}, {Key: "elapsed", Label: "Elapsed", Type: plugin.ColumnNumber}, {Key: "progress", Label: "Progress", Type: plugin.ColumnNumber}, {Key: "num_parts", Label: "Parts", Type: plugin.ColumnNumber}}
}

func processColumns() []plugin.Column {
	return []plugin.Column{{Key: "query_id", Label: "Query", Sortable: true}, {Key: "user", Label: "User"}, {Key: "address", Label: "Address"}, {Key: "elapsed", Label: "Elapsed", Type: plugin.ColumnNumber}, {Key: "read_rows", Label: "Read rows", Type: plugin.ColumnNumber}, {Key: "memory_usage", Label: "Memory", Type: plugin.ColumnBytes}, {Key: "query", Label: "SQL"}}
}

func columnColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Column", Sortable: true}, {Key: "type", Label: "Type"}, {Key: "default_kind", Label: "Default kind"}, {Key: "default_expression", Label: "Default"}, {Key: "position", Label: "Position", Type: plugin.ColumnNumber, Sortable: true}, {Key: "comment", Label: "Comment"}}
}

func indexColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Index", Sortable: true}, {Key: "expression", Label: "Expression"}, {Key: "type", Label: "Type"}, {Key: "granularity", Label: "Granularity", Type: plugin.ColumnNumber}}
}

func constraintColumns() []plugin.Column {
	return []plugin.Column{{Key: "name", Label: "Constraint", Sortable: true}, {Key: "type", Label: "Type"}, {Key: "expression", Label: "Expression"}}
}

func actions() []plugin.Action {
	return []plugin.Action{
		{ID: "clickhouse.database.create", Label: "Create database", Icon: plugin.Lucide("plus"), RouteID: "clickhouse.database.create"},
		{ID: "clickhouse.database.drop", Label: "Drop", Icon: plugin.Lucide("trash-2"), RouteID: "clickhouse.database.drop", Params: map[string]string{"database": "${resource.uid}"}, Confirm: true, ConfirmText: "Drop this database? Every table, view, and dictionary it contains is permanently deleted.", OnSuccess: &plugin.ActionSuccess{Navigate: plugin.NavigateList}, Bulk: true},
		{ID: "clickhouse.table.create", Label: "Create table", Icon: plugin.Lucide("plus"), RouteID: "clickhouse.table.create", Params: map[string]string{"database": "${resource.uid}"}, OnSuccess: &plugin.ActionSuccess{SelectTab: "tables"}},
		{ID: "clickhouse.table.rename", Label: "Rename", Icon: plugin.Lucide("pencil"), RouteID: "clickhouse.table.rename", Params: tableParams(), OnSuccess: &plugin.ActionSuccess{Navigate: plugin.NavigateList}},
		{ID: "clickhouse.column.add", Label: "Add column", Icon: plugin.Lucide("columns-3"), RouteID: "clickhouse.column.add", Params: tableParams(), OnSuccess: &plugin.ActionSuccess{SelectTab: "columns"}},
		{ID: "clickhouse.column.alter", Label: "Modify column", Icon: plugin.Lucide("pencil"), RouteID: "clickhouse.column.alter", Params: map[string]string{"database": "${record.database}", "table": "${record.table}", "name": "${record.name}"}, Target: "${record.table}.${record.name}", Confirm: true, ConfirmText: "Modify this column? Changing its type rewrites the affected data via a mutation.", OnSuccess: &plugin.ActionSuccess{SelectTab: "columns"}},
		{ID: "clickhouse.column.drop", Label: "Drop column", Icon: plugin.Lucide("trash"), RouteID: "clickhouse.column.drop", Params: map[string]string{"database": "${record.database}", "table": "${record.table}", "name": "${record.name}"}, Target: "${record.table}.${record.name}", Confirm: true, ConfirmText: "Drop this column? Its data is permanently removed.", OnSuccess: &plugin.ActionSuccess{SelectTab: "columns"}, Bulk: true},
		{ID: "clickhouse.index.create", Label: "Add index", Icon: plugin.Lucide("plus"), RouteID: "clickhouse.index.create", Params: tableParams(), OnSuccess: &plugin.ActionSuccess{SelectTab: "indexes"}},
		{ID: "clickhouse.index.drop", Label: "Drop index", Icon: plugin.Lucide("trash"), RouteID: "clickhouse.index.drop", Params: map[string]string{"database": "${record.database}", "table": "${record.table}", "name": "${record.name}"}, Target: "${record.table}.${record.name}", Confirm: true, ConfirmText: "Drop this data-skipping index?", OnSuccess: &plugin.ActionSuccess{SelectTab: "indexes"}, Bulk: true},
		{ID: "clickhouse.constraint.add", Label: "Add constraint", Icon: plugin.Lucide("plus"), RouteID: "clickhouse.constraint.add", Params: tableParams(), OnSuccess: &plugin.ActionSuccess{SelectTab: "constraints"}},
		{ID: "clickhouse.constraint.drop", Label: "Drop constraint", Icon: plugin.Lucide("trash"), RouteID: "clickhouse.constraint.drop", Params: map[string]string{"database": "${record.database}", "table": "${record.table}", "name": "${record.name}"}, Target: "${record.table}.${record.name}", Confirm: true, ConfirmText: "Drop this constraint?", OnSuccess: &plugin.ActionSuccess{SelectTab: "constraints"}, Bulk: true},
		{ID: "clickhouse.table.truncate", Label: "Truncate", Icon: plugin.Lucide("trash"), RouteID: "clickhouse.table.truncate", Params: tableParams(), Target: "${resource.namespace}.${resource.name}", Confirm: true, ConfirmText: "Truncate this table? Every row will be deleted.", Bulk: true},
		{ID: "clickhouse.table.drop", Label: "Drop", Icon: plugin.Lucide("trash-2"), RouteID: "clickhouse.table.drop", Params: tableParams(), Target: "${resource.namespace}.${resource.name}", Confirm: true, ConfirmText: "Drop this table? The table definition and data will be permanently deleted.", Bulk: true},
		{ID: "clickhouse.view.drop", Label: "Drop", Icon: plugin.Lucide("trash-2"), RouteID: "clickhouse.view.drop", Params: map[string]string{"database": "${resource.namespace}", "view": "${resource.name}"}, Target: "${resource.namespace}.${resource.name}", Confirm: true, ConfirmText: "Drop this view?", Bulk: true},
		{ID: "clickhouse.process.kill", Label: "Kill query", Icon: plugin.Lucide("circle-stop"), RouteID: "clickhouse.process.kill", Params: map[string]string{"id": "${resource.uid}"}, Target: "query ${resource.name}", Confirm: true, ConfirmText: "Kill this running query? It is terminated on the server.", Bulk: true},
		{ID: "clickhouse.mutation.kill", Label: "Kill mutation", Icon: plugin.Lucide("circle-stop"), RouteID: "clickhouse.mutation.kill", Params: map[string]string{"database": "${resource.namespace}", "table": "${resource.scope}", "id": "${resource.name}"}, Target: "mutation ${resource.name} on ${resource.namespace}.${resource.scope}", Confirm: true, ConfirmText: "Kill this mutation? Cancelling a partially applied mutation can leave parts in a mixed state.", Bulk: true},
		{ID: "clickhouse.merge.stop", Label: "Stop merges", Icon: plugin.Lucide("pause"), RouteID: "clickhouse.merge.stop", Params: map[string]string{"database": "${resource.namespace}", "table": "${resource.scope}"}, Target: "${resource.namespace}.${resource.scope}", Confirm: true, ConfirmText: "Stop background merges for this table? Parts stop merging until merges are started again."},
		{ID: "clickhouse.merge.start", Label: "Start merges", Icon: plugin.Lucide("play"), RouteID: "clickhouse.merge.start", Params: map[string]string{"database": "${resource.namespace}", "table": "${resource.scope}"}},
		{ID: "clickhouse.user.create", Label: "Create user", Icon: plugin.Lucide("user-plus"), RouteID: "clickhouse.user.create"},
		{ID: "clickhouse.user.grant", Label: "Grant privilege", Icon: plugin.Lucide("key-round"), RouteID: "clickhouse.user.grant", Params: map[string]string{"user": "${resource.name}"}, Target: "user ${resource.name}", Confirm: true, ConfirmText: "Grant privileges to this user? This can expand access to databases, tables, or cluster-level operations."},
		{ID: "clickhouse.user.drop", Label: "Drop user", Icon: plugin.Lucide("trash-2"), RouteID: "clickhouse.user.drop", Params: map[string]string{"user": "${resource.name}"}, Target: "user ${resource.name}", Confirm: true, ConfirmText: "Drop this user? They can no longer connect.", OnSuccess: &plugin.ActionSuccess{Navigate: plugin.NavigateList}, Bulk: true},
	}
}

const version = "0.2.0"
