package oracle

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/lucide"

	"github.com/charlesng35/shellcn-contrib/shared/auditresult"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/paging"
	"github.com/charlesng35/shellcn-contrib/shared/readonly"
	"github.com/charlesng35/shellcn-contrib/shared/reqparam"
	"github.com/charlesng35/shellcn-contrib/shared/sessions"
	"github.com/charlesng35/shellcn-contrib/shared/sqlaction"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/sqlexec"
	"github.com/charlesng35/shellcn-contrib/shared/sqlplugin"
	"github.com/charlesng35/shellcn-contrib/shared/sqlrows"
	"github.com/charlesng35/shellcn-contrib/shared/sqltree"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type row = plugin.TableRow

type actionResult = sqlaction.Result

var (
	names   = sqldb.Quoted{Quote: quoteIdent, Forbidden: "\x00\":"}
	dialect = sqldb.Dialect{QuoteIdent: quoteIdent, Placeholder: sqldb.ColonPlaceholder}
)

// Scan ceilings. scanCap bounds any dictionary listing materialized in memory;
// the graph caps bound the ERD payload shipped to the browser.
const (
	scanCap        = plugin.MaxPageLimit * 10
	graphColumnCap = plugin.MaxPageLimit * 20
	graphEdgeCap   = plugin.MaxPageLimit * 10
)

func routes() []plugin.Route {
	return []plugin.Route{
		{ID: "oracle.schemas.tree", Method: plugin.MethodGet, Path: "/tree/schemas", Permission: "oracle.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.schemas.tree", Handle: treeSchemas},
		{ID: "oracle.relations.tree", Method: plugin.MethodGet, Path: "/tree/relations", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.relations.tree", Handle: treeRelations},
		{ID: "oracle.schemas.list", Method: plugin.MethodGet, Path: "/schemas", Permission: "oracle.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.schemas.list", Handle: listSchemas},
		{ID: "oracle.schema.overview", Method: plugin.MethodGet, Path: "/schemas/{schema}/overview", Permission: "oracle.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.schema.overview", Handle: schemaOverview},
		{ID: "oracle.tables.tree", Method: plugin.MethodGet, Path: "/tree/tables", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.tables.tree", Handle: treeTables},
		{ID: "oracle.tables.list", Method: plugin.MethodGet, Path: "/tables", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.tables.list", Handle: listTables},
		{ID: "oracle.relations.graph", Method: plugin.MethodGet, Path: "/relations/graph", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.relations.graph", Handle: relationGraph},
		{ID: "oracle.views.tree", Method: plugin.MethodGet, Path: "/tree/views", Permission: "oracle.views.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.views.tree", Handle: treeViews},
		{ID: "oracle.views.list", Method: plugin.MethodGet, Path: "/views", Permission: "oracle.views.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.views.list", Handle: listViews},
		{ID: "oracle.view.drop", Method: plugin.MethodDelete, Path: "/views/{id}", Permission: "oracle.views.delete", Risk: plugin.RiskDestructive, AuditEvent: "oracle.view.drop", Handle: dropView},
		{ID: "oracle.procedures.tree", Method: plugin.MethodGet, Path: "/tree/procedures", Permission: "oracle.procedures.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.procedures.tree", Handle: treeProcedures},
		{ID: "oracle.procedures.list", Method: plugin.MethodGet, Path: "/procedures", Permission: "oracle.procedures.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.procedures.list", Handle: listProcedures},
		{ID: "oracle.packages.tree", Method: plugin.MethodGet, Path: "/tree/packages", Permission: "oracle.packages.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.packages.tree", Handle: treePackages},
		{ID: "oracle.packages.list", Method: plugin.MethodGet, Path: "/packages", Permission: "oracle.packages.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.packages.list", Handle: listPackages},
		{ID: "oracle.sequences.tree", Method: plugin.MethodGet, Path: "/tree/sequences", Permission: "oracle.sequences.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.sequences.tree", Handle: treeSequences},
		{ID: "oracle.sequences.list", Method: plugin.MethodGet, Path: "/sequences", Permission: "oracle.sequences.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.sequences.list", Handle: listSequences},
		{ID: "oracle.sequence.overview", Method: plugin.MethodGet, Path: "/objects/{id}/sequence", Permission: "oracle.sequences.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.sequence.overview", Handle: sequenceOverview},
		{ID: "oracle.users.tree", Method: plugin.MethodGet, Path: "/tree/users", Permission: "oracle.users.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.users.tree", Handle: treeUsers},
		{ID: "oracle.users.list", Method: plugin.MethodGet, Path: "/users", Permission: "oracle.users.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.users.list", Handle: listUsers},
		{ID: "oracle.user.overview", Method: plugin.MethodGet, Path: "/users/{user}/overview", Permission: "oracle.users.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.user.overview", Handle: userOverview},
		{ID: "oracle.tablespaces.tree", Method: plugin.MethodGet, Path: "/tree/tablespaces", Permission: "oracle.tablespaces.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.tablespaces.tree", Handle: treeTablespaces},
		{ID: "oracle.tablespaces.list", Method: plugin.MethodGet, Path: "/tablespaces", Permission: "oracle.tablespaces.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.tablespaces.list", Handle: listTablespaces},
		{ID: "oracle.tablespace.overview", Method: plugin.MethodGet, Path: "/tablespaces/{tablespace}/overview", Permission: "oracle.tablespaces.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.tablespace.overview", Handle: tablespaceOverview},
		{ID: "oracle.sessions.tree", Method: plugin.MethodGet, Path: "/tree/sessions", Permission: "oracle.sessions.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.sessions.tree", Handle: treeSessions},
		{ID: "oracle.sessions.list", Method: plugin.MethodGet, Path: "/sessions", Permission: "oracle.sessions.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.sessions.list", Handle: listSessions},
		{ID: "oracle.session.overview", Method: plugin.MethodGet, Path: "/sessions/{id}/overview", Permission: "oracle.sessions.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.session.overview", Handle: sessionOverview},
		{ID: "oracle.session.kill", Method: plugin.MethodPost, Path: "/sessions/{id}/kill", Permission: "oracle.sessions.kill", Risk: plugin.RiskPrivileged, AuditEvent: "oracle.session.kill", Handle: killSession},
		{ID: "oracle.user.drop", Method: plugin.MethodDelete, Path: "/users/{user}", Permission: "oracle.users.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "oracle.user.drop", Handle: dropUser},
		{ID: "oracle.user.lock", Method: plugin.MethodPost, Path: "/users/{user}/lock", Permission: "oracle.users.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.user.lock", Handle: lockUser},
		{ID: "oracle.user.unlock", Method: plugin.MethodPost, Path: "/users/{user}/unlock", Permission: "oracle.users.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.user.unlock", Handle: unlockUser},
		{ID: "oracle.user.grant", Method: plugin.MethodPost, Path: "/users/{user}/grant", Permission: "oracle.users.write", Risk: plugin.RiskPrivileged, AuditEvent: "oracle.user.grant", Input: userGrantSchema(), Handle: grantUser},
		{ID: "oracle.table.rows", Method: plugin.MethodGet, Path: "/objects/{id}/rows", Permission: "oracle.tables.data.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.table.rows", Handle: tableRows},
		{ID: "oracle.view.rows", Method: plugin.MethodGet, Path: "/objects/{id}/view-rows", Permission: "oracle.views.data.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.view.rows", Handle: tableRows},
		{ID: "oracle.table.columns", Method: plugin.MethodGet, Path: "/objects/{id}/columns", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.table.columns", Handle: tableColumnsRoute},
		{ID: "oracle.table.indexes", Method: plugin.MethodGet, Path: "/objects/{id}/indexes", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.table.indexes", Handle: tableIndexes},
		{ID: "oracle.table.constraints", Method: plugin.MethodGet, Path: "/objects/{id}/constraints", Permission: "oracle.tables.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.table.constraints", Handle: tableConstraints},
		{ID: "oracle.view.definition", Method: plugin.MethodGet, Path: "/objects/{id}/view-definition", Permission: "oracle.views.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.view.definition", Handle: viewDefinition},
		{ID: "oracle.object.definition", Method: plugin.MethodGet, Path: "/objects/{id}/definition", Permission: "oracle.objects.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.object.definition", Handle: sourceDefinition},
		{ID: "oracle.package.spec", Method: plugin.MethodGet, Path: "/objects/{id}/package-spec", Permission: "oracle.packages.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.package.spec", Handle: packageSpec},
		{ID: "oracle.package.body", Method: plugin.MethodGet, Path: "/objects/{id}/package-body", Permission: "oracle.packages.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.package.body", Handle: packageBody},
		{ID: "oracle.completion", Method: plugin.MethodGet, Path: "/completion", Permission: "oracle.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "oracle.completion", Handle: completionRoute},
		{ID: "oracle.table.row.insert", Method: plugin.MethodPost, Path: "/objects/{id}/rows", Permission: "oracle.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.table.row.insert", Handle: insertRow},
		{ID: "oracle.table.row.update", Method: plugin.MethodPatch, Path: "/objects/{id}/rows", Permission: "oracle.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.table.row.update", Handle: updateRow},
		{ID: "oracle.table.row.delete", Method: plugin.MethodDelete, Path: "/objects/{id}/rows", Permission: "oracle.tables.data.delete", Risk: plugin.RiskDestructive, AuditEvent: "oracle.table.row.delete", Handle: deleteRow},
		{ID: "oracle.schema.create", Method: plugin.MethodPost, Path: "/schemas", Permission: "oracle.schemas.write", Risk: plugin.RiskPrivileged, AuditEvent: "oracle.schema.create", Input: schemaCreateSchema(), Handle: createSchema},
		{ID: "oracle.schema.drop", Method: plugin.MethodDelete, Path: "/schemas/{schema}", Permission: "oracle.schemas.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "oracle.schema.drop", Handle: dropSchema},
		{ID: "oracle.table.create", Method: plugin.MethodPost, Path: "/schemas/{schema}/tables", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.table.create", Input: tableCreateSchema(), Handle: createTable},
		{ID: "oracle.table.rename", Method: plugin.MethodPost, Path: "/objects/{id}/rename", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.table.rename", Input: tableRenameSchema(), Handle: renameTable},
		{ID: "oracle.column.add", Method: plugin.MethodPost, Path: "/objects/{id}/columns", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.column.add", Input: columnAddSchema(), Handle: addColumn},
		{ID: "oracle.column.alter", Method: plugin.MethodPost, Path: "/objects/{id}/columns/alter", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.column.alter", Input: columnAlterSchema(), Handle: alterColumn},
		{ID: "oracle.column.rename", Method: plugin.MethodPost, Path: "/objects/{id}/columns/rename", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.column.rename", Input: columnRenameSchema(), Handle: renameColumn},
		{ID: "oracle.column.drop", Method: plugin.MethodPost, Path: "/objects/{id}/columns/drop", Permission: "oracle.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "oracle.column.drop", Handle: dropColumn},
		{ID: "oracle.index.create", Method: plugin.MethodPost, Path: "/objects/{id}/indexes", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.index.create", Input: indexCreateSchema(), Handle: createIndex},
		{ID: "oracle.index.drop", Method: plugin.MethodPost, Path: "/objects/{id}/indexes/drop", Permission: "oracle.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "oracle.index.drop", Handle: dropIndex},
		{ID: "oracle.constraint.add", Method: plugin.MethodPost, Path: "/objects/{id}/constraints", Permission: "oracle.tables.write", Risk: plugin.RiskWrite, AuditEvent: "oracle.constraint.add", Input: constraintAddSchema(), Handle: addConstraint},
		{ID: "oracle.constraint.drop", Method: plugin.MethodPost, Path: "/objects/{id}/constraints/drop", Permission: "oracle.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "oracle.constraint.drop", Handle: dropConstraint},
		{ID: "oracle.table.truncate", Method: plugin.MethodPost, Path: "/objects/{id}/truncate", Permission: "oracle.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "oracle.table.truncate", Handle: truncateTable},
		{ID: "oracle.table.drop", Method: plugin.MethodDelete, Path: "/objects/{id}", Permission: "oracle.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "oracle.table.drop", Handle: dropTable},
		{ID: "oracle.query", Method: plugin.MethodWS, Path: "/query", Permission: "oracle.query.execute", Risk: plugin.RiskPrivileged, AuditEvent: "oracle.query", Stream: queryStream},
		{ID: "oracle.query.cancel", Method: plugin.MethodPost, Path: "/query/cancel", Permission: "oracle.query.cancel", Risk: plugin.RiskWrite, AuditEvent: "oracle.query.cancel", Handle: cancelQuery},
	}
}

func oracleSession(rc *plugin.RequestContext) (*Session, error) {
	return unwrap(rc.Session)
}

func writableSession(rc *plugin.RequestContext) (*Session, error) {
	return sessions.As[*Session](rc.Session, errNoSession, ensureWritable)
}

func tableCreateSchema() *plugin.Schema {
	return sqlplugin.Form("Table",
		sqlplugin.NameField("Table name"),
		sqldb.ColumnsArrayField(sqldb.ColumnsField{TypePlaceholder: "VARCHAR2(255)", TypeSuggestions: []string{"NUMBER", "NUMBER(10,2)", "VARCHAR2(255)", "CHAR(1)", "NVARCHAR2(255)", "CLOB", "BLOB", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "RAW(16)"}, Default: true, Primary: true, Unique: true}),
	)
}

func columnAddSchema() *plugin.Schema {
	return sqlplugin.ColumnSchema("VARCHAR2(255)", true)
}

func indexCreateSchema() *plugin.Schema {
	return sqlplugin.IndexSchema(objectColumns())
}

func objectColumns() *plugin.DataSource {
	return &plugin.DataSource{RouteID: "oracle.table.columns", Params: objectParams()}
}

// In Oracle a schema is a user, so creating one is CREATE USER plus a minimal
// quota/grant so the new owner can actually create objects.
func schemaCreateSchema() *plugin.Schema {
	return sqlplugin.Form("Schema",
		sqlplugin.NameField("Schema (user) name"),
		plugin.Field{Key: "password", Label: "Password", Type: plugin.FieldPassword, Required: true, Secret: true},
	)
}

// userGrantSchema collects one or more roles/system privileges to GRANT to a
// user (e.g. CONNECT, RESOURCE, CREATE SESSION). Object privileges are out of
// scope here — those are managed from the owning object.
func userGrantSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Grant", Fields: []plugin.Field{
		{Key: "privileges", Label: "Roles / privileges", Type: plugin.FieldMultiSelect, Required: true, Options: []plugin.Option{
			{Label: "CONNECT", Value: "CONNECT"},
			{Label: "RESOURCE", Value: "RESOURCE"},
			{Label: "DBA", Value: "DBA"},
			{Label: "CREATE SESSION", Value: "CREATE SESSION"},
			{Label: "CREATE TABLE", Value: "CREATE TABLE"},
			{Label: "CREATE VIEW", Value: "CREATE VIEW"},
			{Label: "CREATE PROCEDURE", Value: "CREATE PROCEDURE"},
			{Label: "CREATE SEQUENCE", Value: "CREATE SEQUENCE"},
			{Label: "UNLIMITED TABLESPACE", Value: "UNLIMITED TABLESPACE"},
		}, Help: "Each entry is a role or system privilege granted to the user."},
	}}}}
}

func tableRenameSchema() *plugin.Schema {
	return sqlplugin.Form("Rename", sqlplugin.NameField("New table name"))
}

func columnAlterSchema() *plugin.Schema {
	return sqlplugin.Form("Column",
		plugin.Field{Key: "type", Label: "Type", Type: plugin.FieldText, Required: true, Default: "VARCHAR2(255)"},
		plugin.Field{Key: "nullable", Label: "Nullable", Type: plugin.FieldToggle, Default: true},
		plugin.Field{Key: "default", Label: "Default expression", Type: plugin.FieldText},
	)
}

func columnRenameSchema() *plugin.Schema {
	return sqlplugin.Form("Rename",
		plugin.Field{Key: "to", Label: "New column name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
	)
}

func constraintAddSchema() *plugin.Schema {
	return sqlplugin.ConstraintSchema(objectColumns(), sqlplugin.ConstraintHelp{
		Columns:    "Required for primary key, unique, and foreign key.",
		Check:      `e.g. AGE >= 0. Required for a CHECK constraint.`,
		RefTable:   "Foreign key only: target table (optionally OWNER.TABLE).",
		RefColumns: "Foreign key only: comma-separated columns in the referenced table.",
	})
}

// treeSchemas lists schemas as expandable branches that drill into their
// tables/views (hierarchical, TablePlus-style).
func treeSchemas(rc *plugin.RequestContext) (any, error) {
	page, err := sqltree.PageOf(listSchemas(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.NamedBranches(page, "schema", "schema:", lucide.Icon("folder-tree"), "oracle.relations.tree", "schema"), nil
}

// treeRelations lists a schema's tables and views as leaves (scoped by p.schema).
func treeRelations(rc *plugin.RequestContext) (any, error) {
	return sqltree.RelationsOf(rc, listTables, listViews, lucide.Icon("table-2"), lucide.Icon("panel-top"))
}

func treeTables(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "table", "table-2", "name", listTables)
}

func treeViews(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "view", "panel-top", "name", listViews)
}

func treeProcedures(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "procedure", "function-square", "name", listProcedures)
}

func treePackages(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "package", "package", "name", listPackages)
}

func treeSequences(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "sequence", "list-ordered", "name", listSequences)
}

func treeUsers(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "user", "user", "name", listUsers)
}

func treeTablespaces(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "tablespace", "hard-drive", "name", listTablespaces)
}

func treeSessions(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "session", "activity", "name", listSessions)
}

func listSchemas(rc *plugin.RequestContext) (any, error) {
	return listCatalog(rc, usersSQL, allUsersSQL, nil, namedRef("schema"))
}

const (
	usersSQL = `
SELECT username AS name, account_status, default_tablespace, temporary_tablespace, created
FROM dba_users
ORDER BY username`
	allUsersSQL = `
SELECT username AS name, NULL AS account_status, NULL AS default_tablespace, NULL AS temporary_tablespace, created
FROM all_users
ORDER BY username`
)

// catalogRows reads the data dictionary, retrying with fallback when the
// connected user lacks privileges on the primary view, and lower-cases the
// column names Oracle reports in upper case.
func catalogRows(ctx context.Context, s *Session, primary, fallback string, args []any) ([]row, error) {
	rows, err := queryRows(ctx, s, primary, args)
	if err != nil && fallback != "" && isPrivilegeError(err) {
		rows, err = queryRows(ctx, s, fallback, args)
	}
	for _, r := range rows {
		normalizeRowKeys(r)
	}
	return rows, err
}

// catalogRow is the single dictionary row catalogRows finds.
func catalogRow(rc *plugin.RequestContext, primary, fallback string, args ...any) (any, error) {
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlrows.First(catalogRows(rc.Ctx, s, primary, fallback, args))
}

// listCatalog pages dictionary rows, each passed through decorate.
func listCatalog(rc *plugin.RequestContext, primary, fallback string, args []any, decorate func(row)) (any, error) {
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := catalogRows(rc.Ctx, s, primary, fallback, args)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		decorate(r)
	}
	return pageRows(rc, rows)
}

// namedRef gives each row a kind ref identified by its name.
func namedRef(kind string) func(row) {
	return func(r row) {
		name := fmt.Sprint(r["name"])
		r["ref"] = plugin.ResourceIdentity{Kind: kind, Name: name, UID: name}
	}
}

// ownedRef gives each row a kind ref for the object it names in its owner's schema.
func ownedRef(kind string) func(row) {
	return func(r row) {
		r["ref"] = objectRef(kind, fmt.Sprint(r["owner"]), fmt.Sprint(r["name"]))
	}
}

func objectRef(kind, owner, name string) plugin.ResourceIdentity {
	return plugin.ResourceIdentity{Kind: kind, Namespace: owner, Name: qualified(owner, name), UID: objectID(owner, name)}
}

// schemaScope is the optional schema a listing is narrowed to.
func schemaScope(rc *plugin.RequestContext) (string, error) {
	return names.Optional(reqparam.Value(rc, "schema"))
}

// ownedBy appends the "column = :n" filter for schema when one is set.
func ownedBy(schema, prefix string, args []any) (string, []any) {
	if schema == "" {
		return "", args
	}
	args = append(args, schema)
	return prefix + " = " + dialect.Placeholder(len(args)), args
}

func schemaOverview(rc *plugin.RequestContext) (any, error) {
	schema, err := names.Ident(rc.Param("schema"))
	if err != nil {
		return nil, err
	}
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := catalogRows(rc.Ctx, s, `
SELECT owner AS schema_name,
       SUM(CASE WHEN object_type = 'TABLE' THEN 1 ELSE 0 END) AS tables,
       SUM(CASE WHEN object_type = 'VIEW' THEN 1 ELSE 0 END) AS views,
       SUM(CASE WHEN object_type IN ('PROCEDURE','FUNCTION') THEN 1 ELSE 0 END) AS procedures,
       SUM(CASE WHEN object_type = 'PACKAGE' THEN 1 ELSE 0 END) AS packages
FROM all_objects
WHERE owner = :1
GROUP BY owner`, "", []any{schema})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return row{"schema_name": schema}, nil
	}
	return rows[0], nil
}

func listTables(rc *plugin.RequestContext) (any, error) {
	return relationList(rc, "TABLE", "table")
}

func relationGraph(rc *plugin.RequestContext) (any, error) {
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	schema, err := schemaScope(rc)
	if err != nil {
		return nil, err
	}
	filter, args := ownedBy(schema, " AND ac.owner", nil)
	colFilter, colArgs := ownedBy(schema, " AND c.owner", nil)
	// all_tab_columns also covers clusters, so the join to all_objects keeps the
	// diagram to tables and views, and the row limit keeps it within a payload
	// the panel can draw.
	colRows, colCapped, err := queryRowsCapped(rc.Ctx, s, `
SELECT c.owner AS "table_schema", c.table_name AS "table_name", c.column_name AS "column_name", c.data_type AS "data_type"
FROM all_tab_columns c
JOIN all_objects o ON o.owner = c.owner AND o.object_name = c.table_name AND o.object_type IN ('TABLE', 'VIEW')
WHERE 1 = 1`+colFilter+`
ORDER BY c.owner, c.table_name, c.column_id
FETCH FIRST `+dialect.Placeholder(len(colArgs)+1)+` ROWS ONLY`, append(colArgs, graphColumnCap), graphColumnCap)
	if err != nil {
		return nil, err
	}
	fkRows, fkCapped, err := queryRowsCapped(rc.Ctx, s, `
SELECT ac.constraint_name AS "constraint_name",
       ac.owner AS "child_schema", ac.table_name AS "child_table", acc.column_name AS "child_column",
       rc.owner AS "parent_schema", rc.table_name AS "parent_table", rcc.column_name AS "parent_column"
FROM all_constraints ac
JOIN all_cons_columns acc ON acc.owner = ac.owner AND acc.constraint_name = ac.constraint_name
JOIN all_constraints rc ON rc.owner = ac.r_owner AND rc.constraint_name = ac.r_constraint_name
JOIN all_cons_columns rcc ON rcc.owner = rc.owner AND rcc.constraint_name = rc.constraint_name AND rcc.position = acc.position
WHERE ac.constraint_type = 'R'`+filter+`
ORDER BY ac.constraint_name, acc.position
FETCH FIRST `+dialect.Placeholder(len(args)+1)+` ROWS ONLY`, append(args, graphEdgeCap), graphEdgeCap)
	if err != nil {
		return nil, err
	}
	truncated := colCapped || fkCapped || len(colRows) >= graphColumnCap || len(fkRows) >= graphEdgeCap
	return sqldb.GraphFromRows(colRows, fkRows, truncated), nil
}

func listViews(rc *plugin.RequestContext) (any, error) {
	return relationList(rc, "VIEW", "view")
}

func relationList(rc *plugin.RequestContext, objectType string, refKind string) (any, error) {
	schema, err := schemaScope(rc)
	if err != nil {
		return nil, err
	}
	filter, args := ownedBy(schema, " AND o.owner", []any{objectType})
	return listCatalog(rc, `
SELECT o.object_name AS name, o.owner, t.tablespace_name AS tablespace, t.num_rows AS row_count, t.blocks,
       o.created, t.last_analyzed
FROM all_objects o
LEFT JOIN all_tables t ON t.owner = o.owner AND t.table_name = o.object_name
WHERE o.object_type = :1`+filter+`
ORDER BY o.owner, o.object_name`, "", args, func(r row) {
		r["rows"] = r["row_count"]
		delete(r, "row_count")
		ownedRef(refKind)(r)
	})
}

func listProcedures(rc *plugin.RequestContext) (any, error) {
	return objectList(rc, []string{"PROCEDURE", "FUNCTION"}, "procedure")
}

func listPackages(rc *plugin.RequestContext) (any, error) {
	return objectList(rc, []string{"PACKAGE"}, "package")
}

func objectList(rc *plugin.RequestContext, types []string, refKind string) (any, error) {
	schema, err := schemaScope(rc)
	if err != nil {
		return nil, err
	}
	placeholders := make([]string, 0, len(types))
	args := make([]any, 0, len(types)+1)
	for i, typ := range types {
		placeholders = append(placeholders, dialect.Placeholder(i+1))
		args = append(args, typ)
	}
	filter, args := ownedBy(schema, " AND owner", args)
	return listCatalog(rc, `
SELECT object_name AS name, owner, object_type AS type, status, created, last_ddl_time AS modified
FROM all_objects
WHERE object_type IN (`+strings.Join(placeholders, ",")+`)`+filter+`
ORDER BY owner, object_name`, "", args, ownedRef(refKind))
}

func listSequences(rc *plugin.RequestContext) (any, error) {
	schema, err := schemaScope(rc)
	if err != nil {
		return nil, err
	}
	filter, args := ownedBy(schema, " WHERE sequence_owner", nil)
	return listCatalog(rc, `
SELECT sequence_name AS name, sequence_owner AS owner, min_value, max_value, increment_by, last_number, cache_size
FROM all_sequences`+filter+`
ORDER BY sequence_owner, sequence_name`, "", args, ownedRef("sequence"))
}

func sequenceOverview(rc *plugin.RequestContext) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	return catalogRow(rc, `
SELECT sequence_name AS name, sequence_owner AS owner, min_value, max_value, increment_by, cycle_flag,
       order_flag, cache_size, last_number
FROM all_sequences
WHERE sequence_owner = :1 AND sequence_name = :2`, "", owner, name)
}

func listUsers(rc *plugin.RequestContext) (any, error) {
	return listCatalog(rc, usersSQL, allUsersSQL, nil, namedRef("user"))
}

func userOverview(rc *plugin.RequestContext) (any, error) {
	user, err := names.Ident(rc.Param("user"))
	if err != nil {
		return nil, err
	}
	return catalogRow(rc, `
SELECT username AS name, account_status, default_tablespace, temporary_tablespace, created, expiry_date, lock_date
FROM dba_users
WHERE username = :1`, `
SELECT username AS name, NULL AS account_status, NULL AS default_tablespace, NULL AS temporary_tablespace, created,
       NULL AS expiry_date, NULL AS lock_date
FROM all_users
WHERE username = :1`, user)
}

func listTablespaces(rc *plugin.RequestContext) (any, error) {
	return listCatalog(rc, `
SELECT tablespace_name AS name, status, contents, extent_management,
       CASE WHEN bigfile = 'YES' THEN 1 ELSE 0 END AS bigfile
FROM dba_tablespaces
ORDER BY tablespace_name`, `
SELECT tablespace_name AS name, status, contents, extent_management,
       CASE WHEN bigfile = 'YES' THEN 1 ELSE 0 END AS bigfile
FROM user_tablespaces
ORDER BY tablespace_name`, nil, func(r row) {
		r["bigfile"] = sqldb.Boolish(r["bigfile"])
		namedRef("tablespace")(r)
	})
}

func tablespaceOverview(rc *plugin.RequestContext) (any, error) {
	tablespace, err := names.Ident(rc.Param("tablespace"))
	if err != nil {
		return nil, err
	}
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := catalogRows(rc.Ctx, s, `
SELECT tablespace_name AS name, SUM(bytes) AS bytes, SUM(maxbytes) AS max_bytes, COUNT(*) AS datafiles
FROM dba_data_files
WHERE tablespace_name = :1
GROUP BY tablespace_name`, "", []any{tablespace})
	if err != nil && isPrivilegeError(err) {
		return row{"name": tablespace, "note": "Datafile details require DBA catalog privileges."}, nil
	}
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return row{"name": tablespace}, nil
	}
	return rows[0], nil
}

func listSessions(rc *plugin.RequestContext) (any, error) {
	return listCatalog(rc, `
SELECT sid, serial# AS serial, username, status, machine, program, logon_time
FROM v$session
WHERE username IS NOT NULL
ORDER BY username, sid`, `
SELECT SYS_CONTEXT('USERENV','SID') AS sid, NULL AS serial, USER AS username,
       'CURRENT' AS status, SYS_CONTEXT('USERENV','HOST') AS machine,
       SYS_CONTEXT('USERENV','MODULE') AS program, SYSDATE AS logon_time
FROM dual`, nil, func(r row) {
		id := fmt.Sprint(r["sid"]) + ":" + fmt.Sprint(r["serial"])
		r["name"] = id
		r["ref"] = plugin.ResourceIdentity{Kind: "session", Name: id, UID: id}
	})
}

func sessionOverview(rc *plugin.RequestContext) (any, error) {
	id := strings.TrimSpace(rc.Param("id"))
	sid, serial, _ := strings.Cut(id, ":")
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	session, err := sqlrows.First(catalogRows(rc.Ctx, s, `
SELECT sid, serial# AS serial, username, status, machine, program, module, action, client_identifier, logon_time
FROM v$session
WHERE sid = :1 AND (:2 IS NULL OR serial# = :2)`, "", []any{sid, nullIfEmpty(serial)}))
	if err != nil && isPrivilegeError(err) {
		return row{"sid": sid, "serial": serial, "note": "Session details require V$SESSION privileges."}, nil
	}
	return session, err
}

// killSession terminates a session by SID,SERIAL#. The id carried by a session
// resource ref is "sid:serial"; both are validated as integers and rebuilt into
// the quoted-literal 'sid,serial' Oracle expects — never string-interpolated as
// identifiers.
func killSession(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, func() (string, error) {
		sid, serial, err := sessionSidSerial(rc.Param("id"))
		if err != nil {
			return "", err
		}
		return "ALTER SYSTEM KILL SESSION '" + sid + "," + serial + "' IMMEDIATE", nil
	})
}

// sessionSidSerial splits and validates a "sid:serial" session id into the two
// integer components used to build a KILL SESSION target.
func sessionSidSerial(id string) (string, string, error) {
	sidRaw, serialRaw, ok := strings.Cut(strings.TrimSpace(id), ":")
	if !ok {
		return "", "", fmt.Errorf("%w: session id must be sid:serial", plugin.ErrInvalidInput)
	}
	sid, err := numericToken(sidRaw)
	if err != nil {
		return "", "", err
	}
	serial, err := numericToken(serialRaw)
	if err != nil {
		return "", "", err
	}
	return sid, serial, nil
}

// numericToken accepts only an unsigned integer, guarding the KILL SESSION
// literal against any injection through the sid/serial values.
func numericToken(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("%w: a numeric value is required", plugin.ErrInvalidInput)
	}
	if _, err := strconv.ParseUint(raw, 10, 64); err != nil {
		return "", fmt.Errorf("%w: value must be a non-negative integer", plugin.ErrInvalidInput)
	}
	return raw, nil
}

// dropUser drops an Oracle user (schema) and everything it owns.
func dropUser(rc *plugin.RequestContext) (any, error) {
	return alterUser(rc, func(user string) (string, error) {
		return "DROP USER " + user + " CASCADE", nil
	})
}

// alterUser runs the statement build returns for the route's quoted user.
func alterUser(rc *plugin.RequestContext, build func(user string) (string, error)) (any, error) {
	return runDDL(rc, func() (string, error) {
		name, err := names.Ident(rc.Param("user"))
		if err != nil {
			return "", err
		}
		return build(quoteIdent(name))
	})
}

func lockUser(rc *plugin.RequestContext) (any, error) {
	return alterUser(rc, func(user string) (string, error) {
		return "ALTER USER " + user + " ACCOUNT LOCK", nil
	})
}

func unlockUser(rc *plugin.RequestContext) (any, error) {
	return alterUser(rc, func(user string) (string, error) {
		return "ALTER USER " + user + " ACCOUNT UNLOCK", nil
	})
}

func grantUser(rc *plugin.RequestContext) (any, error) {
	return alterUser(rc, func(user string) (string, error) {
		var req struct {
			Privileges any `json:"privileges" validate:"required"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		privs, err := grantPrivileges(req.Privileges)
		if err != nil {
			return "", err
		}
		return "GRANT " + strings.Join(privs, ", ") + " TO " + user, nil
	})
}

// grantPrivileges validates a list of roles/system privileges. Each is a SQL
// keyword (possibly multi-word, e.g. CREATE SESSION), not a quoted identifier,
// so it must contain only letters, digits, underscores, and single spaces.
func grantPrivileges(value any) ([]string, error) {
	var raw []string
	switch t := value.(type) {
	case string:
		raw = strings.Split(t, ",")
	case []string:
		raw = t
	case []any:
		for _, item := range t {
			raw = append(raw, fmt.Sprint(item))
		}
	default:
		return nil, fmt.Errorf("%w: privileges must be a list", plugin.ErrInvalidInput)
	}
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		priv, err := safePrivilege(p)
		if err != nil {
			return nil, err
		}
		if priv != "" {
			out = append(out, priv)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: at least one privilege is required", plugin.ErrInvalidInput)
	}
	return out, nil
}

func safePrivilege(raw string) (string, error) {
	priv := strings.ToUpper(strings.Join(strings.Fields(raw), " "))
	if priv == "" {
		return "", nil
	}
	for _, r := range priv {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != ' ' {
			return "", fmt.Errorf("%w: privilege contains unsupported characters", plugin.ErrInvalidInput)
		}
	}
	return priv, nil
}

func tableRows(rc *plugin.RequestContext) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	req, err := rc.Page()
	if err != nil {
		return nil, err
	}
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	limit := min(req.Limit, s.opts.RowLimit)
	offset, err := paging.Offset(req.Cursor)
	if err != nil {
		return nil, err
	}
	filter := req.Search()
	var cols []string
	if filter != "" {
		cols, err = columnNames(rc.Ctx, s, owner, name)
		if err != nil {
			return nil, err
		}
	}
	// Keep Oracle's real (uppercase) column names here so the editable grid's
	// quoted UPDATE/DELETE identifiers match; the primary key uses the same case.
	pk, err := primaryKeyColumns(rc.Ctx, s, owner, name)
	if err != nil {
		return nil, err
	}
	// Paging on the primary key rides its index; a keyless table or a view falls
	// back to the first column below, because Oracle's row-limiting clause is
	// non-deterministic without an ORDER BY and pages could then repeat rows.
	orderBy := ""
	if len(pk) > 0 {
		quoted := make([]string, 0, len(pk))
		for _, col := range pk {
			quoted = append(quoted, quoteIdent(col))
		}
		orderBy = " ORDER BY " + strings.Join(quoted, ", ")
	}
	if len(req.Sort) > 0 {
		col, err := names.Ident(req.Sort[0].Field)
		if err != nil {
			return nil, err
		}
		dir := "ASC"
		if req.Sort[0].Desc {
			dir = "DESC"
		}
		orderBy = " ORDER BY " + quoteIdent(col) + " " + dir
	}
	if orderBy == "" {
		orderBy = " ORDER BY 1"
	}
	// godror binds :N by order of appearance, so the WHERE clause (which precedes
	// OFFSET in the text) must take the first placeholders and OFFSET/FETCH follow.
	dataClause, dataSearch := oracleSearchClause(cols, filter, 1)
	dataWhere := ""
	if dataClause != "" {
		dataWhere = " WHERE " + dataClause
	}
	offsetPh := dialect.Placeholder(len(dataSearch) + 1)
	fetchPh := dialect.Placeholder(len(dataSearch) + 2)
	// One row past the page tells us whether a next page exists, so the grid
	// never pays for a COUNT(*) over the whole table.
	dataArgs := append(append([]any{}, dataSearch...), offset, limit+1)
	rows, err := queryRows(rc.Ctx, s, fmt.Sprintf("SELECT * FROM %s%s%s OFFSET %s ROWS FETCH NEXT %s ROWS ONLY", qualified(owner, name), dataWhere, orderBy, offsetPh, fetchPh), dataArgs)
	if err != nil {
		return nil, err
	}
	next := ""
	if len(rows) > limit {
		rows = rows[:limit]
		next = strconv.Itoa(offset + limit)
	}
	sqlrows.AttachKeys(rows, pk, s.opts.RedactPatterns)
	fks, err := foreignKeys(rc.Ctx, s, owner, name)
	if err != nil {
		return nil, err
	}
	sqlrows.AttachLinks(rows, fks)
	sqlrows.Redact(rows, s.opts.RedactPatterns)
	return plugin.Page[row]{Items: rows, NextCursor: next}, nil
}

// foreignKeys maps each FK column (real uppercase name, matching the grid's
// columns) to the referenced table's ref, attached under the generic "_links"
// field the grid renders as links.
func foreignKeys(ctx context.Context, s *Session, owner, table string) (map[string]plugin.ResourceIdentity, error) {
	rows, err := catalogRows(ctx, s, `
SELECT cc.column_name AS col, rc.owner AS ref_owner, rc.table_name AS ref_table
FROM all_constraints c
JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
JOIN all_constraints rc ON rc.owner = c.r_owner AND rc.constraint_name = c.r_constraint_name
WHERE c.constraint_type = 'R' AND c.owner = :1 AND c.table_name = :2`, "", []any{owner, table})
	if err != nil {
		return nil, err
	}
	out := map[string]plugin.ResourceIdentity{}
	for _, r := range rows {
		out[fmt.Sprint(r["col"])] = objectRef("table", fmt.Sprint(r["ref_owner"]), fmt.Sprint(r["ref_table"]))
	}
	return out, nil
}

func tableColumnsRoute(rc *plugin.RequestContext) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := catalogRows(rc.Ctx, s, `
SELECT c.column_name AS name,
       c.data_type || CASE
         WHEN c.data_type IN ('VARCHAR2','NVARCHAR2','CHAR','NCHAR') THEN '(' || c.char_length || ')'
         WHEN c.data_type = 'NUMBER' AND c.data_precision IS NOT NULL THEN '(' || c.data_precision || COALESCE(',' || c.data_scale, '') || ')'
         ELSE ''
       END AS type,
       CASE WHEN c.nullable = 'Y' THEN 1 ELSE 0 END AS nullable,
       c.data_default AS default_value,
       c.column_id AS position,
       cc.comments
FROM all_tab_columns c
LEFT JOIN all_col_comments cc ON cc.owner = c.owner AND cc.table_name = c.table_name AND cc.column_name = c.column_name
WHERE c.owner = :1 AND c.table_name = :2
ORDER BY c.column_id`, "", []any{owner, name})
	if err != nil {
		return nil, err
	}
	pk, err := primaryKeyColumns(rc.Ctx, s, owner, name)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		r["default"] = r["default_value"]
		delete(r, "default_value")
		r["nullable"] = sqldb.Boolish(r["nullable"])
	}
	sqlrows.AnnotateColumns(rows, map[string]any{"id": rc.Param("id")}, pk, s.opts.RedactPatterns, nil)
	return pageRows(rc, rows)
}

// objectDetailRows lists dictionary rows about the route's object, each
// stamped with its id and passed through decorate.
func objectDetailRows(rc *plugin.RequestContext, query string, decorate func(row)) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	id := rc.Param("id")
	return listCatalog(rc, query, "", []any{owner, name}, func(r row) {
		decorate(r)
		r["id"] = id
	})
}

func tableIndexes(rc *plugin.RequestContext) (any, error) {
	return objectDetailRows(rc, `
SELECT i.index_name AS name,
       LISTAGG(ic.column_name, ', ') WITHIN GROUP (ORDER BY ic.column_position) AS columns,
       CASE WHEN i.uniqueness = 'UNIQUE' THEN 1 ELSE 0 END AS unique_flag,
       i.index_type AS type,
       i.status
FROM all_indexes i
JOIN all_ind_columns ic ON ic.index_owner = i.owner AND ic.index_name = i.index_name
WHERE i.table_owner = :1 AND i.table_name = :2
GROUP BY i.index_name, i.uniqueness, i.index_type, i.status
ORDER BY i.index_name`, func(r row) {
		r["unique"] = sqldb.Boolish(r["unique_flag"])
		delete(r, "unique_flag")
	})
}

func tableConstraints(rc *plugin.RequestContext) (any, error) {
	return objectDetailRows(rc, `
SELECT c.constraint_name AS name,
       DECODE(c.constraint_type, 'P','PRIMARY KEY','R','FOREIGN KEY','U','UNIQUE','C','CHECK', c.constraint_type) AS type,
       LISTAGG(cc.column_name, ', ') WITHIN GROUP (ORDER BY cc.position) AS columns,
       CASE WHEN r.owner IS NULL THEN NULL ELSE r.owner || '.' || r.table_name || '.' || r.constraint_name END AS referenced,
       c.status
FROM all_constraints c
LEFT JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
LEFT JOIN all_constraints r ON r.owner = c.r_owner AND r.constraint_name = c.r_constraint_name
WHERE c.owner = :1 AND c.table_name = :2
GROUP BY c.constraint_name, c.constraint_type, r.owner, r.table_name, r.constraint_name, c.status
ORDER BY c.constraint_name`, func(row) {})
}

func viewDefinition(rc *plugin.RequestContext) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	return catalogRow(rc, `
SELECT text AS definition
FROM all_views
WHERE owner = :1 AND view_name = :2`, "", owner, name)
}

func sourceDefinition(rc *plugin.RequestContext) (any, error) {
	return sourceByType(rc, "")
}

func packageSpec(rc *plugin.RequestContext) (any, error) {
	return sourceByType(rc, "PACKAGE")
}

func packageBody(rc *plugin.RequestContext) (any, error) {
	return sourceByType(rc, "PACKAGE BODY")
}

func sourceByType(rc *plugin.RequestContext, objectType string) (any, error) {
	owner, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	args := []any{owner, name}
	filter := ""
	if objectType != "" {
		filter = " AND type = :3"
		args = append(args, objectType)
	}
	rows, err := catalogRows(rc.Ctx, s, `
SELECT line, text
FROM all_source
WHERE owner = :1 AND name = :2`+filter+`
ORDER BY line`, "", args)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, plugin.ErrNotFound
	}
	return row{"definition": strings.Join(sqlrows.Strings(rows, "text"), "")}, nil
}

func completionRoute(rc *plugin.RequestContext) (any, error) {
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	items := sqldb.NewCompletions("SELECT", "FROM", "WHERE", "ORDER BY", "FETCH FIRST", "INSERT", "UPDATE", "DELETE", "CREATE TABLE", "ALTER TABLE", "BEGIN", "EXCEPTION")
	rows, err := catalogRows(rc.Ctx, s, `
SELECT owner, table_name, column_name
FROM all_tab_columns
WHERE rownum <= 500
ORDER BY owner, table_name, column_id`, "", nil)
	if err == nil {
		for _, r := range rows {
			owner, table := fmt.Sprint(r["owner"]), fmt.Sprint(r["table_name"])
			items.Add(
				sqldb.CompletionItem{Label: owner, Type: "namespace", Detail: "schema"},
				sqldb.CompletionItem{Label: table, Type: "table", Detail: owner},
				sqldb.CompletionItem{Label: fmt.Sprint(r["column_name"]), Type: "property", Detail: owner + "." + table},
			)
		}
	}
	return items.Items(), nil
}

func createTable(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, func() (string, error) {
		owner, err := names.Ident(rc.Param("schema"))
		if err != nil {
			return "", err
		}
		var req struct {
			Name    string `json:"name" validate:"required"`
			Columns any    `json:"columns" validate:"required"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		table, err := names.Ident(req.Name)
		if err != nil {
			return "", err
		}
		columns, err := sqldb.ParseColumnSpecs(req.Columns, ddlColumn)
		if err != nil {
			return "", err
		}
		return "CREATE TABLE " + qualified(owner, table) + " (" + strings.Join(columns, ", ") + ")", nil
	})
}

func addColumn(rc *plugin.RequestContext) (any, error) {
	return alterObject(rc, func() (string, error) {
		var req sqldb.NewColumn
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		column, err := ddlColumn(req.Spec())
		if err != nil {
			return "", err
		}
		return "ADD " + column, nil
	})
}

// alterObject runs ALTER TABLE on the route's object with the clause build returns.
func alterObject(rc *plugin.RequestContext, build func() (string, error)) (any, error) {
	return objectDDL(rc, func(owner, table string) (string, error) {
		clause, err := build()
		if err != nil {
			return "", err
		}
		return "ALTER TABLE " + qualified(owner, table) + " " + clause, nil
	})
}

// objectDDL runs the statement build returns for the route's object.
func objectDDL(rc *plugin.RequestContext, build func(owner, name string) (string, error)) (any, error) {
	return runDDL(rc, func() (string, error) {
		owner, name, err := objectIdent(rc)
		if err != nil {
			return "", err
		}
		return build(owner, name)
	})
}

// alterNamed runs ALTER TABLE with the clause build returns for the quoted
// column or constraint the route names.
func alterNamed(rc *plugin.RequestContext, build func(column string) (string, error)) (any, error) {
	return alterObject(rc, func() (string, error) {
		column, err := names.Ident(rc.Param("name"))
		if err != nil {
			return "", err
		}
		return build(quoteIdent(column))
	})
}

func dropColumn(rc *plugin.RequestContext) (any, error) {
	return alterNamed(rc, func(column string) (string, error) {
		return "DROP COLUMN " + column, nil
	})
}

// createSchema creates an Oracle schema, which is a user: CREATE USER plus a
// minimal grant and unlimited quota so the new owner can create objects.
func createSchema(rc *plugin.RequestContext) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	var req struct {
		Name     string `json:"name" validate:"required"`
		Password string `json:"password" validate:"required"`
	}
	if err := rc.Bind(&req); err != nil {
		return nil, err
	}
	name, err := names.Ident(req.Name)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Password) == "" {
		return nil, fmt.Errorf("%w: password is required", plugin.ErrInvalidInput)
	}
	// The password is a quoted literal, not an identifier, so escape single quotes.
	password := "\"" + strings.ReplaceAll(req.Password, `"`, `""`) + "\""
	stmts := []string{
		"CREATE USER " + quoteIdent(name) + " IDENTIFIED BY " + password,
		"ALTER USER " + quoteIdent(name) + " QUOTA UNLIMITED ON USERS",
		"GRANT CONNECT, RESOURCE TO " + quoteIdent(name),
	}
	for _, stmt := range stmts {
		if err := s.exec(rc.Ctx, stmt); err != nil {
			return nil, err
		}
	}
	return actionResult{OK: true}, nil
}

func dropSchema(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, func() (string, error) {
		name, err := names.Ident(rc.Param("schema"))
		if err != nil {
			return "", err
		}
		return "DROP USER " + quoteIdent(name) + " CASCADE", nil
	})
}

func renameTable(rc *plugin.RequestContext) (any, error) {
	return alterObject(rc, func() (string, error) {
		var req struct {
			Name string `json:"name" validate:"required"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		to, err := names.Ident(req.Name)
		if err != nil {
			return "", err
		}
		return "RENAME TO " + quoteIdent(to), nil
	})
}

func alterColumn(rc *plugin.RequestContext) (any, error) {
	return alterObject(rc, func() (string, error) {
		var req struct {
			Type     string `json:"type" validate:"required"`
			Nullable bool   `json:"nullable"`
			Default  string `json:"default"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		clause, err := alterColumnClause(rc.Param("name"), req.Type, req.Nullable, req.Default)
		if err != nil {
			return "", err
		}
		return "MODIFY (" + clause + ")", nil
	})
}

func renameColumn(rc *plugin.RequestContext) (any, error) {
	return alterNamed(rc, func(column string) (string, error) {
		var req struct {
			To string `json:"to" validate:"required"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		to, err := names.Ident(req.To)
		if err != nil {
			return "", err
		}
		return "RENAME COLUMN " + column + " TO " + quoteIdent(to), nil
	})
}

func addConstraint(rc *plugin.RequestContext) (any, error) {
	return alterObject(rc, func() (string, error) {
		var req sqldb.Constraint
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		clause, err := names.Constraint(req)
		if err != nil {
			return "", err
		}
		return "ADD " + clause, nil
	})
}

func dropConstraint(rc *plugin.RequestContext) (any, error) {
	return alterNamed(rc, func(constraint string) (string, error) {
		return "DROP CONSTRAINT " + constraint, nil
	})
}

func createIndex(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, func(owner, table string) (string, error) {
		var req struct {
			Name    string `json:"name" validate:"required"`
			Columns any    `json:"columns" validate:"required"`
			Unique  bool   `json:"unique"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		name, err := names.Ident(req.Name)
		if err != nil {
			return "", err
		}
		return sqldb.IndexStatement(quoteIdent, qualified(owner, name), qualified(owner, table), req.Columns, req.Unique)
	})
}

func dropIndex(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, func(owner, _ string) (string, error) {
		name, err := names.Ident(rc.Param("name"))
		if err != nil {
			return "", err
		}
		return "DROP INDEX " + qualified(owner, name), nil
	})
}

func insertRow(rc *plugin.RequestContext) (any, error) {
	s, owner, table, m, err := rowMutationInput(rc)
	if err != nil {
		return nil, err
	}
	return sqlaction.Insert(rc.Ctx, s.execArgs, dialect, qualified(owner, table), m, "")
}

func updateRow(rc *plugin.RequestContext) (any, error) {
	return keyedRowMutation(rc, false)
}

func deleteRow(rc *plugin.RequestContext) (any, error) {
	return keyedRowMutation(rc, true)
}

func rowMutationInput(rc *plugin.RequestContext) (*Session, string, string, sqldb.RowMutation, error) {
	m, err := sqlaction.BindMutation(rc, writableSession, objectIdent)
	return m.Session, m.Scope, m.Table, m.RowMutation, err
}

// keyedRowMutation runs an UPDATE or DELETE only after confirming the client's
// key is exactly the table's primary key and that it affects a single row.
func keyedRowMutation(rc *plugin.RequestContext, del bool) (any, error) {
	s, owner, table, m, err := rowMutationInput(rc)
	if err != nil {
		return nil, err
	}
	pk, err := primaryKeyColumns(rc.Ctx, s, owner, table)
	if err != nil {
		return nil, err
	}
	return sqlaction.Keyed(rc.Ctx, s.execArgs, dialect, qualified(owner, table), pk, m, del)
}

// oracleSearchClause builds a case-insensitive "contains" filter across cols.
// It uses TO_CHAR rather than CAST(... AS VARCHAR2): casting a numeric column
// trips ORA-01722 when compared to the '%term%' pattern.
func oracleSearchClause(cols []string, term string, start int) (string, []any) {
	term = strings.TrimSpace(term)
	if term == "" || len(cols) == 0 {
		return "", nil
	}
	pattern := "%" + term + "%"
	parts := make([]string, 0, len(cols))
	args := make([]any, 0, len(cols))
	n := start
	for _, c := range cols {
		col, err := names.Ident(c)
		if err != nil {
			continue
		}
		parts = append(parts, "UPPER(TO_CHAR("+quoteIdent(col)+")) LIKE UPPER("+dialect.Placeholder(n)+")")
		args = append(args, pattern)
		n++
	}
	if len(parts) == 0 {
		return "", nil
	}
	return "(" + strings.Join(parts, " OR ") + ")", args
}

// columnNames returns a table's column names in order, for the data grid's
// free-text search across every column.
func columnNames(ctx context.Context, s *Session, owner, table string) ([]string, error) {
	rows, err := catalogRows(ctx, s, `
SELECT column_name AS name FROM all_tab_columns
WHERE owner = :1 AND table_name = :2
ORDER BY column_id`, "", []any{owner, table})
	return sqlrows.Strings(rows, "name"), err
}

// primaryKeyColumns returns the real (unquoted, Oracle-uppercase) primary-key
// column names so the editable grid's UPDATE/DELETE match by quoted identifier.
func primaryKeyColumns(ctx context.Context, s *Session, owner, table string) ([]string, error) {
	rows, err := catalogRows(ctx, s, `
SELECT cc.column_name AS name
FROM all_constraints c
JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
WHERE c.constraint_type = 'P' AND c.owner = :1 AND c.table_name = :2
ORDER BY cc.position`, "", []any{owner, table})
	return sqlrows.Strings(rows, "name"), err
}

func truncateTable(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, qualifiedAfter("TRUNCATE TABLE "))
}

func dropTable(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, qualifiedAfter("DROP TABLE "))
}

func dropView(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, qualifiedAfter("DROP VIEW "))
}

func qualifiedAfter(prefix string) func(owner, name string) (string, error) {
	return func(owner, name string) (string, error) { return prefix + qualified(owner, name), nil }
}

// runDDL runs the statement build returns on a writable connection.
func runDDL(rc *plugin.RequestContext, build func() (string, error)) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlaction.Run(rc.Ctx, s.exec, "", build)
}

func cancelQuery(rc *plugin.RequestContext) (any, error) {
	s, err := oracleSession(rc)
	if err != nil {
		return nil, err
	}
	return actionResult{OK: len(s.running.CancelAll()) > 0}, nil
}

func queryStream(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, err := oracleSession(rc)
	if err != nil {
		return err
	}
	schema := configval.String(rc.Param("schema"), s.opts.Username)
	return sqlconsole.Stream[sqldb.QueryResult]{
		Policy:         s.policy(),
		ConfirmMessage: "This Oracle statement can change data, schema, PL/SQL state, or privileges. Review it before running.",
		Denied:         []func(error) bool{auditresult.Is(plugin.ErrForbidden)},
		Execute: func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
			return executeQueryRequest(ctx, s, schema, req)
		},
	}.Serve(rc, client)
}

func (s *Session) policy() sqlconsole.Policy {
	return sqlconsole.Policy{ReadOnly: s.opts.ReadOnly, RequireConfirm: s.opts.RequireConfirm, IsReadOnly: isReadOnlyStatement, IsDestructive: isDestructiveStatement}
}

// executeQueryRequest runs the editor's statements on one connection with its
// current schema set, so an ALTER SESSION in the script carries over to later
// statements. An unusable schema name leaves the user's own schema current.
func executeQueryRequest(parent context.Context, s *Session, schema string, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
	statements, err := s.policy().Statements(req.Query, req.Confirm)
	if err != nil {
		return sqldb.QueryResult{}, err
	}
	ctx, release := s.running.Begin(parent, s.opts.QueryTimeout)
	defer release()
	setup := ""
	if current, err := names.Ident(schema); err == nil {
		setup = "ALTER SESSION SET CURRENT_SCHEMA = " + quoteIdent(current)
	}
	result, err := sqlexec.Pinned(ctx, s.db, setup, func(r sqlexec.Runner) (sqldb.QueryResult, error) {
		return sqlexec.Script(ctx, r, statements, func(statement string) sqlexec.Statement {
			return sqlexec.Statement{ReturnsRows: statementReturnsRows(statement), RowLimit: s.opts.RowLimit, RedactPatterns: s.opts.RedactPatterns, ColumnName: strings.ToLower}
		})
	})
	return result, oracleErr(err)
}

func queryRows(ctx context.Context, s *Session, sqlText string, args []any) ([]row, error) {
	rows, _, err := queryRowsCapped(ctx, s, sqlText, args, scanCap)
	return rows, err
}

// queryRowsCapped stops materializing at limit and reports whether the result
// set still had rows.
func queryRowsCapped(ctx context.Context, s *Session, sqlText string, args []any, limit int) ([]row, bool, error) {
	rows, truncated, err := sqlexec.Query(ctx, s.db, s.opts.QueryTimeout, limit, sqlText, args...)
	return rows, truncated, oracleErr(err)
}

func statementReturnsRows(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT", "WITH":
		return true
	default:
		return false
	}
}

func isReadOnlyStatement(statement string) bool {
	return statementReturnsRows(statement)
}

func isDestructiveStatement(statement string) bool {
	return !isReadOnlyStatement(statement)
}

// pageRows slices a listing materialized by queryRows, which stops at scanCap. A
// full scan window means the dictionary may have had more rows, so the page is
// reported as truncated rather than counted.
func pageRows(rc *plugin.RequestContext, rows []row) (plugin.Page[row], error) {
	return sqlrows.Page(rc, rows, len(rows) >= scanCap)
}

func treeFromPage(rc *plugin.RequestContext, kind string, iconName string, labelKey string, load func(*plugin.RequestContext) (any, error)) (any, error) {
	page, err := sqltree.PageOf(load(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.Nodes(page, func(r row) (plugin.TreeNode, bool) {
		ref, ok := sqltree.Ref(r)
		label := fmt.Sprint(r[labelKey])
		if owner := fmt.Sprint(r["owner"]); owner != "" && owner != "<nil>" && kind != "schema" && kind != "user" && owner != label {
			label = owner + "." + label
		}
		node := sqltree.Leaf(ref, label, lucide.Icon(iconName))
		node.Key = kind + ":" + ref.UID
		return node, ok
	}), nil
}

func ddlColumn(spec sqldb.ColumnSpec) (string, error) {
	return names.Column(spec, false)
}

// alterColumnClause builds the body of an Oracle ALTER TABLE ... MODIFY (...)
// for one column: type, an optional default, and NULL/NOT NULL.
func alterColumnClause(column, dataType string, nullable bool, def string) (string, error) {
	col, err := names.Ident(column)
	if err != nil {
		return "", err
	}
	dataType = strings.TrimSpace(dataType)
	if !sqldb.SafeType(dataType) {
		return "", fmt.Errorf("%w: unsafe column type", plugin.ErrInvalidInput)
	}
	parts := []string{quoteIdent(col), dataType}
	if strings.TrimSpace(def) != "" {
		if !sqldb.SafeDefault(def) {
			return "", fmt.Errorf("%w: unsafe default expression", plugin.ErrInvalidInput)
		}
		parts = append(parts, "DEFAULT "+strings.TrimSpace(def))
	}
	if nullable {
		parts = append(parts, "NULL")
	} else {
		parts = append(parts, "NOT NULL")
	}
	return strings.Join(parts, " "), nil
}

func objectIdent(rc *plugin.RequestContext) (string, string, error) {
	return parseObjectID(rc.Param("id"))
}

func objectID(owner, name string) string {
	return owner + ":" + name
}

func parseObjectID(id string) (string, string, error) {
	owner, name, ok := strings.Cut(id, ":")
	if !ok {
		return "", "", fmt.Errorf("%w: object id is invalid", plugin.ErrInvalidInput)
	}
	owner, err := names.Ident(owner)
	if err != nil {
		return "", "", err
	}
	name, err = names.Ident(name)
	if err != nil {
		return "", "", err
	}
	return owner, name, nil
}

func qualified(owner, name string) string {
	return quoteIdent(owner) + "." + quoteIdent(name)
}

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func ensureWritable(s *Session) error {
	return readonly.Check(s.opts.ReadOnly)
}

func oracleErr(err error) error {
	return sqlexec.Unavailable(err)
}

func (s *Session) exec(ctx context.Context, statement string) error {
	_, err := s.execArgs(ctx, statement)
	return err
}

func (s *Session) execArgs(ctx context.Context, statement string, args ...any) (int64, error) {
	res, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return 0, oracleErr(err)
	}
	affected, _ := res.RowsAffected()
	return affected, nil
}

func isPrivilegeError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "ORA-00942") || strings.Contains(msg, "ORA-01031")
}

func normalizeRowKeys(r row) {
	for key, value := range r {
		lower := strings.ToLower(key)
		if lower != key {
			r[lower] = value
			delete(r, key)
		}
	}
}

func nullIfEmpty(v string) any {
	if strings.TrimSpace(v) == "" || strings.TrimSpace(v) == "<nil>" {
		return nil
	}
	return v
}
