package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/lucide"

	"github.com/charlesng35/shellcn-contrib/shared/auditresult"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/paging"
	"github.com/charlesng35/shellcn-contrib/shared/readonly"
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
	names   = sqldb.Quoted{Quote: quoteIdent, Forbidden: "\x00[]:"}
	dialect = sqldb.Dialect{QuoteIdent: quoteIdent, Placeholder: sqldb.AtPlaceholder}
)

// Scan ceilings. scanCap bounds any catalog listing materialized in memory; the
// graph caps bound the ERD payload shipped to the browser.
const (
	scanCap        = plugin.MaxPageLimit * 10
	graphColumnCap = plugin.MaxPageLimit * 20
	graphEdgeCap   = plugin.MaxPageLimit * 10
)

func routes() []plugin.Route {
	return []plugin.Route{
		{ID: "mssql.databases.tree", Method: plugin.MethodGet, Path: "/tree/databases", Permission: "mssql.databases.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.databases.tree", Handle: treeDatabases},
		{ID: "mssql.databases.list", Method: plugin.MethodGet, Path: "/databases", Permission: "mssql.databases.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.databases.list", Handle: listDatabases},
		{ID: "mssql.database.overview", Method: plugin.MethodGet, Path: "/databases/{database}/overview", Permission: "mssql.databases.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.database.overview", Handle: databaseOverview},
		{ID: "mssql.schemas.tree", Method: plugin.MethodGet, Path: "/tree/schemas", Permission: "mssql.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.schemas.tree", Handle: treeSchemas},
		{ID: "mssql.schemas.list", Method: plugin.MethodGet, Path: "/schemas", Permission: "mssql.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.schemas.list", Handle: listSchemas},
		{ID: "mssql.schema.overview", Method: plugin.MethodGet, Path: "/schemas/{database}/{schema}/overview", Permission: "mssql.schemas.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.schema.overview", Handle: schemaOverview},
		{ID: "mssql.relations.tree", Method: plugin.MethodGet, Path: "/tree/relations", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.relations.tree", Handle: treeRelations},
		{ID: "mssql.tables.list", Method: plugin.MethodGet, Path: "/tables", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.tables.list", Handle: listTables},
		{ID: "mssql.relations.graph", Method: plugin.MethodGet, Path: "/relations/graph", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.relations.graph", Handle: relationGraph},
		{ID: "mssql.views.list", Method: plugin.MethodGet, Path: "/views", Permission: "mssql.views.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.views.list", Handle: listViews},
		{ID: "mssql.view.drop", Method: plugin.MethodDelete, Path: "/views/{id}", Permission: "mssql.views.delete", Risk: plugin.RiskDestructive, AuditEvent: "mssql.view.drop", Handle: dropView},
		{ID: "mssql.procedures.tree", Method: plugin.MethodGet, Path: "/tree/procedures", Permission: "mssql.procedures.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.procedures.tree", Handle: treeProcedures},
		{ID: "mssql.procedures.list", Method: plugin.MethodGet, Path: "/procedures", Permission: "mssql.procedures.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.procedures.list", Handle: listProcedures},
		{ID: "mssql.users.tree", Method: plugin.MethodGet, Path: "/tree/users", Permission: "mssql.users.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.users.tree", Handle: treeUsers},
		{ID: "mssql.users.list", Method: plugin.MethodGet, Path: "/users", Permission: "mssql.users.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.users.list", Handle: listUsers},
		{ID: "mssql.user.overview", Method: plugin.MethodGet, Path: "/users/{database}/{user}/overview", Permission: "mssql.users.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.user.overview", Handle: userOverview},
		{ID: "mssql.jobs.tree", Method: plugin.MethodGet, Path: "/tree/jobs", Permission: "mssql.jobs.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.jobs.tree", Handle: treeJobs},
		{ID: "mssql.jobs.list", Method: plugin.MethodGet, Path: "/jobs", Permission: "mssql.jobs.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.jobs.list", Handle: listJobs},
		{ID: "mssql.job.overview", Method: plugin.MethodGet, Path: "/jobs/{id}/overview", Permission: "mssql.jobs.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.job.overview", Handle: jobOverview},
		{ID: "mssql.job.start", Method: plugin.MethodPost, Path: "/jobs/{name}/start", Permission: "mssql.jobs.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.job.start", Handle: startJob},
		{ID: "mssql.job.enable", Method: plugin.MethodPost, Path: "/jobs/{name}/enable", Permission: "mssql.jobs.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.job.enable", Handle: enableJob},
		{ID: "mssql.job.disable", Method: plugin.MethodPost, Path: "/jobs/{name}/disable", Permission: "mssql.jobs.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.job.disable", Handle: disableJob},
		{ID: "mssql.user.create", Method: plugin.MethodPost, Path: "/users", Permission: "mssql.users.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.user.create", Input: userCreateSchema(), Handle: createUser},
		{ID: "mssql.user.grant", Method: plugin.MethodPost, Path: "/users/{database}/{user}/grant", Permission: "mssql.users.write", Risk: plugin.RiskPrivileged, AuditEvent: "mssql.user.grant", Input: userGrantSchema(), Handle: grantUser},
		{ID: "mssql.user.drop", Method: plugin.MethodDelete, Path: "/users/{database}/{user}", Permission: "mssql.users.delete", Risk: plugin.RiskDestructive, AuditEvent: "mssql.user.drop", Handle: dropUser},
		{ID: "mssql.table.rows", Method: plugin.MethodGet, Path: "/objects/{id}/rows", Permission: "mssql.tables.data.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.table.rows", Handle: tableRows},
		{ID: "mssql.view.rows", Method: plugin.MethodGet, Path: "/objects/{id}/view-rows", Permission: "mssql.views.data.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.view.rows", Handle: tableRows},
		{ID: "mssql.table.columns", Method: plugin.MethodGet, Path: "/objects/{id}/columns", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.table.columns", Handle: tableColumnsRoute},
		{ID: "mssql.table.indexes", Method: plugin.MethodGet, Path: "/objects/{id}/indexes", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.table.indexes", Handle: tableIndexes},
		{ID: "mssql.table.constraints", Method: plugin.MethodGet, Path: "/objects/{id}/constraints", Permission: "mssql.tables.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.table.constraints", Handle: tableConstraints},
		{ID: "mssql.view.definition", Method: plugin.MethodGet, Path: "/objects/{id}/view-definition", Permission: "mssql.views.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.view.definition", Handle: objectDefinition},
		{ID: "mssql.procedure.definition", Method: plugin.MethodGet, Path: "/objects/{id}/procedure-definition", Permission: "mssql.procedures.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.procedure.definition", Handle: objectDefinition},
		{ID: "mssql.completion", Method: plugin.MethodGet, Path: "/completion", Permission: "mssql.databases.read", Risk: plugin.RiskSafe, AuditEvent: "mssql.completion", Handle: completionRoute},
		{ID: "mssql.table.row.insert", Method: plugin.MethodPost, Path: "/objects/{id}/rows", Permission: "mssql.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.table.row.insert", Handle: insertRow},
		{ID: "mssql.table.row.update", Method: plugin.MethodPatch, Path: "/objects/{id}/rows", Permission: "mssql.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.table.row.update", Handle: updateRow},
		{ID: "mssql.table.row.delete", Method: plugin.MethodDelete, Path: "/objects/{id}/rows", Permission: "mssql.tables.data.delete", Risk: plugin.RiskDestructive, AuditEvent: "mssql.table.row.delete", Handle: deleteRow},
		{ID: "mssql.database.create", Method: plugin.MethodPost, Path: "/databases", Permission: "mssql.databases.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.database.create", Input: databaseCreateSchema(), Handle: createDatabase},
		{ID: "mssql.database.drop", Method: plugin.MethodDelete, Path: "/databases/{database}", Permission: "mssql.databases.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "mssql.database.drop", Handle: dropDatabase},
		{ID: "mssql.schema.create", Method: plugin.MethodPost, Path: "/databases/{database}/schemas", Permission: "mssql.schemas.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.schema.create", Input: schemaCreateSchema(), Handle: createSchema},
		{ID: "mssql.schema.drop", Method: plugin.MethodDelete, Path: "/schemas/{database}/{schema}", Permission: "mssql.schemas.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "mssql.schema.drop", Handle: dropSchema},
		{ID: "mssql.table.create", Method: plugin.MethodPost, Path: "/schemas/{database}/{schema}/tables", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.table.create", Input: tableCreateSchema(), Handle: createTable},
		{ID: "mssql.table.rename", Method: plugin.MethodPost, Path: "/objects/{id}/rename", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.table.rename", Input: tableRenameSchema(), Handle: renameTable},
		{ID: "mssql.column.add", Method: plugin.MethodPost, Path: "/objects/{id}/columns", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.column.add", Input: columnAddSchema(), Handle: addColumn},
		{ID: "mssql.column.alter", Method: plugin.MethodPost, Path: "/objects/{id}/columns/alter", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.column.alter", Input: columnAlterSchema(), Handle: alterColumn},
		{ID: "mssql.column.drop", Method: plugin.MethodPost, Path: "/objects/{id}/columns/drop", Permission: "mssql.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "mssql.column.drop", Handle: dropColumn},
		{ID: "mssql.constraint.add", Method: plugin.MethodPost, Path: "/objects/{id}/constraints", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.constraint.add", Input: constraintAddSchema(), Handle: addConstraint},
		{ID: "mssql.constraint.drop", Method: plugin.MethodPost, Path: "/objects/{id}/constraints/drop", Permission: "mssql.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "mssql.constraint.drop", Handle: dropConstraint},
		{ID: "mssql.index.create", Method: plugin.MethodPost, Path: "/objects/{id}/indexes", Permission: "mssql.tables.write", Risk: plugin.RiskWrite, AuditEvent: "mssql.index.create", Input: indexCreateSchema(), Handle: createIndex},
		{ID: "mssql.index.drop", Method: plugin.MethodPost, Path: "/objects/{id}/indexes/drop", Permission: "mssql.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "mssql.index.drop", Handle: dropIndex},
		{ID: "mssql.table.truncate", Method: plugin.MethodPost, Path: "/objects/{id}/truncate", Permission: "mssql.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "mssql.table.truncate", Handle: truncateTable},
		{ID: "mssql.table.drop", Method: plugin.MethodDelete, Path: "/objects/{id}", Permission: "mssql.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "mssql.table.drop", Handle: dropTable},
		{ID: "mssql.query", Method: plugin.MethodWS, Path: "/query", Permission: "mssql.query.execute", Risk: plugin.RiskPrivileged, AuditEvent: "mssql.query", Stream: queryStream},
		{ID: "mssql.query.cancel", Method: plugin.MethodPost, Path: "/query/cancel", Permission: "mssql.query.cancel", Risk: plugin.RiskWrite, AuditEvent: "mssql.query.cancel", Handle: cancelQuery},
	}
}

func mssqlSession(rc *plugin.RequestContext) (*Session, error) {
	return unwrap(rc.Session)
}

func writableSession(rc *plugin.RequestContext) (*Session, error) {
	return sessions.As[*Session](rc.Session, errNoSession, ensureWritable)
}

func objectColumns() *plugin.DataSource {
	return &plugin.DataSource{RouteID: "mssql.table.columns", Params: objectParams()}
}

func databaseCreateSchema() *plugin.Schema {
	return sqlplugin.Form("Database", sqlplugin.NameField("Database name"))
}

func tableCreateSchema() *plugin.Schema {
	return sqlplugin.Form("Table",
		sqlplugin.NameField("Table name"),
		sqldb.ColumnsArrayField(sqldb.ColumnsField{TypePlaceholder: "bigint", TypeSuggestions: []string{"int", "bigint", "smallint", "tinyint", "bit", "decimal(18,2)", "money", "float", "real", "char(1)", "varchar(255)", "varchar(max)", "nvarchar(255)", "nvarchar(max)", "text", "date", "datetime2", "datetime", "time", "uniqueidentifier", "varbinary(max)"}, Default: true, Primary: true, Unique: true}),
	)
}

func columnAddSchema() *plugin.Schema {
	return sqlplugin.ColumnSchema("nvarchar(255)", true)
}

func indexCreateSchema() *plugin.Schema {
	return sqlplugin.IndexSchema(objectColumns())
}

func schemaCreateSchema() *plugin.Schema {
	return sqlplugin.Form("Schema", sqlplugin.NameField("Schema name"))
}

func tableRenameSchema() *plugin.Schema {
	return sqlplugin.Form("Rename", sqlplugin.NameField("New table name"))
}

func columnAlterSchema() *plugin.Schema {
	return sqlplugin.Form("Column",
		plugin.Field{Key: "name", Label: "Column", Type: plugin.FieldMultiSelect, Required: true, OptionsSource: objectColumns()},
		plugin.Field{Key: "type", Label: "New type", Type: plugin.FieldText, Required: true, Default: "nvarchar(255)"},
		plugin.Field{Key: "nullable", Label: "Nullable", Type: plugin.FieldToggle, Default: true},
	)
}

func constraintAddSchema() *plugin.Schema {
	return sqlplugin.ConstraintSchema(objectColumns(), sqlplugin.ConstraintHelp{
		Columns:    "Columns for PRIMARY KEY, UNIQUE, or FOREIGN KEY.",
		Check:      "Boolean expression for a CHECK constraint, e.g. [age] >= 0.",
		RefTable:   "Schema-qualified target for a FOREIGN KEY, e.g. dbo.people.",
		RefColumns: "Comma-separated referenced columns for a FOREIGN KEY.",
	})
}

func userCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "User", Fields: []plugin.Field{
		{Key: "database", Label: "Database", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}, Help: "Database in which to create the user."},
		{Key: "name", Label: "User name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, Help: "Sets up a server login with this password; leave blank to create a user for an existing login."},
		{Key: "login", Label: "Existing login", Type: plugin.FieldText, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}, Help: "Map the user to this existing server login instead of creating one."},
	}}}}
}

func userGrantSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Grant", Fields: []plugin.Field{
		{Key: "permission", Label: "Permission", Type: plugin.FieldSelect, Required: true, Default: "SELECT", Options: []plugin.Option{
			{Label: "SELECT", Value: "SELECT"},
			{Label: "INSERT", Value: "INSERT"},
			{Label: "UPDATE", Value: "UPDATE"},
			{Label: "DELETE", Value: "DELETE"},
			{Label: "EXECUTE", Value: "EXECUTE"},
			{Label: "REFERENCES", Value: "REFERENCES"},
			{Label: "CONTROL", Value: "CONTROL"},
			{Label: "ALTER", Value: "ALTER"},
			{Label: "VIEW DEFINITION", Value: "VIEW DEFINITION"},
		}},
	}}}}
}

// treeDatabases → treeSchemas → treeRelations form the hierarchical drill-down
// (database → schema → table/view), TablePlus-style.
func treeDatabases(rc *plugin.RequestContext) (any, error) {
	page, err := sqltree.PageOf(listDatabases(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.NamedBranches(page, "database", "db:", lucide.Icon("database"), "mssql.schemas.tree", "database"), nil
}

func treeSchemas(rc *plugin.RequestContext) (any, error) {
	page, err := sqltree.PageOf(listSchemas(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.ScopedBranches(page, "schema:", "name", "database", "schema", lucide.Icon("folder-tree"), "mssql.relations.tree"), nil
}

func treeRelations(rc *plugin.RequestContext) (any, error) {
	return sqltree.RelationsOf(rc, listTables, listViews, lucide.Icon("table-2"), lucide.Icon("panel-top"))
}

func treeProcedures(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "procedure", "function-square", "name", listProcedures)
}

func treeUsers(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "user", "user", "name", listUsers)
}

func treeJobs(rc *plugin.RequestContext) (any, error) {
	return treeFromPage(rc, "job", "calendar-clock", "name", listJobs)
}

func listDatabases(rc *plugin.RequestContext) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := queryRows(rc.Ctx, s, `
SELECT name, state_desc AS state, recovery_model_desc AS recovery, compatibility_level AS compatibility, create_date AS created
FROM sys.databases
WHERE database_id > 4 AND state_desc = 'ONLINE'
ORDER BY name`, nil)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		name := fmt.Sprint(r["name"])
		r["ref"] = plugin.ResourceIdentity{Kind: "database", Name: name, UID: name}
	}
	return pageRows(rc, rows)
}

func databaseOverview(rc *plugin.RequestContext) (any, error) {
	database, err := names.Ident(rc.Param("database"))
	if err != nil {
		return nil, err
	}
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlrows.First(queryRows(rc.Ctx, s, `
SELECT DB_NAME(database_id) AS name,
       SUM(size) * 8192 AS size,
       SUM(CASE WHEN type_desc = 'ROWS' THEN size ELSE 0 END) * 8192 AS data_size,
       SUM(CASE WHEN type_desc = 'LOG' THEN size ELSE 0 END) * 8192 AS log_size
FROM sys.master_files
WHERE database_id = DB_ID(@p1)
GROUP BY database_id`, []any{database}))
}

func listSchemas(rc *plugin.RequestContext) (any, error) {
	return eachDatabase(rc, func(database string) (string, []any) {
		return fmt.Sprintf(`
SELECT s.name, DB_NAME(DB_ID(%s)) AS [database], dp.name AS owner,
       SUM(CASE WHEN o.type = 'U' THEN 1 ELSE 0 END) AS tables,
       SUM(CASE WHEN o.type = 'V' THEN 1 ELSE 0 END) AS views
FROM %s.sys.schemas s
LEFT JOIN %s.sys.database_principals dp ON dp.principal_id = s.principal_id
LEFT JOIN %s.sys.objects o ON o.schema_id = s.schema_id
WHERE s.name NOT IN ('sys', 'INFORMATION_SCHEMA')
GROUP BY s.name, dp.name
ORDER BY s.name`, quoteLiteral(database), quoteIdent(database), quoteIdent(database), quoteIdent(database)), nil
	}, func(database string, r row) {
		name := fmt.Sprint(r["name"])
		r["database"] = database
		r["ref"] = plugin.ResourceIdentity{Kind: "schema", Namespace: database, Name: name, UID: objectID(database, name, "")}
	})
}

// eachDatabase lists rows from every database in scope, decorating each row
// with its database.
func eachDatabase(rc *plugin.RequestContext, query func(database string) (string, []any), decorate func(database string, r row)) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	databases, err := targetDatabases(rc, s)
	if err != nil {
		return nil, err
	}
	out := []row{}
	for _, database := range databases {
		sqlText, args := query(database)
		rows, err := queryRows(rc.Ctx, s, sqlText, args)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			decorate(database, r)
		}
		out = append(out, rows...)
	}
	return pageRows(rc, out)
}

// schemaObject decorates a schema-scoped object row with its kind's ref.
func schemaObject(kind string) func(database string, r row) {
	return func(database string, r row) {
		name, schema := fmt.Sprint(r["name"]), fmt.Sprint(r["schema"])
		r["ref"] = objectRef(kind, database, schema, name)
	}
}

func objectRef(kind, database, schema, name string) plugin.ResourceIdentity {
	return plugin.ResourceIdentity{Kind: kind, Namespace: database, Name: quoteIdent(schema) + "." + quoteIdent(name), UID: objectID(database, schema, name)}
}

func schemaOverview(rc *plugin.RequestContext) (any, error) {
	database, err := names.Ident(rc.Param("database"))
	if err != nil {
		return nil, err
	}
	schema, err := names.Ident(rc.Param("schema"))
	if err != nil {
		return nil, err
	}
	return row{"database": database, "schema": schema}, nil
}

func listTables(rc *plugin.RequestContext) (any, error) {
	return relationList(rc, "U", "table")
}

// graphDatabase resolves the one database the ERD is built from. The graph never
// fans out across every database on the instance: without an explicit scope it
// falls back to the session's database.
func graphDatabase(rc *plugin.RequestContext, s *Session) (string, error) {
	database, err := names.Optional(rc.Query().Get("p.database"))
	if err != nil {
		return "", err
	}
	if database != "" {
		return database, nil
	}
	if s.opts.Database == "" {
		return "", fmt.Errorf("%w: database is required", plugin.ErrInvalidInput)
	}
	return names.Ident(s.opts.Database)
}

func relationGraph(rc *plugin.RequestContext) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	database, err := graphDatabase(rc, s)
	if err != nil {
		return nil, err
	}
	schema, err := names.Optional(rc.Query().Get("p.schema"))
	if err != nil {
		return nil, err
	}
	colRows, colCapped, err := queryRowsCapped(rc.Ctx, s, fmt.Sprintf(`
SELECT TOP (@p2) TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name, COLUMN_NAME AS column_name, DATA_TYPE AS data_type
FROM %[1]s.INFORMATION_SCHEMA.COLUMNS
WHERE (@p1 = '' OR TABLE_SCHEMA = @p1)
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`, quoteIdent(database)), []any{schema, graphColumnCap}, graphColumnCap)
	if err != nil {
		return nil, err
	}
	fkRows, fkCapped, err := queryRowsCapped(rc.Ctx, s, fmt.Sprintf(`
SELECT TOP (@p2) fk.name AS constraint_name,
       cs.name AS child_schema, ct.name AS child_table, cc.name AS child_column,
       ps.name AS parent_schema, pt.name AS parent_table, pc.name AS parent_column
FROM %[1]s.sys.foreign_keys fk
JOIN %[1]s.sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
JOIN %[1]s.sys.tables ct ON ct.object_id = fkc.parent_object_id
JOIN %[1]s.sys.schemas cs ON cs.schema_id = ct.schema_id
JOIN %[1]s.sys.columns cc ON cc.object_id = fkc.parent_object_id AND cc.column_id = fkc.parent_column_id
JOIN %[1]s.sys.tables pt ON pt.object_id = fkc.referenced_object_id
JOIN %[1]s.sys.schemas ps ON ps.schema_id = pt.schema_id
JOIN %[1]s.sys.columns pc ON pc.object_id = fkc.referenced_object_id AND pc.column_id = fkc.referenced_column_id
WHERE (@p1 = '' OR cs.name = @p1)
ORDER BY fk.name, fkc.constraint_column_id`, quoteIdent(database)), []any{schema, graphEdgeCap}, graphEdgeCap)
	if err != nil {
		return nil, err
	}
	truncated := colCapped || fkCapped || len(colRows) >= graphColumnCap || len(fkRows) >= graphEdgeCap
	return sqldb.GraphFromRows(colRows, fkRows, truncated), nil
}

func listViews(rc *plugin.RequestContext) (any, error) {
	return relationList(rc, "V", "view")
}

func relationList(rc *plugin.RequestContext, objectType string, refKind string) (any, error) {
	schema, err := names.Optional(rc.Query().Get("p.schema"))
	if err != nil {
		return nil, err
	}
	return eachDatabase(rc, func(database string) (string, []any) {
		return fmt.Sprintf(`
SELECT o.name, SCHEMA_NAME(o.schema_id) AS [schema], %s AS [database], o.create_date AS created, o.modify_date AS modified,
       COALESCE(SUM(ps.row_count), 0) AS [rows], COALESCE(SUM(ps.reserved_page_count), 0) * 8192 AS size
FROM %s.sys.objects o
LEFT JOIN %s.sys.dm_db_partition_stats ps ON ps.object_id = o.object_id AND ps.index_id IN (0,1)
WHERE o.type = @p1 AND (@p2 = '' OR SCHEMA_NAME(o.schema_id) = @p2)
GROUP BY o.name, o.schema_id, o.create_date, o.modify_date
ORDER BY SCHEMA_NAME(o.schema_id), o.name`, quoteLiteral(database), quoteIdent(database), quoteIdent(database)), []any{objectType, schema}
	}, schemaObject(refKind))
}

func listProcedures(rc *plugin.RequestContext) (any, error) {
	schema, err := names.Optional(rc.Query().Get("p.schema"))
	if err != nil {
		return nil, err
	}
	return eachDatabase(rc, func(database string) (string, []any) {
		return fmt.Sprintf(`
SELECT o.name, SCHEMA_NAME(o.schema_id) AS [schema], %s AS [database], o.create_date AS created, o.modify_date AS modified
FROM %s.sys.objects o
WHERE o.type IN ('P', 'PC') AND (@p1 = '' OR SCHEMA_NAME(o.schema_id) = @p1)
ORDER BY SCHEMA_NAME(o.schema_id), o.name`, quoteLiteral(database), quoteIdent(database)), []any{schema}
	}, schemaObject("procedure"))
}

func listUsers(rc *plugin.RequestContext) (any, error) {
	return eachDatabase(rc, func(database string) (string, []any) {
		return fmt.Sprintf(`
SELECT dp.name, %s AS [database], dp.type_desc AS [type], sp.name AS [login], dp.create_date AS created
FROM %s.sys.database_principals dp
LEFT JOIN sys.server_principals sp ON sp.sid = dp.sid
WHERE dp.type IN ('S','U','G','E','X') AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys')
ORDER BY dp.name`, quoteLiteral(database), quoteIdent(database)), nil
	}, func(database string, r row) {
		name := fmt.Sprint(r["name"])
		r["ref"] = plugin.ResourceIdentity{Kind: "user", Namespace: database, Name: name, UID: objectID(database, "", name)}
	})
}

func userOverview(rc *plugin.RequestContext) (any, error) {
	database, err := names.Ident(rc.Param("database"))
	if err != nil {
		return nil, err
	}
	user := strings.TrimSpace(rc.Param("user"))
	if user == "" {
		return nil, fmt.Errorf("%w: user is required", plugin.ErrInvalidInput)
	}
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlrows.First(queryRows(rc.Ctx, s, fmt.Sprintf(`
SELECT dp.name, %s AS [database], dp.type_desc AS [type], sp.name AS [login], dp.create_date AS created, dp.modify_date AS modified
FROM %s.sys.database_principals dp
LEFT JOIN sys.server_principals sp ON sp.sid = dp.sid
WHERE dp.name = @p1`, quoteLiteral(database), quoteIdent(database)), []any{user}))
}

func listJobs(rc *plugin.RequestContext) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := queryRows(rc.Ctx, s, `
SELECT CONVERT(varchar(36), j.job_id) AS id, j.name, j.enabled, sp.name AS owner, j.date_created AS created, j.date_modified AS modified
FROM msdb.dbo.sysjobs j
LEFT JOIN sys.server_principals sp ON sp.sid = j.owner_sid
ORDER BY j.name`, nil)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		id, name := fmt.Sprint(r["id"]), fmt.Sprint(r["name"])
		r["ref"] = plugin.ResourceIdentity{Kind: "job", Name: name, UID: id}
	}
	return pageRows(rc, rows)
}

func jobOverview(rc *plugin.RequestContext) (any, error) {
	id := strings.TrimSpace(rc.Param("id"))
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlrows.First(queryRows(rc.Ctx, s, `
SELECT CONVERT(varchar(36), j.job_id) AS id, j.name, j.enabled, sp.name AS owner, j.description, j.date_created AS created, j.date_modified AS modified
FROM msdb.dbo.sysjobs j
LEFT JOIN sys.server_principals sp ON sp.sid = j.owner_sid
WHERE CONVERT(varchar(36), j.job_id) = @p1`, []any{id}))
}

// jobName resolves the SQL Agent job name from the route param. SQL Agent job
// names allow arbitrary characters, so the value is never interpolated — it is
// passed as a parameter to the msdb stored procedures.
func jobName(rc *plugin.RequestContext) (string, error) {
	name := strings.TrimSpace(rc.Param("name"))
	if name == "" {
		return "", fmt.Errorf("%w: job name is required", plugin.ErrInvalidInput)
	}
	if strings.ContainsRune(name, '\x00') {
		return "", fmt.Errorf("%w: job name is invalid", plugin.ErrInvalidInput)
	}
	return name, nil
}

func startJob(rc *plugin.RequestContext) (any, error) {
	return jobProcedure(rc, "EXEC msdb.dbo.sp_start_job @job_name = @job_name")
}

func enableJob(rc *plugin.RequestContext) (any, error) {
	return setJobEnabled(rc, true)
}

func disableJob(rc *plugin.RequestContext) (any, error) {
	return setJobEnabled(rc, false)
}

func setJobEnabled(rc *plugin.RequestContext, enabled bool) (any, error) {
	flag := 0
	if enabled {
		flag = 1
	}
	return jobProcedure(rc, "EXEC msdb.dbo.sp_update_job @job_name = @job_name, @enabled = @enabled", sql.Named("enabled", flag))
}

func jobProcedure(rc *plugin.RequestContext, statement string, args ...any) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	name, err := jobName(rc)
	if err != nil {
		return nil, err
	}
	if _, err := s.execArgs(rc.Ctx, statement, append([]any{sql.Named("job_name", name)}, args...)...); err != nil {
		return nil, err
	}
	return actionResult{OK: true}, nil
}

// createUser creates a database-scoped user. When a password is supplied it
// first provisions a matching server login (CREATE LOGIN) then maps a user to
// it; otherwise it creates a user for the named existing login, or a contained
// user without a login when neither is given.
func createUser(rc *plugin.RequestContext) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	var req struct {
		Database string `json:"database" validate:"required"`
		Name     string `json:"name" validate:"required"`
		Password string `json:"password"`
		Login    string `json:"login"`
	}
	if err := rc.Bind(&req); err != nil {
		return nil, err
	}
	database, err := names.Ident(req.Database)
	if err != nil {
		return nil, err
	}
	name, err := names.Ident(req.Name)
	if err != nil {
		return nil, err
	}
	login := strings.TrimSpace(req.Login)
	password := strings.TrimSpace(req.Password)
	var userStmt string
	switch {
	case password != "":
		if err := s.exec(rc.Ctx, "CREATE LOGIN "+quoteIdent(name)+" WITH PASSWORD = "+quoteLiteral(password)); err != nil {
			return nil, err
		}
		userStmt = "CREATE USER " + quoteIdent(name) + " FOR LOGIN " + quoteIdent(name)
	case login != "":
		loginName, err := names.Ident(login)
		if err != nil {
			return nil, err
		}
		userStmt = "CREATE USER " + quoteIdent(name) + " FOR LOGIN " + quoteIdent(loginName)
	default:
		userStmt = "CREATE USER " + quoteIdent(name) + " WITHOUT LOGIN"
	}
	if err := s.exec(rc.Ctx, inDatabase(database, userStmt)); err != nil {
		return nil, err
	}
	return actionResult{OK: true}, nil
}

// inDatabase wraps statement in a USE-prefixed batch so it runs in database;
// CREATE USER and CREATE SCHEMA cannot use three-part names and must lead
// their batch.
func inDatabase(database, statement string) string {
	return "USE " + quoteIdent(database) + "; EXEC(" + quoteLiteral(statement) + ")"
}

// userDDL runs build's statement for the route's database user in its database.
func userDDL(rc *plugin.RequestContext, build func(user string) (string, error)) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, err := names.Ident(rc.Param("database"))
		if err != nil {
			return "", err
		}
		user, err := names.Ident(rc.Param("user"))
		if err != nil {
			return "", err
		}
		statement, err := build(quoteIdent(user))
		if err != nil {
			return "", err
		}
		return inDatabase(database, statement), nil
	})
}

func dropUser(rc *plugin.RequestContext) (any, error) {
	return userDDL(rc, func(user string) (string, error) {
		return "DROP USER " + user, nil
	})
}

func grantUser(rc *plugin.RequestContext) (any, error) {
	return userDDL(rc, func(user string) (string, error) {
		var req struct {
			Permission string `json:"permission" validate:"required"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		permission, err := grantPermission(req.Permission)
		if err != nil {
			return "", err
		}
		return "GRANT " + permission + " TO " + user, nil
	})
}

// grantPermission validates a database-scoped permission against a fixed
// allow-list so the GRANT statement can never carry an injected clause.
func grantPermission(raw string) (string, error) {
	perm := strings.ToUpper(strings.TrimSpace(raw))
	switch perm {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "EXECUTE", "REFERENCES", "CONTROL", "ALTER", "VIEW DEFINITION":
		return perm, nil
	default:
		return "", fmt.Errorf("%w: unsupported permission %q", plugin.ErrInvalidInput, raw)
	}
}

func tableRows(rc *plugin.RequestContext) (any, error) {
	database, schema, table, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	req, err := rc.Page()
	if err != nil {
		return nil, err
	}
	s, err := mssqlSession(rc)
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
		cols, err = columnNames(rc.Ctx, s, database, schema, table)
		if err != nil {
			return nil, err
		}
	}
	orderBy := " ORDER BY (SELECT NULL)"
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
	// Pagination keeps @p1/@p2; the search clause is numbered after it (@p3…).
	dataClause, dataSearch := dialect.SearchClause("NVARCHAR(MAX)", cols, filter, 3)
	dataWhere := ""
	if dataClause != "" {
		dataWhere = " WHERE " + dataClause
	}
	// One row past the page tells us whether a next page exists, so the grid
	// never pays for a COUNT_BIG(*) over the whole table.
	dataArgs := append([]any{offset, limit + 1}, dataSearch...)
	rows, err := queryRows(rc.Ctx, s, fmt.Sprintf("SELECT * FROM %s%s%s OFFSET @p1 ROWS FETCH NEXT @p2 ROWS ONLY", qualified(database, schema, table), dataWhere, orderBy), dataArgs)
	if err != nil {
		return nil, err
	}
	next := ""
	if len(rows) > limit {
		rows = rows[:limit]
		next = strconv.Itoa(offset + limit)
	}
	pk, err := primaryKeyColumns(rc.Ctx, s, database, schema, table)
	if err != nil {
		return nil, err
	}
	sqlrows.AttachKeys(rows, pk, s.opts.RedactPatterns)
	fks, err := foreignKeys(rc.Ctx, s, database, schema, table)
	if err != nil {
		return nil, err
	}
	sqlrows.AttachLinks(rows, fks)
	sqlrows.Redact(rows, s.opts.RedactPatterns)
	return plugin.Page[row]{Items: rows, NextCursor: next}, nil
}

// foreignKeys maps each FK column to the referenced table's ref, attached under
// the generic "_links" field the grid renders as links.
func foreignKeys(ctx context.Context, s *Session, database, schema, table string) (map[string]plugin.ResourceIdentity, error) {
	rows, err := queryRows(ctx, s, fmt.Sprintf(`
SELECT pc.name AS col, SCHEMA_NAME(rt.schema_id) AS ref_schema, rt.name AS ref_table
FROM %[1]s.sys.foreign_keys fk
JOIN %[1]s.sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
JOIN %[1]s.sys.objects o ON o.object_id = fk.parent_object_id
JOIN %[1]s.sys.schemas sc ON sc.schema_id = o.schema_id
JOIN %[1]s.sys.columns pc ON pc.object_id = fk.parent_object_id AND pc.column_id = fkc.parent_column_id
JOIN %[1]s.sys.objects rt ON rt.object_id = fk.referenced_object_id
WHERE sc.name = @p1 AND o.name = @p2`, quoteIdent(database)), []any{schema, table})
	if err != nil {
		return nil, err
	}
	out := map[string]plugin.ResourceIdentity{}
	for _, r := range rows {
		out[fmt.Sprint(r["col"])] = objectRef("table", database, fmt.Sprint(r["ref_schema"]), fmt.Sprint(r["ref_table"]))
	}
	return out, nil
}

func tableColumnsRoute(rc *plugin.RequestContext) (any, error) {
	database, schema, table, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := queryRows(rc.Ctx, s, fmt.Sprintf(`
SELECT c.name, CONCAT(t.name, CASE WHEN t.name IN ('varchar','char','nvarchar','nchar','varbinary','binary') THEN CONCAT('(', CASE WHEN c.max_length = -1 THEN 'max' ELSE CONVERT(varchar(20), c.max_length) END, ')') ELSE '' END) AS [type],
       c.is_nullable AS nullable, c.is_identity AS [identity], dc.definition AS [default], c.column_id AS position
FROM %[1]s.sys.columns c
JOIN %[1]s.sys.objects o ON o.object_id = c.object_id
JOIN %[1]s.sys.schemas s ON s.schema_id = o.schema_id
JOIN %[1]s.sys.types t ON t.user_type_id = c.user_type_id
LEFT JOIN %[1]s.sys.default_constraints dc ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
WHERE s.name = @p1 AND o.name = @p2
ORDER BY c.column_id`, quoteIdent(database)), []any{schema, table})
	if err != nil {
		return nil, err
	}
	pk, err := primaryKeyColumns(rc.Ctx, s, database, schema, table)
	if err != nil {
		return nil, err
	}
	sqlrows.AnnotateColumns(rows, map[string]any{"id": rc.Param("id")}, pk, s.opts.RedactPatterns, func(r row) bool {
		return sqldb.Boolish(r["identity"])
	})
	return pageRows(rc, rows)
}

// objectDetailRows lists rows about the route's object, each stamped with its id.
func objectDetailRows(rc *plugin.RequestContext, query string) (any, error) {
	database, schema, table, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := queryRows(rc.Ctx, s, fmt.Sprintf(query, quoteIdent(database)), []any{schema, table})
	if err != nil {
		return nil, err
	}
	id := rc.Param("id")
	for _, r := range rows {
		r["id"] = id
	}
	return pageRows(rc, rows)
}

func tableIndexes(rc *plugin.RequestContext) (any, error) {
	return objectDetailRows(rc, `
SELECT i.name, STRING_AGG(c.name, ', ') WITHIN GROUP (ORDER BY ic.key_ordinal) AS columns,
       i.is_unique AS [unique], i.is_primary_key AS [primary], i.type_desc AS [type]
FROM %[1]s.sys.indexes i
JOIN %[1]s.sys.objects o ON o.object_id = i.object_id
JOIN %[1]s.sys.schemas s ON s.schema_id = o.schema_id
LEFT JOIN %[1]s.sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
LEFT JOIN %[1]s.sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.name IS NOT NULL AND s.name = @p1 AND o.name = @p2
GROUP BY i.name, i.is_unique, i.is_primary_key, i.type_desc
ORDER BY i.name`)
}

func tableConstraints(rc *plugin.RequestContext) (any, error) {
	return objectDetailRows(rc, `
SELECT kc.name, kc.type_desc AS [type], c.name AS [column], NULL AS referenced
FROM %[1]s.sys.key_constraints kc
JOIN %[1]s.sys.objects o ON o.object_id = kc.parent_object_id
JOIN %[1]s.sys.schemas s ON s.schema_id = o.schema_id
LEFT JOIN %[1]s.sys.index_columns ic ON ic.object_id = kc.parent_object_id AND ic.index_id = kc.unique_index_id
LEFT JOIN %[1]s.sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE s.name = @p1 AND o.name = @p2
UNION ALL
SELECT fk.name, fk.type_desc, pc.name, CONCAT(rs.name, '.', ro.name, '.', rc.name)
FROM %[1]s.sys.foreign_keys fk
JOIN %[1]s.sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
JOIN %[1]s.sys.objects po ON po.object_id = fk.parent_object_id
JOIN %[1]s.sys.schemas ps ON ps.schema_id = po.schema_id
JOIN %[1]s.sys.columns pc ON pc.object_id = po.object_id AND pc.column_id = fkc.parent_column_id
JOIN %[1]s.sys.objects ro ON ro.object_id = fk.referenced_object_id
JOIN %[1]s.sys.schemas rs ON rs.schema_id = ro.schema_id
JOIN %[1]s.sys.columns rc ON rc.object_id = ro.object_id AND rc.column_id = fkc.referenced_column_id
WHERE ps.name = @p1 AND po.name = @p2`)
}

func objectDefinition(rc *plugin.RequestContext) (any, error) {
	database, schema, name, err := objectIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlrows.First(queryRows(rc.Ctx, s, fmt.Sprintf(`
SELECT m.definition
FROM %[1]s.sys.sql_modules m
JOIN %[1]s.sys.objects o ON o.object_id = m.object_id
JOIN %[1]s.sys.schemas s ON s.schema_id = o.schema_id
WHERE s.name = @p1 AND o.name = @p2`, quoteIdent(database)), []any{schema, name}))
}

func completionRoute(rc *plugin.RequestContext) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	items := sqldb.NewCompletions("SELECT", "FROM", "WHERE", "ORDER BY", "TOP", "INSERT", "UPDATE", "DELETE", "CREATE TABLE", "ALTER TABLE")
	rows, err := queryRows(rc.Ctx, s, `
SELECT TOP (500) TABLE_SCHEMA AS [schema], TABLE_NAME AS [table], COLUMN_NAME AS [column]
FROM INFORMATION_SCHEMA.COLUMNS
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`, nil)
	if err == nil {
		for _, r := range rows {
			schema, table := fmt.Sprint(r["schema"]), fmt.Sprint(r["table"])
			items.Add(
				sqldb.CompletionItem{Label: schema, Type: "namespace", Detail: "schema"},
				sqldb.CompletionItem{Label: table, Type: "table", Detail: schema},
				sqldb.CompletionItem{Label: fmt.Sprint(r["column"]), Type: "property", Detail: schema + "." + table},
			)
		}
	}
	return items.Items(), nil
}

func createDatabase(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		name, err := boundName(rc)
		if err != nil {
			return "", err
		}
		return "CREATE DATABASE " + quoteIdent(name), nil
	})
}

// boundName decodes the request's required identifier "name".
func boundName(rc *plugin.RequestContext) (string, error) {
	var req struct {
		Name string `json:"name" validate:"required"`
	}
	if err := rc.Bind(&req); err != nil {
		return "", err
	}
	return names.Ident(req.Name)
}

func createTable(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, err := names.Ident(rc.Param("database"))
		if err != nil {
			return "", err
		}
		schema, err := names.Ident(rc.Param("schema"))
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
		return "CREATE TABLE " + qualified(database, schema, table) + " (" + strings.Join(columns, ", ") + ")", nil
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
	return objectDDL(rc, func(table string) (string, error) {
		clause, err := build()
		if err != nil {
			return "", err
		}
		return "ALTER TABLE " + table + " " + clause, nil
	})
}

// objectDDL runs the statement build returns for the route's qualified object.
func objectDDL(rc *plugin.RequestContext, build func(table string) (string, error)) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, schema, table, err := objectIdent(rc)
		if err != nil {
			return "", err
		}
		return build(qualified(database, schema, table))
	})
}

// dropNamed drops the clause kind (COLUMN, CONSTRAINT) named by the route.
func dropNamed(rc *plugin.RequestContext, kind string) (any, error) {
	return alterObject(rc, func() (string, error) {
		name, err := names.Ident(rc.Param("name"))
		if err != nil {
			return "", err
		}
		return "DROP " + kind + " " + quoteIdent(name), nil
	})
}

func dropColumn(rc *plugin.RequestContext) (any, error) {
	return dropNamed(rc, "COLUMN")
}

func dropDatabase(rc *plugin.RequestContext) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	name, err := names.Ident(rc.Param("database"))
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(name, s.opts.Database) {
		return nil, fmt.Errorf("%w: cannot drop the connected database", plugin.ErrForbidden)
	}
	// SQL Server refuses DROP DATABASE while sessions hold it; force it offline
	// (rolling back open transactions) first so the drop succeeds cleanly.
	if err := s.exec(rc.Ctx, "ALTER DATABASE "+quoteIdent(name)+" SET SINGLE_USER WITH ROLLBACK IMMEDIATE"); err != nil {
		return nil, err
	}
	if err := s.exec(rc.Ctx, "DROP DATABASE "+quoteIdent(name)); err != nil {
		return nil, err
	}
	return actionResult{OK: true}, nil
}

func createSchema(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, err := names.Ident(rc.Param("database"))
		if err != nil {
			return "", err
		}
		name, err := boundName(rc)
		if err != nil {
			return "", err
		}
		return inDatabase(database, "CREATE SCHEMA "+quoteIdent(name)), nil
	})
}

func dropSchema(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, err := names.Ident(rc.Param("database"))
		if err != nil {
			return "", err
		}
		schema, err := names.Ident(rc.Param("schema"))
		if err != nil {
			return "", err
		}
		return inDatabase(database, "DROP SCHEMA "+quoteIdent(schema)), nil
	})
}

func renameTable(rc *plugin.RequestContext) (any, error) {
	return runDDL(rc, "", func() (string, error) {
		database, schema, table, err := objectIdent(rc)
		if err != nil {
			return "", err
		}
		newName, err := boundName(rc)
		if err != nil {
			return "", err
		}
		// sp_rename takes the qualified current name and the bare new name; the new
		// name is passed literally so it can never carry separators.
		return "USE " + quoteIdent(database) + "; EXEC sp_rename " + quoteLiteral(schema+"."+table) + ", " + quoteLiteral(newName), nil
	})
}

func alterColumn(rc *plugin.RequestContext) (any, error) {
	return alterObject(rc, func() (string, error) {
		var req struct {
			Name     any    `json:"name" validate:"required"`
			Type     string `json:"type" validate:"required"`
			Nullable bool   `json:"nullable"`
		}
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		column, err := names.Single(req.Name)
		if err != nil {
			return "", err
		}
		dataType := strings.TrimSpace(req.Type)
		if !sqldb.SafeType(dataType) {
			return "", fmt.Errorf("%w: unsafe column type", plugin.ErrInvalidInput)
		}
		null := "NOT NULL"
		if req.Nullable {
			null = "NULL"
		}
		return "ALTER COLUMN " + quoteIdent(column) + " " + dataType + " " + null, nil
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
	return dropNamed(rc, "CONSTRAINT")
}

func createIndex(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, func(table string) (string, error) {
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
		return sqldb.IndexStatement(quoteIdent, quoteIdent(name), table, req.Columns, req.Unique)
	})
}

func dropIndex(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, func(table string) (string, error) {
		name, err := names.Ident(rc.Param("name"))
		if err != nil {
			return "", err
		}
		// SQL Server drops an index relative to its table: DROP INDEX name ON table.
		return "DROP INDEX " + quoteIdent(name) + " ON " + table, nil
	})
}

func insertRow(rc *plugin.RequestContext) (any, error) {
	s, database, schema, table, m, err := rowMutationInput(rc)
	if err != nil {
		return nil, err
	}
	return sqlaction.Insert(rc.Ctx, s.execArgs, dialect, qualified(database, schema, table), m, "")
}

func updateRow(rc *plugin.RequestContext) (any, error) {
	return keyedRowMutation(rc, false)
}

func deleteRow(rc *plugin.RequestContext) (any, error) {
	return keyedRowMutation(rc, true)
}

func rowMutationInput(rc *plugin.RequestContext) (*Session, string, string, string, sqldb.RowMutation, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, "", "", "", sqldb.RowMutation{}, err
	}
	database, schema, table, err := objectIdent(rc)
	if err != nil {
		return nil, "", "", "", sqldb.RowMutation{}, err
	}
	var m sqldb.RowMutation
	if err := rc.Bind(&m); err != nil {
		return nil, "", "", "", sqldb.RowMutation{}, err
	}
	return s, database, schema, table, m, nil
}

// keyedRowMutation runs an UPDATE or DELETE only after confirming the client's
// key is exactly the table's primary key and that it affects a single row.
func keyedRowMutation(rc *plugin.RequestContext, del bool) (any, error) {
	s, database, schema, table, m, err := rowMutationInput(rc)
	if err != nil {
		return nil, err
	}
	pk, err := primaryKeyColumns(rc.Ctx, s, database, schema, table)
	if err != nil {
		return nil, err
	}
	return sqlaction.Keyed(rc.Ctx, s.execArgs, dialect, qualified(database, schema, table), pk, m, del)
}

// columnNames returns a table's column names in order, for the data grid's
// free-text search across every column.
func columnNames(ctx context.Context, s *Session, database, schema, table string) ([]string, error) {
	rows, err := queryRows(ctx, s, fmt.Sprintf(`
SELECT c.name AS name
FROM %[1]s.sys.columns c
JOIN %[1]s.sys.objects o ON o.object_id = c.object_id
JOIN %[1]s.sys.schemas sc ON sc.schema_id = o.schema_id
WHERE sc.name = @p1 AND o.name = @p2
ORDER BY c.column_id`, quoteIdent(database)), []any{schema, table})
	return sqlrows.Strings(rows, "name"), err
}

func primaryKeyColumns(ctx context.Context, s *Session, database, schema, table string) ([]string, error) {
	rows, err := queryRows(ctx, s, fmt.Sprintf(`
SELECT c.name AS name
FROM %[1]s.sys.indexes i
JOIN %[1]s.sys.objects o ON o.object_id = i.object_id
JOIN %[1]s.sys.schemas sc ON sc.schema_id = o.schema_id
JOIN %[1]s.sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
JOIN %[1]s.sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.is_primary_key = 1 AND sc.name = @p1 AND o.name = @p2
ORDER BY ic.key_ordinal`, quoteIdent(database)), []any{schema, table})
	return sqlrows.Strings(rows, "name"), err
}

func truncateTable(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, prefixed("TRUNCATE TABLE "))
}

func dropTable(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, prefixed("DROP TABLE "))
}

func dropView(rc *plugin.RequestContext) (any, error) {
	return objectDDL(rc, prefixed("DROP VIEW "))
}

// runDDL runs the statement build returns on a writable connection.
func runDDL(rc *plugin.RequestContext, message string, build func() (string, error)) (any, error) {
	s, err := writableSession(rc)
	if err != nil {
		return nil, err
	}
	return sqlaction.Run(rc.Ctx, s.exec, message, build)
}

func cancelQuery(rc *plugin.RequestContext) (any, error) {
	s, err := mssqlSession(rc)
	if err != nil {
		return nil, err
	}
	return actionResult{OK: len(s.running.CancelAll()) > 0}, nil
}

func queryStream(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, err := mssqlSession(rc)
	if err != nil {
		return err
	}
	database := configval.String(rc.Param("database"), s.opts.Database)
	return sqlconsole.Stream[sqldb.QueryResult]{
		Policy:         s.policy(),
		ConfirmMessage: "This T-SQL statement can change data, schema, or privileges. Review it before running.",
		Denied:         []func(error) bool{auditresult.Is(plugin.ErrForbidden)},
		Execute: func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
			return executeQueryRequest(ctx, s, database, req)
		},
	}.Serve(rc, client)
}

func (s *Session) policy() sqlconsole.Policy {
	return sqlconsole.Policy{ReadOnly: s.opts.ReadOnly, RequireConfirm: s.opts.RequireConfirm, IsReadOnly: isReadOnlyStatement, IsDestructive: isDestructiveStatement}
}

// executeQueryRequest runs the editor's statements on one connection switched
// to database, so a USE inside the script carries over to later statements.
func executeQueryRequest(parent context.Context, s *Session, database string, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
	statements, err := s.policy().Statements(req.Query, req.Confirm)
	if err != nil {
		return sqldb.QueryResult{}, err
	}
	ctx, release := s.running.Begin(parent, s.opts.QueryTimeout)
	defer release()
	setup := ""
	if database != "" {
		setup = "USE " + quoteIdent(database)
	}
	result, err := sqlexec.Pinned(ctx, s.db, setup, func(r sqlexec.Runner) (sqldb.QueryResult, error) {
		return sqlexec.Script(ctx, r, statements, func(statement string) sqlexec.Statement {
			return sqlexec.Statement{ReturnsRows: statementReturnsRows(statement), RowLimit: s.opts.RowLimit, RedactPatterns: s.opts.RedactPatterns}
		})
	})
	return result, mssqlErr(err)
}

func queryRows(ctx context.Context, s *Session, sqlText string, args []any) ([]row, error) {
	rows, _, err := queryRowsCapped(ctx, s, sqlText, args, scanCap)
	return rows, err
}

// queryRowsCapped stops materializing at limit and reports whether the result
// set still had rows.
func queryRowsCapped(ctx context.Context, s *Session, sqlText string, args []any, limit int) ([]row, bool, error) {
	rows, truncated, err := sqlexec.Query(ctx, s.db, s.opts.QueryTimeout, limit, sqlText, args...)
	return rows, truncated, mssqlErr(err)
}

func statementReturnsRows(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT", "WITH", "VALUES", "DECLARE":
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
// full scan window means the catalog may have had more rows, so the page is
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
		if database := fmt.Sprint(r["database"]); database != "" && database != "<nil>" && kind != "database" {
			if schema := fmt.Sprint(r["schema"]); schema != "" && schema != "<nil>" && schema != label {
				label = database + "." + schema + "." + label
			} else {
				label = database + "." + label
			}
		}
		node := sqltree.Leaf(ref, label, lucide.Icon(iconName))
		node.Key = kind + ":" + ref.UID
		return node, ok
	}), nil
}

func targetDatabases(rc *plugin.RequestContext, s *Session) ([]string, error) {
	if database, err := names.Optional(rc.Query().Get("p.database")); err != nil {
		return nil, err
	} else if database != "" {
		return []string{database}, nil
	}
	page, err := sqltree.PageOf(listDatabases(rc))
	if err != nil {
		return nil, err
	}
	out := sqlrows.Strings(page.Items, "name")
	if len(out) == 0 && s.opts.Database != "" {
		out = append(out, s.opts.Database)
	}
	return out, nil
}

func ddlColumn(spec sqldb.ColumnSpec) (string, error) {
	return names.Column(spec, true)
}

func objectIdent(rc *plugin.RequestContext) (string, string, string, error) {
	return parseObjectID(rc.Param("id"))
}

func objectID(database, schema, name string) string {
	return database + ":" + schema + ":" + name
}

func parseObjectID(id string) (string, string, string, error) {
	parts := strings.Split(id, ":")
	if len(parts) != 3 {
		return "", "", "", fmt.Errorf("%w: object id is invalid", plugin.ErrInvalidInput)
	}
	database, err := names.Ident(parts[0])
	if err != nil {
		return "", "", "", err
	}
	schema, err := names.Optional(parts[1])
	if err != nil {
		return "", "", "", err
	}
	name, err := names.Ident(parts[2])
	if err != nil {
		return "", "", "", err
	}
	return database, schema, name, nil
}

func qualified(database, schema, name string) string {
	return quoteIdent(database) + "." + quoteIdent(schema) + "." + quoteIdent(name)
}

func quoteIdent(s string) string {
	return "[" + strings.ReplaceAll(s, "]", "]]") + "]"
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func ensureWritable(s *Session) error {
	return readonly.Check(s.opts.ReadOnly)
}

func mssqlErr(err error) error {
	return sqlexec.Unavailable(err)
}

func (s *Session) exec(ctx context.Context, statement string) error {
	_, err := s.execArgs(ctx, statement)
	return err
}

func (s *Session) execArgs(ctx context.Context, statement string, args ...any) (int64, error) {
	res, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return 0, mssqlErr(err)
	}
	affected, _ := res.RowsAffected()
	return affected, nil
}

func prefixed(prefix string) func(string) (string, error) {
	return func(table string) (string, error) { return prefix + table, nil }
}
