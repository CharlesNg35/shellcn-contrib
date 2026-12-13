package cassandra

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/lucide"

	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn-contrib/shared/jsontext"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/sqlrows"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type row = plugin.TableRow

// scanCap bounds every introspection read materialized in memory.
const scanCap = plugin.MaxPageLimit * 10

func routes() []plugin.Route {
	return []plugin.Route{
		{ID: "cassandra.keyspaces.tree", Method: plugin.MethodGet, Path: "/tree/keyspaces", Permission: "cassandra.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.keyspaces.tree", Handle: treeKeyspaces},
		{ID: "cassandra.keyspaces.list", Method: plugin.MethodGet, Path: "/keyspaces", Permission: "cassandra.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.keyspaces.list", Handle: listKeyspaces},
		{ID: "cassandra.keyspace.overview", Method: plugin.MethodGet, Path: "/keyspaces/{keyspace}/overview", Permission: "cassandra.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.keyspace.overview", Handle: keyspaceOverview},
		{ID: "cassandra.relations.tree", Method: plugin.MethodGet, Path: "/tree/relations", Permission: "cassandra.tables.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.relations.tree", Handle: treeRelations},
		{ID: "cassandra.tables.list", Method: plugin.MethodGet, Path: "/tables", Permission: "cassandra.tables.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.tables.list", Handle: listTables},
		{ID: "cassandra.views.list", Method: plugin.MethodGet, Path: "/views", Permission: "cassandra.views.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.views.list", Handle: listViews},
		{ID: "cassandra.view.drop", Method: plugin.MethodDelete, Path: "/views/{keyspace}/{view}", Permission: "cassandra.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "cassandra.view.drop", Handle: ddl.DropView},
		{ID: "cassandra.types.tree", Method: plugin.MethodGet, Path: "/tree/types", Permission: "cassandra.types.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.types.tree", Handle: treeTypes},
		{ID: "cassandra.types.list", Method: plugin.MethodGet, Path: "/types", Permission: "cassandra.types.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.types.list", Handle: listTypes},
		{ID: "cassandra.type.overview", Method: plugin.MethodGet, Path: "/types/{keyspace}/{name}/overview", Permission: "cassandra.types.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.type.overview", Handle: typeOverview},
		{ID: "cassandra.functions.tree", Method: plugin.MethodGet, Path: "/tree/functions", Permission: "cassandra.functions.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.functions.tree", Handle: treeFunctions},
		{ID: "cassandra.functions.list", Method: plugin.MethodGet, Path: "/functions", Permission: "cassandra.functions.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.functions.list", Handle: listFunctions},
		{ID: "cassandra.function.overview", Method: plugin.MethodGet, Path: "/functions/{id}/overview", Permission: "cassandra.functions.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.function.overview", Handle: functionOverview},
		{ID: "cassandra.nodes.tree", Method: plugin.MethodGet, Path: "/tree/nodes", Permission: "cassandra.nodes.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.nodes.tree", Handle: treeNodes},
		{ID: "cassandra.nodes.list", Method: plugin.MethodGet, Path: "/nodes", Permission: "cassandra.nodes.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.nodes.list", Handle: listNodes},
		{ID: "cassandra.node.overview", Method: plugin.MethodGet, Path: "/nodes/{address}/overview", Permission: "cassandra.nodes.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.node.overview", Handle: nodeOverview},
		{ID: "cassandra.table.rows", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/rows", Permission: "cassandra.tables.data.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.table.rows", Handle: tableRows},
		{ID: "cassandra.table.columns", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/columns", Permission: "cassandra.tables.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.table.columns", Handle: tableColumnsRoute},
		{ID: "cassandra.table.row.insert", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/rows", Permission: "cassandra.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.table.row.insert", Handle: ddl.InsertRow},
		{ID: "cassandra.table.row.update", Method: plugin.MethodPatch, Path: "/tables/{keyspace}/{table}/rows", Permission: "cassandra.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.table.row.update", Handle: ddl.UpdateRow},
		{ID: "cassandra.table.row.delete", Method: plugin.MethodDelete, Path: "/tables/{keyspace}/{table}/rows", Permission: "cassandra.tables.data.delete", Risk: plugin.RiskDestructive, AuditEvent: "cassandra.table.row.delete", Handle: ddl.DeleteRow},
		{ID: "cassandra.table.indexes", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/indexes", Permission: "cassandra.indexes.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.table.indexes", Handle: tableIndexes},
		{ID: "cassandra.table.definition", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/definition", Permission: "cassandra.tables.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.table.definition", Handle: tableDefinition},
		{ID: "cassandra.view.definition", Method: plugin.MethodGet, Path: "/views/{keyspace}/{table}/definition", Permission: "cassandra.views.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.view.definition", Handle: viewDefinition},
		{ID: "cassandra.completion", Method: plugin.MethodGet, Path: "/completion", Permission: "cassandra.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "cassandra.completion", Handle: completionRoute},
		{ID: "cassandra.keyspace.create", Method: plugin.MethodPost, Path: "/keyspaces", Permission: "cassandra.keyspaces.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.keyspace.create", Input: keyspaceCreateSchema(), Handle: cql.Create[cql.KeyspaceRequest](ddl)},
		{ID: "cassandra.keyspace.drop", Method: plugin.MethodDelete, Path: "/keyspaces/{keyspace}", Permission: "cassandra.keyspaces.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "cassandra.keyspace.drop", Handle: ddl.DropKeyspace},
		{ID: "cassandra.type.create", Method: plugin.MethodPost, Path: "/keyspaces/{keyspace}/types", Permission: "cassandra.types.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.type.create", Input: typeCreateSchema(), Handle: cql.Create[cql.TypeRequest](ddl)},
		{ID: "cassandra.type.drop", Method: plugin.MethodDelete, Path: "/types/{keyspace}/{name}", Permission: "cassandra.types.delete", Risk: plugin.RiskDestructive, AuditEvent: "cassandra.type.drop", Handle: ddl.DropType},
		{ID: "cassandra.table.create", Method: plugin.MethodPost, Path: "/keyspaces/{keyspace}/tables", Permission: "cassandra.tables.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.table.create", Input: tableCreateSchema(), Handle: cql.Create[cql.TableRequest](ddl)},
		{ID: "cassandra.column.add", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/columns", Permission: "cassandra.tables.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.column.add", Input: columnAddSchema(), Handle: ddl.AddColumn},
		{ID: "cassandra.column.drop", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/columns/drop", Permission: "cassandra.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "cassandra.column.drop", Handle: ddl.DropColumn},
		{ID: "cassandra.index.create", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/indexes", Permission: "cassandra.tables.write", Risk: plugin.RiskWrite, AuditEvent: "cassandra.index.create", Input: indexCreateSchema(), Handle: cql.Create[cql.IndexRequest](ddl)},
		{ID: "cassandra.index.drop", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/indexes/drop", Permission: "cassandra.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "cassandra.index.drop", Handle: dropIndex},
		{ID: "cassandra.table.truncate", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/truncate", Permission: "cassandra.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "cassandra.table.truncate", Handle: ddl.TruncateTable},
		{ID: "cassandra.table.drop", Method: plugin.MethodDelete, Path: "/tables/{keyspace}/{table}", Permission: "cassandra.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "cassandra.table.drop", Handle: ddl.DropTable},
		{ID: "cassandra.query", Method: plugin.MethodWS, Path: "/query", Permission: "cassandra.query.execute", Risk: plugin.RiskPrivileged, AuditEvent: "cassandra.query", Stream: queryStream},
		{ID: "cassandra.query.cancel", Method: plugin.MethodPost, Path: "/query/cancel", Permission: "cassandra.query.cancel", Risk: plugin.RiskWrite, AuditEvent: "cassandra.query.cancel", Handle: ddl.CancelQueries},
	}
}

func cassandraSession(rc *plugin.RequestContext) (*Session, error) {
	return unwrap(rc.Session)
}

var ddl = cql.Routes{Session: func(rc *plugin.RequestContext) (cql.Executor, error) {
	return cassandraSession(rc)
}}

func keyspaceCreateSchema() *plugin.Schema {
	simpleStrategy := plugin.Condition{AllOf: []plugin.Rule{{Field: "replication_class", Op: plugin.OpEq, Value: "SimpleStrategy"}}}
	networkTopology := plugin.Condition{AllOf: []plugin.Rule{{Field: "replication_class", Op: plugin.OpEq, Value: "NetworkTopologyStrategy"}}}
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Keyspace", Fields: []plugin.Field{
		{Key: "name", Label: "Keyspace name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "replication_class", Label: "Replication class", Type: plugin.FieldSelect, Required: true, Default: "SimpleStrategy", Options: []plugin.Option{{Label: "SimpleStrategy", Value: "SimpleStrategy"}, {Label: "NetworkTopologyStrategy", Value: "NetworkTopologyStrategy"}}},
		{Key: "replication_factor", Label: "Replication factor", Type: plugin.FieldNumber, Default: 1, VisibleWhen: &simpleStrategy, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 20}}},
		{Key: "datacenter_replication", Label: "Datacenter replication", Type: plugin.FieldMap, Required: true, VisibleWhen: &networkTopology, KeyPlaceholder: "datacenter", AddLabel: "Add datacenter", Item: &plugin.Field{Type: plugin.FieldNumber, Default: 1, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 20}}}},
		{Key: "durable_writes", Label: "Durable writes", Type: plugin.FieldToggle, Default: true},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

func tableCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Table", Fields: []plugin.Field{
		{Key: "name", Label: "Table name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "columns", Label: "Columns", Type: plugin.FieldArray, Required: true, MinItems: 1, ItemLabel: "Column", Item: &plugin.Field{Type: plugin.FieldObject, Fields: []plugin.Field{
			{Key: "name", Label: "Name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
			{Key: "type", Label: "Type", Type: plugin.FieldText, Required: true, Placeholder: "text"},
		}}},
		{Key: "primary_key", Label: "Primary key", Type: plugin.FieldText, Required: true, Help: "CQL primary key expression, for example id or (tenant_id, id)."},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

func columnAddSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Column", Fields: []plugin.Field{
		{Key: "name", Label: "Column name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "type", Label: "Type", Type: plugin.FieldText, Required: true, Default: "text"},
	}}}}
}

func indexCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Index", Fields: []plugin.Field{
		{Key: "name", Label: "Index name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "column", Label: "Column", Type: plugin.FieldSelect, Required: true, OptionsSource: &plugin.DataSource{RouteID: "cassandra.table.columns", Params: tableParams()}, Help: "Cassandra secondary indexes cover a single column."},
	}}}}
}

func typeCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Type", Fields: []plugin.Field{
		{Key: "name", Label: "Type name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "fields", Label: "Fields", Type: plugin.FieldArray, Required: true, MinItems: 1, ItemLabel: "Field", Item: &plugin.Field{Type: plugin.FieldObject, Fields: []plugin.Field{
			{Key: "name", Label: "Name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
			{Key: "type", Label: "Type", Type: plugin.FieldText, Required: true, Placeholder: "text"},
		}}},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

// treeKeyspaces lists keyspaces as expandable branches that drill into their
// tables/materialized views (hierarchical, TablePlus-style).
func treeKeyspaces(rc *plugin.RequestContext) (any, error) {
	_, tree, err := cql.KeyspaceTree(rc, lucide.Icon("database"), "cassandra.relations.tree", listKeyspaces)
	if err != nil {
		return nil, err
	}
	return tree, nil
}

// treeRelations lists a keyspace's tables and materialized views as leaves
// (scoped by the p.keyspace param the parent node supplies).
func treeRelations(rc *plugin.RequestContext) (any, error) {
	return cql.RelationsTree(rc, lucide.Icon("table-2"), lucide.Icon("panel-top"), listTables, listViews)
}

func treeTypes(rc *plugin.RequestContext) (any, error) {
	return cql.Tree(rc, "type", "name", lucide.Icon("braces"), listTypes)
}

func treeFunctions(rc *plugin.RequestContext) (any, error) {
	return cql.Tree(rc, "function", "name", lucide.Icon("function-square"), listFunctions)
}

func treeNodes(rc *plugin.RequestContext) (any, error) {
	return cql.Tree(rc, "node", "address", lucide.Icon("server"), listNodes)
}

func listKeyspaces(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, durable_writes, replication
FROM system_schema.keyspaces`)
	if err != nil {
		return nil, err
	}
	tableCounts, _ := cql.CountByKeyspace(rc.Ctx, s, "system_schema.tables")
	viewCounts, _ := cql.CountByKeyspace(rc.Ctx, s, "system_schema.views")
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		name := fmt.Sprint(r["keyspace_name"])
		if cql.IsSystemKeyspace(name) {
			continue
		}
		item := row{
			"name":           name,
			"durable_writes": r["durable_writes"],
			"replication":    jsontext.Compact(r["replication"]),
			"tables":         tableCounts[name],
			"views":          viewCounts[name],
			"ref":            plugin.ResourceIdentity{Kind: "keyspace", Name: name, UID: name},
		}
		out = append(out, item)
	}
	return cql.PageRows(rc, out, scanCap)
}

func keyspaceOverview(rc *plugin.RequestContext) (any, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return nil, err
	}
	page, err := listKeyspaces(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range page.(plugin.Page[row]).Items {
		if r["name"] == keyspace {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

func listTables(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	keyspace, err := cql.ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, table_name, comment, gc_grace_seconds, bloom_filter_fp_chance, caching, compaction, compression
FROM system_schema.tables`)
	if err != nil {
		return nil, err
	}
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["table_name"])
		if cql.IsSystemKeyspace(ks) || (keyspace != "" && ks != keyspace) {
			continue
		}
		item := row{
			"name":                   name,
			"keyspace":               ks,
			"comment":                r["comment"],
			"gc_grace_seconds":       r["gc_grace_seconds"],
			"bloom_filter_fp_chance": r["bloom_filter_fp_chance"],
			"caching":                jsontext.Compact(r["caching"]),
			"compaction":             jsontext.Compact(r["compaction"]),
			"compression":            jsontext.Compact(r["compression"]),
			"ref":                    plugin.ResourceIdentity{Kind: "table", Namespace: ks, Name: name, UID: ks + "." + name},
		}
		out = append(out, item)
	}
	return cql.PageRows(rc, out, scanCap)
}

func listViews(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	keyspace, err := cql.ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, view_name, base_table_name, where_clause
FROM system_schema.views`)
	if err != nil {
		return nil, err
	}
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["view_name"])
		if cql.IsSystemKeyspace(ks) || (keyspace != "" && ks != keyspace) {
			continue
		}
		out = append(out, row{
			"name":         name,
			"keyspace":     ks,
			"base_table":   r["base_table_name"],
			"where_clause": r["where_clause"],
			"ref":          plugin.ResourceIdentity{Kind: "view", Namespace: ks, Name: name, UID: ks + "." + name},
		})
	}
	return cql.PageRows(rc, out, scanCap)
}

func listTypes(rc *plugin.RequestContext) (any, error) {
	rows, err := typeItems(rc)
	if err != nil {
		return nil, err
	}
	return cql.PageRows(rc, rows, scanCap)
}

func typeItems(rc *plugin.RequestContext) ([]row, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	return cql.Types(rc, s)
}

func typeOverview(rc *plugin.RequestContext) (any, error) {
	return cql.ScopedOverview(rc, "keyspace", "name", "name", typeItems)
}

func listFunctions(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	keyspace, err := cql.ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, function_name, argument_names, argument_types, return_type, language, body
FROM system_schema.functions`)
	if err != nil {
		return nil, err
	}
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["function_name"])
		if cql.IsSystemKeyspace(ks) || (keyspace != "" && ks != keyspace) {
			continue
		}
		args := cql.TypeFields(r["argument_names"], r["argument_types"])
		id := functionID(ks, name, args)
		out = append(out, row{
			"name":        name,
			"keyspace":    ks,
			"arguments":   args,
			"return_type": r["return_type"],
			"language":    r["language"],
			"body":        r["body"],
			"ref":         plugin.ResourceIdentity{Kind: "function", Namespace: ks, Name: name, UID: id},
		})
	}
	return cql.PageRows(rc, out, scanCap)
}

func functionOverview(rc *plugin.RequestContext) (any, error) {
	id := rc.Param("id")
	page, err := listFunctions(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range page.(plugin.Page[row]).Items {
		ref, _ := r["ref"].(plugin.ResourceIdentity)
		if ref.UID == id {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

func listNodes(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	local, err := s.Rows(rc.Ctx, `
SELECT listen_address, rpc_address, data_center, rack, release_version, schema_version
FROM system.local`)
	if err != nil {
		return nil, err
	}
	peers, _ := s.Rows(rc.Ctx, `
SELECT peer, data_center, rack, release_version, schema_version
FROM system.peers`)
	out := make([]row, 0, len(local)+len(peers))
	for _, r := range local {
		addr := fmt.Sprint(firstNonEmpty(r["rpc_address"], r["listen_address"], "local"))
		out = append(out, nodeRow(addr, r))
	}
	for _, r := range peers {
		addr := fmt.Sprint(firstNonEmpty(r["peer"], "peer"))
		out = append(out, nodeRow(addr, r))
	}
	return cql.PageRows(rc, out, scanCap)
}

func nodeOverview(rc *plugin.RequestContext) (any, error) {
	address := rc.Param("address")
	page, err := listNodes(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range page.(plugin.Page[row]).Items {
		if fmt.Sprint(r["address"]) == address {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

func tableRows(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	req, err := rc.Page()
	if err != nil {
		return nil, err
	}
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit > s.Opts.RowLimit {
		limit = s.Opts.RowLimit
	}
	state, err := cql.DecodePageState(req.Cursor)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(rc.Ctx, s.Opts.QueryTimeout)
	defer cancel()
	// No free-text data filter here: CQL can't LIKE/scan arbitrary columns without
	// per-column SASI indexes, so the grid's search box is a no-op for CQL data.
	iter := s.DB.Query(fmt.Sprintf("SELECT * FROM %s LIMIT %d", sqldb.Qualified(keyspace, table), limit)).
		WithContext(ctx).
		Consistency(s.Opts.Consistency).
		PageSize(limit).
		PageState(state).
		Iter()
	rows, err := s.Scan(iter, limit, s.Opts.RedactPatterns)
	if err != nil {
		return nil, err
	}
	pk, err := cql.PrimaryKey(rc.Ctx, s, keyspace, table)
	if err != nil {
		return nil, err
	}
	sqlrows.AttachKeys(rows, pk, s.Opts.RedactPatterns)
	next := cql.EncodePageState(iter.PageState())
	return plugin.Page[row]{Items: rows, NextCursor: next}, nil
}

func tableColumnsRoute(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT column_name, kind, position, type
FROM system_schema.columns
WHERE keyspace_name = ? AND table_name = ?`, keyspace, table)
	if err != nil {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool {
		ki, kj := fmt.Sprint(rows[i]["kind"]), fmt.Sprint(rows[j]["kind"])
		if ki != kj {
			return columnKindRank(ki) < columnKindRank(kj)
		}
		return intValue(rows[i]["position"]) < intValue(rows[j]["position"])
	})
	for i := range rows {
		rows[i]["keyspace"] = keyspace
		rows[i]["table"] = table
		columnName := fmt.Sprint(rows[i]["column_name"])
		databaseType := fmt.Sprint(rows[i]["type"])
		readOnly := sqldb.RedactColumn(columnName, s.Opts.RedactPatterns) ||
			strings.Contains(fmt.Sprint(rows[i]["kind"]), "partition_key") ||
			strings.Contains(fmt.Sprint(rows[i]["kind"]), "clustering")
		sqldb.AnnotateTableColumn(rows[i], databaseType, readOnly)
	}
	return cql.PageRows(rc, rows, scanCap)
}

func tableIndexes(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT index_name, kind, options
FROM system_schema.indexes
WHERE keyspace_name = ? AND table_name = ?`, keyspace, table)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		r["options"] = jsontext.Compact(r["options"])
		r["keyspace"] = keyspace
		r["table"] = table
	}
	return cql.PageRows(rc, rows, scanCap)
}

func tableDefinition(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	cols, err := tableColumnsRoute(rc)
	if err != nil {
		return nil, err
	}
	indexes, err := tableIndexes(rc)
	if err != nil {
		return nil, err
	}
	return row{"keyspace": keyspace, "table": table, "columns": cols, "indexes": indexes}, nil
}

func viewDefinition(rc *plugin.RequestContext) (any, error) {
	keyspace, view, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	page, err := listViews(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range page.(plugin.Page[row]).Items {
		if r["keyspace"] == keyspace && r["name"] == view {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

func completionRoute(rc *plugin.RequestContext) (any, error) {
	s, err := cassandraSession(rc)
	if err != nil {
		return nil, err
	}
	return cql.Completions(rc.Ctx, s, []string{
		"SELECT", "FROM", "WHERE", "LIMIT", "INSERT INTO", "UPDATE", "DELETE FROM",
		"CREATE TABLE", "ALTER TABLE", "TRUNCATE",
	})
}

func dropIndex(rc *plugin.RequestContext) (any, error) {
	keyspace, _, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	name, err := sqldb.SafeIdentifier(rc.Param("name"))
	if err != nil {
		return nil, err
	}
	return ddl.Exec(rc, "DROP INDEX "+sqldb.Qualified(keyspace, name))
}

// --- row mutations ------------------------------------------------------

func queryStream(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, err := cassandraSession(rc)
	if err != nil {
		return err
	}
	return s.Stream(func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
		return executeQueryRequest(ctx, s, req)
	}).Serve(rc, client)
}

func executeQueryRequest(parent context.Context, s *Session, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
	return s.Query(parent, req, func(ctx context.Context, statements []string) (sqldb.QueryResult, error) {
		return cql.Script(ctx, statements, func(ctx context.Context, statement string) (sqldb.StatementResult, error) {
			return s.Statement(ctx, statement, statementReturnsRows(statement), nil, columnNames)
		})
	})
}

func columnNames(iter *gocql.Iter) []string {
	out := make([]string, 0, len(iter.Columns()))
	for _, col := range iter.Columns() {
		out = append(out, col.Name)
	}
	return out
}

func nodeRow(address string, r row) row {
	item := row{
		"address":         address,
		"data_center":     r["data_center"],
		"rack":            r["rack"],
		"release_version": r["release_version"],
		"schema_version":  r["schema_version"],
	}
	item["ref"] = plugin.ResourceIdentity{Kind: "node", Name: address, UID: address}
	return item
}

func isReadOnlyStatement(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT", "WITH", "DESC", "DESCRIBE", "SHOW":
		return true
	default:
		return false
	}
}

func statementReturnsRows(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT":
		return true
	default:
		return false
	}
}

func cassandraErr(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
}

func functionID(keyspace, name, args string) string {
	return keyspace + "." + name + "(" + args + ")"
}

func firstNonEmpty(values ...any) any {
	for _, value := range values {
		if strings.TrimSpace(fmt.Sprint(value)) != "" && fmt.Sprint(value) != "<nil>" {
			return value
		}
	}
	return ""
}

func columnKindRank(kind string) int {
	switch kind {
	case "partition_key":
		return 0
	case "clustering":
		return 1
	case "regular":
		return 2
	case "static":
		return 3
	default:
		return 4
	}
}

func intValue(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	default:
		i, _ := strconv.Atoi(fmt.Sprint(x))
		return i
	}
}
