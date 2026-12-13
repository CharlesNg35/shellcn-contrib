package scylladb

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// tokenColumn is the helper column the data grid carries so a row can be handed
// straight to the partition locator.
const tokenColumn = "_token"

// scanCap bounds every introspection read materialized in memory.
const scanCap = plugin.MaxPageLimit * 20

func routes() []plugin.Route {
	return append(clusterRoutes(), []plugin.Route{
		{ID: "scylladb.keyspaces.tree", Method: plugin.MethodGet, Path: "/tree/keyspaces", Permission: "scylladb.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.keyspaces.tree", Handle: treeKeyspaces},
		{ID: "scylladb.relations.tree", Method: plugin.MethodGet, Path: "/tree/relations", Permission: "scylladb.tables.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.relations.tree", Handle: treeRelations},
		{ID: "scylladb.types.tree", Method: plugin.MethodGet, Path: "/tree/types", Permission: "scylladb.types.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.types.tree", Handle: treeTypes},
		{ID: "scylladb.functions.tree", Method: plugin.MethodGet, Path: "/tree/functions", Permission: "scylladb.functions.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.functions.tree", Handle: treeFunctions},

		{ID: "scylladb.keyspaces.list", Method: plugin.MethodGet, Path: "/keyspaces", Permission: "scylladb.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.keyspaces.list", Handle: listKeyspaces},
		{ID: "scylladb.keyspace.overview", Method: plugin.MethodGet, Path: "/keyspaces/{keyspace}/overview", Permission: "scylladb.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.keyspace.overview", Handle: keyspaceOverview},
		{ID: "scylladb.keyspace.create", Method: plugin.MethodPost, Path: "/keyspaces", Permission: "scylladb.keyspaces.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.keyspace.create", Input: keyspaceCreateSchema(), Handle: cql.Create[keyspaceRequest](ddl)},
		{ID: "scylladb.keyspace.drop", Method: plugin.MethodDelete, Path: "/keyspaces/{keyspace}", Permission: "scylladb.keyspaces.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "scylladb.keyspace.drop", Handle: ddl.DropKeyspace},

		{ID: "scylladb.tables.list", Method: plugin.MethodGet, Path: "/tables", Permission: "scylladb.tables.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.tables.list", Handle: listTables},
		{ID: "scylladb.table.create", Method: plugin.MethodPost, Path: "/keyspaces/{keyspace}/tables", Permission: "scylladb.tables.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.table.create", Input: tableCreateSchema(), Handle: cql.Create[tableRequest](ddl)},
		{ID: "scylladb.table.truncate", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/truncate", Permission: "scylladb.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "scylladb.table.truncate", Handle: ddl.TruncateTable},
		{ID: "scylladb.table.drop", Method: plugin.MethodDelete, Path: "/tables/{keyspace}/{table}", Permission: "scylladb.tables.delete", Risk: plugin.RiskDestructive, Critical: true, AuditEvent: "scylladb.table.drop", Handle: ddl.DropTable},
		{ID: "scylladb.table.rows", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/rows", Permission: "scylladb.tables.data.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.table.rows", Handle: tableRows},
		{ID: "scylladb.table.columns", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/columns", Permission: "scylladb.tables.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.table.columns", Handle: tableColumnsRoute},
		{ID: "scylladb.table.row.insert", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/rows", Permission: "scylladb.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.table.row.insert", Handle: ddl.InsertRow},
		{ID: "scylladb.table.row.update", Method: plugin.MethodPatch, Path: "/tables/{keyspace}/{table}/rows", Permission: "scylladb.tables.data.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.table.row.update", Handle: ddl.UpdateRow},
		{ID: "scylladb.table.row.delete", Method: plugin.MethodDelete, Path: "/tables/{keyspace}/{table}/rows", Permission: "scylladb.tables.data.delete", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.table.row.delete", Handle: ddl.DeleteRow},
		{ID: "scylladb.table.indexes", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/indexes", Permission: "scylladb.indexes.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.table.indexes", Handle: tableIndexes},
		{ID: "scylladb.table.definition", Method: plugin.MethodGet, Path: "/tables/{keyspace}/{table}/definition", Permission: "scylladb.tables.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.table.definition", Handle: tableDefinition},
		{ID: "scylladb.column.add", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/columns", Permission: "scylladb.tables.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.column.add", Input: columnAddSchema(), Handle: ddl.AddColumn},
		{ID: "scylladb.column.drop", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/columns/drop", Permission: "scylladb.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.column.drop", Handle: ddl.DropColumn},
		{ID: "scylladb.index.create", Method: plugin.MethodPost, Path: "/tables/{keyspace}/{table}/indexes", Permission: "scylladb.tables.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.index.create", Input: indexCreateSchema(), Handle: cql.Create[indexRequest](ddl)},
		{ID: "scylladb.index.drop", Method: plugin.MethodPost, Path: "/keyspaces/{keyspace}/indexes/drop", Permission: "scylladb.tables.write", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.index.drop", Handle: dropIndex},

		{ID: "scylladb.views.list", Method: plugin.MethodGet, Path: "/views", Permission: "scylladb.views.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.views.list", Handle: listViews},
		{ID: "scylladb.view.definition", Method: plugin.MethodGet, Path: "/views/{keyspace}/{table}/definition", Permission: "scylladb.views.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.view.definition", Handle: viewDefinition},
		{ID: "scylladb.view.drop", Method: plugin.MethodDelete, Path: "/views/{keyspace}/{view}", Permission: "scylladb.tables.delete", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.view.drop", Handle: ddl.DropView},

		{ID: "scylladb.types.list", Method: plugin.MethodGet, Path: "/types", Permission: "scylladb.types.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.types.list", Handle: listTypes},
		{ID: "scylladb.type.overview", Method: plugin.MethodGet, Path: "/types/{keyspace}/{name}/overview", Permission: "scylladb.types.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.type.overview", Handle: typeOverview},
		{ID: "scylladb.type.create", Method: plugin.MethodPost, Path: "/keyspaces/{keyspace}/types", Permission: "scylladb.types.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.type.create", Input: typeCreateSchema(), Handle: cql.Create[cql.TypeRequest](ddl)},
		{ID: "scylladb.type.drop", Method: plugin.MethodDelete, Path: "/types/{keyspace}/{name}", Permission: "scylladb.types.delete", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.type.drop", Handle: ddl.DropType},

		{ID: "scylladb.functions.list", Method: plugin.MethodGet, Path: "/functions", Permission: "scylladb.functions.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.functions.list", Handle: listFunctions},
		{ID: "scylladb.function.overview", Method: plugin.MethodGet, Path: "/functions/{id}/overview", Permission: "scylladb.functions.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.function.overview", Handle: functionOverview},

		{ID: "scylladb.completion", Method: plugin.MethodGet, Path: "/completion", Permission: "scylladb.keyspaces.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.completion", Handle: completionRoute},
		{ID: "scylladb.query", Method: plugin.MethodWS, Path: "/query", Permission: "scylladb.query.execute", Risk: plugin.RiskPrivileged, AuditEvent: "scylladb.query", Stream: queryStream},
		{ID: "scylladb.query.cancel", Method: plugin.MethodPost, Path: "/query/cancel", Permission: "scylladb.query.cancel", Risk: plugin.RiskWrite, AuditEvent: "scylladb.query.cancel", Handle: ddl.CancelQueries},

		{ID: "scylladb.queries.list", Method: plugin.MethodGet, Path: "/saved-queries", Permission: "scylladb.queries.read", Risk: plugin.RiskSafe, AuditEvent: "scylladb.queries.list", Handle: listSavedQueries},
		{ID: "scylladb.query.save", Method: plugin.MethodPost, Path: "/saved-queries", Permission: "scylladb.queries.write", Risk: plugin.RiskWrite, AuditEvent: "scylladb.query.save", Input: savedQuerySchema(), Handle: saveQuery},
		{ID: "scylladb.query.delete", Method: plugin.MethodDelete, Path: "/saved-queries/{key}", Permission: "scylladb.queries.delete", Risk: plugin.RiskDestructive, AuditEvent: "scylladb.query.delete", Handle: deleteSavedQuery},
	}...)
}

func scyllaSession(rc *plugin.RequestContext) (*Session, error) {
	return unwrap(rc.Session)
}

var ddl = cql.Routes{
	Session: func(rc *plugin.RequestContext) (cql.Executor, error) {
		return scyllaSession(rc)
	},
	GridColumns: []string{tokenColumn},
}

// keyspaceCreateSchema defaults to NetworkTopologyStrategy because ScyllaDB
// rejects SimpleStrategy for tablet-replicated keyspaces.
func keyspaceCreateSchema() *plugin.Schema {
	simpleStrategy := plugin.Condition{AllOf: []plugin.Rule{{Field: "replication_class", Op: plugin.OpEq, Value: "SimpleStrategy"}}}
	networkTopology := plugin.Condition{AllOf: []plugin.Rule{{Field: "replication_class", Op: plugin.OpEq, Value: "NetworkTopologyStrategy"}}}
	tabletsEnabled := plugin.Condition{AllOf: []plugin.Rule{{Field: "tablets", Op: plugin.OpEq, Value: "enabled"}}}
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Keyspace", Fields: []plugin.Field{
		{Key: "name", Label: "Keyspace name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "replication_class", Label: "Replication class", Type: plugin.FieldSelect, Required: true, Default: "NetworkTopologyStrategy", Options: []plugin.Option{
			{Label: "NetworkTopologyStrategy", Value: "NetworkTopologyStrategy"},
			{Label: "SimpleStrategy", Value: "SimpleStrategy"},
		}, Help: "ScyllaDB rejects SimpleStrategy for tablet-replicated keyspaces; prefer NetworkTopologyStrategy."},
		{Key: "replication_factor", Label: "Replication factor", Type: plugin.FieldNumber, Default: 1, VisibleWhen: &simpleStrategy, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 20}}},
		{Key: "datacenter_replication", Label: "Datacenter replication", Type: plugin.FieldMap, Required: true, VisibleWhen: &networkTopology, KeyPlaceholder: "datacenter", AddLabel: "Add datacenter", Item: &plugin.Field{Type: plugin.FieldNumber, Default: 1, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 20}}}},
		{Key: "durable_writes", Label: "Durable writes", Type: plugin.FieldToggle, Default: true},
		{Key: "tablets", Label: "Tablets", Type: plugin.FieldSelect, Default: "default", Options: []plugin.Option{
			{Label: "Cluster default", Value: "default"},
			{Label: "Enabled", Value: "enabled"},
			{Label: "Disabled (vnodes)", Value: "disabled"},
		}, Help: "Tablets let ScyllaDB rebalance data per table instead of per node."},
		{Key: "initial_tablets", Label: "Initial tablets", Type: plugin.FieldNumber, VisibleWhen: &tabletsEnabled, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 4096}}, Help: "Leave empty to let ScyllaDB pick the initial tablet count."},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

func tableCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Table", Fields: []plugin.Field{
		{Key: "name", Label: "Table name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "columns", Label: "Columns", Type: plugin.FieldArray, Required: true, MinItems: 1, ItemLabel: "Column", Item: &plugin.Field{Type: plugin.FieldObject, Fields: []plugin.Field{
			{Key: "name", Label: "Name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
			{Key: "type", Label: "Type", Type: plugin.FieldAutocomplete, Required: true, Placeholder: "text", Options: cqlTypeOptions()},
		}}},
		{Key: "primary_key", Label: "Primary key", Type: plugin.FieldText, Required: true, Help: "CQL primary key expression, for example id or ((tenant_id, bucket), created_at)."},
		{Key: "compaction_strategy", Label: "Compaction strategy", Type: plugin.FieldSelect, Default: "", Options: []plugin.Option{
			{Label: "Table default", Value: ""},
			{Label: "Incremental (ICS)", Value: "IncrementalCompactionStrategy"},
			{Label: "Size tiered (STCS)", Value: "SizeTieredCompactionStrategy"},
			{Label: "Leveled (LCS)", Value: "LeveledCompactionStrategy"},
			{Label: "Time window (TWCS)", Value: "TimeWindowCompactionStrategy"},
		}},
		{Key: "default_time_to_live", Label: "Default TTL", Type: plugin.FieldNumber, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 0}, {Type: plugin.ValidatorMax, Value: 630720000}}, Help: "Seconds. 0 keeps rows forever."},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

func columnAddSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Column", Fields: []plugin.Field{
		{Key: "name", Label: "Column name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "type", Label: "Type", Type: plugin.FieldAutocomplete, Required: true, Default: "text", Options: cqlTypeOptions()},
	}}}}
}

func indexCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Index", Fields: []plugin.Field{
		{Key: "name", Label: "Index name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "column", Label: "Column", Type: plugin.FieldSelect, Required: true, OptionsSource: &plugin.DataSource{RouteID: "scylladb.table.columns", Params: tableParams()}, Help: "A ScyllaDB secondary index covers a single column."},
		{Key: "local", Label: "Local index", Type: plugin.FieldToggle, Help: "Restricts the index to each partition, avoiding a global index materialized view."},
	}}}}
}

func typeCreateSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Type", Fields: []plugin.Field{
		{Key: "name", Label: "Type name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
		{Key: "fields", Label: "Fields", Type: plugin.FieldArray, Required: true, MinItems: 1, ItemLabel: "Field", Item: &plugin.Field{Type: plugin.FieldObject, Fields: []plugin.Field{
			{Key: "name", Label: "Name", Type: plugin.FieldText, Required: true, Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: sqldb.IdentifierPattern}}},
			{Key: "type", Label: "Type", Type: plugin.FieldAutocomplete, Required: true, Placeholder: "text", Options: cqlTypeOptions()},
		}}},
		{Key: "if_not_exists", Label: "If not exists", Type: plugin.FieldToggle, Default: true},
	}}}}
}

func cqlTypeOptions() []plugin.Option {
	types := []string{
		"ascii", "bigint", "blob", "boolean", "counter", "date", "decimal", "double",
		"duration", "float", "inet", "int", "smallint", "text", "time", "timestamp",
		"timeuuid", "tinyint", "uuid", "varchar", "varint",
		"list<text>", "set<text>", "map<text, text>", "frozen<list<text>>",
	}
	out := make([]plugin.Option, 0, len(types))
	for _, t := range types {
		out = append(out, plugin.Option{Label: t, Value: t})
	}
	return out
}

// treeKeyspaces lists keyspaces as expandable branches that drill into their
// tables and materialized views.
func treeKeyspaces(rc *plugin.RequestContext) (any, error) {
	page, tree, err := cql.KeyspaceTree(rc, lucide.Icon("database"), "scylladb.relations.tree", listKeyspaces)
	if err != nil {
		return nil, err
	}
	for i, r := range page.Items {
		tree.Items[i].Data = map[string]any{"tables": r["tables"], "views": r["views"]}
	}
	return tree, nil
}

// treeRelations lists a keyspace's tables and materialized views as leaves,
// scoped by the p.keyspace param the parent node supplies.
func treeRelations(rc *plugin.RequestContext) (any, error) {
	return cql.RelationsTree(rc, lucide.Icon("table-2"), lucide.Icon("panel-top"), listTables, listViews)
}

func treeTypes(rc *plugin.RequestContext) (any, error) {
	return cql.Tree(rc, "type", "name", lucide.Icon("braces"), listTypes)
}

func treeFunctions(rc *plugin.RequestContext) (any, error) {
	return cql.Tree(rc, "function", "name", lucide.Icon("function-square"), listFunctions)
}

func listKeyspaces(rc *plugin.RequestContext) (any, error) {
	rows, err := keyspaceItems(rc)
	if err != nil {
		return nil, err
	}
	return cql.PageRows(rc, rows, scanCap)
}

// keyspaceItems builds the unpaged keyspace list. Detail routes read it directly
// so a lookup still finds its record when the caller's page ends before it.
func keyspaceItems(rc *plugin.RequestContext) ([]row, error) {
	s, err := scyllaSession(rc)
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
	typeCounts, _ := cql.CountByKeyspace(rc.Ctx, s, "system_schema.types")
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		name := fmt.Sprint(r["keyspace_name"])
		if cql.IsSystemKeyspace(name) {
			continue
		}
		totals := keyspaceEstimateTotals(rc.Ctx, s, name)
		out = append(out, row{
			"name":            name,
			"durable_writes":  r["durable_writes"],
			"replication":     jsontext.Compact(r["replication"]),
			"tables":          tableCounts[name],
			"views":           viewCounts[name],
			"types":           typeCounts[name],
			"partitions":      totals.Partitions,
			"estimated_bytes": totals.Bytes,
			"ref":             plugin.ResourceIdentity{Kind: "keyspace", Name: name, UID: name},
		})
	}
	return out, nil
}

func keyspaceOverview(rc *plugin.RequestContext) (any, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return nil, err
	}
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	items, err := keyspaceItems(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range items {
		if r["name"] != keyspace {
			continue
		}
		ranges, err := s.Rows(rc.Ctx, `SELECT start_token FROM system.token_ring WHERE keyspace_name = ?`, keyspace)
		if err == nil {
			r["token_ranges"] = len(ranges)
		}
		return r, nil
	}
	return nil, plugin.ErrNotFound
}

func listTables(rc *plugin.RequestContext) (any, error) {
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	keyspace, err := cql.ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, table_name, comment, gc_grace_seconds, bloom_filter_fp_chance, caching, compaction, compression, default_time_to_live, speculative_retry
FROM system_schema.tables`)
	if err != nil {
		return nil, err
	}
	estimates := map[string]estimateTotals{}
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["table_name"])
		if cql.IsSystemKeyspace(ks) || (keyspace != "" && ks != keyspace) {
			continue
		}
		if _, ok := estimates[ks]; !ok {
			estimates[ks] = keyspaceEstimateTotals(rc.Ctx, s, ks)
		}
		totals := estimates[ks].Tables[name]
		out = append(out, row{
			"name":                   name,
			"keyspace":               ks,
			"comment":                r["comment"],
			"gc_grace_seconds":       r["gc_grace_seconds"],
			"bloom_filter_fp_chance": r["bloom_filter_fp_chance"],
			"default_time_to_live":   r["default_time_to_live"],
			"speculative_retry":      r["speculative_retry"],
			"caching":                jsontext.Compact(r["caching"]),
			"compaction":             jsontext.Compact(r["compaction"]),
			"compaction_strategy":    compactionStrategy(r["compaction"]),
			"compression":            jsontext.Compact(r["compression"]),
			"partitions":             totals.Partitions,
			"estimated_bytes":        totals.Bytes,
			"ref":                    plugin.ResourceIdentity{Kind: "table", Namespace: ks, Name: name, UID: ks + "." + name},
		})
	}
	return cql.PageRows(rc, out, scanCap)
}

func listViews(rc *plugin.RequestContext) (any, error) {
	rows, err := viewItems(rc)
	if err != nil {
		return nil, err
	}
	return cql.PageRows(rc, rows, scanCap)
}

func viewItems(rc *plugin.RequestContext) ([]row, error) {
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	keyspace, err := cql.ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT keyspace_name, view_name, base_table_name, where_clause, include_all_columns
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
			"name":                name,
			"keyspace":            ks,
			"base_table":          r["base_table_name"],
			"where_clause":        r["where_clause"],
			"include_all_columns": r["include_all_columns"],
			"ref":                 plugin.ResourceIdentity{Kind: "view", Namespace: ks, Name: name, UID: ks + "." + name},
		})
	}
	return out, nil
}

func listTypes(rc *plugin.RequestContext) (any, error) {
	rows, err := typeItems(rc)
	if err != nil {
		return nil, err
	}
	return cql.PageRows(rc, rows, scanCap)
}

func typeItems(rc *plugin.RequestContext) ([]row, error) {
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	return cql.Types(rc, s)
}

func typeOverview(rc *plugin.RequestContext) (any, error) {
	return cql.ScopedOverview(rc, "keyspace", "name", "name", typeItems)
}

func listFunctions(rc *plugin.RequestContext) (any, error) {
	rows, err := functionItems(rc)
	if err != nil {
		return nil, err
	}
	return cql.PageRows(rc, rows, scanCap)
}

func functionItems(rc *plugin.RequestContext) ([]row, error) {
	s, err := scyllaSession(rc)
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
		out = append(out, row{
			"name":        name,
			"keyspace":    ks,
			"arguments":   args,
			"return_type": r["return_type"],
			"language":    r["language"],
			"body":        r["body"],
			"ref":         plugin.ResourceIdentity{Kind: "function", Namespace: ks, Name: name, UID: ks + "." + name + "(" + args + ")"},
		})
	}
	return out, nil
}

func functionOverview(rc *plugin.RequestContext) (any, error) {
	id := rc.Param("id")
	items, err := functionItems(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range items {
		ref, _ := r["ref"].(plugin.ResourceIdentity)
		if ref.UID == id {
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
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	limit := min(req.Limit, s.Opts.RowLimit)
	state, err := cql.DecodePageState(req.Cursor)
	if err != nil {
		return nil, err
	}
	all, partitionKey, primaryKey, err := tableColumnNames(rc.Ctx, s, keyspace, table)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(rc.Ctx, s.Opts.QueryTimeout)
	defer cancel()
	// Paging is driver page state: a CQL LIMIT would exhaust the query on the
	// first page and the coordinator would stop handing back a paging state.
	stmt := fmt.Sprintf("SELECT %s FROM %s", rowProjection(all, partitionKey), sqldb.Qualified(keyspace, table))
	fetch := func(state []byte) ([]row, []byte, error) {
		iter := s.DB.Query(stmt).
			WithContext(ctx).
			Consistency(s.Opts.Consistency).
			PageSize(limit).
			PageState(state).
			Iter()
		page, err := s.Scan(iter, limit, s.Opts.RedactPatterns, tokenColumn)
		if err != nil {
			return nil, nil, err
		}
		return page, iter.PageState(), nil
	}
	rows, next, err := scanRows(fetch, state, req.Search(), limit, s.Opts.RowLimit)
	if err != nil {
		return nil, err
	}
	// A Murmur3 token needs all 64 bits, which a browser number cannot hold, so
	// the grid carries it as text.
	for _, r := range rows {
		if token, ok := r[tokenColumn]; ok {
			r[tokenColumn] = strconv.FormatInt(int64Value(token), 10)
		}
	}
	sqlrows.AttachKeys(rows, primaryKey, s.Opts.RedactPatterns)
	return plugin.Page[row]{Items: rows, NextCursor: cql.EncodePageState(next)}, nil
}

// scanRows reads one driver page, or - when the grid carries a free-text term -
// walks pages forward and keeps the rows that match it. CQL cannot LIKE/scan
// arbitrary columns without per-column indexes, so the term is applied to the
// rows the scan pulls: it stops on the page boundary past limit matches, at the
// end of the table, or once budget rows have been read, and the cursor it
// returns resumes the scan on the next request.
func scanRows(fetch func(state []byte) ([]row, []byte, error), state []byte, term string, limit, budget int) ([]row, []byte, error) {
	term = strings.TrimSpace(term)
	out := []row{}
	for scanned := 0; ; {
		page, next, err := fetch(state)
		if err != nil {
			return nil, nil, err
		}
		out = append(out, matchRows(page, term)...)
		scanned += len(page)
		state = next
		if term == "" || len(state) == 0 || len(out) >= limit || scanned >= budget {
			return out, state, nil
		}
	}
}

// matchRows keeps the rows a free-text term matches. The projected token is a
// grid helper rather than table data, so it never matches.
func matchRows(rows []row, term string) []row {
	if term == "" {
		return rows
	}
	out := make([]row, 0, len(rows))
	for _, r := range rows {
		data := maps.Clone(r)
		delete(data, tokenColumn)
		if len(plugin.FilterRows([]row{data}, term)) == 1 {
			out = append(out, r)
		}
	}
	return out
}

// rowProjection asks for the partition token alongside the row so the grid can
// hand a real token to the partition locator without a second round trip. CQL
// rejects "*" next to a function selector, so columns are named explicitly.
func rowProjection(all, partitionKey []string) string {
	if len(all) == 0 {
		return "*"
	}
	columns := make([]string, 0, len(all)+1)
	if len(partitionKey) > 0 {
		quoted := make([]string, 0, len(partitionKey))
		for _, col := range partitionKey {
			quoted = append(quoted, sqldb.QuoteIdent(col))
		}
		columns = append(columns, "token("+strings.Join(quoted, ", ")+") AS "+sqldb.QuoteIdent(tokenColumn))
	}
	for _, col := range all {
		columns = append(columns, sqldb.QuoteIdent(col))
	}
	return strings.Join(columns, ", ")
}

// tableColumnNames returns every column of a table plus its partition key and
// full primary key, read from the schema catalog so a projection or a row key
// never trusts client input.
func tableColumnNames(ctx context.Context, s *Session, keyspace, table string) (all, partitionKey, primaryKey []string, err error) {
	rows, err := cql.TableColumns(ctx, s, keyspace, table)
	if err != nil {
		return nil, nil, nil, err
	}
	all = make([]string, 0, len(rows))
	for _, r := range rows {
		all = append(all, fmt.Sprint(r["column_name"]))
	}
	sort.Strings(all)
	return all, cql.KeyColumns(rows, "partition_key"), cql.KeyColumns(rows, "partition_key", "clustering"), nil
}

func partitionKeyColumns(ctx context.Context, q cql.Querier, keyspace, table string) ([]string, error) {
	rows, err := cql.TableColumns(ctx, q, keyspace, table)
	if err != nil {
		return nil, err
	}
	return cql.KeyColumns(rows, "partition_key"), nil
}

func tableColumnsRoute(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	rows, err := s.Rows(rc.Ctx, `
SELECT column_name, kind, position, type, clustering_order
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
		kind := fmt.Sprint(rows[i]["kind"])
		readOnly := sqldb.RedactColumn(columnName, s.Opts.RedactPatterns) || kind == "partition_key" || kind == "clustering"
		sqldb.AnnotateTableColumn(rows[i], databaseType, readOnly)
	}
	return cql.PageRows(rc, rows, scanCap)
}

func tableIndexes(rc *plugin.RequestContext) (any, error) {
	keyspace, table, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	s, err := scyllaSession(rc)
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
		r["target"] = optionValue(r["options"], "target")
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
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	meta, err := s.Rows(rc.Ctx, `
SELECT * FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?`, keyspace, table)
	if err != nil {
		return nil, err
	}
	definition := row{"keyspace": keyspace, "table": table, "columns": cols, "indexes": indexes}
	if len(meta) > 0 {
		definition["options"] = meta[0]
		definition["cql"] = createTableCQL(keyspace, table, cols.(plugin.Page[row]).Items, meta[0])
	}
	return definition, nil
}

// createTableCQL renders the CREATE TABLE statement for the schema catalog rows,
// so the Definition tab shows a statement an operator can copy and replay.
func createTableCQL(keyspace, table string, columns []row, options row) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (\n", sqldb.Qualified(keyspace, table))
	partition := []string{}
	clustering := []string{}
	for _, col := range columns {
		name := fmt.Sprint(col["column_name"])
		fmt.Fprintf(&b, "    %s %s", sqldb.QuoteIdent(name), fmt.Sprint(col["type"]))
		if fmt.Sprint(col["kind"]) == "static" {
			b.WriteString(" static")
		}
		b.WriteString(",\n")
		switch fmt.Sprint(col["kind"]) {
		case "partition_key":
			partition = append(partition, sqldb.QuoteIdent(name))
		case "clustering":
			clustering = append(clustering, sqldb.QuoteIdent(name))
		}
	}
	key := strings.Join(partition, ", ")
	if len(partition) > 1 {
		key = "(" + key + ")"
	}
	if len(clustering) > 0 {
		key += ", " + strings.Join(clustering, ", ")
	}
	fmt.Fprintf(&b, "    PRIMARY KEY (%s)\n) WITH compaction = %s\n", key, cqlMapLiteral(options["compaction"]))
	fmt.Fprintf(&b, "    AND caching = %s\n", cqlMapLiteral(options["caching"]))
	fmt.Fprintf(&b, "    AND compression = %s\n", cqlMapLiteral(options["compression"]))
	fmt.Fprintf(&b, "    AND gc_grace_seconds = %d\n", intValue(options["gc_grace_seconds"]))
	fmt.Fprintf(&b, "    AND default_time_to_live = %d;", intValue(options["default_time_to_live"]))
	return b.String()
}

func viewDefinition(rc *plugin.RequestContext) (any, error) {
	keyspace, view, err := cql.TableIdent(rc)
	if err != nil {
		return nil, err
	}
	items, err := viewItems(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range items {
		if r["keyspace"] == keyspace && r["name"] == view {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

func completionRoute(rc *plugin.RequestContext) (any, error) {
	s, err := scyllaSession(rc)
	if err != nil {
		return nil, err
	}
	virtual := []sqldb.CompletionItem{}
	for _, table := range []string{
		"system.cluster_status", "system.runtime_info", "system.token_ring",
		"system.clients", "system.size_estimates", "system.large_partitions",
		"system.compaction_history", "system.config", "system_traces.sessions",
	} {
		virtual = append(virtual, sqldb.CompletionItem{Label: table, Type: "table", Detail: "ScyllaDB virtual table", Apply: table})
	}
	return cql.Completions(rc.Ctx, s, []string{
		"SELECT", "FROM", "WHERE", "LIMIT", "ALLOW FILTERING", "PER PARTITION LIMIT",
		"INSERT INTO", "UPDATE", "DELETE FROM", "BEGIN BATCH", "APPLY BATCH",
		"CREATE TABLE", "ALTER TABLE", "TRUNCATE", "USING TTL", "USING TIMEOUT",
		"IF NOT EXISTS", "BYPASS CACHE", "token(",
	}, virtual...)
}

type keyspaceRequest struct {
	cql.KeyspaceRequest
	Tablets        string `json:"tablets"`
	InitialTablets int    `json:"initial_tablets"`
}

func (r *keyspaceRequest) Statement(rc *plugin.RequestContext, q cql.Querier) (string, error) {
	stmt, err := r.KeyspaceRequest.Statement(rc, q)
	if err != nil {
		return "", err
	}
	tablets, err := tabletsClause(r.Tablets, r.InitialTablets)
	if err != nil {
		return "", err
	}
	return stmt + tablets, nil
}

// tabletsClause renders ScyllaDB's per-keyspace tablet option. An empty or
// "default" selection leaves the cluster default in place.
func tabletsClause(mode string, initial int) (string, error) {
	switch strings.TrimSpace(mode) {
	case "", "default":
		return "", nil
	case "disabled":
		return " AND tablets = {'enabled': false}", nil
	case "enabled":
		if initial <= 0 {
			return " AND tablets = {'enabled': true}", nil
		}
		if initial > 4096 {
			return "", fmt.Errorf("%w: initial tablets must be at most 4096", plugin.ErrInvalidInput)
		}
		return fmt.Sprintf(" AND tablets = {'enabled': true, 'initial': %d}", initial), nil
	default:
		return "", fmt.Errorf("%w: unsupported tablets mode", plugin.ErrInvalidInput)
	}
}

type tableRequest struct {
	cql.TableRequest
	CompactionStrategy string `json:"compaction_strategy"`
	DefaultTimeToLive  int    `json:"default_time_to_live"`
}

func (r *tableRequest) Statement(rc *plugin.RequestContext, q cql.Querier) (string, error) {
	stmt, err := r.TableRequest.Statement(rc, q)
	if err != nil {
		return "", err
	}
	options := []string{}
	if strategy := strings.TrimSpace(r.CompactionStrategy); strategy != "" {
		if !isKnownCompactionStrategy(strategy) {
			return "", fmt.Errorf("%w: unsupported compaction strategy", plugin.ErrInvalidInput)
		}
		options = append(options, fmt.Sprintf("compaction = {'class': '%s'}", strategy))
	}
	if r.DefaultTimeToLive > 0 {
		options = append(options, fmt.Sprintf("default_time_to_live = %d", r.DefaultTimeToLive))
	}
	if len(options) > 0 {
		stmt += " WITH " + strings.Join(options, " AND ")
	}
	return stmt, nil
}

func isKnownCompactionStrategy(name string) bool {
	switch name {
	case "IncrementalCompactionStrategy", "SizeTieredCompactionStrategy", "LeveledCompactionStrategy", "TimeWindowCompactionStrategy":
		return true
	default:
		return false
	}
}

type indexRequest struct {
	cql.IndexRequest
	Local bool `json:"local"`
}

// Statement builds a global index, or with Local one scoped to each partition.
func (r *indexRequest) Statement(rc *plugin.RequestContext, q cql.Querier) (string, error) {
	if !r.Local {
		return r.IndexRequest.Statement(rc, q)
	}
	return r.On(rc, func(keyspace, table, column string) (string, error) {
		partition, err := partitionKeyColumns(rc.Ctx, q, keyspace, table)
		if err != nil {
			return "", err
		}
		if len(partition) == 0 {
			return "", fmt.Errorf("%w: table has no partition key for a local index", plugin.ErrInvalidInput)
		}
		quoted := make([]string, 0, len(partition))
		for _, col := range partition {
			quoted = append(quoted, sqldb.QuoteIdent(col))
		}
		return "(" + strings.Join(quoted, ", ") + "), " + sqldb.QuoteIdent(column), nil
	})
}

func dropIndex(rc *plugin.RequestContext) (any, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return nil, err
	}
	name, err := sqldb.SafeIdentifier(rc.Param("name"))
	if err != nil {
		return nil, err
	}
	return ddl.Exec(rc, "DROP INDEX "+sqldb.Qualified(keyspace, name))
}

func queryStream(rc *plugin.RequestContext, client plugin.ClientStream) error {
	s, err := scyllaSession(rc)
	if err != nil {
		return err
	}
	return s.Stream(func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
		return executeQueryRequest(ctx, s, req)
	}).Serve(rc, client)
}

func executeQueryRequest(parent context.Context, s *Session, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
	return s.Query(parent, req, func(ctx context.Context, statements []string) (sqldb.QueryResult, error) {
		statements, tracing := splitTracingDirective(statements)
		if len(statements) == 0 {
			return sqldb.QueryResult{}, fmt.Errorf("%w: query is empty", plugin.ErrInvalidInput)
		}
		var tracer *traceCollector
		if tracing {
			tracer = &traceCollector{}
		}
		out, err := cql.Script(ctx, statements, func(ctx context.Context, statement string) (sqldb.StatementResult, error) {
			return executeStatement(ctx, s, statement, tracer)
		})
		if err != nil {
			return sqldb.QueryResult{}, err
		}
		if tracer != nil {
			if ids := tracer.IDs(); len(ids) > 0 {
				out.CommandTag += " · trace " + ids[len(ids)-1]
			}
		}
		return out, nil
	})
}

// executeStatement runs one console statement, traced into tracer when set.
func executeStatement(ctx context.Context, s *Session, statement string, tracer *traceCollector) (sqldb.StatementResult, error) {
	var trace func(*gocql.Query) *gocql.Query
	if tracer != nil {
		trace = func(q *gocql.Query) *gocql.Query { return q.Trace(tracer) }
	}
	return s.Statement(ctx, statement, statementReturnsRows(statement), trace, columnNames)
}

func columnNames(iter *gocql.Iter) []string {
	out := make([]string, 0, len(iter.Columns()))
	for _, col := range iter.Columns() {
		out = append(out, col.Name)
	}
	return out
}

func splitTracingDirective(statements []string) ([]string, bool) {
	tracing := false
	out := make([]string, 0, len(statements))
	for _, st := range statements {
		if on, ok := tracingDirective(st); ok {
			tracing = on
			continue
		}
		out = append(out, st)
	}
	return out, tracing
}

// tracingDirective recognises the cqlsh TRACING ON / TRACING OFF directive.
func tracingDirective(statement string) (on, ok bool) {
	switch strings.ToUpper(strings.Join(strings.Fields(statement), " ")) {
	case "TRACING ON":
		return true, true
	case "TRACING OFF":
		return false, true
	default:
		return false, false
	}
}

// isConsoleReadOnly lets tracing directives through read-only mode: the
// console strips them before anything runs.
func isConsoleReadOnly(statement string) bool {
	if _, ok := tracingDirective(statement); ok {
		return true
	}
	return isReadOnlyStatement(statement)
}

func queryRowsOn(ctx context.Context, s *Session, hostID, stmt string, args ...any) ([]row, error) {
	return s.RowsWith(ctx, func(q *gocql.Query) *gocql.Query {
		if hostID != "" {
			return q.SetHostID(hostID)
		}
		return q
	}, stmt, args...)
}

func isReadOnlyStatement(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT", "DESC", "DESCRIBE", "LIST", "USE":
		return true
	default:
		return false
	}
}

func statementReturnsRows(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "SELECT", "LIST", "DESC", "DESCRIBE":
		return true
	default:
		return false
	}
}

func scyllaErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, gocql.ErrNotFound):
		return fmt.Errorf("%w: %v", plugin.ErrNotFound, err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
	}
	var reqErr gocql.RequestError
	if errors.As(err, &reqErr) {
		switch reqErr.Code() {
		case gocql.ErrCodeUnauthorized:
			return fmt.Errorf("%w: %v", plugin.ErrForbidden, err)
		case gocql.ErrCodeInvalid, gocql.ErrCodeSyntax, gocql.ErrCodeConfig:
			return fmt.Errorf("%w: %v", plugin.ErrInvalidInput, err)
		case gocql.ErrCodeAlreadyExists:
			return fmt.Errorf("%w: %v", plugin.ErrConflict, err)
		}
	}
	return fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
}

// cqlMapLiteral renders a schema option map back as the CQL map literal the
// definition tab replays.
func cqlMapLiteral(value any) string {
	values, ok := value.(map[string]any)
	if !ok {
		if raw, ok := value.(map[string]string); ok {
			values = map[string]any{}
			for k, v := range raw {
				values[k] = v
			}
		} else {
			return "{}"
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, fmt.Sprintf("'%s': '%v'", key, values[key]))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func compactionStrategy(value any) string {
	if class := optionValue(value, "class"); class != "" {
		return class[strings.LastIndex(class, ".")+1:]
	}
	return ""
}

func optionValue(value any, key string) string {
	switch options := value.(type) {
	case map[string]string:
		return options[key]
	case map[string]any:
		if v, ok := options[key]; ok {
			return fmt.Sprint(v)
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
	case "static":
		return 2
	case "regular":
		return 3
	default:
		return 4
	}
}

func intValue(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int32:
		return int(x)
	case int64:
		return int(x)
	case float64:
		return int(x)
	default:
		i, _ := strconv.Atoi(fmt.Sprint(x))
		return i
	}
}

func int64Value(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	default:
		i, _ := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(x)), 10, 64)
		return i
	}
}
