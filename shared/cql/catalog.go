package cql

import (
	"context"
	"fmt"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Scope narrows a system_schema read to its partition: every keyspace when
// Keyspace is empty, one keyspace, or one object of it when Name is also set.
// Detail routes read their object by primary key, so they find it however many
// objects sort before it, instead of searching a capped or paged list.
type Scope struct {
	Keyspace string
	Name     string
}

// ListScope is a list route's scope: the request's ScopedKeyspace, if any.
func ListScope(rc *plugin.RequestContext) (Scope, error) {
	keyspace, err := ScopedKeyspace(rc)
	return Scope{Keyspace: keyspace}, err
}

// ObjectScope is a detail route's scope, read from its keyspace and name params.
func ObjectScope(rc *plugin.RequestContext, keyspaceParam, nameParam string) (Scope, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param(keyspaceParam))
	if err != nil {
		return Scope{}, err
	}
	name, err := sqldb.SafeIdentifier(rc.Param(nameParam))
	if err != nil {
		return Scope{}, err
	}
	return Scope{Keyspace: keyspace, Name: name}, nil
}

// FunctionScope reads the keyspace and function name out of a function's
// "keyspace.name(argument types)" identity.
func FunctionScope(id string) (Scope, error) {
	keyspace, rest, ok := strings.Cut(id, ".")
	name, _, hasArgs := strings.Cut(rest, "(")
	if !ok || !hasArgs {
		return Scope{}, fmt.Errorf("%w: function id must be keyspace.name(arguments)", plugin.ErrInvalidInput)
	}
	if _, err := sqldb.SafeIdentifier(keyspace); err != nil {
		return Scope{}, err
	}
	if _, err := sqldb.SafeIdentifier(name); err != nil {
		return Scope{}, err
	}
	return Scope{Keyspace: keyspace, Name: name}, nil
}

// Where is the scope's WHERE clause and arguments, with nameColumn holding the
// object name. Without a keyspace it is empty.
func (s Scope) Where(nameColumn string) (string, []any) {
	switch {
	case s.Keyspace == "":
		return "", nil
	case s.Name == "":
		return " WHERE keyspace_name = ?", []any{s.Keyspace}
	default:
		return " WHERE keyspace_name = ? AND " + nameColumn + " = ?", []any{s.Keyspace, s.Name}
	}
}

// SchemaRows reads columns of a system_schema table within scope, skipping the
// system keyspaces.
func SchemaRows(ctx context.Context, q Querier, scope Scope, table, nameColumn, columns string) ([]plugin.TableRow, error) {
	where, args := scope.Where(nameColumn)
	rows, err := q.Rows(ctx, "SELECT "+columns+" FROM "+table+where, args...)
	if err != nil {
		return nil, err
	}
	out := rows[:0]
	for _, r := range rows {
		if !IsSystemKeyspace(fmt.Sprint(r["keyspace_name"])) {
			out = append(out, r)
		}
	}
	return out, nil
}

// One is the single row a detail read returns, or ErrNotFound.
func One(rows []plugin.TableRow, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, plugin.ErrNotFound
	}
	return rows[0], nil
}

// Types lists the user-defined types in scope.
func Types(ctx context.Context, q Querier, scope Scope) ([]plugin.TableRow, error) {
	rows, err := SchemaRows(ctx, q, scope, "system_schema.types", "type_name", "keyspace_name, type_name, field_names, field_types")
	if err != nil {
		return nil, err
	}
	out := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["type_name"])
		out = append(out, plugin.TableRow{
			"name":     name,
			"keyspace": ks,
			"fields":   TypeFields(r["field_names"], r["field_types"]),
			"ref":      plugin.ResourceIdentity{Kind: "type", Namespace: ks, Name: name, UID: ks + "." + name},
		})
	}
	return out, nil
}

// Views lists the materialized views in scope.
func Views(ctx context.Context, q Querier, scope Scope) ([]plugin.TableRow, error) {
	rows, err := SchemaRows(ctx, q, scope, "system_schema.views", "view_name", "keyspace_name, view_name, base_table_name, where_clause, include_all_columns")
	if err != nil {
		return nil, err
	}
	out := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["view_name"])
		out = append(out, plugin.TableRow{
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

// Functions lists the user-defined functions in scope. Overloads share a name,
// so a function's identity carries its argument types.
func Functions(ctx context.Context, q Querier, scope Scope) ([]plugin.TableRow, error) {
	rows, err := SchemaRows(ctx, q, scope, "system_schema.functions", "function_name",
		"keyspace_name, function_name, argument_names, argument_types, return_type, language, body")
	if err != nil {
		return nil, err
	}
	out := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["function_name"])
		args := TypeFields(r["argument_names"], r["argument_types"])
		out = append(out, plugin.TableRow{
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

// Catalog serves the schema-object routes shared by the CQL plugins.
type Catalog struct {
	Session func(*plugin.RequestContext) (Querier, error)
	ScanCap int
}

func (c Catalog) list(rc *plugin.RequestContext, read func(context.Context, Querier, Scope) ([]plugin.TableRow, error)) (any, error) {
	q, err := c.Session(rc)
	if err != nil {
		return nil, err
	}
	scope, err := ListScope(rc)
	if err != nil {
		return nil, err
	}
	rows, err := read(rc.Ctx, q, scope)
	if err != nil {
		return nil, err
	}
	return PageRows(rc, rows, c.ScanCap)
}

func (c Catalog) detail(rc *plugin.RequestContext, nameParam string, read func(context.Context, Querier, Scope) ([]plugin.TableRow, error)) (any, error) {
	q, err := c.Session(rc)
	if err != nil {
		return nil, err
	}
	scope, err := ObjectScope(rc, "keyspace", nameParam)
	if err != nil {
		return nil, err
	}
	return One(read(rc.Ctx, q, scope))
}

// ListTypes serves the type list, narrowed to the request's keyspace.
func (c Catalog) ListTypes(rc *plugin.RequestContext) (any, error) { return c.list(rc, Types) }

// TypeOverview serves one type, named by the keyspace and name params.
func (c Catalog) TypeOverview(rc *plugin.RequestContext) (any, error) {
	return c.detail(rc, "name", Types)
}

// ListViews serves the materialized view list, narrowed to the request's keyspace.
func (c Catalog) ListViews(rc *plugin.RequestContext) (any, error) { return c.list(rc, Views) }

// ViewDefinition serves one view, named by the keyspace and table params.
func (c Catalog) ViewDefinition(rc *plugin.RequestContext) (any, error) {
	return c.detail(rc, "table", Views)
}

// ListFunctions serves the function list, narrowed to the request's keyspace.
func (c Catalog) ListFunctions(rc *plugin.RequestContext) (any, error) {
	return c.list(rc, Functions)
}

// FunctionOverview serves one function overload, named by its id param.
func (c Catalog) FunctionOverview(rc *plugin.RequestContext) (any, error) {
	q, err := c.Session(rc)
	if err != nil {
		return nil, err
	}
	id := rc.Param("id")
	scope, err := FunctionScope(id)
	if err != nil {
		return nil, err
	}
	rows, err := Functions(rc.Ctx, q, scope)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if ref, _ := r["ref"].(plugin.ResourceIdentity); ref.UID == id {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

// Paged serves the rows load returns a page at a time.
func Paged(load func(*plugin.RequestContext) ([]plugin.TableRow, error), scanCap int) func(*plugin.RequestContext) (any, error) {
	return func(rc *plugin.RequestContext) (any, error) {
		rows, err := load(rc)
		if err != nil {
			return nil, err
		}
		return PageRows(rc, rows, scanCap)
	}
}

// All is every row as one page, for a detail payload that embeds a listing.
func All(rows []plugin.TableRow) plugin.Page[plugin.TableRow] {
	total := len(rows)
	return plugin.Page[plugin.TableRow]{Items: rows, Total: &total}
}
