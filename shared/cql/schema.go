package cql

import (
	"context"
	"fmt"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Types lists the user-defined types outside the system keyspaces, narrowed
// to the request's ScopedKeyspace.
func Types(rc *plugin.RequestContext, q Querier) ([]plugin.TableRow, error) {
	keyspace, err := ScopedKeyspace(rc)
	if err != nil {
		return nil, err
	}
	rows, err := q.Rows(rc.Ctx, `
SELECT keyspace_name, type_name, field_names, field_types
FROM system_schema.types`)
	if err != nil {
		return nil, err
	}
	out := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		ks, name := fmt.Sprint(r["keyspace_name"]), fmt.Sprint(r["type_name"])
		if IsSystemKeyspace(ks) || (keyspace != "" && ks != keyspace) {
			continue
		}
		out = append(out, plugin.TableRow{
			"name":     name,
			"keyspace": ks,
			"fields":   TypeFields(r["field_names"], r["field_types"]),
			"ref":      plugin.ResourceIdentity{Kind: "type", Namespace: ks, Name: name, UID: ks + "." + name},
		})
	}
	return out, nil
}

// Completions are the query editor completions: keywords, then extra, then the
// keyspaces, tables and columns outside the system keyspaces.
func Completions(ctx context.Context, q Querier, keywords []string, extra ...sqldb.CompletionItem) ([]sqldb.CompletionItem, error) {
	items := sqldb.NewCompletions(keywords...)
	items.Add(extra...)
	rows, err := q.Rows(ctx, `
SELECT keyspace_name, table_name, column_name
FROM system_schema.columns`)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		keyspace := fmt.Sprint(r["keyspace_name"])
		if IsSystemKeyspace(keyspace) {
			continue
		}
		table := fmt.Sprint(r["table_name"])
		items.Add(
			sqldb.CompletionItem{Label: keyspace, Type: "namespace", Detail: "keyspace"},
			sqldb.CompletionItem{Label: table, Type: "table", Detail: keyspace, Apply: sqldb.Qualified(keyspace, table)},
			sqldb.CompletionItem{Label: fmt.Sprint(r["column_name"]), Type: "property", Detail: keyspace + "." + table},
		)
	}
	return items.Items(), nil
}
