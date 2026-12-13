package cql

import (
	"context"
	"fmt"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
)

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
