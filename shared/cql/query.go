package cql

import (
	"context"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
)

const confirmMessage = "This CQL statement can change data, schema, privileges, or cluster state. Review it before running."

// IsDestructive reports statements that change data, schema or privileges.
func IsDestructive(statement string) bool {
	switch sqldb.FirstKeyword(statement) {
	case "INSERT", "UPDATE", "DELETE", "BEGIN", "APPLY", "BATCH", "CREATE", "ALTER", "DROP", "TRUNCATE", "GRANT", "REVOKE":
		return true
	default:
		return false
	}
}

// Script runs statements in order, stopping at the first failure, and
// presents the last statement's result as the query's.
func Script(ctx context.Context, statements []string, run func(context.Context, string) (sqldb.StatementResult, error)) (sqldb.QueryResult, error) {
	results, err := sqlconsole.Each(ctx, statements, run)
	if err != nil {
		return sqldb.QueryResult{}, err
	}
	return sqldb.Summarize(results), nil
}
