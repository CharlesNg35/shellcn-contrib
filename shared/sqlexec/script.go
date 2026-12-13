package sqlexec

import (
	"context"
	"database/sql"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
)

// Script runs statements in order on r and stops at the first failure.
// statement describes how each one runs. Errors are the driver's own.
func Script(ctx context.Context, r Runner, statements []string, statement func(string) Statement) (sqldb.QueryResult, error) {
	results := make([]sqldb.StatementResult, 0, len(statements))
	for _, sqlText := range statements {
		st := statement(sqlText)
		st.SQL = sqlText
		res, err := Run(ctx, r, st)
		if err != nil {
			return sqldb.QueryResult{}, err
		}
		results = append(results, res)
	}
	return sqldb.Summarize(results), nil
}

// Pinned runs fn on a single connection of db, first running setup on it
// when set, so session state such as the current database holds for every
// statement fn runs. Errors are the driver's own.
func Pinned[T any](ctx context.Context, db *sql.DB, setup string, fn func(Runner) (T, error)) (T, error) {
	var zero T
	conn, err := db.Conn(ctx)
	if err != nil {
		return zero, err
	}
	defer func() { _ = conn.Close() }()
	if setup != "" {
		if _, err := conn.ExecContext(ctx, setup); err != nil {
			return zero, err
		}
	}
	return fn(conn)
}
