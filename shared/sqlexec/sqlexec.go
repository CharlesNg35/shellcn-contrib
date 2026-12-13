// Package sqlexec runs statements through database/sql (or any driver cursor)
// and shapes the results for the grid and the query editor.
package sqlexec

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Querier is satisfied by *sql.DB, *sql.Conn and *sql.Tx.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Runner is satisfied by *sql.DB, *sql.Conn and *sql.Tx.
type Runner interface {
	Querier
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Cursor is a forward-only result set; pgx.Rows satisfies it directly.
type Cursor interface {
	Next() bool
	Values() ([]any, error)
	Err() error
}

type sqlCursor struct {
	rows    *sql.Rows
	columns int
}

func (c sqlCursor) Next() bool { return c.rows.Next() }
func (c sqlCursor) Err() error { return c.rows.Err() }

func (c sqlCursor) Values() ([]any, error) {
	values := make([]any, c.columns)
	ptrs := make([]any, c.columns)
	for i := range values {
		ptrs[i] = &values[i]
	}
	if err := c.rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	return values, nil
}

// Rows adapts rows to a Cursor and returns its column names.
func Rows(rows *sql.Rows) (Cursor, []string, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	return sqlCursor{rows: rows, columns: len(columns)}, columns, nil
}

// Collect reads at most limit display-ready rows and reports whether the
// cursor had more.
func Collect(c Cursor, columns []string, limit int) ([][]any, bool, error) {
	var out [][]any
	for c.Next() {
		if len(out) >= limit {
			return out, true, nil
		}
		values, err := c.Values()
		if err != nil {
			return nil, false, err
		}
		out = append(out, sqldb.DisplayValues(columns, values))
	}
	return out, false, c.Err()
}

// CollectRows is Collect keyed by column name.
func CollectRows(c Cursor, columns []string, limit int) ([]plugin.TableRow, bool, error) {
	values, truncated, err := Collect(c, columns, limit)
	if err != nil {
		return nil, false, err
	}
	out := make([]plugin.TableRow, 0, len(values))
	for _, v := range values {
		r := plugin.TableRow{}
		for i, name := range columns {
			if i < len(v) {
				r[name] = v[i]
			}
		}
		out = append(out, r)
	}
	return out, truncated, nil
}

// Query runs statement under timeout and returns at most limit rows, reporting
// whether the result set had more. Errors are the driver's own.
func Query(ctx context.Context, q Querier, timeout time.Duration, limit int, statement string, args ...any) ([]plugin.TableRow, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rows, err := q.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = rows.Close() }()
	cursor, columns, err := Rows(rows)
	if err != nil {
		return nil, false, err
	}
	return CollectRows(cursor, columns, limit)
}

// Statement is one query editor statement.
type Statement struct {
	SQL            string
	Args           []any
	ReturnsRows    bool
	RowLimit       int
	RedactPatterns []string
	// ColumnName rewrites result column names; nil keeps them.
	ColumnName func(string) string
	// OmitZeroCount leaves the affected-row count off the command tag when no
	// row changed.
	OmitZeroCount bool
}

// Run executes st and returns its editor result. Errors are the driver's own.
func Run(ctx context.Context, r Runner, st Statement) (sqldb.StatementResult, error) {
	start := time.Now()
	out := sqldb.StatementResult{Statement: st.SQL, CommandTag: sqldb.FirstKeyword(st.SQL)}
	if !st.ReturnsRows {
		res, err := r.ExecContext(ctx, st.SQL, st.Args...)
		if err != nil {
			return sqldb.StatementResult{}, err
		}
		affected, _ := res.RowsAffected()
		out.RowCount = affected
		if affected > 0 || (affected == 0 && !st.OmitZeroCount) {
			out.CommandTag += " " + strconv.FormatInt(affected, 10)
		}
		out.ElapsedMS = time.Since(start).Milliseconds()
		return out, nil
	}
	rows, err := r.QueryContext(ctx, st.SQL, st.Args...)
	if err != nil {
		return sqldb.StatementResult{}, err
	}
	defer func() { _ = rows.Close() }()
	cursor, columns, err := Rows(rows)
	if err != nil {
		return sqldb.StatementResult{}, err
	}
	if st.ColumnName != nil {
		for i := range columns {
			columns[i] = st.ColumnName(columns[i])
		}
	}
	values, _, err := Collect(cursor, columns, st.RowLimit)
	if err != nil {
		return sqldb.StatementResult{}, err
	}
	if err := rows.Close(); err != nil {
		return sqldb.StatementResult{}, err
	}
	out.Columns = columns
	out.RowCount = int64(len(values))
	out.Rows = sqldb.RedactRows(columns, values, st.RedactPatterns)
	out.ElapsedMS = time.Since(start).Milliseconds()
	return out, nil
}

// Unavailable maps a driver error: no rows (sql.ErrNoRows or any of noRows)
// becomes plugin.ErrNotFound and anything else plugin.ErrUnavailable.
func Unavailable(err error, noRows ...error) error {
	if err == nil {
		return nil
	}
	for _, target := range append(noRows, sql.ErrNoRows) {
		if errors.Is(err, target) {
			return plugin.ErrNotFound
		}
	}
	return fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
}
