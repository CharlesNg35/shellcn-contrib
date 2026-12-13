package cql

import (
	"context"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/readonly"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Query is a driver statement such as gocql's *Query: Q is its own type, C
// the driver's consistency type and I the iterator it opens.
type Query[Q any, C any, I RowIter] interface {
	WithContext(ctx context.Context) Q
	Consistency(c C) Q
	PageSize(n int) Q
	Exec() error
	Iter() I
}

// Driver is a driver session such as gocql's *Session.
type Driver[Q Query[Q, C, I], C any, I RowIter] interface {
	Query(stmt string, values ...any) Q
	Close()
}

// Conn is the connection state of a CQL plugin session. Embedding it makes
// the plugin's session a plugin.Session and an Executor.
type Conn[D Driver[Q, C, I], Q Query[Q, C, I], C any, I RowIter] struct {
	DB   D
	Opts Options[C]
	Runs sqlconsole.Running[struct{}]
	// Ping is the consistency of the health check query.
	Ping C
	// ScanCap bounds introspection reads; Rows reads one row past it.
	ScanCap int
	// MapErr turns a driver error into a plugin error and nil into nil.
	MapErr func(error) error
	// Unavailable prefixes health check failures, e.g. "Cassandra ping".
	Unavailable string
	// IsReadOnly reports the console statements read-only mode lets through.
	IsReadOnly func(statement string) bool
}

// Ready health-checks a freshly opened session, closing it when the check fails.
func Ready(ctx context.Context, s plugin.Session) (plugin.Session, error) {
	if err := s.HealthCheck(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (c *Conn[D, Q, C, I]) HealthCheck(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.Opts.QueryTimeout)
	defer cancel()
	if err := c.DB.Query("SELECT release_version FROM system.local").WithContext(ctx).Consistency(c.Ping).Exec(); err != nil {
		return unavailable(c.Unavailable, err)
	}
	return nil
}

func (c *Conn[D, Q, C, I]) Close() error {
	c.Runs.CancelAll()
	c.DB.Close()
	return nil
}

func (c *Conn[D, Q, C, I]) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (c *Conn[D, Q, C, I]) Writable() error {
	return readonly.Check(c.Opts.ReadOnly)
}

// Exec runs a statement under the query timeout at the session consistency.
func (c *Conn[D, Q, C, I]) Exec(ctx context.Context, stmt string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, c.Opts.QueryTimeout)
	defer cancel()
	return c.MapErr(c.query(ctx, stmt, args).Exec())
}

// Rows reads an introspection query, one row past ScanCap.
func (c *Conn[D, Q, C, I]) Rows(ctx context.Context, stmt string, args ...any) ([]plugin.TableRow, error) {
	return c.RowsWith(ctx, nil, stmt, args...)
}

// RowsWith is Rows with prepare, when set, applied to the query first.
func (c *Conn[D, Q, C, I]) RowsWith(ctx context.Context, prepare func(Q) Q, stmt string, args ...any) ([]plugin.TableRow, error) {
	ctx, cancel := context.WithTimeout(ctx, c.Opts.QueryTimeout)
	defer cancel()
	q := c.query(ctx, stmt, args).PageSize(c.Opts.PageSize)
	if prepare != nil {
		q = prepare(q)
	}
	return c.Scan(q.Iter(), c.ScanCap+1, nil)
}

// Scan reads up to limit rows from iter as grid cells.
func (c *Conn[D, Q, C, I]) Scan(iter I, limit int, redactions []string, unredacted ...string) ([]plugin.TableRow, error) {
	rows, err := ScanRows(iter, limit, redactions, unredacted...)
	return rows, c.MapErr(err)
}

// Statement runs one console statement at the session consistency: rows,
// capped at the row limit and redacted, when returnsRows, otherwise Exec.
// prepare, when set, is applied to the query and columns names the result
// columns in driver order.
func (c *Conn[D, Q, C, I]) Statement(ctx context.Context, statement string, returnsRows bool, prepare func(Q) Q, columns func(I) []string, unredacted ...string) (sqldb.StatementResult, error) {
	start := time.Now()
	q := c.query(ctx, statement, nil)
	if prepare != nil {
		q = prepare(q)
	}
	if !returnsRows {
		if err := q.Exec(); err != nil {
			return sqldb.StatementResult{}, c.MapErr(err)
		}
		return ExecResult(statement, start), nil
	}
	iter := q.PageSize(c.Opts.RowLimit).Iter()
	names := columns(iter)
	rows, err := c.Scan(iter, c.Opts.RowLimit, c.Opts.RedactPatterns, unredacted...)
	if err != nil {
		return sqldb.StatementResult{}, err
	}
	return StatementResult(statement, names, rows, start), nil
}

// Policy is the console's read-only and confirmation policy.
func (c *Conn[D, Q, C, I]) Policy() sqlconsole.Policy {
	return sqlconsole.Policy{
		ReadOnly:       c.Opts.ReadOnly,
		RequireConfirm: c.Opts.RequireConfirm,
		IsReadOnly:     c.IsReadOnly,
		IsDestructive:  IsDestructive,
	}
}

// Query runs a console request: the policy checks its statements, then run
// executes them under the query timeout, tracked so CancelQueries stops them.
func (c *Conn[D, Q, C, I]) Query(parent context.Context, req sqldb.QueryRequest, run func(ctx context.Context, statements []string) (sqldb.QueryResult, error)) (sqldb.QueryResult, error) {
	statements, err := c.Policy().Statements(req.Query, req.Confirm)
	if err != nil {
		return sqldb.QueryResult{}, err
	}
	ctx, release := c.Runs.Begin(parent, c.Opts.QueryTimeout)
	defer release()
	return run(ctx, statements)
}

// Stream serves the query editor with execute answering each request.
func (c *Conn[D, Q, C, I]) Stream(execute func(context.Context, sqldb.QueryRequest) (sqldb.QueryResult, error)) sqlconsole.Stream[sqldb.QueryResult] {
	return sqlconsole.Stream[sqldb.QueryResult]{Policy: c.Policy(), ConfirmMessage: confirmMessage, Execute: execute}
}

// CancelQueries cancels every running console request, reporting whether any was.
func (c *Conn[D, Q, C, I]) CancelQueries() bool {
	return len(c.Runs.CancelAll()) > 0
}

func (c *Conn[D, Q, C, I]) query(ctx context.Context, stmt string, args []any) Q {
	return c.DB.Query(stmt, args...).WithContext(ctx).Consistency(c.Opts.Consistency)
}
