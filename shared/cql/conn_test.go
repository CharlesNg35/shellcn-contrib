package cql

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type level int

type fakeQuery struct {
	driver      *fakeDriver
	stmt        string
	args        []any
	ctx         context.Context
	consistency level
	pageSize    int
}

func (q *fakeQuery) WithContext(ctx context.Context) *fakeQuery { q.ctx = ctx; return q }
func (q *fakeQuery) Consistency(c level) *fakeQuery             { q.consistency = c; return q }
func (q *fakeQuery) PageSize(n int) *fakeQuery                  { q.pageSize = n; return q }
func (q *fakeQuery) Exec() error                                { return q.driver.err }
func (q *fakeQuery) Iter() *fakeIter {
	return &fakeIter{rows: slices.Clone(q.driver.rows), err: q.driver.err}
}

type fakeDriver struct {
	queries []*fakeQuery
	rows    []map[string]any
	err     error
	closed  bool
}

func (d *fakeDriver) Query(stmt string, values ...any) *fakeQuery {
	q := &fakeQuery{driver: d, stmt: stmt, args: values}
	d.queries = append(d.queries, q)
	return q
}

func (d *fakeDriver) Close() { d.closed = true }

type testConn = Conn[*fakeDriver, *fakeQuery, level, *fakeIter]

type testSession struct{ testConn }

func newTestConn(d *fakeDriver, opts Options[level]) *testSession {
	return &testSession{testConn{
		DB: d, Opts: opts, Ping: 1, ScanCap: 2, Unavailable: "test ping",
		MapErr: func(err error) error {
			if err == nil {
				return nil
			}
			return fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
		},
		IsReadOnly: func(st string) bool { return sqldb.FirstKeyword(st) == "SELECT" },
	}}
}

func TestConnSatisfiesThePluginContracts(*testing.T) {
	var _ plugin.Session = &testSession{}
	var _ Executor = &testSession{}
}

func TestConnHealthCheckAndClose(t *testing.T) {
	d := &fakeDriver{}
	s := newTestConn(d, Options[level]{QueryTimeout: time.Second, Consistency: 7})
	if _, err := Ready(context.Background(), s); err != nil {
		t.Fatalf("ready: %v", err)
	}
	if q := d.queries[0]; q.consistency != 1 || q.stmt != "SELECT release_version FROM system.local" {
		t.Fatalf("health check query = %+v", q)
	}
	d.err = errors.New("down")
	if _, err := Ready(context.Background(), s); !errors.Is(err, plugin.ErrUnavailable) || !d.closed {
		t.Fatalf("a failed health check must close the session: %v closed=%v", err, d.closed)
	}
	if err := s.Writable(); err != nil {
		t.Fatalf("writable: %v", err)
	}
	s.Opts.ReadOnly = true
	if err := s.Writable(); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("read-only: %v", err)
	}
	if _, err := s.OpenChannel(context.Background(), plugin.ChannelRequest{}); !errors.Is(err, plugin.ErrNotSupported) {
		t.Fatalf("channels: %v", err)
	}
}

func TestConnExecAndRows(t *testing.T) {
	d := &fakeDriver{rows: []map[string]any{{"a": 1}, {"a": 2}, {"a": 3}, {"a": 4}}}
	s := newTestConn(d, Options[level]{QueryTimeout: time.Second, Consistency: 7, PageSize: 50})
	if err := s.Exec(context.Background(), "INSERT", 1, "x"); err != nil {
		t.Fatalf("exec: %v", err)
	}
	if q := d.queries[0]; q.consistency != 7 || len(q.args) != 2 || q.ctx == nil {
		t.Fatalf("exec query = %+v", q)
	}
	rows, err := s.Rows(context.Background(), "SELECT a FROM t")
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows must read one row past the scan cap: %v %v", rows, err)
	}
	if q := d.queries[1]; q.pageSize != 50 {
		t.Fatalf("rows page size = %d", q.pageSize)
	}
	d.err = errors.New("boom")
	if err := s.Exec(context.Background(), "INSERT"); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("exec error must be mapped: %v", err)
	}
	if _, err := s.Rows(context.Background(), "SELECT"); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("rows error must be mapped: %v", err)
	}
}

func TestConnStatement(t *testing.T) {
	d := &fakeDriver{rows: []map[string]any{{"b": 1, "password": "x"}, {"b": 2, "password": "y"}}}
	s := newTestConn(d, Options[level]{QueryTimeout: time.Second, RowLimit: 1, RedactPatterns: []string{"password"}})
	columns := func(*fakeIter) []string { return []string{"password", "b"} }
	prepared := false
	prepare := func(q *fakeQuery) *fakeQuery { prepared = true; return q }
	res, err := s.Statement(context.Background(), "SELECT * FROM t", true, prepare, columns)
	if err != nil || !prepared {
		t.Fatalf("statement: %v prepared=%v", err, prepared)
	}
	if !slices.Equal(res.Columns, []string{"password", "b"}) || res.RowCount != 1 || res.Rows[0][0] != sqldb.RedactedValue {
		t.Fatalf("result = %#v", res)
	}
	if d.queries[0].pageSize != 1 {
		t.Fatalf("console reads page by the row limit: %d", d.queries[0].pageSize)
	}
	res, err = s.Statement(context.Background(), "TRUNCATE t", false, nil, columns)
	if err != nil || res.CommandTag != "TRUNCATE" || res.Columns != nil {
		t.Fatalf("exec statement = %#v, %v", res, err)
	}
}

func TestConnQueryAppliesThePolicyAndTracksTheRun(t *testing.T) {
	s := newTestConn(&fakeDriver{}, Options[level]{QueryTimeout: time.Second, ReadOnly: true})
	run := func(ctx context.Context, statements []string) (sqldb.QueryResult, error) {
		if !s.CancelQueries() || ctx.Err() == nil {
			t.Error("a running request must be cancellable")
		}
		return sqldb.QueryResult{Statement: statements[0]}, nil
	}
	if _, err := s.Query(context.Background(), sqldb.QueryRequest{Query: "insert into t (a) values (1)"}, run); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("read-only mode must block writes: %v", err)
	}
	s.Opts.ReadOnly, s.Opts.RequireConfirm = false, true
	_, err := s.Query(context.Background(), sqldb.QueryRequest{Query: "truncate t"}, run)
	if _, ok := errors.AsType[sqlconsole.ConfirmationError](err); !ok {
		t.Fatalf("destructive statements need confirmation: %v", err)
	}
	res, err := s.Query(context.Background(), sqldb.QueryRequest{Query: "truncate t", Confirm: true}, run)
	if err != nil || res.Statement != "truncate t" {
		t.Fatalf("confirmed query = %#v, %v", res, err)
	}
	if s.CancelQueries() {
		t.Fatal("a finished request must be untracked")
	}
	if st := s.Stream(nil); st.ConfirmMessage == "" || !st.Policy.RequireConfirm {
		t.Fatalf("stream = %+v", st)
	}
}
