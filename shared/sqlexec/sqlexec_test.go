package sqlexec

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return fakeConn{}, nil }

type fakeConn struct{}

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (fakeConn) Close() error                        { return nil }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }

func (fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if query == "fail" {
		return nil, errors.New("exec failed")
	}
	return driver.RowsAffected(3), nil
}

// QueryContext returns as many rows as the query has words.
func (fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	return &fakeRows{n: len(strings.Fields(query))}, nil
}

type fakeRows struct{ i, n int }

func (*fakeRows) Columns() []string { return []string{"ID", "password"} }
func (*fakeRows) Close() error      { return nil }

func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= r.n {
		return io.EOF
	}
	r.i++
	dest[0], dest[1] = int64(r.i), "secret"
	return nil
}

func init() { sql.Register("sqlexec-fake", fakeDriver{}) }

func openFake(t *testing.T) *sql.DB {
	db, err := sql.Open("sqlexec-fake", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestQuery(t *testing.T) {
	db := openFake(t)
	rows, truncated, err := Query(context.Background(), db, time.Minute, 2, "a b c")
	if err != nil || !truncated || len(rows) != 2 || rows[1]["ID"] != int64(2) {
		t.Fatalf("Query = %v, %v, %v", rows, truncated, err)
	}
	rows, truncated, err = Query(context.Background(), db, time.Minute, 5, "a")
	if err != nil || truncated || len(rows) != 1 {
		t.Fatalf("Query = %v, %v, %v", rows, truncated, err)
	}
}

func TestRun(t *testing.T) {
	db := openFake(t)
	res, err := Run(context.Background(), db, Statement{SQL: "select a b", ReturnsRows: true, RowLimit: 1, RedactPatterns: []string{"password"}, ColumnName: strings.ToLower})
	if err != nil || res.RowCount != 1 || res.Columns[0] != "id" || res.Rows[0][1] != "***" || res.CommandTag != "SELECT" {
		t.Fatalf("Run rows = %+v, %v", res, err)
	}
	res, err = Run(context.Background(), db, Statement{SQL: "delete from t"})
	if err != nil || res.RowCount != 3 || res.CommandTag != "DELETE 3" {
		t.Fatalf("Run exec = %+v, %v", res, err)
	}
	if _, err := Run(context.Background(), db, Statement{SQL: "fail"}); err == nil {
		t.Fatal("exec error is returned")
	}
}

func TestUnavailable(t *testing.T) {
	sentinel := errors.New("no rows here")
	if Unavailable(nil) != nil || !errors.Is(Unavailable(sql.ErrNoRows), plugin.ErrNotFound) || !errors.Is(Unavailable(sentinel, sentinel), plugin.ErrNotFound) || !errors.Is(Unavailable(errors.New("x")), plugin.ErrUnavailable) {
		t.Fatal("error mapping")
	}
}
