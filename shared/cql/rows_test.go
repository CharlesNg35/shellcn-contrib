package cql

import (
	"context"
	"errors"
	"net"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type row = plugin.TableRow

type fakeIter struct {
	rows []map[string]any
	err  error
}

func (it *fakeIter) MapScan(m map[string]any) bool {
	if len(it.rows) == 0 {
		return false
	}
	for k, v := range it.rows[0] {
		m[k] = v
	}
	it.rows = it.rows[1:]
	return true
}

func (it *fakeIter) Close() error { return it.err }

type uuidLike [2]byte

func (u uuidLike) MarshalJSON() ([]byte, error) {
	return []byte(`"u-` + string('a'+rune(u[0])) + `"`), nil
}

func TestJSONValue(t *testing.T) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	for _, tc := range []struct {
		in, want any
	}{
		{nil, nil},
		{ts, ts.Format(time.RFC3339Nano)},
		{net.ParseIP("10.0.0.1"), "10.0.0.1"},
		{int64(1) << 60, int64(1) << 60},
		{uuidLike{1}, "u-b"},
		{map[string]int{"a": 1}, map[string]any{"a": float64(1)}},
	} {
		got := JSONValue("col", tc.in)
		if m, ok := tc.want.(map[string]any); ok {
			if gm, _ := got.(map[string]any); gm["a"] != m["a"] {
				t.Errorf("JSONValue(%#v) = %#v", tc.in, got)
			}
			continue
		}
		if got != tc.want {
			t.Errorf("JSONValue(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
}

func TestScanRowsRedactsAndLimits(t *testing.T) {
	iter := &fakeIter{rows: []map[string]any{
		{"id": 1, "password": "x", "_token": "t"},
		{"id": 2, "password": "y", "_token": "t"},
		{"id": 3, "password": "z", "_token": "t"},
	}}
	rows, err := ScanRows(iter, 2, []string{"password", "_token"}, "_token")
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(rows) != 2 || rows[0]["password"] != sqldb.RedactedValue || rows[0]["_token"] != "t" {
		t.Fatalf("rows = %#v", rows)
	}
	boom := errors.New("boom")
	if _, err := ScanRows(&fakeIter{err: boom}, 5, nil); !errors.Is(err, boom) {
		t.Fatalf("close error must surface: %v", err)
	}
}

func TestPageRowsSortsNumericallyAndHonoursTheCap(t *testing.T) {
	rows := []row{{"name": "b", "size": int64(20)}, {"name": "a", "size": int64(100)}, {"name": "c", "size": int64(3)}}
	page, err := PageRows(paramRC(nil, url.Values{"sort": {"-size"}, "limit": {"2"}}), slices.Clone(rows), 10)
	if err != nil {
		t.Fatalf("page rows: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0]["size"] != int64(100) || page.NextCursor != "2" || page.Total == nil || *page.Total != 3 {
		t.Fatalf("unexpected page: %#v", page)
	}
	exact, _ := PageRows(paramRC(nil, nil), slices.Clone(rows), 3)
	if exact.Total == nil || *exact.Total != 3 {
		t.Fatal("a scan that stopped exactly on the cap read everything and keeps its count")
	}
	cut, _ := PageRows(paramRC(nil, nil), slices.Clone(rows), 2)
	if cut.Total != nil || len(cut.Items) != 2 {
		t.Fatalf("a scan past the cap must drop its total: %#v", cut)
	}
}

type fakeDB struct {
	rows  map[string][]row
	execs []string
	args  [][]any
	ro    bool
}

func (f *fakeDB) Rows(_ context.Context, stmt string, _ ...any) ([]row, error) {
	for prefix, rows := range f.rows {
		if strings.Contains(stmt, prefix) {
			return rows, nil
		}
	}
	return nil, nil
}

func (f *fakeDB) Writable() error {
	if f.ro {
		return plugin.ErrForbidden
	}
	return nil
}

func (f *fakeDB) CancelQueries() bool { return false }

func (f *fakeDB) Exec(_ context.Context, stmt string, args ...any) error {
	f.execs = append(f.execs, stmt)
	f.args = append(f.args, args)
	return nil
}

var keyColumns = []row{
	{"column_name": "name", "kind": "regular", "position": -1},
	{"column_name": "created", "kind": "clustering", "position": 0},
	{"column_name": "bucket", "kind": "partition_key", "position": 1},
	{"column_name": "tenant", "kind": "partition_key", "position": float64(0)},
}

func TestKeyColumnsAndPrimaryKey(t *testing.T) {
	if got := KeyColumns(keyColumns, "partition_key"); !slices.Equal(got, []string{"tenant", "bucket"}) {
		t.Fatalf("partition key = %v", got)
	}
	db := &fakeDB{rows: map[string][]row{"system_schema.columns": keyColumns}}
	pk, err := PrimaryKey(context.Background(), db, "shop", "orders")
	if err != nil || !slices.Equal(pk, []string{"tenant", "bucket", "created"}) {
		t.Fatalf("primary key = %v, %v", pk, err)
	}
}

func TestCountByKeyspace(t *testing.T) {
	db := &fakeDB{rows: map[string][]row{"system_schema.tables": {{"keyspace_name": "a"}, {"keyspace_name": "a"}, {"keyspace_name": "b"}}}}
	counts, err := CountByKeyspace(context.Background(), db, "system_schema.tables")
	if err != nil || counts["a"] != 2 || counts["b"] != 1 {
		t.Fatalf("counts = %v, %v", counts, err)
	}
}

func listing(rows ...row) func(*plugin.RequestContext) (any, error) {
	return func(*plugin.RequestContext) (any, error) { return plugin.Page[row]{Items: rows, NextCursor: "n"}, nil }
}

func TestTrees(t *testing.T) {
	icon := plugin.Icon{Type: plugin.IconLucide, Value: "braces"}
	res, err := Tree(paramRC(nil, nil), "type", "name", icon, listing(
		row{"name": "address", "keyspace": "shop", "ref": plugin.ResourceIdentity{Kind: "type", UID: "shop.address"}},
		row{"name": "orphan"},
	))
	if err != nil {
		t.Fatalf("tree: %v", err)
	}
	page := res.(plugin.Page[plugin.TreeNode])
	if len(page.Items) != 1 || page.Items[0].Label != "shop.address" || page.Items[0].Key != "type:shop.address" || page.NextCursor != "n" {
		t.Fatalf("tree page = %#v", page)
	}
	if _, err := Tree(paramRC(nil, nil), "type", "name", icon, func(*plugin.RequestContext) (any, error) { return 1, nil }); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("a non-page source must fail: %v", err)
	}
	res, err = RelationsTree(paramRC(nil, nil), icon, icon,
		listing(row{"name": "orders", "ref": plugin.ResourceIdentity{Kind: "table", UID: "shop.orders"}}),
		listing(row{"name": "by_day", "ref": plugin.ResourceIdentity{Kind: "view", UID: "shop.by_day"}}))
	if err != nil {
		t.Fatalf("relations: %v", err)
	}
	relations := res.(plugin.Page[plugin.TreeNode])
	if len(relations.Items) != 2 || relations.Items[1].Key != "view:shop.by_day" || *relations.Total != 2 {
		t.Fatalf("relations = %#v", relations)
	}
	_, keyspaces, err := KeyspaceTree(paramRC(nil, nil), icon, "x.relations.tree", listing(row{"name": "shop"}))
	if err != nil || len(keyspaces.Items) != 1 || keyspaces.Items[0].Key != "ks:shop" || keyspaces.Items[0].ChildrenSource.Params["keyspace"] != "shop" {
		t.Fatalf("keyspaces = %#v, %v", keyspaces, err)
	}
}

func TestScopedOverview(t *testing.T) {
	load := func(*plugin.RequestContext) ([]row, error) {
		return []row{{"keyspace": "shop", "name": "address"}}, nil
	}
	got, err := ScopedOverview(paramRC(map[string]string{"keyspace": "shop", "name": "address"}, nil), "keyspace", "name", "name", load)
	if err != nil || got.(row)["name"] != "address" {
		t.Fatalf("overview = %v, %v", got, err)
	}
	if _, err := ScopedOverview(paramRC(map[string]string{"keyspace": "shop", "name": "other"}, nil), "keyspace", "name", "name", load); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("missing = %v", err)
	}
}

func TestStatementResultKeepsTheDriverColumnOrder(t *testing.T) {
	rows := []row{{"b": 1, "a": 2}}
	res := StatementResult("select b, a from t", []string{"b", "a"}, rows, time.Now())
	if !slices.Equal(res.Columns, []string{"b", "a"}) || res.Rows[0][0] != 1 || res.RowCount != 1 || res.CommandTag != "SELECT" {
		t.Fatalf("result = %#v", res)
	}
	if res := StatementResult("select", nil, rows, time.Now()); !slices.Equal(res.Columns, []string{"a", "b"}) {
		t.Fatalf("columns without driver metadata = %v", res.Columns)
	}
	if res := StatementResult("select", nil, nil, time.Now()); res.Columns == nil {
		t.Fatal("an empty result still carries a column list")
	}
	if res := ExecResult("truncate t", time.Now()); res.CommandTag != "TRUNCATE" || res.RowCount != 0 {
		t.Fatalf("exec result = %#v", res)
	}
}
