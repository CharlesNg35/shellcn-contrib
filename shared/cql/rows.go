package cql

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"sort"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/sqlrows"
	"github.com/charlesng35/shellcn-contrib/shared/sqltree"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// RowIter is the driver iterator a result is scanned from.
type RowIter interface {
	MapScan(m map[string]any) bool
	Close() error
}

// ScanRows reads up to limit rows as grid cells, redacting cells whose column
// matches redactions unless the column is listed in unredacted. The iterator's
// close error is returned as is for the caller to map.
func ScanRows(iter RowIter, limit int, redactions []string, unredacted ...string) ([]plugin.TableRow, error) {
	out := []plugin.TableRow{}
	for len(out) < limit {
		m := map[string]any{}
		if !iter.MapScan(m) {
			break
		}
		r := plugin.TableRow{}
		for k, v := range m {
			r[k] = JSONValue(k, v)
		}
		redactRow(r, redactions, unredacted)
		out = append(out, r)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

// JSONValue converts a driver value into a JSON-safe cell.
func JSONValue(key string, v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return sqldb.DisplayBytes(key, x)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	case net.IP:
		return x.String()
	case bool, string, float32, float64, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64:
		// Scalars are passed through: round-tripping them via JSON would widen
		// 64-bit integers into float64 and silently lose precision.
		return x
	}
	b, err := json.Marshal(v)
	if err == nil {
		var decoded any
		if json.Unmarshal(b, &decoded) == nil {
			return decoded
		}
	}
	return fmt.Sprint(v)
}

func redactRow(r plugin.TableRow, patterns, unredacted []string) {
	for key, value := range r {
		if slices.Contains(unredacted, key) {
			continue
		}
		if value != nil && sqldb.RedactColumn(key, patterns) {
			r[key] = sqldb.RedactedValue
		}
	}
}

// PageRows pages a listing read with a look-ahead of one row past scanCap. A
// listing that read past the cap was cut short, so it carries no Total.
func PageRows(rc *plugin.RequestContext, rows []plugin.TableRow, scanCap int) (plugin.Page[plugin.TableRow], error) {
	truncated := len(rows) > scanCap
	if truncated {
		rows = rows[:scanCap]
	}
	return sqlrows.Page(rc, rows, truncated)
}

// Querier reads rows with the session's timeout and consistency.
type Querier interface {
	Rows(ctx context.Context, stmt string, args ...any) ([]plugin.TableRow, error)
}

// CountByKeyspace counts the rows of a system_schema table per keyspace.
func CountByKeyspace(ctx context.Context, q Querier, table string) (map[string]int, error) {
	rows, err := q.Rows(ctx, "SELECT keyspace_name FROM "+table)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, r := range rows {
		counts[fmt.Sprint(r["keyspace_name"])]++
	}
	return counts, nil
}

// TableColumns reads a table's column_name, kind and position rows.
func TableColumns(ctx context.Context, q Querier, keyspace, table string) ([]plugin.TableRow, error) {
	return q.Rows(ctx, `
SELECT column_name, kind, position
FROM system_schema.columns
WHERE keyspace_name = ? AND table_name = ?`, keyspace, table)
}

// PrimaryKey is the table's partition then clustering columns in key order.
func PrimaryKey(ctx context.Context, q Querier, keyspace, table string) ([]string, error) {
	rows, err := TableColumns(ctx, q, keyspace, table)
	if err != nil {
		return nil, err
	}
	return KeyColumns(rows, "partition_key", "clustering"), nil
}

// KeyColumns names the TableColumns rows of the given kinds, ordered by kind
// as listed and then by position.
func KeyColumns(rows []plugin.TableRow, kinds ...string) []string {
	keyRows := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		if slices.Contains(kinds, fmt.Sprint(r["kind"])) {
			keyRows = append(keyRows, r)
		}
	}
	sort.SliceStable(keyRows, func(i, j int) bool {
		ki := slices.Index(kinds, fmt.Sprint(keyRows[i]["kind"]))
		kj := slices.Index(kinds, fmt.Sprint(keyRows[j]["kind"]))
		if ki != kj {
			return ki < kj
		}
		pi, _ := Int(keyRows[i]["position"])
		pj, _ := Int(keyRows[j]["position"])
		return pi < pj
	})
	out := make([]string, 0, len(keyRows))
	for _, r := range keyRows {
		out = append(out, fmt.Sprint(r["column_name"]))
	}
	return out
}

// Tree lists load's page as leaves, one per row that carries a resource ref.
// Rows with a keyspace cell are labelled keyspace.name.
func Tree(rc *plugin.RequestContext, kind, labelKey string, icon plugin.Icon, load plugin.Handler) (any, error) {
	page, err := sqltree.PageOf(load(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.ScopedLeaves(page, kind, labelKey, "keyspace", icon), nil
}

// KeyspaceTree lists load's keyspaces as branches that expand into the
// relationsRoute tree.
func KeyspaceTree(rc *plugin.RequestContext, icon plugin.Icon, relationsRoute string, load plugin.Handler) (plugin.Page[plugin.TableRow], plugin.Page[plugin.TreeNode], error) {
	page, err := sqltree.PageOf(load(rc))
	if err != nil {
		return page, plugin.Page[plugin.TreeNode]{}, err
	}
	return page, sqltree.NamedBranches(page, "keyspace", "ks:", icon, relationsRoute, "keyspace"), nil
}

// RelationsTree lists a keyspace's tables then its views as leaves.
func RelationsTree(rc *plugin.RequestContext, tableIcon, viewIcon plugin.Icon, tables, views plugin.Handler) (any, error) {
	tablePage, err := sqltree.PageOf(tables(rc))
	if err != nil {
		return nil, err
	}
	viewPage, err := sqltree.PageOf(views(rc))
	if err != nil {
		return nil, err
	}
	return sqltree.Relations(tablePage, viewPage, tableIcon, viewIcon), nil
}

// ScopedOverview finds the row whose keyspace and rowNameKey cells match the
// route's namespaceParam and nameParam.
func ScopedOverview(rc *plugin.RequestContext, namespaceParam, nameParam, rowNameKey string, load func(*plugin.RequestContext) ([]plugin.TableRow, error)) (any, error) {
	namespace, err := sqldb.SafeIdentifier(rc.Param(namespaceParam))
	if err != nil {
		return nil, err
	}
	name, err := sqldb.SafeIdentifier(rc.Param(nameParam))
	if err != nil {
		return nil, err
	}
	items, err := load(rc)
	if err != nil {
		return nil, err
	}
	for _, r := range items {
		if r["keyspace"] == namespace && r[rowNameKey] == name {
			return r, nil
		}
	}
	return nil, plugin.ErrNotFound
}

// StatementResult shapes rows read for statement. columns is the driver's
// column order; without it the row keys are used, sorted.
func StatementResult(statement string, columns []string, rows []plugin.TableRow, start time.Time) sqldb.StatementResult {
	if len(columns) == 0 && len(rows) > 0 {
		for name := range rows[0] {
			columns = append(columns, name)
		}
		sort.Strings(columns)
	}
	if columns == nil {
		columns = []string{}
	}
	values := make([][]any, 0, len(rows))
	for _, r := range rows {
		rowValues := make([]any, 0, len(columns))
		for _, col := range columns {
			rowValues = append(rowValues, r[col])
		}
		values = append(values, rowValues)
	}
	return sqldb.StatementResult{
		Statement:  statement,
		Columns:    columns,
		Rows:       values,
		RowCount:   int64(len(values)),
		ElapsedMS:  time.Since(start).Milliseconds(),
		CommandTag: sqldb.FirstKeyword(statement),
	}
}

// ExecResult is the result of a statement that returns no rows.
func ExecResult(statement string, start time.Time) sqldb.StatementResult {
	return sqldb.StatementResult{Statement: statement, ElapsedMS: time.Since(start).Milliseconds(), CommandTag: sqldb.FirstKeyword(statement)}
}
