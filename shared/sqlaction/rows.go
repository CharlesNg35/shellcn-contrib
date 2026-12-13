package sqlaction

import (
	"context"
	"fmt"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ExecArgs runs one statement with arguments and reports the rows it changed.
type ExecArgs func(ctx context.Context, statement string, args ...any) (int64, error)

// Insert adds the mutation's values as a row of table.
func Insert(ctx context.Context, exec ExecArgs, d sqldb.Dialect, table string, m sqldb.RowMutation, message string) (any, error) {
	stmt, args, err := d.Insert(table, m.Values)
	if err != nil {
		return nil, err
	}
	if _, err := exec(ctx, stmt, args...); err != nil {
		return nil, err
	}
	return Result{OK: true, Message: message}, nil
}

// Keyed updates, or with del deletes, the one row the mutation's key names.
// The key must be exactly the table's primary key, and a statement that
// matched no row reports the row as gone.
func Keyed(ctx context.Context, exec ExecArgs, d sqldb.Dialect, table string, primaryKey []string, m sqldb.RowMutation, del bool) (any, error) {
	if err := sqldb.ValidateRowKey(primaryKey, m.Key); err != nil {
		return nil, err
	}
	var stmt string
	var args []any
	var err error
	if del {
		stmt, args, err = d.Delete(table, m.Key)
	} else {
		stmt, args, err = d.Update(table, m.Key, m.Values)
	}
	if err != nil {
		return nil, err
	}
	affected, err := exec(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, fmt.Errorf("%w: row no longer matches (it may have changed)", plugin.ErrNotFound)
	}
	return Result{OK: true}, nil
}
