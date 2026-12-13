package cql

import (
	"context"
	"fmt"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ActionResult is the body of a successful schema or row action.
type ActionResult struct {
	OK bool `json:"ok"`
}

var done = ActionResult{OK: true}

// Executor is the plugin session the shared routes run CQL on.
type Executor interface {
	Querier
	// Writable fails when the connection is read-only.
	Writable() error
	Exec(ctx context.Context, stmt string, args ...any) error
	CancelQueries() bool
}

// dialect builds parameterized single-row CQL (quoted identifiers, ? binds) for
// the editable data grid, reusing the driver-neutral SQL DML builder.
var dialect = sqldb.Dialect{QuoteIdent: sqldb.QuoteIdent, Placeholder: sqldb.QuestionPlaceholder}

// Routes are the schema and row-editing handlers every CQL plugin serves.
type Routes struct {
	Session func(*plugin.RequestContext) (Executor, error)
	// GridColumns are cells the data grid adds to rows; mutations drop them.
	GridColumns []string
}

func (h Routes) writable(rc *plugin.RequestContext) (Executor, error) {
	s, err := h.Session(rc)
	if err != nil {
		return nil, err
	}
	if err := s.Writable(); err != nil {
		return nil, err
	}
	return s, nil
}

// Exec runs one DDL statement on a writable session.
func (h Routes) Exec(rc *plugin.RequestContext, stmt string) (any, error) {
	s, err := h.writable(rc)
	if err != nil {
		return nil, err
	}
	if err := s.Exec(rc.Ctx, stmt); err != nil {
		return nil, err
	}
	return done, nil
}

// CancelQueries cancels the session's running console requests.
func (h Routes) CancelQueries(rc *plugin.RequestContext) (any, error) {
	s, err := h.Session(rc)
	if err != nil {
		return nil, err
	}
	return ActionResult{OK: s.CancelQueries()}, nil
}

func (h Routes) DropKeyspace(rc *plugin.RequestContext) (any, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return nil, err
	}
	if IsSystemKeyspace(keyspace) {
		return nil, fmt.Errorf("%w: system keyspaces cannot be dropped", plugin.ErrForbidden)
	}
	return h.Exec(rc, "DROP KEYSPACE "+sqldb.QuoteIdent(keyspace))
}

func (h Routes) DropType(rc *plugin.RequestContext) (any, error) {
	return h.dropScoped(rc, "TYPE", "name")
}

func (h Routes) DropView(rc *plugin.RequestContext) (any, error) {
	return h.dropScoped(rc, "MATERIALIZED VIEW", "view")
}

func (h Routes) dropScoped(rc *plugin.RequestContext, kind, nameParam string) (any, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return nil, err
	}
	name, err := sqldb.SafeIdentifier(rc.Param(nameParam))
	if err != nil {
		return nil, err
	}
	return h.Exec(rc, "DROP "+kind+" "+sqldb.Qualified(keyspace, name))
}

func (h Routes) DropTable(rc *plugin.RequestContext) (any, error) {
	return h.onTable(rc, "DROP TABLE ")
}

func (h Routes) TruncateTable(rc *plugin.RequestContext) (any, error) {
	return h.onTable(rc, "TRUNCATE ")
}

func (h Routes) onTable(rc *plugin.RequestContext, verb string) (any, error) {
	keyspace, table, err := TableIdent(rc)
	if err != nil {
		return nil, err
	}
	return h.Exec(rc, verb+sqldb.Qualified(keyspace, table))
}

func (h Routes) AddColumn(rc *plugin.RequestContext) (any, error) {
	var req struct {
		Name string `json:"name" validate:"required"`
		Type string `json:"type" validate:"required"`
	}
	return h.alterTable(rc, func(rc *plugin.RequestContext) (string, error) {
		if err := rc.Bind(&req); err != nil {
			return "", err
		}
		column, err := sqldb.SafeIdentifier(req.Name)
		if err != nil {
			return "", err
		}
		if !SafeType(req.Type) {
			return "", fmt.Errorf("%w: unsafe column type", plugin.ErrInvalidInput)
		}
		return " ADD " + sqldb.QuoteIdent(column) + " " + strings.TrimSpace(req.Type), nil
	})
}

func (h Routes) DropColumn(rc *plugin.RequestContext) (any, error) {
	return h.alterTable(rc, func(rc *plugin.RequestContext) (string, error) {
		column, err := sqldb.SafeIdentifier(rc.Param("name"))
		if err != nil {
			return "", err
		}
		return " DROP " + sqldb.QuoteIdent(column), nil
	})
}

func (h Routes) alterTable(rc *plugin.RequestContext, clause func(*plugin.RequestContext) (string, error)) (any, error) {
	s, err := h.writable(rc)
	if err != nil {
		return nil, err
	}
	keyspace, table, err := TableIdent(rc)
	if err != nil {
		return nil, err
	}
	change, err := clause(rc)
	if err != nil {
		return nil, err
	}
	if err := s.Exec(rc.Ctx, "ALTER TABLE "+sqldb.Qualified(keyspace, table)+change); err != nil {
		return nil, err
	}
	return done, nil
}

func (h Routes) InsertRow(rc *plugin.RequestContext) (any, error) {
	return h.mutate(rc, false, func(table string, m sqldb.RowMutation) (string, []any, error) {
		return dialect.Insert(table, m.Values)
	})
}

func (h Routes) UpdateRow(rc *plugin.RequestContext) (any, error) {
	return h.mutate(rc, true, func(table string, m sqldb.RowMutation) (string, []any, error) {
		return dialect.Update(table, m.Key, m.Values)
	})
}

func (h Routes) DeleteRow(rc *plugin.RequestContext) (any, error) {
	return h.mutate(rc, true, func(table string, m sqldb.RowMutation) (string, []any, error) {
		return dialect.Delete(table, m.Key)
	})
}

// mutate runs one row mutation. A keyed mutation must name exactly the
// table's primary key, so it can only ever target one partition row.
func (h Routes) mutate(rc *plugin.RequestContext, keyed bool, build func(table string, m sqldb.RowMutation) (string, []any, error)) (any, error) {
	s, err := h.writable(rc)
	if err != nil {
		return nil, err
	}
	keyspace, table, err := TableIdent(rc)
	if err != nil {
		return nil, err
	}
	var m sqldb.RowMutation
	if err := rc.Bind(&m); err != nil {
		return nil, err
	}
	for _, col := range h.GridColumns {
		delete(m.Values, col)
		delete(m.Key, col)
	}
	if keyed {
		pk, err := PrimaryKey(rc.Ctx, s, keyspace, table)
		if err != nil {
			return nil, err
		}
		if err := sqldb.ValidateRowKey(pk, m.Key); err != nil {
			return nil, err
		}
	}
	stmt, args, err := build(sqldb.Qualified(keyspace, table), m)
	if err != nil {
		return nil, err
	}
	if err := s.Exec(rc.Ctx, stmt, args...); err != nil {
		return nil, err
	}
	return done, nil
}

// Statement is a bound request body that builds one DDL statement.
type Statement interface {
	Statement(rc *plugin.RequestContext, q Querier) (string, error)
}

// Create binds a body of type R on a writable session and runs the statement
// it builds.
func Create[R any, P interface {
	*R
	Statement
}](h Routes) func(*plugin.RequestContext) (any, error) {
	return func(rc *plugin.RequestContext) (any, error) {
		s, err := h.writable(rc)
		if err != nil {
			return nil, err
		}
		var req R
		if err := rc.Bind(&req); err != nil {
			return nil, err
		}
		stmt, err := P(&req).Statement(rc, s)
		if err != nil {
			return nil, err
		}
		if err := s.Exec(rc.Ctx, stmt); err != nil {
			return nil, err
		}
		return done, nil
	}
}

// KeyspaceRequest is the create-keyspace body.
type KeyspaceRequest struct {
	Name                  string `json:"name" validate:"required"`
	ReplicationClass      string `json:"replication_class" validate:"required"`
	ReplicationFactor     int    `json:"replication_factor"`
	DatacenterReplication any    `json:"datacenter_replication"`
	DurableWrites         bool   `json:"durable_writes"`
	IfNotExists           bool   `json:"if_not_exists"`
}

func (r *KeyspaceRequest) Statement(*plugin.RequestContext, Querier) (string, error) {
	keyspace, err := sqldb.SafeIdentifier(r.Name)
	if err != nil {
		return "", err
	}
	replication, err := ReplicationMap(r.ReplicationClass, r.ReplicationFactor, r.DatacenterReplication)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%s WITH replication = %s AND durable_writes = %t", createPrefix("KEYSPACE", r.IfNotExists), sqldb.QuoteIdent(keyspace), replication, r.DurableWrites), nil
}

// TableRequest is the create-table body; the keyspace is the route's.
type TableRequest struct {
	Name        string `json:"name" validate:"required"`
	Columns     any    `json:"columns" validate:"required"`
	PrimaryKey  string `json:"primary_key" validate:"required"`
	IfNotExists bool   `json:"if_not_exists"`
}

func (r *TableRequest) Statement(rc *plugin.RequestContext, _ Querier) (string, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return "", err
	}
	table, err := sqldb.SafeIdentifier(r.Name)
	if err != nil {
		return "", err
	}
	columns, err := ParseColumns(r.Columns)
	if err != nil {
		return "", err
	}
	primaryKey := strings.TrimSpace(r.PrimaryKey)
	if !SafePrimaryKey(primaryKey) {
		return "", fmt.Errorf("%w: unsafe primary key expression", plugin.ErrInvalidInput)
	}
	return createPrefix("TABLE", r.IfNotExists) + sqldb.Qualified(keyspace, table) + " (" + strings.Join(append(columns, "PRIMARY KEY ("+primaryKey+")"), ", ") + ")", nil
}

// TypeRequest is the create-type body; the keyspace is the route's.
type TypeRequest struct {
	Name        string `json:"name" validate:"required"`
	Fields      any    `json:"fields" validate:"required"`
	IfNotExists bool   `json:"if_not_exists"`
}

func (r *TypeRequest) Statement(rc *plugin.RequestContext, _ Querier) (string, error) {
	keyspace, err := sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return "", err
	}
	name, err := sqldb.SafeIdentifier(r.Name)
	if err != nil {
		return "", err
	}
	fields, err := ParseColumns(r.Fields)
	if err != nil {
		return "", err
	}
	return createPrefix("TYPE", r.IfNotExists) + sqldb.Qualified(keyspace, name) + " (" + strings.Join(fields, ", ") + ")", nil
}

// IndexRequest is the create-index body; the table is the route's.
type IndexRequest struct {
	Name   string `json:"name" validate:"required"`
	Column string `json:"column" validate:"required"`
}

func (r *IndexRequest) Statement(rc *plugin.RequestContext, _ Querier) (string, error) {
	return r.On(rc, nil)
}

// On builds the CREATE INDEX statement; target, when set, turns the validated
// column into the index target expression.
func (r *IndexRequest) On(rc *plugin.RequestContext, target func(keyspace, table, column string) (string, error)) (string, error) {
	keyspace, table, err := TableIdent(rc)
	if err != nil {
		return "", err
	}
	name, err := sqldb.SafeIdentifier(r.Name)
	if err != nil {
		return "", err
	}
	column, err := sqldb.SafeIdentifier(r.Column)
	if err != nil {
		return "", err
	}
	expr := sqldb.QuoteIdent(column)
	if target != nil {
		if expr, err = target(keyspace, table, column); err != nil {
			return "", err
		}
	}
	return "CREATE INDEX " + sqldb.QuoteIdent(name) + " ON " + sqldb.Qualified(keyspace, table) + " (" + expr + ")", nil
}

func createPrefix(kind string, ifNotExists bool) string {
	if ifNotExists {
		return "CREATE " + kind + " IF NOT EXISTS "
	}
	return "CREATE " + kind + " "
}
