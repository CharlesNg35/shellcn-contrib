package sqlaction

import (
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Mutation is a decoded data-grid row mutation aimed at a table.
type Mutation[S any] struct {
	Session S
	Scope   string
	Table   string
	sqldb.RowMutation
}

// BindMutation opens the (writable) session, resolves the target table and
// decodes the row mutation body, in that order.
func BindMutation[S any](rc *plugin.RequestContext, open func(*plugin.RequestContext) (S, error), table func(*plugin.RequestContext) (string, string, error)) (Mutation[S], error) {
	var out Mutation[S]
	s, err := open(rc)
	if err != nil {
		return out, err
	}
	scope, name, err := table(rc)
	if err != nil {
		return out, err
	}
	if err := rc.Bind(&out.RowMutation); err != nil {
		return out, err
	}
	out.Session, out.Scope, out.Table = s, scope, name
	return out, nil
}
