// Package searchstream serves the search query-editor stream: the client
// sends sqldb.QueryRequest frames and receives a sqldb.QueryResult or an
// {"error": ...} frame for each.
package searchstream

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/auditresult"
	"github.com/charlesng35/shellcn-contrib/shared/querystream"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Rejection answers a request with its message without auditing it.
type Rejection struct{ Message string }

func (r Rejection) Error() string { return r.Message }

// Serve answers each request with run until the client goes away, auditing
// every request run did not reject.
func Serve(rc *plugin.RequestContext, client plugin.ClientStream, run func(context.Context, sqldb.QueryRequest) (sqldb.QueryResult, error)) error {
	return querystream.Serve(client, func(ctx context.Context, req sqldb.QueryRequest) (any, error) {
		result, err := run(ctx, req)
		if errors.As(err, new(Rejection)) {
			return nil, err
		}
		rc.Audit(auditresult.For(err), map[string]string{"query": req.Query}, err)
		if err != nil {
			return nil, err
		}
		return result, nil
	}, nil)
}

// ServeJSON is Serve for requests whose query text must be a JSON object;
// run receives it decoded.
func ServeJSON(rc *plugin.RequestContext, client plugin.ClientStream, run func(context.Context, map[string]any) (sqldb.QueryResult, error)) error {
	return Serve(rc, client, func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
		var body map[string]any
		if err := json.Unmarshal([]byte(req.Query), &body); err != nil {
			return sqldb.QueryResult{}, Rejection{Message: "Query must be a JSON object."}
		}
		return run(ctx, body)
	})
}

// Result is the answer to a search that started at start and matched total
// documents, of which rows were returned.
func Result(start time.Time, statement string, columns []string, rows [][]any, total int64) sqldb.QueryResult {
	return sqldb.QueryResult{
		Columns:    columns,
		Rows:       rows,
		RowCount:   total,
		ElapsedMS:  time.Since(start).Milliseconds(),
		Statement:  statement,
		CommandTag: "SEARCH",
	}
}
