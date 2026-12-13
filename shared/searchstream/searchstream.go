// Package searchstream serves the search query-editor stream: the client
// sends sqldb.QueryRequest frames and receives a sqldb.QueryResult or an
// {"error": ...} frame for each.
package searchstream

import (
	"context"
	"encoding/json"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Serve answers each request with run until the client goes away, auditing
// every request. Errors reach the client through plugin.PublicError.
func Serve(rc *plugin.RequestContext, client plugin.ClientStream, run func(context.Context, sqldb.QueryRequest) (sqldb.QueryResult, error)) error {
	return plugin.QueryStream[sqldb.QueryRequest]{
		Query: func(req sqldb.QueryRequest) (string, bool) { return req.Query, req.Confirm },
		Run: func(ctx context.Context, req sqldb.QueryRequest) (any, error) {
			return run(ctx, req)
		},
	}.Serve(rc, client)
}

// ServeJSON is Serve for requests whose query text must be a JSON object;
// run receives it decoded.
func ServeJSON(rc *plugin.RequestContext, client plugin.ClientStream, run func(context.Context, map[string]any) (sqldb.QueryResult, error)) error {
	return Serve(rc, client, func(ctx context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
		var body map[string]any
		if err := json.Unmarshal([]byte(req.Query), &body); err != nil {
			return sqldb.QueryResult{}, plugin.Explain(plugin.ErrInvalidInput, "Query must be a JSON object.")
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
