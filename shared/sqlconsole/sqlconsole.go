// Package sqlconsole runs a query editor's websocket stream: it applies the
// connection's read-only and confirmation policy, tracks in-flight queries so
// they can be cancelled, and audits every request.
package sqlconsole

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Policy decides which statements a connection may run without review.
type Policy struct {
	ReadOnly       bool
	RequireConfirm bool
	IsReadOnly     func(statement string) bool
	IsDestructive  func(statement string) bool
}

// Statements splits query and checks every statement against the policy.
func (p Policy) Statements(query string, confirmed bool) ([]string, error) {
	statements := sqldb.SplitStatements(query)
	if len(statements) == 0 {
		return nil, fmt.Errorf("%w: query is empty", plugin.ErrInvalidInput)
	}
	if p.ReadOnly {
		for _, st := range statements {
			if !p.IsReadOnly(st) {
				return nil, plugin.ErrReadOnly
			}
		}
	}
	if p.RequireConfirm && !confirmed && p.RequiresReview(statements) {
		return nil, plugin.ErrNeedsConfirmation
	}
	return statements, nil
}

// RequiresReview reports whether any statement is destructive.
func (p Policy) RequiresReview(statements []string) bool {
	for _, st := range statements {
		if p.IsDestructive(st) {
			return true
		}
	}
	return false
}

// Each runs statements in order and stops at the first failure.
func Each[S any](ctx context.Context, statements []string, run func(context.Context, string) (S, error)) ([]S, error) {
	out := make([]S, 0, len(statements))
	for _, st := range statements {
		res, err := run(ctx, st)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}

// Summary is the part of a query result the audit trail records.
type Summary interface {
	AuditSummary() (rowCount, elapsedMS int64, commandTag string)
}

// Stream serves one query editor connection.
type Stream[R Summary] struct {
	Policy         Policy
	ConfirmMessage string
	Execute        func(ctx context.Context, req sqldb.QueryRequest) (R, error)
	// OwnError reports whether an untyped error is the database's own answer,
	// shown as is; other untyped errors reach the client only as a ref.
	OwnError func(error) bool
	Denied   []func(error) bool
}

// Serve answers query requests until the client leaves, auditing each one. A
// frame that is not JSON is reported once and ends the stream; a well-formed
// frame of the wrong shape is answered and skipped.
func (st Stream[R]) Serve(rc *plugin.RequestContext, client plugin.ClientStream) error {
	return plugin.QueryStream[sqldb.QueryRequest]{
		Policy: plugin.QueryPolicy{ConfirmMessage: st.ConfirmMessage},
		Run: func(ctx context.Context, req sqldb.QueryRequest) (any, error) {
			result, err := st.Execute(ctx, req)
			if err != nil {
				return nil, err
			}
			return result, nil
		},
		OwnError: st.OwnError,
		AuditParams: func(req sqldb.QueryRequest, result any, _ error) map[string]string {
			statements := sqldb.SplitStatements(req.Query)
			audit := sqldb.QueryAudit{
				Query:          req.Query,
				Statements:     statements,
				Confirmed:      req.Confirm,
				ReadOnlyMode:   st.Policy.ReadOnly,
				RequiresReview: st.Policy.RequiresReview(statements),
			}
			if summary, ok := result.(R); ok {
				audit.RowCount, audit.ElapsedMS, audit.CommandTag = summary.AuditSummary()
			}
			return sqldb.AuditParams(audit)
		},
		Denied: st.Denied,
	}.Serve(rc, client)
}

// Running tracks in-flight queries so the editor can cancel them. V carries
// whatever the plugin wants back when a query is cancelled.
type Running[V any] struct {
	mu      sync.Mutex
	next    uint64
	entries map[uint64]running[V]
}

type running[V any] struct {
	cancel context.CancelFunc
	value  V
}

// Begin derives the query's context, bounded by timeout, and tracks it until
// the returned release runs.
func (r *Running[V]) Begin(parent context.Context, timeout time.Duration) (context.Context, func()) {
	var zero V
	return r.BeginWith(parent, timeout, zero)
}

// BeginWith is Begin carrying value for CancelAll to return.
func (r *Running[V]) BeginWith(parent context.Context, timeout time.Duration, value V) (context.Context, func()) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	r.mu.Lock()
	if r.entries == nil {
		r.entries = map[uint64]running[V]{}
	}
	r.next++
	id := r.next
	r.entries[id] = running[V]{cancel: cancel, value: value}
	r.mu.Unlock()
	return ctx, func() {
		cancel()
		r.mu.Lock()
		delete(r.entries, id)
		r.mu.Unlock()
	}
}

// CancelAll cancels every tracked query and returns their values.
func (r *Running[V]) CancelAll() []V {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]V, 0, len(r.entries))
	for id, q := range r.entries {
		q.cancel()
		out = append(out, q.value)
		delete(r.entries, id)
	}
	return out
}
