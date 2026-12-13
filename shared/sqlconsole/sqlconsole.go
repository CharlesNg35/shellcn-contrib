// Package sqlconsole runs a query editor's websocket stream: it applies the
// connection's read-only and confirmation policy, tracks in-flight queries so
// they can be cancelled, and audits every request.
package sqlconsole

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/auditresult"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ConfirmationError rejects a statement the user has not yet confirmed.
type ConfirmationError struct{}

func (ConfirmationError) Error() string { return "statement requires confirmation" }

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
				return nil, fmt.Errorf("%w: read-only mode blocks write statements", plugin.ErrForbidden)
			}
		}
	}
	if p.RequireConfirm && !confirmed && p.RequiresReview(statements) {
		return nil, ConfirmationError{}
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

// AuditResult classifies a query outcome; an unconfirmed statement and any
// extra denied match count as denied.
func AuditResult(err error, denied ...func(error) bool) plugin.AuditResult {
	return auditresult.For(err, append([]func(error) bool{auditresult.As[ConfirmationError]}, denied...)...)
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
	Denied         []func(error) bool
}

// Serve answers query requests until the client leaves. A malformed frame is
// reported once and ends the stream, because a JSON decoder cannot resume
// after a syntax error.
func (st Stream[R]) Serve(rc *plugin.RequestContext, client plugin.ClientStream) error {
	dec := json.NewDecoder(client)
	enc := json.NewEncoder(client)
	for {
		var req sqldb.QueryRequest
		if err := dec.Decode(&req); err != nil {
			if client.Context().Err() != nil || errors.Is(err, io.EOF) {
				return nil
			}
			_ = enc.Encode(map[string]any{"error": "Invalid query request."})
			return nil
		}
		statements := sqldb.SplitStatements(req.Query)
		result, err := st.Execute(client.Context(), req)
		rows, elapsed, tag := result.AuditSummary()
		rc.Audit(AuditResult(err, st.Denied...), sqldb.AuditParams(sqldb.QueryAudit{
			Query:          req.Query,
			Statements:     statements,
			Confirmed:      req.Confirm,
			ReadOnlyMode:   st.Policy.ReadOnly,
			RequiresReview: st.Policy.RequiresReview(statements),
			RowCount:       rows,
			ElapsedMS:      elapsed,
			CommandTag:     tag,
		}), err)
		var payload any = result
		if err != nil {
			failure := map[string]any{"error": err.Error()}
			if errors.As(err, &ConfirmationError{}) {
				failure["requiresConfirmation"] = true
				failure["confirmMessage"] = st.ConfirmMessage
			}
			payload = failure
		}
		if err := enc.Encode(payload); err != nil {
			return err
		}
	}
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
