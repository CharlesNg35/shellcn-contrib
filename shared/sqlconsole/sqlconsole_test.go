package sqlconsole

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func policy(readOnly, confirm bool) Policy {
	return Policy{ReadOnly: readOnly, RequireConfirm: confirm, IsReadOnly: sqldb.IsReadOnlyStatement, IsDestructive: sqldb.IsDestructiveStatement}
}

func TestPolicyStatements(t *testing.T) {
	if _, err := policy(false, false).Statements("  ", false); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("empty query: %v", err)
	}
	if _, err := policy(true, false).Statements("select 1; delete from t", true); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("read-only write: %v", err)
	}
	_, err := policy(false, true).Statements("drop table t", false)
	if !errors.Is(err, plugin.ErrNeedsConfirmation) {
		t.Fatalf("unconfirmed drop: %v", err)
	}
	got, err := policy(false, true).Statements("drop table t; select 1", true)
	if err != nil || len(got) != 2 {
		t.Fatalf("confirmed statements = %v, %v", got, err)
	}
}

func TestEachStopsAtFirstFailure(t *testing.T) {
	var ran []string
	_, err := Each(context.Background(), []string{"a", "b", "c"}, func(_ context.Context, st string) (string, error) {
		ran = append(ran, st)
		if st == "b" {
			return "", errors.New("fail")
		}
		return st, nil
	})
	if err == nil || strings.Join(ran, "") != "ab" {
		t.Fatalf("ran %v, err %v", ran, err)
	}
}

func TestRunningCancelAll(t *testing.T) {
	var r Running[string]
	ctx, release := r.BeginWith(context.Background(), time.Minute, "q1")
	_, release2 := r.Begin(context.Background(), time.Minute)
	release2()
	values := r.CancelAll()
	if len(values) != 1 || values[0] != "q1" {
		t.Fatalf("cancelled %v", values)
	}
	if ctx.Err() == nil {
		t.Fatal("cancelled query context stays live")
	}
	release()
	if len(r.CancelAll()) != 0 {
		t.Fatal("nothing left to cancel")
	}
}

type ownError struct{ msg string }

func (e ownError) Error() string { return e.msg }

func TestServe(t *testing.T) {
	var mu sync.Mutex
	var audits []plugin.AuditResult
	var refs []string
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil).WithAuditHook(func(_ context.Context, result plugin.AuditResult, params map[string]string, _ error) {
		mu.Lock()
		audits = append(audits, result)
		refs = append(refs, params["ref"])
		mu.Unlock()
	})
	p := policy(false, true)
	stream := Stream[sqldb.QueryResult]{
		Policy:         p,
		ConfirmMessage: "review it",
		Execute: func(_ context.Context, req sqldb.QueryRequest) (sqldb.QueryResult, error) {
			if _, err := p.Statements(req.Query, req.Confirm); err != nil {
				return sqldb.QueryResult{}, err
			}
			switch req.Query {
			case "select bad":
				return sqldb.QueryResult{}, ownError{"syntax error at or near \"bad\""}
			case "select crash":
				return sqldb.QueryResult{}, errors.New("dial tcp 10.0.0.7:5432: connection reset")
			}
			return sqldb.QueryResult{RowCount: 1, CommandTag: "SELECT"}, nil
		},
		OwnError: plugin.ErrorAs[ownError],
	}
	client := plugintest.OpenStream(t, rc, stream.Serve)
	if got := client.Request(sqldb.QueryRequest{Query: "select 1"}); got["rowCount"] != float64(1) {
		t.Fatalf("result frame %v", got)
	}
	if got := client.Request(sqldb.QueryRequest{Query: "drop table t"}); got["requiresConfirmation"] != true || got["confirmMessage"] != "review it" {
		t.Fatalf("confirmation frame %v", got)
	}
	if got := client.Request(sqldb.QueryRequest{Query: "select bad"}); got["error"] != `syntax error at or near "bad"` {
		t.Fatalf("own error frame %v", got)
	}
	got := client.Request(sqldb.QueryRequest{Query: "select crash"})
	if msg, _ := got["error"].(string); !strings.HasPrefix(msg, "Internal Server Error (ref ") || strings.Contains(msg, "10.0.0.7") {
		t.Fatalf("internal error frame %v", got)
	}
	if got := client.Request(map[string]any{"query": 1, "requestId": "r1"}); got["error"] != plugin.InvalidQueryRequest || got["requestId"] != "r1" {
		t.Fatalf("wrong-typed frame reply %v", got)
	}
	if got := client.Request(sqldb.QueryRequest{Query: "select 1"}); got["rowCount"] != float64(1) {
		t.Fatalf("stream did not continue after a wrong-typed frame: %v", got)
	}
	client.Close()
	mu.Lock()
	defer mu.Unlock()
	want := []plugin.AuditResult{plugin.AuditAllowed, plugin.AuditDenied, plugin.AuditError, plugin.AuditError, plugin.AuditAllowed}
	if len(audits) != len(want) {
		t.Fatalf("audits %v", audits)
	}
	for i := range want {
		if audits[i] != want[i] {
			t.Fatalf("audits %v", audits)
		}
	}
	if refs[3] == "" || refs[2] != "" {
		t.Fatalf("refs %v: only the internal error carries one", refs)
	}
}
