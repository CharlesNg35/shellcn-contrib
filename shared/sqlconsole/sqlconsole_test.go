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
	if !errors.As(err, &ConfirmationError{}) {
		t.Fatalf("unconfirmed drop: %v", err)
	}
	if AuditResult(err) != plugin.AuditDenied {
		t.Fatal("unconfirmed statements audit as denied")
	}
	got, err := policy(false, true).Statements("drop table t; select 1", true)
	if err != nil || len(got) != 2 {
		t.Fatalf("confirmed statements = %v, %v", got, err)
	}
	if AuditResult(errors.New("boom")) != plugin.AuditError || AuditResult(plugin.ErrForbidden, func(error) bool { return true }) != plugin.AuditDenied {
		t.Fatal("audit classification")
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

func TestServe(t *testing.T) {
	var mu sync.Mutex
	var audits []plugin.AuditResult
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil).WithAuditHook(func(_ context.Context, result plugin.AuditResult, _ map[string]string, _ error) {
		mu.Lock()
		audits = append(audits, result)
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
			return sqldb.QueryResult{RowCount: 1, CommandTag: "SELECT"}, nil
		},
	}
	client := plugintest.OpenStream(t, rc, stream.Serve)
	if got := client.Request(sqldb.QueryRequest{Query: "select 1"}); got["rowCount"] != float64(1) {
		t.Fatalf("result frame %v", got)
	}
	if got := client.Request(sqldb.QueryRequest{Query: "drop table t"}); got["requiresConfirmation"] != true || got["confirmMessage"] != "review it" {
		t.Fatalf("confirmation frame %v", got)
	}
	client.Send("not a request")
	if got := client.Next(); got["error"] != "Invalid query request." {
		t.Fatalf("malformed frame reply %v", got)
	}
	client.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(audits) != 2 || audits[0] != plugin.AuditAllowed || audits[1] != plugin.AuditDenied {
		t.Fatalf("audits %v", audits)
	}
}
