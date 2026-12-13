package searchstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type stream struct {
	io.Reader
	out bytes.Buffer
}

func (s *stream) Write(p []byte) (int, error) { return s.out.Write(p) }
func (s *stream) Close() error                { return nil }
func (s *stream) Context() context.Context    { return context.Background() }

func frames(t *testing.T, s *stream) []map[string]any {
	t.Helper()
	var out []map[string]any
	dec := json.NewDecoder(&s.out)
	for {
		var m map[string]any
		if err := dec.Decode(&m); errors.Is(err, io.EOF) {
			return out
		} else if err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
}

func TestServeJSON(t *testing.T) {
	var audited []string
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil).
		WithAuditHook(func(_ context.Context, _ plugin.AuditResult, params map[string]string, _ error) {
			audited = append(audited, params["query"])
		})
	s := &stream{Reader: strings.NewReader(`{"query":"{\"q\":1}"}{"query":"not json"}{"query":"{\"fail\":true}"}`)}
	err := ServeJSON(rc, s, func(_ context.Context, body map[string]any) (sqldb.QueryResult, error) {
		if body["fail"] == true {
			return sqldb.QueryResult{}, plugin.ErrUnavailable
		}
		return Result(time.Now(), "{}", []string{"id"}, [][]any{{1}}, 1), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got := frames(t, s)
	if len(got) != 3 || got[0]["commandTag"] != "SEARCH" || got[1]["error"] != "Query must be a JSON object." || got[2]["error"] == nil {
		t.Fatalf("frames = %+v", got)
	}
	if len(audited) != 2 {
		t.Fatalf("audited = %v; a rejected frame must not be audited", audited)
	}
}
