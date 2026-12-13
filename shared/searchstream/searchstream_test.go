package searchstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	var audited []map[string]string
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil).
		WithAuditHook(func(_ context.Context, _ plugin.AuditResult, params map[string]string, _ error) {
			audited = append(audited, params)
		})
	s := &stream{Reader: strings.NewReader(`{"query":"{\"q\":1}"}{"query":"not json"}{"query":"{\"fail\":true}"}{"query":"{\"boom\":true}"}`)}
	err := ServeJSON(rc, s, func(_ context.Context, body map[string]any) (sqldb.QueryResult, error) {
		switch {
		case body["fail"] == true:
			return sqldb.QueryResult{}, fmt.Errorf("%w: index is closed", plugin.ErrUnavailable)
		case body["boom"] == true:
			return sqldb.QueryResult{}, errors.New("dial tcp 10.0.0.7:9200: connection refused")
		}
		return Result(time.Now(), "{}", []string{"id"}, [][]any{{1}}, 1), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got := frames(t, s)
	if len(got) != 4 || got[0]["commandTag"] != "SEARCH" || got[1]["error"] != "Query must be a JSON object." || got[2]["error"] != "index is closed" {
		t.Fatalf("frames = %+v", got)
	}
	internal, _ := got[3]["error"].(string)
	if !strings.HasPrefix(internal, "Internal Server Error (ref ") || strings.Contains(internal, "10.0.0.7") {
		t.Fatalf("internal error leaked: %q", internal)
	}
	if len(audited) != 4 || audited[3]["ref"] == "" || !strings.Contains(internal, audited[3]["ref"]) {
		t.Fatalf("audited = %v", audited)
	}
}
