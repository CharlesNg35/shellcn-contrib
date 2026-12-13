package sqlaction

import (
	"context"
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestBindMutation(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, []byte(`{"key":{"id":1},"values":{"n":"x"}}`))
	open := func(*plugin.RequestContext) (string, error) { return "session", nil }
	table := func(*plugin.RequestContext) (string, string, error) { return "public", "t", nil }
	m, err := BindMutation(rc, open, table)
	if err != nil {
		t.Fatal(err)
	}
	if m.Session != "session" || m.Scope != "public" || m.Table != "t" || m.Key["id"] != float64(1) || m.Values["n"] != "x" {
		t.Fatalf("unexpected mutation: %#v", m)
	}
	denied := errors.New("read-only")
	if _, err := BindMutation(rc, func(*plugin.RequestContext) (string, error) { return "", denied }, table); !errors.Is(err, denied) {
		t.Fatalf("session error must win: %v", err)
	}
}
