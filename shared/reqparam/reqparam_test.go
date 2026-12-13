package reqparam

import (
	"context"
	"net/url"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestValuePrefersPathParam(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil,
		map[string]string{"id": " a "}, url.Values{"p.id": {"b"}}, nil)
	if got := Value(rc, "id"); got != "a" {
		t.Fatalf("Value = %q", got)
	}
}

func TestValueFallsBackToPrefixedQuery(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil,
		map[string]string{"id": "  "}, url.Values{"p.id": {" b "}, "id": {"c"}}, nil)
	if got := Value(rc, "id"); got != "b" {
		t.Fatalf("Value = %q", got)
	}
	if got := Value(rc, "missing"); got != "" {
		t.Fatalf("missing Value = %q", got)
	}
}
