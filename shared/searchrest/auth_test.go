package searchrest

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestBasicAuth(t *testing.T) {
	if got := BasicAuth("user", "pass"); got != (Auth{Header: "Authorization", Value: "Basic dXNlcjpwYXNz"}) {
		t.Fatalf("BasicAuth = %+v", got)
	}
}

func TestBearerAuth(t *testing.T) {
	if got := BearerAuth("tok"); got != (Auth{Header: "Authorization", Value: "Bearer tok"}) {
		t.Fatalf("BearerAuth = %+v", got)
	}
}

func TestStoredBearerAuthRequiresAToken(t *testing.T) {
	if _, err := StoredBearerAuth(plugin.ConnectConfig{}, "token", "a token is required"); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("missing token err = %v", err)
	}
}
