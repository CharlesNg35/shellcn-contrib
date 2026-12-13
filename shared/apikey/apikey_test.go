package apikey

import (
	"errors"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var (
	optional = Spec{Protocol: "demo", Product: "Demo", Modes: []string{None, Inline, Stored}, Header: "Authorization", Prefix: "Bearer "}
	required = Spec{Protocol: "demo", Product: "Demo", Modes: []string{Inline, Stored}, Header: "X-Key"}
)

func config(values map[string]any) plugin.ConnectConfig { return plugin.ConnectConfig{Config: values} }

func TestAuth(t *testing.T) {
	auth, err := optional.Auth(config(map[string]any{"auth": Inline, "api_key": "k"}))
	if err != nil || auth.Header != "Authorization" || auth.Value != "Bearer k" {
		t.Fatalf("inline = %+v, %v", auth, err)
	}
	auth, err = optional.Auth(config(map[string]any{}))
	if err != nil || auth.Header != "" {
		t.Fatalf("default none = %+v, %v", auth, err)
	}
	stored := plugin.ConnectConfig{Config: map[string]any{"auth": Stored}, Credentials: plugin.NewResolvedCredentials(plugin.CredentialBinding{
		Field: plugin.CredentialRefField, Credential: plugin.ResolvedCredential{Values: map[string]string{"token": "s"}},
	})}
	if key, err := required.Key(stored); err != nil || key == "" {
		t.Fatalf("stored = %q, %v", key, err)
	}
}

func TestKeyErrors(t *testing.T) {
	if _, err := required.Key(config(map[string]any{"auth": None})); !errors.Is(err, plugin.ErrInvalidInput) || !strings.Contains(err.Error(), "unsupported authentication mode") {
		t.Fatalf("unoffered mode err = %v", err)
	}
	if _, err := required.Key(config(map[string]any{})); err == nil || !strings.Contains(err.Error(), "Demo API key is required") {
		t.Fatalf("missing key err = %v", err)
	}
}

func TestGroup(t *testing.T) {
	g := optional.Group()
	if g.Name != "Authentication" || len(g.Fields) != 3 || g.Fields[0].Default != None || len(g.Fields[0].Options) != 3 {
		t.Fatalf("group = %+v", g)
	}
	if g.Fields[1].Required {
		t.Fatal("inline key must be optional when None is offered")
	}
	if !required.Group().Fields[1].Required || required.Group().Fields[0].Options[0].Label != "API key" {
		t.Fatalf("required group = %+v", required.Group())
	}
}
