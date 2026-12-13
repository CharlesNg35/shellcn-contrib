package restconn

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

var modes = AuthModes{Protocol: "demo", Product: "Demo", APIToken: true}

func stored(field string, values map[string]string) plugin.ConnectConfig {
	return plugin.ConnectConfig{
		Config: map[string]any{},
		Credentials: plugin.NewResolvedCredentials(plugin.CredentialBinding{
			Field: field, Credential: plugin.ResolvedCredential{Values: values},
		}),
	}
}

func TestAuthGroup(t *testing.T) {
	g := AuthGroup(modes)
	if g.Name != "Authentication" || len(g.Fields) != 7 || len(g.Fields[0].Options) != 6 {
		t.Fatalf("group = %+v", g)
	}
	if f := g.Fields[6]; f.Key != APITokenField || f.Credential.Kind != plugin.CredentialKindAPIToken || f.Credential.Protocols[0] != "demo" {
		t.Fatalf("api token field = %+v", f)
	}
	plain := AuthGroup(AuthModes{Protocol: "demo", Product: "Demo"})
	if len(plain.Fields) != 6 || len(plain.Fields[0].Options) != 5 {
		t.Fatalf("group without API token = %+v", plain)
	}
}

func TestParseAuth(t *testing.T) {
	cfg := func(values map[string]any) plugin.ConnectConfig { return plugin.ConnectConfig{Config: values} }
	cases := []struct {
		name string
		cfg  plugin.ConnectConfig
		m    AuthModes
		want searchrest.Auth
		err  string
	}{
		{"default none", cfg(map[string]any{}), modes, searchrest.Auth{}, ""},
		{"basic", cfg(map[string]any{"auth": "basic", "username": " u ", "password": "p"}), modes, searchrest.BasicAuth("u", "p"), ""},
		{"basic without user", cfg(map[string]any{"auth": "basic"}), modes, searchrest.Auth{}, "username is required"},
		{"bearer", cfg(map[string]any{"auth": "bearer", "bearer_token": "t"}), modes, searchrest.BearerAuth("t"), ""},
		{"bearer missing", cfg(map[string]any{"auth": "bearer"}), modes, searchrest.Auth{}, "bearer token is required"},
		{"unknown", cfg(map[string]any{"auth": "kerberos"}), modes, searchrest.Auth{}, `unsupported authentication mode "kerberos"`},
		{"api token disabled", cfg(map[string]any{"auth": "stored_api_token"}), AuthModes{Product: "Demo"}, searchrest.Auth{}, "unsupported authentication mode"},
	}
	for _, tc := range cases {
		got, err := ParseAuth(tc.cfg, tc.m)
		if tc.err != "" {
			if !errors.Is(err, plugin.ErrInvalidInput) || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%s: err = %v", tc.name, err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s: got %+v, %v", tc.name, got, err)
		}
	}
}

func TestParseAuthStoredCredentials(t *testing.T) {
	basic := stored(BasicCredentialField, map[string]string{"username": "u", "password": "p"})
	basic.Config["auth"] = "stored_basic"
	if got, err := ParseAuth(basic, modes); err != nil || got != searchrest.BasicAuth("u", "p") {
		t.Fatalf("stored basic = %+v, %v", got, err)
	}
	token := stored(APITokenField, map[string]string{"token": "t"})
	token.Config["auth"] = "stored_api_token"
	if got, err := ParseAuth(token, modes); err != nil || got != searchrest.BearerAuth("t") {
		t.Fatalf("stored api token = %+v, %v", got, err)
	}
	missing := plugin.ConnectConfig{Config: map[string]any{"auth": "stored_basic"}}
	if _, err := ParseAuth(missing, modes); err == nil || !strings.Contains(err.Error(), "Demo basic credentials require a username") {
		t.Fatalf("missing stored basic err = %v", err)
	}
	missing.Config["auth"] = "stored_bearer"
	if _, err := ParseAuth(missing, modes); err == nil || !strings.Contains(err.Error(), "Demo bearer credentials require a token") {
		t.Fatalf("missing stored bearer err = %v", err)
	}
}

func TestParse(t *testing.T) {
	spec := Spec{Endpoint: "http://localhost:1234/", Timeout: 5 * time.Second, PageLimit: 50}
	base, err := Parse(plugin.ConnectConfig{Config: map[string]any{}}, spec)
	if err != nil || base.Endpoint != "http://localhost:1234" || base.Timeout != 5*time.Second || base.PageLimit != 50 || base.TLSConfig != nil {
		t.Fatalf("defaults = %+v, %v", base, err)
	}
	base, err = Parse(plugin.ConnectConfig{Config: map[string]any{
		"endpoint": "https://api.example/", "timeout": "2s", "page_limit": float64(plugin.MaxPageLimit + 5), "tls_mode": "verify-full",
	}}, spec)
	if err != nil || base.Endpoint != "https://api.example" || base.Timeout != 2*time.Second || base.PageLimit != plugin.MaxPageLimit {
		t.Fatalf("configured = %+v, %v", base, err)
	}
	if base.TLSConfig == nil || base.TLSConfig.ServerName != "api.example" {
		t.Fatalf("tls = %+v", base.TLSConfig)
	}
	if _, err := Parse(plugin.ConnectConfig{Config: map[string]any{"endpoint": "localhost"}}, spec); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("relative endpoint err = %v", err)
	}
}

func TestParseUsesSpecHooks(t *testing.T) {
	authErr := errors.New("auth failed")
	spec := Spec{Endpoint: "http://h", Auth: func(plugin.ConnectConfig) (searchrest.Auth, error) { return searchrest.Auth{}, authErr }}
	if _, err := Parse(plugin.ConnectConfig{Config: map[string]any{}}, spec); !errors.Is(err, authErr) {
		t.Fatalf("auth err = %v", err)
	}
	spec = Spec{Endpoint: "https://h:9", TLSMode: plugin.TLSVerifyFull}
	base, err := Parse(plugin.ConnectConfig{Config: map[string]any{}}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if base.TLSConfig == nil || base.TLSConfig.ServerName != "h" || base.TLSConfig.InsecureSkipVerify {
		t.Fatalf("default TLS mode not applied: %+v", base.TLSConfig)
	}
	if base, _ := Parse(plugin.ConnectConfig{Config: map[string]any{"tls_mode": "disable"}}, spec); base.TLSConfig != nil {
		t.Fatalf("explicit disable ignored: %+v", base.TLSConfig)
	}
}

func TestClients(t *testing.T) {
	base := Base{Endpoint: "http://h", Timeout: time.Second}
	if c := base.HTTPClient(nil); c.Timeout != time.Second {
		t.Fatalf("http client = %+v", c)
	}
	if base.Client(nil, nil) == nil {
		t.Fatal("nil client")
	}
}
