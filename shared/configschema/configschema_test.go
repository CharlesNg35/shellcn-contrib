package configschema

import (
	"encoding/json"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestTLSGroupDefault(t *testing.T) {
	want := plugin.Group{Name: "TLS", Fields: []plugin.Field{
		{Key: "tls_mode", Label: "TLS mode", Type: plugin.FieldSelect, Required: true, Default: "disable", Options: []plugin.Option{
			{Label: "Disable", Value: "disable"},
			{Label: "Require", Value: "require"},
			{Label: "Verify CA", Value: "verify-ca"},
			{Label: "Verify full", Value: "verify-full"},
		}},
		{Key: "ca_certificate", Label: "CA certificate", Type: plugin.FieldTextarea, Secret: true, VisibleWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "tls_mode", Op: plugin.OpIn, Value: []any{"verify-ca", "verify-full"}}}}},
	}}
	if got, exp := jsonOf(t, TLSGroup()), jsonOf(t, want); got != exp {
		t.Fatalf("TLSGroup()\n got %s\nwant %s", got, exp)
	}
}

func TestTLSModeFieldCustomizations(t *testing.T) {
	f := TLSModeField(TLSMode{Default: "verify-full", DisableLabel: "Disable (http)", RequireLabel: "Require encryption", Help: "h"})
	if f.Default != "verify-full" || f.Help != "h" || f.Options[0].Label != "Disable (http)" || f.Options[1].Label != "Require encryption" {
		t.Fatalf("customized field = %+v", f)
	}
}

func TestCACertificateField(t *testing.T) {
	f := CACertificateField(CACertificate{Help: "PEM", Placeholder: true, VisibleWhen: TLSVerifiedAnyOf()})
	if f.Placeholder != pemPlaceholder || f.Help != "PEM" || len(f.VisibleWhen.AnyOf) != 2 {
		t.Fatalf("CA field = %+v", f)
	}
	if a, b := CACertificateField(CACertificate{}), CACertificateField(CACertificate{}); a.VisibleWhen == b.VisibleWhen {
		t.Fatal("every field must own its condition")
	}
}

func TestClientCertificateField(t *testing.T) {
	f := ClientCertificateField("client_cert", "proto", "mTLS", TLSEnabled())
	if f.Key != "client_cert" || f.Credential.Kind != plugin.CredentialKindTLSClientCert || f.Credential.Protocols[0] != "proto" || f.VisibleWhen.AllOf[0].Op != plugin.OpNeq {
		t.Fatalf("client certificate field = %+v", f)
	}
}

func TestSafetyFields(t *testing.T) {
	if f := ReadOnlyField("Blocks writes."); f.Key != "read_only" || f.Default != true || f.Help != "Blocks writes." {
		t.Fatalf("read-only field = %+v", f)
	}
	if f := TimeoutField("10s"); f.Key != "timeout" || f.Default != "10s" || f.Type != plugin.FieldDuration {
		t.Fatalf("timeout field = %+v", f)
	}
	if f := PageLimitField(100); f.Default != 100 || f.Validators[1].Value != plugin.MaxPageLimit {
		t.Fatalf("page limit field = %+v", f)
	}
}

func TestAuthConditions(t *testing.T) {
	want := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: "token"}}}
	if jsonOf(t, AuthIs("token")) != jsonOf(t, want) {
		t.Fatalf("AuthIs = %s", jsonOf(t, AuthIs("token")))
	}
	other := &plugin.Condition{AllOf: []plugin.Rule{{Field: "observe", Op: plugin.OpEq, Value: true}}}
	if jsonOf(t, Equals("observe", true)) != jsonOf(t, other) {
		t.Fatalf("Equals = %s", jsonOf(t, Equals("observe", true)))
	}
}

func TestInlineAndStoredAuth(t *testing.T) {
	inline := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: "password"}, {Field: "credential_id", Op: plugin.OpEmpty}}}
	if jsonOf(t, InlineAuth("password", "credential_id")) != jsonOf(t, inline) {
		t.Fatalf("InlineAuth = %s", jsonOf(t, InlineAuth("password", "credential_id")))
	}
	stored := &plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: "credential"}, {Field: "credential_id", Op: plugin.OpNotEmpty}}}
	if jsonOf(t, StoredAuth("credential", "credential_id")) != jsonOf(t, stored) {
		t.Fatalf("StoredAuth = %s", jsonOf(t, StoredAuth("credential", "credential_id")))
	}
}

func TestStoredCredentialField(t *testing.T) {
	got := StoredCredentialField("credential_id", "Stored token", plugin.CredentialKindAPIToken, "consul", "Reusable token.", AuthIs("credential"))
	want := plugin.Field{
		Key: "credential_id", Label: "Stored token", Type: plugin.FieldCredentialRef, Required: true,
		Credential:  &plugin.CredentialSelector{Kind: plugin.CredentialKindAPIToken, Protocols: []string{"consul"}},
		Help:        "Reusable token.",
		VisibleWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: "credential"}}},
	}
	if jsonOf(t, got) != jsonOf(t, want) {
		t.Fatalf("StoredCredentialField = %s", jsonOf(t, got))
	}
}

func TestAuthFields(t *testing.T) {
	sel := AuthSelect("none", []plugin.Option{{Label: "None", Value: "none"}, {Label: "Password", Value: "password"}})
	want := plugin.Field{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: "none", Options: []plugin.Option{
		{Label: "None", Value: "none"}, {Label: "Password", Value: "password"},
	}}
	if jsonOf(t, sel) != jsonOf(t, want) {
		t.Fatalf("AuthSelect = %s", jsonOf(t, sel))
	}
	when := AuthIs("password")
	user := plugin.Field{Key: "username", Label: "Username", Type: plugin.FieldText, VisibleWhen: when}
	if jsonOf(t, UsernameField(when)) != jsonOf(t, user) {
		t.Fatalf("UsernameField = %s", jsonOf(t, UsernameField(when)))
	}
	pass := plugin.Field{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: when}
	if jsonOf(t, PasswordField(when)) != jsonOf(t, pass) {
		t.Fatalf("PasswordField = %s", jsonOf(t, PasswordField(when)))
	}
}
