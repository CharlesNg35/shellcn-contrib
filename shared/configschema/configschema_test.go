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
