// Package configschema builds the connection-form fields many plugins share:
// the TLS group, the read-only toggle, request timeout, and page limit.
package configschema

import (
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	TLSModeKey       = "tls_mode"
	CACertificateKey = "ca_certificate"
	ReadOnlyKey      = "read_only"
	TimeoutKey       = "timeout"
	PageLimitKey     = "page_limit"
	pemPlaceholder   = "-----BEGIN CERTIFICATE-----"
)

// TLSMode customizes the tls_mode select. Blank values take the defaults:
// "disable", "Disable", and "Require".
type TLSMode struct {
	Default      string
	DisableLabel string
	RequireLabel string
	Help         string
}

func TLSModeField(m TLSMode) plugin.Field {
	return plugin.Field{
		Key: TLSModeKey, Label: "TLS mode", Type: plugin.FieldSelect, Required: true,
		Default: or(m.Default, tlsconf.ModeDisable), Help: m.Help,
		Options: []plugin.Option{
			{Label: or(m.DisableLabel, "Disable"), Value: tlsconf.ModeDisable},
			{Label: or(m.RequireLabel, "Require"), Value: tlsconf.ModeRequire},
			{Label: "Verify CA", Value: tlsconf.ModeVerifyCA},
			{Label: "Verify full", Value: tlsconf.ModeVerifyFull},
		},
	}
}

// TLSVerified shows a field only for the verifying TLS modes.
func TLSVerified() *plugin.Condition {
	return &plugin.Condition{AllOf: []plugin.Rule{{Field: TLSModeKey, Op: plugin.OpIn, Value: []any{tlsconf.ModeVerifyCA, tlsconf.ModeVerifyFull}}}}
}

// TLSVerifiedAnyOf is TLSVerified spelled as one equality rule per mode.
func TLSVerifiedAnyOf() *plugin.Condition {
	return &plugin.Condition{AnyOf: []plugin.Rule{
		{Field: TLSModeKey, Op: plugin.OpEq, Value: tlsconf.ModeVerifyCA},
		{Field: TLSModeKey, Op: plugin.OpEq, Value: tlsconf.ModeVerifyFull},
	}}
}

// TLSEnabled shows a field for every mode but disable.
func TLSEnabled() *plugin.Condition {
	return &plugin.Condition{AllOf: []plugin.Rule{{Field: TLSModeKey, Op: plugin.OpNeq, Value: tlsconf.ModeDisable}}}
}

// CACertificate customizes the ca_certificate field. A nil VisibleWhen means
// TLSVerified.
type CACertificate struct {
	Help        string
	Placeholder bool
	VisibleWhen *plugin.Condition
}

func CACertificateField(c CACertificate) plugin.Field {
	f := plugin.Field{
		Key: CACertificateKey, Label: "CA certificate", Type: plugin.FieldTextarea, Secret: true,
		Help: c.Help, VisibleWhen: c.VisibleWhen,
	}
	if f.VisibleWhen == nil {
		f.VisibleWhen = TLSVerified()
	}
	if c.Placeholder {
		f.Placeholder = pemPlaceholder
	}
	return f
}

// ClientCertificateField is a stored TLS client certificate for protocol.
func ClientCertificateField(key, protocol, help string, visibleWhen *plugin.Condition) plugin.Field {
	return plugin.Field{
		Key: key, Label: "Client certificate", Type: plugin.FieldCredentialRef,
		Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindTLSClientCert, Protocols: []string{protocol}},
		Help:       help, VisibleWhen: visibleWhen,
	}
}

// TLSGroup is the "TLS" group holding fields; with none it holds the default
// mode select and CA certificate.
func TLSGroup(fields ...plugin.Field) plugin.Group {
	if len(fields) == 0 {
		fields = []plugin.Field{TLSModeField(TLSMode{}), CACertificateField(CACertificate{})}
	}
	return plugin.Group{Name: "TLS", Fields: fields}
}

// ReadOnlyField is the read-only toggle, on by default; help says what it blocks.
func ReadOnlyField(help string) plugin.Field {
	return plugin.Field{Key: ReadOnlyKey, Label: "Read-only mode", Type: plugin.FieldToggle, Default: true, Help: help}
}

func TimeoutField(def string) plugin.Field {
	return plugin.Field{Key: TimeoutKey, Label: "Request timeout", Type: plugin.FieldDuration, Default: def}
}

// PageLimitField bounds a page between 1 and plugin.MaxPageLimit rows.
func PageLimitField(def int) plugin.Field {
	return plugin.Field{
		Key: PageLimitKey, Label: "Page limit", Type: plugin.FieldNumber, Default: def,
		Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}},
	}
}

func or(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
