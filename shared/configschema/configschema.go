// Package configschema builds the connection-form fields many plugins share:
// the TLS group, auth-mode conditions, stored-credential pickers, the
// read-only toggle, request timeout, and page limit.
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
	AuthKey          = "auth"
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

// AuthSelect is the required "auth" mode select.
func AuthSelect(def string, options []plugin.Option) plugin.Field {
	return plugin.Field{Key: AuthKey, Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: def, Options: options}
}

// UsernameField is the optional inline username.
func UsernameField(visibleWhen *plugin.Condition) plugin.Field {
	return plugin.Field{Key: "username", Label: "Username", Type: plugin.FieldText, VisibleWhen: visibleWhen}
}

// PasswordField is the optional inline secret password.
func PasswordField(visibleWhen *plugin.Condition) plugin.Field {
	return plugin.Field{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: visibleWhen}
}

// Equals shows a field while the select key holds value.
func Equals(key string, value any) *plugin.Condition {
	return &plugin.Condition{AllOf: []plugin.Rule{{Field: key, Op: plugin.OpEq, Value: value}}}
}

// AuthIs shows a field while the "auth" select holds mode.
func AuthIs(mode string) *plugin.Condition {
	return Equals(AuthKey, mode)
}

// InlineAuth shows inline secret fields while the "auth" select holds mode and
// no stored credential is picked in credentialKey.
func InlineAuth(mode, credentialKey string) *plugin.Condition {
	return &plugin.Condition{AllOf: []plugin.Rule{
		{Field: AuthKey, Op: plugin.OpEq, Value: mode},
		{Field: credentialKey, Op: plugin.OpEmpty},
	}}
}

// StoredAuth shows a stored-credential picker while the "auth" select holds
// mode or a credential is already picked in credentialKey.
func StoredAuth(mode, credentialKey string) *plugin.Condition {
	return &plugin.Condition{AnyOf: []plugin.Rule{
		{Field: AuthKey, Op: plugin.OpEq, Value: mode},
		{Field: credentialKey, Op: plugin.OpNotEmpty},
	}}
}

// StoredCredentialField is a required picker for a stored credential of kind
// scoped to protocol.
func StoredCredentialField(key, label string, kind plugin.CredentialKind, protocol, help string, visibleWhen *plugin.Condition) plugin.Field {
	return plugin.Field{
		Key: key, Label: label, Type: plugin.FieldCredentialRef, Required: true,
		Credential: &plugin.CredentialSelector{Kind: kind, Protocols: []string{protocol}},
		Help:       help, VisibleWhen: visibleWhen,
	}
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
