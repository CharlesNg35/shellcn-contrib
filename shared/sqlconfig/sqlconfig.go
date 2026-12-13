// Package sqlconfig holds the connection settings SQL database plugins share:
// endpoint, password or client-certificate authentication, and the safety
// limits that govern the query editor and data grids.
package sqlconfig

import (
	"fmt"
	"strings"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/configschema"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// MaxConnections caps any connection pool.
const MaxConnections = 20

// Authentication modes and the fields that carry their credentials.
const (
	AuthPassword      = "password"
	AuthCredential    = "credential"
	AuthClientCert    = "client_certificate"
	CredentialIDField = "credential_id"
	AuthCertField     = "auth_client_cert_id"
	ClientCertField   = "client_cert_id"
)

// Limits are a plugin's defaults for the safety settings.
type Limits struct {
	Timeout  time.Duration
	RowLimit int
	MaxConns int
}

// Behavior is the parsed safety settings.
type Behavior struct {
	ReadOnly       bool
	RequireConfirm bool
	QueryTimeout   time.Duration
	RowLimit       int
	MaxConns       int
	RedactPatterns []string
}

// Port reads the "port" setting, defaulting to fallback.
func Port(cfg plugin.ConnectConfig, fallback int) (int, error) {
	port, ok := cfg.Int("port")
	if !ok || port == 0 {
		port = fallback
	}
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("%w: port must be between 1 and 65535", plugin.ErrInvalidInput)
	}
	return port, nil
}

// Endpoint reads the required "host" and the "port" settings.
func Endpoint(cfg plugin.ConnectConfig, defaultPort int) (string, int, error) {
	host := strings.TrimSpace(cfg.String("host"))
	if host == "" {
		return "", 0, fmt.Errorf("%w: host is required", plugin.ErrInvalidInput)
	}
	port, err := Port(cfg, defaultPort)
	if err != nil {
		return "", 0, err
	}
	return host, port, nil
}

// Bounded reads a positive integer setting clamped to [low, high]; a missing or
// non-positive value yields fallback.
func Bounded(cfg plugin.ConnectConfig, key string, fallback, low, high int) int {
	value, ok := cfg.Int(key)
	if !ok || value <= 0 {
		value = fallback
	}
	return min(max(value, low), high)
}

// ParseBehavior reads the safety settings. Writes are blocked and destructive
// statements need confirmation unless the connection says otherwise.
func ParseBehavior(cfg plugin.ConnectConfig, l Limits) Behavior {
	return Behavior{
		ReadOnly:       configval.Bool(cfg.Config["read_only"], true),
		RequireConfirm: configval.Bool(cfg.Config["require_destructive_confirmation"], true),
		QueryTimeout:   configval.Duration(cfg.Config["query_timeout"], l.Timeout),
		RowLimit:       Bounded(cfg, "row_limit", l.RowLimit, 1, plugin.MaxPageLimit),
		MaxConns:       Bounded(cfg, "max_connections", l.MaxConns, 1, MaxConnections),
		RedactPatterns: sqldb.ParsePatterns(cfg.String("redact_columns"), sqldb.DefaultRedactColumnPatterns()),
	}
}

// Safety describes a plugin's "Safety" settings group.
type Safety struct {
	ReadOnlyHelp string
	ConfirmHelp  string
	TimeoutHelp  string
	Limits       Limits
	// Extra fields sit between the pool size and the redacted columns.
	Extra []plugin.Field
}

// Group returns the "Safety" settings group.
func (s Safety) Group() plugin.Group {
	fields := []plugin.Field{
		configschema.ReadOnlyField(s.ReadOnlyHelp),
		{Key: "require_destructive_confirmation", Label: "Confirm destructive statements", Type: plugin.FieldToggle, Default: true, Help: s.ConfirmHelp},
		{Key: "query_timeout", Label: "Query timeout", Type: plugin.FieldDuration, Default: s.Limits.Timeout.String(), Help: s.TimeoutHelp},
		{Key: "row_limit", Label: "Row limit", Type: plugin.FieldNumber, Default: s.Limits.RowLimit, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
		{Key: "max_connections", Label: "Pool size", Type: plugin.FieldNumber, Default: s.Limits.MaxConns, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: MaxConnections}}},
	}
	fields = append(fields, s.Extra...)
	fields = append(fields, plugin.Field{Key: "redact_columns", Label: "Redacted columns", Type: plugin.FieldTextarea, Help: "Comma or newline separated regular expressions for result columns that must be masked."})
	return plugin.Group{Name: "Safety", Fields: fields}
}

// CertAuth describes password, stored-password, or client-certificate
// authentication.
type CertAuth struct {
	Protocol            string
	UsernamePlaceholder string
	// CertUsername keeps the username for certificate authentication; without
	// it the certificate alone identifies the user.
	CertUsername   bool
	CredentialHelp string
	CertHelp       string
	// Extra fields follow the password.
	Extra []plugin.Field
}

// Group returns the "Authentication" settings group.
func (a CertAuth) Group() plugin.Group {
	passwordAuth := plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: AuthPassword}, {Field: CredentialIDField, Op: plugin.OpEmpty}, {Field: AuthCertField, Op: plugin.OpEmpty}}}
	usernameAuth := passwordAuth
	if a.CertUsername {
		usernameAuth = plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: AuthPassword}, {Field: "auth", Op: plugin.OpEq, Value: AuthClientCert}, {Field: AuthCertField, Op: plugin.OpNotEmpty}}}
	}
	credentialAuth := plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: AuthCredential}, {Field: CredentialIDField, Op: plugin.OpNotEmpty}}}
	fields := []plugin.Field{
		{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: AuthPassword, Options: []plugin.Option{
			{Label: "Password", Value: AuthPassword},
			{Label: "Stored password", Value: AuthCredential},
			{Label: "Client certificate", Value: AuthClientCert},
		}},
		{Key: "username", Label: "Username", Type: plugin.FieldText, Required: true, Placeholder: a.UsernamePlaceholder, VisibleWhen: &usernameAuth},
		{Key: CredentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
			Kind: plugin.CredentialKindDBPassword, Protocols: []string{a.Protocol},
		}, VisibleWhen: &credentialAuth, Help: a.CredentialHelp},
		{Key: AuthCertField, Label: "Client certificate", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
			Kind: plugin.CredentialKindTLSClientCert, Protocols: []string{a.Protocol},
		}, VisibleWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: AuthClientCert}}}, Help: a.CertHelp},
		{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: &passwordAuth},
	}
	return plugin.Group{Name: "Authentication", Fields: append(fields, a.Extra...)}
}

// TLSGroup returns the "TLS" settings group; the optional mTLS certificate is
// offered while TLS is on and certificate authentication is not.
func (a CertAuth) TLSGroup(clientCertHelp string) plugin.Group {
	optionalClientCertificate := plugin.Condition{AllOf: []plugin.Rule{{Field: "tls_mode", Op: plugin.OpNeq, Value: "disable"}, {Field: "auth", Op: plugin.OpNeq, Value: AuthClientCert}}}
	return configschema.TLSGroup(
		configschema.TLSModeField(configschema.TLSMode{RequireLabel: "Require encryption"}),
		configschema.CACertificateField(configschema.CACertificate{Help: "PEM CA bundle used for verify-ca and verify-full.", VisibleWhen: configschema.TLSVerifiedAnyOf()}),
		configschema.ClientCertificateField(ClientCertField, a.Protocol, clientCertHelp, &optionalClientCertificate),
	)
}

// Credentials is the parsed authentication and TLS material.
type Credentials struct {
	Username          string
	Password          string
	TLSMode           string
	CACertificate     string
	ClientCertificate string
	CertAuth          bool
}

// Parse resolves the authentication settings, inline or from stored
// credentials.
func (a CertAuth) Parse(cfg plugin.ConnectConfig) (Credentials, error) {
	tlsMode := configval.String(cfg.String("tls_mode"), "disable")
	auth := dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), cfg.String("password"))
	out := Credentials{
		Username:          auth.Username,
		Password:          auth.Password,
		TLSMode:           tlsMode,
		CACertificate:     cfg.String("ca_certificate"),
		ClientCertificate: dbcred.ResolvedClientCertificate(cfg, ClientCertField),
		CertAuth:          cfg.String("auth") == AuthClientCert || dbcred.ResolvedClientCertificate(cfg, AuthCertField) != "",
	}
	if out.CertAuth {
		username := ""
		if a.CertUsername {
			username = cfg.String("username")
		}
		cert := dbcred.ApplyClientCertificateCredential(cfg, AuthCertField, username, tlsMode, "")
		out.Username, out.Password = "", ""
		if a.CertUsername {
			out.Username = cert.Username
		}
		out.TLSMode, out.ClientCertificate = cert.TLSMode, cert.ClientCertificate
		if out.ClientCertificate == "" {
			return Credentials{}, fmt.Errorf("%w: client certificate is required", plugin.ErrInvalidInput)
		}
	}
	if out.Username == "" && (a.CertUsername || !out.CertAuth) {
		return Credentials{}, fmt.Errorf("%w: username is required", plugin.ErrInvalidInput)
	}
	return out, nil
}
