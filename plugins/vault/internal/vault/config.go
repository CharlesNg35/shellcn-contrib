package vault

import (
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugin/fields"
)

const (
	protocolName          = "vault"
	defaultPort           = 8200
	defaultTimeout        = 15 * time.Second
	defaultAppRolePath    = "approle"
	tokenCredField        = "token_credential_id"
	approleCredField      = "approle_credential_id"
	credentialKindAppRole = plugin.CredentialKind("vault_approle")

	authToken           = "token"
	authTokenCredential = "token_credential"
	authAppRole         = "approle"
)

type options struct {
	Host          string
	Port          int
	TLSMode       string
	CACertificate string
	Namespace     string
	AuthMethod    string
	Token         string
	RoleID        string
	SecretID      string
	AppRolePath   string
	ReadOnly      bool
	Timeout       time.Duration
}

func configSchema() plugin.Schema {
	inlineToken := fields.Equals(fields.Auth, authToken)
	storedToken := fields.Equals(fields.Auth, authTokenCredential)
	approle := fields.Equals(fields.Auth, authAppRole)
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "host", Label: "Host", Type: plugin.FieldText, Required: true, Placeholder: "vault.example.internal"},
			{Key: "port", Label: "Port", Type: plugin.FieldNumber, Required: true, Default: defaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
			{Key: "namespace", Label: "Namespace", Type: plugin.FieldText, Placeholder: "admin/team", Help: "Vault Enterprise namespace this connection starts in. Leave empty for the root namespace."},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: fields.Auth, Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: authTokenCredential, Options: []plugin.Option{
				{Label: "Stored token", Value: authTokenCredential},
				{Label: "Token", Value: authToken},
				{Label: "AppRole", Value: authAppRole},
			}},
			{Key: tokenCredField, Label: "Stored token", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindAPIToken, Protocols: []string{protocolName}}, Help: "Reusable Vault token.", VisibleWhen: storedToken},
			{Key: "token", Label: "Token", Type: plugin.FieldPassword, Secret: true, Required: true, VisibleWhen: inlineToken},
			{Key: approleCredField, Label: "AppRole credential", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{Kind: credentialKindAppRole, Protocols: []string{protocolName}}, Help: "Reusable AppRole role ID and secret ID; the plugin logs in at connect time.", VisibleWhen: approle},
			{Key: "approle_path", Label: "AppRole mount", Type: plugin.FieldText, Default: defaultAppRolePath, VisibleWhen: approle, Help: "Auth mount path the AppRole method is enabled at."},
		}},
		tlsGroup(),
		{Name: "Safety", Fields: []plugin.Field{
			fields.ReadOnlyToggle("Blocks secret writes, policy changes, token creation, and every revoke or destroy operation."),
			fields.Timeout("timeout", "Request timeout", defaultTimeout),
		}},
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	host := strings.TrimSpace(cfg.String("host"))
	if host == "" {
		return options{}, fmt.Errorf("%w: host is required", plugin.ErrInvalidInput)
	}
	port, ok := cfg.Int("port")
	if !ok || port == 0 {
		port = defaultPort
	}
	if port < 1 || port > 65535 {
		return options{}, fmt.Errorf("%w: port must be between 1 and 65535", plugin.ErrInvalidInput)
	}
	tlsMode := cfg.StringOr("tls_mode", plugin.TLSVerifyFull)
	switch tlsMode {
	case plugin.TLSDisable, plugin.TLSRequire, plugin.TLSVerifyCA, plugin.TLSVerifyFull:
	default:
		return options{}, fmt.Errorf("%w: unsupported TLS mode %q", plugin.ErrInvalidInput, tlsMode)
	}

	opts := options{
		Host:          host,
		Port:          port,
		TLSMode:       tlsMode,
		CACertificate: cfg.String("ca_certificate"),
		Namespace:     normalizeNamespace(cfg.String("namespace")),
		AuthMethod:    cfg.StringOr("auth", authTokenCredential),
		AppRolePath:   strings.Trim(cfg.StringOr("approle_path", defaultAppRolePath), "/"),
		ReadOnly:      cfg.BoolOr("read_only", true),
		Timeout:       cfg.Duration("timeout", defaultTimeout),
	}
	switch opts.AuthMethod {
	case authToken:
		opts.Token = strings.TrimSpace(cfg.String("token"))
	case authTokenCredential:
		opts.Token = dbcred.ResolvedSecret(cfg, tokenCredField)
	case authAppRole:
		opts.RoleID = strings.TrimSpace(cfg.CredentialValueFor(approleCredField, "role_id"))
		opts.SecretID = strings.TrimSpace(cfg.CredentialValueFor(approleCredField, "secret_id"))
	default:
		return options{}, fmt.Errorf("%w: unsupported authentication method %q", plugin.ErrInvalidInput, opts.AuthMethod)
	}
	if err := validateAuth(opts); err != nil {
		return options{}, err
	}
	return opts, nil
}

func validateAuth(opts options) error {
	switch opts.AuthMethod {
	case authToken, authTokenCredential:
		if opts.Token == "" {
			return fmt.Errorf("%w: a Vault token is required", plugin.ErrInvalidInput)
		}
	case authAppRole:
		if opts.RoleID == "" || opts.SecretID == "" {
			return fmt.Errorf("%w: AppRole authentication needs both a role ID and a secret ID", plugin.ErrInvalidInput)
		}
		if opts.AppRolePath == "" {
			return fmt.Errorf("%w: AppRole mount path is required", plugin.ErrInvalidInput)
		}
	}
	return nil
}

func (o options) address() string {
	scheme := "https"
	if o.TLSMode == plugin.TLSDisable {
		scheme = "http"
	}
	return scheme + "://" + net.JoinHostPort(o.Host, strconv.Itoa(o.Port))
}

func clientTLSConfig(opts options) (*tls.Config, error) {
	return plugin.TLSSettings{Mode: opts.TLSMode, Host: opts.Host, CACertificate: strings.TrimSpace(opts.CACertificate)}.Config()
}

// normalizeNamespace trims the leading and trailing slashes Vault omits in the
// X-Vault-Namespace header while keeping the inner separators of a nested path.
func normalizeNamespace(raw string) string {
	return strings.Trim(strings.TrimSpace(raw), "/")
}

func tlsGroup() plugin.Group {
	group := fields.TLSGroup("", "")
	group.Fields[0].Default = plugin.TLSVerifyFull
	group.Fields[0].Help = "Disable connects over http; every other mode uses https."
	return group
}
