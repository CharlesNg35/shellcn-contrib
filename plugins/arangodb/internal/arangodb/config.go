package arangodb

import (
	"crypto/tls"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/configschema"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	protocolName     = "arangodb"
	defaultEndpoint  = "http://localhost:8529"
	defaultDatabase  = "_system"
	defaultTimeout   = 30 * time.Second
	defaultPageLimit = 100
	defaultDepth     = 2
	maxDepth         = 6

	credentialIDField = "credential_id"
	jwtCredentialID   = "jwt_credential_id"

	authNone       = "none"
	authPassword   = "password"
	authCredential = "credential"
	authJWT        = "jwt"
	authStoredJWT  = "stored_jwt"
)

type Options struct {
	Endpoint       string
	Host           string
	Database       string
	Auth           string
	Username       string
	Password       string
	Token          string
	TLSConfig      *tls.Config
	ReadOnly       bool
	RequireConfirm bool
	Timeout        time.Duration
	PageLimit      int
	Depth          int
	RedactPatterns []string
}

func configSchema() plugin.Schema {
	inlinePassword := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authPassword}}}
	storedPassword := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authCredential}}}
	inlineJWT := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authJWT}}}
	storedJWT := &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authStoredJWT}}}

	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{
				Key: "endpoint", Label: "Coordinator endpoint", Type: plugin.FieldURL, Required: true, Default: defaultEndpoint,
				Placeholder: "https://arangodb.example.internal:8529",
				Help:        "Base URL of a single server or cluster coordinator.",
			},
			{
				Key: "database", Label: "Default database", Type: plugin.FieldText, Required: true, Default: defaultDatabase,
				Validators: []plugin.Validator{{Type: plugin.ValidatorRegex, Value: databasePattern, Message: "most characters are allowed; not / : % ? # + or control characters"}},
			},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: authPassword, Options: []plugin.Option{
				{Label: "Username & password", Value: authPassword},
				{Label: "Stored database password", Value: authCredential},
				{Label: "JWT bearer token", Value: authJWT},
				{Label: "Stored JWT bearer token", Value: authStoredJWT},
				{Label: "None (auth disabled server)", Value: authNone},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, Required: true, Default: "root", VisibleWhen: inlinePassword},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: inlinePassword},
			{
				Key: credentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, VisibleWhen: storedPassword,
				Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindDBPassword, Protocols: []string{protocolName}},
				Help:       "Reusable database credential. Its username field is used when present.",
			},
			{Key: "jwt_token", Label: "JWT token", Type: plugin.FieldPassword, Secret: true, Required: true, VisibleWhen: inlineJWT},
			{
				Key: jwtCredentialID, Label: "Stored JWT token", Type: plugin.FieldCredentialRef, Required: true, VisibleWhen: storedJWT,
				Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindBearerToken, Protocols: []string{protocolName}},
			},
		}},
		configschema.TLSGroup(
			configschema.TLSModeField(configschema.TLSMode{RequireLabel: "Require (no verification)", Help: "Applies to https:// endpoints."}),
			configschema.CACertificateField(configschema.CACertificate{Placeholder: true}),
		),
		{Name: "Safety", Fields: []plugin.Field{
			configschema.ReadOnlyField("Blocks every mutating route and any AQL containing INSERT, UPDATE, REPLACE, UPSERT or REMOVE."),
			{
				Key: "require_write_confirmation", Label: "Confirm writing AQL", Type: plugin.FieldToggle, Default: true,
				Help: "Requires an explicit confirmation before data-modifying AQL executes.",
			},
			configschema.TimeoutField(defaultTimeout.String()),
			configschema.PageLimitField(defaultPageLimit),
			{
				Key: "traversal_depth", Label: "Graph expand depth", Type: plugin.FieldStepper, Default: defaultDepth, Step: 1,
				Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: maxDepth}},
				Help:       "Hops fetched when seeding or expanding the graph explorer.",
			},
			{
				Key: "redact_attributes", Label: "Redacted attributes", Type: plugin.FieldTextarea,
				Help: "Comma or newline separated regular expressions for document attributes and result columns that must be masked.",
			},
		}},
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	raw := strings.TrimSpace(cfg.String("endpoint"))
	if raw == "" {
		raw = defaultEndpoint
	}
	endpoint, err := url.Parse(connectionURL(raw))
	if err != nil || endpoint.Host == "" {
		return Options{}, fmt.Errorf("%w: endpoint must be an absolute URL such as %s", plugin.ErrInvalidInput, defaultEndpoint)
	}
	switch endpoint.Scheme {
	case "http", "https":
	default:
		return Options{}, fmt.Errorf("%w: endpoint scheme %q is not supported", plugin.ErrInvalidInput, endpoint.Scheme)
	}

	database, err := safeDatabaseName(configval.String(cfg.Config["database"], defaultDatabase))
	if err != nil {
		return Options{}, err
	}

	opts := Options{
		Endpoint:       strings.TrimRight(endpoint.String(), "/"),
		Host:           endpoint.Hostname(),
		Database:       database,
		Auth:           configval.String(cfg.Config["auth"], authPassword),
		ReadOnly:       configval.Bool(cfg.Config["read_only"], true),
		RequireConfirm: configval.Bool(cfg.Config["require_write_confirmation"], true),
		Timeout:        configval.Duration(cfg.Config["timeout"], defaultTimeout),
		PageLimit:      configval.Int(cfg.Config["page_limit"], defaultPageLimit, 1, plugin.MaxPageLimit),
		Depth:          configval.Int(cfg.Config["traversal_depth"], defaultDepth, 1, maxDepth),
		RedactPatterns: sqldb.ParsePatterns(cfg.String("redact_attributes"), sqldb.DefaultRedactColumnPatterns()),
	}

	switch opts.Auth {
	case authNone:
	case authPassword:
		opts.Username = strings.TrimSpace(cfg.String("username"))
		opts.Password = cfg.String("password")
	case authCredential:
		if kind := dbcred.ResolvedKind(cfg, credentialIDField); kind != "" && kind != plugin.CredentialKindDBPassword {
			return Options{}, fmt.Errorf("%w: stored ArangoDB credentials must be database passwords", plugin.ErrInvalidInput)
		}
		material := dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), "")
		opts.Username = material.Username
		opts.Password = material.Password
		if opts.Username == "" {
			opts.Username = cfg.CredentialValueFor(credentialIDField, "username")
		}
		if opts.Password == "" {
			opts.Password = dbcred.ResolvedSecret(cfg, credentialIDField)
		}
	case authJWT:
		opts.Token = strings.TrimSpace(cfg.String("jwt_token"))
	case authStoredJWT:
		if kind := dbcred.ResolvedKind(cfg, jwtCredentialID); kind != "" && kind != plugin.CredentialKindBearerToken {
			return Options{}, fmt.Errorf("%w: stored ArangoDB JWT credentials must be bearer tokens", plugin.ErrInvalidInput)
		}
		opts.Token = dbcred.ResolvedSecret(cfg, jwtCredentialID)
	default:
		return Options{}, fmt.Errorf("%w: unsupported authentication method %q", plugin.ErrInvalidInput, opts.Auth)
	}

	tlsMode := configval.String(cfg.Config["tls_mode"], "disable")
	if endpoint.Scheme == "http" {
		tlsMode = "disable"
	}
	opts.TLSConfig, err = tlsconf.Config(tlsconf.Options{Mode: tlsMode, Host: opts.Host, CACertificate: cfg.String("ca_certificate")})
	if err != nil {
		return Options{}, err
	}
	return opts, nil
}

// connectionURL accepts the arangod-native tcp:// and ssl:// endpoint spellings
// that appear in cluster configuration alongside plain http(s) URLs.
func connectionURL(raw string) string {
	if !strings.Contains(raw, "://") {
		return "http://" + raw
	}
	return strings.NewReplacer("tcp://", "http://", "ssl://", "https://").Replace(raw)
}
