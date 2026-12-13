package clickhouse

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/charlesng35/shellcn-contrib/shared/configschema"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultPort       = 9000
	defaultRowLimit   = 500
	defaultTimeout    = 30 * time.Second
	defaultMaxConns   = 4
	protocolName      = "clickhouse"
	credentialIDField = "credential_id"
	authCertField     = "auth_client_cert_id"
	clientCertField   = "client_cert_id"
	authPassword      = "password"
	authCredential    = "credential"
	authClientCert    = "client_certificate"
)

type options struct {
	Host              string
	Port              int
	Database          string
	Username          string
	Password          string
	TLSMode           string
	CACertificate     string
	ClientCertificate string
	ReadOnly          bool
	RequireConfirm    bool
	QueryTimeout      time.Duration
	RowLimit          int
	MaxConns          int
	ApplicationName   string
	RedactPatterns    []string
}

func configSchema() plugin.Schema {
	passwordAuth := plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authPassword}, {Field: credentialIDField, Op: plugin.OpEmpty}, {Field: authCertField, Op: plugin.OpEmpty}}}
	usernameAuth := plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authPassword}, {Field: "auth", Op: plugin.OpEq, Value: authClientCert}, {Field: authCertField, Op: plugin.OpNotEmpty}}}
	credentialAuth := plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authCredential}, {Field: credentialIDField, Op: plugin.OpNotEmpty}}}
	optionalClientCertificate := plugin.Condition{AllOf: []plugin.Rule{{Field: "tls_mode", Op: plugin.OpNeq, Value: "disable"}, {Field: "auth", Op: plugin.OpNeq, Value: authClientCert}}}
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "host", Label: "Host", Type: plugin.FieldText, Required: true, Placeholder: "clickhouse.example.internal"},
			{Key: "port", Label: "Port", Type: plugin.FieldNumber, Required: true, Default: defaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
			{Key: "database", Label: "Default database", Type: plugin.FieldText, Required: true, Default: "default"},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: authPassword, Options: []plugin.Option{
				{Label: "Password", Value: authPassword},
				{Label: "Stored password", Value: authCredential},
				{Label: "Client certificate", Value: authClientCert},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, Required: true, Placeholder: "default", VisibleWhen: &usernameAuth},
			{Key: credentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
				Kind: plugin.CredentialKindDBPassword, Protocols: []string{protocolName},
			}, VisibleWhen: &credentialAuth, Help: "Reusable database password. The credential identity can also supply the username."},
			{Key: authCertField, Label: "Client certificate", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
				Kind: plugin.CredentialKindTLSClientCert, Protocols: []string{protocolName},
			}, VisibleWhen: &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authClientCert}}}, Help: "Reusable client certificate and private key used for certificate authentication."},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: &passwordAuth},
		}},
		configschema.TLSGroup(
			configschema.TLSModeField(configschema.TLSMode{RequireLabel: "Require encryption"}),
			configschema.CACertificateField(configschema.CACertificate{Help: "PEM CA bundle used for verify-ca and verify-full.", VisibleWhen: configschema.TLSVerifiedAnyOf()}),
			configschema.ClientCertificateField(clientCertField, protocolName, "Optional PEM containing the client certificate and private key for mTLS when password authentication is used.", &optionalClientCertificate),
		),
		{Name: "Safety", Fields: []plugin.Field{
			configschema.ReadOnlyField("Blocks INSERT, ALTER, DELETE, DDL, TRUNCATE, OPTIMIZE, SYSTEM, KILL, GRANT, and other write or operational statements."),
			{Key: "require_destructive_confirmation", Label: "Confirm destructive statements", Type: plugin.FieldToggle, Default: true, Help: "Requires explicit confirmation before writes, DDL, mutations, OPTIMIZE, SYSTEM, KILL, and privileged statements execute."},
			{Key: "query_timeout", Label: "Query timeout", Type: plugin.FieldDuration, Default: defaultTimeout.String()},
			{Key: "row_limit", Label: "Row limit", Type: plugin.FieldNumber, Default: defaultRowLimit, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
			{Key: "max_connections", Label: "Pool size", Type: plugin.FieldNumber, Default: defaultMaxConns, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 20}}},
			{Key: "redact_columns", Label: "Redacted columns", Type: plugin.FieldTextarea, Help: "Comma or newline separated regular expressions for result columns that must be masked."},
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
	database := strings.TrimSpace(cfg.String("database"))
	if database == "" {
		return options{}, fmt.Errorf("%w: database is required", plugin.ErrInvalidInput)
	}
	tlsMode := configval.String(cfg.String("tls_mode"), "disable")
	auth := dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), cfg.String("password"))
	clientCertificate := dbcred.ResolvedClientCertificate(cfg, clientCertField)
	certAuthMode := cfg.String("auth") == authClientCert || dbcred.ResolvedClientCertificate(cfg, authCertField) != ""
	if certAuthMode {
		certAuth := dbcred.ApplyClientCertificateCredential(cfg, authCertField, cfg.String("username"), tlsMode, "")
		auth.Username = certAuth.Username
		auth.Password = ""
		tlsMode = certAuth.TLSMode
		clientCertificate = certAuth.ClientCertificate
	}
	if certAuthMode && clientCertificate == "" {
		return options{}, fmt.Errorf("%w: client certificate is required", plugin.ErrInvalidInput)
	}
	if auth.Username == "" {
		return options{}, fmt.Errorf("%w: username is required", plugin.ErrInvalidInput)
	}
	rowLimit, ok := cfg.Int("row_limit")
	if !ok || rowLimit <= 0 {
		rowLimit = defaultRowLimit
	}
	if rowLimit > plugin.MaxPageLimit {
		rowLimit = plugin.MaxPageLimit
	}
	maxConns, ok := cfg.Int("max_connections")
	if !ok || maxConns <= 0 {
		maxConns = defaultMaxConns
	}
	if maxConns > 20 {
		maxConns = 20
	}
	return options{
		Host:              host,
		Port:              port,
		Database:          database,
		Username:          auth.Username,
		Password:          auth.Password,
		TLSMode:           tlsMode,
		CACertificate:     cfg.String("ca_certificate"),
		ClientCertificate: clientCertificate,
		ReadOnly:          configval.Bool(cfg.Config["read_only"], true),
		RequireConfirm:    configval.Bool(cfg.Config["require_destructive_confirmation"], true),
		QueryTimeout:      configval.Duration(cfg.Config["query_timeout"], defaultTimeout),
		RowLimit:          rowLimit,
		MaxConns:          maxConns,
		ApplicationName:   plugin.DefaultClientName + "-clickhouse",
		RedactPatterns:    sqldb.ParsePatterns(cfg.String("redact_columns"), sqldb.DefaultRedactColumnPatterns()),
	}, nil
}

func driverOptions(opts options, netTransport plugin.NetTransport) (*clickhousedriver.Options, error) {
	tlsConfig, err := tlsconf.Config(tlsconf.Options{
		Mode:              opts.TLSMode,
		Host:              opts.Host,
		CACertificate:     opts.CACertificate,
		ClientCertificate: opts.ClientCertificate,
	})
	if err != nil {
		return nil, err
	}
	return &clickhousedriver.Options{
		Addr: []string{net.JoinHostPort(opts.Host, fmt.Sprint(opts.Port))},
		Auth: clickhousedriver.Auth{
			Database: opts.Database,
			Username: opts.Username,
			Password: opts.Password,
		},
		TLS: tlsConfig,
		DialContext: func(ctx context.Context, addr string) (net.Conn, error) {
			return netTransport.DialContext(ctx, "tcp", addr)
		},
		DialTimeout:     opts.QueryTimeout,
		ReadTimeout:     opts.QueryTimeout,
		MaxOpenConns:    opts.MaxConns,
		MaxIdleConns:    opts.MaxConns,
		ConnMaxLifetime: 30 * time.Minute,
		Settings: clickhousedriver.Settings{
			"max_execution_time": int(opts.QueryTimeout.Seconds()),
		},
		ClientInfo: clickhousedriver.ClientInfo{Products: []struct {
			Name    string
			Version string
		}{{Name: opts.ApplicationName, Version: "0.1.0"}}},
	}, nil
}
