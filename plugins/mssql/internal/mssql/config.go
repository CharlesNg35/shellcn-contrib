package mssql

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"time"

	mssqldriver "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"

	"github.com/charlesng35/shellcn-contrib/shared/configschema"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconfig"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultPort  = 1433
	protocolName = "mssql"
)

var limits = sqlconfig.Limits{Timeout: 30 * time.Second, RowLimit: 500, MaxConns: 4}

type optionsData struct {
	Host              string
	Port              int
	Database          string
	Username          string
	Password          string
	EncryptMode       string
	CACertificate     string
	ClientCertificate string
	sqlconfig.Behavior
}

func configSchema() plugin.Schema {
	passwordAuth := plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: sqlconfig.AuthPassword}, {Field: sqlconfig.CredentialIDField, Op: plugin.OpEmpty}}}
	credentialAuth := plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: sqlconfig.AuthCredential}, {Field: sqlconfig.CredentialIDField, Op: plugin.OpNotEmpty}}}
	tlsEnabled := plugin.Condition{AllOf: []plugin.Rule{{Field: "encrypt", Op: plugin.OpNeq, Value: "disable"}}}
	verifyTLS := plugin.Condition{AnyOf: []plugin.Rule{
		{Field: "encrypt", Op: plugin.OpEq, Value: "verify-ca"},
		{Field: "encrypt", Op: plugin.OpEq, Value: "verify-full"},
	}}
	return plugin.Schema{Groups: []plugin.Group{
		sqlconfig.ServerGroup("sqlserver.example.internal", defaultPort,
			plugin.Field{Key: "database", Label: "Default database", Type: plugin.FieldText, Required: true, Default: "master"},
		),
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: sqlconfig.AuthPassword, Options: []plugin.Option{
				{Label: "Password", Value: sqlconfig.AuthPassword},
				{Label: "Stored password", Value: sqlconfig.AuthCredential},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, Required: true, Placeholder: "sa", VisibleWhen: &passwordAuth},
			{Key: sqlconfig.CredentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
				Kind: plugin.CredentialKindDBPassword, Protocols: []string{protocolName},
			}, VisibleWhen: &credentialAuth, Help: "Reusable SQL Server password. The credential identity can also supply the username."},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: &passwordAuth},
		}},
		{Name: "TLS", Fields: []plugin.Field{
			{Key: "encrypt", Label: "Encryption", Type: plugin.FieldSelect, Required: true, Default: "require", Options: []plugin.Option{
				{Label: "Disable", Value: "disable"},
				{Label: "Require encryption", Value: "require"},
				{Label: "Verify CA", Value: "verify-ca"},
				{Label: "Verify full", Value: "verify-full"},
			}},
			{Key: "ca_certificate", Label: "CA certificate", Type: plugin.FieldTextarea, Secret: true, VisibleWhen: &verifyTLS, Help: "PEM CA bundle used for verify-ca and verify-full."},
			configschema.ClientCertificateField(sqlconfig.ClientCertField, protocolName, "Optional PEM containing the client certificate and private key for TLS client authentication.", &tlsEnabled),
		}},
		sqlconfig.Safety{
			ReadOnlyHelp: "Blocks INSERT, UPDATE, DELETE, DDL, EXEC, TRUNCATE, GRANT, and other write statements.",
			ConfirmHelp:  "Requires explicit confirmation before write, DDL, EXEC, and privileged statements execute.",
			Limits:       limits,
		}.Group(),
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (optionsData, error) {
	host, port, err := sqlconfig.Endpoint(cfg, defaultPort)
	if err != nil {
		return optionsData{}, err
	}
	auth := dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), cfg.String("password"))
	if auth.Username == "" {
		return optionsData{}, fmt.Errorf("%w: username is required", plugin.ErrInvalidInput)
	}
	return optionsData{
		Host:              host,
		Port:              port,
		Database:          configval.String(cfg.String("database"), "master"),
		Username:          auth.Username,
		Password:          auth.Password,
		EncryptMode:       configval.String(cfg.String("encrypt"), "require"),
		CACertificate:     cfg.String("ca_certificate"),
		ClientCertificate: dbcred.ResolvedClientCertificate(cfg, sqlconfig.ClientCertField),
		Behavior:          sqlconfig.ParseBehavior(cfg, limits),
	}, nil
}

func connector(opts optionsData, netTransport plugin.NetTransport) (*mssqldriver.Connector, error) {
	tlsConfig, encryption, trust, err := mssqlTLSConfig(opts)
	if err != nil {
		return nil, err
	}
	cfg := msdsn.Config{
		Host:                   opts.Host,
		Port:                   uint64(opts.Port),
		Database:               opts.Database,
		User:                   opts.Username,
		Password:               opts.Password,
		Encryption:             encryption,
		TLSConfig:              tlsConfig,
		TrustServerCertificate: trust,
		DialTimeout:            opts.QueryTimeout,
		ConnTimeout:            opts.QueryTimeout,
		AppName:                "ShellCN",
		Protocols:              []string{"tcp"},
	}
	c := mssqldriver.NewConnectorConfig(cfg)
	c.Dialer = netDialer{net: netTransport}
	return c, nil
}

type netDialer struct {
	net plugin.NetTransport
}

func (d netDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.net.DialContext(ctx, network, addr)
}

func (d netDialer) HostName() string { return "" }

func mssqlTLSConfig(opts optionsData) (*tls.Config, msdsn.Encryption, bool, error) {
	switch opts.EncryptMode {
	case "", "disable":
		if opts.ClientCertificate != "" {
			return nil, 0, false, fmt.Errorf("%w: client certificate requires encryption", plugin.ErrInvalidInput)
		}
		return nil, msdsn.EncryptionDisabled, true, nil
	case "require", "verify-ca", "verify-full":
	default:
		return nil, 0, false, fmt.Errorf("%w: unsupported encryption mode %q", plugin.ErrInvalidInput, opts.EncryptMode)
	}
	cfg, err := tlsconf.Config(tlsconf.Options{
		Mode:              opts.EncryptMode,
		Host:              opts.Host,
		CACertificate:     opts.CACertificate,
		ClientCertificate: opts.ClientCertificate,
	})
	if err != nil {
		return nil, 0, false, err
	}
	trust := opts.EncryptMode == "require"
	return cfg, msdsn.EncryptionRequired, trust, nil
}
