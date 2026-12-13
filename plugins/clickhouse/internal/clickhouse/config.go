package clickhouse

import (
	"context"
	"fmt"
	"net"
	"time"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconfig"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultPort  = 9000
	protocolName = "clickhouse"
)

var limits = sqlconfig.Limits{Timeout: 30 * time.Second, RowLimit: 500, MaxConns: 4}

var auth = sqlconfig.CertAuth{
	Protocol:            protocolName,
	UsernamePlaceholder: "default",
	CertUsername:        true,
	CredentialHelp:      "Reusable database password. The credential identity can also supply the username.",
	CertHelp:            "Reusable client certificate and private key used for certificate authentication.",
}

type options = sqlconfig.Server

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "host", Label: "Host", Type: plugin.FieldText, Required: true, Placeholder: "clickhouse.example.internal"},
			{Key: "port", Label: "Port", Type: plugin.FieldNumber, Required: true, Default: defaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
			{Key: "database", Label: "Default database", Type: plugin.FieldText, Required: true, Default: "default"},
		}},
		auth.Group(),
		auth.TLSGroup("Optional PEM containing the client certificate and private key for mTLS when password authentication is used."),
		sqlconfig.Safety{
			ReadOnlyHelp: "Blocks INSERT, ALTER, DELETE, DDL, TRUNCATE, OPTIMIZE, SYSTEM, KILL, GRANT, and other write or operational statements.",
			ConfirmHelp:  "Requires explicit confirmation before writes, DDL, mutations, OPTIMIZE, SYSTEM, KILL, and privileged statements execute.",
			Limits:       limits,
		}.Group(),
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	return auth.ParseServer(cfg, defaultPort, limits)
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
