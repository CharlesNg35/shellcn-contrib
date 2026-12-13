package cockroachdb

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconfig"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultPort  = 26257
	protocolName = "cockroachdb"
)

var limits = sqlconfig.Limits{Timeout: 30 * time.Second, RowLimit: 500, MaxConns: 4}

var auth = sqlconfig.CertAuth{
	Protocol:            protocolName,
	UsernamePlaceholder: "root",
	CertUsername:        true,
	CredentialHelp:      "Reusable database password. The credential identity can also supply the username.",
	CertHelp:            "Reusable client certificate and private key used for certificate authentication.",
}

type options = sqlconfig.Server

func configSchema() plugin.Schema {
	return auth.Schema(
		sqlconfig.ServerGroup("cockroach.example.internal", defaultPort,
			plugin.Field{Key: "database", Label: "Database", Type: plugin.FieldText, Required: true, Default: "defaultdb"}),
		"Optional PEM containing the client certificate and private key for mTLS when password authentication is used.",
		sqlconfig.Safety{
			ReadOnlyHelp: "Blocks INSERT, UPSERT, UPDATE, DELETE, IMPORT, BACKUP, RESTORE, DDL, TRUNCATE, and other write statements.",
			ConfirmHelp:  "Requires explicit confirmation before write, DDL, job-control, backup/restore, grant, and revoke statements execute.",
			Limits:       limits,
		},
	)
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	return auth.ParseServer(cfg, defaultPort, limits)
}

func poolConfig(opts options, netTransport plugin.NetTransport) (*pgxpool.Config, error) {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(opts.Username, opts.Password),
		Host:   net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port)),
		Path:   "/" + opts.Database,
	}
	q := u.Query()
	q.Set("application_name", opts.ApplicationName)
	q.Set("sslmode", opts.TLSMode)
	u.RawQuery = q.Encode()
	pc, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid CockroachDB connection config: %v", plugin.ErrInvalidInput, err)
	}
	pc.ConnConfig.DialFunc = netTransport.DialContext
	tlsConfig, err := tlsconf.Config(tlsconf.Options{
		Mode:              opts.TLSMode,
		Host:              opts.Host,
		CACertificate:     opts.CACertificate,
		ClientCertificate: opts.ClientCertificate,
	})
	if err != nil {
		return nil, err
	}
	pc.ConnConfig.TLSConfig = tlsConfig
	pc.MaxConns = int32(opts.MaxConns)
	pc.MinConns = 0
	pc.HealthCheckPeriod = 30 * time.Second
	pc.MaxConnIdleTime = 5 * time.Minute
	return pc, nil
}
