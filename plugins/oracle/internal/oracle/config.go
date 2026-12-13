package oracle

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	go_ora "github.com/sijms/go-ora/v2"

	"github.com/charlesng35/shellcn-contrib/shared/sqlconfig"
	"github.com/charlesng35/shellcn-contrib/shared/tlsconf"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultPort  = 1521
	protocolName = "oracle"
)

var (
	limits = sqlconfig.Limits{Timeout: 30 * time.Second, RowLimit: 500, MaxConns: 4}
	auth   = sqlconfig.CertAuth{
		Protocol:            protocolName,
		UsernamePlaceholder: "SYSTEM",
		CredentialHelp:      "Reusable Oracle password. The credential identity can also supply the username.",
		CertHelp:            "Reusable client certificate and private key used for TCPS external authentication.",
		Extra: []plugin.Field{{Key: "dba_privilege", Label: "DBA privilege", Type: plugin.FieldSelect, Default: "", Options: []plugin.Option{
			{Label: "None", Value: ""},
			{Label: "SYSDBA", Value: "SYSDBA"},
			{Label: "SYSOPER", Value: "SYSOPER"},
		}, Help: "Only use privileged modes for dedicated administrative connections."}},
	}
)

type optionsData struct {
	Host         string
	Port         int
	Service      string
	SID          string
	DBAPrivilege string
	sqlconfig.Credentials
	sqlconfig.Behavior
}

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		sqlconfig.ServerGroup("oracle.example.internal", defaultPort,
			plugin.Field{Key: "service", Label: "Service name", Type: plugin.FieldText, Required: true, Default: "FREEPDB1"},
			plugin.Field{Key: "sid", Label: "SID", Type: plugin.FieldText, Help: "Optional SID. When set it is used instead of service name."},
		),
		auth.Group(),
		auth.TLSGroup("Optional PEM containing the client certificate and private key for TCPS client authentication."),
		sqlconfig.Safety{
			ReadOnlyHelp: "Blocks INSERT, UPDATE, DELETE, MERGE, PL/SQL blocks, DDL, TRUNCATE, GRANT, and other write statements.",
			ConfirmHelp:  "Requires explicit confirmation before write, DDL, PL/SQL, and privileged statements execute.",
			Limits:       limits,
		}.Group(),
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (optionsData, error) {
	host, port, err := sqlconfig.Endpoint(cfg, defaultPort)
	if err != nil {
		return optionsData{}, err
	}
	serviceName := strings.TrimSpace(cfg.String("service"))
	sid := strings.TrimSpace(cfg.String("sid"))
	if serviceName == "" && sid == "" {
		serviceName = "FREEPDB1"
	}
	creds, err := auth.Parse(cfg)
	if err != nil {
		return optionsData{}, err
	}
	return optionsData{
		Host:         host,
		Port:         port,
		Service:      serviceName,
		SID:          sid,
		DBAPrivilege: strings.ToUpper(strings.TrimSpace(cfg.String("dba_privilege"))),
		Credentials:  creds,
		Behavior:     sqlconfig.ParseBehavior(cfg, limits),
	}, nil
}

func openDB(opts optionsData, netTransport plugin.NetTransport) (*sql.DB, error) {
	urlOptions := map[string]string{
		"CONNECT TIMEOUT": strconv.Itoa(int(opts.QueryTimeout.Seconds())),
		"TIMEOUT":         strconv.Itoa(int(opts.QueryTimeout.Seconds())),
		"PREFETCH_ROWS":   strconv.Itoa(opts.RowLimit),
	}
	if opts.SID != "" {
		urlOptions["SID"] = opts.SID
	}
	if opts.DBAPrivilege != "" {
		switch opts.DBAPrivilege {
		case "SYSDBA", "SYSOPER":
			urlOptions["DBA PRIVILEGE"] = opts.DBAPrivilege
		default:
			return nil, fmt.Errorf("%w: unsupported DBA privilege %q", plugin.ErrInvalidInput, opts.DBAPrivilege)
		}
	}
	if opts.CertAuth {
		urlOptions["AUTH TYPE"] = "TCPS"
	}
	tlsConfig, ssl, verify, err := oracleTLSConfig(opts)
	if err != nil {
		return nil, err
	}
	if ssl {
		urlOptions["SSL"] = "true"
	}
	if verify {
		urlOptions["SSL VERIFY"] = "true"
	}
	connector, ok := go_ora.NewConnector(go_ora.BuildUrl(opts.Host, opts.Port, opts.Service, opts.Username, opts.Password, urlOptions)).(*go_ora.OracleConnector)
	if !ok {
		return nil, fmt.Errorf("%w: Oracle connector type is unavailable", plugin.ErrUnavailable)
	}
	connector.Dialer(netDialer{net: netTransport})
	if tlsConfig != nil {
		connector.WithTLSConfig(tlsConfig)
	}
	return sql.OpenDB(connector), nil
}

type netDialer struct {
	net plugin.NetTransport
}

func (d netDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.net.DialContext(ctx, network, addr)
}

func oracleTLSConfig(opts optionsData) (*tls.Config, bool, bool, error) {
	switch opts.TLSMode {
	case "", "disable":
		if opts.ClientCertificate != "" {
			return nil, false, false, fmt.Errorf("%w: client certificate requires TLS", plugin.ErrInvalidInput)
		}
		return nil, false, false, nil
	case "require", "verify-ca", "verify-full":
	default:
		return nil, false, false, fmt.Errorf("%w: unsupported TLS mode %q", plugin.ErrInvalidInput, opts.TLSMode)
	}
	cfg, err := tlsconf.Config(tlsconf.Options{
		Mode:              opts.TLSMode,
		Host:              opts.Host,
		CACertificate:     opts.CACertificate,
		ClientCertificate: opts.ClientCertificate,
	})
	if err != nil {
		return nil, false, false, err
	}
	verify := opts.TLSMode == "verify-ca" || opts.TLSMode == "verify-full"
	return cfg, true, verify, nil
}
