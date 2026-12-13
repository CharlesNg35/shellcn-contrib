package etcd

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugin/fields"
)

const (
	protocolName      = "etcd"
	defaultPort       = 2379
	defaultTimeout    = 5 * time.Second
	defaultPageLimit  = 200
	defaultKeyPrefix  = "/"
	credentialIDField = "credential_id"
	clientCertField   = "client_cert_id"
	authNone          = "none"
	authPassword      = "password"
	authCredential    = "credential"
)

type options struct {
	Host              string
	Port              int
	Username          string
	Password          string
	TLSMode           string
	CACertificate     string
	ClientCertificate string
	ReadOnly          bool
	Timeout           time.Duration
	PageLimit         int
	KeyPrefix         string
}

func configSchema() plugin.Schema {
	passwordAuth := fields.InlineAuth(authPassword, credentialIDField)
	credentialAuth := fields.StoredAuth(authCredential, credentialIDField)
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "host", Label: "Host", Type: plugin.FieldText, Required: true, Placeholder: "etcd.example.internal"},
			{Key: "port", Label: "Port", Type: plugin.FieldNumber, Required: true, Default: defaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: fields.Auth, Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: authNone, Options: []plugin.Option{
				{Label: "None", Value: authNone},
				{Label: "Password", Value: authPassword},
				{Label: "Stored password", Value: authCredential},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, Placeholder: "root", VisibleWhen: passwordAuth},
			{Key: credentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindDBPassword, Protocols: []string{protocolName}}, Help: "Reusable etcd password. The credential identity can also supply the username.", VisibleWhen: credentialAuth},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: passwordAuth},
		}},
		fields.TLSGroup(clientCertField, protocolName),
		{Name: "Safety", Fields: []plugin.Field{
			fields.ReadOnlyToggle("Blocks writes, deletes, lease and RBAC changes, and maintenance operations."),
			fields.Timeout("timeout", "Request timeout", defaultTimeout),
			{Key: "page_limit", Label: "Key page size", Type: plugin.FieldNumber, Default: defaultPageLimit, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 10}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
			{Key: "key_prefix", Label: "Key prefix", Type: plugin.FieldText, Default: defaultKeyPrefix, Help: "Root prefix the key browser lists from."},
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
	auth := dbcred.AuthMaterial{}
	switch strings.TrimSpace(cfg.String("auth")) {
	case "", authNone:
	case authPassword, authCredential:
		auth = dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), cfg.String("password"))
	default:
		return options{}, fmt.Errorf("%w: unsupported authentication method", plugin.ErrInvalidInput)
	}
	tlsMode := cfg.StringOr("tls_mode", "disable")
	keyPrefix := cfg.String("key_prefix")
	if strings.TrimSpace(keyPrefix) == "" {
		keyPrefix = defaultKeyPrefix
	}
	return options{
		Host:              host,
		Port:              port,
		Username:          auth.Username,
		Password:          auth.Password,
		TLSMode:           tlsMode,
		CACertificate:     cfg.String("ca_certificate"),
		ClientCertificate: dbcred.ApplyClientCertificateCredential(cfg, clientCertField, "", tlsMode, "").ClientCertificate,
		ReadOnly:          cfg.BoolOr("read_only", true),
		Timeout:           cfg.Duration("timeout", defaultTimeout),
		PageLimit:         cfg.IntIn("page_limit", defaultPageLimit, 1, plugin.MaxPageLimit),
		KeyPrefix:         keyPrefix,
	}, nil
}

func clientConfig(opts options, netTransport plugin.NetTransport) (clientv3.Config, error) {
	tlsConfig, err := plugin.TLSSettings{Mode: opts.TLSMode, Host: opts.Host, CACertificate: opts.CACertificate, ClientCertificate: opts.ClientCertificate}.Config()
	if err != nil {
		return clientv3.Config{}, err
	}
	dialer := func(ctx context.Context, addr string) (net.Conn, error) {
		if i := strings.Index(addr, "://"); i >= 0 {
			addr = addr[i+3:]
		}
		return netTransport.DialContext(ctx, "tcp", addr)
	}
	return clientv3.Config{
		Endpoints:   []string{net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port))},
		Username:    opts.Username,
		Password:    opts.Password,
		DialTimeout: opts.Timeout,
		TLS:         tlsConfig,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(dialer)},
	}, nil
}
