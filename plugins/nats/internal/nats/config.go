package nats

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	natsclient "github.com/nats-io/nats.go"

	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugin/fields"
)

const (
	protocolName         = "nats"
	basicCredentialField = "basic_credential_id"
	tokenCredentialField = "token_credential_id"
	defaultTimeout       = 5 * time.Second
	defaultMessageLimit  = 100
)

type options struct {
	URLs          []string
	Name          string
	Username      string
	Password      string
	Token         string
	TLSConfig     *tls.Config
	Timeout       time.Duration
	MessageLimit  int
	ReadOnly      bool
	ConfirmWrites bool
}

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "urls", Label: "Servers", Type: plugin.FieldTextarea, Required: true, Default: "nats://localhost:4222", Placeholder: "nats://nats-1:4222, nats://nats-2:4222", Help: "One or more nats:// URLs, comma-separated for a cluster."},
			{Key: "name", Label: "Client name", Type: plugin.FieldText, Default: plugin.DefaultClientName},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: fields.Auth, Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: "none", Options: []plugin.Option{
				{Label: "None", Value: "none"},
				{Label: "Username and password", Value: "password"},
				{Label: "Token", Value: "token"},
				{Label: "Stored username and password", Value: "stored_password"},
				{Label: "Stored token", Value: "stored_token"},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, VisibleWhen: fields.Equals(fields.Auth, "password")},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: fields.Equals(fields.Auth, "password")},
			{Key: "token", Label: "Token", Type: plugin.FieldPassword, Secret: true, VisibleWhen: fields.Equals(fields.Auth, "token")},
			{Key: basicCredentialField, Label: "Stored username and password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindBasicAuth, Protocols: []string{protocolName}}, VisibleWhen: fields.Equals(fields.Auth, "stored_password")},
			{Key: tokenCredentialField, Label: "Stored token", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{Kind: plugin.CredentialKindBearerToken, Protocols: []string{protocolName}}, VisibleWhen: fields.Equals(fields.Auth, "stored_token")},
		}},
		fields.TLSGroup("", ""),
		{Name: "Safety", Fields: []plugin.Field{
			fields.ReadOnlyToggle("Blocks publish, stream create, purge, and delete operations."),
			{Key: "confirm_writes", Label: "Confirm write operations", Type: plugin.FieldToggle, Default: true},
			fields.Timeout("timeout", "Request timeout", 5*time.Second),
			{Key: "message_limit", Label: "Message limit", Type: plugin.FieldNumber, Default: defaultMessageLimit, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
		}},
	}}
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	urls := cfg.List("urls")
	if len(urls) == 0 {
		return options{}, fmt.Errorf("%w: at least one NATS server is required", plugin.ErrInvalidInput)
	}
	opts := options{
		URLs:          urls,
		Name:          cfg.StringOr("name", plugin.DefaultClientName),
		Timeout:       cfg.Duration("timeout", defaultTimeout),
		MessageLimit:  cfg.IntIn("message_limit", defaultMessageLimit, 1, plugin.MaxPageLimit),
		ReadOnly:      cfg.BoolOr("read_only", true),
		ConfirmWrites: cfg.BoolOr("confirm_writes", true),
	}
	switch auth := cfg.StringOr("auth", "none"); auth {
	case "none":
	case "password":
		opts.Username, opts.Password = cfg.String("username"), cfg.String("password")
	case "token":
		opts.Token = cfg.String("token")
	case "stored_password":
		opts.Username = dbcred.ResolvedIdentity(cfg, basicCredentialField)
		opts.Password = dbcred.ResolvedSecret(cfg, basicCredentialField)
	case "stored_token":
		opts.Token = dbcred.ResolvedSecret(cfg, tokenCredentialField)
	default:
		return options{}, fmt.Errorf("%w: unsupported authentication mode %q", plugin.ErrInvalidInput, auth)
	}
	tlsConfig, err := fields.TLSSettings(cfg, serverHost(urls[0]), "").Config()
	if err != nil {
		return options{}, err
	}
	if tlsConfig != nil {
		// The client verifies each server it dials under that server's own name.
		tlsConfig.ServerName = ""
	}
	opts.TLSConfig = tlsConfig
	return opts, nil
}

func serverHost(raw string) string {
	if !strings.Contains(raw, "://") {
		raw = "nats://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

type pluginDialer struct {
	timeout time.Duration
	net     plugin.NetTransport
}

func (d pluginDialer) Dial(network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d.timeout)
	defer cancel()
	return d.net.DialContext(ctx, network, address)
}

func connectOptions(cfg plugin.ConnectConfig, opts options) []natsclient.Option {
	out := []natsclient.Option{
		natsclient.Name(opts.Name),
		natsclient.Timeout(opts.Timeout),
		natsclient.NoReconnect(),
		natsclient.SetCustomDialer(pluginDialer{timeout: opts.Timeout, net: cfg.Net}),
	}
	if opts.Username != "" || opts.Password != "" {
		out = append(out, natsclient.UserInfo(opts.Username, opts.Password))
	}
	if opts.Token != "" {
		out = append(out, natsclient.Token(opts.Token))
	}
	if opts.TLSConfig != nil {
		out = append(out, natsclient.Secure(opts.TLSConfig))
	}
	return out
}
