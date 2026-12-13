// Package cql holds the driver-neutral pieces shared by the CQL (Cassandra
// protocol) plugins: connection options, identifier and DDL validation, row
// shaping, the query console, and the schema and row-editing routes.
package cql

import (
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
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
	DefaultPort        = 9042
	DefaultTimeout     = 30 * time.Second
	DefaultPageSize    = 200
	DefaultRowLimit    = 500
	DefaultConsistency = "LOCAL_QUORUM"
	CredentialIDField  = "credential_id"
	ClientCertField    = "client_cert_id"

	authNone       = "none"
	authPassword   = "password"
	authCredential = "credential"
)

// Profile names one CQL product in its connection form and limits.
type Profile struct {
	Protocol     string
	Product      string
	PortLabel    string
	LocalDCHelp  string
	DefaultConns int
	MaxConns     int
}

// Options are the parsed connection settings; C is the driver's consistency type.
type Options[C any] struct {
	Hosts             []string
	Port              int
	Keyspace          string
	Username          string
	Password          string
	Consistency       C
	LocalDC           string
	TLSMode           string
	CACertificate     string
	ClientCertificate string
	ReadOnly          bool
	RequireConfirm    bool
	QueryTimeout      time.Duration
	PageSize          int
	RowLimit          int
	NumConns          int
	RedactPatterns    []string
}

// Schema is the connection form: cluster, authentication and TLS, then groups,
// then safety with safety appended before the redaction field.
func Schema(p Profile, groups []plugin.Group, safety ...plugin.Field) plugin.Schema {
	passwordAuth := plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authPassword}, {Field: CredentialIDField, Op: plugin.OpEmpty}}}
	credentialAuth := plugin.Condition{AnyOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: authCredential}, {Field: CredentialIDField, Op: plugin.OpNotEmpty}}}
	out := []plugin.Group{
		{Name: "Cluster", Fields: []plugin.Field{
			{Key: "hosts", Label: "Contact points", Type: plugin.FieldTextarea, Required: true, Placeholder: "10.0.0.10\n10.0.0.11", Help: "Comma or newline separated " + p.Product + " contact points."},
			{Key: "port", Label: p.PortLabel, Type: plugin.FieldNumber, Required: true, Default: DefaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
			{Key: "keyspace", Label: "Default keyspace", Type: plugin.FieldText, Placeholder: "app"},
			{Key: "local_dc", Label: "Local datacenter", Type: plugin.FieldText, Help: p.LocalDCHelp},
			{Key: "consistency", Label: "Consistency", Type: plugin.FieldSelect, Required: true, Default: DefaultConsistency, Options: []plugin.Option{
				{Label: "LOCAL_QUORUM", Value: "LOCAL_QUORUM"},
				{Label: "LOCAL_ONE", Value: "LOCAL_ONE"},
				{Label: "ONE", Value: "ONE"},
				{Label: "QUORUM", Value: "QUORUM"},
				{Label: "EACH_QUORUM", Value: "EACH_QUORUM"},
				{Label: "ALL", Value: "ALL"},
			}},
		}},
		{Name: "Authentication", Fields: []plugin.Field{
			{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: authNone, Options: []plugin.Option{
				{Label: "None", Value: authNone},
				{Label: "Password", Value: authPassword},
				{Label: "Stored password", Value: authCredential},
			}},
			{Key: "username", Label: "Username", Type: plugin.FieldText, VisibleWhen: &passwordAuth},
			{Key: CredentialIDField, Label: "Stored password", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
				Kind: plugin.CredentialKindDBPassword, Protocols: []string{p.Protocol},
			}, VisibleWhen: &credentialAuth, Help: "Reusable " + p.Product + " password. The credential identity can also supply the username."},
			{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: &passwordAuth},
		}},
		configschema.TLSGroup(
			configschema.TLSModeField(configschema.TLSMode{RequireLabel: "Require encryption"}),
			configschema.CACertificateField(configschema.CACertificate{Help: "PEM CA bundle used for verify-ca and verify-full.", VisibleWhen: configschema.TLSVerifiedAnyOf()}),
			configschema.ClientCertificateField(ClientCertField, p.Protocol, "Optional PEM containing the client certificate and private key for mTLS.", configschema.TLSEnabled()),
		),
	}
	out = append(out, groups...)
	safetyFields := []plugin.Field{
		configschema.ReadOnlyField("Blocks INSERT, UPDATE, DELETE, BATCH, DDL, TRUNCATE, and privilege changes."),
		{Key: "require_destructive_confirmation", Label: "Confirm destructive statements", Type: plugin.FieldToggle, Default: true, Help: "Requires explicit confirmation before writes, DDL, batches, truncates, and privilege changes execute."},
		{Key: "query_timeout", Label: "Query timeout", Type: plugin.FieldDuration, Default: DefaultTimeout.String()},
		{Key: "page_size", Label: "Page size", Type: plugin.FieldNumber, Default: DefaultPageSize, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
		{Key: "row_limit", Label: "Row limit", Type: plugin.FieldNumber, Default: DefaultRowLimit, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: plugin.MaxPageLimit}}},
	}
	safetyFields = append(safetyFields, safety...)
	safetyFields = append(safetyFields, plugin.Field{Key: "redact_columns", Label: "Redacted columns", Type: plugin.FieldTextarea, Help: "Comma or newline separated regular expressions for result columns that must be masked."})
	return plugin.Schema{Groups: append(out, plugin.Group{Name: "Safety", Fields: safetyFields})}
}

// ConnectionsField is the per-host connection pool size field.
func ConnectionsField(p Profile, help string) plugin.Field {
	return plugin.Field{Key: "connections_per_host", Label: "Connections per host", Type: plugin.FieldNumber, Default: p.DefaultConns, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: p.MaxConns}}, Help: help}
}

// ParseOptions validates the connection config. parseConsistency is the
// driver's consistency-name parser.
func ParseOptions[C any](cfg plugin.ConnectConfig, p Profile, parseConsistency func(string) (C, error)) (Options[C], error) {
	var out Options[C]
	hosts := parseHosts(cfg.String("hosts"))
	if len(hosts) == 0 {
		return out, fmt.Errorf("%w: at least one contact point is required", plugin.ErrInvalidInput)
	}
	port, ok := cfg.Int("port")
	if !ok || port == 0 {
		port = DefaultPort
	}
	if port < 1 || port > 65535 {
		return out, fmt.Errorf("%w: port must be between 1 and 65535", plugin.ErrInvalidInput)
	}
	keyspace := strings.TrimSpace(cfg.String("keyspace"))
	if keyspace != "" {
		if _, err := sqldb.SafeIdentifier(keyspace); err != nil {
			return out, err
		}
	}
	auth := dbcred.AuthMaterial{}
	switch strings.TrimSpace(cfg.String("auth")) {
	case "", authNone:
	case authPassword, authCredential:
		auth = dbcred.ApplyPasswordCredential(cfg, cfg.String("username"), cfg.String("password"))
		if auth.Username == "" {
			return out, fmt.Errorf("%w: username is required", plugin.ErrInvalidInput)
		}
	default:
		return out, fmt.Errorf("%w: unsupported authentication method", plugin.ErrInvalidInput)
	}
	consistencyName := configval.String(cfg.String("consistency"), DefaultConsistency)
	consistency, err := parseConsistency(consistencyName)
	if err != nil {
		return out, fmt.Errorf("%w: unsupported consistency %q", plugin.ErrInvalidInput, consistencyName)
	}
	tlsMode := configval.String(cfg.String("tls_mode"), "disable")
	clientCertificate := dbcred.ResolvedClientCertificate(cfg, ClientCertField)
	if clientCertificate != "" && tlsMode == "disable" {
		return out, fmt.Errorf("%w: client certificate requires TLS", plugin.ErrInvalidInput)
	}
	return Options[C]{
		Hosts:             hosts,
		Port:              port,
		Keyspace:          keyspace,
		Username:          auth.Username,
		Password:          auth.Password,
		Consistency:       consistency,
		LocalDC:           strings.TrimSpace(cfg.String("local_dc")),
		TLSMode:           tlsMode,
		CACertificate:     cfg.String("ca_certificate"),
		ClientCertificate: clientCertificate,
		ReadOnly:          configval.Bool(cfg.Config["read_only"], true),
		RequireConfirm:    configval.Bool(cfg.Config["require_destructive_confirmation"], true),
		QueryTimeout:      configval.Duration(cfg.Config["query_timeout"], DefaultTimeout),
		PageSize:          clampInt(cfg, "page_size", DefaultPageSize, plugin.MaxPageLimit),
		RowLimit:          clampInt(cfg, "row_limit", DefaultRowLimit, plugin.MaxPageLimit),
		NumConns:          clampInt(cfg, "connections_per_host", p.DefaultConns, p.MaxConns),
		RedactPatterns:    sqldb.ParsePatterns(cfg.String("redact_columns"), sqldb.DefaultRedactColumnPatterns()),
	}, nil
}

// Addresses are the contact points as host:port, defaulting to the CQL port.
func (o Options[C]) Addresses() []string {
	out := make([]string, 0, len(o.Hosts))
	for _, host := range o.Hosts {
		if _, _, err := net.SplitHostPort(host); err == nil {
			out = append(out, host)
			continue
		}
		out = append(out, net.JoinHostPort(host, strconv.Itoa(o.Port)))
	}
	return out
}

// TLSConfig is the client TLS config, or nil when TLS is disabled. The first
// contact point is the verified server name.
func (o Options[C]) TLSConfig() (*tls.Config, error) {
	return tlsconf.Config(tlsconf.Options{
		Mode:              o.TLSMode,
		Host:              firstHost(o.Hosts),
		CACertificate:     o.CACertificate,
		ClientCertificate: o.ClientCertificate,
	})
}

// VerifyHostname reports whether the driver must also verify the server name.
func (o Options[C]) VerifyHostname() bool {
	return o.TLSMode == "verify-full"
}

func clampInt(cfg plugin.ConnectConfig, key string, fallback, maxValue int) int {
	value, ok := cfg.Int(key)
	if !ok || value <= 0 {
		return fallback
	}
	return min(value, maxValue)
}

func parseHosts(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == '\t' || r == ' '
	})
	hosts := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, part := range parts {
		host := strings.TrimSpace(part)
		if host == "" || seen[host] {
			continue
		}
		seen[host] = true
		hosts = append(hosts, host)
	}
	return hosts
}

func firstHost(hosts []string) string {
	if len(hosts) == 0 {
		return ""
	}
	host := hosts[0]
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}

func unavailable(prefix string, err error) error {
	return fmt.Errorf("%w: %s: %v", plugin.ErrUnavailable, prefix, err)
}
