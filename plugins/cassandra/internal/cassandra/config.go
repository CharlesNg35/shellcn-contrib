package cassandra

import (
	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type options = cql.Options[gocql.Consistency]

var profile = cql.Profile{
	Protocol:     "cassandra",
	Product:      "Cassandra",
	PortLabel:    "Port",
	LocalDCHelp:  "Enables DC-aware token-aware routing when set.",
	DefaultConns: 2,
	MaxConns:     16,
}

func configSchema() plugin.Schema {
	return cql.Schema(profile, nil, cql.ConnectionsField(profile, ""))
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	return cql.ParseOptions(cfg, profile, gocql.ParseConsistencyWrapper)
}

func clusterConfig(opts options, netTransport plugin.NetTransport) (*gocql.ClusterConfig, error) {
	cluster := gocql.NewCluster(opts.Addresses()...)
	cluster.Port = opts.Port
	cluster.Keyspace = opts.Keyspace
	cluster.Consistency = opts.Consistency
	cluster.Timeout = opts.QueryTimeout
	cluster.ConnectTimeout = opts.QueryTimeout
	cluster.WriteTimeout = opts.QueryTimeout
	cluster.NumConns = opts.NumConns
	cluster.PageSize = opts.PageSize
	cluster.Dialer = netTransport
	cluster.DefaultTimestamp = true
	fallback := gocql.RoundRobinHostPolicy()
	if opts.LocalDC != "" {
		fallback = gocql.DCAwareRoundRobinPolicy(opts.LocalDC)
	}
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(fallback)
	if opts.Username != "" || opts.Password != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{Username: opts.Username, Password: opts.Password}
	}
	tlsConfig, err := opts.TLSConfig()
	if err != nil {
		return nil, err
	}
	if tlsConfig != nil {
		cluster.SslOpts = &gocql.SslOptions{Config: tlsConfig, EnableHostVerification: opts.VerifyHostname()}
	}
	return cluster, nil
}
