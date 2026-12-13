package scylladb

import (
	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type options struct {
	cql.Options[gocql.Consistency]
	ShardAwarePort bool
}

var profile = cql.Profile{
	Protocol:     "scylladb",
	Product:      "ScyllaDB",
	PortLabel:    "CQL port",
	LocalDCHelp:  "Enables datacenter-aware, token-aware, shard-aware routing when set.",
	DefaultConns: 4,
	MaxConns:     64,
}

func configSchema() plugin.Schema {
	return cql.Schema(profile, []plugin.Group{{Name: "Shard awareness", Fields: []plugin.Field{
		cql.ConnectionsField(profile, "Set at least one connection per shard so every core is reachable without the shard-aware port."),
		{Key: "shard_aware_port", Label: "Use the shard-aware port", Type: plugin.FieldToggle, Help: "Connects to the node's shard-aware port (CQL port + 10000) to land one connection on every shard deterministically. The gateway egress policy must allow that extra port."},
	}}})
}

func parseOptions(cfg plugin.ConnectConfig) (options, error) {
	base, err := cql.ParseOptions(cfg, profile, gocql.ParseConsistencyWrapper)
	if err != nil {
		return options{}, err
	}
	return options{Options: base, ShardAwarePort: configval.Bool(cfg.Config["shard_aware_port"], false)}, nil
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
	// The shard-aware port is a second port on every node; gateway egress is
	// scoped to the configured CQL port, so it stays opt-in.
	cluster.DisableShardAwarePort = !opts.ShardAwarePort
	cluster.DefaultTimestamp = true
	fallback := gocql.RoundRobinHostPolicy()
	if opts.LocalDC != "" {
		fallback = gocql.DCAwareRoundRobinPolicy(opts.LocalDC)
	}
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(fallback, gocql.ShuffleReplicas())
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
