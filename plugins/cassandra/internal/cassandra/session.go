package cassandra

import (
	"context"
	"fmt"

	"github.com/gocql/gocql"

	"github.com/charlesng35/shellcn-contrib/shared/cql"
	"github.com/charlesng35/shellcn-contrib/shared/sessions"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type Session struct {
	cql.Conn[*gocql.Session, *gocql.Query, gocql.Consistency, *gocql.Iter]
}

func newSession(db *gocql.Session, opts options) *Session {
	return &Session{Conn: cql.Conn[*gocql.Session, *gocql.Query, gocql.Consistency, *gocql.Iter]{
		DB:          db,
		Opts:        opts,
		Ping:        gocql.One,
		ScanCap:     scanCap,
		MapErr:      cassandraErr,
		Unavailable: "Cassandra ping",
		IsReadOnly:  isReadOnlyStatement,
	}}
}

func connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	cluster, err := clusterConfig(opts, cfg.Net)
	if err != nil {
		return nil, err
	}
	db, err := cluster.CreateSession()
	if err != nil {
		return nil, fmt.Errorf("%w: Cassandra connect: %v", plugin.ErrUnavailable, err)
	}
	return cql.Ready(ctx, newSession(db, opts))
}

var errNoSession = fmt.Errorf("%w: Cassandra session unavailable", plugin.ErrUnavailable)

func unwrap(sess plugin.Session) (*Session, error) {
	return sessions.As[*Session](sess, errNoSession)
}
