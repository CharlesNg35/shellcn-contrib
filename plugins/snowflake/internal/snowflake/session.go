package snowflake

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	sf "github.com/snowflakedb/gosnowflake/v2"

	"github.com/charlesng35/shellcn-contrib/shared/sessions"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type Session struct {
	db      *sql.DB
	opts    options
	running sqlconsole.Running[struct{}]
}

func connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	driverCfg, err := driverConfig(opts, cfg.Net)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(sf.NewConnector(sf.SnowflakeDriver{}, driverCfg))
	db.SetMaxOpenConns(opts.MaxConns)
	db.SetMaxIdleConns(opts.MaxConns)
	db.SetConnMaxIdleTime(5 * time.Minute)
	db.SetConnMaxLifetime(30 * time.Minute)
	s := &Session{db: db, opts: opts}
	if err := s.HealthCheck(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

var errNoSession = fmt.Errorf("%w: Snowflake session unavailable", plugin.ErrUnavailable)

func unwrap(sess plugin.Session) (*Session, error) {
	return sessions.As[*Session](sess, errNoSession)
}

func (s *Session) HealthCheck(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.opts.QueryTimeout)
	defer cancel()
	if err := s.db.PingContext(ctx); err != nil {
		return fmt.Errorf("%w: Snowflake ping: %v", plugin.ErrUnavailable, err)
	}
	return nil
}

func (s *Session) Close() error {
	s.running.CancelAll()
	return s.db.Close()
}

func (s *Session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

// withQueryID attaches the channel the driver publishes a statement's
// server-assigned query id on. The driver sends once and closes the channel, so
// it must be buffered and scoped to a single statement.
func withQueryID(ctx context.Context, ids chan string) context.Context {
	return sf.WithQueryIDChan(ctx, ids)
}

func (s *Session) cancelAll() bool {
	return len(s.running.CancelAll()) > 0
}
