package cockroachdb

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/charlesng35/shellcn-contrib/shared/sessions"
	"github.com/charlesng35/shellcn-contrib/shared/sqlconsole"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type Session struct {
	pool *pgxpool.Pool
	opts options

	running sqlconsole.Running[struct{}]
}

func connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	pc, err := poolConfig(opts, cfg.Net)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("%w: open CockroachDB pool: %v", plugin.ErrUnavailable, err)
	}
	s := &Session{pool: pool, opts: opts}
	if err := s.HealthCheck(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

var errNoSession = fmt.Errorf("%w: CockroachDB session unavailable", plugin.ErrUnavailable)

func unwrap(sess plugin.Session) (*Session, error) {
	return sessions.As[*Session](sess, errNoSession)
}

func (s *Session) HealthCheck(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("%w: CockroachDB ping: %v", plugin.ErrUnavailable, err)
	}
	return nil
}

func (s *Session) Close() error {
	s.running.CancelAll()
	s.pool.Close()
	return nil
}

func (s *Session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}
