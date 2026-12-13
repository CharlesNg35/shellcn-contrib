// Package sessionroute builds route handlers that resolve the request's typed
// session before calling a session method.
package sessionroute

import (
	"context"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Read is a handler returning read(session, ctx).
func Read[S, T any](resolve func(*plugin.RequestContext) (S, error), read func(S, context.Context) (T, error)) plugin.Handler {
	return func(rc *plugin.RequestContext) (any, error) {
		s, err := resolve(rc)
		if err != nil {
			return nil, err
		}
		return read(s, rc.Ctx)
	}
}

// Metrics is a stream handler serving frame(session, ctx) every interval.
func Metrics[S any](resolve func(*plugin.RequestContext) (S, error), interval time.Duration, frame func(S, context.Context) (map[string]any, error)) plugin.StreamHandler {
	return func(rc *plugin.RequestContext, client plugin.ClientStream) error {
		s, err := resolve(rc)
		if err != nil {
			return err
		}
		return plugin.ServeMetrics(rc, client, interval, func(ctx context.Context, _ time.Time) (map[string]any, error) {
			return frame(s, ctx)
		})
	}
}
