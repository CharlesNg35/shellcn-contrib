// Package meilisearch implements the Meilisearch protocol plugin.
package meilisearch

import (
	"context"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/apikey"
	"github.com/charlesng35/shellcn-contrib/shared/configschema"
	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/readonly"
	"github.com/charlesng35/shellcn-contrib/shared/restconn"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn-contrib/shared/sessions"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultTimeout   = 10 * time.Second
	defaultPageLimit = 100
)

const iconSVG = `<svg fill=none height=24 id=Meilisearch--Streamline-Svg-Logos viewBox="0 0 96 96"width=24 xmlns=http://www.w3.org/2000/svg><desc>Meilisearch Streamline Icon: https://streamlinehq.com</desc><path d="m1 75.4083 17.3668-44.4339c2.4473-6.2617 8.4829-10.3828 15.2057-10.3828h10.4703L26.676 65.0255c-2.4473 6.2616-8.4829 10.3828-15.2058 10.3828H1Z"fill=url(#a)></path><path d="m26.478 75.4083 17.3668-44.4339c2.4473-6.2617 8.4829-10.3828 15.2058-10.3828h10.4702L52.154 65.0255c-2.4473 6.2616-8.4829 10.3828-15.2058 10.3828H26.478Z"fill=url(#b)></path><path d="m51.9575 75.4083 17.3668-44.4339c2.4473-6.2617 8.4825-10.3828 15.2054-10.3828h10.4707L77.6335 65.0255c-2.4477 6.2616-8.4829 10.3828-15.2058 10.3828H51.9575Z"fill=url(#c)></path><defs><linearGradient gradientUnits=userSpaceOnUse id=a x1=6621.87 x2=-45.829 y1=-398.113 y2=3368.77><stop stop-color=#ff5caa></stop><stop stop-color=#ff4e62 offset=1></stop></linearGradient><linearGradient gradientUnits=userSpaceOnUse id=b x1=5076.48 x2=-1591.21 y1=-398.126 y2=3368.75><stop stop-color=#ff5caa></stop><stop stop-color=#ff4e62 offset=1></stop></linearGradient><linearGradient gradientUnits=userSpaceOnUse id=c x1=3531.03 x2=-3136.69 y1=-398.126 y2=3368.77><stop stop-color=#ff5caa></stop><stop stop-color=#ff4e62 offset=1></stop></linearGradient></defs></svg>`

type Plugin struct{}

type Options struct {
	restconn.Base
	ReadOnly bool
}

type Session struct {
	client *searchrest.Client
	opts   Options
}

type row = plugin.TableRow

func New() plugin.Plugin { return Plugin{} }

func (Plugin) Manifest() plugin.Manifest {
	return plugin.Manifest{
		APIVersion:          plugin.CurrentAPIVersion,
		Name:                "meilisearch",
		Version:             "0.1.0",
		Title:               "Meilisearch",
		Description:         "Meilisearch cockpit with indexes, documents, JSON search, settings, tasks, keys, dumps, and snapshots.",
		Icon:                plugin.Icon{Type: plugin.IconSVG, Value: iconSVG},
		Category:            plugin.CategorySearch,
		Config:              configSchema(),
		Capabilities:        []plugin.Capability{"indexes", "documents", "search", "settings", "tasks", "keys"},
		SupportedTransports: []plugin.Transport{plugin.TransportDirect},
		Layout:              plugin.LayoutSidebarTree,
		Tree:                tree(),
		Resources:           resources(),
		Actions:             actions(),
		Streams:             []plugin.Stream{{ID: rid("search.query"), Kind: plugin.StreamQuery, RouteID: rid("search.query")}},
	}
}

func (Plugin) Routes() []plugin.Route { return Routes() }

func (Plugin) Connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	s := &Session{client: opts.Client(cfg.Net.DialContext, nil), opts: opts}
	return s, s.HealthCheck(ctx)
}

func (s *Session) HealthCheck(ctx context.Context) error {
	var health map[string]any
	return s.client.Do(ctx, "GET", "/health", nil, nil, &health)
}

func (s *Session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (s *Session) Close() error {
	s.client.Close()
	return nil
}

var authSpec = apikey.Spec{Protocol: "meilisearch", Product: "Meilisearch", Modes: []string{apikey.Inline, apikey.Stored, apikey.None}, Header: "Authorization", Prefix: "Bearer "}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	base, err := restconn.Parse(cfg, restconn.Spec{Endpoint: "http://localhost:7700", Timeout: defaultTimeout, PageLimit: defaultPageLimit, Auth: authSpec.Auth})
	if err != nil {
		return Options{}, err
	}
	return Options{Base: base, ReadOnly: configval.Bool(cfg.Config["read_only"], true)}, nil
}

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "endpoint", Label: "Endpoint", Type: plugin.FieldText, Required: true, Default: "http://localhost:7700", Placeholder: "https://meilisearch.example.internal:7700"},
		}},
		authSpec.Group(),
		configschema.TLSGroup(),
		{Name: "Safety", Fields: []plugin.Field{
			configschema.ReadOnlyField("Blocks index, document, settings, task, key, dump, and snapshot writes."),
			configschema.TimeoutField("10s"),
			configschema.PageLimitField(defaultPageLimit),
		}},
	}}
}

func unwrap(sess plugin.Session) (*Session, error) {
	return sessions.As[*Session](sess, plugin.ErrInvalidInput)
}

func (s *Session) REST() *searchrest.Client { return s.client }

func (s *Session) Writable() error { return readonly.Check(s.opts.ReadOnly) }
