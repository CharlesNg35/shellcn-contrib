// Package qdrant implements the Qdrant protocol plugin.
package qdrant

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
	protocolName     = "qdrant"
	defaultTimeout   = 10 * time.Second
	defaultPageLimit = 100
)

const iconSVG = `<svg data-name="Capa 2"id=Capa_2 viewBox="0 0 346.42 400"xmlns=http://www.w3.org/2000/svg><defs><style>.cls-1{fill:#9e0d38}.cls-2{fill:#dc244c}.cls-3{fill:#ff516b}</style></defs><g id=Vectors><g><g><polygon class=cls-2 points="173.21 0 0 100 0 300 173.21 400 238.16 362.5 238.16 287.5 173.21 325 64.96 262.5 64.96 137.5 173.21 75 281.46 137.5 281.46 387.5 346.42 350 346.42 100 173.21 0"/><polygon class=cls-2 points="108.26 162.5 108.26 237.5 173.21 275 238.16 237.5 238.16 162.5 173.21 125 108.26 162.5"/></g><g><polygon class=cls-1 points="238.16 287.5 238.16 362.5 173.21 400 173.21 325 238.16 287.5"/><polygon class=cls-1 points="346.42 100 346.42 350 281.46 387.5 281.46 137.5 346.42 100"/><polygon class=cls-3 points="346.42 100 281.46 137.5 173.21 75 64.96 137.5 0 100 173.21 0 346.42 100"/><polygon class=cls-2 points="173.21 325 173.21 400 0 300 0 100 64.96 137.5 64.96 262.5 173.21 325"/><polygon class=cls-3 points="238.16 162.5 173.21 200 108.26 162.5 173.21 125 238.16 162.5"/><polygon class=cls-2 points="173.21 200 173.21 275 108.26 237.5 108.26 162.5 173.21 200"/><polygon class=cls-1 points="238.16 162.5 238.16 237.5 173.21 275 173.21 200 238.16 162.5"/></g></g></g></svg>`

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
		Name:                protocolName,
		Version:             "0.1.0",
		Title:               "Qdrant",
		Description:         "Qdrant vector database cockpit with collections, collection details, point browsing, payload inspection, and JSON vector queries.",
		Icon:                plugin.Icon{Type: plugin.IconSVG, Value: iconSVG},
		Category:            plugin.CategorySearch,
		Config:              configSchema(),
		Capabilities:        []plugin.Capability{"collections", "points", "vector-search"},
		SupportedTransports: []plugin.Transport{plugin.TransportDirect},
		Layout:              plugin.LayoutSidebarTree,
		Tree:                tree(),
		Resources:           resources(),
		Actions:             actions(),
		Streams:             []plugin.Stream{{ID: rid("query"), Kind: plugin.StreamQuery, RouteID: rid("query")}},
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
	var out any
	return s.client.Do(ctx, "GET", "/collections", nil, nil, &out)
}

func (s *Session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (s *Session) Close() error {
	s.client.Close()
	return nil
}

var authSpec = apikey.Spec{Protocol: protocolName, Product: "Qdrant", Modes: []string{apikey.None, apikey.Inline, apikey.Stored}, Header: "api-key"}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	base, err := restconn.Parse(cfg, restconn.Spec{Endpoint: "http://localhost:6333", Timeout: defaultTimeout, PageLimit: defaultPageLimit, Auth: authSpec.Auth})
	if err != nil {
		return Options{}, err
	}
	return Options{Base: base, ReadOnly: configval.Bool(cfg.Config["read_only"], true)}, nil
}

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "endpoint", Label: "Endpoint", Type: plugin.FieldText, Required: true, Default: "http://localhost:6333", Placeholder: "https://qdrant.example.internal"},
		}},
		authSpec.Group(),
		configschema.TLSGroup(),
		{Name: "Safety", Fields: []plugin.Field{
			configschema.ReadOnlyField("Blocks collection and point mutations."),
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
