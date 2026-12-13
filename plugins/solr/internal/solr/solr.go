// Package solr implements the Apache Solr protocol plugin.
package solr

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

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
	protocolName     = "solr"
)

const iconSVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 48"><defs><clipPath id="a" clipPathUnits="userSpaceOnUse"><path d="M0 102.654h203.005V0H0Z"/></clipPath></defs><g clip-path="url(#a)" transform="matrix(1.33333 0 0 -1.33333 0 136.872)"><path d="m0 0-33-35.677L8.473-16.543A33.5 33.5 0 0 1 0 0" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(31.112 96.955)scale(.53706)"/><path d="M0 0c-4.572 0-8.928-.917-12.9-2.572l-4.428-37.314L4.799-.347A34 34 0 0 1 0 0" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(17.962 102.654)scale(.53706)"/><path d="m0 0-39.298-21.992 36.87 4.375A33.46 33.46 0 0 1 0 0" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(35.839 86.966)scale(.53706)"/><path d="M0 0a33.75 33.75 0 0 1 10.612 11.619l-34.559-6.863Z" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(28.058 69.675)scale(.53706)"/><path d="m0 0-19.237-41.695L16.448-8.689C11.973-4.384 6.313-1.303 0 0" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(21.626 102.28)scale(.53706)"/><path d="M0 0a33.4 33.4 0 0 1 10.54 2.638L-8.818 4.935Z" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(19.47 66.654)scale(.53706)"/><path d="M0 0a33.4 33.4 0 0 1-2.829-10.792l5.215-9.32z" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(1.524 92.034)scale(.53706)"/><path d="M0 0a33.74 33.74 0 0 1-11.832-10.567l4.867-24.504z" style="fill:#da3522;fill-opacity:1;fill-rule:nonzero;stroke:none" transform="translate(9.471 100.531)scale(.53706)"/></g></svg>`

type Plugin struct{}

type Options struct {
	restconn.Base
	ReadOnly bool
}

type Session struct {
	client *searchrest.Client
	opts   Options
	mode   string
}

type row = plugin.TableRow

func New() plugin.Plugin { return Plugin{} }

func (Plugin) Manifest() plugin.Manifest {
	return plugin.Manifest{
		APIVersion:          plugin.CurrentAPIVersion,
		Name:                protocolName,
		Version:             "0.1.0",
		Title:               "Apache Solr",
		Description:         "Apache Solr cockpit with cores, documents, schema fields, JSON queries, config, ping, commit, optimize, and CoreAdmin operations.",
		Icon:                plugin.Icon{Type: plugin.IconSVG, Value: iconSVG},
		Category:            plugin.CategorySearch,
		Config:              configSchema(),
		Capabilities:        []plugin.Capability{"cores", "documents", "search", "schema", "config"},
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
	var out map[string]any
	if err := s.client.Do(ctx, "GET", "/admin/info/system", url.Values{"wt": []string{"json"}}, nil, &out); err != nil {
		return err
	}
	s.mode = strings.TrimSpace(fmt.Sprint(out["mode"]))
	return nil
}

func (s *Session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (s *Session) Close() error {
	s.client.Close()
	return nil
}

var authModes = restconn.AuthModes{Protocol: protocolName, Product: "Solr"}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	base, err := restconn.Parse(cfg, restconn.Spec{
		Endpoint:  "http://localhost:8983/solr",
		Timeout:   defaultTimeout,
		PageLimit: defaultPageLimit,
		Auth:      func(cfg plugin.ConnectConfig) (searchrest.Auth, error) { return restconn.ParseAuth(cfg, authModes) },
	})
	if err != nil {
		return Options{}, err
	}
	return Options{Base: base, ReadOnly: configval.Bool(cfg.Config["read_only"], true)}, nil
}

func configSchema() plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{
		{Name: "Server", Fields: []plugin.Field{
			{Key: "endpoint", Label: "Endpoint", Type: plugin.FieldText, Required: true, Default: "http://localhost:8983/solr", Placeholder: "https://solr.example.internal/solr"},
		}},
		restconn.AuthGroup(authModes),
		configschema.TLSGroup(),
		{Name: "Safety", Fields: []plugin.Field{
			configschema.ReadOnlyField("Blocks collection/core, document, schema, commit, and optimize writes."),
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
