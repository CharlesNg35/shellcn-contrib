// Package wasmapp is a complete plugin for a browser-hosted WebAssembly app:
// the gateway only serves its embedded assets, and the app runs entirely in
// the user's browser.
package wasmapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"time"

	"github.com/charlesng35/shellcn-contrib/shared/lucide"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// App describes the plugin. Files must hold the assets under "assets/".
type App struct {
	Name         string
	Title        string
	Description  string
	Icon         plugin.Icon
	PanelLabel   string
	PanelIcon    string
	Boot         []string
	Assets       []string
	AriaLabel    string
	Instructions string
	Files        fs.FS
}

func (a App) Manifest() plugin.Manifest {
	assets := make([]plugin.WasmAsset, 0, len(a.Assets))
	for _, name := range a.Assets {
		assets = append(assets, plugin.WasmAsset{
			Path:   name,
			MIME:   MIME(name),
			Source: plugin.DataSource{RouteID: a.assetRoute(), Params: map[string]string{"path": name}},
		})
	}
	return plugin.Manifest{
		APIVersion:          plugin.CurrentAPIVersion,
		Name:                a.Name,
		Version:             "0.1.0",
		Title:               a.Title,
		Description:         a.Description,
		Icon:                a.Icon,
		Category:            plugin.CategoryDatabases,
		Layout:              plugin.LayoutSingle,
		SupportedTransports: []plugin.Transport{plugin.TransportDirect},
		Tabs: []plugin.Panel{{
			Key:   "explorer",
			Label: a.PanelLabel,
			Icon:  lucide.Icon(a.PanelIcon),
			Type:  plugin.PanelWasm,
			Config: plugin.WasmConfig{
				Entry:        "app.js",
				Runtime:      plugin.WasmRuntimeGeneric,
				ScaleMode:    plugin.WasmScaleResize,
				Boot:         plugin.WasmBoot{Scripts: a.Boot},
				Assets:       assets,
				Capabilities: plugin.WasmCapabilities{Keyboard: true, Pointer: true, Fullscreen: true},
				AriaLabel:    a.AriaLabel,
				Instructions: a.Instructions,
			},
		}},
	}
}

func (a App) Routes() []plugin.Route {
	return []plugin.Route{{
		ID: a.assetRoute(), Method: plugin.MethodGet, Path: "/asset",
		Permission: a.Name + ".read", Risk: plugin.RiskSafe, AuditEvent: a.assetRoute(),
		Handle: a.serveAsset,
	}}
}

func (App) Connect(context.Context, plugin.ConnectConfig) (plugin.Session, error) {
	return session{}, nil
}

func (a App) assetRoute() string { return a.Name + ".asset" }

func (a App) serveAsset(rc *plugin.RequestContext) (any, error) {
	name := path.Clean(strings.TrimPrefix(rc.Param("path"), "/"))
	if name == "." || strings.Contains(name, "..") {
		return nil, plugin.ErrInvalidInput
	}
	data, err := fs.ReadFile(a.Files, "assets/"+name)
	if err != nil {
		return nil, fmt.Errorf("%w: asset not found", plugin.ErrNotFound)
	}
	return &plugin.Download{
		Name:    name,
		MIME:    MIME(name),
		Size:    int64(len(data)),
		Inline:  true,
		Body:    io.NopCloser(bytes.NewReader(data)),
		ModTime: time.Now(),
	}, nil
}

// MIME is the content type served for an asset file name.
func MIME(name string) string {
	switch path.Ext(name) {
	case ".js", ".mjs":
		return "text/javascript"
	case ".wasm":
		return "application/wasm"
	case ".css":
		return "text/css"
	case ".json":
		return "application/json"
	default:
		return "application/octet-stream"
	}
}

type session struct{}

func (session) HealthCheck(context.Context) error { return nil }
func (session) Close() error                      { return nil }
func (session) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, fmt.Errorf("%w: no channels", plugin.ErrNotSupported)
}
