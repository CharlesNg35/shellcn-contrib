package duckdb

import (
	"context"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestManifestValidates(t *testing.T) {
	plugintest.ValidatePlugin(t, New())
}

func TestAssetRouteServesEngine(t *testing.T) {
	serve := New().Routes()[0].Handle
	for _, name := range []string{"app.js", "duckdb.mjs", "duckdb-browser-eh.worker.js", "duckdb-eh.wasm"} {
		rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, map[string]string{"path": name}, nil, nil)
		if _, err := serve(rc); err != nil {
			t.Errorf("asset %q failed: %v", name, err)
		}
	}
}
