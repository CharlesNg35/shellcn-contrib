package wasmapp

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func app() App {
	return App{Name: "x", Assets: []string{"app.js", "engine.wasm"}, Files: fstest.MapFS{"assets/app.js": {Data: []byte("js")}}}
}

func serve(path string) (any, error) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, map[string]string{"path": path}, nil, nil)
	return app().Routes()[0].Handle(rc)
}

func TestServeAsset(t *testing.T) {
	res, err := serve("app.js")
	if err != nil || res.(*plugin.Download).MIME != "text/javascript" {
		t.Fatalf("asset = %v, %v", res, err)
	}
	if _, err := serve("missing.js"); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("missing asset: %v", err)
	}
	for _, bad := range []string{"../go.mod", "..", "/../secret", "a/../../x"} {
		if _, err := serve(bad); err == nil {
			t.Errorf("serve(%q) accepted a traversal", bad)
		}
	}
}

func TestManifest(t *testing.T) {
	m := app().Manifest()
	cfg := m.Tabs[0].Config.(plugin.WasmConfig)
	if cfg.Assets[1].MIME != "application/wasm" || cfg.Assets[0].Source.RouteID != "x.asset" || app().Routes()[0].Permission != "x.read" {
		t.Fatalf("manifest %+v", cfg)
	}
	if MIME("a.css") != "text/css" || MIME("a.json") != "application/json" || MIME("a.bin") != "application/octet-stream" {
		t.Fatal("mime types")
	}
}
