package searchrest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGather(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ok" || r.URL.Query().Get("wt") != "json" {
			http.Error(w, `{"message":"nope"}`, http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"status":"up"}`))
	}))
	defer srv.Close()
	c := New(Options{Endpoint: srv.URL})
	defer c.Close()
	out := map[string]any{}
	c.Gather(context.Background(), out,
		Part{Key: "ok", Path: "/ok", Query: map[string][]string{"wt": {"json"}}},
		Part{Key: "broken", Path: "/broken"},
	)
	if ok, _ := out["ok"].(map[string]any); ok["status"] != "up" {
		t.Fatalf("ok = %#v", out["ok"])
	}
	if broken, isMap := out["broken"].(map[string]any); !isMap || len(broken) != 0 {
		t.Fatalf("broken = %#v", out["broken"])
	}
}
