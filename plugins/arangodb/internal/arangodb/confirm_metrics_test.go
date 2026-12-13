package arangodb

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestCriticalAndPrivilegedRoutes(t *testing.T) {
	critical := map[string]bool{
		rid("database.drop"): true, rid("collection.drop"): true, rid("collection.truncate"): true,
		rid("index.delete"): true, rid("view.drop"): true, rid("foxx.uninstall"): true,
	}
	for _, r := range routes() {
		if r.Critical != critical[r.ID] {
			t.Errorf("route %s critical = %v, want %v", r.ID, r.Critical, critical[r.ID])
		}
		if r.ID == rid("query.kill") && r.Risk != plugin.RiskPrivileged {
			t.Errorf("killing a query must be privileged, got %s", r.Risk)
		}
	}
}

func TestIndexDropResolvesFromTheRow(t *testing.T) {
	for _, a := range actions() {
		if a.ID != rid("index.delete") {
			continue
		}
		if a.Params["database"] != "${record.database}" || a.Params["collection"] != "${record.collection}" {
			t.Fatalf("index drop must take its scope from the row: %#v", a.Params)
		}
		if a.ConfirmPhrase != "${record.name}" || a.Target != "index ${record.name} on ${record.collection}" {
			t.Fatalf("index drop target/phrase = %q/%q", a.Target, a.ConfirmPhrase)
		}
		return
	}
	t.Fatal("index.delete action missing")
}

func TestClusterMetricsReportUnavailableWhenTheServerStopsAnswering(t *testing.T) {
	var down atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !down.Load() && strings.HasPrefix(r.URL.Path, "/_api/version") {
			_, _ = w.Write([]byte(`{"server":"arango","version":"3.12.4","license":"community"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":true,"code":503,"errorNum":503,"errorMessage":"unavailable"}`))
	}))
	defer srv.Close()
	sess := connectTo(t, srv.URL)
	defer func() { _ = sess.Close() }()

	healthy, err := sess.clusterFrame(context.Background())
	if err != nil || healthy["serversTotal"] != 1 || healthy["serversGood"] != 1 {
		t.Fatalf("single server frame = %#v, %v", healthy, err)
	}

	down.Store(true)
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, sess, nil, nil, nil)
	frame := plugintest.OpenStream(t, rc, clusterMetricsStream).Next()
	if frame["metricsAvailable"] != false || frame["ts"] == nil {
		t.Fatalf("unexpected frame: %#v", frame)
	}
}
