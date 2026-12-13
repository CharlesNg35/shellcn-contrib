package prometheus

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func fakePrometheus(t *testing.T, targetsDown *atomic.Bool) *Session {
	t.Helper()
	var appended atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/targets" && targetsDown.Load():
			http.Error(w, `{"status":"error","error":"boom"}`, http.StatusServiceUnavailable)
		case r.URL.Path == "/api/v1/targets":
			_, _ = w.Write([]byte(`{"status":"success","data":{"activeTargets":[{"health":"up","labels":{"job":"a"}},{"health":"down","labels":{"job":"b"}}]}}`))
		case r.URL.Path == "/api/v1/query" && strings.Contains(r.URL.Query().Get("query"), "samples_appended"):
			n := appended.Add(100)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"` + strconv.FormatInt(n, 10) + `"]}]}}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"7"]}]}}`))
		}
	}))
	t.Cleanup(srv.Close)
	return &Session{client: &client{http: srv.Client(), endpoint: srv.URL}, opts: Options{PollInterval: 10 * time.Millisecond}}
}

func TestLiveMetricsStreamsFramesAndDerivesIngestRate(t *testing.T) {
	var down atomic.Bool
	s := fakePrometheus(t, &down)
	rc := &plugin.RequestContext{Ctx: context.Background(), Session: s}
	stream := plugintest.OpenStream(t, rc, liveMetricsStream)

	first := stream.Next()
	if first["targets"] != 2.0 || first["targets_up"] != 1.0 || first["target_health"] != 50.0 || first["head_series"] != 7.0 {
		t.Fatalf("unexpected first frame: %#v", first)
	}
	if _, ok := first["ts"]; !ok {
		t.Fatalf("frame lacks ts: %#v", first)
	}
	if _, ok := first["ingest_rate"]; ok {
		t.Fatalf("first frame cannot carry a rate yet: %#v", first)
	}
	second := stream.Next()
	if rate, ok := second["ingest_rate"].(float64); !ok || rate <= 0 {
		t.Fatalf("second frame should carry a positive ingest rate: %#v", second)
	}
}

func TestLiveMetricsReportsUnavailableInsteadOfEnding(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	s := fakePrometheus(t, &down)
	rc := &plugin.RequestContext{Ctx: context.Background(), Session: s}
	stream := plugintest.OpenStream(t, rc, liveMetricsStream)

	frame := stream.Next()
	if frame["metricsAvailable"] != false || frame["message"] == "" {
		t.Fatalf("expected an unavailable frame, got %#v", frame)
	}
	down.Store(false)
	if frame := stream.Next(); frame["targets"] != 2.0 {
		t.Fatalf("stream should recover after a failed sample, got %#v", frame)
	}
}

func TestDeleteSeriesIsCriticalAndDefaultsToTheMetric(t *testing.T) {
	for _, r := range New().Routes() {
		if r.ID == rid("series.delete") && !r.Critical {
			t.Fatal("series.delete must be critical")
		}
	}
	for _, f := range deleteSeriesSchema().Groups[0].Fields {
		if f.Key == "match" && f.Default != "${resource.name}" {
			t.Fatalf("match must default to the selected metric, not a catch-all selector: %#v", f)
		}
	}
}
