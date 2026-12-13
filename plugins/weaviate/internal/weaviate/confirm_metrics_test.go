package weaviate

import (
	"context"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestCriticalRoutesCoverWideBlastRadiusDeletes(t *testing.T) {
	critical := map[string]bool{rid("collection.delete"): true, rid("objects.delete"): true, rid("tenant.delete"): true}
	for _, r := range Routes() {
		if r.Critical != critical[r.ID] {
			t.Errorf("route %s critical = %v, want %v", r.ID, r.Critical, critical[r.ID])
		}
	}
}

func TestRowActionsResolveFromTheRowAndNameIt(t *testing.T) {
	byID := map[string]plugin.Action{}
	for _, a := range actions() {
		byID[a.ID] = a
	}
	cases := map[string]struct{ collection, target, typed string }{
		rid("tenant.delete"):  {"${record.collection}", "tenant ${record.name} of ${record.collection}", "${record.name}"},
		rid("tenant.update"):  {"${record.collection}", "tenant ${record.name} of ${record.collection}", ""},
		rid("shard.update"):   {"${record.collection}", "shard ${record.name} of ${record.collection}", ""},
		rid("objects.delete"): {"${resource.name}", "matching objects in ${resource.name}", "${resource.name}"},
	}
	for id, want := range cases {
		a := byID[id]
		if a.Params["collection"] != want.collection || a.Target != want.target || a.ConfirmPhrase != want.typed {
			t.Errorf("%s collection/target/phrase = %q/%q/%q, want %q/%q/%q", id,
				a.Params["collection"], a.Target, a.ConfirmPhrase, want.collection, want.target, want.typed)
		}
	}
}

func TestMetricsStreamReportsAnUnknownNodeAsUnavailable(t *testing.T) {
	sess, _ := newTestSession(t, fixtureHandler(t))
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, sess, map[string]string{"node": "ghost"}, nil, nil)
	frame := plugintest.OpenStream(t, rc, metricsStream).Next()
	if frame["metricsAvailable"] != false || frame["message"] != "node ghost is not reporting" || frame["ts"] == nil {
		t.Fatalf("unexpected frame: %#v", frame)
	}
}

func TestMetricsStreamStampsClusterFrames(t *testing.T) {
	sess, _ := newTestSession(t, fixtureHandler(t))
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, sess, nil, nil, nil)
	frame := plugintest.OpenStream(t, rc, metricsStream).Next()
	if frame["nodes"] != float64(1) || frame["ts"] == nil {
		t.Fatalf("unexpected frame: %#v", frame)
	}
}
