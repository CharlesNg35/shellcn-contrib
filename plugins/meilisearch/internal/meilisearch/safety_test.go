package meilisearch

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func routeByID(id string) plugin.Route {
	for _, r := range Routes() {
		if r.ID == id {
			return r
		}
	}
	return plugin.Route{}
}

func actionByID(id string) plugin.Action {
	for _, a := range actions() {
		if a.ID == id {
			return a
		}
	}
	return plugin.Action{}
}

func TestCriticalRoutes(t *testing.T) {
	for id, want := range map[string]bool{
		rid("index.delete"):         true,
		rid("documents.delete_all"): true,
		rid("document.delete"):      false,
		rid("task.delete"):          false,
		rid("key.delete"):           false,
	} {
		if got := routeByID(id).Critical; got != want {
			t.Errorf("%s critical = %v, want %v", id, got, want)
		}
	}
	if r := routeByID(rid("key.create")); r.Risk != plugin.RiskPrivileged {
		t.Errorf("key.create risk = %q, want privileged", r.Risk)
	}
}

func TestActionTargets(t *testing.T) {
	for id, want := range map[string]string{
		rid("index.delete"):         "index ${resource.name}",
		rid("documents.delete_all"): "all documents in ${resource.name}",
		rid("document.delete"):      "document ${resource.name} in ${resource.namespace}",
		rid("key.delete"):           "API key ${record.name} (${resource.name})",
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}

func TestKeyValueIsRedactedWithReveal(t *testing.T) {
	for _, id := range []string{rid("keys.list"), rid("key.read")} {
		if !slices.Contains(routeByID(id).Redact, "key") {
			t.Errorf("%s must redact key", id)
		}
	}
	reveal := routeByID(rid("key.reveal"))
	if !reveal.RevealsSecret || reveal.Risk != plugin.RiskPrivileged || reveal.Method != plugin.MethodGet {
		t.Fatalf("key.reveal = %+v", reveal)
	}
	found := false
	for _, section := range keyDetailConfig().Sections {
		for _, f := range section.Fields {
			if f.Key == "key" {
				found = f.Redacted && f.Reveal == rid("key.reveal")
			}
		}
	}
	if !found {
		t.Fatal("key detail must render the key redacted with a reveal route")
	}
}

func TestRevealKeyReturnsValue(t *testing.T) {
	s, closeSrv := newMockSession(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/keys/6062abda-a5aa-4414-ac91-ecd7944c0f8d" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"uid":"6062abda-a5aa-4414-ac91-ecd7944c0f8d","key":"secret-value"}`))
	})
	defer closeSrv()
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, s, map[string]string{"key": "6062abda-a5aa-4414-ac91-ecd7944c0f8d"}, url.Values{}, nil)
	res, err := revealKey(rc)
	if err != nil {
		t.Fatalf("revealKey: %v", err)
	}
	if got := res.(row)["value"]; got != "secret-value" {
		t.Fatalf("value = %v", got)
	}
}
