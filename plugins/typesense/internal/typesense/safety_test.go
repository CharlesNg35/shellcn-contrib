package typesense

import (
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
		rid("collection.delete"): true,
		rid("document.delete"):   false,
		rid("alias.delete"):      false,
		rid("key.delete"):        false,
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
		rid("collection.delete"): "collection ${resource.name}",
		rid("document.delete"):   "document ${resource.name} in ${resource.namespace}",
		rid("synonym.delete"):    "synonym set ${record.name}",
		rid("override.delete"):   "curation set ${record.name}",
		rid("key.delete"):        "API key ${record.description} (${resource.name})",
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}
