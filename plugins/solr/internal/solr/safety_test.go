package solr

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
		rid("core.delete"):            true,
		rid("documents.delete_query"): true,
		rid("document.delete"):        false,
		rid("schema.field.delete"):    false,
	} {
		if got := routeByID(id).Critical; got != want {
			t.Errorf("%s critical = %v, want %v", id, got, want)
		}
	}
}

func TestActionTargets(t *testing.T) {
	for id, want := range map[string]string{
		rid("core.delete"):            "collection/core ${resource.name}",
		rid("documents.delete_query"): "matching documents in ${resource.name}",
		rid("document.delete"):        "document ${resource.name} in ${resource.namespace}",
		rid("schema.field.delete"):    "field ${resource.name} in ${resource.namespace}",
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}
