package qdrant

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
		rid("alias.delete"):      false,
		rid("point.delete"):      false,
	} {
		if got := routeByID(id).Critical; got != want {
			t.Errorf("%s critical = %v, want %v", id, got, want)
		}
	}
}

func TestActionTargets(t *testing.T) {
	for id, want := range map[string]string{
		rid("collection.delete"): "collection ${resource.name}",
		rid("point.delete"):      "point ${resource.name} in ${resource.namespace}",
		rid("alias.delete"):      "alias ${record.alias_name} of ${record.collection_name}",
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}
