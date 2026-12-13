package nats

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func routeByID(id string) plugin.Route {
	for _, r := range routes() {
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
		"nats.stream.purge":    true,
		"nats.stream.delete":   true,
		"nats.consumer.delete": false,
		"nats.message.delete":  false,
	} {
		if got := routeByID(id).Critical; got != want {
			t.Errorf("%s critical = %v, want %v", id, got, want)
		}
	}
}

func TestActionTargets(t *testing.T) {
	for id, want := range map[string]string{
		"nats.stream.purge":    "stream ${resource.name}",
		"nats.stream.delete":   "stream ${resource.name}",
		"nats.consumer.delete": "consumer ${resource.name} on ${resource.namespace}",
		"nats.message.delete":  "message ${record.sequence} in ${record.stream}",
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}
