package rabbitmq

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
		"rabbitmq.queue.purge":     true,
		"rabbitmq.queue.delete":    true,
		"rabbitmq.exchange.delete": true,
		"rabbitmq.binding.delete":  false,
	} {
		if got := routeByID(id).Critical; got != want {
			t.Errorf("%s critical = %v, want %v", id, got, want)
		}
	}
}

func TestActionTargets(t *testing.T) {
	for id, want := range map[string]string{
		"rabbitmq.queue.purge":     queueTarget,
		"rabbitmq.queue.delete":    queueTarget,
		"rabbitmq.exchange.delete": exchangeTarget,
		"rabbitmq.binding.delete":  bindingTarget,
	} {
		if got := actionByID(id).Target; got != want {
			t.Errorf("%s target = %q, want %q", id, got, want)
		}
	}
}
