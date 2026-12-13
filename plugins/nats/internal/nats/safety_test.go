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

func TestTLSVerifiesEachServerByItsOwnName(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{
		"urls": "tls://nats-1.example:4222, tls://nats-2.example:4222", "tls_mode": "verify-full",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if opts.TLSConfig == nil || opts.TLSConfig.InsecureSkipVerify || opts.TLSConfig.ServerName != "" {
		t.Fatalf("tls = %+v; each server must be verified under its own name", opts.TLSConfig)
	}
	if serverHost("nats-3.example:4222") != "nats-3.example" {
		t.Fatal("a bare host:port names its host")
	}
}
