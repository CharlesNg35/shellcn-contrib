package pinecone

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestDataPlaneClientsVerifyTheirOwnHost(t *testing.T) {
	opts, err := parseOptions(plugin.ConnectConfig{Config: map[string]any{"auth": "api_key", "api_key": "k"}})
	if err != nil {
		t.Fatal(err)
	}
	if opts.TLSConfig == nil || opts.TLSConfig.ServerName != "api.pinecone.io" {
		t.Fatalf("control plane tls = %+v", opts.TLSConfig)
	}
	bound := tlsFor(opts.TLSConfig, "https://idx-abc.svc.us-east-1.pinecone.io")
	if bound.ServerName != "idx-abc.svc.us-east-1.pinecone.io" || opts.TLSConfig.ServerName != "api.pinecone.io" {
		t.Fatalf("data plane name = %q, control plane name = %q", bound.ServerName, opts.TLSConfig.ServerName)
	}
	if tlsFor(nil, "https://h") != nil {
		t.Fatal("plaintext stays plaintext")
	}
}
