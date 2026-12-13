package dockersandbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	cerrdefs "github.com/containerd/errdefs"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestParseScope(t *testing.T) {
	cases := []struct {
		name string
		cfg  plugin.ConnectConfig
	}{
		{"no transport", plugin.ConnectConfig{ConnectionID: "c1", ActorScope: "u1"}},
		{"direct transport", plugin.ConnectConfig{ConnectionID: "c1", ActorScope: "u1", Transport: plugin.TransportDirect}},
		{"unknown sandbox", plugin.ConnectConfig{ConnectionID: "c1", ActorScope: "u1", Transport: plugin.TransportAgent, Config: map[string]any{"sandbox": "none"}}},
		{"no connection", plugin.ConnectConfig{ActorScope: "u1", Transport: plugin.TransportAgent}},
		{"no actor", plugin.ConnectConfig{ConnectionID: "c1", Transport: plugin.TransportAgent}},
	}
	for _, tc := range cases {
		if _, err := ParseScope(tc.cfg, "demo"); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Errorf("%s: err = %v, want invalid input", tc.name, err)
		}
	}
	_, err := ParseScope(plugin.ConnectConfig{}, "demo")
	if err == nil || !strings.Contains(err.Error(), "demo requires agent transport") {
		t.Errorf("transport error = %v", err)
	}
	s, err := ParseScope(plugin.ConnectConfig{ConnectionID: " c1 ", UserID: " u1 ", Transport: plugin.TransportAgent}, "demo")
	if err != nil || s != (Scope{ConnectionID: "c1", UserID: "u1"}) {
		t.Fatalf("scope = %+v, %v", s, err)
	}
}

func TestNamesAreStableAndScoped(t *testing.T) {
	s := Scope{ActorScope: "user@example.com", ConnectionID: "conn/one"}
	name := ContainerName("demo", s)
	if name != ContainerName("demo", s) || !strings.HasPrefix(name, "shellcn-demo-user-example-com-conn-one-") {
		t.Fatalf("container name = %q", name)
	}
	if ContainerName("demo", Scope{ActorScope: "other", ConnectionID: "conn/one"}) == name {
		t.Fatal("container name must vary by actor")
	}
	if ContainerName("demo", Scope{ActorScope: "user@example.com", ConnectionID: "conn/two"}) == name {
		t.Fatal("container name must vary by connection")
	}
	home, work := VolumeName("demo", s, "home"), VolumeName("demo", s, "workspace")
	if home == work || !strings.HasPrefix(work, "shellcn-demo-user-example-com-conn-one-workspace-") {
		t.Fatalf("volume names = %q, %q", home, work)
	}
	long := ContainerName("demo", Scope{ActorScope: strings.Repeat("a", 80), ConnectionID: "c"})
	if len(long) != len("shellcn-demo-")+32+1+12 {
		t.Fatalf("long container name not truncated: %q", long)
	}
}

func TestSafeName(t *testing.T) {
	for in, want := range map[string]string{"Conn/One": "conn-one", "a@@b": "a-b", "--x--": "x", "": "workspace", "!!": "workspace"} {
		if got := SafeName(in); got != want {
			t.Errorf("SafeName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLabels(t *testing.T) {
	got := Labels("demo", Scope{UserID: "U1"}, map[string]string{"shellcn.purpose": "volumes"})
	want := map[string]string{
		"shellcn.managed":     "true",
		"shellcn.plugin":      "demo",
		"shellcn.connection":  "unknown",
		"shellcn.actor_scope": "u1",
		"shellcn.purpose":     "volumes",
	}
	if len(got) != len(want) {
		t.Fatalf("labels = %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("label %s = %q, want %q", k, got[k], v)
		}
	}
}

func TestNewRequiresAgentNet(t *testing.T) {
	if _, err := New(plugin.ConnectConfig{Transport: plugin.TransportAgent}); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("err = %v, want unavailable", err)
	}
}

func TestDockerErrMapsKinds(t *testing.T) {
	cases := map[error]error{
		cerrdefs.ErrNotFound:        plugin.ErrNotFound,
		cerrdefs.ErrInvalidArgument: plugin.ErrInvalidInput,
		cerrdefs.ErrConflict:        plugin.ErrConflict,
		cerrdefs.ErrUnavailable:     plugin.ErrUnavailable,
	}
	for in, want := range cases {
		if err := dockerErr("act", in); !errors.Is(err, want) || !strings.Contains(err.Error(), "act") {
			t.Errorf("dockerErr(%v) = %v, want %v", in, err, want)
		}
	}
	other := errors.New("boom")
	if err := dockerErr("act", other); !errors.Is(err, other) {
		t.Errorf("unmapped error lost: %v", err)
	}
	if dockerErr("act", nil) != nil {
		t.Error("nil error must stay nil")
	}
}

func TestSandboxCloseRemovesContainerOnce(t *testing.T) {
	removed := 0
	orig := removeContainer
	removeContainer = func(_ context.Context, _ *Runtime, containerID string) error {
		if containerID != "container-123" {
			t.Errorf("removed %q", containerID)
		}
		removed++
		return nil
	}
	t.Cleanup(func() { removeContainer = orig })

	s := &Sandbox{runtime: &Runtime{}, containerID: "container-123"}
	for range 2 {
		if err := s.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
	if removed != 1 {
		t.Fatalf("removed %d times, want 1", removed)
	}
}

func TestSandboxHealthCheck(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/lab" {
			t.Errorf("health path = %q", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	base, _ := url.Parse(srv.URL)
	s := &Sandbox{BaseURL: base, Transport: http.DefaultTransport, app: App{Kind: "notebook", HealthPath: "/lab"}}
	if err := s.HealthCheck(context.Background()); err != nil {
		t.Fatalf("healthy: %v", err)
	}
	status = http.StatusBadGateway
	err := s.HealthCheck(context.Background())
	if !errors.Is(err, plugin.ErrUnavailable) || !strings.Contains(err.Error(), "notebook returned 502") {
		t.Fatalf("unhealthy: %v", err)
	}
}

func TestManifest(t *testing.T) {
	m := Manifest(Spec{Name: "demo", Title: "Demo", Panel: Panel{Key: "app", Path: "/"}})
	if m.Agent == nil || m.Agent.Proxy.Address != AgentSocket || len(m.Agent.Install) != 2 {
		t.Fatalf("agent profile = %+v", m.Agent)
	}
	if !strings.Contains(m.Agent.Install[0].Template, plugin.AgentBinary+"-demo --network host") {
		t.Errorf("docker run template = %q", m.Agent.Install[0].Template)
	}
	if m.Agent.Install[1].Filename != "shellcn-demo-agent.compose.yml" || !strings.Contains(m.Agent.Install[1].Content, "container_name: shellcn-agent-demo\n") {
		t.Errorf("compose artifact = %+v", m.Agent.Install[1])
	}
	cfg, ok := m.Tabs[0].Config.(plugin.WebProxyConfig)
	if !ok || cfg.InlineToolbar == nil || *cfg.InlineToolbar || cfg.Path != "/" {
		t.Fatalf("panel config = %+v", m.Tabs[0].Config)
	}
	if g := SandboxGroup(); g.Fields[0].Default != sandboxDocker {
		t.Errorf("sandbox group = %+v", g)
	}
}
