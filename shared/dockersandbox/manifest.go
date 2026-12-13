package dockersandbox

import "github.com/charlesng35/shellcn/sdk/plugin"

// Spec is what differs between sandbox plugins' manifests.
type Spec struct {
	Name         string
	Title        string
	Description  string
	IconSVG      string
	Capabilities []plugin.Capability
	Config       plugin.Schema
	Panel        Panel
}

// Panel is the single web-proxy tab that shows the sandbox app.
type Panel struct {
	Key          string
	Label        string
	Icon         string
	Path         string
	AriaLabel    string
	Instructions string
}

// Manifest is an agent-only, single-tab manifest whose agent forwards the
// host's Docker socket.
func Manifest(s Spec) plugin.Manifest {
	return plugin.Manifest{
		APIVersion:          plugin.CurrentAPIVersion,
		Name:                s.Name,
		Version:             "0.1.0",
		Title:               s.Title,
		Description:         s.Description,
		Icon:                plugin.Icon{Type: plugin.IconSVG, Value: s.IconSVG},
		Category:            plugin.CategoryDevOps,
		Config:              s.Config,
		Capabilities:        s.Capabilities,
		SupportedTransports: []plugin.Transport{plugin.TransportAgent},
		Agent:               agentProfile(s.Name),
		Layout:              plugin.LayoutSingle,
		Tabs:                []plugin.Panel{webProxyPanel(s.Panel)},
	}
}

// SandboxGroup is the config group choosing the sandbox runtime.
func SandboxGroup() plugin.Group {
	return plugin.Group{Name: "Sandbox", Fields: []plugin.Field{
		{Key: "sandbox", Label: "Sandbox", Type: plugin.FieldSelect, Default: sandboxDocker, Help: "Docker is the supported sandbox runtime.", Options: []plugin.Option{
			{Label: "Docker", Value: sandboxDocker},
		}},
	}}
}

func webProxyPanel(p Panel) plugin.Panel {
	inline := false
	return plugin.Panel{
		Key:   p.Key,
		Label: p.Label,
		Icon:  plugin.Icon{Type: plugin.IconLucide, Value: p.Icon},
		Type:  plugin.PanelWebProxy,
		Config: plugin.WebProxyConfig{
			Path:          p.Path,
			InlineToolbar: &inline,
			Capabilities: []plugin.WebProxyCapability{
				plugin.WebProxyCapabilityClipboard,
				plugin.WebProxyCapabilityDownloads,
				plugin.WebProxyCapabilityFullscreen,
			},
			AriaLabel:    p.AriaLabel,
			Instructions: p.Instructions,
		},
	}
}

func agentProfile(name string) *plugin.AgentProfile {
	return &plugin.AgentProfile{
		Proxy: plugin.ProxyTarget{Mode: plugin.AgentUnix, Address: AgentSocket, Risk: plugin.RiskPrivileged, Forward: true},
		Install: []plugin.InstallArtifact{
			{
				Label:      "Docker",
				Kind:       "docker-run",
				ConnectURL: plugin.ArtifactConnectURL{LocalhostHost: "host.docker.internal"},
				Template: "docker run --rm --name " + plugin.AgentBinary + "-" + name + " --network host " +
					"{{if .LocalhostHostRequired}}--add-host={{.LocalhostHost}}:host-gateway {{end}}" +
					`--group-add "$(stat -c '%g' /var/run/docker.sock)" ` +
					"-e SHELLCN_CONNECT_URL={{shellquote .ConnectURL}} " +
					"{{if .Insecure}}-e SHELLCN_INSECURE=1 {{end}}" +
					"-e SHELLCN_ENROLL_TOKEN={{shellquote .Token}} " +
					"-v {{shellquote \"/var/run/docker.sock:/var/docker/docker.sock\"}} " +
					"{{shellquote .Image}}",
			},
			{
				Label:    "Docker Compose",
				Kind:     "docker-compose",
				Filename: "shellcn-" + name + "-agent.compose.yml",
				Content:  composeContent(name),
			},
		},
	}
}

func composeContent(name string) string {
	return `services:
  shellcn-agent:
    image: "{{.Image}}"
    container_name: shellcn-agent-` + name + `
    restart: unless-stopped
    network_mode: host
    security_opt:
      - no-new-privileges:true
    cap_drop:
      - ALL
    read_only: true
    tmpfs:
      - /tmp
    environment:
      SHELLCN_CONNECT_URL: "{{.GatewayConnectURL}}"
      SHELLCN_ENROLL_TOKEN: "{{.Token}}"
{{if .Insecure}}      SHELLCN_INSECURE: "1"
{{end}}    volumes:
      - "/var/run/docker.sock:/var/docker/docker.sock"
`
}
