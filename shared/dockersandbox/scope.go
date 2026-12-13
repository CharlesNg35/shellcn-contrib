package dockersandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

const sandboxDocker = "docker"

// Scope is who a sandbox belongs to: one container and volume set per actor
// and connection.
type Scope struct {
	ConnectionID string
	UserID       string
	ActorScope   string
}

// ParseScope validates the agent transport and sandbox choice of cfg and reads
// the actor and connection the sandbox is scoped to.
func ParseScope(cfg plugin.ConnectConfig, pluginName string) (Scope, error) {
	if cfg.Transport != plugin.TransportAgent {
		return Scope{}, fmt.Errorf("%w: %s requires agent transport", plugin.ErrInvalidInput, pluginName)
	}
	s := Scope{
		ConnectionID: strings.TrimSpace(cfg.ConnectionID),
		UserID:       strings.TrimSpace(cfg.UserID),
		ActorScope:   strings.TrimSpace(cfg.ActorScope),
	}
	sandbox := strings.TrimSpace(cfg.String("sandbox"))
	if sandbox == "" {
		sandbox = sandboxDocker
	}
	if sandbox != sandboxDocker {
		return Scope{}, fmt.Errorf("%w: unsupported sandbox %q", plugin.ErrInvalidInput, sandbox)
	}
	if s.ConnectionID == "" {
		return Scope{}, fmt.Errorf("%w: connection id is required", plugin.ErrInvalidInput)
	}
	if s.ActorScope == "" && s.UserID == "" {
		return Scope{}, fmt.Errorf("%w: actor scope is required", plugin.ErrInvalidInput)
	}
	return s, nil
}

// ContainerName is the stable container name of the scope's sandbox.
func ContainerName(pluginName string, s Scope) string {
	return scopedName(pluginName, s.segment()+"-"+s.connectionSegment(), 32)
}

// VolumeName is the stable name of one of the scope's volumes.
func VolumeName(pluginName string, s Scope, suffix string) string {
	return scopedName(pluginName, s.segment()+"-"+s.connectionSegment()+"-"+suffix, 42)
}

// Labels marks a container as the scope's, merged with extra.
func Labels(pluginName string, s Scope, extra map[string]string) map[string]string {
	labels := map[string]string{
		"shellcn.managed":     "true",
		"shellcn.plugin":      pluginName,
		"shellcn.connection":  labelValue(s.ConnectionID),
		"shellcn.actor_scope": labelValue(s.segment()),
	}
	maps.Copy(labels, extra)
	return labels
}

// SafeName lowercases name to Docker-safe characters, collapsing every other
// run into one dash.
func SafeName(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else if b.Len() == 0 || !strings.HasSuffix(b.String(), "-") {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return "workspace"
	}
	return out
}

func scopedName(pluginName, seed string, limit int) string {
	sum := sha256.Sum256([]byte(seed))
	return "shellcn-" + pluginName + "-" + truncatedName(seed, limit) + "-" + hex.EncodeToString(sum[:])[:12]
}

func truncatedName(name string, limit int) string {
	out := SafeName(name)
	if len(out) <= limit {
		return out
	}
	return strings.Trim(out[:limit], "-_")
}

func labelValue(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	return value
}

func (s Scope) segment() string {
	scope := strings.TrimSpace(s.ActorScope)
	if scope == "" {
		scope = strings.TrimSpace(s.UserID)
	}
	if scope == "" {
		scope = "unknown-actor"
	}
	return SafeName(scope)
}

func (s Scope) connectionSegment() string {
	connectionID := strings.TrimSpace(s.ConnectionID)
	if connectionID == "" {
		connectionID = "unknown-connection"
	}
	return SafeName(connectionID)
}
