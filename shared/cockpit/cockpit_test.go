package cockpit

import (
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestDirectTree(t *testing.T) {
	m := DirectTree(plugin.Manifest{Name: "demo", Category: plugin.CategoryDatabases})
	if m.APIVersion != plugin.CurrentAPIVersion || m.Layout != plugin.LayoutSidebarTree {
		t.Fatalf("manifest = %+v", m)
	}
	if !slices.Equal(m.SupportedTransports, []plugin.Transport{plugin.TransportDirect}) {
		t.Fatalf("transports = %v", m.SupportedTransports)
	}
	if m.Name != "demo" || m.Category != plugin.CategoryDatabases {
		t.Fatalf("plugin fields lost: %+v", m)
	}
}
