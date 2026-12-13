// Package cockpit holds the manifest shape shared by direct-connection
// cockpit plugins.
package cockpit

import "github.com/charlesng35/shellcn/sdk/plugin"

// DirectTree completes m as a direct-transport cockpit with a sidebar tree at
// the current API version.
func DirectTree(m plugin.Manifest) plugin.Manifest {
	m.APIVersion = plugin.CurrentAPIVersion
	m.SupportedTransports = []plugin.Transport{plugin.TransportDirect}
	m.Layout = plugin.LayoutSidebarTree
	return m
}
