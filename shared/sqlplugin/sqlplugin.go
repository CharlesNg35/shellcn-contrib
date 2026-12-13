// Package sqlplugin assembles the manifest of a SQL database cockpit plugin:
// a sidebar tree over the database's objects plus a query editor stream.
package sqlplugin

import "github.com/charlesng35/shellcn/sdk/plugin"

// Database describes a SQL database plugin.
type Database struct {
	Name string
	// Version is the plugin's own release version; each plugin is tagged
	// and released on its own.
	Version         string
	Title           string
	Description     string
	Icon            plugin.Icon
	Config          plugin.Schema
	CredentialKinds []plugin.CredentialKindInfo
	Capabilities    []plugin.Capability
	Tree            []plugin.TreeGroup
	Resources       []plugin.ResourceType
	Actions         []plugin.Action
	// Streams follow the "<name>.query" editor stream every plugin has.
	Streams []plugin.Stream
}

// Manifest returns the plugin manifest for d.
func (d Database) Manifest() plugin.Manifest {
	query := d.Name + ".query"
	return plugin.Manifest{
		APIVersion:          plugin.CurrentAPIVersion,
		Name:                d.Name,
		Version:             d.Version,
		Title:               d.Title,
		Description:         d.Description,
		Icon:                d.Icon,
		Category:            plugin.CategoryDatabases,
		Config:              d.Config,
		CredentialKinds:     d.CredentialKinds,
		Capabilities:        d.Capabilities,
		SupportedTransports: []plugin.Transport{plugin.TransportDirect},
		Layout:              plugin.LayoutSidebarTree,
		Tree:                d.Tree,
		Resources:           d.Resources,
		Actions:             d.Actions,
		Streams:             append([]plugin.Stream{{ID: query, Kind: plugin.StreamQuery, RouteID: query}}, d.Streams...),
	}
}
