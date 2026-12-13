// Package manifestbase builds manifest values that plugins declare alike.
package manifestbase

import "github.com/charlesng35/shellcn/sdk/plugin"

// SVG is an inline SVG icon.
func SVG(svg string) plugin.Icon {
	return plugin.Icon{Type: plugin.IconSVG, Value: svg}
}

// Stream declares a stream of kind served by the route with the same id.
func Stream(kind plugin.StreamKind, id string) plugin.Stream {
	return plugin.Stream{ID: id, Kind: kind, RouteID: id}
}
