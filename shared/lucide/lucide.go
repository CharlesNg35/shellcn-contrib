// Package lucide builds manifest icons from Lucide icon names.
package lucide

import "github.com/charlesng35/shellcn/sdk/plugin"

// Icon returns the Lucide icon with the given name.
func Icon(name string) plugin.Icon {
	return plugin.Icon{Type: plugin.IconLucide, Value: name}
}
