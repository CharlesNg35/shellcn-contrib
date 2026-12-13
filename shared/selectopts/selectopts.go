// Package selectopts builds select-field options.
package selectopts

import "github.com/charlesng35/shellcn/sdk/plugin"

// Verbatim offers each value labelled as itself.
func Verbatim(values ...string) []plugin.Option {
	options := make([]plugin.Option, 0, len(values))
	for _, v := range values {
		options = append(options, plugin.Option{Label: v, Value: v})
	}
	return options
}
