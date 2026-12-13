// Command shellcn-plugin-loki runs the Grafana Loki plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/loki/internal/loki"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
