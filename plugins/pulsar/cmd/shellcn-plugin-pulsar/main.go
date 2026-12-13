// Command shellcn-plugin-pulsar runs the Pulsar plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/pulsar/internal/pulsar"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
