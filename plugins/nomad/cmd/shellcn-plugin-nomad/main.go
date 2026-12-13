// Command shellcn-plugin-nomad runs the Nomad plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/nomad/internal/nomad"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
