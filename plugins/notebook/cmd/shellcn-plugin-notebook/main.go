// Command shellcn-plugin-notebook runs the Notebook plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/notebook/internal/notebook"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
