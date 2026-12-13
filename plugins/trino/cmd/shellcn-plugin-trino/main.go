// Command shellcn-plugin-trino runs the Trino plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/trino/internal/trino"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
