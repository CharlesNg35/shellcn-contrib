// Command shellcn-plugin-nats runs the NATS plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/nats/internal/nats"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
