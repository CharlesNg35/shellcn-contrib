// Command shellcn-plugin-sqlite runs the SQLite plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/sqlite/internal/sqlite"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
