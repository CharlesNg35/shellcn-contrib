// Command shellcn-plugin-surrealdb runs the SurrealDB plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/surrealdb/internal/surrealdb"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
