// Command shellcn-plugin-weaviate runs the Weaviate plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/weaviate/internal/weaviate"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
