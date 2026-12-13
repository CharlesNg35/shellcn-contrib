// Command shellcn-plugin-meilisearch runs the Meilisearch plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/meilisearch/internal/meilisearch"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
