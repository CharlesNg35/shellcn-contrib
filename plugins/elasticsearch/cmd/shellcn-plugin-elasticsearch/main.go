// Command shellcn-plugin-elasticsearch runs the Elasticsearch plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/elasticsearch/internal/elasticsearch"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
