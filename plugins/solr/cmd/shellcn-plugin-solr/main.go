// Command shellcn-plugin-solr runs the Apache Solr plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/solr/internal/solr"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
