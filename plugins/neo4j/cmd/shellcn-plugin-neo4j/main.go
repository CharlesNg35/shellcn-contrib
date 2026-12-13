// Command shellcn-plugin-neo4j runs the Neo4j plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/neo4j/internal/neo4j"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
