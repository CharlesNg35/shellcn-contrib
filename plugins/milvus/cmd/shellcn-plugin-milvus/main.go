// Command shellcn-plugin-milvus runs the Milvus plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/milvus/internal/milvus"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
