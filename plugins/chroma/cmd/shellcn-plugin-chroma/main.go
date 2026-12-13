// Command shellcn-plugin-chroma runs the Chroma plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/chroma/internal/chroma"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
