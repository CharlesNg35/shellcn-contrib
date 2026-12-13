// Command shellcn-plugin-cockroachdb runs the CockroachDB plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/cockroachdb/internal/cockroachdb"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
