// Command shellcn-plugin-etcd runs the etcd plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/etcd/internal/etcd"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
