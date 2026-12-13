// Command shellcn-plugin-vault runs the Vault plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/vault/internal/vault"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
