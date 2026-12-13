// Command shellcn-plugin-couchdb runs the CouchDB plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/couchdb/internal/couchdb"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
