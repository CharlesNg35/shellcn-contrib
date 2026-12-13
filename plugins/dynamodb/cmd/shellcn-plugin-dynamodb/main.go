// Command shellcn-plugin-dynamodb runs the DynamoDB plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/dynamodb/internal/dynamodb"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
