// Command shellcn-plugin-kafka runs the Kafka plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/kafka/internal/kafka"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
