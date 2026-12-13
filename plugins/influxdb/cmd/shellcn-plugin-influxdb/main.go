// Command shellcn-plugin-influxdb runs the InfluxDB plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/influxdb/internal/influxdb"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
