// Command shellcn-plugin-minio runs the MinIO plugin.
package main

import (
	"github.com/charlesng35/shellcn/sdk"

	pluginimpl "github.com/charlesng35/shellcn-contrib/plugins/minio/internal/minio"
)

func main() {
	sdk.Serve(pluginimpl.New())
}
