// Package reqparam reads route parameters that a client may send either in
// the path or, from generic panels, as a "p."-prefixed query value.
package reqparam

import (
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Value returns the trimmed path parameter name, falling back to the
// "p.<name>" query value.
func Value(rc *plugin.RequestContext, name string) string {
	if v := strings.TrimSpace(rc.Param(name)); v != "" {
		return v
	}
	return strings.TrimSpace(rc.Query().Get("p." + name))
}
