// Package publicerr words a console's errors for the client: typed errors
// read as they are, anything else only as its status and a ref.
package publicerr

import (
	"maps"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Audited is the client message for err and params carrying the ref that
// message names, so the audit row the ref points to can be found.
func Audited(err error, params map[string]string) (string, map[string]string) {
	message, ref := plugin.PublicError(err, nil)
	if ref == "" {
		return message, params
	}
	out := make(map[string]string, len(params)+1)
	maps.Copy(out, params)
	out["ref"] = ref
	return message, out
}

// Message is the client message for an error that is not audited.
func Message(err error) string {
	message, _ := plugin.PublicError(err, nil)
	return message
}
