// Package httperr maps an upstream HTTP error status to the plugin sentinel
// error the gateway turns back into a status for the browser.
package httperr

import (
	"fmt"
	"net/http"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var defaults = map[int]error{
	http.StatusBadRequest:          plugin.ErrInvalidInput,
	http.StatusUnprocessableEntity: plugin.ErrInvalidInput,
	http.StatusUnauthorized:        plugin.ErrUnauthorized,
	http.StatusForbidden:           plugin.ErrForbidden,
	http.StatusNotFound:            plugin.ErrNotFound,
	http.StatusConflict:            plugin.ErrConflict,
}

// Mapper names the upstream in unmapped errors and extends or overrides the
// default status table with Codes.
type Mapper struct {
	Service string
	Codes   map[int]error
}

// Error wraps message in the sentinel for status; statuses without one become
// ErrUnavailable naming Service and the status. A blank message falls back to
// the status text.
func (m Mapper) Error(status int, message string) error {
	if message == "" {
		message = http.StatusText(status)
	}
	sentinel, ok := m.Codes[status]
	if !ok {
		sentinel, ok = defaults[status]
	}
	if ok {
		return fmt.Errorf("%w: %s", sentinel, message)
	}
	if m.Service == "" {
		return fmt.Errorf("%w: upstream returned %d: %s", plugin.ErrUnavailable, status, message)
	}
	return fmt.Errorf("%w: %s returned %d: %s", plugin.ErrUnavailable, m.Service, status, message)
}
