// Package readonly guards write routes on connections configured read-only.
package readonly

import (
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ErrReadOnly is the forbidden error every blocked write reports.
var ErrReadOnly = fmt.Errorf("%w: connection is read-only", plugin.ErrForbidden)

// Check returns ErrReadOnly when the connection is read-only.
func Check(readOnly bool) error {
	if readOnly {
		return ErrReadOnly
	}
	return nil
}
