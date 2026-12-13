package auditresult

import (
	"errors"
	"fmt"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type confirmationError struct{}

func (confirmationError) Error() string { return "confirmation required" }

func TestFor(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		denied []func(error) bool
		want   plugin.AuditResult
	}{
		{"nil", nil, nil, plugin.AuditAllowed},
		{"plain error", errors.New("boom"), nil, plugin.AuditError},
		{"typed denial", fmt.Errorf("wrap: %w", confirmationError{}), []func(error) bool{As[confirmationError]}, plugin.AuditDenied},
		{"sentinel denial", fmt.Errorf("%w: no", plugin.ErrForbidden), []func(error) bool{As[confirmationError], Is(plugin.ErrUnauthorized, plugin.ErrForbidden)}, plugin.AuditDenied},
		{"unmatched", plugin.ErrNotFound, []func(error) bool{Is(plugin.ErrForbidden)}, plugin.AuditError},
	}
	for _, tc := range cases {
		if got := For(tc.err, tc.denied...); got != tc.want {
			t.Errorf("%s: For = %q, want %q", tc.name, got, tc.want)
		}
	}
}
