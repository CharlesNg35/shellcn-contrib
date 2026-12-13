// Package auditresult maps a route's outcome to the audit result it records.
package auditresult

import (
	"errors"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// For reports allowed for a nil error, denied when any denied predicate
// matches err, and error otherwise.
func For(err error, denied ...func(error) bool) plugin.AuditResult {
	if err == nil {
		return plugin.AuditAllowed
	}
	for _, match := range denied {
		if match(err) {
			return plugin.AuditDenied
		}
	}
	return plugin.AuditError
}

// Is matches errors that wrap any of targets.
func Is(targets ...error) func(error) bool {
	return func(err error) bool {
		for _, target := range targets {
			if errors.Is(err, target) {
				return true
			}
		}
		return false
	}
}

// As matches errors whose tree holds an E.
func As[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}
