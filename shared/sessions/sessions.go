// Package sessions resolves a route's plugin.Session to the plugin's own type.
package sessions

import "github.com/charlesng35/shellcn/sdk/plugin"

// As returns sess as T. Route handlers receive the core's borrowed handle, so
// the live session behind its Session() accessor is checked too. missing is
// returned when neither holds a T; otherwise each check runs in order and the
// first failure is returned.
func As[T any](sess plugin.Session, missing error, checks ...func(T) error) (T, error) {
	s, ok := sess.(T)
	if !ok {
		if h, wrapped := sess.(interface{ Session() plugin.Session }); wrapped {
			s, ok = h.Session().(T)
		}
	}
	if !ok {
		var zero T
		return zero, missing
	}
	for _, check := range checks {
		if err := check(s); err != nil {
			var zero T
			return zero, err
		}
	}
	return s, nil
}
