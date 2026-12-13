package sqldb

import (
	"regexp"
	"strings"
)

// IdentRule validates identifiers against an engine's own grammar, for engines
// whose names the shared IdentifierPattern is too strict or too loose for.
type IdentRule struct {
	Pattern *regexp.Regexp
	// Invalid builds the error for a rejected raw name.
	Invalid func(raw string) error
}

// Safe trims raw and returns it when it matches the rule.
func (r IdentRule) Safe(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if !r.Pattern.MatchString(trimmed) {
		return "", r.Invalid(raw)
	}
	return trimmed, nil
}

// Optional is Safe, except that a blank name is returned as "".
func (r IdentRule) Optional(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	return r.Safe(raw)
}
