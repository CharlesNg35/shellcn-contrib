// Package configval reads typed values out of decoded connection config and
// request JSON, where numbers arrive as float64 and blanks mean "unset".
package configval

import (
	"fmt"
	"strings"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// String returns v trimmed, or fallback when v is not a string or is blank.
func String(v any, fallback string) string {
	if s, ok := v.(string); ok {
		if s = strings.TrimSpace(s); s != "" {
			return s
		}
	}
	return fallback
}

// Bool returns v when it is a bool, otherwise fallback.
func Bool(v any, fallback bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return fallback
}

// Number returns v as an int when it holds any integer or float kind.
func Number(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

// Int returns v (or fallback when v is not a number) clamped to [low, high];
// a bound of zero or less is not applied.
func Int(v any, fallback, low, high int) int {
	n, ok := Number(v)
	if !ok {
		n = fallback
	}
	if low > 0 && n < low {
		n = low
	}
	if high > 0 && n > high {
		n = high
	}
	return n
}

// IntWithin returns v capped at high, or fallback when v is not a number or
// is below low.
func IntWithin(v any, fallback, low, high int) int {
	n, ok := Number(v)
	if !ok || n < low {
		return fallback
	}
	return min(n, high)
}

// PositiveInt returns v when it is a number above zero, otherwise fallback.
func PositiveInt(v any, fallback int) int {
	if n, ok := Number(v); ok && n > 0 {
		return n
	}
	return fallback
}

// Duration parses a Go duration string; a bare number counts seconds. Values
// that do not parse or are not positive yield fallback.
func Duration(v any, fallback time.Duration) time.Duration {
	switch t := v.(type) {
	case time.Duration:
		if t > 0 {
			return t
		}
	case string:
		if d, err := time.ParseDuration(strings.TrimSpace(t)); err == nil && d > 0 {
			return d
		}
	default:
		if n, ok := Number(t); ok && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	return fallback
}

// List splits a comma-, tab-, or line-separated value into its trimmed,
// non-blank entries.
func List(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == '\t'
	})
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// OptionalDuration parses a non-negative Go duration where blank or "0" means
// none. name and example word the invalid-input errors.
func OptionalDuration(raw, name, example string) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "0" {
		return 0, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be a duration (e.g. %s)", plugin.ErrInvalidInput, name, example)
	}
	if d < 0 {
		return 0, fmt.Errorf("%w: %s cannot be negative", plugin.ErrInvalidInput, name)
	}
	return d, nil
}
