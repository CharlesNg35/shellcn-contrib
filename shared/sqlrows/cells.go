package sqlrows

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Text renders a cell as text, with SQL NULL as "".
func Text(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

// Float reads a numeric cell whatever Go type the driver chose, including a
// DECIMAL scanned as text; anything unparseable reads as 0.
func Float(v any) float64 {
	switch n := v.(type) {
	case nil:
		return 0
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(v)), 64)
	if err != nil {
		return 0
	}
	return parsed
}

// Writable refuses a row mutation that names a column outside known (when
// known is non-nil) or one that is redacted: the grid only ever showed a
// redacted column's mask, so writing it back would store the mask over the
// real value.
func Writable(values map[string]any, patterns, known []string) error {
	for column := range values {
		if known != nil && !slices.Contains(known, column) {
			return fmt.Errorf("%w: unknown column %q", plugin.ErrInvalidInput, column)
		}
		if sqldb.RedactColumn(column, patterns) {
			return fmt.Errorf("%w: column %q is redacted and cannot be written", plugin.ErrForbidden, column)
		}
	}
	return nil
}
