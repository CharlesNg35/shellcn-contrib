// Package sqlpage pages listings an engine serves with LIMIT/OFFSET: an opaque
// offset cursor, the one-row probe that decides whether a next page exists,
// and predicate composition for the pushed-down filter.
package sqlpage

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Cursor is the version prefix of an opaque offset cursor, so a cursor from
// another encoding is rejected instead of decoding to the wrong offset.
type Cursor string

// Encode hides offset behind an opaque token so the client cannot treat it as
// a row count.
func (c Cursor) Encode(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte(string(c) + strconv.Itoa(offset)))
}

// Offset decodes an emitted cursor. A bare non-negative integer is accepted
// too, because the grid falls back to numeric offsets when it holds no cursor.
func (c Cursor) Offset(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	if n, err := strconv.Atoi(raw); err == nil {
		if n < 0 {
			return 0, errInvalid()
		}
		return n, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return 0, errInvalid()
	}
	digits, ok := strings.CutPrefix(string(decoded), string(c))
	if !ok || digits == "" {
		return 0, errInvalid()
	}
	n, err := strconv.Atoi(digits)
	if err != nil || n < 0 {
		return 0, errInvalid()
	}
	return n, nil
}

func errInvalid() error {
	return fmt.Errorf("%w: cursor is not a valid page cursor", plugin.ErrInvalidInput)
}

// Page cuts rows read with LIMIT limit+1 at offset down to limit, emitting a
// next cursor only when the probe row proved more data exists.
func (c Cursor) Page(rows []plugin.TableRow, offset, limit int) plugin.Page[plugin.TableRow] {
	if len(rows) > limit {
		return plugin.Page[plugin.TableRow]{Items: rows[:limit], NextCursor: c.Encode(offset + limit)}
	}
	return plugin.Page[plugin.TableRow]{Items: rows}
}

// And joins two predicates, parenthesizing where so an OR inside it cannot
// swallow clause. Either side may be empty.
func And(where, clause string) string {
	switch {
	case where == "":
		return clause
	case clause == "":
		return where
	default:
		return "(" + where + ") AND " + clause
	}
}
