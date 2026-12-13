package cql

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Int reads a whole number from a JSON value, a driver value, or its text.
func Int(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		if x != float64(int(x)) {
			return 0, false
		}
		return int(x), true
	case json.Number:
		i, err := x.Int64()
		return int(i), err == nil
	default:
		i, err := strconv.Atoi(fmt.Sprint(x))
		return i, err == nil
	}
}

// Strings reads a list cell: a string or any slice, or the space separated
// text of anything else.
func Strings(value any) []string {
	switch v := value.(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			out = append(out, fmt.Sprint(item))
		}
		return out
	default:
		raw := strings.Trim(fmt.Sprint(value), "[]")
		if raw == "" || raw == "<nil>" {
			return nil
		}
		return strings.Fields(raw)
	}
}

// TypeFields renders parallel name and type lists as "name type, ...".
func TypeFields(names, types any) string {
	nameList := Strings(names)
	typeList := Strings(types)
	count := max(len(nameList), len(typeList))
	parts := make([]string, 0, count)
	for i := range count {
		name, typ := "", ""
		if i < len(nameList) {
			name = nameList[i]
		}
		if i < len(typeList) {
			typ = typeList[i]
		}
		if name == "" {
			parts = append(parts, typ)
		} else {
			parts = append(parts, name+" "+typ)
		}
	}
	return strings.Join(parts, ", ")
}

// EncodePageState turns a driver paging state into an opaque grid cursor.
func EncodePageState(state []byte) string {
	if len(state) == 0 {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(state)
}

// DecodePageState reverses EncodePageState; a blank cursor is the first page.
func DecodePageState(raw string) ([]byte, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	state, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid cursor", plugin.ErrInvalidInput)
	}
	return state, nil
}
