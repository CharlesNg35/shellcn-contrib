// Package jsontext renders values as JSON text for grid cells and editors.
package jsontext

import (
	"encoding/json"
	"fmt"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Compact returns v as single-line JSON, "" for nil, and its fmt form when it
// cannot be marshalled.
func Compact(v any) string {
	if v == nil {
		return ""
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(data)
}

// Editor returns v indented under "content", the shape a code-editor panel
// loads.
func Editor(v any) (any, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", plugin.ErrUnavailable, err)
	}
	return map[string]any{"content": string(data)}, nil
}
