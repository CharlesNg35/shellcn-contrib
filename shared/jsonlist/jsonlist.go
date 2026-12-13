// Package jsonlist decodes list responses that arrive either as a bare JSON
// array or wrapped in a paging envelope object.
package jsonlist

import (
	"bytes"
	"encoding/json"
)

// Decode unmarshals data into items when it is a bare array and reports
// bare; otherwise it unmarshals data into envelope.
func Decode[T any](data []byte, items *[]T, envelope any) (bare bool, err error) {
	if trimmed := bytes.TrimLeft(data, " \t\r\n"); len(trimmed) > 0 && trimmed[0] == '[' {
		return true, json.Unmarshal(data, items)
	}
	return false, json.Unmarshal(data, envelope)
}
