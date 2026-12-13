// Package paging implements the offset and opaque cursors list routes hand to
// the grid, and pages fully materialized row sets.
package paging

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// ErrInvalidCursor is returned for any cursor this package cannot decode.
var ErrInvalidCursor = fmt.Errorf("%w: invalid cursor", plugin.ErrInvalidInput)

// Offset decodes a bare numeric row-offset cursor; blank means the first row.
func Offset(cursor string) (int, error) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(cursor)
	if err != nil || n < 0 {
		return 0, ErrInvalidCursor
	}
	return n, nil
}

// Token addresses a position in a listing the upstream pages with its own
// continuation token: Offset rows past the page that Token starts.
type Token struct {
	Token  string `json:"t,omitempty"`
	Offset int    `json:"o,omitempty"`
}

// Encode returns the opaque wire form, or "" for the start of the listing.
func (t Token) Encode() string {
	if t.Token == "" && t.Offset <= 0 {
		return ""
	}
	data, err := json.Marshal(t)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

// DecodeToken accepts an encoded Token and, because the grid falls back to a
// numeric offset when it holds no cursor of ours, a bare row offset too.
func DecodeToken(raw string) (Token, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Token{}, nil
	}
	if offset, err := strconv.Atoi(raw); err == nil {
		if offset < 0 {
			return Token{}, ErrInvalidCursor
		}
		return Token{Offset: offset}, nil
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return Token{}, ErrInvalidCursor
	}
	var out Token
	if err := json.Unmarshal(data, &out); err != nil || out.Offset < 0 {
		return Token{}, ErrInvalidCursor
	}
	return out, nil
}

// Rows filters, sorts, and slices a complete row set by the request's page
// parameters, reporting the total.
func Rows[T ~map[string]any](rc *plugin.RequestContext, rows []T) (plugin.Page[T], error) {
	req, err := rc.Page()
	if err != nil {
		return plugin.Page[T]{}, err
	}
	start, err := Offset(req.Cursor)
	if err != nil {
		return plugin.Page[T]{}, err
	}
	rows = plugin.SortRows(plugin.FilterRows(rows, req.Search()), req.Sort)
	start = min(start, len(rows))
	end := min(start+req.Limit, len(rows))
	next := ""
	if end < len(rows) {
		next = strconv.Itoa(end)
	}
	total := len(rows)
	return plugin.Page[T]{Items: rows[start:end], NextCursor: next, Total: &total}, nil
}

// Capped is a page cut from a bounded scan. Truncated and ScanLimit tell the
// grid the listing stopped at the cap rather than at the end of the data.
type Capped[T any] struct {
	plugin.Page[T]
	Truncated bool `json:"truncated,omitempty"`
	ScanLimit int  `json:"scanLimit,omitempty"`
}

// Cap wraps page; when truncated, the total is dropped because it only counts
// the scanned prefix.
func Cap[T any](page plugin.Page[T], truncated bool, scanLimit int) Capped[T] {
	out := Capped[T]{Page: page}
	if truncated {
		out.Total, out.Truncated, out.ScanLimit = nil, true, scanLimit
	}
	return out
}

// CappedRows pages the rows a bounded scan collected; truncated reports that
// the scan stopped at scanLimit.
func CappedRows[T ~map[string]any](rc *plugin.RequestContext, rows []T, truncated bool, scanLimit int) (Capped[T], error) {
	page, err := Rows(rc, rows)
	if err != nil {
		return Capped[T]{}, err
	}
	return Cap(page, truncated, scanLimit), nil
}

// ScanBudget is how many rows a bounded walk reads for this request: limit,
// but never short of the end of the requested page, so a deep page keeps
// walking instead of stopping at the cap with rows the client cannot reach.
func ScanBudget(rc *plugin.RequestContext, limit int) int {
	req, err := rc.Page()
	if err != nil {
		return limit
	}
	offset, err := Offset(req.Cursor)
	if err != nil {
		return limit
	}
	return max(limit, offset+req.Limit+1)
}
