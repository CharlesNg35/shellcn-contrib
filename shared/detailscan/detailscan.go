// Package detailscan bounds listings that have to describe rows before paging
// them, because the grid searches or sorts on columns only a per-row describe
// call fills in.
package detailscan

import (
	"slices"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Needed reports whether req searches, or sorts on any field outside carried,
// the columns the bare listing already has.
func Needed(req plugin.PageRequest, carried ...string) bool {
	if req.Search() != "" {
		return true
	}
	for _, key := range req.Sort {
		if key.Field != "" && !slices.Contains(carried, key.Field) {
			return true
		}
	}
	return false
}

// Prefix returns at most limit rows to describe. Past the limit it first
// narrows by search over the carried columns, so a name search still spans
// every row; truncated reports that rows were still cut.
func Prefix[R ~map[string]any](rows []R, search string, limit int) (scan []R, truncated bool) {
	if len(rows) <= limit {
		return rows, false
	}
	rows = plugin.FilterRows(rows, search)
	if len(rows) <= limit {
		return rows, false
	}
	return rows[:limit], true
}
