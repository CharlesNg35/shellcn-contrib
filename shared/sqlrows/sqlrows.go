// Package sqlrows post-processes listing and data-grid rows: row keys for the
// editable grid, foreign-key links, redaction, and in-memory paging.
package sqlrows

import (
	"fmt"
	"maps"
	"slices"

	"github.com/charlesng35/shellcn-contrib/shared/paging"
	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// KeyField holds the identifying column values the editable grid echoes back
// for an update or delete.
const KeyField = "_key"

// LinksField holds a row's foreign-key targets.
const LinksField = "_links"

// AttachKeys tags each row with its key columns. Nothing is attached without a
// key, or when a key column is redacted, so a masked value never ships raw
// inside the key and the grid stays read-only.
func AttachKeys(rows []plugin.TableRow, key, patterns []string) {
	if len(key) == 0 || sqldb.AnyColumnRedacted(key, patterns) {
		return
	}
	for _, r := range rows {
		k := make(map[string]any, len(key))
		for _, col := range key {
			k[col] = r[col]
		}
		r[KeyField] = k
	}
}

// AttachLinks gives every row the table's foreign-key targets.
func AttachLinks(rows []plugin.TableRow, links map[string]plugin.ResourceIdentity) {
	if len(links) == 0 {
		return
	}
	for _, r := range rows {
		r[LinksField] = links
	}
}

// Redact masks every non-nil cell whose column matches patterns. The row key
// is left alone: AttachKeys never builds one from a redacted column.
func Redact(rows []plugin.TableRow, patterns []string) {
	for _, r := range rows {
		for column, value := range r {
			if column != KeyField && value != nil && sqldb.RedactColumn(column, patterns) {
				r[column] = sqldb.RedactedValue
			}
		}
	}
}

// Page filters, sorts and slices rows by the request's page parameters. A
// truncated listing omits Total so the grid never shows a count it knows is
// short.
func Page(rc *plugin.RequestContext, rows []plugin.TableRow, truncated bool) (plugin.Page[plugin.TableRow], error) {
	page, err := paging.Rows(rc, rows)
	if err != nil {
		return plugin.Page[plugin.TableRow]{}, err
	}
	if truncated {
		page.Total = nil
	}
	return page, nil
}

// AnnotateColumns stamps each column-listing row with scope and marks key,
// redacted, and locked columns read-only for the grid's column editors.
func AnnotateColumns(rows []plugin.TableRow, scope map[string]any, key, patterns []string, locked func(plugin.TableRow) bool) {
	for _, r := range rows {
		maps.Copy(r, scope)
		name := fmt.Sprint(r["name"])
		readOnly := slices.Contains(key, name) || (locked != nil && locked(r)) || sqldb.RedactColumn(name, patterns)
		sqldb.AnnotateTableColumn(r, fmt.Sprint(r["type"]), readOnly)
	}
}

// Strings returns each row's key cell as text.
func Strings(rows []plugin.TableRow, key string) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, fmt.Sprint(r[key]))
	}
	return out
}

// First returns the first row, or plugin.ErrNotFound when there is none.
func First(rows []plugin.TableRow, err error) (plugin.TableRow, error) {
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, plugin.ErrNotFound
	}
	return rows[0], nil
}
