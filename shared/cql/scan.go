package cql

import (
	"maps"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// PageFetch reads one driver page from the given paging state and returns the
// rows with the state that resumes after them.
type PageFetch func(state []byte) ([]plugin.TableRow, []byte, error)

// ScanPages reads one driver page or, when the grid carries a free-text term,
// walks pages forward and keeps the rows that match it. CQL cannot LIKE across
// arbitrary columns without per-column indexes, so the term is applied to the
// rows the scan pulls. The walk stops on the page boundary past limit matches,
// at the end of the table, or once budget rows have been read; the returned
// state resumes it on the next request. Hidden columns are grid helpers rather
// than table data and never match the term.
//
// The statement behind fetch must not carry a CQL LIMIT: a LIMIT exhausts the
// query on its first page and the coordinator stops handing back a paging state.
func ScanPages(fetch PageFetch, state []byte, term string, limit, budget int, hidden ...string) ([]plugin.TableRow, []byte, error) {
	term = strings.TrimSpace(term)
	out := []plugin.TableRow{}
	for scanned := 0; ; {
		page, next, err := fetch(state)
		if err != nil {
			return nil, nil, err
		}
		out = append(out, matchRows(page, term, hidden)...)
		scanned += len(page)
		state = next
		if term == "" || len(state) == 0 || len(out) >= limit || scanned >= budget {
			return out, state, nil
		}
	}
}

func matchRows(rows []plugin.TableRow, term string, hidden []string) []plugin.TableRow {
	if term == "" {
		return rows
	}
	out := make([]plugin.TableRow, 0, len(rows))
	for _, r := range rows {
		data := maps.Clone(r)
		for _, col := range hidden {
			delete(data, col)
		}
		if len(plugin.FilterRows([]plugin.TableRow{data}, term)) == 1 {
			out = append(out, r)
		}
	}
	return out
}
