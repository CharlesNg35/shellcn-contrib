package sqldb

import "github.com/charlesng35/shellcn/sdk/plugin"

// CappedGraph is an ERD that may have stopped at a size cap; the embedded
// payload keeps the (nodes, edges) wire contract.
type CappedGraph struct {
	GraphPayload
	Truncated bool `json:"truncated,omitempty"`
}

// GraphFromRows builds the ERD from introspection rows aliased to the standard
// column and foreign key names.
func GraphFromRows(columns, fks []plugin.TableRow, truncated bool) CappedGraph {
	cols := make([]TableColumn, 0, len(columns))
	for _, r := range columns {
		cols = append(cols, TableColumnFromRow(r))
	}
	keys := make([]ForeignKey, 0, len(fks))
	for _, r := range fks {
		keys = append(keys, ForeignKeyFromRow(r))
	}
	return CappedGraph{GraphPayload: RelationGraph(cols, keys), Truncated: truncated}
}
