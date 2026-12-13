package vectorui

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestRecordResource(t *testing.T) {
	r := RecordResource(Records{
		Kind: "vector", Title: "Vectors",
		RouteID:   func(suffix string) string { return "demo." + suffix },
		Params:    func() map[string]string { return map[string]string{"id": "${resource.name}"} },
		Neighbors: plugin.TableConfig{EmptyText: "none"},
	})
	if r.Kind != "vector" || r.List.RouteID != "demo.vectors.list" || r.Actions.Detail[0] != "demo.vector.delete" {
		t.Fatalf("resource = %+v", r)
	}
	tabs := r.Detail.Tabs
	if len(tabs) != 2 || tabs[0].Source.RouteID != "demo.vector.read" || tabs[1].Source.RouteID != "demo.vector.neighbors" || tabs[1].Config.(plugin.TableConfig).EmptyText != "none" {
		t.Fatalf("tabs = %+v", tabs)
	}
}
