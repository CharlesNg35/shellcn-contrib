package sqlplugin

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestManifest(t *testing.T) {
	m := Database{Name: "x", Version: "1.2.3", Title: "X", Streams: []plugin.Stream{{ID: "x.metrics"}}}.Manifest()
	if m.Version != "1.2.3" || m.Category != plugin.CategoryDatabases || m.Layout != plugin.LayoutSidebarTree || len(m.Streams) != 2 || m.Streams[0].RouteID != "x.query" || m.Streams[1].ID != "x.metrics" {
		t.Fatalf("manifest %+v", m)
	}
}

func TestPanels(t *testing.T) {
	ed := QueryEditor("x", "SELECT 1")
	if ed.CancelRouteID != "x.query.cancel" || ed.CompletionRouteID != "x.completion" || ed.InitialQuery != "SELECT 1" {
		t.Fatalf("editor %+v", ed)
	}
	p := QueryPanel("query", "x", nil, ed)
	if p.Source.RouteID != "x.query" || p.Source.Method != plugin.MethodWS || p.Type != plugin.PanelQueryEditor {
		t.Fatalf("panel %+v", p)
	}
	g := DataGrid("x", map[string]string{"t": "1"})
	if !g.Editable || g.Insert.RouteID != "x.table.row.insert" || g.ColumnsSource.Params["t"] != "1" {
		t.Fatalf("grid %+v", g)
	}
}

func TestObjectResource(t *testing.T) {
	r := ObjectResource{Kind: "k", List: "x.k.list", Overview: "x.k.overview", Row: []string{"x.k.drop"}}.Resource()
	tab := r.Detail.Tabs[0]
	if r.List.RouteID != "x.k.list" || r.Detail.Header.Title != "${resource.name}" || tab.Source.RouteID != "x.k.overview" || tab.Source.Params["id"] != "${resource.uid}" || r.Actions.Row[0] != "x.k.drop" {
		t.Fatalf("resource %+v", r)
	}
	if s := ColumnSchema("TEXT", true); s.Groups[0].Fields[1].Default != "TEXT" || s.Groups[0].Fields[2].Default != true {
		t.Fatalf("column schema %+v", s)
	}
}

func TestForms(t *testing.T) {
	cols := &plugin.DataSource{RouteID: "x.table.columns"}
	index := IndexSchema(cols)
	if len(index.Groups) != 1 || index.Groups[0].Name != "Index" || index.Groups[0].Fields[1].OptionsSource != cols {
		t.Fatalf("IndexSchema = %#v", index)
	}
	constraint := ConstraintSchema(cols, ConstraintHelp{Check: "c"})
	if f := constraint.Groups[0].Fields; len(f) != 6 || f[3].Help != "c" || f[2].OptionsSource != cols {
		t.Fatalf("ConstraintSchema = %#v", constraint)
	}
}
