package sqlplugin

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestViewResourceUsesThePluginRoutes(t *testing.T) {
	params := map[string]string{"name": "${resource.name}"}
	r := ViewResource{Name: "db", Header: "${resource.name}", Params: params, Query: plugin.Panel{Key: "sql"}}.Resource()
	if r.Kind != "view" || r.List.RouteID != "db.views.list" || r.Actions.Row[0] != "db.view.drop" || r.Actions.Detail[0] != "db.view.drop" {
		t.Fatalf("resource = %#v", r)
	}
	tabs := r.Detail.Tabs
	if len(tabs) != 3 || tabs[0].Source.RouteID != "db.view.rows" || tabs[1].Source.RouteID != "db.view.definition" || tabs[2].Key != "sql" {
		t.Fatalf("tabs = %#v", tabs)
	}
	if tabs[0].Source.Params["name"] != "${resource.name}" {
		t.Fatalf("params not carried: %#v", tabs[0].Source.Params)
	}
}
