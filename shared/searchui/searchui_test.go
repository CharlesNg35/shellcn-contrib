package searchui

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestDocuments(t *testing.T) {
	r := Documents(DocumentResource{
		RouteID:      func(suffix string) string { return "demo." + suffix },
		Params:       func() map[string]string { return map[string]string{"id": "${resource.name}"} },
		SaveMethod:   plugin.MethodPatch,
		RefreshField: "content",
	})
	if r.Kind != "document" || r.List.RouteID != "demo.documents.list" || r.Actions.Row[0] != "demo.document.delete" {
		t.Fatalf("resource = %+v", r)
	}
	editor, ok := r.Detail.Tabs[1].Config.(plugin.CodeEditorConfig)
	if !ok || editor.SaveRouteID != "demo.document.update" || editor.SaveMethod != plugin.MethodPatch || editor.RefreshField != "content" || editor.SaveParams["id"] == "" {
		t.Fatalf("editor = %+v", r.Detail.Tabs[1].Config)
	}
}
