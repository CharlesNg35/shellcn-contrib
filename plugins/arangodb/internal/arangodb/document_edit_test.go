package arangodb

import (
	"regexp"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

var recordToken = regexp.MustCompile(`\$\{([^}]*)\}`)

func TestDocumentEditResolvesFromTheRowAlone(t *testing.T) {
	rows := []row{{"_key": "alice", "_id": "people/alice", "name": "Alice"}}
	withRowScope(rows, "shop", "people")

	var params, save map[string]string
	for _, a := range New().Manifest().Actions {
		if a.ID == rid("document.edit") {
			params, save = a.Params, a.Config.(plugin.CodeEditorConfig).SaveParams
		}
	}
	if params == nil || save == nil {
		t.Fatal("document.edit action or its save params missing")
	}
	want := map[string]string{"database": "shop", "collection": "people", "key": "alice"}
	for name, params := range map[string]map[string]string{"params": params, "save": save} {
		for key, tmpl := range params {
			if strings.Contains(tmpl, "${resource.") {
				t.Fatalf("%s %q uses ${resource.*}, which a row action never has", name, key)
			}
			got := recordToken.ReplaceAllStringFunc(tmpl, func(m string) string {
				field := strings.TrimPrefix(recordToken.FindStringSubmatch(m)[1], "record.")
				v, _ := rows[0][field].(string)
				return v
			})
			if got != want[key] {
				t.Fatalf("%s %q = %q, want %q", name, key, got, want[key])
			}
		}
	}
}

func TestRowScopeNeverOverwritesDocumentAttributes(t *testing.T) {
	rows := []row{{"_key": "x", "_database": "mine"}}
	withRowScope(rows, "shop", "people")
	if rows[0]["_database"] != "mine" || rows[0][rowScopedField] != nil {
		t.Fatalf("document attributes were overwritten: %#v", rows[0])
	}
}
