package sqlconfig

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestServerGroup(t *testing.T) {
	g := ServerGroup("db.example", 5432, plugin.Field{Key: "database"})
	if g.Name != "Server" || len(g.Fields) != 3 {
		t.Fatalf("unexpected group: %#v", g)
	}
	if g.Fields[0].Placeholder != "db.example" || g.Fields[1].Default != 5432 || g.Fields[2].Key != "database" {
		t.Fatalf("unexpected fields: %#v", g.Fields)
	}
}
