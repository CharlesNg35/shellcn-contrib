package lucide

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestIcon(t *testing.T) {
	if got := Icon("database"); got != (plugin.Icon{Type: plugin.IconLucide, Value: "database"}) {
		t.Fatalf("Icon = %#v", got)
	}
}
