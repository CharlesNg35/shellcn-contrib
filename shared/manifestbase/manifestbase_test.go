package manifestbase

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestSVGAndStream(t *testing.T) {
	if got := SVG("<svg/>"); got != (plugin.Icon{Type: plugin.IconSVG, Value: "<svg/>"}) {
		t.Fatalf("icon = %+v", got)
	}
	if got := Stream(plugin.StreamQuery, "x.query"); got != (plugin.Stream{ID: "x.query", Kind: plugin.StreamQuery, RouteID: "x.query"}) {
		t.Fatalf("stream = %+v", got)
	}
}
