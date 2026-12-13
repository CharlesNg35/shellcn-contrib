package detailscan

import (
	"context"
	"net/url"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func page(t *testing.T, query url.Values) plugin.PageRequest {
	t.Helper()
	req, err := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, query, nil).Page()
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func TestNeeded(t *testing.T) {
	if Needed(page(t, nil), "name") {
		t.Fatal("a bare page needs no describe")
	}
	if Needed(plugin.PageRequest{Sort: []plugin.SortKey{{Field: "name"}}}, "name") {
		t.Fatal("sorting on a carried column needs no describe")
	}
	if !Needed(plugin.PageRequest{Sort: []plugin.SortKey{{Field: "rows"}}}, "name") {
		t.Fatal("sorting on a described column needs a describe")
	}
	if !Needed(page(t, url.Values{"filter": {"x"}}), "name") {
		t.Fatal("a search needs a describe")
	}
}

func TestPrefix(t *testing.T) {
	rows := []plugin.TableRow{{"name": "alpha"}, {"name": "beta"}, {"name": "alps"}}
	if got, cut := Prefix(rows, "", 5); len(got) != 3 || cut {
		t.Fatalf("under limit = %v, %v", got, cut)
	}
	if got, cut := Prefix(rows, "al", 2); len(got) != 2 || cut {
		t.Fatalf("narrowed = %v, %v", got, cut)
	}
	if got, cut := Prefix(rows, "", 2); len(got) != 2 || !cut {
		t.Fatalf("cut = %v, %v", got, cut)
	}
}
