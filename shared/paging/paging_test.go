package paging

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type row = plugin.TableRow

func pageRC(query url.Values) *plugin.RequestContext {
	return plugin.NewRequestContext(context.Background(), plugin.User{ID: "u1"}, nil, nil, query, nil)
}

func TestOffset(t *testing.T) {
	for raw, want := range map[string]int{"": 0, " ": 0, "0": 0, "25": 25, " 7 ": 7} {
		got, err := Offset(raw)
		if err != nil || got != want {
			t.Errorf("Offset(%q) = %d, %v", raw, got, err)
		}
	}
	for _, raw := range []string{"-1", "abc", "1.5"} {
		if _, err := Offset(raw); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Errorf("Offset(%q) err = %v", raw, err)
		}
	}
}

func TestTokenRoundTrip(t *testing.T) {
	if (Token{}).Encode() != "" {
		t.Fatal("the first page has no cursor")
	}
	want := Token{Token: "abc", Offset: 3}
	got, err := DecodeToken(want.Encode())
	if err != nil || got != want {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
	offsetOnly, err := DecodeToken(Token{Offset: 4}.Encode())
	if err != nil || offsetOnly != (Token{Offset: 4}) {
		t.Fatalf("offset-only round trip = %+v, %v", offsetOnly, err)
	}
}

func TestDecodeTokenAcceptsBareOffset(t *testing.T) {
	got, err := DecodeToken(" 12 ")
	if err != nil || got != (Token{Offset: 12}) {
		t.Fatalf("DecodeToken = %+v, %v", got, err)
	}
	for _, raw := range []string{"-2", "!!", "bm90LWpzb24"} {
		if _, err := DecodeToken(raw); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("DecodeToken(%q) err = %v", raw, err)
		}
	}
}

func TestRowsSorts(t *testing.T) {
	rows := []row{{"name": "orders", "n": 3}, {"name": "events", "n": 1}, {"name": "Alerts", "n": 2}}
	asc, _ := Rows(pageRC(url.Values{"sort": {"name"}}), rows)
	if asc.Items[0]["name"] != "Alerts" || asc.Items[2]["name"] != "orders" {
		t.Fatalf("name asc = %v", asc.Items)
	}
	desc, _ := Rows(pageRC(url.Values{"sort": {"-n"}}), rows)
	if desc.Items[0]["n"] != 3 || desc.Items[2]["n"] != 1 {
		t.Fatalf("numeric desc = %v", desc.Items)
	}
}

func TestRowsFiltersAndSlices(t *testing.T) {
	rows := []row{{"name": "orders"}, {"name": "events"}, {"name": "order-dlq"}}
	page, err := Rows(pageRC(url.Values{"filter": {"order"}}), rows)
	if err != nil || len(page.Items) != 2 || *page.Total != 2 {
		t.Fatalf("filtered page = %+v, %v", page, err)
	}
	first, _ := Rows(pageRC(url.Values{"limit": {"2"}}), rows)
	if len(first.Items) != 2 || first.NextCursor != "2" || *first.Total != 3 {
		t.Fatalf("first page = %+v", first)
	}
	last, _ := Rows(pageRC(url.Values{"limit": {"2"}, "cursor": {"2"}}), rows)
	if len(last.Items) != 1 || last.NextCursor != "" {
		t.Fatalf("last page = %+v", last)
	}
	past, _ := Rows(pageRC(url.Values{"cursor": {"9"}}), rows)
	if len(past.Items) != 0 {
		t.Fatalf("past the end = %+v", past)
	}
	if _, err := Rows(pageRC(url.Values{"cursor": {"x"}}), rows); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("bad cursor err = %v", err)
	}
}

func TestCap(t *testing.T) {
	total := 4
	page := plugin.Page[row]{Items: []row{{}}, Total: &total}
	if whole := Cap(page, false, 10); whole.Total == nil || whole.Truncated {
		t.Fatalf("whole = %+v", whole)
	}
	capped := Cap(page, true, 10)
	if capped.Total != nil || !capped.Truncated || capped.ScanLimit != 10 {
		t.Fatalf("capped = %+v", capped)
	}
}

func TestCappedRows(t *testing.T) {
	rows := []row{{"name": "a"}, {"name": "b"}}
	page, err := CappedRows(pageRC(nil), rows, true, 2)
	if err != nil || len(page.Items) != 2 || page.Total != nil || !page.Truncated || page.ScanLimit != 2 {
		t.Fatalf("capped rows = %+v, %v", page, err)
	}
	if _, err := CappedRows(pageRC(url.Values{"cursor": {"-1"}}), rows, false, 2); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("bad cursor err = %v", err)
	}
}

func TestScanBudget(t *testing.T) {
	cases := []struct {
		query url.Values
		want  int
	}{
		{url.Values{}, 1000},
		{url.Values{"cursor": {"100"}, "limit": {"50"}}, 1000},
		{url.Values{"cursor": {"990"}, "limit": {"50"}}, 1041},
		{url.Values{"cursor": {"bogus"}}, 1000},
		{url.Values{"limit": {"x"}}, 1000},
	}
	for _, tc := range cases {
		if got := ScanBudget(pageRC(tc.query), 1000); got != tc.want {
			t.Errorf("ScanBudget(%v) = %d, want %d", tc.query, got, tc.want)
		}
	}
}
