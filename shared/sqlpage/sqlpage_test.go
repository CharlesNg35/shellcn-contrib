package sqlpage

import (
	"encoding/base64"
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor("v1:")
	token := c.Encode(150)
	if token == "150" {
		t.Fatal("cursor must be opaque")
	}
	if n, err := c.Offset(token); err != nil || n != 150 {
		t.Fatalf("Offset(%q) = %d, %v", token, n, err)
	}
	if n, err := c.Offset(" 42 "); err != nil || n != 42 {
		t.Fatalf("bare offset = %d, %v", n, err)
	}
	if n, err := c.Offset(""); err != nil || n != 0 {
		t.Fatalf("blank = %d, %v", n, err)
	}
	raw := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	for _, bad := range []string{"-1", "not a cursor", raw("v0:5"), raw("v1:-3"), raw("v1:"), Cursor("o").Encode(5)} {
		if _, err := c.Offset(bad); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Fatalf("Offset(%q) must be invalid input, got %v", bad, err)
		}
	}
}

func TestPageProbe(t *testing.T) {
	c := Cursor("o")
	rows := []plugin.TableRow{{"n": 1}, {"n": 2}, {"n": 3}}
	page := c.Page(rows, 10, 2)
	if len(page.Items) != 2 || page.NextCursor != c.Encode(12) || page.Total != nil {
		t.Fatalf("probe page %+v", page)
	}
	if last := c.Page(rows, 0, 3); len(last.Items) != 3 || last.NextCursor != "" {
		t.Fatalf("last page %+v", last)
	}
}

func TestAnd(t *testing.T) {
	cases := map[[2]string]string{
		{"", "b"}:       "b",
		{"a", ""}:       "a",
		{"a OR c", "b"}: "(a OR c) AND b",
		{"", ""}:        "",
	}
	for in, want := range cases {
		if got := And(in[0], in[1]); got != want {
			t.Fatalf("And(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}
