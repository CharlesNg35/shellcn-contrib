package sqlrows

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestText(t *testing.T) {
	if Text(nil) != "" || Text(int64(7)) != "7" || Text("x") != "x" {
		t.Fatal("unexpected text rendering")
	}
}

func TestFloat(t *testing.T) {
	cases := map[any]float64{nil: 0, 1.5: 1.5, float32(2): 2, 3: 3, int32(4): 4, int64(5): 5, " 6.25 ": 6.25, "n/a": 0}
	for in, want := range cases {
		if got := Float(in); got != want {
			t.Fatalf("Float(%#v) = %v, want %v", in, got, want)
		}
	}
}

func TestWritable(t *testing.T) {
	patterns := sqldb.DefaultRedactColumnPatterns()
	if err := Writable(map[string]any{"name": "x"}, patterns, nil); err != nil {
		t.Fatalf("plain column refused: %v", err)
	}
	if err := Writable(map[string]any{"password": "x"}, patterns, nil); !errors.Is(err, plugin.ErrForbidden) {
		t.Fatalf("redacted column must be forbidden, got %v", err)
	}
	if err := Writable(map[string]any{"ghost": 1}, patterns, []string{"name"}); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("unknown column must be invalid, got %v", err)
	}
	if err := Writable(map[string]any{"name": 1}, patterns, []string{"name"}); err != nil {
		t.Fatalf("known column refused: %v", err)
	}
}
