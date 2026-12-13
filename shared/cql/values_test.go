package cql

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestInt(t *testing.T) {
	for in, want := range map[any]int{3: 3, int64(4): 4, float64(5): 5, json.Number("6"): 6, "7": 7} {
		if got, ok := Int(in); !ok || got != want {
			t.Errorf("Int(%#v) = %d, %v", in, got, ok)
		}
	}
	for _, in := range []any{1.5, "x", nil} {
		if _, ok := Int(in); ok {
			t.Errorf("Int(%#v) must fail", in)
		}
	}
}

func TestStringsAndTypeFields(t *testing.T) {
	if got := Strings([]any{"a", 1}); !slices.Equal(got, []string{"a", "1"}) {
		t.Fatalf("Strings([]any) = %v", got)
	}
	if got := Strings("[x y]"); !slices.Equal(got, []string{"x", "y"}) {
		t.Fatalf("Strings(text) = %v", got)
	}
	if Strings(nil) != nil {
		t.Fatal("nil must give no strings")
	}
	if got := TypeFields([]string{"street", "zip"}, []string{"text", "int", "blob"}); got != "street text, zip int, blob" {
		t.Fatalf("TypeFields = %q", got)
	}
}

func TestPageStateRoundTrip(t *testing.T) {
	if EncodePageState(nil) != "" {
		t.Fatal("an exhausted query has no cursor")
	}
	state := []byte{0, 1, 2, 250}
	got, err := DecodePageState(EncodePageState(state))
	if err != nil || !slices.Equal(got, state) {
		t.Fatalf("round trip = %v, %v", got, err)
	}
	if got, err := DecodePageState("  "); err != nil || got != nil {
		t.Fatalf("blank cursor = %v, %v", got, err)
	}
	if _, err := DecodePageState("%%%"); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("bad cursor = %v", err)
	}
}
