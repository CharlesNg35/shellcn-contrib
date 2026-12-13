package jsontext

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestCompact(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{nil, ""},
		{map[string]any{"b": 1, "a": []int{1, 2}}, `{"a":[1,2],"b":1}`},
		{"x", `"x"`},
		{make(chan int), "chan"},
	}
	for _, tc := range cases {
		got := Compact(tc.in)
		if tc.want == "chan" {
			if got == "" || got[0] != '0' {
				t.Errorf("unmarshalable value = %q", got)
			}
			continue
		}
		if got != tc.want {
			t.Errorf("Compact(%#v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestEditor(t *testing.T) {
	got, err := Editor(map[string]any{"a": 1})
	if err != nil {
		t.Fatal(err)
	}
	if content := got.(map[string]any)["content"]; content != "{\n  \"a\": 1\n}" {
		t.Fatalf("content = %q", content)
	}
	if _, err := Editor(make(chan int)); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("unmarshalable err = %v", err)
	}
}
