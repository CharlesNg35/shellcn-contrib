package broker

import (
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestSplitAddresses(t *testing.T) {
	got, err := SplitAddresses("a, b:5000\n[::1]:7000\t::1", 4222)
	want := []string{"a:4222", "b:5000", "[::1]:7000", "::1"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("SplitAddresses = %v, %v", got, err)
	}
	if _, err := SplitAddresses(" , ", 1); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("empty list err = %v", err)
	}
}
