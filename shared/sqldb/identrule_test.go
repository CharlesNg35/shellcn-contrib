package sqldb

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestIdentRule(t *testing.T) {
	rule := IdentRule{
		Pattern: regexp.MustCompile(`^[a-z0-9$-]+$`),
		Invalid: func(raw string) error { return fmt.Errorf("%w: bad %q", plugin.ErrInvalidInput, raw) },
	}
	if got, err := rule.Safe(" sales-2026 "); err != nil || got != "sales-2026" {
		t.Fatalf("Safe = %q, %v", got, err)
	}
	if _, err := rule.Safe(`x"y`); !errors.Is(err, plugin.ErrInvalidInput) || !strings.HasSuffix(err.Error(), `bad "x\"y"`) {
		t.Fatalf("Safe must reject with the rule's error, got %v", err)
	}
	if got, err := rule.Optional("  "); err != nil || got != "" {
		t.Fatalf("Optional(blank) = %q, %v", got, err)
	}
	if _, err := rule.Optional("A B"); err == nil {
		t.Fatal("Optional must still validate a non-blank name")
	}
}
