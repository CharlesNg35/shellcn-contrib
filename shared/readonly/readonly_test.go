package readonly

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestCheck(t *testing.T) {
	if err := Check(false); err != nil {
		t.Fatalf("writable connection: %v", err)
	}
	err := Check(true)
	if !errors.Is(err, plugin.ErrForbidden) || !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only connection: %v", err)
	}
}
