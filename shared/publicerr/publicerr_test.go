package publicerr

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestAudited(t *testing.T) {
	params := map[string]string{"query": "q"}
	message, audit := Audited(fmt.Errorf("%w: collection is missing", plugin.ErrNotFound), params)
	if !strings.Contains(message, "collection is missing") || audit["ref"] != "" {
		t.Fatalf("typed error = %q, %v", message, audit)
	}
	message, audit = Audited(errors.New("dial tcp 10.0.0.7:19530: connection refused"), params)
	if strings.Contains(message, "10.0.0.7") || audit["ref"] == "" || !strings.Contains(message, audit["ref"]) || audit["query"] != "q" {
		t.Fatalf("internal error = %q, %v", message, audit)
	}
	if _, ok := params["ref"]; ok {
		t.Fatal("the caller's params must not change")
	}
	if strings.Contains(Message(errors.New("secret host")), "secret") {
		t.Fatal("Message leaked an internal error")
	}
}
