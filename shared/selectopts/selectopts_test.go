package selectopts

import "testing"

func TestVerbatim(t *testing.T) {
	got := Verbatim("a", "b[]")
	if len(got) != 2 || got[1].Label != "b[]" || got[1].Value != "b[]" {
		t.Fatalf("options = %+v", got)
	}
}
