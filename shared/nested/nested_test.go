package nested

import (
	"encoding/json"
	"testing"
)

func TestMapFillsParent(t *testing.T) {
	parent := map[string]any{}
	target := Map(parent, "info")
	if err := json.Unmarshal([]byte(`{"version":"3"}`), target); err != nil {
		t.Fatal(err)
	}
	info, ok := parent["info"].(map[string]any)
	if !ok || info["version"] != "3" {
		t.Fatalf("parent = %#v", parent)
	}
}

func TestMapLeavesEmptyChildOnFailedDecode(t *testing.T) {
	parent := map[string]any{}
	_ = Map(parent, "info")
	if info, ok := parent["info"].(map[string]any); !ok || len(info) != 0 {
		t.Fatalf("parent = %#v", parent)
	}
}
