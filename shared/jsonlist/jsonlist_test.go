package jsonlist

import "testing"

type envelope struct {
	Items []map[string]any `json:"items"`
	Page  int              `json:"page"`
}

func TestDecodeBareArray(t *testing.T) {
	var items []map[string]any
	var env envelope
	bare, err := Decode([]byte(" \n[{\"name\":\"a\"}]"), &items, &env)
	if err != nil || !bare || len(items) != 1 || items[0]["name"] != "a" || env.Items != nil {
		t.Fatalf("Decode = %v, %v, items %v, envelope %+v", bare, err, items, env)
	}
}

func TestDecodeEnvelope(t *testing.T) {
	var items []map[string]any
	var env envelope
	bare, err := Decode([]byte(`{"items":[{"name":"b"}],"page":2}`), &items, &env)
	if err != nil || bare || items != nil || env.Page != 2 || len(env.Items) != 1 {
		t.Fatalf("Decode = %v, %v, items %v, envelope %+v", bare, err, items, env)
	}
}

func TestDecodeReportsErrors(t *testing.T) {
	var items []map[string]any
	var env envelope
	if _, err := Decode([]byte(`[1,`), &items, &env); err == nil {
		t.Fatal("truncated array decoded")
	}
	if _, err := Decode([]byte(`{"page":"x"}`), &items, &env); err == nil {
		t.Fatal("mistyped envelope decoded")
	}
}
