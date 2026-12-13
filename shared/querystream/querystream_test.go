package querystream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

type stream struct {
	io.Reader
	out bytes.Buffer
	ctx context.Context
}

func (s *stream) Write(p []byte) (int, error) { return s.out.Write(p) }
func (s *stream) Close() error                { return nil }
func (s *stream) Context() context.Context    { return s.ctx }

type request struct {
	Query string `json:"query"`
}

func frames(t *testing.T, s *stream) []map[string]any {
	t.Helper()
	var out []map[string]any
	dec := json.NewDecoder(&s.out)
	for {
		var m map[string]any
		if err := dec.Decode(&m); errors.Is(err, io.EOF) {
			return out
		} else if err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
}

func serve(t *testing.T, input string) []map[string]any {
	t.Helper()
	s := &stream{Reader: strings.NewReader(input), ctx: context.Background()}
	err := Serve(s, func(_ context.Context, req request) (any, error) {
		if req.Query == "bad" {
			return nil, errors.New("rejected")
		}
		return map[string]any{"echo": req.Query}, nil
	}, func(error) map[string]any { return map[string]any{"requiresConfirmation": true} })
	if err != nil {
		t.Fatal(err)
	}
	return frames(t, s)
}

func TestServeAnswersEachFrame(t *testing.T) {
	got := serve(t, `{"query":"a"}{"query":"bad"}{"query":3}{"query":"b"}`)
	if len(got) != 4 || got[0]["echo"] != "a" || got[3]["echo"] != "b" {
		t.Fatalf("frames = %+v", got)
	}
	if got[1]["error"] != "rejected" || got[1]["requiresConfirmation"] != true {
		t.Fatalf("error frame = %+v", got[1])
	}
	if got[2]["error"] != InvalidRequest {
		t.Fatalf("wrong-shape frame = %+v", got[2])
	}
}

func TestServeStopsOnMalformedFrame(t *testing.T) {
	got := serve(t, `{"query":"a"} {nope {"query":"b"}`)
	if len(got) != 2 || got[1]["error"] != InvalidRequest {
		t.Fatalf("frames = %+v", got)
	}
}
