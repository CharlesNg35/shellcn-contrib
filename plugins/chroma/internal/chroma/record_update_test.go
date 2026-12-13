package chroma

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

// updateRecorder captures the body Chroma receives on /update.
type updateRecorder struct {
	fake *fakeChroma
	mu   sync.Mutex
	body map[string]any
}

func (u *updateRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/update") {
		raw, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		_ = json.Unmarshal(raw, &u.body)
		u.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`null`))
		return
	}
	u.fake.ServeHTTP(w, r)
}

func (u *updateRecorder) sent() map[string]any {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.body
}

func updateSession(t *testing.T) (plugin.Session, *updateRecorder) {
	t.Helper()
	rec := &updateRecorder{fake: &fakeChroma{t: t}}
	srv := httptest.NewServer(rec)
	sess, err := New().Connect(context.Background(), plugin.ConnectConfig{
		Config: map[string]any{"endpoint": srv.URL, "read_only": false},
		Net:    plugintest.DirectTransport(),
	})
	if err != nil {
		srv.Close()
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		_ = sess.Close()
		srv.Close()
	})
	return sess, rec
}

func updateRecord(sess plugin.Session, body string) (any, error) {
	route := plugintest.RouteMap(New().Routes())[rid("record.update")]
	params := map[string]string{"scope": "default_tenant/default_database", "collection": "docs"}
	return route.Handle(plugin.NewRequestContext(context.Background(), plugin.User{}, sess, params, nil, []byte(body)))
}

func TestRecordUpdateAcceptsTheGridRowMutation(t *testing.T) {
	sess, rec := updateSession(t)
	if _, err := updateRecord(sess, `{"key":{"id":"a"},"values":{"document":"edited","metadata":"{\"tag\":\"z\"}"}}`); err != nil {
		t.Fatalf("grid edit rejected: %v", err)
	}
	got := rec.sent()
	if ids, _ := got["ids"].([]any); len(ids) != 1 || ids[0] != "a" {
		t.Fatalf("update sent wrong ids: %#v", got)
	}
	if docs, _ := got["documents"].([]any); len(docs) != 1 || docs[0] != "edited" {
		t.Fatalf("update sent wrong documents: %#v", got)
	}
	metas, _ := got["metadatas"].([]any)
	if len(metas) != 1 || metas[0].(map[string]any)["tag"] != "z" {
		t.Fatalf("update sent wrong metadata: %#v", got)
	}
}

func TestRecordUpdateKeepsTheFlatBody(t *testing.T) {
	sess, rec := updateSession(t)
	if _, err := updateRecord(sess, `{"id":"b","metadata":{"tag":"q"}}`); err != nil {
		t.Fatalf("flat update rejected: %v", err)
	}
	if ids, _ := rec.sent()["ids"].([]any); len(ids) != 1 || ids[0] != "b" {
		t.Fatalf("update sent wrong ids: %#v", rec.sent())
	}
}

func TestRecordUpdateRejectsBadMutations(t *testing.T) {
	sess, _ := updateSession(t)
	for _, body := range []string{
		`{"values":{"document":"x"}}`,
		`{"key":{"id":"a"},"values":{"id":"other"}}`,
		`{"key":{"id":"a"},"values":{"metadata":"[1,2]"}}`,
	} {
		if _, err := updateRecord(sess, body); !errors.Is(err, plugin.ErrInvalidInput) {
			t.Fatalf("%s: expected invalid input, got %v", body, err)
		}
	}
}
