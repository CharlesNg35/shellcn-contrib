package restroute

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/readonly"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

type session struct {
	client   *searchrest.Client
	readOnly bool
}

func (s *session) REST() *searchrest.Client { return s.client }
func (s *session) Writable() error          { return readonly.Check(s.readOnly) }

func fixture(t *testing.T, readOnly bool) (Resolver[*session], *[]string) {
	t.Helper()
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		_, _ = w.Write([]byte(`{"name":"x"}`))
	}))
	t.Cleanup(srv.Close)
	s := &session{client: searchrest.New(searchrest.Options{Endpoint: srv.URL}), readOnly: readOnly}
	return func(*plugin.RequestContext) (*session, error) { return s, nil }, &calls
}

func request(params map[string]string, query url.Values) *plugin.RequestContext {
	return plugin.NewRequestContext(context.Background(), plugin.User{}, nil, params, query, nil)
}

func TestHandlers(t *testing.T) {
	resolve, calls := fixture(t, false)
	rc := request(map[string]string{"key": "a/b"}, nil)
	out, err := Get(resolve, Under("/keys/", "key"))(rc)
	if err != nil || out.(plugin.TableRow)["name"] != "x" {
		t.Fatalf("get = %v, %v", out, err)
	}
	if _, err := Write(resolve, http.MethodPost, Fixed("/dumps"))(rc); err != nil {
		t.Fatal(err)
	}
	out, err = Discard(resolve, http.MethodDelete, Under("/keys/", "key").Then("/x"))(rc)
	if err != nil || out != (Ack{OK: true}) {
		t.Fatalf("discard = %v, %v", out, err)
	}
	want := []string{"GET /keys/a/b", "POST /dumps", "DELETE /keys/a/b/x"}
	if len(*calls) != len(want) {
		t.Fatalf("calls = %v", *calls)
	}
	for i := range want {
		if (*calls)[i] != want[i] {
			t.Fatalf("calls = %v", *calls)
		}
	}
}

func TestWritesRefusedWhenReadOnly(t *testing.T) {
	resolve, calls := fixture(t, true)
	rc := request(nil, nil)
	if _, err := Write(resolve, http.MethodPost, Fixed("/x"))(rc); !errors.Is(err, readonly.ErrReadOnly) {
		t.Fatalf("write err = %v", err)
	}
	if _, err := Discard(resolve, http.MethodDelete, Fixed("/x"))(rc); !errors.Is(err, readonly.ErrReadOnly) {
		t.Fatalf("discard err = %v", err)
	}
	if len(*calls) != 0 {
		t.Fatalf("read-only writes reached the server: %v", *calls)
	}
}

func TestPaged(t *testing.T) {
	resolve, _ := fixture(t, false)
	s, req, err := Paged(request(nil, url.Values{"limit": {"7"}}), resolve)
	if err != nil || s == nil || req.Limit != 7 {
		t.Fatalf("paged = %v, %+v, %v", s, req, err)
	}
	failing := func(*plugin.RequestContext) (*session, error) { return nil, plugin.ErrInvalidInput }
	if _, _, err := Paged(request(nil, nil), failing); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("err = %v", err)
	}
}
