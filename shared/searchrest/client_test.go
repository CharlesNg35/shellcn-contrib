package searchrest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestClientErrorsAndLimits(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fail":
			w.WriteHeader(http.StatusTeapot)
		case "/garbled":
			_, _ = w.Write([]byte(`{"a":`))
		default:
			_, _ = w.Write([]byte(`{"a":"0123456789"}`))
		}
	}))
	defer srv.Close()
	custom := errors.New("mapped")
	c := New(Options{Endpoint: srv.URL, Errors: func(status int, _ []byte) error {
		if status != http.StatusTeapot {
			t.Errorf("status = %d", status)
		}
		return custom
	}, MaxResponse: 8})
	ctx := context.Background()
	if err := c.Do(ctx, http.MethodGet, "/fail", nil, nil, nil); !errors.Is(err, custom) {
		t.Fatalf("custom error mapping: %v", err)
	}
	var out map[string]any
	if err := c.Do(ctx, http.MethodGet, "/garbled", nil, nil, &out); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("malformed body: %v", err)
	}
	if err := c.Do(ctx, http.MethodGet, "/long", nil, nil, &out); !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("a body cut at MaxResponse must not decode: %v", err)
	}
	if err := c.Do(ctx, http.MethodPost, "/x", nil, make(chan int), nil); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("unencodable body: %v", err)
	}
}
