package sessionroute

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

type fake struct{ name string }

func resolver(s *fake, err error) func(*plugin.RequestContext) (*fake, error) {
	return func(*plugin.RequestContext) (*fake, error) { return s, err }
}

func TestRead(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil)
	h := Read(resolver(&fake{name: "a"}, nil), func(s *fake, ctx context.Context) (string, error) {
		if ctx != rc.Ctx {
			t.Error("read did not receive the request context")
		}
		return s.name, nil
	})
	if got, err := h(rc); err != nil || got != "a" {
		t.Fatalf("Read = %v, %v", got, err)
	}

	missing := errors.New("missing")
	h = Read(resolver(nil, missing), func(*fake, context.Context) (string, error) {
		t.Fatal("read called without a session")
		return "", nil
	})
	if _, err := h(rc); !errors.Is(err, missing) {
		t.Fatalf("err = %v, want %v", err, missing)
	}
}

func TestMetrics(t *testing.T) {
	rc := plugin.NewRequestContext(context.Background(), plugin.User{}, nil, nil, nil, nil)
	stream := Metrics(resolver(&fake{name: "a"}, nil), time.Hour, func(s *fake, _ context.Context) (map[string]any, error) {
		return map[string]any{"name": s.name}, nil
	})
	frame := plugintest.OpenStream(t, rc, stream).Next()
	if frame["name"] != "a" {
		t.Fatalf("frame = %v", frame)
	}

	missing := errors.New("missing")
	stream = Metrics(resolver(nil, missing), time.Hour, func(*fake, context.Context) (map[string]any, error) {
		t.Fatal("frame called without a session")
		return nil, nil
	})
	if err := stream(rc, nil); !errors.Is(err, missing) {
		t.Fatalf("err = %v, want %v", err, missing)
	}
}
