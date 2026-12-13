package sessions

import (
	"context"
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type liveSession struct{ name string }

func (*liveSession) HealthCheck(context.Context) error { return nil }

func (*liveSession) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (*liveSession) Close() error { return nil }

type otherSession struct{ liveSession }

type handle struct{ inner plugin.Session }

func (*handle) HealthCheck(context.Context) error { return nil }

func (*handle) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

func (*handle) Close() error { return nil }

func (h *handle) Session() plugin.Session { return h.inner }

var errMissing = errors.New("missing")

func TestAsReturnsDirectSession(t *testing.T) {
	want := &liveSession{name: "direct"}
	got, err := As[*liveSession](want, errMissing)
	if err != nil || got != want {
		t.Fatalf("As = %v, %v", got, err)
	}
}

func TestAsResolvesThroughHandle(t *testing.T) {
	want := &liveSession{name: "inner"}
	got, err := As[*liveSession](&handle{inner: want}, errMissing)
	if err != nil || got != want {
		t.Fatalf("As = %v, %v", got, err)
	}
}

func TestAsReportsMissingSession(t *testing.T) {
	got, err := As[*liveSession](&otherSession{}, errMissing)
	if !errors.Is(err, errMissing) || got != nil {
		t.Fatalf("As = %v, %v", got, err)
	}
	if _, err := As[*liveSession](&handle{inner: &otherSession{}}, errMissing); !errors.Is(err, errMissing) {
		t.Fatalf("handle around another session type: %v", err)
	}
}

func TestAsRunsChecksInOrder(t *testing.T) {
	want := &liveSession{name: "checked"}
	var order []string
	pass := func(name string) func(*liveSession) error {
		return func(*liveSession) error { order = append(order, name); return nil }
	}
	errClosed := errors.New("closed")
	got, err := As[*liveSession](want, errMissing, pass("open"), pass("writable"))
	if err != nil || got != want || len(order) != 2 || order[0] != "open" {
		t.Fatalf("As = %v, %v, order %v", got, err, order)
	}
	fail := func(*liveSession) error { return errClosed }
	got, err = As[*liveSession](want, errMissing, fail, pass("never"))
	if !errors.Is(err, errClosed) || got != nil || len(order) != 2 {
		t.Fatalf("failing check = %v, %v, order %v", got, err, order)
	}
}

type filesystem interface{ Root() string }

func (*liveSession) Root() string { return "/" }

func TestAsAcceptsInterfaceTargets(t *testing.T) {
	want := &liveSession{}
	got, err := As[filesystem](&handle{inner: want}, errMissing)
	if err != nil || got != want {
		t.Fatalf("As = %v, %v", got, err)
	}
}
