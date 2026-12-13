package httperr

import (
	"errors"
	"net/http"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestMapperDefaults(t *testing.T) {
	m := Mapper{Service: "Upstream"}
	cases := map[int]error{
		http.StatusBadRequest:          plugin.ErrInvalidInput,
		http.StatusUnprocessableEntity: plugin.ErrInvalidInput,
		http.StatusUnauthorized:        plugin.ErrUnauthorized,
		http.StatusForbidden:           plugin.ErrForbidden,
		http.StatusNotFound:            plugin.ErrNotFound,
		http.StatusConflict:            plugin.ErrConflict,
		http.StatusInternalServerError: plugin.ErrUnavailable,
	}
	for status, want := range cases {
		if err := m.Error(status, "boom"); !errors.Is(err, want) {
			t.Errorf("status %d = %v, want %v", status, err, want)
		}
	}
}

func TestMapperMessages(t *testing.T) {
	m := Mapper{Service: "Upstream"}
	if got := m.Error(http.StatusNotFound, "no such index").Error(); got != "not found: no such index" {
		t.Fatalf("mapped message = %q", got)
	}
	if got := m.Error(http.StatusBadGateway, "").Error(); got != "unavailable: Upstream returned 502: Bad Gateway" {
		t.Fatalf("unmapped message = %q", got)
	}
	if got := (Mapper{}).Error(http.StatusBadGateway, "x").Error(); got != "unavailable: upstream returned 502: x" {
		t.Fatalf("anonymous message = %q", got)
	}
}

func TestMapperCodesOverrideDefaults(t *testing.T) {
	m := Mapper{Codes: map[int]error{
		http.StatusConflict:           plugin.ErrInvalidInput,
		http.StatusPreconditionFailed: plugin.ErrConflict,
	}}
	if err := m.Error(http.StatusConflict, "x"); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("override = %v", err)
	}
	if err := m.Error(http.StatusPreconditionFailed, "x"); !errors.Is(err, plugin.ErrConflict) {
		t.Fatalf("extension = %v", err)
	}
	if err := m.Error(http.StatusNotFound, "x"); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("default kept = %v", err)
	}
}
