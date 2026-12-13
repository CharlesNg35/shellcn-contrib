package sqlconfig

import (
	"errors"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestParseServer(t *testing.T) {
	a := CertAuth{Protocol: "demo", CertUsername: true}
	limits := Limits{RowLimit: 10, MaxConns: 2}
	got, err := a.ParseServer(plugin.ConnectConfig{Config: map[string]any{"host": "db", "database": "app", "username": "u", "password": "p"}}, 5432, limits)
	if err != nil || got.Host != "db" || got.Port != 5432 || got.Database != "app" || got.Username != "u" || got.RowLimit != 10 || got.ApplicationName != plugin.DefaultClientName+"-demo" {
		t.Fatalf("ParseServer = %+v, %v", got, err)
	}
	if _, err := a.ParseServer(plugin.ConnectConfig{Config: map[string]any{"host": "db", "username": "u"}}, 5432, limits); !errors.Is(err, plugin.ErrInvalidInput) {
		t.Fatalf("missing database: %v", err)
	}
}
