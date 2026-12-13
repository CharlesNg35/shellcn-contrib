package sqlaction

import (
	"context"
	"errors"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestInsertAndKeyed(t *testing.T) {
	d := sqldb.Dialect{QuoteIdent: sqldb.QuoteIdent, Placeholder: sqldb.ColonPlaceholder}
	var affected int64 = 1
	var ran []string
	exec := func(_ context.Context, statement string, _ ...any) (int64, error) {
		ran = append(ran, statement)
		return affected, nil
	}
	m := sqldb.RowMutation{Key: map[string]any{"id": 1}, Values: map[string]any{"name": "a"}}
	if res, err := Insert(context.Background(), exec, d, "t", m, "added"); err != nil || res != (Result{OK: true, Message: "added"}) {
		t.Fatalf("Insert = %v, %v", res, err)
	}
	if _, err := Keyed(context.Background(), exec, d, "t", []string{"id"}, m, false); err != nil {
		t.Fatalf("Keyed update: %v", err)
	}
	if _, err := Keyed(context.Background(), exec, d, "t", []string{"other"}, m, true); err == nil {
		t.Fatal("a key that is not the primary key was accepted")
	}
	affected = 0
	if _, err := Keyed(context.Background(), exec, d, "t", []string{"id"}, m, true); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("a vanished row must be not found, got %v", err)
	}
	if len(ran) != 3 {
		t.Fatalf("statements run: %q", ran)
	}
}
