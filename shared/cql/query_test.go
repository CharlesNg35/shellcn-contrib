package cql

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
)

func TestDestructiveStatements(t *testing.T) {
	for _, st := range []string{"insert into t (a) values (1)", "BEGIN BATCH", "apply batch", "grant select on ks to bob", "truncate t"} {
		if !IsDestructive(st) {
			t.Errorf("%q must be destructive", st)
		}
	}
	for _, st := range []string{"select 1", "describe tables", "use ks"} {
		if IsDestructive(st) {
			t.Errorf("%q must not be destructive", st)
		}
	}
}

func TestScriptStopsAtTheFirstFailureAndSummarizes(t *testing.T) {
	var ran []string
	run := func(_ context.Context, st string) (sqldb.StatementResult, error) {
		ran = append(ran, st)
		return sqldb.StatementResult{Statement: st, CommandTag: sqldb.FirstKeyword(st)}, nil
	}
	res, err := Script(context.Background(), []string{"truncate a", "select 1"}, run)
	if err != nil || res.Statement != "select 1" || res.CommandTag != "SELECT" || len(res.Statements) != 2 {
		t.Fatalf("script = %#v, %v", res, err)
	}
	boom := errors.New("boom")
	ran = nil
	_, err = Script(context.Background(), []string{"a", "b"}, func(_ context.Context, st string) (sqldb.StatementResult, error) {
		ran = append(ran, st)
		return sqldb.StatementResult{}, boom
	})
	if !errors.Is(err, boom) || !slices.Equal(ran, []string{"a"}) {
		t.Fatalf("script must stop at the first failure: %v %v", ran, err)
	}
}
