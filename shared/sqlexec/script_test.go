package sqlexec

import (
	"context"
	"testing"
)

func TestScript(t *testing.T) {
	db := openFake(t)
	statement := func(sqlText string) Statement {
		return Statement{ReturnsRows: sqlText != "delete from t", RowLimit: 10}
	}
	res, err := Script(context.Background(), db, []string{"delete from t", "select a b"}, statement)
	if err != nil || len(res.Statements) != 2 || res.RowCount != 3 || res.CommandTag != "SELECT" {
		t.Fatalf("Script = %+v, %v", res, err)
	}
	if _, err := Script(context.Background(), db, []string{"fail"}, func(string) Statement { return Statement{} }); err == nil {
		t.Fatalf("Script error = %v", err)
	}
}

func TestPinned(t *testing.T) {
	db := openFake(t)
	n, err := Pinned(context.Background(), db, "use x", func(r Runner) (int64, error) {
		res, err := r.ExecContext(context.Background(), "delete")
		if err != nil {
			return 0, err
		}
		return res.RowsAffected()
	})
	if err != nil || n != 3 {
		t.Fatalf("Pinned = %v, %v", n, err)
	}
	if _, err := Pinned(context.Background(), db, "fail", func(Runner) (int, error) { return 1, nil }); err == nil {
		t.Fatal("setup error is returned")
	}
}
