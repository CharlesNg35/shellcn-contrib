package sqlaction

import (
	"context"
	"errors"
	"testing"
)

func TestRun(t *testing.T) {
	var ran string
	exec := func(_ context.Context, st string) error {
		ran = st
		if st == "bad" {
			return errors.New("exec failed")
		}
		return nil
	}
	res, err := Run(context.Background(), exec, "done", Statement("DROP X"))
	if err != nil || ran != "DROP X" || res != (Result{OK: true, Message: "done"}) {
		t.Fatalf("Run = %v, %v (ran %q)", res, err, ran)
	}
	if _, err := Run(context.Background(), exec, "", Statement("bad")); err == nil {
		t.Fatal("exec error is returned")
	}
	ran = ""
	if _, err := Run(context.Background(), exec, "", func() (string, error) { return "", errors.New("invalid") }); err == nil || ran != "" {
		t.Fatal("a build error stops before exec")
	}
}
