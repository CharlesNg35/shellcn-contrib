package deref

import "testing"

func TestValue(t *testing.T) {
	if got := Value[int](nil); got != 0 {
		t.Fatalf("nil = %d", got)
	}
	if got := Value(new(7)); got != 7 {
		t.Fatalf("set = %d", got)
	}
	if got := Value[string](nil); got != "" {
		t.Fatalf("nil string = %q", got)
	}
}
