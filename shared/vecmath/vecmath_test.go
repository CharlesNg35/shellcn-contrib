package vecmath

import "testing"

func TestDotAndNorm(t *testing.T) {
	if got := Dot([]float64{1, 2, 3}, []float64{4, 5}); got != 14 {
		t.Fatalf("dot = %v", got)
	}
	if got := Norm([]float32{3, 4}); got != 5 {
		t.Fatalf("norm = %v", got)
	}
	if got := Norm([]float64(nil)); got != 0 {
		t.Fatalf("empty norm = %v", got)
	}
}
