package decimals

import (
	"math"
	"testing"
)

func TestRound(t *testing.T) {
	cases := []struct {
		v      float64
		digits int
		want   float64
	}{
		{1.23456, 2, 1.23},
		{1.235, 1, 1.2},
		{-0.26, 1, -0.3},
		{99.95, 1, 100},
		{math.NaN(), 3, 0},
		{math.Inf(-1), 3, 0},
	}
	for _, tc := range cases {
		if got := Round(tc.v, tc.digits); got != tc.want {
			t.Errorf("Round(%v, %d) = %v, want %v", tc.v, tc.digits, got, tc.want)
		}
	}
}
