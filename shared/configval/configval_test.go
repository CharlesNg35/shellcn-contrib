package configval

import (
	"testing"
	"time"
)

func TestString(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{" value ", "value"},
		{"   ", "fallback"},
		{nil, "fallback"},
		{42, "fallback"},
	}
	for _, tc := range cases {
		if got := String(tc.in, "fallback"); got != tc.want {
			t.Errorf("String(%#v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBool(t *testing.T) {
	if !Bool(true, false) || Bool(false, true) || !Bool(nil, true) || Bool("true", false) {
		t.Fatal("Bool must only honour real booleans")
	}
}

func TestInt(t *testing.T) {
	cases := []struct {
		in   any
		want int
	}{
		{nil, 50},
		{float64(20), 20},
		{int64(0), 1},
		{7000, 500},
		{"12", 50},
	}
	for _, tc := range cases {
		if got := Int(tc.in, 50, 1, 500); got != tc.want {
			t.Errorf("Int(%#v) = %d, want %d", tc.in, got, tc.want)
		}
	}
	if got := Int(float64(-3), 5, 0, 0); got != -3 {
		t.Fatalf("unbounded Int = %d", got)
	}
}

func TestPositiveInt(t *testing.T) {
	if PositiveInt(float64(3), 9) != 3 || PositiveInt(0, 9) != 9 || PositiveInt("3", 9) != 9 {
		t.Fatal("PositiveInt must accept only numbers above zero")
	}
}

func TestDuration(t *testing.T) {
	cases := []struct {
		in   any
		want time.Duration
	}{
		{" 2m ", 2 * time.Minute},
		{float64(3), 3 * time.Second},
		{4, 4 * time.Second},
		{5 * time.Millisecond, 5 * time.Millisecond},
		{"nope", time.Hour},
		{"-1s", time.Hour},
		{0, time.Hour},
		{nil, time.Hour},
	}
	for _, tc := range cases {
		if got := Duration(tc.in, time.Hour); got != tc.want {
			t.Errorf("Duration(%#v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestIntWithin(t *testing.T) {
	cases := []struct {
		in   any
		want int
	}{
		{nil, 30},
		{float64(0), 30},
		{float64(10), 10},
		{1000, 300},
	}
	for _, tc := range cases {
		if got := IntWithin(tc.in, 30, 1, 300); got != tc.want {
			t.Errorf("IntWithin(%#v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
