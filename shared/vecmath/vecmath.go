// Package vecmath holds the vector arithmetic embedding views share.
package vecmath

import "math"

// Float is an embedding component type.
type Float interface{ ~float32 | ~float64 }

// Dot is the dot product over the shorter vector's length.
func Dot[T Float](a, b []T) float64 {
	n := min(len(a), len(b))
	total := 0.0
	for i := range n {
		total += float64(a[i]) * float64(b[i])
	}
	return total
}

// Norm is the Euclidean length of v.
func Norm[T Float](v []T) float64 {
	return math.Sqrt(Dot(v, v))
}
