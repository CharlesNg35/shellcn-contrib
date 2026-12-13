// Package decimals rounds floats for display.
package decimals

import "math"

// Round rounds v to digits decimal places; NaN and infinities become 0 so the
// value always encodes as JSON.
func Round(v float64, digits int) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	scale := math.Pow(10, float64(digits))
	return math.Round(v*scale) / scale
}
