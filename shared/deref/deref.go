// Package deref reads optional values decoded as pointers.
package deref

// Value is *p, or the zero value when p is nil.
func Value[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}
