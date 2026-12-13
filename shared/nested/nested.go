// Package nested attaches child values to rows that responses decode into.
package nested

// Map stores a fresh map under key in parent and returns a pointer a JSON
// decoder can fill; parent then holds the decoded value.
func Map(parent map[string]any, key string) *map[string]any {
	child := map[string]any{}
	parent[key] = child
	return &child
}
