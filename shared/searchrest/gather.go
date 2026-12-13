package searchrest

import (
	"context"
	"net/http"
	"net/url"
)

// Part is one GET an overview gathers.
type Part struct {
	Key   string
	Path  string
	Query url.Values
}

// Gather fetches each part into out under its key, leaving an empty object
// for a fetch that fails, so an overview renders whatever the server answered.
func (c *Client) Gather(ctx context.Context, out map[string]any, parts ...Part) {
	for _, part := range parts {
		child := map[string]any{}
		out[part.Key] = child
		_ = c.Do(ctx, http.MethodGet, part.Path, part.Query, nil, &child)
	}
}
