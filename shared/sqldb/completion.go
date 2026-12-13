package sqldb

// Completions collects query editor completion items, dropping repeats.
type Completions struct {
	items []CompletionItem
	seen  map[string]bool
}

// NewCompletions starts with keyword items for keywords.
func NewCompletions(keywords ...string) *Completions {
	c := &Completions{seen: map[string]bool{}}
	for _, k := range keywords {
		c.Add(CompletionItem{Label: k, Type: "keyword"})
	}
	return c
}

// Add appends the items not already present.
func (c *Completions) Add(items ...CompletionItem) {
	for _, item := range items {
		key := item.Type + "\x00" + item.Label + "\x00" + item.Detail
		if !c.seen[key] {
			c.seen[key] = true
			c.items = append(c.items, item)
		}
	}
}

// Items returns the collected items.
func (c *Completions) Items() []CompletionItem {
	return c.items
}
