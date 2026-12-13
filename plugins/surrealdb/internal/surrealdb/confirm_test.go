package surrealdb

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestCriticalRoutes(t *testing.T) {
	critical := map[string]bool{"surrealdb.table.remove": true, "surrealdb.index.remove": true}
	for _, r := range routes() {
		if r.Critical != critical[r.ID] {
			t.Errorf("route %s critical = %v, want %v", r.ID, r.Critical, critical[r.ID])
		}
	}
}

func TestDestructiveActionsNameTheirTarget(t *testing.T) {
	byID := map[string]plugin.Action{}
	for _, a := range actions() {
		byID[a.ID] = a
	}
	cases := map[string]struct{ target, phrase string }{
		"surrealdb.table.remove": {target: "table ${resource.name}"},
		"surrealdb.index.remove": {target: "index ${record.name} on ${record.table}", phrase: "${record.name}"},
		"surrealdb.field.remove": {target: "field ${record.table}.${record.name}"},
		"surrealdb.user.remove":  {target: "user ${resource.name}"},
	}
	for id, want := range cases {
		a := byID[id]
		if a.Target != want.target || a.ConfirmPhrase != want.phrase {
			t.Errorf("%s target/phrase = %q/%q, want %q/%q", id, a.Target, a.ConfirmPhrase, want.target, want.phrase)
		}
	}
}

type bufferClient struct {
	io.Reader
	mu  sync.Mutex
	buf bytes.Buffer
	ctx context.Context
}

func (c *bufferClient) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}
func (c *bufferClient) Close() error             { return nil }
func (c *bufferClient) Context() context.Context { return c.ctx }

func (c *bufferClient) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func TestTailWithoutTableWritesNotice(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &bufferClient{Reader: strings.NewReader(""), ctx: ctx}
	rc := plugin.NewRequestContext(ctx, plugin.User{}, nil, nil, url.Values{}, nil)
	done := make(chan error, 1)
	go func() { done <- tailStream(rc, client) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("tail returned %v", err)
	}
	if got, want := client.String(), plugin.LogNoticeMark+"select a table to tail\n"; got != want {
		t.Fatalf("tail output = %q, want %q", got, want)
	}
}
