package cassandra

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestCassandraTableRowsPageThroughTheTableIntegration(t *testing.T) {
	if os.Getenv("SHELLCN_CASSANDRA_INTEGRATION") != "1" {
		t.Skip("set SHELLCN_CASSANDRA_INTEGRATION=1 to run against Cassandra")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	cfg := integrationConfig(ctx, t)
	cfg["read_only"] = false
	cfg["consistency"] = "LOCAL_ONE"
	sess, err := connect(ctx, plugin.ConnectConfig{Config: cfg, Net: plugintest.DirectTransport()})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = sess.Close() }()
	s := sess.(*Session)

	const keyspace, total, pageSize = "shellcn_paging_it", 7, 3
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		_ = s.Exec(cleanupCtx, `DROP KEYSPACE IF EXISTS "`+keyspace+`"`)
	})
	for _, stmt := range []string{
		`CREATE KEYSPACE IF NOT EXISTS "` + keyspace + `" WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`,
		`CREATE TABLE IF NOT EXISTS "` + keyspace + `"."items" (id int PRIMARY KEY, label text)`,
	} {
		if err := s.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for i := range total {
		if err := s.Exec(ctx, fmt.Sprintf(`INSERT INTO "%s"."items" (id, label) VALUES (%d, 'item-%d')`, keyspace, i, i)); err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}

	params := map[string]string{"keyspace": keyspace, "table": "items"}
	seen := map[string]bool{}
	cursor, pages := "", 0
	for {
		query := url.Values{"limit": {strconv.Itoa(pageSize)}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		out, err := tableRows(plugin.NewRequestContext(ctx, plugin.User{}, s, params, query, nil))
		if err != nil {
			t.Fatalf("page %d: %v", pages+1, err)
		}
		page := out.(plugin.Page[row])
		pages++
		if len(page.Items) > pageSize {
			t.Fatalf("page %d holds %d rows, more than the requested %d", pages, len(page.Items), pageSize)
		}
		for _, r := range page.Items {
			label := fmt.Sprint(r["label"])
			if seen[label] {
				t.Fatalf("row %s returned twice", label)
			}
			seen[label] = true
		}
		if page.NextCursor == "" {
			break
		}
		if pages > total {
			t.Fatalf("paging never ended after %d pages", pages)
		}
		cursor = page.NextCursor
	}
	if len(seen) != total || pages < 3 {
		t.Fatalf("paged %d of %d rows over %d pages", len(seen), total, pages)
	}

	out, err := tableRows(plugin.NewRequestContext(ctx, plugin.User{}, s, params, url.Values{"limit": {"2"}, "filter": {"item-5"}}, nil))
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	found := false
	for _, r := range out.(plugin.Page[row]).Items {
		found = found || r["label"] == "item-5"
	}
	if !found {
		t.Fatalf("the grid search term must find a row past the first page: %#v", out)
	}
}
