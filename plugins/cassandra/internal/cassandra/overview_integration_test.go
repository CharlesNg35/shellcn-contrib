package cassandra

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugintest"
)

func TestCassandraOverviewsFindObjectsPastTheFirstPageIntegration(t *testing.T) {
	if os.Getenv("SHELLCN_CASSANDRA_INTEGRATION") != "1" {
		t.Skip("set SHELLCN_CASSANDRA_INTEGRATION=1 to run against Cassandra")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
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

	const keyspaces, columns = plugin.DefaultPageLimit + 5, plugin.DefaultPageLimit + 10
	names := make([]string, 0, keyspaces)
	for i := range keyspaces {
		names = append(names, fmt.Sprintf("shellcn_ov_%02d", i))
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		for _, name := range names {
			_ = s.Exec(cleanupCtx, `DROP KEYSPACE IF EXISTS "`+name+`"`)
		}
	})
	exec := func(stmt string) {
		t.Helper()
		if err := s.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for _, name := range names {
		exec(`CREATE KEYSPACE IF NOT EXISTS "` + name + `" WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`)
	}
	wide := make([]string, 0, columns)
	for i := range columns {
		wide = append(wide, fmt.Sprintf("c%02d int", i))
	}
	exec(`CREATE TABLE "` + names[0] + `"."wide" (id int PRIMARY KEY, ` + strings.Join(wide, ", ") + `)`)
	exec(`CREATE TYPE "` + names[0] + `"."address" (street text, city text)`)

	call := func(handler func(*plugin.RequestContext) (any, error), params map[string]string) (any, error) {
		return handler(plugin.NewRequestContext(ctx, plugin.User{}, s, params, nil, nil))
	}

	first, err := call(listKeyspaces, nil)
	if err != nil {
		t.Fatalf("list keyspaces: %v", err)
	}
	if page := first.(plugin.Page[row]); page.NextCursor == "" {
		t.Fatalf("the fixture must span more than one page of keyspaces, got %d", len(page.Items))
	}
	for _, name := range names {
		got, err := call(keyspaceOverview, map[string]string{"keyspace": name})
		if err != nil || got.(row)["name"] != name {
			t.Fatalf("keyspace overview %s = %v, %v", name, got, err)
		}
	}

	typ, err := call(typeOverview, map[string]string{"keyspace": names[0], "name": "address"})
	if err != nil || typ.(row)["name"] != "address" {
		t.Fatalf("type overview = %v, %v", typ, err)
	}

	def, err := call(tableDefinition, map[string]string{"keyspace": names[0], "table": "wide"})
	if err != nil {
		t.Fatalf("table definition: %v", err)
	}
	if cols := def.(row)["columns"].(plugin.Page[row]).Items; len(cols) != columns+1 {
		t.Fatalf("the definition must carry every column: got %d of %d", len(cols), columns+1)
	}
}
