#!/usr/bin/env bash
# Prints one tab-separated line per plugin, read from the plugin's own
# manifest: directory, name, title, version, category label, description.
#
# The manifest is read through a test file supplied with `go test -overlay`, so
# nothing is written into the plugin tree.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
if [ "$#" -gt 0 ]; then
  plugins=("$@")
else
  mapfile -t plugins < <(find "$root/plugins" -mindepth 2 -maxdepth 2 -name go.mod -printf '%h\n' | xargs -n1 basename | sort)
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

for plugin in "${plugins[@]}"; do
  dir="$root/plugins/$plugin"
  [ -f "$dir/go.mod" ] || { echo "no such plugin: $plugin" >&2; exit 1; }
  pkgdir=$(find "$dir/internal" -mindepth 1 -maxdepth 1 -type d | sort | head -n1)
  pkg=$(basename "$pkgdir")
  cat > "$work/$plugin.go" <<GO
package $pkg

import (
	"os"
	"strings"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestZZPrintManifest(t *testing.T) {
	m := New().Manifest()
	category := string(m.Category)
	if info, ok := plugin.CategoryLookup(m.Category); ok {
		category = info.Label
	}
	clean := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	line := strings.Join([]string{"$plugin", m.Name, clean(m.Title), m.Version, category, clean(m.Description)}, "\t")
	if err := os.WriteFile(os.Getenv("MANIFEST_OUT"), []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}
GO
  printf '{"Replace":{"%s":"%s"}}' "$pkgdir/zz_print_manifest_test.go" "$work/$plugin.go" > "$work/$plugin.json"
  MANIFEST_OUT="$work/$plugin.tsv" go -C "$dir" test -count=1 -overlay "$work/$plugin.json" \
    -run '^TestZZPrintManifest$' "./internal/$pkg" >"$work/$plugin.log" 2>&1 || {
    cat "$work/$plugin.log" >&2
    exit 1
  }
  cat "$work/$plugin.tsv"
done
