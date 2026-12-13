#!/usr/bin/env bash
# Dumps every plugin's manifest projection as JSON and checks them all: a
# release version and no threshold that flags every value.
#
#   scripts/manifest-check.sh [--dump DIR] [plugin...]
#
# --dump keeps the JSON in DIR. The projection is built through a test file
# supplied with `go test -overlay`, so nothing is written into the plugin tree.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
out=""
if [ "${1:-}" = "--dump" ]; then
  out=${2:?--dump needs a directory}
  shift 2
fi
if [ "$#" -gt 0 ]; then
  plugins=("$@")
else
  mapfile -t plugins < <(find "$root/plugins" -mindepth 2 -maxdepth 2 -name go.mod -printf '%h\n' | xargs -n1 basename | sort)
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dump=${out:-$work/manifests}
mkdir -p "$dump"

for plugin in "${plugins[@]}"; do
  dir="$root/plugins/$plugin"
  [ -f "$dir/go.mod" ] || { echo "no such plugin: $plugin" >&2; exit 1; }
  pkgdir=$(find "$dir/internal" -mindepth 1 -maxdepth 1 -type d | sort | head -n1)
  pkg=$(basename "$pkgdir")
  cat > "$work/$plugin.go" <<GO
package $pkg

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestZZDumpManifest(t *testing.T) {
	p := New()
	routes := map[string]plugin.Route{}
	for _, r := range p.Routes() {
		routes[r.ID] = r
	}
	data, err := json.MarshalIndent(plugin.BuildProjection(p.Manifest(), routes), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("MANIFEST_OUT"), append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}
GO
  printf '{"Replace":{"%s":"%s"}}' "$pkgdir/zz_dump_manifest_test.go" "$work/$plugin.go" > "$work/$plugin.json"
  MANIFEST_OUT="$dump/$plugin.json" go -C "$dir" test -count=1 -overlay "$work/$plugin.json" \
    -run '^TestZZDumpManifest$' "./internal/$pkg" >"$work/$plugin.log" 2>&1 || {
    cat "$work/$plugin.log" >&2
    exit 1
  }
done

MANIFEST_DIR="$dump" go -C "$root/shared" test -count=1 -run '^TestManifestDumps$' ./plugintest
