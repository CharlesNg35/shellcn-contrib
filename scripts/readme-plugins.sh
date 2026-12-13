#!/usr/bin/env bash
# Regenerates the plugin table in README.md from the plugin manifests.
# With --check, fails instead of writing when the table is out of date.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
readme="$root/README.md"
start='<!-- plugins:start -->'
end='<!-- plugins:end -->'

grep -qxF "$start" "$readme" && grep -qxF "$end" "$readme" || {
  echo "README.md is missing the $start / $end markers" >&2
  exit 1
}

table=$(mktemp)
updated=$(mktemp)
trap 'rm -f "$table" "$updated"' EXIT

{
  echo "| Category | Plugin | Version | Description |"
  echo "| -------- | ------ | ------- | ----------- |"
  "$root/scripts/manifests.sh" |
    sort -t $'\t' -k5,5 -k3,3f |
    awk -F '\t' '{
      gsub(/\|/, "\\|", $6)
      printf "| %s | [%s](plugins/%s) | %s | %s |\n", $5, $3, $1, $4, $6
    }'
} >"$table"

awk -v start="$start" -v end="$end" -v table="$table" '
  $0 == start { print; while ((getline line < table) > 0) print line; skip = 1; next }
  $0 == end { skip = 0 }
  !skip { print }
' "$readme" >"$updated"

if [ "${1:-}" = "--check" ]; then
  if ! diff -u "$readme" "$updated"; then
    echo "README.md plugin table is out of date; run ./scripts/readme-plugins.sh" >&2
    exit 1
  fi
  echo "README.md plugin table is current"
else
  cp "$updated" "$readme"
fi
