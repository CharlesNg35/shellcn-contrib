#!/usr/bin/env bash
# golangci-lint's dupl only sees one module at a time; this catches code copied
# between plugins and shared.
set -euo pipefail

threshold="${DUPL_THRESHOLD:-150}"
command -v dupl >/dev/null 2>&1 || {
  echo "dupl not found: go install github.com/mibk/dupl@v1.1.0" >&2
  exit 1
}

report=$(find plugins shared -name '*.go' ! -name '*_test.go' -print | sort | dupl -t "$threshold" -files)
if grep -q '^found' <<<"$report"; then
  echo "$report"
  exit 1
fi
echo "no duplicated code (threshold ${threshold} tokens)"
