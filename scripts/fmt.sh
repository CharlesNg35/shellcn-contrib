#!/usr/bin/env bash
set -euo pipefail

if command -v golangci-lint >/dev/null 2>&1; then
  config="$(pwd)/.golangci.yml"
  for dir in $(find plugins shared -mindepth 1 -maxdepth 2 -name go.mod -printf '%h\n' | sort); do
    (cd "$dir" && golangci-lint fmt --config "$config" ./...)
  done
else
  find plugins shared -type f -name '*.go' -print0 2>/dev/null | xargs -0 -r gofmt -w
fi
