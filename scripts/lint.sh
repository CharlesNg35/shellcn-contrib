#!/usr/bin/env bash
set -euo pipefail

command -v golangci-lint >/dev/null 2>&1 || {
  echo "golangci-lint not found: https://golangci-lint.run/docs/welcome/install/" >&2
  exit 1
}

if [ "$#" -gt 0 ]; then
  modules=("$@")
else
  mapfile -t modules < <(find plugins shared -mindepth 1 -maxdepth 2 -name go.mod -printf '%h\n' 2>/dev/null | sort)
fi

# golangci-lint must type-check against the Go release the modules target, not
# a newer local default toolchain.
if [ -z "${GOTOOLCHAIN:-}" ]; then
  export GOTOOLCHAIN="go$(awk '$1 == "go" { print $2; exit }' shared/go.mod)"
fi

config="$(pwd)/.golangci.yml"
status=0
for dir in "${modules[@]}"; do
  echo "::group::${dir}"
  (cd "$dir" && golangci-lint run --allow-parallel-runners --config "$config" ./...) || status=1
  echo "::endgroup::"
done
exit "$status"
