#!/usr/bin/env bash
set -euo pipefail

package=$(nix build .# --no-update-lock-file --no-link --print-out-paths --print-build-logs)
binary="$package/bin/noctiforge-http"
test -x "$binary"
"$binary" --version | grep -E '^noctiforge-http [0-9]+\.[0-9]+\.[0-9]+'
"$binary" --help | grep -F -- '--config <CONFIG>'
printf 'Default package builds and installs the adapter CLI.\n'
