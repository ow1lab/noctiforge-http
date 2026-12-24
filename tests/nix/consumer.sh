#!/usr/bin/env bash
set -euo pipefail

consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' EXIT
cp tests/nix/consumer/flake.nix "$consumer/flake.nix"
# Freeze the Git-filtered checkout as a store source, also supporting dirty trees.
# The downstream lock never depends on mutable working-tree contents or GitHub main.
source=$(nix flake archive --json --no-update-lock-file | jq -r .path)
adapter="path:$source"
nix flake lock "$consumer" --override-input adapter "$adapter"
package=$(nix build "$consumer#" --override-input adapter "$adapter" \
  --no-update-lock-file --no-link --print-out-paths --print-build-logs)
"$package/bin/noctiforge-http" --help | grep -F 'Expose configured NoctiForge artifacts over HTTP'
printf 'A separate flake consumes and builds the adapter package.\n'
