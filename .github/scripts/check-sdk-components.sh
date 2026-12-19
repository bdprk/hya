#!/usr/bin/env bash
# Exercise exactly the archives we distribute, outside the host workspace.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
dist=${1:-$scratch/dist}
if [[ $# == 0 ]]; then
  python3 scripts/package-sdk-components.py --out "$dist"
fi
mkdir "$scratch/client" "$scratch/tui"
tar -xzf "$dist"/hya-client-sdk-*.tar.gz -C "$scratch/client"
tar -xzf "$dist"/hya-tui-sdk-*.tar.gz -C "$scratch/tui"
(
  cd "$scratch/client"
  cargo test --offline --locked -p hya-api --features client --test it
)
(
  cd "$scratch/tui"
  bun install --frozen-lockfile
  bun run typecheck
  bun -e 'import {defineTuiExtension} from "./src/index.ts"; const extension = {activate() {}}; if (defineTuiExtension(extension) !== extension) throw Error("extension contract changed")'
)
