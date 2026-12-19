#!/usr/bin/env bash
# Build and test the very archives uploaded by the release matrix.
set -euo pipefail
cd "$(dirname "$0")/.."
host=$(cd .. && pwd)
export HYA_BIN="$host/target/debug/hya" HYA_HOST_TARGET="$host/target"
export HYA_HOME="$RUNNER_TEMP/home"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_TARGET_DIR="$HYA_HOST_TARGET"
unset HYA_PROFILE HYA_CONFIG
xtask="$HYA_HOST_TARGET/debug/xtask"
target=$(rustc -vV | sed -n 's/^host: //p')
[[ "$target" == "$1" ]]
(cd .. && cargo build --locked -p hya-backend -p xtask)
export CARGO_TARGET_DIR="$PWD/target"
python3 scripts/test-bus-gates.py
python3 scripts/test-catalog.py
bash scripts/setup-abi-sdk.sh --host .. --xtask "$xtask" --target "$target" --out sdk
cargo test -p hya-bundle-native-v3 --test tool_descriptors
python3 scripts/package.py "$xtask" native dist .abi-sdk-v3/abi-manifest.json
python3 scripts/package.py "$xtask" portable dist
python3 scripts/check-bus.py dist
python3 scripts/test-process-bundles.py dist
python3 scripts/test-bus-drivers.py .. dist "$RUNNER_TEMP/drivers"
python3 scripts/test-goal-bus.py "$HYA_BIN" "$RUNNER_TEMP/drivers"
python3 scripts/catalog.py dist
python3 scripts/test-snapshot.py "$HYA_BIN" dist
python3 scripts/test-oneshot.py "$HYA_BIN" dist/registry.json
url="file://$PWD/dist/registry.json"
"$HYA_BIN" bundle install --registry "$url" --profile default -y
"$HYA_BIN" bundle list --json > "$RUNNER_TEMP/list.json"
python3 - "$RUNNER_TEMP/list.json" <<'PY'
import json, sys
pins = json.load(open('dist/registry.json'))['profiles']['default']['bundles']
actual = [r['name']+'@'+r['version'] for r in json.load(open(sys.argv[1]))]
if sorted(pins) != sorted(actual):
    raise SystemExit(f'installed profile differs: {actual}')
PY
publish="$RUNNER_TEMP/publish"
mkdir -p "$publish"
cp dist/*-"$target".hyabundle dist/inventory-"$target".json sdk/*.tar.gz "$publish/"
if [[ "$target" == x86_64-unknown-linux-gnu ]]; then
  cp dist/*-any.hyabundle dist/inventory-any.json "$publish/"
fi
