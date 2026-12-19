# Hya bundles

This workspace builds the first-party, extra, and example bundles in Hya.
The bundled sources follow [hya-bundles at 08cb3ea](https://github.com/chrono-foundry/hya-bundles/commit/08cb3ea8056e1296d84789be3618723972bed10f).
Keep `shared/bus-build.rs` relative to this nested workspace. When updating
the sources, check the runtime versions against published history and use the
matching host support for child sessions and tool permissions.

Use `hya bundle search --remote ""` to discover
packages or `hya bundle install hya-extra/jev-model-router -y` to install one.

For [offline benchmark runs](extra/oneshot/README.md), install the
`benchmark` profile. It adds only `hya-extra/oneshot` to `default`. The
package activates only on a fresh local `hya exec --oneshot --time-budget SECS`.

New releases omit the temporarily deprecated `hya/hashline` override. The
signed catalog keeps its historical versions for older clients. Use the
built-in file tools and exact-text `edit` with `old` and `new`.

## Authoring with hya-bus

Choose the interface that corresponds to the bundle manifest.

- Native bundles import `hya_bus` for registration, host calls and routing.
  Keep Native ABI v3 as the library boundary. Only
  [hya-bus-transport](crates/hya-bus-transport/src/lib.rs) depends directly
  on the wire crate for media constants, decoding and the service model stream.
  Ordinary host calls and broadcast hooks do not need a capability directory.
- JavaScript processes use [ProcessBus](shared/hya-bus-process/README.md)
  over the host's process v1 JSON-RPC protocol. Source packages carry a copy
  of the adapter as an asset. The Anthropic build inlines it.
- Resource, agent, command, TUI and MCP-only bundles use the declarative
  manifest. These have no backend entry to register or extra process to start.

The [Goal](tests/hya-bus/README.md) and [Loop](tests/hya-bus/loop-evaluator/README.md)
drivers optionally discover a provider through interface 16. Authorize the
caller, provider, operation, revision and schema digest explicitly. Only grant
a provider access to transcripts it is allowed to read. Missing routes keep
the existing hook or model behavior. After selecting a provider, a failed
invocation cannot trigger a second delivery through a fallback. Loop keeps
its existing fail-open stop check. Both evaluator fixtures live outside the
official inventory.

## Building the Native ABI v3 workspace

Every official native bundle targets Native ABI v3 only; packaging rejects any
other `abi_version`. The host and SDK come from this same checkout.

Start at the repository root with Python 3.11+, PyYAML, Bun and 7-Zip:

```sh
cargo build --locked -p xtask -p hya-backend
export HYA_BIN="$PWD/target/debug/hya"
XTASK="$PWD/target/debug/xtask"
cd bundle
export CARGO_TARGET_DIR="$PWD/target"
bash scripts/setup-abi-sdk.sh --host .. --xtask "$XTASK" \
  --target "$(rustc -vV | sed -n 's/^host: //p')" --out sdk
python3 scripts/prepare-bus-sdk.py --require-release
python3 scripts/package.py "$XTASK" portable dist
python3 scripts/package.py "$XTASK" native dist .abi-sdk-v3/abi-manifest.json
python3 scripts/check-bus.py dist
python3 scripts/test-process-bundles.py dist
python3 scripts/test-bus-drivers.py .. dist "$(mktemp -d)"
python3 scripts/test-native-v3.py "$HYA_BIN" dist
python3 scripts/test-goal-review.py "$HYA_BIN" dist
python3 scripts/test-loop-review.py "$HYA_BIN" dist
python3 scripts/test-plan-command.py "$HYA_BIN" dist
```

Packaging checks each library's `hya_v3_entry` export and verifies the
archives with `HYA_BIN` when it is set. The real-host suite
uses isolated configuration, a local model, and the same archives it installs.
The host's `bundle verify --conformance` exercises its dedicated ABI
fixture, which exports a tool named `conformance`, a service, a diagnostic
stream, and the SessionStore grant. The shipped bundles use package verification
and the real-host suite to exercise their own interfaces.

### SDK compatibility

Production builds require SDK layout 4, the packaged `hya-bus` crate and the
`binary_driver` entry in `sdk_features`. CI and release builds check the
actual Goal and Loop archives on the host. Both direct binary calls and
ordinary driver invocations must succeed with a grant, fall back or return
a missing provider after revocation, and succeed again after reauthorization.
The JavaScript check needs 7-Zip and Bun. It extracts each process into its
own directory before exercising the installed adapter and reverse calls.

This repository builds only against the layout 4 SDK packaged from the same
checkout. `scripts/setup-abi-sdk.sh` and `scripts/test-bus-drivers.py` run
`prepare-bus-sdk.py --require-release`, which stops with an error for any other
layout or an SDK without `binary_driver`. No job here builds against an older
SDK. Without the flag the script still writes a local `hya-bus` re-export into
an unpacked layout 3 SDK that lacks it, such as the released 0.67.0 SDK, with
directory calls disabled; only `scripts/test-bus-gates.py` uses that path.

Run `scripts/check-bus.py` after both package builds in a single-target output
directory. It matches package IDs, runtime kinds, source directories and
versions to the manifests, checks native dependencies and process assets,
and includes all declarative bundles.

### Multi-agent stream governor defaults

When `hya/multi-agent` starts without an explicit host `[admission].streams`
override, it configures three reserved host stream tiers aligned with the
host's CPU-scaled `StreamGovernorPolicy`:

- **Depth 0 (foreground root sessions):** `64` concurrent provider streams.
- **Depth 1 (child subagents):** `(cpus * 8).clamp(16, 256)`.
- **Depth 2+ (nested subagents):** `(cpus * 6).clamp(12, 128)`.

Any explicit `[admission].streams` configuration in the host `config.toml`
takes precedence over these defaults. On older hosts whose default depth-0 step
limit is lower than `64` (e.g. `steps = [56, ...]`), effective depth-0
concurrency remains bounded by the host's step limit unless `[admission].steps`
is also raised.

## Testing and previewing bundle TUIs

The TUI tests load `@hya/tui-sdk` from the parent workspace. From `bundle/`:

```sh
bun test extra/ examples/mini-agents/tui/ builtin/
```

To see a bundle TUI while you edit it, run `bun run dev` in the hya
checkout's `packages/hya-tui`. It loads every bundle here, reloads a bundle
when you save one of its files, and offers each bundle's
`tui/*.scenario.ts` scenarios on its page. See hya's
`docs/contributing/tui-dev.md`.

## Single-file installation preview

After packaging both lanes, run from `bundle/` with an isolated home:

```sh
python3 scripts/catalog.py dist
export HYA_HOME="$(mktemp -d)"
url="file://$PWD/dist/registry.json"
"$HYA_BIN" bundle search --remote --registry "$url" ""
"$HYA_BIN" bundle install --registry "$url" --profile default -y
```

This preview is local, never official. The v1 snapshot embeds a v2 `index`,
`profiles` keyed by name and `bundles` keyed by ID. Relative artifact URLs
resolve beside the snapshot. For a signed release, `scripts/catalog.py dist
--tag bundle-vX.Y.Z --commit FULL_SHA` consumes the three native inventories,
portable inventory, SDKs and detached proofs and updates `bundle/registry.json`.
HTTPS snapshots and catalogs declaring a release or official packages require a `registry.json.sigstore.json` proof from the Hya
`release-bundle.yml` tag workflow and a signed advisory feed. The default
client remains on v2 until a signed catalog has been published.

## Release gates (not a client cutover)

The [distribution workflow](../.github/workflows/release-bundle.yml) runs the
host-native test matrix on PRs and manual dispatch. Neither event publishes.
Release jobs require the canonical repository, the `release-bundles` environment,
`BUNDLE_PUBLISH_ENABLED=true`, protected tags and a reviewed main commit. Keep
the variable unset until publication is explicitly authorized. Configure required
reviewers and allow Actions to propose PRs before enabling it. A generated PR
is not an approval: use a manual CI run if GitHub suppresses workflow events
created by its own token.

* Review `advisory-entries.json` first. A protected `advisories-v<integer>` tag
  produces an independently signed feed PR. The weekly check warns after 14
  days; the installer normally rejects feeds older than 30 days. Merge that
  feed before a bundle release. No host or bundle release is created for it.
* The initial historical lock is derived from the v2 tree at `0169000` (v0.5.9).
  Reconcile it with the final pre-cutover inventory, including any later releases.
  `python3 scripts/archive-history.py --extract /path/to/v2 --out history.lock.json`
  regenerates it from a local export. It is not a copy of the packages.
  Supply the original packages and detached proofs under `<old-tag>/<filename>`
  in a `bundle-history-v1` Actions artifact on this repository, selecting its
  run with `BUNDLE_HISTORY_RUN_ID`. Original source recipes are not advertised
  until independently migrated. Only the first catalog needs this artifact.
* A protected `bundle-vX.Y.Z` tag signs packages and SDKs, checks historical
  sizes, hashes and signatures, publishes with `--latest=false`, then proposes
  the signed catalog. Review the PR independently. If publication succeeds but
  the PR fails, recover the exact signed pair from the existing release, check
  against main and propose it without recreating the tag or the release.
* From this directory `python3 scripts/test-snapshot.py "$HYA_BIN" dist` tests
  the default profile with a temporary test root. Add `--bot /path/to/bot
  --cache /path/to/.deps` to test the Bot's exact historical pins and cached
  offline installation. Fixture proofs must never be published.

Before changing any default, verify the actual signed URL on all three targets,
including existing installs, pinned mirrors, Bot and SDK source builds. A client
cutover is a separate review. Do not retire the old distribution or lower a
catalog revision to roll back; publish a new reviewed revision instead.
