# Architecture & Contributing

Welcome to the Hya codebase! This guide explains how Hya fits together, where each subsystem lives, and how to build, preview, and test changes locally.

---

## Architecture

![Hya Architecture](../assets/hya-architecture.svg)

Four core invariants hold the workspace together:

1. **Event-sourced single source of truth** — Every durable change in a session (prompts, completed model parts, tool calls/results, token usage, permission outcomes, and bundle `Event::Extension` records) appends to the SQLite WAL `event_log` (`crates/hya-store/src/store`) and folds through one deterministic pure function: `Projection` in `crates/hya-native-v3-wire/src/domain` plus registered bundle `ProjectionReducer`s. Live streaming tokens fly over memory with `seq = 0` for instant UI feedback, while finished blocks commit in atomic batches with `seq > 0`. **Never add a parallel mutable read model** in the backend or TUI that can drift from replay.
2. **Three-primitive Kernel + modular `.hyabundle` extensions** — At the center of `crates/hya-engine/src/core_kernel` sits a tiny agent loop with only three context mutations (**Model append**, **Tool append**, and **Rewrite** auto-compaction at 80% context capacity) plus built-in bare tools (`read`, `write`, `edit`, `bash`, `grep`, `todo`, `rewrite`, and `skill`). Everything else—hashline editing, LSP/formatters, web search, plan/goal/loop drivers, sleeping episodic subagents, channels, workflows, gentler compaction passes, and extra LLM provider codecs—ships as modular `.hyabundle` packages over [Native ABI v3](native-abi.md) while execution authority stays in the host planes.
3. **Persistent single-writer daemon + single-port `hya.v2` & blind Relay** — One background `hya server` process owns `sessions.db` via `<db>.runtime-owner.lock` (advertising its local address in `<db>.server.json`) and has **no working directory of its own**. Every session attaches to a client-chosen **Project** (multi-root workspace with lazy catalog loading) or scratch folder, so one daemon can serve many repositories simultaneously. `crates/hya-backend/src/server` serves `/v2` HTTP/JSON+SSE+WebSocket and `V2Grpc` on a single port ([`hya.v2` Protocol](protocol-and-sdk.md)), while `crates/hya-relay-net/src/relay_net` tunnels remote connections end-to-end with `Noise_NKpsk0` through a stateless, zero-key `hya proxy`.
4. **Single interactive frontend (`packages/hya-tui`)** — Rendering never happens in Rust. `packages/hya-tui` (TypeScript + OpenTUI on Bun) is the sole interactive UI, reading the server projection over `hya.v2` and hosting confined `@hya/tui-sdk` v2 bundle panes (`packages/hya-tui-sdk`). To run in a browser, `packages/hya-tui-web` stays completely generic—spawning the exact same TUI on a real OS PTY and streaming frames to `xterm.js` over WebSocket.

### Codebase engineering rules

- **No panics and complete docs in library crates:** Workspace Clippy and rustc lints deny `.unwrap()`, `.expect()`, and undocumented public items (`missing_docs`) in library code. Return typed errors instead of crashing the daemon.
- **Strict ring & core/bundle boundaries:** Enforced by `crates/xtask/boundary.toml`. Inner rings never depend on outer rings, and core identifiers never hardcode bundle domain words (`subagent`, `workflow`, `goal`, `channel`, `lsp`, etc.).
- **Box large async trait futures:** Core traits whose implementations construct deep async state machines (`Tool`, `HostRuntime`, provider codecs) return `BoxFuture<'a, T>` rather than `#[async_trait]` to keep Rust trait-solver `Send` proofs fast.
- **Synchronized contracts & docs:** Any change to a shared contract (`proto/hya/v2`, `proto/hya/native/v3`, `public/schema/v3`, or TUI mirrors) updates codegen and user/developer docs in the **same commit**.

---

## Workspace & Crate Map

First-party bundles live in [`chrono-foundry/hya-bundles`](https://github.com/chrono-foundry/hya-bundles) and publish to [`chrono-foundry/hya-registry`](https://github.com/chrono-foundry/hya-registry). This repository contains the core host, wire contracts, SDKs, frontend, and test harnesses:

| Path | Ring / Role | What lives here |
| --- | --- | --- |
| `crates/hya-native-v3-wire` | Foundation (`r0`) | Native ABI v3 C header (`crates/hya-native-v3-wire/include/hya_bundle.h`), wire codec, canonical `Event` / `Envelope` types, and the deterministic `Projection` reducer (`crates/hya-native-v3-wire/src/domain`). |
| `crates/hya-abi-v3-conformance` | Conformance (`r1`) | Supervised ABI v3 reference runner checking handshake, reverse RPCs, slab ownership, conduits, and forward-degradation profiles. |
| `crates/hya-plugin-bun` | Sidecar (`r1`) | Bun JS extension stdio JSON-RPC adapter (`crates/hya-plugin-bun/adapter`). |
| `crates/hya-plugin-claude` | Sidecar (`r1`) | Claude Code plugin importer and hook adapter (`crates/hya-plugin-claude/adapter`). |
| `crates/hya-api` | Contract (`r2`) | Generated `proto/hya/v2` types, error table, `tonic` gRPC stubs, and the `hya_api::sdk` Rust HTTP/SSE client + `SessionMirror`. |
| `crates/hya-version` | Host (`entry`) | Build-time host/ABI version constants and XDG path resolution (`crates/hya-version/build.rs`). |
| `crates/hya-relay-net` | Host (`entry`) | End-to-end `Noise_NKpsk0` relay tunnel, proxy, and bridge transport (`crates/hya-relay-net/src/relay_net`). |
| `crates/hya-store` | Host (`entry`) | SQLite WAL v2 `store`, `.hyabundle` preparation (`bundle`), and Sigstore verification (`bundle_trust`). |
| `crates/hya-tools` | Host (`entry`) | LLM `provider` codecs/router, `tool` permissions & `ProjectScope`, `plugin` (MCP & JSON-RPC), and `code_mode` (QuickJS-NG). |
| `crates/hya-engine` | Host (`entry`) | Three-primitive `core_kernel`, turn orchestration `engine`, and Native ABI v3 `tool_loader`. |
| `crates/hya-backend` | Host (`entry`) | Unified `hya` binary, CLI, daemon, `acp`, `app`, `bundle_tooling`, `migrate`, and `/v2` `server` (re-exporting the split host crates). |
| `crates/hya-bundle-sdk` | Bundle SDK | Standalone Rust SDK (`BundleAuthor`, `Tools`, `Reducers`, `Conduit`, `TestHost`) for authoring Native ABI v3 `cdylib` bundles. |
| `crates/hya-e2e` | Tooling | Process-level E2E suite driving the real `hya` binary against a scripted `FakeLlm` (`crates/hya-e2e/matrix.toml`). |
| `crates/xtask` | Tooling | Workspace automation: `gen-api`, `gen-native`, `gen-relay`, `gen-plugin`, `check-abi-v3`, `check-native`, `matrix-check`, `package-abi-v3-sdk`, and `prune-target`. |
| `packages/hya-tui` | Client | Interactive Bun + `@opentui/solid` terminal frontend (`hya.v2` HTTP/SSE & gRPC clients, core panes, overlays). |
| `packages/hya-tui-sdk` | Client | `@hya/tui-sdk` v2 package and sandboxed QuickJS WASM / JSC extension host process. |
| `packages/hya-tui-web` | Client | Generic real-PTY + `xterm.js` browser WebUI host (`:3250`) and `packages/hya-tui-web/e2e` PTY seam specs. |
| `proto/hya/v2` | Schema | Canonical 15-service `hya.v2` Protobuf contract (paired with `proto/hya/native/v3` and `proto/hya/relay/v1`). |

### Where should my change go?

| If you are changing... | Edit here |
| --- | --- |
| Wire `Event` / `Event::Extension`, ID types, or `Projection` folding | `crates/hya-native-v3-wire/src/domain` and `crates/hya-native-v3-wire/src/codec.rs` |
| `/v2` HTTP routes, gRPC methods, or wire error codes | `proto/hya/v2` → `cargo run -p xtask -- gen-api` → `crates/hya-backend/src/server` |
| Kernel loop, 80% `Rewrite` trigger, or bare-mode tools | `crates/hya-engine/src/core_kernel` |
| Turn orchestration, hooks, or catalog overlays | `crates/hya-engine/src/engine` and `crates/hya-backend/src/app` |
| Permissions, `ProjectScope`, URI handles, or ABI v3 loader | `crates/hya-tools/src/tool` and `crates/hya-engine/src/tool_loader` |
| SQLite WAL schema, `bundle_state` / `bundle_claim`, or single-writer locks | `crates/hya-store/src/store` |
| Provider router, OpenAI-compatible transport, or Code Mode | `crates/hya-tools/src/provider` and `crates/hya-tools/src/code_mode` |
| `hya bundle` CLI, `.hyabundle` packaging, or Sigstore verification | `crates/hya-store/src/bundle`, `crates/hya-backend/src/bundle_tooling`, and `crates/hya-store/src/bundle_trust` |
| Core TUI layout, slash commands, keybindings, or `@hya/tui-sdk` | `packages/hya-tui` and `packages/hya-tui-sdk` |

---

## Local Setup & Building

### Prerequisites

- **Rust toolchain** pinned in `rust-toolchain.toml` (`1.100.1` with `rustfmt` and `clippy`; workspace MSRV `1.91`, edition `2024`).
- **Bun `1.4.2+`** for `packages/hya-tui`, `packages/hya-tui-web`, `packages/hya-tui-sdk`, and plugin adapters.
- **Git** and standard C build tools (`build-essential pkg-config` on Linux; Xcode Command Line Tools on macOS).
- **Node.js `>=22.23.4`** (optional, only when previewing or checking the Astro Starlight site in `docs/site`).

### Build the core binary & install bundles

```sh
(cd packages/hya-tui && bun install --frozen-lockfile)
(cd packages/hya-tui-web && bun install --frozen-lockfile)
(cd packages/hya-tui-sdk && bun install --frozen-lockfile)  # the hya-tui extension tests run the SDK
cargo build-core

# Optional: install the official 21-bundle default profile into ~/.local/share/hya/bundles/
./target/debug/hya bundle install --profile default -y

# Run interactive mode (or pass --bare for zero bundles, --bundles <spec> for a subset)
./target/debug/hya
```

`cargo build-core` is a Cargo alias for `cargo build -p hya-backend --bin hya` using line-table debuginfo (`debug = "line-tables-only"`, zlib-compressed on Linux alongside `--discard-all` so `RUST_BACKTRACE=1` resolves workspace function + `file:line` frames while keeping binaries small and links fast). When you need full DWARF variable inspection in `gdb` or `lldb`, build with `cargo build --profile dev-full -p hya-backend --bin hya`.

To sweep stale Cargo build hashes and orphaned artifacts under `target/` without cooling your active incremental cache:

```sh
cargo prune-target            # keeps build-core, test, and clippy warm
cargo prune-target --compact  # minimal dev-only footprint
```

*(For air-gapped mirrors and source installs, see [Offline Mirrors & Source Builds](../advanced/offline-and-source.md).)*

---

## TUI Development

Always verify TUI visuals in a browser rather than scraping `tmux` or `script`.

### Fast loop against the mock backend (hot reload)

`bun run dev` inside `packages/hya-tui` launches the TUI inside `packages/hya-tui-web` against an in-memory `FakeBackend` (`packages/hya-tui/test/support/mockBackend.ts`)—no Rust binary or API key needed—and hot-reloads in 150 ms whenever you save a file under `packages/hya-tui/src`:

```sh
cd packages/hya-tui
bun run dev                                  # mock server :7680, browser UI http://127.0.0.1:7681/
bun run dev --bundle /path/to/bundle         # load a specific bundle's TUI extension
bun run dev --seed ./my-seed.ts              # preload custom sessions, transcripts, or extension state
bun run dev --terminal                       # run directly in your current terminal instead of WebUI
```

| `bun run dev` flag | Default | Purpose |
| --- | --- | --- |
| `--port N` / `--tui-port N` | `7680` / `7681` | Ports for the mock `hya.v2` server and `packages/hya-tui-web` browser host. |
| `--bundles DIR` / `--bundle DIR` | sibling `hya-bundles/bundles` | Load all TUI bundles under `DIR`, or one repeatable bundle directory. |
| `--dir DIR` | `$PWD` | Mock Project directory passed to the TUI. |
| `--seed FILE` | none | Seed `FakeBackend` with canned transcripts, `onTurn` handlers, and extension views. |

### Testing against the real Rust backend

```sh
cargo build-core
HYA_BIN=target/debug/hya bun packages/hya-tui-web/src/main.ts --port 7681 -- \
  bun packages/hya-tui/src/main.ts --dir "$PWD"
```

The WebUI host answers `/pty`, `/input-config`, and the built page only when the `Host` header is `127.0.0.1`, `localhost`, `[::1]`, or the `--host` name, each with the bound port; any other `Host` gets 403. The `/pty` WebSocket also requires an `Origin` that matches that `Host`. With `--host 0.0.0.0`, the host is therefore reachable only by the names above, not by a LAN address.

Keep core keyboard shortcuts browser-safe: never bind an action *exclusively* to `Ctrl/Cmd+W`, `T`, `N`, `L`, `Tab`, or `Ctrl+Tab`, which browsers intercept before the WebUI sees them.

---

## Testing

Locally, **test only the components your change touches**—GitHub Actions (`.github/workflows/ci.yml`) runs full path-scoped suites automatically.

### 1. Automated changed-component check

Run the narrow checker before finishing any change:

```sh
python3 scripts/check-changed.py
```

It runs `cargo fmt --check`, `cargo clippy`, and `cargo test` on modified Rust crates, `bun run typecheck && bun test` on modified Bun packages, and checks contract codegen. If you changed a crate's public API, also test its direct dependents:

```sh
cargo tree --workspace -i <crate> --depth 1 -e normal,dev --prefix none
```

### 2. Boundary, contract & test tiers

| What you touched | Command to run |
| --- | --- |
| **Crate rings, core/bundle boundary, or repo rules** | `cargo test -p xtask --all-features` and `python3 .github/scripts/check_repo_text.py` |
| **Single Rust integration module** (one `tests/it/main.rs` binary per crate) | `cargo test -p hya-backend --test it <module_filter>` |
| **TUI components, keybindings, or overlays** (`testRender` + `FakeBackend`) | `cd packages/hya-tui && bun run typecheck && bun test` (add tests in `packages/hya-tui/test` via `packages/hya-tui/test/support/appHarness.tsx`) |
| **Terminal PTY, launcher, daemon, or transport seams** | Put real-PTY specs in `packages/hya-tui-web/e2e` and run `HYA_BIN="$PWD/../../target/debug/hya" bun run test:tui-exp:parity -- e2e/<spec>.ts` from `packages/hya-tui-web` |
| **Process E2E scenarios** (`crates/hya-e2e` + `FakeLlm`) | `cargo test -p hya-e2e --test it <pNN_name>:: -- --test-threads=4` (run `cargo run -p xtask -- matrix-check` if adding/renaming scenarios; assert real disk/session/tool-result outcomes, never just request counts) |
| **`proto/hya/v2`, `proto/hya/native/v3`, `proto/hya/relay/v1`, or plugin wire** | `cargo run -p xtask -- gen-api`, `gen-native` + `check-native`, `gen-relay`, or `gen-plugin` |
| **Documentation & `public/schema/v3` samples** | `cargo test -p hya-backend --test it config_schema` (validates every ```` ```toml ```` block in `docs/`), `npm --prefix docs/site run check`, and `node docs/site/scripts/ci-check.mjs` (verifies Astro build, zero broken links, and sidebar wiring in `docs/site/astro.config.mjs`) |

### Linux and macOS performance checks

Use the same Rust profile, concurrency, file descriptor limit and workload on
both hosts. Run the following from the repository root on an otherwise idle machine.

```sh
cargo test -p hya-engine --lib workspace_idle_and_single_edit_cost -- --nocapture
cargo build -p hya-backend --bin hya -p hya-e2e --example bench_e2e_server
target/debug/examples/bench_e2e_server --hya-bin "$PWD/target/debug/hya" --profile bash --duration-secs 10 --json
```

The watcher test reports the initial inventory, idle reconciliation and one edit
for 1,024 files. Compare Bash completions per second including drain time across
several runs. The server benchmark samples open descriptors every 50 ms.
Linux reports its RSS high-water mark. macOS reports the largest sampled RSS,
so brief peaks between samples can be missed.

To preview the documentation site locally with hot reload, run `cd docs/site && npm ci && npm run dev -- --port 4321`.

---

## Releasing

**Do not bump versions or edit `CHANGELOG.md` in regular PRs**—`.github/scripts/check_repo_text.py` rejects version/changelog edits unless a maintainer labels the PR `release`.

When preparing a requested release:

1. **Align unified host versions:** Root `versions.toml` is the single source of truth for `version`, `minimum_backend_version`, and `abi_version`. Mirror `version` across `Cargo.toml`, `crates/hya-backend/Cargo.toml`, `packages/hya-tui/frontend-version.ts` (`frontendVersion`), `README.md`, and the top `# <version>` heading of `CHANGELOG.md` (no `v` prefix; archive the previous `CHANGELOG.md` to `docs/changes/CHANGELOG_<old>.md`). All other internal crates keep placeholder `0.0.0`, while `@hya/tui-sdk` (`packages/hya-tui-sdk/package.json`) and bundles in `chrono-foundry/hya-bundles` version independently.
2. **Verify metadata & installer:** Run `cargo test -p xtask -p hya-backend --features xtask/codegen` and `bash tests/hya_install_script.sh`.
3. **Tag `main` with `vX.Y.Z`:** Push the release commit to `main` first and wait until its `ci-gate` check is green, then push an annotated `v<version>` tag (e.g. `v0.59.0` for stable or `v0.59.0-rc.1` for pre-release; bare versions without `v` or split prefixes are rejected). Same-repo `release`-labelled PRs and unreleased `main` commits automatically pre-stage the verified platform archives, ABI v3 SDKs, and conformance kits; `.github/workflows/release.yml` fails unless the tagged commit is on `main` with a successful `ci-gate` (rerun the workflow once CI is green), then restores those pre-staged artifacts (or falls back to building them on a miss), signs `SHA256SUMS` and the ABI v3 SDK/kit archives with keyless Sigstore Rekor v2 bundles, and publishes the platform archives, `ABI-SDK-SHA256SUMS`, and Sigstore bundles automatically. Never manually publish releases or drafts in the GitHub UI—always push the `v<version>` tag so `release.yml` serializes signing and `latest` promotion under `OfficialPolicy`. If retracting a bad release tag, always run `gh release delete <tag> --cleanup-tag --yes` so no orphaned draft release remains.
