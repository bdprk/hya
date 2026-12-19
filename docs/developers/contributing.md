# Architecture & Contributing

Welcome to the Hya codebase! This guide explains how Hya fits together, where each subsystem lives, and how to build, preview, and test changes locally.

---

## Architecture

![Hya Architecture](../assets/hya-architecture.svg)

Four core invariants hold the workspace together:

1. **Event-sourced single source of truth** — Every durable change in a session (prompts, completed model parts, tool calls/results, token usage, permission outcomes, and bundle `Event::Extension` records) is appended through `hya_session::store::ports::EventWriter`. The default SQLite adapter persists it in `event_log`. Replay uses `Projection` in `crates/hya-domain/src/domain` plus registered bundle `ProjectionReducer`s. Live streaming tokens fly over memory with `seq = 0` for instant UI feedback, while finished blocks commit in atomic batches with `seq > 0`. **Never add a parallel mutable read model** in the backend or TUI that can drift from replay.
2. **Three-primitive Kernel + modular `.hyabundle` extensions** — At the center of `crates/hya-engine/src/core_kernel` sits a tiny agent loop with only three context mutations (**Model append**, **Tool append**, and **Rewrite** auto-compaction at 80% context capacity) and a registry supplied at construction. By default the application installs the bare tools from `hya-builtins` (`read`, `write`, `edit`, `bash`, `grep`, `todo`, `rewrite`, and `skill`). Everything else—LSP/formatters, web search, plan/goal/loop drivers, sleeping episodic subagents, channels, workflows, gentler compaction passes, and extra LLM provider codecs—ships as modular `.hyabundle` packages over [Native ABI v3](native-abi.md) while execution authority stays in the host planes.
3. **Persistent single-writer daemon + single-port `hya.v2` & blind Relay** — One background `hya server` process owns `sessions.db` via `<db>.runtime-owner.lock` (advertising its local address in `<db>.server.json`) and has **no working directory of its own**. Every session attaches to a client-chosen **Project** (multi-root workspace with lazy catalog loading) or scratch folder, so one daemon can serve many repositories simultaneously. `crates/hya-server/src/server` serves `/v2` HTTP/JSON+SSE+WebSocket and `V2Grpc` on a single port ([`hya.v2` Protocol](protocol-and-sdk.md)), while `crates/hya-relay-net/src/relay_net` tunnels remote connections end-to-end with `Noise_NKpsk0` through a stateless, zero-key `hya proxy`.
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
| `crates/hya-domain` | Foundation (`r0`) | Canonical events, identifiers, values and deterministic projection reducers shared by the host and SDK. |
| `crates/hya-native-v3-wire` | Foundation (`r0`) | Native ABI v3 C header, generated messages, codecs and the compatibility re-export `hya_native_v3_wire::domain`. |
| `crates/hya-proto-build` | Foundation (`r0`) | Shared Protobuf code generation selected by each build script. |
| `crates/hya-protojson` | Foundation (`r0`) | Protobuf JSON support shared by the API and native wire types. |
| `packages/hya-plugin-protocol` | Foundation (`r0`) | Shared protocol used by both sidecars. |
| `crates/hya-native-v3-transport` | Transport (`r1`) | Shared negotiation, executor, conduits and ownership of native payloads. |
| `crates/hya-abi-v3-conformance` | Conformance (`r1`) | Supervised ABI v3 reference runner checking handshake, reverse RPCs, slab ownership, conduits, and forward-degradation profiles. |
| `crates/hya-plugin-bun` | Sidecar (`r1`) | Bun JS extension stdio JSON-RPC adapter (`crates/hya-plugin-bun/adapter`). |
| `crates/hya-plugin-claude` | Sidecar (`r1`) | Claude Code plugin importer and hook adapter (`crates/hya-plugin-claude/adapter`). |
| `crates/hya-api` | Contract (`r2`) | Generated `proto/hya/v2` types, error table, `tonic` gRPC stubs, and the `hya_api::sdk` Rust HTTP/SSE client + `SessionMirror`. |
| `crates/hya-version` | Host (`base`) | Build metadata, session handoff versions, release constants and per-user paths. |
| `crates/hya-model` | Host (`base`) | Model requests, provider interfaces, routing and shared catalog values. |
| `crates/hya-session` | Host (`base`) | Session log, projection, replay, storage contracts, predecessor lookup and handoff pins. |
| `crates/hya-bundle-catalog` | Host (`contracts`) | Prepared manifests, runtime decoding, bundle selection and verified profile snapshots. |
| `crates/hya-plugin-wire` | Host (`contracts`) | Process plugin protocol shared by the plugin host and provider adapters. |
| `crates/hya-tool-runtime` | Host (`contracts`) | Tool registry, permissions, project scopes, jobs, deadlines and host capabilities. |
| `crates/hya-bundle-package` | Host (`package`) | Prepare, inspect and package `.hyabundle` archives. |
| `crates/hya-runtime-catalog` | Host (`catalog`) | Live catalog snapshots, generation leases, hooks, bundle API dispatch and the session capability directory. |
| `crates/hya-engine` | Host (`engine`) | Kernel, session orchestration, guarded writes, runtime binding and turn lifecycle. |
| `crates/hya-builtins` | Host (`adapters`) | Default tool implementations and their registry. |
| `crates/hya-code-mode` | Host (`adapters`) | QuickJS-NG Code Mode adapter. |
| `crates/hya-native-v3-host` | Host (`adapters`) | Native libraries, peer protocol and capability-scoped RPC dispatch. |
| `crates/hya-plugin-host` | Host (`adapters`) | MCP, plugin processes and JSON-RPC. |
| `crates/hya-providers` | Host (`adapters`) | HTTP and process provider implementations, codecs and transport retries. |
| `crates/hya-bundle-trust` | Host (`support`) | Package signatures, Sigstore verification and official package policy. |
| `crates/hya-install-layout` | Host (`support`) | Release directories, installation leases, cleanup and shared database paths. |
| `crates/hya-relay-net` | Host (`support`) | Relay tunnel, proxy and bridge transport. |
| `crates/hya-relay-host` | Host (`relay`) | Registration, local profile storage, identity, device rooms, stream admission and handoff, independent of the application and HTTP server. |
| `crates/hya-sqlite-migrations` | Host (`support`) | SQLite migration mechanics shared by independent schemas. |
| `crates/hya-bundle-registry` | Host (`services`) | Installed package database, profile overrides, verification and installation plans. |
| `crates/hya-daemon` | Host (`handoff`) | Discovery and cross-version handoff protocol. |
| `crates/hya-store` | Host (`services`) | Single-writer SQLite session log and its storage capability implementations. |
| `crates/hya-app` | Host (`application`) | Session bootstrap, provider management, host controls, scope refresh and native generations. |
| `crates/hya-server` | Host (`transport`) | HTTP, gRPC, PTY and Relay over a prepared application, with optional host controls. |
| `crates/hya-backend` | Host (`entry`) | The `hya` executable, CLI, database open modes, daemon wiring, ACP and server assembly. |
| `crates/hya-bus` | Bundle SDK | [Public plugin interface](hya-bus.md) for registration, discovery and typed calls. Re-exports the standalone SDK without depending on host crates. |
| `crates/hya-bundle-sdk` | Bundle SDK | Standalone Rust SDK (`BundleAuthor`, `Tools`, `Reducers`, `Conduit`, `TestHost`) for authoring Native ABI v3 `cdylib` bundles. |
| `crates/hya-e2e` | Tooling | Process-level E2E suite driving the real `hya` binary against a scripted `FakeLlm` (`crates/hya-e2e/matrix.toml`). |
| `crates/xtask` | Tooling | Workspace automation: `gen-api`, `gen-native`, `gen-relay`, `gen-plugin`, `check-abi-v3`, `check-native`, `matrix-check`, `package-abi-v3-sdk`, and `prune-target`. |
| `packages/hya-tui` | Client | Interactive Bun + `@opentui/solid` terminal frontend (`hya.v2` HTTP/SSE & gRPC clients, core panes, overlays). |
| `packages/hya-tui-sdk` | Client | `@hya/tui-sdk` v2 package and sandboxed QuickJS WASM / JSC extension host process. |
| `packages/hya-tui-web` | Client | Generic real-PTY + `xterm.js` browser WebUI host (`:3250`) and `packages/hya-tui-web/e2e` PTY seam specs. |
| `proto/hya/v2` | Schema | Canonical `hya.v2` Protobuf contract (paired with `proto/hya/native/v3` and `proto/hya/relay/v1`). |

### Replacing host components

`crates/xtask/boundary.toml` assigns each host crate a role. `crates/xtask/src/rings.rs`
checks direct dependencies, including target-specific and build dependencies.
Peers in the same host role compile independently. `hya-backend` assembles the
application with both databases, the handoff client and the server. Keep new
callers on the specific implementation crates.

Run `cargo test -p xtask --bin xtask -- repo_rules boundary` when changing
these seams. The workspace cycle check combines renamed, optional, target,
build and development dependencies. The module check reads all Cargo targets,
including binaries, build scripts, examples and integration tests. It combines
production configurations and repeats the check with embedded unit tests and
fixtures included. Keep tests that span multiple modules at a common parent.
A lower layer can provide a small test-only fixture for private state.
Both scans follow explicit child, `crate::` and `super::` paths, including grouped imports and
named reexports. In a reported path, `@root` means an item declared in the
enclosing module. Import shared records and errors from the module that owns
them to avoid back edges through a facade. This syntax check cannot resolve
glob imports, expanded macros, method calls or type aliases.

- For a standalone engine, pass storage capabilities, a `ModelRouting` implementation and a runtime input to `SessionEngine::new`. The input can be a shared `RuntimeRegistry` or a `CatalogPublisher`. The caller chooses the tool registry. The engine keeps ownership of admission, catalog authorization and generation lifetimes.
- For a complete application, `PreparedServer::build` accepts an `ApplicationStorage` adapter and a `RuntimeConfig`. Clones of one adapter must share the log and owner claim. A failed startup releases that claim. On success call `built.shutdown().await` to drain work and release it. Use `build_with_handoff` to exclude sessions still pinned by a predecessor.
- Use `provider_catalog::ProviderCatalog::capture(&engine)` to list providers and models against one discovery snapshot. `with_settings` overlays redacted settings for this view only. `provider_catalog::test_model` checks that the model is registered before making its request.
- To edit providers without running a session engine, implement `hya_app::app::provider_control::ProviderCatalogHost`. Pass the host, provider kinds and a config file path to `ProviderManager::with_host`. Return the router and catalog from one generation in `snapshot`. Replace both together in `publish` and mark cached bindings stale in `invalidate_catalog_inputs`. Initialize the host from the same configuration before constructing the manager. An unchanged file does not trigger a reload. See `provider_edits_publish_to_an_independent_host` in `crates/hya-app/tests/it/main.rs`. Existing engines can use `ProviderManager::new`.
- Configuration reads resolve relative model and permission files against the layer that set each path. Provider startup retains negotiated bundle hosts for the first refresh. A catalog reader keeps its generation alive during replacement.
- To serve an existing relay tunnel with a different service, implement `hya_relay_host::relay_host::StreamService`. Keep a strong `Arc<dyn StreamService>` and call `host.set_service(Arc::downgrade(&service))`. Device rooms inherit a weak reference. Treat every stream as remote, including legacy streams without a principal. For a paired stream enforce the grant and cancellation for the lifetime of the request. The standard HTTP server performs this binding with `host.set_service(&server)`.
- A standalone server uses `hya_session::handoff::LocalOnly`. To support rolling upgrades, pass a `PeerDirectory` to `AppStateBuilder::with_draining_peers` and supply `DrainPins` when calling `mark_draining` on the predecessor. The CLI uses the daemon adapters. The server does not start a daemon or read its discovery database.
- The host can override local Git operations with `AppStateBuilder::with_version_control`. Implement the synchronous `hya_app::app::vcs::VersionControl` methods that the host supports. The project service runs them on blocking workers and checks checkout trust for status, diff and patch requests. It validates diff paths before dispatch. Omitted operations return `unavailable` and never run a local Git command.
- For session queries, keep one `session_reader::SessionIndex` per host. Use `SessionReader::new(&sessions, &index)` to get or list sessions. Call `index.forget_sessions` on removal or handoff. Only callers that need cross-process ownership supply a `SessionOwner` via `with_owner`. The owner receives live status after projection lookup. The application refreshes activity, generation and descendant costs on every read.
- Pass an `InstalledSource` to `resolve_runtime` or `offline_runtime`. The default supplies no installed bundles. `InstalledSource::reader` accepts a verified catalog reader. `InstalledSource::file` takes a primary path, extra watched files and an opener. Return the profile decisions, package records and generation in one consistent snapshot. The backend supplies the SQLite reader and watches its WAL.
- The CLI `--trust` override belongs to one launch. A stored denial still wins. Reloads retain the launch decision without saving it to `permissions.toml`.

The public client tests in `crates/hya-engine/tests/it` and `crates/hya-app/tests/it`
use `tests/fixtures/memory_journal.rs`. Run `cargo test -p hya-engine -p hya-app --test it`
to exercise replacement, failed writes, replay and shutdown. Inspect the production
closure separately with `cargo tree -p hya-app -e normal,build`. Test fixtures can
also use the SQLite adapters.

Release staging and version checks use the public limits in
`hya_version::handoff`. A session migration must classify the change in
`hya-store` and update the advertised schema version. Update the minimum
online handoff version only for a migration that requires draining.
The store checks both numbers against the migration table at compile time.
Packaging and update inspection can use these limits without opening SQLite.

### Selecting optional execution adapters

Both `hya-app` and `hya-server` enable `builtins`, `native-v3` and
`code-mode` by default. The server also enables `relay` for remote connections.
The CLI selects all four. To start with an empty base registry and no native,
script or relay adapter, disable the defaults
on **both** dependencies. The host can still configure process plugins and
MCP sources. Cargo unifies features, so verify each host as a separate root.

```toml
[dependencies]
hya-app = { path = "../hya/crates/hya-app", default-features = false }
hya-server = { path = "../hya/crates/hya-server", default-features = false }
```

Add `features = ["builtins"]` to either entry to include the standard tool
executors without enabling native bundles or scripts. Combine any subset of the
three features. To replace the base tool set on one application, set
`runtime.settings = runtime.settings.with_base_tools(registry)` before
`PreparedServer::build`. Supply a `hya_tool_runtime::tool::ToolRegistry`,
including an empty one if needed. Refresh keeps this choice. Additional sources
are independent. An empty base registry alone does not isolate the process.

Omitting `code-mode` drops QuickJS and Oxc. In a non-pure host, asking for
`tools.code.mode = "with_tools"` or `"only"` then fails before the application
claims session ownership. Pure mode always excludes the code tool.

A host without `native-v3` reports an unavailable native provider and rejects native
bundle activation before loading a library. Process tools still read their
declared effects through the bundle catalog's `tool-descriptors` feature.
The server forwards those three switches to the application. Set `relay` on
`hya-server` independently to include the relay host, network and profiles.
Without it, the server accepts local connections and handoffs and rejects
streams marked as relay traffic. The existing `/v2/relay/` and `/v2/remote/`
management endpoints still check for a local owner. Authorized requests return
HTTP 409 (`failed_precondition`) or gRPC `FAILED_PRECONDITION`. Ordinary TCP
listeners retain their configured host policy. Disabling the relay does not
restrict a listener to the loopback interface.

Exercise the smallest builds in isolation with
`cargo test -p hya-app --no-default-features` and
`cargo test -p hya-server --no-default-features` in separate invocations.
Run `cargo test -p hya-app --no-default-features --features native-v3` to
exercise native hooks without the standard tools. This build uses test-only
read and write tools. The default build exercises the same hooks with the
actual filesystem tools.

### Where should my change go?

Import shared values from `hya_domain::domain`. The native loader and the engine
compile independently. Use `hya_native_v3_host::tool_loader` for native
integration. The application binds bundle identity, host services and lifetime
to each loaded generation. Use `hya_abi_v3_conformance::conformance` for
supervised library checks. Both depend on `hya-native-v3-transport` and
can be built separately. The CLI calls the verification runner directly.

For host operations, define the narrow capability in
`crates/hya-tool-runtime/src/tool/host_runtime/ports.rs`. Implement it under
`crates/hya-app/src/app/host_runtime/` and pass only the required ports to
the matching RPC handler under `crates/hya-native-v3-host/src/tool_loader/v3/host_services/`.
The full host retains a weak engine reference. Choose the existing execution
context for each method so that polling and cancellation still run on the
correct Tokio runtime, including inside an event observer.

`BuiltSessionEngine::host_runtime()` still returns `Arc<dyn HostRuntime>`.
`HostPorts` forwards each facade method to a single capability. The reverse
adapter `HostPorts::from_runtime` accepts partial hosts at the compatibility
boundary. The offline CLI overrides only `OfflineCatalogRead` on `NoHost`.
For Rust implementations of `list_interactions` and `respond_interaction`,
use `PendingInteraction` and `InteractionResponse` from `hya_tool_runtime::tool::host_runtime`.
The loader converts generated v3 messages at the RPC boundary. The SDK and
native ABI signatures are unchanged.

Keep prepared extension grants, filtered subscriptions and peer-specific
services at the generation boundary. A prepared grant belongs to one dispatcher.
After validating the whole batch, the dispatcher spends the grant before
calling storage. A failed transaction leaves no committed events and requires
a fresh grant for a retry.

| If you are changing... | Edit here |
| --- | --- |
| Domain `Event` / `Event::Extension`, ID types, or `Projection` folding | `crates/hya-domain/src/domain` and `crates/hya-native-v3-wire/src/codec/` |
| `/v2` HTTP routes, gRPC methods, or wire error codes | `proto/hya/v2` → `cargo run -p xtask -- gen-api` → `crates/hya-server/src/server` |
| Handoff frames, discovery, or release leases | `crates/hya-daemon/src` and `crates/hya-install-layout/src`. Run `cargo test -p hya-daemon -p hya-install-layout` for the protocol and layout tests. |
| Daemon startup and live reload | `crates/hya-backend/src/daemon.rs` and `crates/hya-backend/src/daemon/reload.rs` |
| Pending permissions or user questions | `crates/hya-app/src/app/pending.rs`. The runtime connects these queues to the server and native host. |
| Kernel loop, 80% `Rewrite` trigger, or bare-mode tools | `crates/hya-engine/src/core_kernel` and `crates/hya-builtins/src` |
| Turn orchestration, hooks, or catalog overlays | `crates/hya-engine/src/engine`, `crates/hya-runtime-catalog/src` and `crates/hya-app/src/app` |
| Permissions, `ProjectScope`, URI handles, or ABI v3 loader | `crates/hya-tool-runtime/src/tool` and `crates/hya-native-v3-host/src/tool_loader` |
| SQLite WAL schema, `bundle_state` / `bundle_claim`, or single-writer locks | `crates/hya-store/src/store` |
| Model selection, metadata, and retry policy for HTTP and process providers | `crates/hya-providers/src/provider/route.rs` |
| Provider routing, OpenAI-compatible transport, or Code Mode | `crates/hya-model/src/provider`, `crates/hya-providers/src/provider` and `crates/hya-code-mode/src` |
| `hya bundle` CLI, `.hyabundle` packaging, or Sigstore verification | `crates/hya-bundle-package/src/bundle`, `crates/hya-backend/src/bundle_tooling`, and `crates/hya-bundle-trust/src/bundle_trust` |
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
| `--bundles DIR` / `--bundle DIR` | in-repo `bundle/` | Load all TUI bundles under `DIR`, or one repeatable bundle directory. |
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

Cargo generates Rust messages and gRPC stubs in `OUT_DIR`. The API and relay
build scripts read their schemas under `proto/hya` with the vendored `protoc`.
The native wire crate reads the descriptor shipped with the standalone bundle
SDK. Run `gen-native` after editing the native schema to update that descriptor,
the compatibility lock, and dispatch IDs. The server build also derives its unary
routes from v2 annotations. Run `gen-api` to refresh TUI operations and reference
docs, and inspect the generated route table under `target/xtask`.
`gen-relay` validates the relay schema and writes its descriptor under
`target/xtask`.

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

## SDK releases

Hya SDK has one release number, independent of the host and of bundle versions.
Change `crates/hya-bundle-sdk/Cargo.toml`, mirror it in `crates/hya-bus/Cargo.toml`,
refresh `Cargo.lock`, and prepend one `# X.Y.Z (patch|minor|major)` section to
`sdk/CHANGELOG.md` for every SDK change. Include the impact, migration steps and
replacement for deprecated APIs. Never rewrite previous entries. Rebase before
merging if another SDK change landed first.

- **Patch**: fixes only, with no interface or observable behavior change.
- **Minor**: add features or mark APIs deprecated without removing them. An
  existing signature may gain optional parameters only if every previous call
  still works unchanged and omitting them preserves behavior. For example,
  `read(path)` may become `read(path, encoding?)` if the default stays the same.
  Test both the old and new calls. Adding a Rust `Option<T>` argument still
  requires callers to pass it; keep the original entry point instead.
- **Major**: everything else, including removals or changed behavior. The highest
  applicable level wins. The independent ABI v3 compatibility rules still apply.

Run `python3 .github/scripts/sdk_release.py --base origin/main`. CI checks the
version step, history, SDK inputs and shared dependencies. For same-major changes
it also checks Rust and TUI public declarations. The `sdk-compatibility` job is
required even for the first major. After `cargo fetch --locked`, run
`bash .github/scripts/check-sdk-components.sh` to exercise the archived client
against its HTTP/SSE fixtures and type-check and import the packaged TUI SDK.
Reviewers must verify behavior
with regression tests; a source comparison alone cannot establish equivalence.

Only tag a green main commit `sdk-vX.Y.Z`. The SDK jobs in the release workflow
publish target-specific Native and tools archives plus portable TUI and Rust
client archives. Each archive, the release manifest and the checksum list get a
Sigstore proof. The tag never promotes host `latest`; never reuse an SDK tag.
See [Native SDK installation](native-abi.md#1-get-hya-bundle-sdk).

## Releasing

**Do not bump host versions or edit root `CHANGELOG.md` in regular PRs**—`.github/scripts/check_repo_text.py` rejects host version/changelog edits unless a maintainer labels the PR `release`.

When preparing a requested release:

1. **Align unified host versions:** Root `versions.toml` is the single source of truth for `version`, `minimum_backend_version`, and `abi_version`. Mirror `version` across `Cargo.toml`, `crates/hya-backend/Cargo.toml`, `packages/hya-tui/frontend-version.ts` (`frontendVersion`), `README.md`, and the top `# <version>` heading of `CHANGELOG.md` (no `v` prefix; archive the previous `CHANGELOG.md` to `docs/changes/CHANGELOG_<old>.md`). Do not bump the SDK, the TUI compatibility level or bundle versions for a host release.
2. **Verify metadata & installer:** Run `cargo test -p xtask -p hya-backend --features xtask/codegen` and `bash tests/hya_install_script.sh`.
3. **Tag `main` with `vX.Y.Z`:** Push the release commit to `main` first and wait until its `ci-gate` check is green, then push an annotated `v<version>` tag (e.g. `v0.59.0` for stable or `v0.59.0-rc.1` for pre-release; bare versions without `v` or split prefixes are rejected). Same-repo `release`-labelled PRs and unreleased `main` commits automatically pre-stage the verified platform archives and ABI v3 conformance kits; `.github/workflows/release.yml` fails unless the tagged commit is on `main` with a successful `ci-gate` (rerun the workflow once CI is green), then restores those pre-staged artifacts (or falls back to building them on a miss), signs `SHA256SUMS`, the release manifest and ABI v3 kit archives with keyless Sigstore Rekor v2 bundles, and publishes the platform archives, `ABI-SDK-SHA256SUMS`, and Sigstore bundles automatically. Never manually publish releases or drafts in the GitHub UI—always push the `v<version>` tag so `release.yml` serializes signing and `latest` promotion under `OfficialPolicy`. If retracting a bad release tag, always run `gh release delete <tag> --cleanup-tag --yes` so no orphaned draft release remains.
