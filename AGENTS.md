# AGENTS.md — hya

Keep enforceable rules in `xtask` (`cargo test -p xtask --all-features`),
workspace Clippy lints and the docs link check.

## Design invariants

- State is event-sourced: append an `Event` (or `Event::Extension`) and read it
  back through `Projection` replay plus bundle `ProjectionReducer`s. Do not add
  a parallel read model that can drift from replay.
- The TUI (`packages/hya-tui`) is the only frontend. It reads the server
  projection over the `hya.v2` contract and keeps no competing durable state
  built from SSE deltas. Rendering never moves into the backend;
  `packages/hya-tui-web` stays generic and only runs the command it was given.
- Keep execution authority in the host. Put bundle-specific behavior in
  bundles and use scoped ABI v3 RPCs to access host capabilities.
- A change to a shared contract changes every copy in the same commit: proto
  (`cargo run -p xtask -- gen-api`), the TUI mirrors of Rust logic, and docs.

## Dependency boundaries

These boundaries apply from v0.67.0. For backports, check the target revision's
[crate map](docs/developers/contributing.md#workspace--crate-map) and available tests.
Check the roles in [boundary.toml](crates/xtask/boundary.toml) and the allowed
directions in [rings.rs](crates/xtask/src/rings.rs) before adding a dependency.
Crates in the same host role must build independently. When adding, moving
or removing a crate, update its role, the crate map and affected tests together.

- Keep `hya-engine` usable with a caller-supplied session store, model router,
  catalog and tools. Put the contract with its consumer or in an existing
  shared contract module. Keep concrete providers, SQLite and native loading
  in their adapters.
- Keep local operations in `hya-app` and HTTP/gRPC handling in `hya-server`.
  The app must work without a server. The server must accept an existing app.
  `hya-backend` wires the CLI to storage, discovery and daemon handoff. Keep
  both app and server independent of the CLI, daemon and SQLite.
- Prefer a module in its owning crate. Split a crate when it gives callers an
  independent capability or keeps an implementation dependency out of their
  builds. Before merging small crates, check what each consumer would inherit.
  Import from the owner. Keep compatibility re-exports only for a real caller
  or a documented public contract.
- Keep the workspace dependency graph acyclic across optional, platform,
  build and dev edges. Check sibling modules as whole subtrees, including
  tests, fixtures and re-exports. Move shared test setup to a common parent.
  Resolve cycles at the owner. Never use a facade, a source include or a
  relaxed guard to hide a dependency.
- Keep TUI state, operations and views free of import cycles, including type
  imports and re-exports. Share sidecar messages through `@hya/plugin-protocol`.

## Finishing a change

- Run `python3 scripts/check-changed.py` against the intended base (use
  `--base <ref>` when it differs from local `main`). For public API changes,
  also test direct consumers. Find them with
  `cargo tree --workspace -i <crate> --depth 1 -e normal,build,dev`.
  Leave workspace-wide suites to CI.
- For dependency or module changes, ensure
  `cargo test -p xtask --bin xtask -- repo_rules boundary` runs even if the
  change selector skips it. The `module_boundary` scan follows explicit paths
  and named re-exports. Check compiler resolution for method calls, glob
  imports, type aliases and generated code. For TUI imports, run
  `bun test ./test/module-boundaries.test.ts` in `packages/hya-tui`.
- When changing a host boundary, inspect
  `cargo tree --locked -p <crate> -e normal,build` for each affected crate.
  Test replacement through the public API, as in `tests/fixtures/memory_journal.rs`.
  Keep test dependencies out of production.
- When changing adapter wiring, test `hya-app` and `hya-server` as separate
  roots so Cargo feature unification cannot hide a dependency. Check defaults,
  `--no-default-features` and affected combinations of `builtins`, `native-v3`,
  `code-mode` and server-only `relay`.
  For example, test Relay alone with
  `cargo test --locked -p hya-server --no-default-features --features relay --lib --test it`.
  Verify that disabled adapters stay out of the production tree.
- For changes to the [standalone SDK](docs/developers/native-abi.md), build
  a consumer from the packaged archive outside the workspace. Check runtime
  and build dependencies, the installer and supported archive layouts.
- Check platform-dependent wiring on macOS and Linux. For an acyclicity
  claim across targets or features, check the union of their edges. Use the
  same resolution rules for the baseline and current code. Follow a module
  re-export to the module itself and retain the visible binding path.
  Report untested configurations and any failures that passed only on retry.
- A user-visible feature ships with its docs in the same change: what it does,
  how to use it, and its exact interface. Place pages per `docs/README.md`.
- Check TUI output in the browser, not tmux. Against the mock backend, with
  reload on save: `cd packages/hya-tui && bun run dev`
  ([docs](docs/developers/contributing.md#tui-development)). Against the real backend:
  `HYA_BIN=target/debug/hya bun packages/hya-tui-web/src/main.ts --port 7681 -- bun packages/hya-tui/src/main.ts --dir "$PWD"`.
  Put UI tests in `packages/hya-tui/test` (`testRender`); real-PTY specs in
  `packages/hya-tui-web/e2e` only for terminal, daemon, transport, or bundle seams.
- For SDK changes, bump the SDK version and its mirror and prepend a
  `sdk/CHANGELOG.md` entry per `docs/developers/contributing.md#sdk-releases`.
  Do not bump host versions or edit root `CHANGELOG.md` unless the user asks for a
  release; then follow `docs/developers/contributing.md#releasing`.

## Review

Whenever you review work or raise review feedback, back every finding with a
PoC so claims stay grounded in evidence. Omit any point you cannot prove
instead of guessing or fabricating a PoC.

A valid review has two sections:

1. **Summary**: overall verdict and highest-impact risks.
2. **Findings** (`None` if no verified findings): numbered items, each with:
   - **Detailed explanation**: exact location (`path:line` or symbol), full
     root cause, and concrete impact.
   - **PoC**: a minimal defect reproduction (runnable command or snippet,
     executed with observed output quoted when the workspace allows, leaving
     the working tree clean), or a step-by-step input/state trace when
     execution does not apply.
