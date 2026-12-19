# Native ABI v3 & Rust Bundle SDK

Native ABI v3 lets compiled `.hyabundle` packages extend Hya in-process with tools, stateful reducers, hooks, background services, HTTP/gRPC endpoints, custom LLM providers, and context rewriters—without coupling your bundle to Hya's compiler version or host internals.

---

## When to Write a Native Bundle

Reach for a **Native ABI v3 bundle** instead of a [static skill/workflow bundle](authoring-skills-and-workflows.md) or an out-of-process [plugin/MCP server](plugins-and-hooks.md) when your extension needs:

- **In-process speed and zero sidecar startup** for high-frequency tools, file formatters, or workspace indexers.
- **Durable event-sourced state** folded directly into `SessionInfo.extensions` via a deterministic `ProjectionReducer`.
- **Deep runtime integration** such as custom upstream LLM wire codecs (`provider.Protocol`), context compaction (`bundle.Rewriter`), depth-tiered stream admission, or fenced multi-agent orchestration.

If you only need prompt templates, `*.hya.md` workflows, or a quick TypeScript hook, start with [Bundles](bundles.md) or [Plugins & Hooks](plugins-and-hooks.md) first—they are platform-independent and require no native compilation.

---

For a session-scoped call from one plugin to another, start with [hya-bus](hya-bus.md). It supplies discovery, version negotiation and a single-target invocation over this ABI.

## How the ABI v3 Boundary Works

A native bundle is a standard dynamic library (`.so` on Linux, `.dylib` on macOS) loaded into the Hya daemon across a strict C11 boundary defined in `crates/hya-native-v3-wire/include/hya_bundle.h` and `proto/hya/native/v3`:

1. **One stable C entry point (`hya_v3_entry`)** — The library exports a single symbol:
   ```c
   hya_v3_status_code_t hya_v3_entry(const hya_v3_host_table_t *host,
                                    hya_v3_bundle_table_t *bundle);
   ```
   Both function tables begin with `abi_major` (`3`), `struct_size`, and an opaque `ctx` pointer. Optional newer slots are appended to table tails and guarded by `HYA_V3_HAS_FIELD`, keeping the binary layout stable.
2. **Versioned Protobuf / ProtoJSON control RPCs** — After `hya_v3_entry` returns, the host runs `Handshake.Describe` (side-effect-free capability discovery) followed by `Handshake.Negotiate` (granting requested host interface revisions and choosing binary Protobuf or canonical ProtoJSON encoding). Large JSON documents, file bodies, and transcripts travel out-of-line as zero-based `AttachmentRef` entries in the call packet rather than bloating control messages.
3. **High-throughput batched conduits (`hya_v3_conduit_*`)** — Streaming tool completions, hook observations, filtered event feeds, and SSE model decoding move across one-way FIFO conduits (`conduit_open_batch`, `conduit_push_batch`, `conduit_drain_batch`, `conduit_close`, and edge-triggered `conduit_notify`) backed by host-owned memory slabs (`alloc_batch_buf` / `release_batch_bufs`). Each conduit chooses a delivery class:
   - `LOSSLESS_ORDERED` — FIFO per session; returns `TRY_AGAIN` and arms a `WRITABLE` edge on backpressure.
   - `CONFLATABLE` — Replaces unread records sharing `(session_id, conflation_key)` in $O(1)$ while keeping FIFO order.
   - `DROPPABLE` — Best-effort telemetry; drops excess records when capacity fills and reports the `dropped` count.

Because Rust structs, traits, and Tokio executors never cross the FFI boundary:
- **Compiler independence:** You can build a bundle with Rust `1.91` (or C11, Zig, or Go against `hya_bundle.h`) and load it into a host built with a newer Rust toolchain.
- **Fault & runtime isolation:** `crates/hya-bundle-sdk` gives each loaded bundle generation its own lightweight Tokio worker, catches panics at the ABI shim (`panic = "unwind"`), and manages borrowed callback lifetimes and slab releases automatically.
- **Zero host-internal linking & security boundary:** Native bundles **never** link host internals (`crates/hya-backend` modules like `store`, `engine`, or `server`, `sqlx`, `axum`, or `tonic`). All persistence, permission checks, and session operations go through scoped v3 host RPCs, keeping execution authority in the host planes. Because a native bundle `.so`/`.dylib` is dynamically loaded into the host daemon process, it runs inside the host process's OS security boundary—users must trust installed native code. Scoped host interfaces such as `host.ProviderAccounts` and hooks such as `provider.select_account` enforce zero-secret / no-arbitrary-URL guarantees on their **ABI v3 RPC payloads** (plaintext secrets, raw upstream error bodies, and arbitrary bundle-chosen endpoints never cross those RPC contracts), rather than OS-level sandboxing of in-process native code.

For [hya-bus payloads](hya-bus.md#payload-sizes), Invoke and Execute use the same representation in each direction. Up to 24 KiB (`HYA_V3_BINARY_MAX_PAYLOAD`) stays inline. For larger requests and replies up to 16 MiB (`HYA_V3_BUS_MAX_PAYLOAD`), leave the `payload` field empty and supply exactly one `HYA_V3_MEDIA_OPAQUE` attachment in that record. Mixed, extra or oversized payloads are rejected. The 64 KiB encoded control limit still applies. A native provider must set `DescribeResponse.bus_attachments` before it can receive attached requests. The Rust SDK sets this flag in `bus::offer` and handles packing and unpacking.

The optional `binary_driver` tail slot supports [one exact hya-bus operation](hya-bus.md#call-one-exact-capability-with-binary-input-and-output). Check the full field size and a non-null function pointer. Each step receives a driver handle, phase, 32-byte schema digest, provider name and payload. Return one synchronous emission on success. During BEGIN the provider input is empty and the emitted route is a Protobuf InvokeCapabilityRequest without inline payload, at most 4 KiB. During FINISH the provider input identifies the selected instance's bundle and the emitted route is empty. Each step borrows its business payload directly as a separate byte slice of at most 16 MiB. Inputs expire when the step returns and emitted data expires when the emission callback returns. Never retain the user pointer, re-enter the host or perform asynchronous work in a step. Ordinary Run and the asynchronous RPC callback contract remain unchanged.

The optional `json_driver` field follows `binary_driver`. Check each field independently with `HYA_V3_HAS_FIELD` and a non-null pointer. Hosts with shorter tables and drivers without this extension continue to use `Driver.Run`. Use JSON transforms only when the same single operation can produce the handler's full stdout with empty stderr and exit code zero. Keep the ordinary handler for every other input.

- `HYA_V3_JSON_BEGIN` receives status OK, empty provider and payload, and a `get` callback. Call `get(user, key, &out)` for top-level UTF-8 keys up to 4 KiB. The result distinguishes `HYA_V3_JSON_MISSING`, `HYA_V3_JSON_TEXT`, `HYA_V3_JSON_TRUE`, `HYA_V3_JSON_FALSE` and `HYA_V3_JSON_OTHER` (including null). Text remains borrowed until BEGIN returns. Decline unmatched arguments by returning `HYA_V3_STATUS_UNIMPLEMENTED` without emitting. Otherwise emit an exact Protobuf route up to 4 KiB and separate business bytes up to 16 MiB, as in binary BEGIN. The host authorizes the invocation using live session and grant information.
- `HYA_V3_JSON_FINISH` receives a null `get`. Success carries the UTF-8 provider and up to 16 MiB of reply bytes. A directory error carries its status and two empty slices. Emit an empty route and up to 256 KiB of UTF-8 stdout. This callback limit does not change the 64 KiB encoded Run response limit. Once the driver selects a route, failure never triggers another Run.

Steps from separate calls may overlap. Within each step, use the callbacks serially on the calling thread. Keep both steps bounded and free of side effects. Call `emit` once on success and never on error. Its slices expire on callback return. Only `get` and `emit` callbacks are permitted during these steps. Never retain the user pointer or the borrowed arguments. Cancellation can prevent FINISH from running.

---

## Quickstart with the Rust Bundle SDK

### 1. Get `hya-bundle-sdk`

Select an exact [SDK release](https://github.com/chrono-foundry/hya/releases/tag/sdk-v1.0.0), not a host tag. Each `sdk-vX.Y.Z` publishes `sdk-manifest.json`, `SHA256SUMS`, and a `.sigstore.json` proof for each file. Verify the selection before extracting it. For example, with Cosign and the GitHub CLI:

```sh
version=1.0.0
tag=sdk-v$version
target=$(rustc -vV | awk '/^host: /{print $2}')
archive=hya-abi-v3-sdk-$version-$target.tar.gz
gh release download "$tag" -R chrono-foundry/hya -p "$archive" -p "$archive.sigstore.json"
cosign verify-blob --bundle "$archive.sigstore.json" \
  --certificate-identity "https://github.com/chrono-foundry/hya/.github/workflows/release.yml@refs/tags/$tag" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com "$archive" &&
  mkdir sdk && tar -xzf "$archive" -C sdk && cp sdk/Cargo.lock.abi sdk/Cargo.lock
```

Lock the exact version for reproducible downloads. Declare a compatible major (`version = "1"`) for source dependencies; only raise the minimum minor if the code actually needs a newer API. Deprecation keeps the old API callable until a new major. Code using only existing APIs does not require a newer host. SDK features describe build support; at run time use ABI negotiation, not a comparison against the host release or `DescribeResponse.sdk`.

For local development you can also package the standalone SDK archive yourself:

```sh
cargo run --locked -p xtask -- package-abi-v3-sdk --out dist-sdk
mkdir -p sdk && tar -xzf dist-sdk/hya-abi-v3-sdk-*.tar.gz -C sdk
cp sdk/Cargo.lock.abi sdk/Cargo.lock
```

Keep the unpacked workspace together. In `abi-manifest.json`, an absent `sdk_layout`
or a value of `1` denotes the two original crates. Layout `2` includes `hya-domain`
as a sibling of `hya-native-v3-wire`. Layout `3` adds `hya-protojson` at runtime
and `hya-proto-build` for code generation. Layout `4` adds the
[hya-bus](hya-bus.md) entry point. The ABI major stays at 3. Use a host that
supports the archive's layout. It checks the target, ABI major, workspace
members, lock entries and resolved runtime and build dependencies.
Check `sdk_features` for `"binary_driver"` before using `Router::binary_driver`
and independently for `"json_driver"` before using `Router::json_driver`.
A missing feature is unavailable. The host must still
accept the optional slot and authorize the operation.

Bundle source can continue to import `hya_bundle_sdk` and its existing domain paths.
Both paths refer to the same Rust types. The host and SDK use
`hya_native_v3_wire::codec` with their respective `CodecAttachment` implementations.
When encoding a list of messages, share one inline text budget across the packet.
The loader checks the response size before a write, including possible host
pricing of title and compaction usage.

*(When iterating locally beside a Hya checkout, you can also point Cargo straight at `crates/hya-bundle-sdk`.)*

For a Git source build, declare `runtime.crate_dir` and omit
`runtime.library`. The installer fills in `native/<filename>` from the one
`cdylib` produced for the selected crate. A recipe with an explicit destination
keeps its existing path. Leave `.abi-sdk-v3` out of Git. The installer stages
the selected SDK there in a private checkout. Workspace path dependencies
and crates.io patches resolve to that same copy.

A registry source recipe describes build support. The installer prefers a
matching prebuilt artifact even with `--from-source`. An official entry still
requires a signed, compatible artifact. Use a pinned `git:` source or an
explicitly trusted local registry when testing source builds.

### 2. Write a minimal native tool crate

Create `Cargo.toml` for a `cdylib` crate (keep unwinding enabled so the SDK can catch panics cleanly at the C boundary):

```toml
[package]
name = "acme-hello-native"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib"]

[dependencies]
hya-bundle-sdk = { version = "1", path = "../sdk/crates/hya-bundle-sdk" }
```

Implement `BundleAuthor` and a managed `tools::Tool` in `src/lib.rs`:

```rust,ignore
use hya_bundle_sdk::dispatch::bundle::tool;
use hya_bundle_sdk::tools::{Tool, ToolOutput, ToolRequest, Tools};
use hya_bundle_sdk::wire::{
    self, ToolSchema, bundle as b,
    handshake::{DescribeResponse, Registration, registration::Descriptor},
};
use hya_bundle_sdk::{AttachmentData, BundleAuthor, CallContext, CallError, Packet, Router};

struct HelloBundle {
    tools: Tools<GreetTool>,
}

impl BundleAuthor for HelloBundle {
    fn new() -> Self {
        Self { tools: Tools::new(GreetTool) }
    }

    fn describe(&self) -> DescribeResponse {
        DescribeResponse {
            registrations: vec![Registration {
                handle: 1,
                interface_id: tool::ID,
                descriptor: Some(Descriptor::Tool(b::ToolRegistration {
                    schema: Some(ToolSchema {
                        name: "greet".into(),
                        description: "Return a JSON greeting".into(),
                        ..Default::default()
                    }),
                    conduit_completions: true,
                    ..Default::default()
                })),
            }],
            ..Default::default()
        }
    }

    fn route(router: &mut Router<Self>) {
        Tools::register(router, |bundle| &bundle.tools);
    }
}

struct GreetTool;

impl Tool for GreetTool {
    async fn effects(
        &self,
        req: Packet<b::EffectsRequest, AttachmentData>,
    ) -> Result<b::EffectsResponse, CallError> {
        Ok(b::EffectsResponse {
            footprints: vec![
                b::EffectFootprint {
                    effect_class: b::EffectClass::ReadOnly as i32,
                    ..Default::default()
                };
                req.message.arguments.len()
            ],
        })
    }

    async fn execute(
        &self,
        _ctx: &CallContext<'_>,
        _handle: u64,
        _req: ToolRequest<'_>,
    ) -> Result<ToolOutput, CallError> {
        Ok(ToolOutput {
            bytes: br#"{"greeting":"hello from native v3"}"#.to_vec(),
            opaque: false,
            notices: wire::NoticesPolicy::Unspecified,
        })
    }
}

hya_bundle_sdk::export_native_bundle_v3!(HelloBundle, id = "acme/hello", version = "0.1.0");
```

### 3. Add `bundle.yaml`, pack, and install

Place the compiled library (`.so` on Linux, `.dylib` on macOS), `bundle.yaml`, and tool schema together:

```yaml
kind: Bundle
schema_version: 2
identity:
  id: acme/hello
  version: 0.1.0
  publisher: acme
runtime:
  kind: native
  abi_version: 3
  library: libacme_hello_native.so
  encoding: protobuf
  capabilities: [tools]
resources:
  tools:
    - { id: greet, path: tools/greet.json }
```

Create `tools/greet.json`, verify the bundle directory, pack a `.hyabundle`, and install it:

```sh
mkdir -p bundle/tools
cat > bundle/tools/greet.json <<'EOF'
{
  "schema_version": 1,
  "name": "greet",
  "description": "Return a JSON greeting",
  "parameters": { "type": "object", "properties": {} },
  "entrypoint": { "native": "greet" }
}
EOF

hya bundle verify bundle
hya bundle pack bundle acme-hello.hyabundle
hya bundle install acme-hello.hyabundle -y
```

For fast unit tests without launching a daemon, instantiate `hya_bundle_sdk::test_host::TestHost::new("acme/hello")`, script expected host replies with `host.script(method, reply)`, and invoke your handlers directly against `&host.context()`.

---

## What a Native v3 Bundle Can Register

All interfaces live under `hya_bundle_sdk::{dispatch, wire}` (generated from `proto/hya/native/v3` into `crates/hya-native-v3-wire`). Keep `bundle.yaml` `runtime.capabilities` and `required_interfaces` / `optional_interfaces` aligned with what `BundleAuthor::describe` declares.

### 1. Tools (`bundle.Tool` & `host.ToolHost`)

Native tools participate in [per-session batch scheduling](plugins-and-hooks.md#defining-custom-tools--call-effects) and the host's permission and file-capture flows.

- **Effect classification (`Effects`):** Given up to 128 candidate call argument attachments and the session `workdir`, return one side-effect-free `EffectFootprint` per call (`effect_class` such as `ReadOnly`, `WorkspaceWrite`, `ProcessExec`, or `NetworkExternal`, plus `read_set`, `write_set`, and `exclusive`).
- **Virtual workspaces:** A tool reporting only URI targets in a nonempty effect footprint supplies its own observations. Hya skips the name-based host filesystem snapshot for that call. When the combined declaration and query include both URIs and local writes, Hya captures local write targets and named files under declared directories once per resolved path. Report the same URI for the same logical file so conflicting reads and writes are ordered.
- **Authorized batch execution (`SubmitBatch` & `CancelBatch`):** The host checks permissions, orders dependent read, write, and exec calls within a batch, and submits ready calls with a per-call `context_token` and `staging_token`. With `conduit_completions: true` (the default in `Tools<T>`), `SubmitBatch` acknowledges immediately and streams terminal `ToolOutput` records back over a host-owned `LOSSLESS_ORDERED` completion conduit while respecting cooperative cancellation (`ctx.cancellation()`). A terminal the host rejects (for example, output over the conduit's per-session byte cap) fails only its own call with `FAILED_PRECONDITION`. The conduit and the other calls continue.
- **Scoped reverse effects (`host.ToolHost`, ID `13`):** Using the call's `context_token`, a tool can invoke `ApplyEffects` (dynamic target authorization and file capture before writes, scoped file tokens for post-write normalization, user `permission` / `ask` prompts, URI reads), `ListNested` / `CallNested`, `WorkspaceState`, `RunAgent`, `ReadSkill`, `ReadContext` (parent session & authorized agent roster), and `StoreArtifact`. A nonzero `staging_token` also lets the tool stage an atomic `Event::Extension` alongside the tool result via `SessionStore.StageExtensionEvent`.
- **Nested tool errors.** When an invoked tool fails, the host returns an `OperationError` with the transport status and message. Its `detail` uses domain `hya.tool`, the specific error code as `reason` and the [tool failure object](../reference/cli.md#tool-failures) as JSON in `data`.
- **Partial writes.** An error in a later effect leaves earlier host writes eligible for undo. Declare all local write targets, including files a tool may write directly. Hya orders native tools that declare local writes against processes with no declared targets (including Bash), since file snapshots alone cannot identify which call changed a file. Processes with declared targets can still run alongside tools with independent targets.
- **Immediate extension events:** To append an event during a tool call, use `SessionStore.AppendExtensionEvent` with the active call's `context_token`. Supply the same session, your own bundle ID and the original `ToolCallContext.fence` when present. The host checks the actor claim atomically at append, including when a different bundle owns the session lease. This event commits independently of the tool result.

#### Recorded file destinations

A structured write through several names for one file records one `FileChange` and
updates observations for each name. In a `FilesChanged` event, `FileChange.pinned`
(field 4, boolean) is true when the host recorded a resolved destination.
`FileRestore.pinned` (field 6, boolean) carries that decision with the snapshot
retained across successive undo operations. A merged snapshot stays pinned if
either side was pinned. Local undo and redo refuse to follow
a new link at a pinned path. Missing or false
keeps the recorded name semantics of older sessions.

#### Recorded file destinations

A structured write through several names for one file records one `FileChange` and
updates observations for each name. In a `FilesChanged` event, `FileChange.pinned`
(field 4, boolean) is true when the host recorded a resolved destination.
`FileRestore.pinned` (field 6, boolean) carries that decision with the snapshot
retained across successive undo operations. A merged snapshot stays pinned if
either side was pinned. Local undo and redo refuse to follow
a new link at a pinned path. Missing or false
keeps the recorded name semantics of older sessions.

### 2. Projection Reducers (`bundle.Reducer`)

State in Hya is event-sourced. Instead of maintaining a side database that can drift on `/undo` or fork, register a `ReducerRegistration` (`owner_bundle`, `schema_version`, and optional `observed_bundles`) wrapped in `hya_bundle_sdk::reducer::Reducers<R>`:

- **`Init` → `Apply` → `Read` → `Release`:** `Init` seeds state (at watermark `0` or from a JSON checkpoint snapshot). `Apply` folds ordered batches of up to 32 `Event::Extension` envelopes into a new immutable generation lease (`StateHandle` reporting `retained_bytes` for the host's projection cache budget) and can emit `tool_output_overrides` folded before the next model turn.
- **Deterministic & pure:** `Apply` must be side-effect-free and depend only on its input state and event batch (never make reverse projection calls inside a reducer).
- **Automatic `/v2` exposure:** `Read` serializes the folded JSON view, which appears automatically under `SessionInfo.extensions["<bundle-id>"]` for [TUI extensions](tui-extensions.md) and [SDK clients](protocol-and-sdk.md).
- **Failure isolation:** If `Init` or `Apply` fails, the host logs a warning and the session reads without that reducer's state: its `extensions` entry is absent and its later `tool_output_overrides` are not applied, while the core session and other reducers stay readable. Such a fold is never cached or checkpointed, so each read retries the reducer. A checkpoint the reducer cannot restore is ignored and the log is refolded from the start.

### 3. Hooks, Filtered Event Conduits & Stream Admission

- **Observations (`OBSERVE` mode):** Bind a `HookInterest` (such as `event`, `session.idle`, `session.error`, `provider.attempt`, or `compaction.after`, filtered by `tools`, `agents`, or `event_kinds`) to a declared `HookObservation` conduit (`LOSSLESS_ORDERED` or `CONFLATABLE`). The host filters events before buffering and wakes your bundle via `conduit_notify` to drain batches. If the host has not loaded your library yet (it defers loading bundles whose descriptor is cached), the first observation starts the load in the background, and observations raised before the load finishes are dropped.
- **Intercepts (`INTERCEPT` mode):** Handle `Hook.Intercept` unary RPCs (`Hook` revision `3`) when the host needs a synchronous decision:
  - `permission.ask` / `permission.approve` / `tool.visibility` (with `CALL`, `TURN`, or `SESSION` decision caching)
  - `tool.execute.before` (rewrite arguments, veto, or issue a turn-scoped grant) and `tool.execute.after` (stage extension events with optional `CommitObserver` receipts)
  - `chat.params` (patch `model`, `system`, `temperature`, `messages`, `tools`, etc. using `PARAMS_ONLY`, `LAST_MESSAGE`, or `FULL_HISTORY` views)
  - `provider.select_account` (choose an opaque `select_account` ID from host-supplied redacted `AccountCandidate`s for same-model Tier-1 failover, with optional `skip_same_account_retry` and explicit `pool_exhausted` to skip the active account and enter Tier-2 `model.fallback`; paired with `provider.attempt` `OBSERVE` telemetry carrying `ProviderAttemptObservation` ProtoJSON and a shared host-generated `attempt_id` for deterministic failure deduplication). Because ABI v3 forbids adding variants to existing enums, subscribe with `HookInterest { point: HOOK_POINT_UNSPECIFIED, hook_point_id: "provider.select_account" | "provider.attempt" }` (or use `hya_bundle_sdk::{provider_select_account_interest, provider_attempt_interest, provider_account_pool_exhausted, decode_provider_attempt_observation}`). Within the ABI v3 RPC payloads, plaintext credentials, header values, raw upstream error bodies, and arbitrary bundle-supplied URLs never cross the boundary: the host validates `select_account` against its own candidates for that provider and emits host-generated sanitized error summaries. (Note: in-process native `.so`/`.dylib` bundles still execute inside the host OS process boundary and require user trust.)
  - `turn.admit` (admit, refuse, steer, or park on an asynchronous `AwaitReadiness` handle), `command.execute.before`, `message.user.before`, `model.fallback`, `compaction.before`, `turn.stop`, `run.headless`, `session.restore`, and `session.close.before`
  - Custom bundle-defined points (`<bundle-id>:<point>`) via `Hook.InvokeDeclared`.
- **Filtered live & replay feeds (`host.EventBus.Subscribe`):** Open a `HOST_TO_BUNDLE` conduit filtered by `sessions`, `event_kinds`, and `owner_bundles`. Pass `after_seq` on a single session to replay durable events from SQLite and seamlessly tail live events.
- **Depth-tiered stream governor (`host.StreamGovernor.Configure`):** Installed orchestration bundles can request `StreamGovernor` and configure three reserved provider-stream tiers for root (`0`), child (`1`), and nested (`2+`) agent depths (administrators can override effective caps via `[admission]` in `config.toml`; see [Configuration](../reference/configuration.md)).

### 4. Host & Bundle RPC Services

Through `ctx.host().call(method, packet)` (or counted streams), bundles call authenticated host services scoped to their identity and call token:

| Host Service (`hya.native.v3.host.*`) | ID | Capabilities |
| --- | ---: | --- |
| `SessionStore` | `1` | Read/append events and batches, paged `ReadProjection` / `ReadExtensionState`, stage tool-bound extension events, query `ProjectChanges` and `AllowedWorkspaceRoots`. Bundles may append `SessionCreated` for a new target session. A creation for an existing session or a repeated creation for the same session in one request fails with `PERMISSION_DENIED`. The check is not atomic with the append: concurrent requests creating the same session can both succeed, and the session keeps the first creation's fields. Appending the kernel-owned `SessionPermissionModeSet`, `SessionArchived`, `SessionUnarchived`, `TurnBindingRecorded` or `AgentSwitched` also fails with `PERMISSION_DENIED`. `AttachedEvent` is rejected with `INVALID_ARGUMENT`. |
| `BundleStorage` | `2` | Per-bundle durable CAS key-value state (`GetState`/`PutState`), fenced distributed leases (`AcquireClaim`/`RenewClaim`/`ReleaseClaim`), and conflated transient state watches. |
| `TurnRunner` | `3` | `RunTurn`, `RunTurnWithAdmission` (paired with `bundle.Admission`), `SpawnSessionAndRun`, `StopFencedSidecar`, `CancelTurn`, and `TurnStatus`. |
| `ModelCaller` | `4` | `Complete`, counted `Stream`, `CompactWindow`, `ResolveModelRoute`, and `ModelCatalog`. |
| `EventBus` | `5` | Filtered `Subscribe` conduits and `PublishExtension`. |
| `CatalogReader` | `6` | Read resolved agent/bundle definitions, per-bundle TOML (`BundleConfig`), `GlobalConfig`, the executing host context (`GetRuntimeContext`, revision 2), and check agent/permission authorization. |
| `ExtensionRegistry` & `BusyLeases` | `7`, `10` | Discover/invoke peer `BundleApi`s and hooks (`PreparedEventCapability` offers), and hold `BusyLeases` while background session work is active. |
| `ProviderAccounts` | `14` | Granted to both `local` and `official` trust tiers: `ListAccounts` (redacted `auth.json` + `models.toml` metadata, host-only URL, never secrets on the RPC wire), `SetActiveAccount` (switch active saved account by ID or label), and `ProbeAccount` (host-side lightweight health probe routed through the provider's real protocol/catalog request builder with bound credentials, redirect blocking, and sanitized results). SDK helpers: `HostRuntime::{list_provider_accounts, set_active_provider_account, probe_provider_account}`. |
| `Interactions` | `15` | List and respond to pending permissions and questions within the calling bundle's session scope. |

#### Report work a prompt waits for

A client can ask the host to keep a prompt turn open until the background
work it leaves behind has been reported (`CreateTurnRequest.await_background_work`,
which `hya acp` sets). The host sees jobs and turns in the session tree, but
not work a bundle does between turns. A bundle that will start a turn in a
session later, such as the multi-agent supervisor waking a team lead after a
child's mail, reports this through `BundleStorage` transient state: it sets
the key `background_work` on that session to `true` while it owes such a
turn or runs work that can lead to one, and to `false` once it owes none.
The host keeps the turn open while any bundle reports `true`. A `false`
ends the wait as soon as the session tree is idle. When no bundle sets the
key, the host waits about half a second after the last turn in the tree
instead. Clear the key (`None`) when the bundle stops. Hosts that predate
`await_background_work` ignore the key.

#### Tool steps in a projection

`SessionStore.ReadProjection` returns `ProjectedMessage.step_starts` (JSON
`stepStarts`) as zero-based part offsets in the selected view. Equal offsets
represent steps with no visible parts. Older snapshots or hosts may omit
boundaries. Do not infer a batch size from adjacent tool calls alone.
When rendering model history, Hya keeps tools requested together in one
assistant entry and starts another entry for the next recorded decision.
These entries share their source transcript ID. Only the final entry carries
the usage totals and the image replay cursor. The stored conversation and
the native rewrite transcript keep one assistant row per turn, so pagination
by message ID and access to later tool parts stay unambiguous. The host
rebuilds snapshots from older reducer versions using the original events.

#### Identify and cancel a running turn

`TurnRunner` revision 2, introduced in host **0.63.0**, assigns an opaque
`turn_` + UUIDv7 ID when the host acquires a turn lease. Use
`ctx.has_interface(dispatch::host::turn_runner::ID, 2)` to check for this
revision, or require `{ interface_id: 3, min_revision: 2 }` in `bundle.yaml`
and `BundleAuthor::describe`.

`RunTurn` and `RunTurnWithAdmission` run the turn as the session's own agent,
with or without an `actor_claim`. An `agent` naming any other agent is
`INVALID_ARGUMENT`, and nothing is admitted; to work as another agent, fork the
session or start a new one. A session started by `SpawnSessionAndRun` with a
`parent` is limited by the agents of the sessions above it, each counted as
its own agent; see [Agent tool views](bundles.md#agent-tool-views).

`RunTurn`, `RunTurnWithAdmission`, and `SpawnSessionAndRun` accept an opt-in
counted frame callback on the existing method IDs. Grant one item of credit
to start. Once the host acquires the lease, it sends one
`stream.TurnStarted { session, turn_id }` item before admission and execution.
For a spawn, `session` is the newly created child. Unary invocations have no
frame and still await the terminal `TurnOutcome`. An outcome includes
`turn_id` whenever the call acquired a lease, including when admission skips
execution or cancellation occurs before the assistant message starts.
`bundle.AdmitRequest.turn_id` carries that same ID when invoking the admission
callback. When a turn has no assistant message, its outcome omits
`message_id` and has no output text.

For example, use the SDK callback to capture the IDs before awaiting the
outcome. The call needs only the initial credit.

```rust
let outcome = ctx.host().call_counted(
    dispatch::host::turn_runner::RUN_TURN,
    Packet::new(input),
    std::num::NonZeroU64::MIN,
    |frame: FrameBatch<wire::stream::TurnStarted, _>| {
        // Hand the session and turn_id to the code tracking this run.
        record_started(frame.packet.message);
        0
    },
).await?;
```

`TurnStatus` includes `turn_id` in `TURN_STATE_RUNNING`, including turns
started outside `TurnRunner`. Idle status has no ID. Pass the previously
recorded ID in `CancelTurnRequest.turn_id` to cancel only that turn. The
host checks the ID and selects the cancellation target atomically.
A nonmatching ID or an idle session returns `signalled: false`. An empty
or whitespace-only ID returns `INVALID_ARGUMENT`. Omitting the field
preserves cancellation of whichever turn is active on the session.

Use `ctx.host().runtime_context().await?` from a driver, BundleApi endpoint, or other native
bundle call to query `CatalogReader.GetRuntimeContext(Empty)` (method `9`). Declare
`{ interface_id: 6, min_revision: 2 }` under `runtime.required_interfaces` in `bundle.yaml`
and declare the same requirement in `BundleAuthor::describe`.
For optional support, use `optional_interfaces` and check `ctx.has_interface(dispatch::host::catalog_reader::ID, 2)` before calling.

`RuntimeContext.profile` is the active state profile. `config_file` is the selected config file
and `config_dir` is its parent. `state_dir` is the root state directory. `profile_state_dir`
equals `state_dir` for `default` and points to `state_dir/profiles/<profile>` for other profiles.
Each path is an absolute Unix `OsStr` encoded as raw bytes. In Rust, reconstruct a path with
`Path::new(OsStr::from_bytes(&context.config_file))` using `std::os::unix::ffi::OsStrExt`.

`process_kind` is `CLI` for direct CLI execution and `SERVER` for daemon execution. A
database-backed CLI command routed to a running daemon receives that daemon's context. In
pure context, the RPC returns an empty profile and paths and an `UNSPECIFIED` process kind.

Conversely, bundles can export:
- **`bundle.Service` (`101`):** Background lifecycle (`Start`, `Stop`, `Health`, plus optional `CancelSession` and `WaitSessionIdle`). Spawn background tasks with `ctx.spawn_service(...)` and await `ServiceTask::stop()` on shutdown. Set `services: { run_in: server }` in `bundle.yaml` to start services only in the server. The default `run_in: all` also starts them in short-lived CLI runtimes. Inside `Start`, use `CatalogReader.GetRuntimeContext` to read the active profile and host process kind.
- **`bundle.Driver` (`103`):** Custom CLI subcommands declared under `cli:` in `bundle.yaml`. Drivers can query `GetRuntimeContext` to use the selected profile and config path.
- **`bundle.BundleApi` (`104`):** Session and global JSON endpoints mounted automatically under `/v2/sessions/{session}/bundles/{bundle}/{path}` and `/v2/bundles/{bundle}/api/{path}` (up to 512 KiB bodies; can attach single-use `prepared_event_offers` for peer bundles).
- **`bundle.UriHandler` (`105`):** Custom `Read` and `Write` handlers for bundle-owned URI schemes.

#### Workspace revisions and restore

A native bundle with the `drivers` capability can export a `bundle.Driver` named
`hya.workspace.v1`. No CLI entry is needed. A session binding may contain one such
driver. The host uses the bound generation and supplies the session ID, workdir
and a JSON argument attachment to `Run`.

| Arguments | Required behavior |
| --- | --- |
| `{"action":"state"}` | Return a stable, nonempty revision for the session's current workspace. Include enough identity to reject a restore in another workspace. |
| `{"action":"restore","expected":"R2","target":"R1","operation_id":"ID"}` | Restore the content of R1 only if the workspace still matches R2. Check the precondition atomically with the write. Return the actual resulting revision, which can differ from R1. |

Return the opaque revision as UTF-8 stdout with exit code zero. Surrounding whitespace
is trimmed. A nonzero exit code with a reason in stderr means the operation was
refused without writing. The host records `restore_refused` and captures any new
local edits on a subsequent attempt.
For `workspace.state`, the host combines the driver revision with the session,
provider identity and the local file revision when native tracking is available.
Treat the resulting token as opaque. A driver must honor cancellation of a pending
request. A cancelled turn can lack an `after` checkpoint, preventing undo across it.

The host records `before` and `after` alongside the assistant message boundaries as
`hya.workspace.v1` extension events. Their payload contains `owner`, `message` and
`revision`. Before undoing a turn with local file changes, the host
persists the redo snapshots in a `restoring` event keyed by `operation_id`.
Each successful restore records `operation_id`, `owner`, `target` and the resulting
`revision` in a `restored` event in the same batch as the transcript change.
Additional undos apply to the newly hidden messages. Redo restores the whole hidden
range. Incomplete or discontinuous history, an unavailable owner or a refused restore
blocks the transcript change with `failed_precondition`. A driver manages its own
storage. Its write and the host event append are separate transactions.

Commit the opaque operation ID and resulting revision atomically with the driver
write. If the reply or host commit was lost, the host retries with the same ID.
For identical arguments in the same session and workspace, return the recorded
result without writing again only while it is still the current revision. Refuse
a replay after an unrelated change, even if that change recreated the expected
revision. A new undo or redo after a successful host commit has a new ID.

### Pending interactions

Declare `interaction.requested` and `interaction.resolved` under `resources.hooks`, then register
them with `HookPoint::Unspecified`, the corresponding `hook_point_id`, and `HookMode::Observe`.
The Rust SDK's `interaction_requested_interest` and `interaction_resolved_interest` helpers
accept the name of a declared `HookObservation` conduit. Set `HookInterest.agents` to filter by
active agent ID. The host emits one observation per published approval or question, including
new heads promoted from merged approvals. Both hooks carry `id`, `session`, `type` and
`follower_count` in `payload_json`. Permissions also carry `action`, `resource`, `always`, and,
when available, `tool`, `input` and `group`. Questions carry `questions`.

`host.Interactions` and the observation hooks are scoped to sessions the bundle started with
`TurnRunner.SpawnSessionAndRun` or drove with `TurnRunner.RunTurn` or `RunTurnWithAdmission`, sessions whose active agent
is declared by the bundle, and their descendants. A user-created fork does not inherit
starter ownership from its source. The host reserves the `hya.interaction_starters` metadata key
and preserves starter records across metadata updates. Approval access survives restarts, while individual
pending prompts belong to the current daemon run.

`ListInteractions` (method 1) lists in-scope pending items. Pass `session` to limit the list to
that session. `RespondInteraction` (method 2) takes a pending ID and a single reply. For
permissions, send `ALLOW_ONCE`, `ALLOW_ALWAYS` or `REJECT` with optional rejection feedback.
For questions, send one list of selected labels or free-text answers per question, in prompt
order, or set `rejected` with no answers. Unknown and out-of-scope IDs return `NOT_FOUND`.
The Rust SDK exposes both calls through `HostRuntime`. In headless runs the list is empty
and responses return `UNAVAILABLE`.

`permission.ask` intercepts also accept the `agents` matcher. To defer with an explicit
deadline, return `PermissionOutcome` with `PERMISSION_DECISION_UNSPECIFIED` and optional
`expires_after` in milliseconds. Zero leaves the explicit deadline unset. The shortest
non-zero deadline wins across deferring intercepts and outstanding members of a merged
approval. An approval also expires after 30 minutes without a session stream for that
session or an ancestor stream with `include_descendants` enabled. Opening a matching
stream suppresses this fallback, and closing the last matching stream restarts it. Expiry
rejects the approval with feedback so the agent can continue its turn.

From `Hook` revision `3`, `PermissionAskInput` (also nested in `PermissionApproveInput`)
names the tool call that needs the permission in `call` (`call_id`, `tool`, and `arguments`).
`arguments` references a `MEDIA_JSON` attachment holding the call's effective input, after
`tool.execute.before` rewrites. A nested tool call (Code Mode or `ToolHost.CallNested`) is
named by its own call. For a subagent run a call starts (`task` action), `arguments` holds the
run request instead (`agent`, `prompt`, `description`, `model`, `effort`, `timeout_secs`),
because one call can start several runs. Treat `arguments` as untrusted model output. Inputs
larger than 64 KiB are not attached: `arguments` is absent and `tool_input_truncated` is set.
`call` is absent for permission checks outside a tool call. `TURN` and `SESSION` decisions are
reused only for the same action, resource, tool and input, whatever the `call_id`, and never
when the input was truncated. `OBSERVE` rows on these points receive only `action` and
`resource`.

### 5. Custom Model Providers, OAuth & Context Rewrites

- **Provider wire codecs (`provider.Protocol`):** Declare `capabilities: [providers]` and register a `ProtocolRegistration` (e.g. `kind = "acme-messages"`). The host owns HTTP, TLS, credentials, and raw SSE framing; your bundle implements stateful `Encode` (reusing unchanged prompt/history `body_slices` across turns), lossless-conduit `OpenDecoder` / `DecodeRead` (emitting normalized model events per upstream read and flushing at `eof`), `CatalogRequest` / `CatalogParse`, and optional `CompactRequest` / `CompactReply`. Users then select your `kind` in `models.toml`:
  ```toml
  schema_version = 1

  [providers.acme]
  kind = "acme-messages"
  base_url = "https://api.example.com/v1"

  [[providers.acme.models]]
  id = "acme-coder-1"
  ```
- **Provider OAuth (`provider.OAuth` & `OAuthHost`):** Implement PKCE/device/loopback login, refresh, and token revocation (`Start`, `Advance`, `Revoke`, `Release`) without raw tokens leaking into logs—`OAuthHost.Post` talks only to declared `http_origins`, strips secret fields from public JSON, and persists credentials into `auth.json` via `OAuthHost.SaveCredential`.
- **Context Rewriters & Post-Write Normalizers (`bundle.Rewriter`, `host.RewriteHost`, `bundle.PostWrite`):** Register a `Rewriter` (`BeforeRound` / `RewriteNow`) to inspect full-transcript token sizes (`Measure`), page messages (`ReadTranscript`), spill large tool outputs to `.hya/tool-output` (`Spill` → `artifact://`), and atomically append summary/eviction events (`Append` + `Complete`). Register `PostWrite.Normalize` to run formatters or linters on written files before the host finishes the write. When the run deadline passes, the host cancels the call, waits for your reply, and uses it with a deadline warning.

---

## Verifying & Checking Compatibility

Native ABI v3 evolves strictly additively within major version `3`: new methods and fields bump an interface's `revision`, unknown fields are ignored, and deprecated methods/fields carry a `Deprecation` notice in `Negotiate` with a `removed_after` window of **at least three host minor releases**. Gate optional newer methods at runtime with `ctx.has_interface(interface_id, min_revision)`.

Use these commands to inspect host interfaces and validate native bundles:

```sh
# 1. Inspect the running host's ABI v3 interfaces, revisions, and deprecation status
hya abi info
hya abi info --json

# 2. Verify a bundle directory's manifest, exported hya_v3_entry symbol, and handshake
hya bundle verify ./my-bundle

# 3. Run the supervised ABI v3 conformance suite (for reference peers implementing the kit profile,
#    such as crates/hya-bundle-sdk/examples/native_v3.rs or the C11 conformance.c kit)
hya bundle verify --conformance target/debug/examples/libnative_v3.so
```

When contributing changes to `proto/hya/native/v3` or `crates/hya-native-v3-wire` inside the Hya repository, regenerate bindings and run the offline compatibility and drift gates:

```sh
cargo run -p xtask -- gen-native
CARGO_NET_OFFLINE=true cargo run -p xtask -- check-abi-v3
cargo run -p xtask -- check-native
```

For cross-compiler binary matrix testing (`1.91.0` ↔ pinned host toolchain), run `bash .github/scripts/abi-v3-matrix.sh --cross-compiler`. For packaging, signing, and publishing `.hyabundle` archives, continue to [Bundles](bundles.md).
