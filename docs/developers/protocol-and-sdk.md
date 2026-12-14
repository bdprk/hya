# hya.v2 Protocol & Client SDK

Every Hya client—the built-in terminal UI (`packages/hya-tui`, which the browser WebUI runs server-side), editor integrations via [`hya acp`](../guide/editor-integration.md), CLI commands talking to the daemon, and your own custom scripts or services—uses one unified contract: **`hya.v2`** (defined in `proto/hya/v2`).

- **[Full `hya.v2` API Reference](../protocol/api-reference.md)** — Generated service, RPC, route, and message documentation.
- **[OpenAPI 3.1 Schema](../protocol/openapi.json)** — Machine-readable HTTP/JSON specification for codegen and API explorers.

---

## How `hya.v2` Works

### Single-port HTTP/JSON, SSE, WebSocket & gRPC

A running Hya daemon (`hya server run --bind 127.0.0.1:8080` or auto-started via `hya server start --json`) serves both protocols **on the exact same TCP port**:

- **HTTP/JSON + SSE + WebSocket** under `/v2/*` (e.g. `POST /v2/sessions`, `GET /v2/sessions/{id}/events/stream`, WebSocket `/v2/pty/{id}/ws`).
- **gRPC** (`hya.v2.*` over HTTP/2 `h2c`) — Any request with `content-type: application/grpc*` dispatches automatically to the in-process `V2Grpc` router against the exact same live server state.

All HTTP/JSON bodies follow canonical **ProtoJSON**:
- `lowerCamelCase` field names; unset/default values are omitted.
- Full string enum names (e.g. `"TURN_STATE_RUNNING"`, `"SESSION_KIND_PROJECT"`).
- **64-bit integers (`int64`, `uint64`) serialize as decimal strings** (e.g. `"seq": "42"`).
- RFC 3339 timestamps and standard padded base64 for `bytes`.

### Host allowlist & directory scoping

- **DNS-rebinding guard (`Host` / `:authority`):** Requests must target `localhost`, `127.0.0.1`, `[::1]`, an explicit `--bind` IP, or a name passed via `--allow-host <name>`. Other `Host` headers fail immediately with `403 permission_denied`. When connecting through a local [encrypted relay bridge](../advanced/daemon-and-relay.md) (`hya relay bridge --json`), attach `x-hya-bridge-token: <token>` on every request from a native/Node/Bun client.
- **No browser access.** The API serves no CORS. Requests with `Origin` or `Sec-Fetch-Site` fail with `403 permission_denied`, including CORS preflights and browser WebSocket upgrades. Relayed requests also fail if they carry `Sec-Fetch-Mode` or `Sec-Fetch-Dest`. Use a native, Node, or Bun client for direct calls. Direct connections accept the `Sec-Fetch-Mode: cors` header sent by Node's built-in `fetch`.
- **Zero server `cwd` (`directory`):** The daemon has no working directory of its own. Pass an absolute `directory` path on workspace-scoped calls (`?directory=/abs/path` on `GET`/`DELETE`, `"directory": "/abs/path"` in JSON mutation bodies). Session-bound calls (`CreateTurn`, `ForkSession`, `InvokeSessionBundleApi`) inherit the session's recorded `workdir` automatically. *(Do not send the retired `x-hya-directory` header; the server rejects it with `400 invalid_argument`.)*

### Live `seq = 0` deltas vs. durable `seq > 0` events

`StreamSessionEvents` (`GET /v2/sessions/{id}/events/stream`) and `StreamGlobalEvents` (`GET /v2/events/stream`) emit ordered `StreamFrame` messages combining two tiers:

- **`seq == "0"` (transient live deltas):** Token/reasoning `partAppended` chunks (coalesced at ~17 ms intervals under load), `busy` transitions, `sessionGrantChanged`, `catalogUpdated`, `projectsUpdated`, and `serverStopping`. Never written to or replayed from SQLite.
- **`seq > "0"` (durable events):** Atomic SQLite commits—`partStarted`, `partReplaced`, `partDeleted`, `toolStateChanged` (carrying complete `inputJson` / output), `tokensRecorded`, `extensionEvent`, and `messageFinished`.
- **`resync`:** Sent if a slow client falls behind the in-memory ring buffer. Reconcile from `GET /v2/sessions/{id}/events?sinceSeq=<last_seq>` or re-page `GET /v2/sessions/{id}/messages`.

---

## Driving a Session in 4 `curl` Calls

### 1. Ensure a Project & create a Session

```sh
base=http://127.0.0.1:8080

# Register or look up the Project for a workspace folder
curl -sS -X POST "$base/v2/projects/ensure" \
  -H 'content-type: application/json' \
  -d '{"path": "/home/me/my-app"}'

# Create a session (pass "ephemeral": true for unused auto-cleanup, or "tempChat": true for throwaway runs)
curl -sS -X POST "$base/v2/sessions" \
  -H 'content-type: application/json' \
  -d '{"agent": "hya-main", "model": "anthropic/claude-sonnet-4-6", "workdir": "/home/me/my-app"}'
```

*(Full UIs can also call `GET /v2/bootstrap?directory=/home/me/my-app` to load models, agents, skills, slash commands, and pending prompts in one round trip.)*

### 2. Open the SSE event stream

Subscribe **before** starting a turn so you receive early `seq = 0` deltas:

```sh
curl -N "$base/v2/sessions/$session/events/stream"
```

### 3. Create a Turn

```sh
curl -sS -X POST "$base/v2/sessions/$session/turns" \
  -H 'content-type: application/json' \
  -d '{"prompt": {"text": "Run the unit tests and summarize any failures"}}'
```

`CreateTurn` returns immediately while events stream over SSE until `messageFinished` (`409 session_busy` if a turn is already active; `429 overloaded` if admission queues are full). Scripts that prefer blocking over streaming can wait on `POST $base/v2/sessions/$session/turns/$turn/wait?timeoutMs=60000` (or cancel with `POST .../cancel`).

### 4. Respond to Interactions (permissions & questions)

When a tool requests approval or calls `ask_user`, a `permissionRequested` or `questionRequested` frame arrives on the stream (and in `GET /v2/interactions`). Reply to resume the turn:

```sh
# Single permission reply ("persist": true saves an Always rule)
curl -sS -X POST "$base/v2/interactions/$request/respond" \
  -H 'content-type: application/json' \
  -d '{"permission": {"allowed": true, "persist": false}}'

# Or answer a batched permission group with a scoped budget (CALL, STEP, TURN, SESSION, ALWAYS)
curl -sS -X POST "$base/v2/interactions/$request/respond" \
  -H 'content-type: application/json' \
  -d '{"permissionGroup": {"decision": "PERMISSION_GROUP_DECISION_ALLOW", "scope": "APPROVAL_SCOPE_SESSION", "budget": 5}}'

# Answer a question request whole: one entry per question of payload.questions, in order
curl -sS -X POST "$base/v2/interactions/$request/respond" \
  -H 'content-type: application/json' \
  -d '{"questionBatch": {"answers": [{"labels": ["staging"]}, {"labels": ["ship it"]}]}}'
```

A question request lists all its questions in `payload.questions`. `{"question": {"answer": "..."}}` answers a request that has exactly one question, and `{"question": {"rejected": true}}` rejects the whole request. Use one response form per request.

With `questionBatch.answers`, supply one entry per question in request order. A single-choice question takes exactly one label. A question with `multiple: true` takes zero or more distinct labels. A custom label must be the only label and is allowed only when the question has `custom: true`. A free-text question takes at most one entry. An invalid response fails with `400 invalid_argument` and leaves the request pending. For binary gRPC, use `RespondInteractionRequest.question_batch`. An older server rejects this batch with `INVALID_ARGUMENT`.

---

## Rust Client SDK (`hya-api`) & Direct gRPC

In Rust, enable the `client` feature on `crates/hya-api` to get both the typed HTTP/SSE SDK (`hya_api::sdk`) and generated `tonic` gRPC stubs (`hya_api::v2`):

```toml
[dependencies]
futures = "0.3"
hya-api = { path = "crates/hya-api", features = ["client"] }
reqwest = { version = "0.12", default-features = false, features = ["json", "rustls-tls"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

### Streaming a turn with `Sdk` and `SessionMirror`

`hya_api::sdk` provides three core types:
- **`Sdk`** — Directory-scoped HTTP/SSE client (`Sdk::for_local_daemon` disables env proxies and sets a 5 s connect / 30 s call timeout while leaving `wait_turn`, `stream_session`, and `*_unbounded` bundle calls unbounded).
- **`Client`** — Low-level unscoped HTTP client (`Client::with_http_client(base_url, http)` lets you attach default headers like `x-hya-bridge-token`).
- **`SessionMirror`** — Deterministic reducer that reconciles live `seq = 0` part deltas, durable `seq > 0` updates, `ExtensionEvent` frames, and `SessionInfo.extensions` snapshots without duplicating parts.

```rust,ignore
use futures::StreamExt;
use hya_api::sdk::{Sdk, SessionMirror};
use hya_api::v2 as pb;
use reqwest::Method;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sdk = Sdk::for_local_daemon("http://127.0.0.1:8080", "/home/me/my-app")?;

    let session = sdk
        .create_session(pb::CreateSessionRequest {
            agent: "hya-main".into(),
            model: "hya/offline".into(),
            workdir: Some("/home/me/my-app".into()),
            ..Default::default()
        })
        .await?;

    // Open SSE before creating the turn, then fold frames into SessionMirror
    let mut stream = sdk.stream_session(&session.id, session.last_seq).await?;
    let mut mirror = SessionMirror::from_session(&session, Vec::new());

    sdk.create_turn(
        &session.id,
        pb::create_turn_request::Kind::Prompt(pb::PromptTurn {
            text: "Summarize Cargo.toml".into(),
            ..Default::default()
        }),
    )
    .await?;

    while let Some(frame) = stream.next().await {
        let frame = frame?;
        if mirror.apply(&frame) {
            // True on `resync` or `sessionReverted`: re-page full transcript before re-seeding
            let refreshed = sdk.get_session(&session.id).await?;
            let mut all_msgs = Vec::new();
            let mut cursor = String::new();
            loop {
                let page = sdk
                    .list_messages_page(&session.id, &pb::PageRequest { limit: 50, cursor })
                    .await?;
                all_msgs.extend(page.messages);
                match page.page {
                    Some(info) if info.has_more => cursor = info.next_cursor,
                    _ => break,
                }
            }
            mirror = SessionMirror::from_session(&refreshed, all_msgs);
            continue;
        }
        if let Some(pb::stream_frame::Frame::Event(ev)) = &frame.frame
            && let Some(pb::stream_event::Payload::MessageFinished(fin)) = &ev.payload
            && fin.finish != pb::FinishReason::ToolCalls as i32
            && mirror.message(&fin.message).is_some_and(|m| m.role == pb::Role::Assistant as i32)
        {
            break;
        }
    }

    println!("Mirrored messages: {}", mirror.messages().len());
    let workflows = sdk
        .invoke_global_bundle_api("hya/workflow", Method::GET, "/workflows", None, None)
        .await?;
    println!("Workflows: {workflows}");
    Ok(())
}
```

### Direct gRPC & error codes (`x-hya-error-code`)

Point any `tonic`, Go, Python, or Connect/gRPC client at `http://127.0.0.1:<port>` using `proto/hya/v2` (`hya_api::v2::*_client` in Rust).

HTTP errors return `{"error": {"code": "...", "message": "..."}}`. Because multiple wire error codes share a gRPC status (for example, both `session_busy` and `failed_precondition` use gRPC `FailedPrecondition`), **every gRPC error also carries the exact wire code in the `x-hya-error-code` ASCII trailing metadata header**:

| `error.code` (`x-hya-error-code`) | HTTP | gRPC | Meaning |
| --- | ---: | --- | --- |
| `invalid_argument` | `400` | `InvalidArgument` | Malformed JSON, missing `directory`, or invalid cursor. |
| `permission_denied` | `403` | `PermissionDenied` | Disallowed `Host` header, browser over relay, or workspace boundary violation. |
| `not_found` / `session_not_found` | `404` | `NotFound` | Unknown resource or deleted session. |
| `session_busy` | `409` | `FailedPrecondition` | Turn already active on this session (queue follow-ups client-side). |
| `failed_precondition` / `conflict` | `409` | `FailedPrecondition` | Resource in use or stale revision. |
| `overloaded` | `429` | `ResourceExhausted` | Server step capacity and admission queue full; retry later. |
| `unavailable` | `503` | `Unavailable` | Daemon shutting down or relay disconnected. |

*(For one-shot CLI scripting without a persistent client, run `hya exec --json "..."` to read committed JSONL events from `stdout`; see [Automation & Headless Mode](../advanced/automation.md).)*

---

## Settings Endpoints (`Settings`)

Settings UIs read and edit the user's own `config.toml` and `permissions.toml` (the files `hya config paths` names) through `GET /v2/settings` and `PATCH /v2/settings` (`Sdk::get_settings`, `Sdk::update_settings`).

- **Read.** `GET /v2/settings` returns each file as stored (`values`: its own keys, no defaults and no other layers), its `path`, whether it `exists`, and an `error` when it cannot be read or fails validation. Secret values (keys named like API keys, tokens, passwords, credentials or cookies, and every value under `env` and `headers`) read as `"<redacted>"`; `{env:VAR}` and `{file:path}` references are shown. `overrides` lists the `config.toml` keys a profile, environment variable or command-line flag sets for this process (`source`: `profile:<name>`, `env:<VAR>`, `cli:<flag>`), so editing the base file would not change them. `profile` is the active profile.
- **Edit.** `PATCH /v2/settings` takes `file` (`SETTINGS_FILE_CONFIG` or `SETTINGS_FILE_PERMISSIONS`) and `edits`, each a key `path` from the file's root and a `value`; a missing or `null` value removes the key and prunes tables it leaves empty. A JSON object becomes a TOML table (an existing inline table stays inline), and numbers without a fraction become integers. Replacing a table removes omitted keys and preserves the order and comments of surviving keys. Integers must be between −9,007,199,254,740,991 and 9,007,199,254,740,991. A larger magnitude produces a file error on read and an omitted override value. Saving unchanged values leaves the file untouched. The edits apply together under the file's lock and are validated with the startup rules: an invalid result returns `invalid_argument` and writes nothing. `schema_version` cannot be edited, and a value containing `"<redacted>"` is refused.
- **When edits apply.** `permissions.toml` edits apply live. The daemon reloads direct edits to `default_agent`, `reasoning`, `context.compact_max_context` and `bundles.session_idle_secs` for new turns. Other config edits (and all config edits on servers without live reload) set `restartRequired` until restart to guarantee full application. Some changes can take effect earlier. The saved values reflect the edit immediately. The active profile, overrides and permissions file path stay those of the running server until restart. Trusted projects reload the saved preset against the running permissions file. Keep the pending preset in both files when switching paths until restart.

```sh
curl -sS -X PATCH "$base/v2/settings" \
  -H 'content-type: application/json' \
  -d '{"file": "SETTINGS_FILE_CONFIG", "edits": [{"path": ["context", "compact_max_context"], "value": 200000}]}'
```

---

## Provider Setup & Sign-in (`Catalog`, `Auth`)

Clients that let people add model providers use the catalog and auth endpoints (all on `Sdk`):

- **Providers.** `GET /v2/providers` (`list_providers`) lists configured providers and the registered protocol kinds. `PUT /v2/providers/{id}` (`upsert_provider`) creates or updates a `models.toml` entry from `kind`, `baseUrl` and an optional `apiKey`, then fetches its models. `DELETE /v2/providers/{id}` (`remove_provider`) removes the entry with its saved credentials and cached models, like `hya provider remove`; `references` lists `config.toml` keys that still name one of its models. `POST /v2/providers/{id}/refresh` and `POST /v2/providers/{id}/test` refetch models and probe one.
- **Types.** `GET /v2/auth/provider-types` (`list_provider_types`) lists what can be added, as a client builds its "Add provider" picker: presets (`preset:<id>`, only when their protocol is registered), a custom endpoint per protocol (`protocol:<kind>` or `bundle:<kind>` for a process provider), each provider a bundle runs without an endpoint (`bundle:<kind>`, a process provider that declared `endpoint: "none"`, such as one driving a local CLI; its form asks for no `base_url`, and `upsert_provider` accepts an empty one for it), and each registered sign-in flow (`sign-in:<oauth type>`, including flows from bundles). `bundleId` names the bundle that registered a type's protocol or flow (empty for hya's built-in protocol and presets); types follow the bundle catalog, so a client re-reads this list after a bundle change. Each type carries `auth` (`API_KEY`, `NONE` or `SIGN_IN`), the `kind` to write, a `suggestedProviderId`, and `fields`: the form to render, each with a `key`, `label`, `help`, `kind` (`TEXT`, `SECRET`, `URL`, `CHOICE`), `required`, `defaultValue` and `placeholder`. Use the returned fields to render the form. For process providers, `API_KEY` means the form accepts a key. A provider that handles its own sign-in can leave this field empty. A model that overrides the protocol with an HTTP protocol still needs a provider URL.
- **Sign-in sessions.** `POST /v2/auth/logins` (`start_provider_login`) starts the flow named by `oauthType` for `providerId`, running it inside the server, and returns a `ProviderLogin`. Set `local: true` only if the browser can reach the server's loopback listener. A remote client must hide flows marked `requiresLoopback`. The server rejects those flows when `local` is false. Other flows can offer a pasted code or device polling. Starting a sign-in cancels the previous flow if it has not begun saving. Follow it with `GET /v2/auth/logins/{id}?after=<revision>&waitMs=<ms>` (`get_provider_login`), which waits up to `waitMs` (at most 30000) for a newer `revision`. While `state` is `WAITING`, `step` says what to show: the `url` to open (the server never opens a browser; the client does, when `openBrowser` is set), a `verificationCode` to display, and `wait`: `CALLBACK` (the browser returns to hya by itself), `POLL` (the provider is polled until the person approves), or `ANSWER` (render `step.fields`, today a single secret `code`, and send them with `POST …/answer`, `answer_provider_login`). `POST …/cancel` stops a flow before saving. Once saving begins, cancellation returns the current state and the client keeps polling until the result is final. The session ends `SUCCEEDED` with `result` (account, endpoint, models and the rebuilt `provider`), `FAILED` with `error`, or `CANCELLED`; finished sessions are kept for 10 minutes.

```sh
id=$(curl -sS -X POST "$base/v2/auth/logins" -H 'content-type: application/json' \
  -d '{"providerId": "anthropic", "oauthType": "claude-plan"}' | jq -r .loginId)
curl -sS "$base/v2/auth/logins/$id?after=1&waitMs=10000" | jq .step
curl -sS -X POST "$base/v2/auth/logins/$id/answer" -H 'content-type: application/json' \
  -d '{"values": {"code": "<code#state from the page>"}}'
```

---

## Bundle Management & Registries (`Catalog`)

Installing, uninstalling, enabling or disabling a bundle refreshes the scope and returns a `BundleChange`. Clients can then reload `GET /v2/auth/provider-types`. A process provider appears as `bundle:<kind>` and a custom endpoint as `protocol:<kind>`. Both identify their source with `bundleId` when registered by a bundle.

Editing the registry list takes effect on the next search or install. Adding a registry returns `BundleRegistryInfo`. Removing one returns the remaining entries in `RemoveBundleRegistryResponse`. Neither action refreshes installed bundles.

- **Installed.** `GET /v2/bundles?directory=<dir>` (`list_bundles`) lists bundles with `scope`, `state`, `enabled`, `removable` and `components`, like `hya bundle list`. `POST /v2/bundles:install` (`install_bundle`) installs a `.hyabundle` from an absolute path on the server's machine; `POST /v2/bundles:uninstall` (`uninstall_bundle`) and `POST /v2/bundles:set-enabled` (`set_bundle_enabled`) remove and switch bundles; `POST /v2/bundles:refresh` (`refresh_bundles`) re-reads the catalog.
- **Registries.** `GET /v2/bundle-registries` (`list_bundle_registries`) lists the registries installs try, in order: `official` first (unless removed), then added ones, like `hya bundle registry list`. `PUT /v2/bundle-registries/{name}` (`add_bundle_registry`) adds one or changes its `url` (`https://`, loopback `http://`, or `file://`); `DELETE /v2/bundle-registries/{name}` (`remove_bundle_registry`) removes one and returns the rest. Removing `official` turns hya's registry off until it is added again. The list is the user's `bundle-registries.json` beside `config.toml`, shared with the CLI and every profile.
- **Search.** `GET /v2/registry-bundles?query=<text>&registry=<name>` (`search_registry_bundles`) lists what the registries' indexes offer, matching `query` against id, summary, tags and capabilities (empty lists everything). Each `RegistryBundle` carries `latestVersion`, `runtimeKind`, `trustTier`, `capabilities`, `supportedTargets`, the `registry` listing it, and `installedVersion` when it is in the user registry. A registry that cannot be read is reported in `errors` while the others are listed.
- **Install from a registry.** `POST /v2/bundles:install-from-registry` (`install_registry_bundle`) installs `bundle` (`publisher/name`, optionally `@version`) from `registry` (empty tries every registry) into the user registry, like `hya bundle install [--registry NAME] ID -y`: it resolves prerequisites, downloads and verifies archives for the server's platform, runs install self-checks, and refreshes. A newer version replaces the installed one, so this also upgrades. The request is the confirmation: show the bundle, its registry and `trustTier` before sending it. An unknown bundle or registry is `NOT_FOUND`; a bundle without an archive for this platform is `INVALID_ARGUMENT`.
- **Batch installation and updates.** `POST /v2/bundles:update` (`update_bundles`) accepts `bundles`, a list of releases such as `publisher/name@1.2.3`, and an optional `registry`. New bundles can be installed alongside upgrades. For each release, the server uses the first registry offering the requested ID and version, or only the named registry. Omitting a version selects the newest compatible release in the first matching registry. The server resolves prerequisites, verifies archives, and commits all bundles in one registry transaction. A missing release, namespace conflict or failed self-check leaves all versions unchanged. The server then refreshes the scope once and returns `bundleIds` in request order and the `refresh` result. An empty list, duplicate ID or invalid ID returns `INVALID_ARGUMENT`. An unknown registry returns `NOT_FOUND`.

Registry installs and updates leave user profile files unchanged. Use the CLI for profile setup.

The SDK lets `search_registry_bundles` wait for each registry's own timeout so that it can return partial results. The 30-second local daemon timeout also excludes `install_bundle`, `install_registry_bundle`, `update_bundles` and `refresh_bundles`. When a registry is unreachable, an install without a registry name continues to the next registry. A malformed manifest stops resolution.

```sh
curl -sS -X PUT "$base/v2/bundle-registries/anyin233-agy" -H 'content-type: application/json' \
  -d '{"url": "https://raw.githubusercontent.com/anyin233/hya-agy/main/registry"}'
curl -sS "$base/v2/registry-bundles?query=agy" | jq '.bundles[] | {id, latestVersion, trustTier}'
curl -sS -X POST "$base/v2/bundles:install-from-registry" -H 'content-type: application/json' \
  -d '{"bundle": "anyin233/agy", "registry": "anyin233-agy"}' | jq .bundleId
```

---

## Bundle Endpoints (`BundleApi`) & `ExtensionEvent`s

Core `hya.v2` services stay free of bundle-specific RPCs. Instead, [native](native-abi.md) and [JS/plugin](bundles.md) bundles expose HTTP/gRPC endpoints through **`hya.v2.BundleApi`** (percent-encoding `/` as `%2F` in `{bundle}`):

| Route | gRPC Method | Purpose |
| --- | --- | --- |
| `GET /v2/bundle-apis` | `BundleApi.ListBundleApis` | List bundle endpoints active in the given `session` or `directory`. |
| `ANY /v2/sessions/{session}/bundles/{bundle}/{path}` | `BundleApi.InvokeSessionBundleApi` | Call a session-scoped bundle route (e.g. `hya%2Fmulti-agent/steer`, `hya%2Fworkflow/state`, `hya%2Fagent-channels/inbox`). |
| `ANY /v2/bundles/{bundle}/api/{path}` | `BundleApi.InvokeGlobalBundleApi` | Call a workspace/global route (e.g. `GET /v2/bundles/hya%2Fworkspace-files/api/fs/find?directory=...&pattern=**/*.rs` or `hya%2Fcoding-extras/api/lsp/symbols`). |

Durable domain events emitted by bundles stream inside `StreamEvent.extensionEvent` (`{ sessionId, bundle, kind, payload }`), while each bundle's folded `ProjectionReducer` snapshot is returned on `SessionInfo.extensions["<bundle-id>"]` (accessible via `mirror.extension("hya/workflow")` in Rust).

Explore every message, query parameter, and enum in the **[Full `hya.v2` API Reference](../protocol/api-reference.md)** and **[OpenAPI 3.1 Schema](../protocol/openapi.json)**.
