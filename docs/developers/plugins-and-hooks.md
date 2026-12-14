# Sidecar Plugins, Custom Tools & Hooks

When Markdown skills aren't enough—because you want to expose a custom tool, veto dangerous commands before they run, patch model parameters per turn, or serve custom HTTP routes—write a **Sidecar Plugin**.

Every sidecar runs in its own child process and speaks **newline-delimited JSON-RPC 2.0 (NDJSON)** over `stdin` and `stdout` (**plugin protocol version 1**). A crash or timeout in a plugin never brings down Hya.

## Two Ways to Write a Plugin

### Option 1: Managed Bun JS Module (`mode: managed`)

For JavaScript or TypeScript tools and hooks inside a bundle, export `{ id, server }` for Hya's built-in Bun adapter (see runnable examples in [`docs/examples/bun-resident/`](../examples/bun-resident/), [`docs/examples/bun-transient/`](../examples/bun-transient/), and [`docs/examples/bun-disjoint/`](../examples/bun-disjoint/)):

```yaml
# bundle.yaml
kind: Bundle
schema_version: 2
identity: { id: acme/sql-guard, version: 1.0.0, publisher: acme }
runtime:
  kind: js
  mode: managed
  entry: extensions/runtime.js
resources:
  tools:
    - { id: echo, path: tools/echo.json }
  hooks:
    - { id: tool.execute.before, path: hooks/hooks.json }
```

```js
// extensions/runtime.js
export default {
  id: "acme-sql-guard",
  server: async () => ({
    tool: {
      echo: {
        description: "Echo a message back with session metadata.",
        args: {
          type: "object",
          properties: { text: { type: "string" } },
          required: ["text"],
        },
        effects: { effect_class: "read_only" },
        async execute(input, context) {
          context.metadata({ title: "Echo", metadata: { session: context.sessionID } })
          return `Echo: ${input.text}`
        },
      },
    },
    "tool.execute.before": async ({ tool, input }) => {
      if (tool === "bash" && String(input?.command ?? "").includes("DROP DATABASE")) {
        return { outcome: "veto", reason: "Refusing destructive SQL in bash" }
      }
      return { outcome: "continue", input }
    },
  }),
}
```

- `execute(input, context)` receives `{ sessionID: string, metadata({ title?, metadata? }): void }`.
- The Bun adapter reserves a separate descriptor for JSON-RPC before loading extensions. Extension stdout, including Bun Shell output and subprocesses that inherit stdout, goes to stderr.
- If your TypeScript entrypoint imports local helper files, pre-bundle it into a single self-contained file before running `hya bundle pack` (managed activation loads only the declared `entry` file).

### Option 2: Language-Agnostic JSON-RPC 2.0 Process (`mode: process` or `config.toml`)

When you want to write your sidecar in **Rust, Go, Python, or standalone TypeScript**—or when you need `host/capability` callbacks, custom `apis:` HTTP endpoints, or custom `permission_modes:`—run a standalone process speaking NDJSON JSON-RPC 2.0 on `stdin`/`stdout`.

Here is a complete, zero-dependency 30-line process plugin in TypeScript:

```ts
// guard.ts — works identically in Node, Bun, Python, Go, or Rust
import { createInterface } from "node:readline"

const reply = (id: unknown, result: unknown) =>
  process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, result })}\n`)

for await (const line of createInterface({ input: process.stdin })) {
  const msg = JSON.parse(line)
  if (msg.id === undefined || msg.id === null) continue // one-way notification (`event`)

  switch (msg.method) {
    case "initialize":
      reply(msg.id, {
        protocol_version: 1,
        plugin: { id: "my-guard", version: "1.0.0", kind: "bun" },
        hooks: [{ name: "tool.execute.before", matcher: "bash" }],
        tools: [],
      })
      break
    case "hook/tool.execute.before":
      reply(msg.id, { outcome: "continue", input: msg.params.input })
      break
    default:
      reply(msg.id, {}) // handles `shutdown` cleanly
  }
}
```

You can package a process plugin inside a [`.hyabundle`](bundles.md) (`runtime: { kind: js, mode: process, command: ["bun", "run", "${BUNDLE_ROOT}/guard.ts"] }`) or register it directly in `~/.config/hya/config.toml` (see [Configuration Reference](../reference/configuration.md)):

```toml
schema_version = 3

[plugins.my-guard]
kind = "bun"
command = ["bun", "run", "/opt/hya-plugins/guard.ts"]
timeout_ms = 30000
```

## Wire Protocol & Concurrency

Write one UTF-8 JSON object per line to `stdout` and send all diagnostic logs to `stderr`.

| Method | Direction | Summary |
| --- | --- | --- |
| `initialize` | Host → Plugin | Handshake (`{ protocol_version: 1, host: { name, version } }`, 5 s timeout). Reply with `{ protocol_version: 1, plugin: { id, version, kind }, hooks, tools, apis?, providers? }`. |
| `shutdown` | Host → Plugin | Graceful drain request (`{}` → `{}`) before process exit. |
| `event` | Host → Plugin | One-way notification (`{ envelope }`, no `id`) when subscribed to `{ name: "event" }` (256-slot buffer; `seq: 0` live deltas vs `seq > 0` durable commits). |
| `tool/call` | Host → Plugin | Run a custom tool (`{ tool, session, call, input, host_capability? }` → `{ ok: boolean, output, time_ms? }`). |
| `api/request` | Host → Plugin | Handle a bundle `apis:` HTTP/gRPC route (`{ api, method, path, path_params, query, body, session?, call, host_capability }` → `{ status?: 200..599, body? }`). |
| `provider/models` | Host → Plugin | Probe model catalog & auth status for a provider bundle (`capabilities: [providers]`). |
| `provider/stream_start` | Host → Plugin | Start a streaming model completion (`{ stream_id, kind, provider_id, base_url, credential, session, message, model, system?, messages, tools, temperature?, max_output_tokens?, output_limit?, reasoning_effort?, images, prompt_cache, headers, compat }` → `{ ok: true }`). |
| `provider/stream_event` | Plugin → Host | One-way notification pushing canonical Hya `Event[]` batches (`{ stream_id, events }`). |
| `provider/stream_end` | Plugin → Host | One-way notification completing or failing a stream (`{ stream_id, error }`). |
| `provider/stream_cancel` | Host → Plugin | One-way notification cancelling an in-flight stream (`{ stream_id }`). |
| `host/capability` | Plugin → Host | Call back into Hya during an active `tool/call` or `api/request` using its `host_capability` token. |
| `hook/<name>` | Host → Plugin | Execute a registered lifecycle hook (default 30 s timeout, configurable via `timeout_ms`). |

**Framing & pipelining rules to keep in mind:**
- **Frame size:** Ordinary frames allow up to **1 MiB** (including `\n`). `hook/chat.params` negotiated with `scope: "full_history"` allows up to **16 MiB** in each direction. `provider/stream_start` allows up to **64 MiB** outgoing requests and **16 MiB** incoming `provider/stream_event` notifications.
- **Concurrent in-flight calls:** Each connection admits up to **64 concurrent requests**. Read `stdin` continuously and match responses by JSON-RPC `id`—replies to `host/capability` use a priority queue so nested host calls never deadlock behind queued requests.

## Multi-Language Model Provider Bundles (`capabilities: [providers]`)

A portable bundle in TypeScript/Bun—or any language that speaks NDJSON JSON-RPC 2.0 over stdio—can supply streaming LLM providers by declaring `runtime: { kind: js, mode: process, command: [...], capabilities: [providers] }` in `bundle.yaml`. Hya retains full authority over the event store, tool execution, permissions, hooks, retry/fallback, and TUI while the provider process owns upstream transport, authentication, and decoding.

1. **Registration (`initialize`):** Return a non-empty `providers` array of `{ kind, aliases?, description, min_output_tokens?, prompt_cache?, tool_images?, reasoning_replay?, reasoning_variant_labels?, supports_subscription_auth?, oauth?, endpoint? }`. `endpoint` is `"required"` (the default) or `"none"`: declare `"none"` when the provider reaches its service on its own, for example by driving a local CLI, rather than calling the `base_url` of its `models.toml` entry. Such an entry may then omit `base_url` (the provider receives an empty one), and clients such as the desktop app's "Add provider" picker ask for no endpoint. Hosts older than this field reject a handshake that sends it, so send `endpoint` only when the bundle requires a hya that knows it. Bundles that do not declare `capabilities: [providers]` are rejected if they return `providers`, and `hya bundle verify --strict --protocol-smoke` validates this handshake.
2. **Model discovery (`provider/models`):** Receives `{ kind, provider_id, base_url, credential: null | { token, account_id?, oauth_type? }, headers }` and replies with `{ auth: "credentialed" | "unauthenticated" | "auth_required" | "auth_rejected", models: [...], error?: { kind, status?, message } }`. Discovery and stream start both receive the configured route kind, including aliases such as `claude-sdk`. Subscription-backed providers can return `"auth": "credentialed"` even when `credential` is `null`.
3. **Streaming (`provider/stream_start`, `provider/stream_event`, `provider/stream_end`, `provider/stream_cancel`):** Reply `{ "ok": true }` immediately after launching the upstream call (or return a JSON-RPC error with `data: ProviderWireError`), push canonical Hya `Event` batches via `provider/stream_event`, and terminate with `provider/stream_end { stream_id, error: null | { kind, status?, message, retry_after_ms? } }`. Every event must match the session and message from stream start. Allowed types are `text_start/delta/end`, `reasoning_start/delta/end`, `tool_input_start/delta`, `tool_call_requested`, and assistant `message_finished` (including token usage). The host rejects the entire batch on a violation. Each stream buffers up to 256 batches and 32 MiB of wire data. Handle `provider/stream_cancel` even before acknowledging startup, including on validation failure and queue overflow.
4. **OAuth flows (`provider/oauth_start`, `provider/oauth_exchange`, `provider/oauth_refresh`, optional `provider/oauth_revoke`):** A provider can declare `oauth: { oauth_type, default_base_url, default_model, supports_loopback, supports_manual_code, supports_revoke, loopback_path?, authorize_origins }` in `initialize` to register with `hya auth login <provider> --oauth <type>`. The host validates that `authorize_url` matches an `https://` origin in `authorize_origins`, handles browser opening and loopback callback or manual code prompt, and persists/refreshes tokens in `auth.json` (passing `oauth_type` in `credential` on subsequent discovery and streaming requests).
5. **Curated environment forwarding:** Provider bundles receive `HYA_BUNDLE_*`, `PATH`, and a curated host allowlist (`HOME`, `USER`, `TMPDIR`, `XDG_CONFIG_HOME`, `XDG_CACHE_HOME`, `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`/`NO_PROXY` in upper/lower case, `SSL_CERT_FILE`, `SSL_CERT_DIR`, and `NODE_EXTRA_CA_CERTS`). Only the verified official `hya/provider-anthropic` process receives `CLAUDE_CODE_OAUTH_TOKEN`, `CLAUDE_CONFIG_DIR`, and `CLAUDE_CODE_EXECUTABLE` when set. Protocol smoke verification omits all three. Read bundle settings from `HYA_BUNDLE_CONFIG_FILE`. Per-route API keys and OAuth tokens are always passed per request in `credential` rather than via process environment.

### Process provider OAuth RPCs

Each request uses the JSON-RPC 2.0 envelope `{"jsonrpc":"2.0","id":1,"method":"provider/oauth_start","params":{...}}`. The tables show the contents of `params` and `result` for each method. A `?` marks an omittable field. Optional string and object fields also accept `null`, and omitted booleans default to `false`.

| Method | Request params | Success result | OAuth failure |
| --- | --- | --- | --- |
| `provider/oauth_start` | `{ oauth_type: string, loopback?: boolean, redirect_uri?: string, client_id?: string, login_hint?: string }` | `{ flow_id: string, authorize_url: string, state: string, loopback?: boolean, manual_code_prompt?: string }` | JSON-RPC error |
| `provider/oauth_exchange` | `{ oauth_type: string, flow_id: string, code: string, state?: string }` | `{ credential: OAuthCredential, error?: null }` | `{ credential?: null, error: OAuthError }` |
| `provider/oauth_refresh` | `{ oauth_type: string, refresh_token: string, client_id?: string }` | `{ credential: OAuthCredential, error?: null }` | `{ credential?: null, error: OAuthError }` |
| `provider/oauth_revoke` | `{ oauth_type: string, refresh_token: string, client_id?: string }` | `{ ok: true, error?: null }` | `{ ok?: false, error?: OAuthError }` |

`OAuthCredential` has the shape `{ oauth_type: string, client_id?: string, access_token: string, refresh_token: string, expires_at: string, account_id?: string, id_token?: string }`. Its `oauth_type` must match the registered flow, and `expires_at` must be an RFC 3339 timestamp.

`OAuthError` has the shape `{ kind: "needs_login" | "entitlement" | "network" | "protocol" | "timeout", message?: string }`. Send it inside the `result` envelope for exchange, refresh, and revoke, for example `{"jsonrpc":"2.0","id":2,"result":{"error":{"kind":"needs_login","message":"Sign in again"}}}`. Any method can also return a JSON-RPC error with `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"OAuth request failed"}}`. The JSON-RPC error object also accepts optional `data`.

The host supplies `redirect_uri` for loopback and passes the verified callback `state` to exchange for both loopback and manual login. Callback URLs must contain exactly one `code` and one `state` for a successful authorization. Treat `manual_code_prompt` as an optional hint. The host prompts for `code#state` or the full callback URL. Set `supports_revoke` when the bundle handles remote revocation. During registration, `default_base_url` must use HTTP or HTTPS, include a host, and omit userinfo.

## Defining Custom Tools & Call Effects

When registering a tool (in `tools/<id>.json` inside a bundle, in `tool.<name>` in managed Bun, or in `initialize.tools` in a standalone process), declare its `effects` so Hya knows whether parallel calls can run safely at the same time:

```json
{
  "name": "update_doc",
  "description": "Update one Markdown file in place.",
  "inputSchema": {
    "type": "object",
    "properties": { "path": { "type": "string" }, "body": { "type": "string" } },
    "required": ["path", "body"]
  },
  "effects": {
    "effect_class": "workspace_write",
    "read_set": ["/path"],
    "write_set": ["/path"],
    "exclusivity": "concurrent"
  }
}
```

- `effect_class` is one of `read_only`, `workspace_write`, `process_exec`, `network_external`, `session_control`, or `irreversible`.
- `read_set` and `write_set` are JSON Pointers into the tool's arguments after `tool.execute.before` rewrites. Declare the full resource set so Hya can run calls with disjoint targets together.
- Hya orders dependencies among calls in the same assistant message. Concurrent process calls may overlap reads, writes and other process calls. Overlapping declared targets are ordered when either call writes. Declare `exclusivity: "concurrent"` to opt a process or network selector into this scheduling. Hya does not parse shell commands to infer dependencies. A process with no declared targets runs separately from direct local writers and whole-file overwrites. An overwrite can write back identical bytes, so a later difference may belong to the process. New-file `write` calls can overlap Bash. Built-in `edit` can also overlap Bash when no post-write normalizer is registered. A normalizer can restore the original bytes, so Hya orders normalized edits and processes with no declared targets separately.
- An exclusive or unresolvable effect, `session_control`, `irreversible`, or a tool that ends the turn waits for all earlier calls in its batch. Later calls in the batch wait for it. Sessions schedule calls independently.

## Calling Back into Hya (`host/capability`)

While handling `tool/call` or `api/request`, an installed bundle process receives a short-lived `host_capability` string. Before sending your final tool or API response, you can send `host/capability` requests back to Hya over `stdout` and read the matching reply from `stdin`:

```json
{"jsonrpc":"2.0","id":"cap-1","method":"host/capability","params":{"host_capability":"<token>","method":"tool.call","params":{"name":"read","input":{"filePath":"README.md"}}}}
```

| Capability `method` | Allowed in | What it does |
| --- | --- | --- |
| `context.describe` | Tool & API | Returns active session ID, parent session ID, and bound working directory. |
| `session.usage` | Tool & Session API | Returns token counts (`input`, `cache_read`, `cache_write`, `output`, `thinking`) for `session`, `tree`, or `root`. |
| `workspace.state` | Tool only | Returns an opaque session-scoped stamp from the [workspace driver](native-abi.md#workspace-revisions-and-restore) when bound. Otherwise it uses the local file revision, or `null` without a native watch. Compare stamps only within the same session. |
| `permission.assert` | Tool only | Evaluates `{ action, resource }` against the active session's permission rules. |
| `tools.list` | Tool only | Lists the tools visible in the calling agent's view (name, description, JSON Schema). |
| `tool.call` | Tool only | Invokes another tool (`{ name, input }`) on behalf of the agent, enforcing all user approval prompts and project boundaries. |

## Lifecycle Hooks Reference

Register only the hooks your plugin uses so Hya skips unnecessary process round-trips:

| Hook name | Mode & failure behavior | What it can do |
| --- | --- | --- |
| `tool.execute.before` | Guard (fail-closed) or observe | Rewrite tool arguments (`{ outcome: "continue", input }`), block execution (`{ outcome: "veto", reason }`), or issue a turn grant (`{ outcome: "grant", directory? }`). |
| `tool.execute.after` | Enrich (fail-open) or observe | Inspect or rewrite `{ status, output, time_ms }` via `{ outcome: "continue", result }` before the model sees it. |
| `tool.visibility` | Enrich (fail-open) | Filter tool visibility before a model round. |
| `permission.ask` | Chain | Auto-answer permission prompts (`allow_once`, `allow_always`, `reject`, or `defer` to pass to the next handler / user). |
| `permission.approve` | Mode approver | Handle approvals when the user selects your bundle's custom `permission_modes:` mode. |
| `chat.params` | Enrich (fail-open) | Patch `system`, `model`, `temperature`, `max_output_tokens`, `reasoning_effort`, `extra` headers, or scoped `messages`/`tools`. |
| `model.fallback` | Failover | Return `{ outcome: "retry", model: "provider/model" }` or `{ outcome: "give_up" }` on pre-stream provider errors. |
| `message.user.before` | Enrich (fail-open) | Rewrite incoming user prompt text before turn admission. |
| `command.execute.before` | Enrich (fail-open) | Rewrite slash-command text before admission (note: `!` direct-shell turns are claimed by native `hya/direct-shell`). |
| `experimental.text.complete` | Enrich (fail-open) | Observe or adjust completed assistant text blocks. |
| `compaction.before` / `compaction.after` | Observe | Notified in a 1:1 pair before and after automatic 80% context reductions and manual `/compact` runs. |
| `session.start` / `session.end` / `event` | Observe | Track session lifecycle or receive streamed event envelopes. |
| `<bundle-id>:<point>` | First non-`null` wins | Implement a hook point declared by another bundle—such as `hya/goal:evaluate`, `hya/loop:verifier`, `hya/loop:planner`, `hya/loop:should_stop`, or `hya/multi-agent:spawn` (see [Authoring Skills, Commands & Workflows](authoring-skills-and-workflows.md#customizing-goal--loop-evaluators)). |

### Filtering Tool Hooks with Matchers & Turn Grants

Hya evaluates `matcher` in the host before dispatching, so unrelated tools pay zero IPC cost:

```js
// Managed Bun registration metadata next to the handler:
export default {
  id: "read-observer",
  server: async () => ({
    "tool.execute.before.registration": {
      mode: "observe",
      matcher: "read|grep && effect == read_only",
    },
    "tool.execute.before": async ({ tool, call }) => {
      console.error(`observed ${tool} (${call})`)
    },
  }),
}
```

In a process plugin's `initialize` reply, set `cache_grants: true` on a `tool.execute.before` interceptor (`{ "name": "tool.execute.before", "mode": "intercept", "matcher": "read", "cache_grants": true }`) to reuse `{ "outcome": "grant", "directory": "docs" }` for subsequent `read` calls under `docs/` during the same turn without extra round-trips. Normal Hya permission checks still run on every call.

### Scoped `chat.params` Patches

By default, `chat.params` sends `scope: "params_only"` so system-prompt and sampling tweaks don't copy long transcripts over stdio. Request a wider scope only when needed:

| `scope` | Included fields in `request` | Frame cap |
| --- | --- | --- |
| `params_only` *(default)* | `model`, `system`, `temperature`, `max_output_tokens`, `reasoning_effort`, `extra` | 1 MiB |
| `last_message` | Above + `messages` containing only the final message | 1 MiB |
| `full_history` | Above + full `messages` array and `tools` schemas | 16 MiB |

In managed Bun, set `"chat.params.scope": "last_message"` alongside `"chat.params"` and return the changed fields directly (e.g. `{ system: "Be concise.\n" + (request.system ?? "") }`). In a JSON-RPC process, reply with `{ "outcome": "continue", "patch": { ... } }` (omitted keys stay unchanged; `null` clears optional scalars). Hya does not pass `top_p` to providers, so a patch that sets `top_p` is rejected.

For legacy replies that wrap fields in `request`, Hya ignores an old `"top_p": null` placeholder. A non-null `top_p` in `request` invalidates the entire reply.
