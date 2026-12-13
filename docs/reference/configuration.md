# Configuration Reference

Authoritative reference for Hya's TOML configuration files, profile inheritance, Project overrides, model declarations, permission rules, TUI layout settings, and per-bundle configuration.

---

## File overview & precedence

### Live server reload

The daemon watches `config.toml` and the selected models and permissions files. To reload explicitly, run `hya server reload` or POST `{}` to `/v2/server:reload`. An invalid file rejects the request with HTTP 400 (`invalid_argument`); automatic reload keeps the last valid settings. Successful changes advance the server generation and publish `CatalogUpdated`. `GET /v2/config` returns redacted effective settings under `values`. Changes to `default_agent` affect new sessions; running turns keep their pinned runtime settings.

### Configuration files

All user configuration files default to `~/.config/hya/` (or `$XDG_CONFIG_HOME/hya` / `$HYA_HOME/config`; see [Troubleshooting, Paths & Environment](troubleshooting.md)).

| File | Schema Header / Version | Purpose |
| --- | --- | --- |
| `config.toml` | `schema_version = 3` (`schema/v3/config.json`) | Core backend config: default model/agent, roles, bundle selection, MCP, plugins, Code Mode, context, and admission limits. |
| `profiles/<name>.toml` | `schema/v3/profile.json` *(no `schema_version`)* | Composable overrides (`extends = "default"`) selected via `--profile <name>` or `$HYA_PROFILE`. |
| `models.toml` | `schema_version = 1` (`schema/v3/models.json`) | Provider endpoints, catalog discovery settings, compatibility flags, and model metadata overrides. |
| `permissions.toml` | `schema_version = 1` (`schema/v3/permissions.json`) | Global and per-Project `allow`/`ask`/`deny` rules, named presets, remembered grants, and checkout trust. |
| `tui.toml` | `version = 2` (`schema/v3/tui.json`) | Declarative TUI layout preset, theme, statusline segments, composer behavior, and default shortcuts. |
| `bundles/<publisher>/<name>.toml` | Extension-owned TOML | External per-bundle settings merged underneath inline `[bundles."<publisher>/<name>"]` tables. |
| `<project>/.hya/config.toml` | Subset of `config.toml` | Shared repository overrides (loaded only when Project checkout trust is `all`). |
| `<project>/.hya/config.local.toml` | Subset of `config.toml` | Machine-local gitignored repository overrides (loaded only when Project checkout trust is `all`). |

### Merge & layer precedence (lowest → highest)

1. External bundle defaults (`bundles/<publisher>/<name>.toml`)
2. User base `config.toml` (`--config` > `$HYA_CONFIG` > `<config-dir>/config.toml`)
3. Active `profiles/<name>.toml` chain (parent `extends` first, selected profile last)
4. Registered Project `.hya/config.toml` (`all` trust only; primary root last)
5. Registered Project `.hya/config.local.toml` (`all` trust only; primary root last)
6. Environment variables (`$HYA_MODEL`, `$HYA_BUILTIN_BUNDLES`, `$HYA_TOKEN_ACCOUNTING`, etc.)
7. CLI flags (`--model`, `--bare`, `--bundles`, `--yolo`, `--profile`)

Tables merge recursively; scalars and arrays replace values from lower layers. Inspect the merged result and per-key provenance anytime with `hya config show --effective`.

---

## Core backend configuration (`config.toml`)

`config.toml` requires `schema_version = 3` and rejects unknown keys outside bundle and plugin config tables. First-run startup creates a starter file automatically when missing.

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3
default_model = "anthropic/claude-sonnet-4-6"
reasoning = "medium"
```

### Top-level keys

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `schema_version` | `u32` | **Required (`3`)** | Base configuration schema version. |
| `default_model` | `string` | First live model, else `hya/offline` | Default `provider/model` (`#effort` suffix or `@role` allowed) when no agent pin or `--model` applies. |
| `default_agent` | `string` | `hya-main` (or `hya-bare` under `--bare`) | Default root agent ID for new sessions. |
| `reasoning` | `string` | — | Fallback reasoning effort (`none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`). |
| `profile` | `string` | `"default"` | Default standalone profile when `--profile` and `$HYA_PROFILE` are unset. |
| `models_file` | `string` | Sibling `models.toml` | Path override for model and provider declarations (`$HYA_MODELS_CONFIG` wins). |
| `permissions_file` | `string` | Sibling `permissions.toml` | Path override for permission rules and Project trust (`$HYA_PERMISSIONS_CONFIG` wins). |
| `permission_preset` | `string` | — | Active `[presets.<name>]` entry from `permissions.toml`. |
| `roles` | `map<name, string \| string[]>` | `{}` | Named `@role` aliases mapping to a model or ordered failover list (up to 8 alias levels). Use `roles`; top-level `categories` is not accepted. |
| `agents` | `map<id, {model?, reasoning?}>` | `{}` | Per-agent model and reasoning effort pins. |
| `bundles` | `table` | `{builtin = {profile = "full"}, session_idle_secs = 3600}` | Installed bundle selection, idle reload interval, and inline `[bundles."<publisher>/<name>"]` overrides. |
| `mcp` | `map<name, Mcp>` | `{}` | Local stdio and remote HTTP/SSE MCP tool servers (`[A-Za-z0-9_-]+` server names). |
| `plugins` | `map<id, Plugin>` | `{}` | Sidecar JSON-RPC plugins (`rust`, `bun`, `claude`, `other`) and Project plugin overrides. |
| `tools` | `{code?: CodeToolConfig}` | `{code = {mode = "normal"}}` | Core Code Mode (`code-mode__run`) and optional Jev classifier settings. |
| `context` | `{token_accounting?, compact_max_context?}` | `{token_accounting = "auto", compact_max_context = 400000}` | Context window occupancy accounting and auto-compaction window cap. |
| `provider_retry` | `{max_attempts?, backoff_base_ms?, backoff_max_ms?}` | Engine defaults | Global retry budget for upstream provider routes. |
| `catalog_scopes` | `{directory_max?, project_max?, max?, idle_ttl_secs?}` | `{directory_max = 1024, project_max = 32, idle_ttl_secs = 1800}` | Cached Directory and Project catalog overlay limits. |
| `projection_cache_budget_bytes` | `u64` (`>= 1`) | `1610612736` (1.5 GiB) | In-memory byte budget for folded session projections. |
| `admission` | `AdmissionFile` | See [`admission`](#admission) | Depth-reserved concurrency pools for streams, steps, and leaf tools. |

### `bundles.builtin`

Control which installed bundles load at startup (see [Built-in Tools, Agents & Bundles](tools-and-bundles.md)):

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[bundles]
session_idle_secs = 3600

[bundles.builtin]
profile = "full"
enable = []
disable = ["hya/network", "hya/session-title"]
```

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `bundles.builtin.profile` | `"full" \| "bare"` | `"full"` | `"full"` enables all installed bundles; `"bare"` starts empty. |
| `bundles.builtin.enable` | `string[]` | `[]` | Bundle IDs (`publisher/name`) to add when `profile = "bare"`. |
| `bundles.builtin.disable` | `string[]` | `[]` | Bundle IDs to exclude (e.g. `["hya/network"]` for air-gapped hosts or `["hya/hashline"]` for core file tools). |

### `bundles.session_idle_secs`

`bundles.session_idle_secs` (`u64`, default `3600`) sets how many seconds a session tree must remain idle before its next root turn automatically activates newly published stateless bundles (`0` activates after any idle pause; `/reload` activates immediately when idle).

### Roles & `agents.<id>`

Define `@role` aliases with ordered failover candidates and pin specific agents to models or roles:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3
default_model = "@coding"

[roles]
coding = ["anthropic/claude-sonnet-4-6", "openai/gpt-5"]
deep = ["anthropic/claude-opus-4-6#high", "openai/gpt-5#high"]
fast = "openai/gpt-5-mini"

[agents.hya-main]
model = "@coding"
reasoning = "medium"

[agents.hya-plan]
model = "@deep"

[agents.hya-scout]
model = "@fast"
reasoning = "low"
```

### `mcp.<server>`

Connect stdio or HTTP/SSE MCP servers (see [Skills, Custom Commands & MCP](../guide/skills-commands-and-mcp.md)). Server names may use ASCII letters, digits, `-`, and `_`.

Stdio replies and Streamable HTTP POST response bodies (JSON or SSE) are capped at 16 MiB. Exceeding the limit fails the request. For Streamable HTTP with SSE, the limit counts all bytes read from the POST response body, including events before the matching reply. Classic SSE uses a separate event stream outside this limit.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `command` | `string[]` | — | Command and arguments for a local stdio MCP server. |
| `url` | `string` | — | Endpoint URL for a remote HTTP/SSE MCP server. |
| `transport` | `string` | Auto | Optional transport hint (e.g. `"sse"`). |
| `env` | `map<string, string>` | `{}` | Environment variables for stdio servers (supports `{env:VAR}` and `{file:path}`). |
| `enabled` | `bool` | `true` | Enable or disable this server. |
| `timeout_ms` | `u64` | `30000` | Per-request timeout in milliseconds (up to 64 concurrent requests per connection). |
| `description` | `string` | — | Summary shown in the Code Mode namespace index. |
| `exposure` | `"code" \| "direct" \| "hidden"` | `"code"` | `"code"` exposes tools through `code-mode__run` when Code Mode is active (or directly when Code Mode is `"normal"`). `"direct"` always advertises tools directly to the model. `"hidden"` suppresses registration. |
| `tool_exposure` | `map<pattern, exposure>` | `{}` | Per-tool or `*` glob override on top of `exposure` (exact names beat globs; longer globs beat shorter ones). |

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[mcp.memory]
command = ["npx", "-y", "@modelcontextprotocol/server-memory"]
env = { API_TOKEN = "{env:MEMORY_TOKEN}" }
timeout_ms = 30000

[mcp.github]
url = "https://api.githubcopilot.com/mcp/"
description = "GitHub repositories, issues, and pull requests"
exposure = "code"
tool_exposure = { search_code = "direct", "delete_*" = "hidden" }
```

### `tools.code` and `tools.code.judge`

Configure native TypeScript Code Mode (`code-mode__run`) and the optional Jev classifier (`models.classify`):

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `tools.code.mode` | `"normal" \| "with_tools" \| "only"` | `"normal"` | `"normal"` disables Code Mode; `"with_tools"` offers `code-mode__run` alongside standard tools; `"only"` offers `code-mode__run` as the sole tool. |
| `tools.code.judge.endpoint` | `string` | `"https://api.typesafe.ai/v1/systemone"` | Non-blank Jev request URL. |
| `tools.code.judge.model` | `string` | `"jev-1.14.0"` | Non-blank Jev model ID. |
| `tools.code.judge.api_key` | `string` | — | Literal key, `{env:VAR}`, or `{file:path}` (set **exactly one** of `api_key` or `api_key_file`). |
| `tools.code.judge.api_key_file` | `string` | — | Absolute path to a UTF-8 key file (`<= 64` KiB; mutually exclusive with `api_key`). |
| `tools.code.judge.timeout_ms` | `u64` (`1..=3000000`) | `20000` | Classifier timeout in milliseconds. |

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[tools.code]
mode = "with_tools"

[tools.code.judge]
api_key = "{env:JEV_API_KEY}"
timeout_ms = 20000
```

### `plugins.<id>`

Configure sidecar JSON-RPC 2.0 plugins (`kind` = `"rust"`, `"bun"`, `"claude"`, or `"other"`, `command` or `plugin_dir`, `enabled`, `timeout_ms`, `env`, and arbitrary `config` passed via `HYA_PLUGIN_CONFIG_JSON`; see [Plugins & Hooks](../developers/plugins-and-hooks.md)):

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[plugins.analyzer]
kind = "bun"
command = ["bun", "run", "/opt/plugins/analyzer.ts"]
enabled = true
timeout_ms = 15000

[plugins.analyzer.config]
strict = true
max_files = 500
```

### `context` & `provider_retry`

When a tool-using turn first reaches 16,384 reported output tokens, Hya can include a short progress check in the next request. It asks the agent to finish if the evidence covers the request. Otherwise it suggests checking the weakest assumption and considering a small case that exercises interacting requirements together. This applies with or without a time budget. The check adds no model call or token limit. Deadline wrap-up and reasoning replay warnings take priority.

Control context window occupancy accounting, automatic compaction thresholds (60% Goal checkpoint, 80% auto-compaction), and upstream provider retry budgets:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[context]
token_accounting = "auto"      # "auto" | "provider" | "estimate"
compact_max_context = 400000   # 0 disables the cap and uses raw model max_context

[provider_retry]
max_attempts = 4
backoff_base_ms = 500
backoff_max_ms = 10000
```

### `catalog_scopes`

Bound cached Directory/Project catalog overlays and in-memory folded session projections (see [Limits & Tuning](../advanced/tuning.md)):

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `projection_cache_budget_bytes` | `u64` (`>= 1`) | `1610612736` | Byte budget (1.5 GiB default) for cached session projections; evicts LRU idle sessions first. |
| `catalog_scopes.directory_max` | `usize` | `1024` | Maximum cached idle Directory overlays. |
| `catalog_scopes.project_max` | `usize` | `32` | Maximum cached idle Project overlays (evicting an idle Project stops its sidecars). |
| `catalog_scopes.max` | `usize` | — | Fallback capacity for any tier without an explicit limit. |
| `catalog_scopes.idle_ttl_secs` | `u64` | `1800` | Seconds before an idle overlay expires (`0` reclaims on next sweep). |

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3
projection_cache_budget_bytes = 2147483648

[catalog_scopes]
directory_max = 2048
project_max = 16
idle_ttl_secs = 600
```

### `admission`

Reserve independent concurrency pools for root sessions (depth `0`), direct child subagents (depth `1`), and grandchildren (depth `2`) so busy subagents can never starve root turns:

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `streams` | `[u32; 3]` (`>= 1`) | `[28, 50, 50]` | Concurrent upstream model streams at `[depth0, depth1, depth2]`. |
| `steps` | `[u32; 3]` (`>= 1`) | `[56, 100, 100]` | Concurrent turn steps at `[depth0, depth1, depth2]` (keep `>= streams`). |
| `tools` | `[u32; 3]` (`>= 1`) | `[28, 50, 50]` | Concurrent leaf tool executions at `[depth0, depth1, depth2]`. |
| `session_tools` | `u32` (`>= 1`) | `8` | Maximum concurrent leaf tools within a single session. |
| `queue_capacity` | `u32` (`>= 0`) | `1024` | Waiting queue slots per depth (`0` fails fast with `429 overloaded`). |
| `wait_timeout_ms` | `u32` (`>= 1`) | `30000` | Max queue wait time in milliseconds for a step or stream slot. |

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[admission]
streams = [64, 128, 64]
steps = [128, 256, 128]
tools = [64, 128, 64]
session_tools = 8
queue_capacity = 256
wait_timeout_ms = 15000
```

---

## Profiles and registered Projects

### Standalone profiles (`profiles/*.toml`)

Profiles live in `~/.config/hya/profiles/<name>.toml` (see [Profiles & Bundles](../advanced/profiles-and-bundles.md)). They accept every `config.toml` key **except** `schema_version` and `profile`, plus `description` and `extends` (up to 8 inheritance levels, cycle-checked). `default` is selected automatically and its file is optional. Create a profile with `hya profile create <name>`. Each profile keeps its session database, server, and TUI state in its own state directory (`<state>/profiles/<name>/`; `default` uses `<state>` itself); a Project's `profile` key selects only the config overlay, not the state directory.

```toml
#:schema https://hya.ed-aisys.com/schema/v3/profile.json
description = "Everyday default profile"
default_model = "anthropic/claude-sonnet-4-6"
reasoning = "medium"
```

Create task-specific profiles that inherit from `default`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/profile.json
description = "Read-only code review profile"
extends = "default"
permission_preset = "review"
reasoning = "high"

[agents.hya-main]
model = "anthropic/claude-opus-4-6"
```

```toml
#:schema https://hya.ed-aisys.com/schema/v3/profile.json
description = "Air-gapped profile with network tools disabled"
extends = "default"

[bundles.builtin]
profile = "full"
disable = ["hya/network"]

[bundles."hya/network"]
webfetch = { enabled = false }
```

### Project `.hya/config.toml` & `.hya/config.local.toml`

Loaded only from registered Project roots with saved `trust = "all"` (`trust = "none"` on any root blocks opening the Project):
- **Allowed keys:** `default_model`, `default_agent`, `reasoning`, `profile`, `roles`, `agents`, `mcp`, `tools`, `context`, `bundles`, and `plugins`.
- **Safety restrictions:**
  - Project files **cannot** set `permissions_file`, `permission_preset`, or any permission rules.
  - Neither file can select a user `profile` whose `permission_preset` switches to `bypass` or sets `bypass_ignores_deny = true`. A bypass preset set in your own base config still applies when a Project file selects a profile without a preset.
  - Under `bundles.builtin`, Project files may only add known first-party IDs to `enable` (cannot change `profile` or set `disable`).
  - Under `plugins.<id>`, Project files may only set `enabled` and `config` for plugins already declared by the user or a Project plugin manifest.

---

## Provider and model declarations (`models.toml`)

`~/.config/hya/models.toml` uses `schema_version = 1` (see [Models & Auth](../guide/models-and-auth.md)). Credentials saved via `/key` or `hya auth login` (`auth.json`) always take precedence over `api_key` in `models.toml`.

### Built-in provider presets

When `<id>` matches a preset below, `kind`, `base_url`, and environment variable lookup work out of the box without declaring a table unless you want custom overrides:

| Preset ID | Protocol `kind` | Default `base_url` | Auto-detected env vars |
| --- | --- | --- | --- |
| `anthropic` | `anthropic` | `https://api.anthropic.com/v1` | `ANTHROPIC_API_KEY` |
| `openai` | `openai` | `https://api.openai.com/v1` | `OPENAI_API_KEY` |
| `google` | `google` | `https://generativelanguage.googleapis.com/v1beta` | `GEMINI_API_KEY`, `GOOGLE_API_KEY` |
| `grok` | `openai` | `https://api.x.ai/v1` | `XAI_API_KEY` |
| `openrouter` | `openai` | `https://openrouter.ai/api/v1` | `OPENROUTER_API_KEY` |
| `ollama` | `openai` | `http://127.0.0.1:11434/v1` | *(local discovery)* |
| `lmstudio` | `openai` | `http://127.0.0.1:1234/v1` | *(local discovery)* |

### `[catalog]` & `[providers.<id>]` keys

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `catalog.models_dev` | `bool` | `true` | Sync model metadata from `models.dev`. |
| `catalog.litellm` | `bool` | `true` | Use the LiteLLM price catalog as a last fallback. Set to `false` to disable it. |
| `catalog.refresh_ttl_hours` | `u64` | `24` | Cache TTL in hours for the models.dev and LiteLLM catalogs. |
| `catalog.discover_local` | `bool` | `true` | Probe local Ollama and LM Studio endpoints automatically. |
| `providers.<id>.kind` | `string` | Preset default | Protocol codec (`anthropic`, `openai`, `google`, `grok`, etc.). Required for custom provider IDs. |
| `providers.<id>.base_url` | `string` | Preset default | Upstream API base URL. Required for custom provider IDs. |
| `providers.<id>.api_key` | `string` | — | Literal key, `{env:VAR}`, or `{file:path}` (`auth.json` takes priority). |
| `providers.<id>.enabled` | `bool` | `true` | Enable or disable this provider route. |
| `providers.<id>.headers` | `map<string, string>` | `{}` | Extra HTTP headers sent on requests to this provider. |
| `providers.<id>.include` / `exclude` | `string[]` | `[]` | Glob filters (`*`, `?`) applied to discovered model IDs. |
| `providers.<id>.prompt_cache` | `bool` | Kind default | Override route-level prompt caching. |
| `providers.<id>.retry` | `ProviderRetryFile` | Inherits `[provider_retry]` | Per-provider `max_attempts`, `backoff_base_ms`, `backoff_max_ms`. |
| `providers.<id>.compat` | `Compat` | — | Wire compatibility flags (`reasoning_field`, `max_tokens_field`, `require_reasoning_replay`, `supports_stream_options`, `supports_developer_role`, `headers`). |
| `providers.<id>.models` | `array` or `table` | — | Model IDs/objects array or `[providers.<id>.models."<model-id>"]` override tables (`name`, `kind`, `limit`, `reasoning`, `modalities`, `tools`, `prompt_cache`, `cost`, `compat`). |

### `models.toml` examples

Cloud presets and catalog settings:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

[catalog]
models_dev = true
litellm = true
refresh_ttl_hours = 24
discover_local = true

[providers.anthropic]
api_key = "{env:ANTHROPIC_API_KEY}"
models = [
  "claude-sonnet-4-6",
  { id = "claude-opus-4-6", reasoning = true, limit = { context = 200000, output = 32000 } },
]
```

Custom OpenAI-compatible gateway with glob filters and wire compatibility:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

[providers.corp]
kind = "openai"
base_url = "https://llm.corp.example.com/v1"
api_key = "{env:CORP_LLM_KEY}"
include = ["gpt-*", "qwen-*"]
exclude = ["*-preview"]
headers = { "X-Team" = "platform" }
compat = { reasoning_field = "reasoning_content", max_tokens_field = "max_completion_tokens" }
retry = { max_attempts = 5, backoff_base_ms = 400 }
```

Model prices are in USD per million tokens. Hya checks these sources in order:

1. The model's `cost = { ... }` in `models.toml`.
2. The provider's `/models` discovery response.
3. The synced [models.dev](https://models.dev/) registry.
4. The offline model registry bundled with Hya.
5. The [LiteLLM price catalog](https://models.litellm.ai/), if `catalog.litellm` is enabled.

A `cost = { ... }` on any model, including a built-in provider's model, overrides every fetched price: each rate it sets wins. LiteLLM only prices a model when none of the earlier sources has a price. Its lookup matches the provider ID (not the protocol `kind`) and tries the provider-qualified model ID before the bare model ID. It only uses base-tier rates; tiered, batch, flex, and priority rates are ignored.

The first source with a price supplies `input` and `output`. A cache rate that source omits (`cache_read`, `cache_write`) comes from the next source in the list that has it. LiteLLM fills a missing cache rate only for a `cost = { ... }` override. If no source has the cache rate, Hya prices those cache tokens at the `input` rate, so set `cache_read` and `cache_write` in an override when the provider bills them differently.

Detailed per-model token limits, reasoning variants, modalities, and USD/1M token costs:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

[providers.corp]
kind = "openai"
base_url = "https://llm.corp.example.com/v1"

[providers.corp.models."deepseek-r1"]
name = "DeepSeek R1 (Internal)"
limit = { context = 131072, output = 16384 }
reasoning = { default = "high", variants = ["low", "medium", "high"] }
modalities = { input = ["text"], output = ["text"] }
tools = true
prompt_cache = true
cost = { input = 0.55, output = 2.19, cache_read = 0.14 }
```

For protocols that support tool-result images, Hya forwards images from tools such as `read` on the next model request when `modalities.input` includes `image` or the model's image support is unknown. An explicit input list without `image`, such as `modalities.input = ["text"]`, disables this forwarding. A custom model can have unknown image support when `catalog.models_dev = false` and `modalities.input` is omitted.

An image from `read` is visible for one step. Later requests keep the result text and mark each omitted image. Only the first visible omission in each assistant message includes advice on comparing images. To compare small images, request them together in one step. Hya reads the file every time and retains the original results in the session.

Local Ollama model pin:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

[providers.ollama]
models = ["qwen3-coder:30b"]
```

---

## User-local permissions and Project trust

`~/.config/hya/permissions.toml` uses `schema_version = 1` (see [Projects, Permissions & Safety](../guide/projects-and-permissions.md)). Rules evaluate in strict **`deny` → `ask` → `allow`** order across global, active preset, and matching Project layers.

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `schema_version` | `u32` | **Required (`1`)** | Permissions file schema version. |
| `default_mode` | `string` | `"default"` | Initial permission mode (`default`, `accept_edits`, `plan`, `dont_ask`, `bypass`). Aliases: `manual`, `acceptEdits`, `auto_edits`, `dontAsk`, `yolo`, `danger`, `bypassPermissions`; any other value is rejected. |
| `bypass_ignores_deny` | `bool` | `false` | When `true`, `bypass` (`--yolo`) also skips explicit `deny` rules. |
| `allow`, `ask`, `deny` | `string[]` | `[]` | Rule patterns such as `"Bash(git status)"`, `"Bash(git push *)"`, `"Read(.env)"`, `"WebFetch"`, `"mcp__docs__*"`. |
| `additional_directories` | `string[]` | `[]` | Extra absolute directories granted workspace read/search access. |
| `remembered` | `RememberedRule[]` | `[]` | Daemon-managed `"Always allow"` entries (`{rule, action, pattern?}`). |
| `[presets.<name>]` | `table` | — | Named policy (`default_mode`, `bypass_ignores_deny`, `allow`, `ask`, `deny`, `additional_directories`) selected via `permission_preset`. |
| `[projects."<canonical-path>"]` | `table` | — | Per-root policy with preset fields plus `trust` (`"none" \| "limited" \| "all"`), `updated_at`, and `remembered`. A key that no longer resolves, or that resolves to a root another key names exactly, is kept as written, logs a warning, and applies to no Project. |

Global baseline rules:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/permissions.json
schema_version = 1
default_mode = "default"
allow = ["Bash(git status)", "Bash(git diff *)"]
ask = ["Bash(git push *)"]
deny = ["Read(.env)", "Read(*.pem)"]
additional_directories = ["/opt/shared-schemas"]
```

Named presets for code review and headless CI:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/permissions.json
schema_version = 1

[presets.review]
default_mode = "plan"
allow = ["Bash(cargo check *)", "Bash(git log *)"]
deny = ["Write", "Edit"]

[presets.ci]
default_mode = "dont_ask"
allow = ["Edit", "Write", "Bash(cargo test *)"]
deny = ["Read(.env)"]
```

Per-Project checkout trust and remembered rules:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/permissions.json
schema_version = 1

[projects."/home/alex/src/hya-app"]
trust = "all"
default_mode = "accept_edits"
allow = ["Bash(bun test *)", "mcp__docs__search"]
ask = ["WebFetch"]
remembered = [{ rule = "Bash(git status *)", action = "bash_simple" }]

[projects."/home/alex/Downloads/untrusted-repo"]
trust = "limited"
```

---

## TUI configuration (`tui.toml`)

`~/.config/hya/tui.toml` declares layout, theme, statusline, composer, and keybinding defaults (`version = 2`; see [Interactive Mode](../guide/interactive.md)). Run `/config init` in the TUI to create a starter file and `/config reload` after edits. Interactive runtime toggles (`/theme`, `/vim`, `/keybind`, pane splits) are saved separately in `~/.local/state/hya/tui-state.json` and override `tui.toml` field by field.

| Key / Table | Values / Fields | Description |
| --- | --- | --- |
| `version` | `2` | TUI config schema version. |
| `preset` | `"statusline"`, `"minimal"`, `"dock"`, `"workspace"`, or custom `[presets.<name>]` | Active layout preset. |
| `theme` | `"auto" \| "hya" \| "light" \| "contrast" \| "ember"` | Color theme. |
| `vim` | `bool` | Enable Vim modal editing in the composer. |
| `notifications` | `bool` | Desktop notifications when background turns finish or request approval. |
| `permission_mode` | `string` | Initial TUI permission mode override. |
| `[keys]` | `<Key> = { command = "/...", scope = "workspace" \| "conversation" }` | Declarative keyboard shortcuts (overridden if `tui-state.json` has saved `/keybind` customizations). |
| `[startup]` | `enabled`, `resources` (`"compact" \| "full"`), `sections` (`context`, `skills`, `commands`, `mcp`, `bundles`, `extensions`), `quiet` | Startup banner visibility and resource summary. |
| `[statusline]` | `enabled`, `placement` (`"below" \| "band"`), `segments` (`model`, `mode`, `ctx`, `connection`, `agent`, `cwd`, `git`, `tokens`, `jobs`, `session`) | Bottom status bar placement and ordered segments (`model`, `mode`, `ctx`, `connection` stay pinned on narrow terminals). `jobs` shows the number of running background jobs and is hidden when none runs. |
| `[composer]` | `style` (`"box" \| "band"`), `border_info` (`Segment[]`), `paste` (`collapse_lines`, `collapse_chars`, `wrap`, `image_resize`) | Prompt box framing and large-paste folding behavior. |
| `[todos]` | `enabled` (`bool`), `max_rows` (`1..=6`) | Inline open-todo preview above the composer. |
| `[subagents]` / `[sidebar]` | `enabled` (`bool`) | Toggle subagent bar or right session sidebar (`sidebar.enabled = true` activates tiled workspace mode). |
| `[commands]` | `skill_commands` (`bool`) | Include `/skill:<name>` entries in the `/` completion menu. |
| `[panes."<bundle>#<pane>"]` | `enabled` (`bool`) | Enable or disable dynamic panes contributed by TUI v2 bundles. |
| `[presets.<name>]` | `extends` + component/pane tables | Custom named layout presets (up to 8 `extends` levels). |

Full `tui.toml` layout configuration:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/tui.json
version = 2
preset = "statusline"
theme = "hya"
vim = true
notifications = true
permission_mode = "default"

[startup]
enabled = true
resources = "compact"
sections = ["context", "skills", "commands", "mcp", "bundles", "extensions"]
quiet = false

[statusline]
enabled = true
placement = "below"
segments = ["model", "mode", "cwd", "git", "ctx", "tokens", "jobs"]

[composer]
style = "box"
border_info = []

[composer.paste]
collapse_lines = 10
collapse_chars = 1000
wrap = true
image_resize = true

[todos]
enabled = true
max_rows = 4

[sidebar]
enabled = false

[commands]
skill_commands = true
```

Declarative shortcuts and bundle pane toggles:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/tui.json
version = 2

[keys]
F6 = { command = "/layout focus left", scope = "workspace" }
"Alt+G" = { command = "/diff", scope = "conversation" }

[panes."hya/multi-agent#subagents"]
enabled = true
```

Custom layout preset extending `dock`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/tui.json
version = 2
preset = "focus"

[presets.focus]
extends = "dock"
statusline = { placement = "band", segments = ["model", "connection", "ctx"] }

[presets.focus.startup]
quiet = true

[presets.focus.todos]
max_rows = 6
```

---

## Per-bundle configuration

Configure any bundle either in its own file at `~/.config/hya/bundles/<publisher>/<name>.toml` (or `<project>/.hya/bundles/<dir>/config.toml` for Project bundles) or inline under `[bundles."<publisher>/<name>"]` in `config.toml` / `profiles/*.toml`. Inline values merge on top of external files; `{env:VAR}` and `{file:path}` references resolve when read.

| Official Bundle | External File | Supported Settings |
| --- | --- | --- |
| `hya/network` | `bundles/hya/network.toml` | `webfetch = { enabled = true, allow_private_networks = false }`, `websearch = { enabled = true, provider = "exa" \| "parallel", endpoint?, key? }` |
| `hya/coding-extras` | `bundles/hya/coding-extras.toml` | `formatter = bool \| map<name, { command, extensions, environment?, disabled? }>`, `lsp = bool \| map<name, { command, extensions, disabled?, env?, initialization? }>` |
| `hya/workspace-files` | `bundles/hya/workspace-files.toml` | `references = map<name, path_or_git>` (mounted into prompts as `<available_references>` with automatic external-directory read access) |
| `hya/compaction` | `bundles/hya/compaction.toml` | `compaction = { keep_recent = 6 }` |
| `hya/multi-agent` | `bundles/hya/multi-agent.toml` | `subagents = { max_concurrency?, per_run_budget = 1024, per_team_turn_budget = 1024, per_team_message_budget = 1024 }`, `summary_max_tokens = 4096` |
| `hya/goal` | `bundles/hya/goal.toml` | `goal = { evaluator_model? = "provider/model" }` |
| `hya/loop` | `bundles/hya/loop.toml` | `loop = { evaluator_model? = "provider/model" }` (falls back to `goal.evaluator_model`) |

Example `~/.config/hya/bundles/hya/network.toml`:

```toml
[webfetch]
enabled = true
allow_private_networks = false

[websearch]
enabled = true
provider = "exa"
key = "{env:EXA_API_KEY}"
```

Example `~/.config/hya/bundles/hya/coding-extras.toml`:

```toml
[formatter.rustfmt]
command = ["rustfmt", "$FILE"]
extensions = [".rs"]

[lsp.rust-analyzer]
command = ["rust-analyzer"]
extensions = [".rs"]
```

---

## JSON Schemas & validation

Add a `#:schema` header line (Taplo / Even Better TOML) to get live autocompletion and validation in your editor:

| File | Schema URL |
| --- | --- |
| `config.toml` | `https://hya.ed-aisys.com/schema/v3/config.json` |
| `models.toml` | `https://hya.ed-aisys.com/schema/v3/models.json` |
| `permissions.toml` | `https://hya.ed-aisys.com/schema/v3/permissions.json` |
| `profiles/*.toml` | `https://hya.ed-aisys.com/schema/v3/profile.json` |
| `tui.toml` | `https://hya.ed-aisys.com/schema/v3/tui.json` |

```sh
hya config validate --dir "$PWD"
hya config show --effective
hya config schema config --output config.schema.json
```
