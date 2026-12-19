# Creating & Publishing Bundles (.hyabundle)

A **Bundle** (`.hyabundle`, `schema_version: 2`) is Hya's package format for sharing extensions. A single deterministic archive—or an unpacked folder in `.hya/bundles/` during development—can ship custom agents, skills, slash commands, `*.hya.md` workflows, MCP configs, Bun/JSON-RPC sidecar plugins, `@hya/tui-sdk` v2 UI panels, CLI subcommands, and Native ABI v3 libraries.

## Quickstart: Your First Bundle

For a single custom agent using built-in tools, one file named `bundle.hya.md` is a complete bundle (see [`docs/examples/bundle.hya.md`](../examples/bundle.hya.md)):

```markdown
---
kind: Bundle
schema_version: 2
identity:
  id: acme/sql-helper
  version: 1.0.0
  publisher: acme
agents:
  - id: sql-helper
    description: Reviews SQL queries and schema migrations safely.
    role: main
    resource_view:
      allow:
        - harness:tool/read
        - harness:tool/grep
---
You are a PostgreSQL specialist. Inspect queries and migration files carefully, flag lock hazards or missing indexes, and explain fixes clearly.
```

Validate, pack, and install it with the `hya` CLI alone:

```sh
hya bundle verify --strict ./sql-helper
hya bundle pack ./sql-helper ./acme-sql-helper-1.0.0.hyabundle
hya bundle install -y ./acme-sql-helper-1.0.0.hyabundle
hya bundle list
```

When you want to ship multiple skills, commands, workflows, tools, or code in one package, use a `bundle.yaml` directory instead (a bundle directory contains **either** `bundle.yaml` **or** `bundle.hya.md`, never both):

```yaml
kind: Bundle
schema_version: 2
identity:
  id: acme/review-pack
  version: 1.0.0
  publisher: acme
check:
  command: [bun, test, --pass-with-no-tests]
  timeout_secs: 120
resources:
  skills:
    - { id: review-checklist, path: skills/review-checklist/SKILL.md }
  commands:
    - { id: review-pr, path: commands/review-pr.md }
agents:
  - id: acme-reviewer
    description: Security and correctness code reviewer
    role: subagent
    prompt: prompts/reviewer.md
    model_policy: { category: deep, reasoning: high }
    resource_view:
      allow: [harness:tool/read, harness:tool/grep, harness:tool/skill, review-checklist]
assets:
  - { id: review-flow, path: workflows/review-flow.hya.md }
```

## Runtime Kinds & Directory Layout

Every bundle chooses one `runtime.kind` (and any bundle can add a `tui:` block for `@hya/tui-sdk` v2 UI surfaces):

| `runtime.kind` | Execution model | Best for | Target |
| --- | --- | --- | --- |
| `static` *(default)* | Declarative files only (zero extra processes) | Agents, skills, commands, workflows, channel templates, MCP configs, standalone TUI bundles | `"any"` |
| `js` (`managed` \| `process` \| `claude`) | Isolated Bun or JSON-RPC 2.0 child process ([guide](plugins-and-hooks.md)) | Custom tools, hooks, HTTP `apis:`, custom `permission_modes:`, portable multi-language model providers (`mode: process`, `capabilities: [providers]`), imported Claude Code plugins | `"any"` |
| `native` (`abi_version: 3`) | Compiled `.so` / `.dylib` over C ABI v3 ([guide](native-abi.md)) | High-throughput tools, reducers, conduits, rewriters, services, drivers, model providers | Rust target triple |

Include only the subdirectories your bundle uses:

```text
my-bundle/
├── bundle.yaml                 # Manifest (schema_version: 2; unknown fields rejected)
├── tools/<id>.json             # Tool descriptors (schema, permission, effects, entrypoint)
├── hooks/hooks.json            # Hook descriptors
├── mcp/<server-id>.json        # Local stdio or remote HTTP/SSE MCP server descriptors
├── agents/<agent-id>.md        # Standalone Markdown agents (or prompts/*.md)
├── skills/<skill-id>/SKILL.md  # On-demand skills (<= 256 KiB each)
├── commands/<cmd-id>.md        # Slash command templates
├── workflows/<id>.hya.md       # Workflows (listed under `assets:` with id = workflow name)
├── tui/main.ts                 # TUI extension entrypoint (@hya/tui-sdk v2, listed in `assets:`)
├── src/index.ts                # JS runtime entrypoint (self-contained single file for `managed`)
└── native/                     # Rust cdylib crate (`hya-bundle-sdk`, `abi_version: 3`)
```

`hya bundle pack` includes **only** the manifest and declared resource/asset closure (plus `.hya-prepared.json`), ignoring `*.test.ts`, `README.md`, or `native/src/*.rs`.

## `bundle.yaml` Manifest & Descriptors

`bundle.yaml` enforces `schema_version: 2` and rejects unknown keys (`deny_unknown_fields`) so typos fail immediately at verify time.

| Key | Purpose |
| --- | --- |
| `kind` / `schema_version` | Required: `kind: Bundle` and `schema_version: 2`. |
| `identity` | Required `{ id: "<publisher>/<name>", version: "<semver>", publisher: "<name>" }`. |
| `namespace` | Optional tool/schema prefix (defaults to `<name>`; cannot be `mcp`, `harness`, `builtin`, or `plugin`). |
| `requires` / `overrides` | Prerequisite `<publisher>/<name>` bundle IDs, or the bundle ID whose tools/commands this bundle replaces (e.g. `overrides: hya/bare`; `todo` and `rewrite` are reserved). |
| `default_agent` | Optional ID of a non-private `role: main` agent in this bundle to make the default primary agent. |
| `profile` | Optional `{ name, description?, default_agent?, config? }` for a dedicated [configuration profile](../advanced/profiles-and-bundles.md#set-up-a-profile-from-a-bundle). The name uses ASCII letters, digits, dots, underscores or hyphens. It must be nonempty, cannot start with a dot, cannot contain `..`, and cannot be `default`. The optional default agent is a non-private main agent of this bundle. `config` is a map of TOML-compatible values written under the bundle ID. |
| `services` | Optional `{ run_in: all \| server }` for a native runtime with the `services` capability. `all` is the default. `server` skips service startup and eager loading for services in short-lived CLI hosts. |
| `tool_plane` | `internal_public` *(default)* or `full` (`full` requires verified `official` Sigstore provenance). |
| `runtime` | `{ kind: static \| js \| native, ... }`. For `js`: `mode` (`managed` \| `process` \| `claude`), `entry` or `command`, `timeout_ms`, optional `capabilities: [providers]` (requires `mode: process`). For `native`: `abi_version: 3`, `encoding` (`protobuf` \| `protojson`), `library`, `crate_dir`, `capabilities`, `required_interfaces`, `optional_interfaces`. |
| `check` | Optional `{ command: [...], timeout_secs?: 1..600 }` self-check. Source-directory `verify` runs the check in the source directory. Archive `verify` and `install` run it in an isolated `0o700` temporary directory. A `bun` command uses a non-empty `$BUN` override first, then `<prefix>/lib/hya/bin/bun` if present, and otherwise launches bare `bun`. Relative `$BUN` paths with a directory component resolve against the invoking working directory. The OS looks up bare names on `PATH` when launching the self-check. |
| `resources` | `{ tools, hooks, mcp, skills, commands }` entries (`{ id, path, aliases?, overrides? }`). |
| `agents` | List of `{ path: "agents/<id>.md" }` files or inline agent definitions (`id`, `role`, `prompt`, `model_policy`, `resource_view`, `can_spawn`, `handoff`, `hook_refs`). |
| `assets` | Runtime data files (`[{ id, path }]`): JSON schemas, TUI sources, `workflows/<id>.hya.md`, and `channels/<id>.yaml`. |
| `apis` / `schemas` | Custom `hya.v2` HTTP/gRPC routes (`scope: global \| session`, `method`, `path`, optional JSON schemas) and custom URI schemes (`scheme`, `tool`, `writable?`). |
| `permission_modes` | Custom `/permissions` modes (`[{ id, title, description? }]`) backed by `hook/permission.approve`. |
| `cli` | Custom `hya` CLI subcommands (`name`, optional `parent: [...]`, `driver:` or `api:`, `database: false \| true \| read`, `args`). Displayed in `--help` with `[from: <publisher/name>]`. |
| `tui` | `{ api_version: 2, entry: "tui/main.ts", sdk: "2.1.0", permissions: [...] }` ([guide](tui-extensions.md)). |

### Agent tool views

An agent's `resource_view` decides which tools, skills and MCP servers it is offered.

- With no `allow` list the agent gets everything in its tool plane, including the tools of every bundle installed later. `deny` then removes entries.
- With an `allow` list the agent gets only what the list names. Skills and MCP servers are left out unless listed. `harness:skill/*` selects every skill when the agent keeps `harness:tool/skill`; without that tool, or when its `deny` removes it, the wildcard selects only the skills of the agent's own bundle.
- `harness:tool/<name>` names the tool that answers to `<name>` in the agent's plane, also a plugin tool that takes over a builtin's name or has it as an alias.
- An `allow` entry `harness:tool/<name>` for a tool that is not installed selects nothing, so an agent can list tools from optional bundles. A `deny` entry is skipped only when a known bundle declares the tool; a name that no known bundle declares is an error, because a mistyped `deny` would remove nothing.
- Each name in a view means one tool. A view whose aliases, tools or MCP servers give one name to two of them does not compile, also when the name is one a bundle's MCP server expands to (`<server>__<tool>`).
- A view left without the file `read`, by its own lists or by the refusals below, gets a `read` that serves only the registered URI schemes (such as `channel://`), when any are registered.
- The harness adds its coordination tools on its own: `report` for subagents, `wait`, `send` and `list_channel`, plus `task` and `archive` for an agent with `can_spawn`. Do not list them.

A spawned session is also limited by the sessions above it, through every generation. Each session above counts as its own agent, because every turn of a session, fenced or not, runs as that agent. A child is refused:

- every tool the session that spawned it was refused;
- every tool the spawning agent's `deny` names, and every tool the child knows by a name of a denied tool, such as a plugin tool that replaces a denied builtin. An MCP server is refused as a whole and only by its id, whatever names the child gives its tools;
- every other tool the spawning agent's view leaves out, unless the spawning agent names the child's agent in `can_spawn`. Naming an agent there hands it the view its own `resource_view` grants. `can_spawn: ["*"]` names no agent.

`hya-plan` names only `hya-scout`, so a `hya-task` started from it cannot write, and neither can anything that `hya-task` starts. An orchestrator that names its workers gives each one the tools its own `allow` list grants. Two things are outside the last rule: the coordination tools above, and tools the spawning agent could never have been offered, such as a tool private to the child's own bundle. Name in `can_spawn` only agents you trust with their full view.

### Standardized Descriptor Examples

Both JS and Native bundles declare tools, hooks, and MCP servers with the same static JSON/YAML descriptors so Hya can validate schemas and permissions before starting any code:

**`tools/webfetch.json`:**

```json
{
  "schema_version": 1,
  "name": "webfetch",
  "description": "Fetch a web page and extract readable text.",
  "permission": "tool",
  "effects": { "effect_class": "network_external" },
  "parameters": {
    "type": "object",
    "properties": { "url": { "type": "string" } },
    "required": ["url"]
  },
  "entrypoint": { "js": "src/index.ts#webfetch", "native": "webfetch" }
}
```

Hya sends `parameters` to the model provider exactly as written, so give every `"type": "array"` an `items` schema, including nested arrays. Gemini rejects the whole request when any array omits `items`. `hya bundle verify` warns about each array without `items`, and `hya bundle verify --strict` fails on the first one.

**`hooks/hooks.json`:**

```json
{
  "schema_version": 1,
  "hooks": [
    {
      "event": "tool.execute.before",
      "matcher": "^bash$",
      "handler": { "kind": "js", "target": "src/index.ts#guardBash" },
      "failure_mode": "fail_closed",
      "timeout_ms": 5000
    }
  ]
}
```

**`mcp/local-search.json`** (expands `${BUNDLE_ROOT}`, `${BUNDLE_CONFIG_FILE}`, `${BUNDLE_CONFIG_DIR}`, and `${env:VAR}`):

```json
{
  "transport": "stdio",
  "command": ["bun", "run", "${BUNDLE_ROOT}/mcp/server.ts"],
  "env": { "CONFIG_PATH": "${BUNDLE_CONFIG_FILE}" },
  "timeout_ms": 60000,
  "enabled": true
}
```

Native tools register under their bare `name`; JS bundle tools qualify as `<namespace>__<name>`, and MCP tools qualify as `mcp__<server>__<name>`.

### User-Owned Bundle Configuration

Never put API keys or secrets inside a bundle (`hya bundle verify --strict` scans for secrets and rejects them). Users configure installed bundles in TOML outside the archive:

- **User scope:** `~/.config/hya/bundles/<namespace>/<name>.toml`
- **Project scope:** `<project-root>/.hya/bundles/<dir>/config.toml`

```toml
# ~/.config/hya/bundles/acme/weather.toml
units = "metric"
cache_ttl_secs = 900
```

Hya passes the resolved path via `HYA_BUNDLE_CONFIG_FILE` / `HYA_BUNDLE_CONFIG_DIR` to sidecar and MCP processes, and exposes it to Native ABI v3 bundles via `CatalogReader.BundleConfig`.

## Local Development, Verification & Precedence

### Verifying & Packing

```sh
# Validate manifest, descriptors, secret scan, check.command, and JS JSON-RPC handshake
hya bundle verify --strict --protocol-smoke ./my-bundle

# Run ABI v3 conformance checks directly against a compiled native cdylib
hya bundle verify --conformance ./my-bundle/native/libacme_weather.so

# Pack a deterministic 7z .hyabundle (<= 128 MiB compressed, <= 256 MiB uncompressed)
hya bundle pack ./my-bundle ./acme-my-bundle-1.0.0.hyabundle
hya bundle verify --strict ./acme-my-bundle-1.0.0.hyabundle
```

A version names one content. Reinstalling a repacked archive with the same version and different content fails with `BUNDLE_CONTENT_CONFLICT`. In user scope, bump the version or run `hya bundle remove <publisher/name>` before installing again; `--overwrite` does not replace a user-scope version's content. In `--scope project`, `--overwrite` replaces it.

Name portable archives `<publisher>-<name>-<version>.hyabundle` and native archives `<publisher>-<name>-<version>-<target-triple>.hyabundle`. Pre-bundle multi-file TypeScript modules into a single file before packing `mode: managed` JS bundles.

### Importing Claude Code Plugins

Convert and install a Claude Code plugin folder or marketplace entry into a `.hyabundle` (`runtime.kind: js`, `mode: claude`):

```sh
hya bundle install --claude ./my-claude-plugin
hya bundle install --scope project --claude './marketplace#code-review'
```

Hya imports `agents/*.md`, `skills/*/SKILL.md`, `commands/*.md`, `.mcp.json`, and command hooks (`PreToolUse` → `tool.execute.before`, `PostToolUse` → `tool.execute.after`, `PreCompact` → `compaction.before`, `SessionStart` → `session.start`, `SessionEnd` → `session.end`, `SubagentStart` → `hya/multi-agent:spawn`, plus custom `hook_aliases` in `hooks/hooks.json`).

A marketplace entry with a `git` source is cloned over `https` or `ssh` only (including `git@host:path`); `file://`, local paths, `ext::`, and other git transports are refused whatever your git config allows.

### Loading Precedence & Hot Refresh

Hya resolves bundles in order from highest to lowest priority:

1. **Project `.hya/bundles/<dir>/`** — Loaded only when the repository's checkout trust is `all` in `permissions.toml` (see [Projects, Permissions & Trust](../guide/projects-and-permissions.md)). Always confined to `tool_plane: internal_public`, and shadows user-installed bundles with the same ID or namespace.
2. **User registry (`~/.local/share/hya/bundles/`)** — Installed from registries or local `.hyabundle` archives (`hya bundle enable` / `disable` / `upgrade` / `remove`).

Installing, upgrading, or removing a `.hyabundle` publishes a new immutable runtime generation into the running daemon automatically (and editing project bundles or TOML configs on disk can be picked up immediately via `hya bundle refresh`, `hya server reload`, or `/reload` in the TUI). Active sessions and subagents they spawn stay pinned to their old generation — including native ABI v3 `cdylib` instances, `ProjectionReducer`s, tools, commands, skills, and TUI extensions — while newly created sessions, interrupted-and-restarted sessions, and explicitly `/reload`ed sessions pick up the new generation cleanly. Use `hya --bundles <spec>` for per-run selection or `hya --bare` to disable all bundles (see [Bundle Profiles & Code Mode](../advanced/profiles-and-bundles.md)).

For native plugin-to-plugin calls, use [hya-bus](hya-bus.md). The directory follows the same session reload boundary. A policy refresh can withdraw an authorized route without waiting for a new session.

## Publishing to a Static Registry v2 Catalog

Any static HTTPS host (GitHub Pages, S3/R2, Cloudflare Pages, or an internal server) can serve a **Registry v2** catalog using plain JSON files and relative URLs:

```text
https://packages.example.org/hya/
├── .well-known/hya-registry-v2.json     # Discovery document (protocol_version: 2)
├── v2/
│   ├── index.json                       # Searchable catalog index (ETag-cacheable)
│   ├── bundles/acme/weather.json        # Release & artifact manifest per bundle
│   ├── profiles/starter.json            # Optional named bundle collection
│   └── advisories.json                  # Optional yanked-artifact feed
└── artifacts/acme/weather/1.0.0/
    └── acme-weather-1.0.0-x86_64-unknown-linux-gnu.hyabundle
```

### Registry v2 JSON Files

**1. Discovery (`/.well-known/hya-registry-v2.json`):**

```json
{
  "protocol_version": 2,
  "name": "acme",
  "display_name": "Acme Hya Bundles",
  "index_url": "v2/index.json",
  "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
  "profile_url_template": "v2/profiles/{name}.json",
  "advisories_url": "v2/advisories.json"
}
```

**2. Catalog Index (`/v2/index.json`):**

```json
{
  "schema_version": 2,
  "generated_at": "2026-12-01T12:00:00Z",
  "profiles": ["starter"],
  "bundles": [
    {
      "id": "acme/weather",
      "publisher": "acme",
      "name": "weather",
      "summary": "Forecast lookup tool and agent.",
      "runtime_kind": "native",
      "has_tui": false,
      "trust_tier": "local",
      "capabilities": ["tools"],
      "latest_version": "1.0.0",
      "tags": ["weather", "tools"],
      "supported_targets": ["x86_64-unknown-linux-gnu", "aarch64-apple-darwin"],
      "supports_source_build": true
    }
  ]
}
```

**3. Bundle Manifest (`/v2/bundles/acme/weather.json`):**

Use `"target": "any"` for portable `static` and `js` bundles. For `native` ABI v3 bundles, publish one artifact per Rust target triple with `"abi_major": 3` and the manifest's `encoding`, `required_interfaces`, and `optional_interfaces` (check host interface IDs via `hya abi info --json`), plus an optional pinned `source` recipe for `--from-source` builds. Every prerequisite in `bundle.yaml`'s `requires` must also be listed in the release's `requires` array:

```json
{
  "schema_version": 2,
  "id": "acme/weather",
  "publisher": "acme",
  "trust_tier": "local",
  "homepage": "https://github.com/acme/hya-weather",
  "versions": [
    {
      "version": "1.0.0",
      "published_at": "2026-12-01T12:00:00Z",
      "hya_version_req": ">=0.58.0",
      "requires": [],
      "runtime_kind": "native",
      "artifacts": [
        {
          "target": "x86_64-unknown-linux-gnu",
          "abi_major": 3,
          "encoding": "protobuf",
          "required_interfaces": [{ "interface_id": 1, "min_revision": 1 }],
          "filename": "acme-weather-1.0.0-x86_64-unknown-linux-gnu.hyabundle",
          "download_url": "artifacts/acme/weather/1.0.0/acme-weather-1.0.0-x86_64-unknown-linux-gnu.hyabundle",
          "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
          "size_bytes": 524288
        }
      ],
      "source": {
        "git_url": "https://github.com/acme/hya-weather.git",
        "commit": "0123456789abcdef0123456789abcdef01234567",
        "crate_dir": "native",
        "abi_version": 3,
        "encoding": "protobuf",
        "required_interfaces": [{ "interface_id": 1, "min_revision": 1 }]
      }
    }
  ]
}
```

**4. Optional Profile (`/v2/profiles/starter.json`):**

```json
{
  "schema_version": 2,
  "name": "starter",
  "version": "1.0.0",
  "description": "Acme starter bundle set",
  "bundles": ["acme/weather@1.0.0"]
}
```

### Sigstore Provenance, Advisories & Testing Your Registry

Installed trust is decided by cryptographic verification—never by the `trust_tier` label in JSON:

- **`official`:** Verified offline against Hya's pinned Sigstore root, Rekor transparency log, and GitHub Actions OIDC X.509 certificate policy (`sigstore_bundle_url` + signed advisories), as published by [chrono-foundry/hya-bundles](https://github.com/chrono-foundry/hya-bundles) and [chrono-foundry/hya-registry](https://github.com/chrono-foundry/hya-registry), or by [chrono-foundry/hya](https://github.com/chrono-foundry/hya) on a GitHub-hosted runner. From chrono-foundry/hya, packages must be signed by `release-bundle.yml` at a `bundle-v*` tag. Each advisory feed accepts one signer: a Registry v2 root's feed must be signed by `release-advisories.yml` in chrono-foundry/hya-registry, with its proof at `/v2/advisories.json.sigstore.json`; a [single-file catalog](../advanced/profiles-and-bundles.md#single-file-catalogs-registryjson)'s feed must be signed by `bundle-advisories.yml` in chrono-foundry/hya at an `advisories-v*` tag, with `advisories.json.sigstore.json` beside `registry.json`. A `hya bundle mirror` export of a catalog keeps the catalog's feed and declares `"catalog_advisories": true` in its discovery; Hya accepts that declaration only from a `file://` or loopback root that is not the `official` registry. The advisory rollback state of each registry name records which signer set it, so a registry first used with one feed signer refuses a feed of the other. Eligible for `tool_plane: full` and required by `--require-official`.
- **`local`:** Community registries, local `.hyabundle` files, `--from-source` builds, and `--scope project` bundles. Runs in `tool_plane: internal_public`. Community HTTPS registries may serve an unsigned `v2/advisories.json` (`{ "schema_version": 1, "generated_at": "...", "advisories": [{ "bundle_id", "version", "sha256", "severity", "reason" }] }`) or omit `advisories_url`. HTTPS registries can never downgrade resolved URLs to plain HTTP.

Test your static directory locally via `file://` before uploading, then register it (or export air-gapped mirrors—see [Offline Mirrors & Source Builds](../advanced/offline-and-source.md)):

```sh
# Smoke-test your generated static folder locally
hya bundle search --remote --registry "file://$PWD/registry-out" ""
hya bundle install --registry "file://$PWD/registry-out" acme/weather@1.0.0 -y

# Register your live HTTPS registry
hya bundle registry add acme https://packages.example.org/hya
hya bundle install --registry acme --profile starter -y
```
