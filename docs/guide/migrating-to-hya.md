# Migrating from Claude Code, Codex & Pi

If you already have providers, MCP servers, custom commands, skills, or instruction files configured for **Claude Code**, **Codex**, or **Pi**, `hya migrate` discovers them automatically and imports them into Hya's native configuration without modifying any source files.

## Quick start

Preview what Hya finds before writing anything:

```sh
# Auto-discover Claude Code, Codex, and Pi (read-only preview)
hya migrate --dry-run

# Apply the migration (preserves existing Hya settings on conflicts)
hya migrate

# Validate the resulting Hya configuration
hya config validate
```

On a fresh interactive startup (`hya` in a terminal), when Hya creates a starter `config.toml` and detects existing Claude Code, Codex, or Pi files, it prints a one-line tip suggesting `hya migrate --dry-run`. Hya never migrates or modifies external configs automatically.

## Command reference

```sh
hya migrate [--from <pi|codex|claude>...] [--dry-run] [--force] [--dir <DIR>] [--scope <all|user|project>] [--json]
```

| Flag | Default | Description |
| --- | --- | --- |
| `--from <SOURCE>` | All installed sources | Limit migration to one or more sources (`claude`, `codex`, `pi`; repeatable or comma-separated). Source order sets priority when multiple sources define the same scalar key. |
| `--dry-run` | `false` | Compute and display the full migration plan (additions, skipped conflicts, unsupported items, native interoperability notes, and credential notes) without writing any files. |
| `--force` | `false` | Overwrite conflicting Hya entries instead of skipping them. By default, existing Hya settings and files are preserved (the starter `default_model = "hya/offline"` placeholder is updated without requiring `--force`). |
| `--dir <DIR>` | Current directory | Project directory to scan when `--scope` includes project-level configuration. |
| `--scope <SCOPE>` | `all` | Choose `all` (user + project), `user` (only `~/.config/hya` and `~/.local/share/hya`), or `project` (only `<dir>/.hya` and `<dir>/AGENTS.md`). |
| `--json` | `false` | Emit a machine-readable JSON report. Raw secrets and API keys are always redacted. |

Without `--force`, Hya stages a new skill directory before publishing it on
Linux and macOS. If another process creates the destination during staging,
Hya skips the skill. On filesystems without exclusive rename support, Hya
creates the directory exclusively before copying its files.

## What gets migrated

All source directories are strictly **read-only**—`hya migrate` never edits or deletes files under `~/.claude`, `~/.codex`, `~/.pi`, or your project's `.claude`/`.codex`/`.pi`/`.mcp.json` paths. Existing comments and unrelated settings in Hya's `config.toml` and `models.toml` are preserved.

### Claude Code

| Source | Target in Hya | Notes |
| --- | --- | --- |
| `~/.claude.json` (`mcpServers`), `<project>/.mcp.json` | `[mcp.<name>]` in `config.toml` / `<project>/.hya/config.toml` | Maps stdio (`command`/`args`/`env`, converting `${VAR}` to `{env:VAR}`) and remote HTTP/SSE (`url`, `transport`). Static remote `headers` are reported as unsupported. |
| `~/.claude/settings.json` + `settings.local.json` (`model`, `effortLevel`) | `default_model`, `reasoning` in `config.toml` | Bare Claude model IDs (e.g. `claude-sonnet-4-6`, `sonnet`, `opus`, `haiku`) normalize to `anthropic/<model>`. `settings.local.json` takes precedence over `settings.json`. |
| `env.ANTHROPIC_API_KEY` / `env.ANTHROPIC_BASE_URL` | `[providers.anthropic]` in `models.toml` + `auth.json` (`0600`) | Literal API keys are saved to `auth.json` (never written to `models.toml` or printed); `${VAR}` / `{env:VAR}` references are preserved in `models.toml`. |
| `~/.claude/CLAUDE.md`, `<project>/CLAUDE.md` | `~/.config/hya/AGENTS.md`, `<project>/AGENTS.md` | Created cleanly when missing; existing `AGENTS.md` is preserved unless `--force` is passed. |
| `~/.claude/commands/*.md`, `<project>/.claude/commands/*.md` | `~/.config/hya/commands/`, `<project>/.hya/commands/` | Preserves nested command subdirectories. |
| `~/.claude/skills/` | *(already auto-discovered)* | Hya reads `~/.claude/skills` natively—no copy needed. |
| `<project>/.claude/skills/` | `<project>/.hya/skills/` | Copied into the project's Hya skills directory. |
| `hooks`, `permissions`, `enabledPlugins`, OAuth | Reported as unsupported | Emits actionable hints (`hya permissions add`, `hya bundle install --claude`, `hya auth login`). |

### Codex

| Source | Target in Hya | Notes |
| --- | --- | --- |
| `~/.codex/config.toml`, `<project>/.codex/config.toml` (`model`, `model_provider`, `model_reasoning_effort`) | `default_model`, `reasoning` in `config.toml` / `<project>/.hya/config.toml` | Combines `<model_provider>/<model>` (defaulting to `openai/<model>`). |
| `[model_providers.<id>]` (`base_url`, `env_key`, `http_headers`, `env_http_headers`, `wire_api`) | `[providers.<id>]` in `models.toml` | Maps `wire_api = "responses"` → `kind = "openai-response"` and `"chat"` → `kind = "openai"`, preserving `{env:<env_key>}` and `{env:VAR}` header references. |
| `[mcp_servers.<name>]` | `[mcp.<name>]` in `config.toml` / `<project>/.hya/config.toml` | Maps stdio (`command`, `args`, `env`, `env_vars`, timeouts) and remote `url`. |
| `~/.codex/auth.json` (`OPENAI_API_KEY`) | `auth.json` (`0600`) | Imports API keys into Hya's credential store. Raw OAuth session tokens (`tokens.access_token`) are **never** copied; Hya prints a hint to run `hya auth login openai --oauth chatgpt-plan`. |
| `~/.codex/skills/`, `<project>/AGENTS.md` | *(already natively supported)* | Hya discovers `~/.codex/skills` and `AGENTS.md` directly—no copy needed. |
| `~/.codex/AGENTS.md` | `~/.config/hya/AGENTS.md` | Imported with conflict preservation. |

### Pi

| Source | Target in Hya | Notes |
| --- | --- | --- |
| `~/.pi/agent/settings.json`, `<project>/.pi/settings.json` (`defaultProvider`, `defaultModel`, `defaultThinkingLevel`) | `default_model`, `reasoning` in `config.toml` / `<project>/.hya/config.toml` | Maps Pi thinking levels (`off` → `none`, `minimal`, `low`, `medium`, `high`, `xhigh`). |
| `~/.pi/agent/models.json` (`providers.<id>`) | `[providers.<id>]` in `models.toml` | Maps Pi API kinds (`anthropic-messages` → `anthropic`, `openai-completions` → `openai`, `openai-responses` → `openai-response`, `google-generative-ai` → `google`), headers, and model context/output limits. Env var names become `{env:VAR}`; literal keys move to `auth.json` (`0600`). |
| `~/.pi/agent/auth.json` | `auth.json` (`0600`) | Imports `api_key` entries; skips `oauth` entries with a `hya auth login` hint. |
| `~/.pi/agent/SYSTEM.md` (or `AGENTS.md`), `<project>/.pi/SYSTEM.md` | `~/.config/hya/AGENTS.md`, `<project>/AGENTS.md` | Created cleanly with conflict preservation. |
| `~/.pi/agent/skills/*`, `<project>/.pi/skills/*` | `~/.config/hya/skills/`, `<project>/.hya/skills/` | Copied into Hya's skills directories. |
| `~/.pi/agent/prompts/*.md`, `<project>/.pi/prompts/*.md` | `~/.config/hya/commands/`, `<project>/.hya/commands/` | Imported as slash command templates. |

## Credential security

- Literal API keys are written exclusively to `~/.local/share/hya/auth.json` (mode `0600`), never into `models.toml`.
- Environment variable references (`{env:VAR}`) are preserved in `models.toml` and `config.toml`.
- Raw OAuth session tokens from Claude Code, Codex, and Pi are intentionally never copied; re-authenticate directly in Hya with `hya auth login`.
- For an MCP command, the JSON report shows only the executable (`program`) and the number of arguments (`arg_count`). Migration preserves the full command in the target configuration.
- Secret values are never printed to `stdout`, `stderr`, `--dry-run`, or `--json`.

For further configuration details, see [Models, Providers & Auth](models-and-auth.md), [Skills, Commands & MCP](skills-commands-and-mcp.md), and the [Configuration Reference](../reference/configuration.md).
