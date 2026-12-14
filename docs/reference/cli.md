# CLI Reference

`hya` is a single command-line binary. Running bare `hya` in an interactive terminal launches the terminal UI and browser WebUI (`http://127.0.0.1:3250`); passing a subcommand runs headless prompts, controls the background daemon or remote relay, or manages configuration, credentials, sessions, and bundles.

---

## Quick command summary

| Area | Commands |
| --- | --- |
| **Interactive UI** | `hya`, `hya -c` (`--continue`), `hya -r [<ID>]` (`--resume`), `hya --web-port <PORT>`, `hya attach [<URL>\|<LINK>\|-]` |
| **Editor integration** | `hya acp [--temp] [--login <PROVIDER> [--api-key-stdin]]` |
| **Headless & autopilot** | `hya exec <PROMPT\|->`, `hya -p <PROMPT>` (`--print`), `hya goal <GOAL>`, `hya loop --target <TARGET>`, `hya workflow ...` |
| **Background daemon** | `hya server run\|start\|status\|list\|stop\|restart\|reload\|upgrade\|logs` |
| **Remote relay** | `hya relay proxy\|bridge\|doctor\|connect\|disconnect\|status\|link\|rotate` |
| **Config & profiles** | `hya config schema\|validate\|show\|paths`, `hya profile list\|show\|create`, `hya migrate` |
| **Trust & permissions** | `hya trust set\|show\|list`, `hya permissions show\|list\|add\|revoke` |
| **Auth, providers & models** | `hya auth login\|logout\|use\|list`, `hya provider add\|list\|remove`, `hya model list\|default` |
| **Sessions & agents** | `hya session list\|archive\|unarchive\|events`, `hya agent list` |
| **Bundles** | `hya bundle install\|upgrade\|remove\|enable\|disable\|refresh\|registry\|mirror\|pack\|verify\|list\|info\|search\|schema` |
| **Diagnostics & updates** | `hya doctor`, `hya abi info`, `hya completions <SHELL>`, `hya update` |

---

## Global & root flags

```text
hya [OPTIONS] [COMMAND]
```

### Root-only options (bare `hya` and `-p`)

These flags apply only at the root and are rejected when combined with subcommands:

| Flag | Default | Description |
| --- | --- | --- |
| `-p, --print <PROMPT>` | — | Single-turn headless shortcut for `hya exec <PROMPT>`. Pass `-` to read from `stdin`. |
| `-c, --continue` | `false` | Resume the most recent session for the current directory in bare `hya` (conflicts with `-r`). |
| `-r, --resume [<ID>]` | — | Reopen session `<ID>` in bare `hya`, or open the interactive session picker when `<ID>` is omitted. |
| `--web-port <PORT>` | `3250` | Local browser WebUI port on `127.0.0.1` (`0` picks any free port). |
| `--allow-host <HOST>` | Loopback only | Extra `Host` header name accepted by an auto-started daemon (repeatable, e.g. `--allow-host hya.lan`). |

### Shared flags

Global flags work before or after core subcommands. For bundle-contributed commands, put `--config` and `--profile` before the bundle subcommand. You can also set `HYA_CONFIG` and `HYA_PROFILE`. Every command rejects flags outside its capability mask.

| Flag | Default | Description |
| --- | --- | --- |
| `--config <PATH>` | `$HYA_CONFIG` or `config.toml` | Base backend configuration file (propagates to bundle CLI discovery and auto-started daemons). |
| `--profile <NAME>` | `$HYA_PROFILE`, `config.toml`, or `default` | Select a standalone profile from `profiles/<NAME>.toml`. |
| `--trust <all\|limited>` | Saved decision, else `limited` | One-off checkout trust override for headless runs (`exec`, `-p`, `goal`, `loop`, `workflow`) without saving to `permissions.toml`. |
| `-m, --model <MODEL>` | Config `default_model` | Override the active model (`provider/model`, `provider/model#effort`, or `@role`). |
| `--effort <EFFORT>` | Model/agent default | Reasoning effort (`none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`). Requires `--model` without a `#effort` suffix. |
| `--yolo` | `false` | Switch permission mode to `bypass` (skips interactive prompts; explicit `deny` rules still apply unless `bypass_ignores_deny = true`). |
| `--bare` | `false` | Run with zero bundles (`hya-bare` agent and core tools only; conflicts with `--bundles`). Keeps `AGENTS.md`, disk skills, MCP, and plugins. |
| `--bundles <SPEC>` | `$HYA_BUILTIN_BUNDLES` or `config.toml` | Enable a specific subset of installed bundles for this run (conflicts with `--bare`). |
| `--pure` | `false` | Ignore external context (`AGENTS.md`, MCP servers, user/project bundles and plugins, disk skills, and Code Mode). Combinable with `--bare` or `--bundles`. |
| `--db <PATH>` | The active profile's `sessions.db` (`~/.local/state/hya/sessions.db` for `default`, `~/.local/state/hya/profiles/<name>/sessions.db` otherwise) | SQLite database path (`:memory:` for an in-memory store). |

| Command group | `--model` / `--effort` | `--yolo` | `--bare` / `--bundles` / `--pure` | `--db` | `--trust` |
| --- | :---: | :---: | :---: | :---: | :---: |
| `exec`, `-p` | yes | yes | yes | yes | yes |
| bare `hya`, `server run\|start\|restart` | yes | yes | yes | yes | no |
| `goal`, `loop` | yes | yes | yes | no | yes |
| `acp` | yes | no | yes | yes | no |
| `attach` | yes | no | no | no | no |
| `config show` | yes | yes | `--bare` / `--bundles` | yes | no |
| `auth login\|logout`, `provider add\|list`, `model list`, `doctor`, `workflow list\|info` | no | no | yes | yes | `workflow` |
| `agent list`, `bundle list\|search`, `completions` | no | no | yes | no | no |
| `config validate\|paths`, `permissions *`, `server stop\|status\|reload\|upgrade\|logs`, `relay connect\|disconnect\|status\|link\|rotate`, `auth use`, `provider remove`, `session *`, `bundle install\|upgrade\|remove\|enable\|disable\|refresh`, `update` | no | no | no | yes | no |
| `config schema`, `profile *`, `migrate`, `server list`, `trust *`, `relay proxy\|bridge\|doctor`, `auth list`, `model default`, `abi info`, `bundle registry\|mirror\|info\|schema\|pack\|verify` | no | no | no | no | no |

### Built-in bundle selection (`--bundles`)

`--bundles <SPEC>` and `HYA_BUILTIN_BUNDLES=<SPEC>` select installed bundles per invocation without editing `config.toml`.

- **Precedence:** `--bare` / `--bundles <SPEC>` > `HYA_BUILTIN_BUNDLES` > `config.toml` `[bundles.builtin]` (defaults to `full`).
- **Tokens in `<SPEC>`** (comma-separated):
  - `bare` — zero bundles.
  - `full` — all enabled bundles in the registry.
  - **Bundle ID or short name** — e.g. `workflow` (`hya/workflow`), `provider-openai` (`hya/provider-openai`).
  - **Group presets** — `static` / `presets` (`core-agents`, `core-skills`, `core-commands`), `tui` (`basic-tui-components` + `static`), `providers` (`provider-anthropic`, `provider-google`, `provider-openai`, `provider-grok`).
  - **Negation (`-<name>` or `-<preset>`)** — exclude a bundle or group (e.g. `full,-network,-multi-agent`).
- **Bundle CLI commands:** Enabled bundles can contribute CLI subcommands (labeled `[from: <publisher/name>]` in `--help`), such as `hya goal`, `hya loop`, and `hya workflow`. Bundle commands cannot shadow core commands or reserved flags; `--bare` disables built-in bundle commands and `--pure` disables user/project bundle commands.

```sh
hya --bundles bare --model hya/offline exec --ephemeral "hello"
hya --bundles workflow,tui,provider-openai
hya --bundles full,-network,-multi-agent server run --bind 127.0.0.1:8080
```

---

## Interactive launch & editor integration

### Bare `hya`

Running `hya` on a TTY connects to (or auto-starts) the background daemon for `--db`, launches the local WebUI on `http://127.0.0.1:3250`, and opens the TUI in the current directory. When `stdin` or `stdout` is not a TTY, bare `hya` prints a short usage banner and exits `0`.

```sh
hya                       # Open TUI + WebUI (127.0.0.1:3250)
hya -c                    # Continue the latest session in this directory
hya -r                    # Open the interactive session picker
hya -r hysec_01J...       # Resume a specific session ID
hya --web-port 0          # Pick any free port for WebUI (check /status for URL)
```

On a clean exit (`/exit`, `Ctrl+C` twice, `/to-background`, or `Ctrl+D`) from a persisted, non-temporary session, bare `hya` restores the terminal and prints a copy-pasteable, shell-quoted resume hint (`Resume this session with:\nhya [flags...] --resume <ID>`). It preserves `--config`, `--profile`, `--model`, `--effort`, `--yolo`, `--bare`, `--bundles`, `--pure`, and `--db`, omits `-c`, `-r`, `--web-port`, and `--allow-host`, and resolves subagent views to their root session ID. Unused sessions, temporary chats, reloads, signals, and error exits omit the hint.

### `hya attach`

Attach the local TUI and WebUI to an explicit HTTP/gRPC server URL or a remote `hya://` relay link (`hya attach` does not auto-discover local profile daemons; use `hya --profile <name>` to attach to a local profile daemon).

```sh
hya attach [<URL | LINK | ->] [--web-port <PORT>] [-c | -r [<ID>]] [--transport auto|grpc|ws] [--ca <PEM>]
```

| Flag / Argument | Description |
| --- | --- |
| `<URL \| LINK \| ->` | `http(s)://` server URL, `hya://` relay link, `-` to prompt for a relay link with hidden echo, or omitted to read `$HYA_RELAY_LINK`. |
| `--web-port <PORT>` | Local WebUI port (`3250` default; `0` picks a free port). |
| `-c, --continue` | Continue the most recent session for this Project on the target server. |
| `-r, --resume [<ID>]` | Resume a session ID or open the picker. |
| `--transport <MODE>` | Relay transport binding (`auto`, `grpc`, `ws`; relay links only). |
| `--ca <PEM>` | Additional trusted TLS root CA PEM file (relay links only). |

On clean exit from a persisted session, `hya attach` prints a resume hint preserving non-secret flags (`--config`, `--profile`, `--model`, `--effort`, `--transport`, `--ca`) and safe credential-free `http(s)://` URLs (or `-` for stdin). Secret `hya://` relay links and URL credentials/queries/fragments are never echoed.

### `hya acp`

```sh
hya [--db <PATH>] [--model <MODEL>] acp [--temp] [--login <PROVIDER> [--api-key-stdin]]
```

Runs the [Agent Client Protocol (ACP v1)](../guide/editor-integration.md) JSON-RPC 2.0 server over `stdin`/`stdout` for Zed and other ACP editors. `--temp` creates temporary sessions that are deleted when closed and never register a Project.

`--login <PROVIDER>` signs in instead of starting the ACP server. On a terminal, it uses the configured provider's default OAuth flow if available, or prompts for an API key with input hidden. With piped stdin, it reads an API key from the first line. `--api-key-stdin` reads all of `stdin` as the API key and never prompts, like `hya auth login --api-key-stdin`. It exits with status 0 on success and nonzero on failure or cancellation. Editors that support terminal sign-in append these arguments to their existing command, for example `hya --model anthropic/claude-opus-4-6 acp --temp --login anthropic`.

---

## Headless & autopilot commands

See [Automation & Headless Runs](../advanced/automation.md) for CI and scripting recipes.

### `hya exec` and `hya -p`

Run one prompt non-interactively and print the assistant reply (`-` reads the prompt from `stdin`).

```sh
hya exec [OPTIONS] <PROMPT | ->
hya -p <PROMPT | ->
```

| Flag | Description |
| --- | --- |
| `--json` | Stream committed `Event` envelopes as JSONL on `stdout`. |
| `--include-subagents` | Include child and grandchild subagent events in `--json` output (in-process mode). |
| `--time-budget <SECS>` | Wall-clock deadline in seconds; injects wrap-up notices, caps per-call `bash` waits, and turns on the deliverable gate: the run does not end while an absolute path that the prompt names, and that was missing at the start, still does not exist ([details](../advanced/automation.md)). |
| `-c, --continue` | Continue the latest active session on `--db` (conflicts with `-s` and `--ephemeral`). |
| `-s, --session <SESSION_ID>` | Continue a specific session ID on `--db` (conflicts with `-c` and `--ephemeral`). |
| `--ephemeral` | Run against a transient in-memory store without touching `--db`. |

### `hya goal` (`[from: hya/goal]`)

```sh
hya goal <GOAL> [--max-iterations <N>] [--evaluator-model <MODEL>]
```

Runs iterative worker turns until an independent evaluator confirms `<GOAL>` is satisfied or `--max-iterations` (default `6`) is reached. Requires `hya/goal` enabled.

### `hya loop` (`[from: hya/loop]`)

```sh
hya loop --target <TARGET> [--until <CMD> | --while <CMD>] [--budget <N> | --max-iterations <N>] [--evaluator-model <MODEL>]
```

Iterates toward `--target <TARGET>` up to `--budget` / `--max-iterations` rounds (default `10`, clamped to `1..=100`). `--until <CMD>` stops when `<CMD>` exits `0` and continues on exit `1`; `--while <CMD>` stops on `1` and continues on `0` (any other exit code or timeout aborts as a broken condition). Requires `hya/loop` enabled.

### `hya workflow`

Contributed by `hya/workflow` (see [Subagents & Workflows](../guide/subagents-and-workflows.md)). `list` and `info` open `--db` read-only without taking the daemon lock; `use`, `run`, and `state` execute on `--db` (routing through the running daemon when active).

```sh
hya workflow list [--json]
hya workflow info <NAME> [--json]
hya [--db <PATH>] workflow use <NAME> --session <SESSION_ID> [--revision <REV>]
hya [--db <PATH>] workflow run [<NAME>] [--session <SESSION_ID>] [--input KEY=VALUE]... [--revision <REV>] [--json]
hya [--db <PATH>] workflow state --session <SESSION_ID> [--json]
```

---

## Background daemon & remote relay

See [Daemon & Remote Relay](../advanced/daemon-and-relay.md) for deployment setups.

### `hya server`

Operates on `--db`, which defaults to the active profile's database, so `hya --profile <name> server ...` controls that profile's daemon.

| Command | Description |
| --- | --- |
| `hya server run [--bind 127.0.0.1:8080] [--ephemeral] [--allow-host <HOST>]... [RELAY_FLAGS]` | Run the foreground HTTP/JSON+SSE+WS and `hya.v2` gRPC server. |
| `hya server start [--allow-host <HOST>]... [RELAY_FLAGS] [--json]` | Start the detached background daemon if not already running. |
| `hya server status [--json]` | Print daemon URL, PID, version, DB path, uptime, log path, and relay status (exits `1` if stopped). |
| `hya server list [--json]` | List the running default-database daemon of `default` and every `profiles/*.toml` under the active config directory (`--config` / `HYA_CONFIG` / default): profile, PID, URL, version, and database. Reads each profile's discovery file and health-checks the server it names; starts nothing. Daemons on a custom `--db` or profiles only under another `--config` are outside this set. |
| `hya server stop [--force] [--timeout <SECS>]` | Drain active turns and stop the daemon (default timeout `45`s; `--force` sends `SIGKILL` after timeout). |
| `hya server restart [--force] [--timeout <SECS>] [--allow-host <HOST>]... [RELAY_FLAGS] [--json]` | Stop and start a fresh daemon, preserving `--allow-host` and relay settings and restoring interrupted sessions. |
| `hya server reload [--json]` | Hot-reload `config.toml`, providers, MCP declarations, and bundles in-process (Tier 1) without restarting the daemon or interrupting active sessions. |
| `hya server upgrade [--exe <PATH>] [--json]` | Spawn the updated `hya` binary and hand off listening sockets and SQLite write ownership online (Tier 2) so active sessions and their subagents finish uninterrupted on the old process while new sessions run natively on the new binary. |
| `hya server logs [-n, --lines <N>] [-f, --follow]` | Print or follow `<db>.server.log` (default last `100` lines). |

**`RELAY_FLAGS` on `server run|start|restart`:** `--relay <URL>`, `--relay-transport <auto|grpc|ws>`, `--relay-ca <PEM>`, `--relay-ephemeral`, `--relay-heartbeat <SECONDS>`.

### `hya relay`

| Command | Description |
| --- | --- |
| `hya relay proxy [--bind 0.0.0.0:8766] [--tls-cert <PEM> --tls-key <PEM>] [--path-prefix <PATH>] [--trust-forwarded <HEADER>] [--max-rooms <N>] [--max-streams-per-room <N>] [--idle-timeout <SECONDS>] [--drain-timeout <SECONDS>] [--stream-rate-bytes-per-sec <BPS>]` | Run the blind, end-to-end encrypted `hya.relay.v1` rendezvous proxy. |
| `hya relay bridge [<LINK>\|-] [--bind 127.0.0.1:0] [--transport auto\|grpc\|ws] [--ca <PEM>] [--json] [--exit-with-stdin]` | Open a local loopback HTTP bridge to a remote daemon over Noise `NKpsk0`. |
| `hya relay doctor <URL_OR_LINK> [--ca <PEM>] [--timeout <SECONDS>] [--measure-idle] [--json]` | Probe TLS, gRPC, and WebSocket relay paths end-to-end and recommend a transport. Pass `-` to read the target from stdin with echo disabled in an interactive terminal. `--measure-idle` needs the full relay link and checks `GET /v2/health` after gaps of 5, 10, 20, 40, 80, then 120 s. See [relay idle measurement](#relay-idle-measurement) for the results and their scope. |
| `hya relay connect <PROXY_URL> [--transport auto\|grpc\|ws] [--ca <PEM>] [--ephemeral] [--json]` | Connect the running daemon on `--db` to a relay proxy and print its `hya://` link. |
| `hya relay disconnect [--json]` | Disconnect the running daemon from its relay proxy. |
| `hya relay status [--json]` | Show relay connection state, room ID, redacted link, and active stream count. |
| `hya relay link [--json]` | Print the running daemon's full secret `hya://` link (`{"link":"..."}` with `--json`). |
| `hya relay rotate [--json]` | Rotate the pre-shared key, revoking all previous links immediately, and print the new link. |

### Relay idle measurement

Between health probes, doctor sends no application traffic and disables its own relay heartbeat and HTTP/2 keepalive probes. The daemon can still send relay heartbeats on its leg. The relay and intermediaries may still send transport keepalives.

The JSON report includes `idle.scope`, the longest gap survived in `idle.survived_secs`, and the first gap in which the relay reported a stream idle timeout in `idle.cut_secs`. If the tunnel survives every gap, `idle.cut_secs` is `null`. A relay shutdown, an offline room, or a disconnect without an idle status ends the measurement with an inconclusive error. A failed or timed-out health probe also ends the measurement with an error. For a complete non-2xx response, the error includes the HTTP status.

---

## Configuration, profiles, trust & permissions

### Configuration and profiles

See [Configuration Reference](configuration.md) for file schemas and precedence.

| Command | Description |
| --- | --- |
| `hya config schema [config\|models\|profile\|tui\|permissions] [-o, --output <PATH>]` | Emit the Draft 2020-12 JSON Schema for the given file kind (defaults to `config` on `stdout`). |
| `hya config validate [--dir <PATH>] [--json]` | Validate `config.toml`, profile chain, applicable registered Project configs, `models.toml`, `permissions.toml` + active preset, and `tui.toml` (`version = 2`). |
| `hya config show [--effective] [--json]` | Print merged config as JSON with secrets masked as `<redacted>`. `--effective` annotates each key with its source layer (`provenance` in `--json`). |
| `hya config paths [--json]` | Print resolved XDG/`HYA_HOME` roots, config/data/state/cache file paths, the active profile's state directory (`profile_state_dir`), and active profile/Project files. |
| `hya profile list` | List standalone `profiles/*.toml` names and descriptions. |
| `hya profile show <NAME>` | Print the profile's file path, `extends` chain, description, and merged overrides as JSON. |
| `hya profile create <NAME>` | Create an empty `profiles/<NAME>.toml` beside the active `config.toml` and print its path. Fails if it exists. Its state lives in `<state>/profiles/<NAME>/` once used. |
| `hya migrate [--from <pi\|codex\|claude>...] [--dry-run] [--force] [--dir <DIR>] [--scope <all\|user\|project>] [--json]` | Discover, preview (`--dry-run`), and safely import user-level and project-level configuration from Claude Code, Codex, and Pi into Hya (`config.toml`, `models.toml`, `auth.json`, `AGENTS.md`, `commands/`, `skills/`). See [Migrating from Claude Code, Codex & Pi](../guide/migrating-to-hya.md). |

### Project trust and saved permission rules

Checkout trust decisions and persistent rules live in `permissions.toml` (see [Projects, Permissions & Safety](../guide/projects-and-permissions.md)). Paths default to the current directory.

| Command | Description |
| --- | --- |
| `hya trust set <none\|limited\|all> [<PATH>]` | Save checkout trust for `<PATH>` (shorthands: `hya trust <none\|limited\|all> [<PATH>]` or `hya trust <PATH> <none\|limited\|all>`). |
| `hya trust show [<PATH>]` | Print canonical directory path, saved trust level (or `undecided`), and detected checkout artifacts. |
| `hya trust list [--json]` | List saved checkout trust entries (`[{path, trust}]` with `--json`). |
| `hya permissions show [--dir <PATH>] [--session <ID> [--backend <URL>]] [--json]` | Show effective `default_mode`, `bypass_ignores_deny`, `allow`/`ask`/`deny`, `additional_directories`, `trust`, and (with `--session`) `active_grants`. |
| `hya permissions list [--json]` | List saved global and Project rules (`[{id, scope, bucket, rule}]` with `--json`). |
| `hya permissions add <allow\|ask\|deny> <RULE> [--project <PATH>]` | Save a global rule or a Project-scoped rule (`--project <PATH>`). |
| `hya permissions revoke <ID_OR_RULE> [--project <PATH>]` | Delete a saved rule by its ID from `permissions list` or by exact rule text. |

---

## Auth, providers, models, sessions & agents

See [Models & Auth](../guide/models-and-auth.md) for provider setup details.

### `hya auth`

| Command | Description |
| --- | --- |
| `hya auth login <PROVIDER> [--api-key-stdin]` | Save an API key for `<PROVIDER>` in `auth.json` (`0600`). Prompts with hidden echo on a TTY, or reads `stdin` with `--api-key-stdin`. |
| `hya auth login <PROVIDER> --oauth <TYPE> [--account <ID>] [--browser\|--no-browser] [--loopback] [--register-model <MODEL_ID>] [--base-url <URL>]` | Sign in via OAuth (e.g. `hya auth login anthropic --oauth claude-plan` with `hya/provider-anthropic`, or `hya auth login chatgpt --oauth chatgpt-plan` with `hya/openai-oauth`). `hya auth login --help` lists the OAuth types the enabled bundles provide. |
| `hya auth logout <PROVIDER> [<ACCOUNT>] [--forget]` | Clear saved tokens for an account and attempt remote revocation when the OAuth flow supports it. `--forget` also deletes saved OAuth client registration. |
| `hya auth use <PROVIDER> <ACCOUNT>` | Switch the active signed-in account for `<PROVIDER>` and sync any running daemon. |
| `hya auth list [<PROVIDER>] [--json]` | List saved accounts, active marker, sign-in state, auth type, and expiry (`hya auth status` is an alias). |

For manual process-provider OAuth login, use `--no-browser` and paste `code#state` or the full callback URL containing the code and matching state.

Logout with `claude-plan` clears local credentials only. Hya warns if it cannot load the OAuth flow or if a remote revocation attempt fails. To disconnect ChatGPT when remote revocation is unavailable or unconfirmed, use ChatGPT Settings.

### `hya provider`

| Command | Description |
| --- | --- |
| `hya provider add [--name <ID>] [--base-url <URL>] [--protocol <KIND>] [--api-key <KEY> \| --api-key-stdin] [--proxy <URL>] [-y]` | Interactive or scripted wizard to add a provider to `models.toml`, discover models, and sync a running daemon. With `--protocol <KIND>` for a process provider declaring `endpoint: "none"`, omit `--base-url`. If it supports subscription sign-in, a key is optional. `--proxy` (`http://` or `https://`) sends the provider's requests through that proxy and saves it as `proxy`. |
| `hya provider list [--refresh] [--json]` | List configured providers with protocol, base URL, auth status, and model count. |
| `hya provider remove <ID> [-y]` | Remove a provider from `models.toml`, delete its saved credentials, and clear its model cache. |

### `hya model` & `hya agent`

| Command | Description |
| --- | --- |
| `hya model list [<PROVIDER>] [--refresh] [--json]` | List available `provider/model` IDs (`--refresh` re-fetches remote catalogs). |
| `hya model default [<MODEL>] [--json]` | Print or set `default_model` in `config.toml` (`provider/model` or `provider/model#effort`). |
| `hya agent list [--json]` | List selectable agents and roles from the active catalog. |

### `hya session`

| Command | Description |
| --- | --- |
| `hya session list [--all \| --archived] [--all-profiles] [--json]` | List the active profile's sessions (or those on `--db`) newest-first. `--all` includes subagents and archived sessions; `--archived` shows only archived sessions. `--all-profiles` lists every profile's database instead, read-only, with a `profile` column and JSON key; it skips profiles that have no database yet and cannot be combined with `--db`. |
| `hya session archive <ID>` | Archive a root session (routes through the running daemon when active). |
| `hya session unarchive <ID>` | Unarchive a root session. |
| `hya session events <ID>` | Dump a session's complete durable event log as JSONL (read-only; never locks `--db`). |

---

## Bundles, ABI, diagnostics & updates

### `hya bundle`

Manage `.hyabundle` packages across `builtin`, `user` (`~/.local/share/hya/bundles/registry.sqlite3`), and `project` (`<root>/.hya/bundles/`) scopes. See [Profiles & Bundles](../advanced/profiles-and-bundles.md) and [Authoring & Publishing Bundles](../developers/bundles.md).

| Command | Description |
| --- | --- |
| `hya bundle install <TARGET>... [--no-deps] [--registry <NAME>] [--scope user\|project] [--overwrite] [--sigstore <PATH>] [--require-official] [--from-source] [--auto-toolchain] [--profile-setup] [-y]` | Install one or more `.hyabundle` files, `<publisher/name[@version]>` registry targets, or `'git:<url>[?subdir=<path>]#<ref>'` sources in one batch. Add `--no-deps` to skip dependency resolution. `--sigstore` requires a single user-scope archive. `--profile-setup` creates missing configuration profiles declared by user-scope bundles. Interactive installs offer setup. `-y` alone prints a setup hint. |
| `hya bundle install --profile <NAME> [--registry <NAME>] [--scope user\|project] [--overwrite] [--require-official] [--profile-setup] [-y]` | Install a named bundle profile (`default`, `minimal`, `providers`, `tui`). After `install` or `mirror`, `--profile` names this registry distribution; give the configuration profile before `bundle` (`hya --profile auto bundle install ...`) or through `HYA_PROFILE`. |
| `hya bundle install --claude <SOURCE> [--no-deps] [--registry <NAME>] [--scope user\|project] [--overwrite] [-y]` | Convert and install a Claude Code plugin directory or `<marketplace>#<entry>`. |
| `hya bundle upgrade [<BUNDLE_ID> \| --all] [--registry <NAME>] [-y]` | Upgrade one or all user-installed bundles to compatible newer releases. |
| `hya bundle remove [--scope user\|project] [-y] <BUNDLE_ID>` | Remove a bundle. User-scope removal deletes its declared profile file only when the contents match what the manifest generates and no other installed user bundle declares that profile. Preserve the profile state directory. |
| `hya bundle enable <BUNDLE_ID>` / `disable <BUNDLE_ID>` | Enable or disable an installed bundle in the active configuration profile (`--profile <NAME>` picks another) without removing it. |
| `hya bundle refresh` | Reload edited project bundles and bundle TOML configs in the running daemon. |
| `hya bundle list [--scope all\|builtin\|user\|project] [--json]` | List installed bundles (`NAME VERSION AGENT STATE KIND SCOPE`). Unmet prerequisites appear as `inactive (missing ...)` or `inactive (disabled ...)`. JSON reports `state: "inactive"` with the reason in `error`. |
| `hya bundle info [--scope ...] [--registry <NAME_OR_URL>] [--json] <TARGET>` | Show manifest details and `trust_tier` for an installed bundle, `.hyabundle` archive, or remote ID. |
| `hya bundle search [--scope ...] [--remote] [--installed] [--registry <NAME_OR_URL>] [--json] <QUERY>` | Search local or remote bundles, agents, skills, and tools (pass `""` with `--remote` to list all). |
| `hya bundle schema [--scope ...] [--json] <TARGET>` | List custom URI schemes (`schemas:`) declared by a bundle. |
| `hya bundle pack <SOURCE_DIR> <OUTPUT.hyabundle>` | Pack a bundle directory into a deterministic `.hyabundle` archive. |
| `hya bundle verify [--scope user\|project] [--overwrite] [--strict] [--protocol-smoke] [--json] <PACKAGE_OR_DIR>` | Dry-run package verification, schema/secret checks (`--strict`), and JS JSON-RPC lifecycle checks (`--protocol-smoke`). Tool parameter arrays without `items` produce a warning, or an error with `--strict`. |
| `hya bundle verify --conformance <CDYLIB>` | Run the [Native ABI v3](../developers/native-abi.md) conformance suite against a compiled shared library in a child process. |
| `hya bundle mirror --profile <NAME> --target <TRIPLE> --out <DIR> [--registry <NAME>]` | Export a profile and its full artifact closure into `<DIR>` for [offline installation](../advanced/offline-and-source.md). |
| `hya bundle registry list\|add\|remove\|refresh` | Manage static Registry v2 roots in `~/.config/hya/bundle-registries.json` (`list [--json]`, `add <NAME> <URL>`, `remove <NAME>`, `refresh [<NAME>]`). |

### `hya doctor`, `hya abi info`, `hya completions` & `hya update`

| Command | Description |
| --- | --- |
| `hya doctor [--json]` | Check `config.toml`, `auth.json` permissions, `--db` / daemon health, enabled bundles, and Bun/TUI assets (exits `1` on failure). Inactive bundles and their reasons appear in the bundle check without failing it. |
| `hya abi info [--json]` | Report host `hya_version`, `target`, `abi_semver`, `abi_major` (`3`), and Native ABI v3 interface IDs, revisions, and lifecycle status. |
| `hya completions <bash\|zsh\|fish\|powershell>` | Print shell completions generated dynamically from core and enabled bundle commands. |
| `hya update [--check] [--json] [--version <VERSION>] [--prefix <DIR>] [--bundles <profile\|compat\|all\|none>] [--no-bundles] [--rollback] [--force] [--drain-timeout <SECS>] [--json-progress] [--allow-restart-in-session] [--registry <NAME_OR_URL>] [--from-source [--auto-toolchain] [-y]]` | Check (`--check [--json]`), verify, and install a host release into an immutable `<prefix>/lib/hya/releases/<ver>-<digest>/` directory, reuse shared runtimes (`runtimes/`), pre-stage compatible bundle upgrades (`--bundles=profile` default, `compat`, `all`, or `none`/`--no-bundles`), and perform staged canary Tier 2 `server upgrade` handoffs across running daemons before atomically flipping `current` and `previous` symlinks. `--rollback` reverts `current` to `previous` with a reverse Tier 2 handoff. `--drain-timeout <SECS>` bounds waiting for active sessions when a schema or codec migration requires draining. `--json-progress` streams structured NDJSON progress lines (used by `/update`). Active sessions keep their old release via kernel `.lease` locks until `/reload` or turn completion; unreferenced releases are garbage-collected after draining daemons exit. Without `--db`, upgrades the running default-database daemon of every profile under the active config directory; pass `--db <PATH>` to target a custom database. |

Official updates require a `cosign sign-blob` message signature on `SHA256SUMS` (and `release-manifest.json` when present). A bare update refuses versions older than the running Hya version. Use `--version <VERSION>` to select an older signed release, or `--rollback` to restore the `previous` release. When invoked inside an active session (`HYA_TOOL_OWNER`), upgrades that cannot use online Tier 2 handoff refuse to self-terminate the session unless `--allow-restart-in-session` is passed. See [Update Hya](../getting-started/installation.md#update-hya).

---

## Database lock & exit codes

Only **one writer** may hold a file-backed SQLite database (`<db>.runtime-owner.lock`) at a time:
- When a daemon owns `--db`, compatible commands (`hya exec`, `hya workflow run`, `hya session archive`) automatically route over `/v2` to that server.
- Flags that cannot apply to an already-running server (`exec --bare`, `exec --bundles`, `exec --pure`, `exec --yolo` with `--session`/`-c`, or a second `hya server run` on the same DB) fail immediately with exit code **`75`** — pass `--ephemeral` or a separate `--db` instead.
- Read-only commands (`hya session list`, `hya session events`, `hya workflow list|info`) never acquire the write lock.

| Exit code | Meaning |
| --- | --- |
| `0` | Success (including clean daemon `SIGTERM`/`SIGINT` drain). |
| `1` | Runtime, validation, provider, verification, or `hya doctor` failure. |
| `2` | CLI flag or argument parsing error. |
| `75` | Database locked by another process (`EX_TEMPFAIL`), or per-run flag incompatible with the running daemon. |
| `130` | Interrupted by `Ctrl+C` (`SIGINT`). |
| `143` | Terminated by `SIGTERM`, or by `SIGHUP` during headless execution. |
