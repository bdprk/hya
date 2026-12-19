<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hya-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/hya-logo-light.svg">
    <img src="docs/assets/hya-logo-light.svg" alt="Hya" width="300">
  </picture>
  <br>
  <strong>Agent built for the long horizon — verified at every step, modular by design, work in swarm.</strong>
</p>

<p align="center">
  <a href="https://hyagent.ai/docs/"><img src="https://img.shields.io/badge/Docs-hyagent.ai-1f6feb?style=flat-square" alt="Documentation"></a>
  <a href="https://github.com/chrono-foundry/hya/releases"><img src="https://img.shields.io/github/v/release/chrono-foundry/hya?style=flat-square&label=release" alt="GitHub Release"></a>
  <a href="https://github.com/chrono-foundry/hya-bundles"><img src="https://img.shields.io/badge/Bundles-hya--bundles-6e40c9?style=flat-square" alt="Official Bundles"></a>
</p>

<p align="center">
  <a href="https://hyagent.ai/">Website</a> ·
  <a href="https://hyagent.ai/docs/">Docs</a> ·
  <a href="docs/getting-started/quickstart.md">Quickstart</a> ·
  <a href="#quick-install">Install</a> ·
  <a href="#ways-to-run-hya">Usage</a> ·
  <a href="#modularity--bundles">Bundles</a> ·
  <a href="#development">Development</a>
</p>

---

**Hya** (`hya`) is an open-source, local-first multi-agent coding runtime written in Rust. Start from the minimal `hya-bare` three-primitive kernel or compose verified `.hyabundle` packages for multi-agent teams, durable workflows, LSP/formatting, and custom TUI panes — without changing a line of core code.

Bring any model provider you choose — Anthropic, OpenAI (including ChatGPT/Codex OAuth), Google Gemini, xAI Grok, OpenRouter, or local OpenAI-compatible servers like Ollama and vLLM. Out of the box, Hya also ships with an offline echo model (`hya/offline`) so you can launch and explore immediately without configuring keys.

<table>
<tr><td><b>Long-horizon 3-primitive kernel</b></td><td>Every session is an event-sourced SQLite v2 log (<code>event_log</code>) replayed into a deterministic projection. Context mutates only through model output, tool observations, and explicit <code>rewrite</code> compaction at 80% — preserving your prompts and todos verbatim. → <a href="docs/guide/context-and-memory.md">Context &amp; Memory</a></td></tr>
<tr><td><b>Verified autonomy, never self-grading</b></td><td>Stop decisions are owned by independent evaluators and verifiers, never by the worker grading its own output. Run judge-verified <code>hya goal</code> loops, command-verified <code>hya loop</code> runs, and durable multi-stage <code>*.hya.md</code> <a href="docs/guide/subagents-and-workflows.md">Workflows</a>.</td></tr>
<tr><td><b>Terminal, browser &amp; editor as one</b></td><td>Running <code>hya</code> launches a Bun/OpenTUI terminal interface and an identical browser WebUI (<code>http://127.0.0.1:3250</code>) backed by a persistent daemon that outlives your terminal. Connect Zed and other editors over ACP v1 with <code>hya acp</code>.</td></tr>
<tr><td><b>Subagents, channels &amp; Code Mode</b></td><td>Spawn isolated subagents that return concise handoff notes instead of raw transcripts, steer or inspect them live via <code>/subagents</code>, coordinate over channels, or collapse multi-step tool pipelines into programmatic <code>code-mode</code> runs.</td></tr>
<tr><td><b>Modular from <code>hya-bare</code> to 21 default bundles</b></td><td>Run the lean 8-tool core (<code>--bare</code>) or compose first-party and custom <code>.hyabundle</code> packages, Native ABI v3 Rust extensions, Bun/JSON-RPC plugins, MCP servers, Skills, and sandboxed <code>@hya/tui-sdk</code> panes.</td></tr>
<tr><td><b>End-to-end encrypted remote relay</b></td><td>Run your daemon on a workstation, GPU box, or cloud VM and attach from your laptop (<code>hya attach -</code>) over a blind <code>Noise_NKpsk0</code> relay proxy — no open inbound ports, and the relay never sees plaintext.</td></tr>
<tr><td><b>Explicit trust, permissions &amp; undo</b></td><td>Multi-root Projects with saved checkout trust (<code>none</code>, <code>limited</code>, <code>all</code>), <code>permissions.toml</code> rules, 5 built-in modes (<code>default</code>, <code>accept_edits</code>, <code>plan</code>, <code>dont_ask</code>, <code>bypass</code>), and <code>/undo</code> that reverts both chat turns and edited files on disk.</td></tr>
</table>

---

## Quick Install

### Linux & macOS

```sh
curl -fsSL https://get.hyagent.ai/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"   # if ~/.local/bin is not already on PATH
hya                                    # Terminal TUI + browser WebUI at http://127.0.0.1:3250
```

If you cannot reach `get.hyagent.ai`, run the same installer from GitHub Pages instead:

```sh
curl -fsSL https://chrono-foundry.github.io/hya/install.sh | sh
```

Prebuilt releases support Linux (`x86_64` and `ARM64`, glibc) and macOS (Apple Silicon) without requiring Rust, Node, or Bun. The installer verifies the archive against the release's `SHA256SUMS`, installs `hya` into `~/.local`, and pulls the official `default` bundle profile (21 first-party packages from the [Hya registry] / [Hya bundles repository]) with Sigstore verification.

Choose a smaller profile or the core binary alone:

```sh
# Minimal bundle set (TUI, presets, providers, coding extras)
curl -fsSL https://get.hyagent.ai/install.sh | sh -s -- --profile minimal

# Core runtime only (add the default profile later with `hya bundle install --profile default -y`)
curl -fsSL https://get.hyagent.ai/install.sh | sh -s -- --bare
```

> **Windows (WSL 2):** Run the Linux one-liner inside Ubuntu/Debian on WSL 2 and open `http://localhost:3250` in your Windows browser. See **[Installation — Windows (WSL 2)](docs/getting-started/installation.md#install-on-windows-wsl-2)** and **[Offline Mirrors & Source Builds](docs/advanced/offline-and-source.md)** for setup tips, offline mirrors (`hya bundle mirror`), version pinning, and source installs.

[Hya registry]: https://github.com/chrono-foundry/hya-registry
[Hya bundles repository]: https://github.com/chrono-foundry/hya-bundles

---

## Getting Started

Navigate to any project directory and launch Hya:

```sh
cd /path/to/project
hya
```

Inside the TUI, run **`/key`** to add a provider API key and pick a model — or configure auth from the terminal:

```sh
hya auth login                             # Choose browser sign-in, a provider CLI, or a custom API
hya provider add                           # Configure a named provider and test model discovery
hya auth login chatgpt --oauth chatgpt-plan  # Sign in with ChatGPT (hya/openai-oauth)
hya auth login grok --oauth grok-build     # Sign in with a Grok subscription
```

### Everyday CLI Commands

```sh
hya                                        # Open Terminal TUI + WebUI (auto-starts local daemon)
hya -c                                     # Resume the most recent session for this directory
hya -r                                     # Pick from active or archived sessions
hya exec "summarize src/main.rs"           # Single headless turn (add --json for JSONL events)
hya -p "explain this diff"                 # Shortcut for a single print-and-exit turn
hya goal "add unit tests and pass cargo test"  # Autopilot until an independent judge verifies completion
hya loop --target "fix lint errors" --until "npm run lint"  # Repeat until a shell check passes
hya acp                                    # Serve ACP v1 over stdio for Zed and other editors
hya server status                          # Inspect the local background daemon (start|stop|restart|logs)
hya attach -                               # Attach TUI + WebUI to a remote daemon via hya:// relay link
hya bundle list                            # List installed bundles (install|upgrade|enable|disable|mirror)
hya doctor                                 # Check environment, config, daemon, and bundle health
hya update                                 # Sigstore-verified self-update with atomic rollback
```

See **[What is Hya?](docs/getting-started/introduction.md)** and the **[5-Minute Quickstart](docs/getting-started/quickstart.md)** for hands-on walkthroughs.

---

## Ways to Run Hya

Hya exposes a single `hya.v2` contract (HTTP/JSON+SSE+WebSocket and gRPC on one port) so every surface shares the same sessions, permissions, and projection.

| Surface | Entry point | Best for |
| --- | --- | --- |
| **Terminal TUI & WebUI** | `hya` | Interactive coding with `@file` mentions, `!shell` commands, `/diff`, `/undo`, subagent panes, and browser access at `http://127.0.0.1:3250` |
| **Code Editor (ACP v1)** | `hya acp` | Driving Hya natively inside Zed and other Agent Client Protocol editors ([Editor Integration](docs/guide/editor-integration.md)) |
| **Headless & CI** | `hya exec` / `hya -p` | Scripts, pipes (`git diff \| hya exec ...`), `--ephemeral` in-memory runs, and `--json` event streaming |
| **Verified Autopilot** | `hya goal` / `hya loop` | Long-running tasks gated by an independent judge model or shell verifier ([Headless & Autopilot](docs/advanced/automation.md)) |
| **Remote Workstation** | `hya server start --relay` + `hya attach -` | Working on a remote desktop, GPU box, or cloud VM over an end-to-end encrypted relay ([Daemon & Relay](docs/advanced/daemon-and-relay.md)) |
| **Programmatic Clients** | `/v2` HTTP+SSE, gRPC, Rust `hya-api` | Embedding Hya into custom apps, bots, or automation pipelines ([`hya.v2` Protocol & SDK](docs/developers/protocol-and-sdk.md)) |

### Essential Interactive Shortcuts & Slash Commands

Press **`?`** on an empty prompt inside Hya to search every active shortcut and command.

| Input | Action |
| --- | --- |
| `@<file>` / `!<cmd>` | Mention project files with fuzzy picker / run a shell command directly in chat |
| `/key` · `/model` · `/effort` | Manage providers, switch models, or set reasoning effort (`low` … `max`) |
| `/diff` · `/undo` · `/redo` | Inspect side-by-side Git diffs or rewind the last turn *and* its file edits |
| `/permissions` · `Shift+Tab` | Switch or cycle permission modes (`default`, `accept_edits`, `plan`, `dont_ask`, `bypass`) |
| `/project` · `/sessions` · `/fork` | Switch multi-root Projects, browse session trees, or branch a conversation |
| `/subagents` · `/workflow` | Inspect/steer live subagents or run multi-stage `*.hya.md` pipelines |
| `/skills` · `/mcp` · `/bundles` | Browse Skills, manage MCP tool servers, or enable/disable `.hyabundle` packages |
| `Ctrl+D` / `Ctrl+C` twice | Leave session running in background daemon / quit and archive active session |

---

## Modularity & Bundles

Adapt Hya to your workflow from lightweight Markdown up to compiled Rust extensions — without forking the runtime:

- **Zero-code customization:** Project rules in `AGENTS.md`, on-demand domain playbooks in `SKILL.md`, reusable `.hya/commands/<name>.md` slash commands, MCP servers in `config.toml`, and multi-stage `.hya/workflows/*.hya.md` DAGs.
- **Bundles (`.hyabundle`):** Package agents, tools, hooks, custom `/v2` HTTP/gRPC endpoints (`BundleApi`), CLI subcommands, and sandboxed `@hya/tui-sdk` v2 UI panels into a single verifiable package. Your bundles use the exact same Native ABI v3 and TUI SDK entry points as Hya's own first-party bundles.
- **Profiles (Distribution & Configuration):**
  - **Distribution profiles** install or mirror a curated bundle set from a registry in one command — `default` (21 first-party bundles), `minimal`, `providers`, or `tui` — via `hya bundle install --profile <name> -y` or `hya bundle mirror --profile <name>`.
  - **Configuration profiles** (`profiles/*.toml` beside `config.toml`) are standalone, composable presets supporting `extends` inheritance (e.g. `extends = "default"`). Switch models, roles, enabled/disabled bundles, MCP servers, or `permission_preset` per workflow with `--profile <name>` or `HYA_PROFILE`, and inspect the merged result with `hya profile list` or `hya config show --profile <name> --effective` ([Profiles reference](docs/reference/configuration.md#profiles-and-registered-projects)).
- **Per-run bundle selection (`--bare`, `--pure`, `--bundles`):** Override bundle composition for a single run without editing config — run `--bare` for the minimal 8-tool core (`read`, `write`, `edit`, `bash`, `grep`, `todo`, `rewrite`, `skill`), `--pure` to ignore external project/user context, or `--bundles <SPEC>` to pick an exact subset:

```sh
# Install a named registry distribution profile
hya bundle install --profile minimal -y

# Run with a standalone configuration profile (e.g., profiles/review.toml)
hya --profile review
hya config show --profile review --effective

# Pure kernel run with zero bundles
hya --bare --pure --model hya/offline exec --ephemeral "hello"

# Compose only workflow, TUI presets, and the OpenAI provider
hya --bundles workflow,tui,provider-openai

# Full bundle set minus network and multi-agent bundles
hya --bundles full,-network,-multi-agent
```

### Coming from Claude Code, Codex, or other agents?

Hya automatically discovers general-path skills in `~/.claude/skills`, `~/.codex/skills`, and `~/.agents/skills`, reads standard `AGENTS.md` project instructions, connects to standard MCP servers, and can import Claude Code plugins directly as Hya bundles:

```sh
hya bundle install --claude ./my-claude-plugin
```

See **[Extending Hya](docs/developers/extending-overview.md)** and **[Creating & Publishing Bundles](docs/developers/bundles.md)** for details.

---

## Permissions, Trust & Supply-Chain Security

Hya is designed around explicit boundaries rather than implicit trust:

- **Checkout Trust (`permissions.toml`):** Opening an undecided directory pauses and shows detected `.hya/` artifacts before loading repository config, bundles, plugins, workflows, commands, or skills. Choose **`all`** (load repo resources), **`limited`** (user-local resources only; also the default for headless runs), or **`none`** (block opening).
- **Permission Modes & Rules:** File tools enforce symlink-safe multi-root Project boundaries. Control actions with `Tool(pattern)` rules, remembered grants, and five built-in modes (`default`, `accept_edits`, `plan`, `dont_ask`, `bypass`), plus bundle-defined modes.
- **Verified Distribution:** `install.sh` and `hya update` verify `SHA256SUMS`, swap prefixes atomically, and roll back on failure; `hya update` first checks the release's `SHA256SUMS` against its keyless Sigstore signature from the hya release workflow. Official registry `.hyabundle` packages are verified offline via Sigstore provenance and pinned trust roots, and native `cdylib` bundles negotiate ABI v3 interface revisions.
- **Blind Remote Relay:** Remote sessions use `Noise_NKpsk0` end-to-end encryption; `hya relay proxy` forwards only ciphertext and holds no keys.

See **[Projects, Permissions & Trust](docs/guide/projects-and-permissions.md)** and **[Creating & Publishing Bundles](docs/developers/bundles.md)**.

---

## Architecture & Workspace

The CLI assembles the runtime. Embedders can use the engine, application or server as separate Rust libraries.

| Component | Description |
| --- | --- |
| **[`crates/hya-backend`](crates/hya-backend)** | The `hya` executable, CLI commands, database selection and daemon startup |
| **[`crates/hya-server`](crates/hya-server)** | HTTP, SSE, WebSocket and gRPC handlers over the application services |
| **[`crates/hya-app`](crates/hya-app)** | Session and project operations, provider setup and host controls. Built-in tools, Native v3 and Code Mode can each be omitted. |
| **[`crates/hya-engine`](crates/hya-engine)** | Turn orchestration and the kernel loop over injected models, storage and tools |
| **[`crates/hya-session`](crates/hya-session)** | Storage contracts implemented by the [SQLite store](crates/hya-store) or an embedding host |
| **[`crates/hya-domain`](crates/hya-domain)** | Session events, identifiers and `Projection` replay |
| **[`crates/hya-api`](crates/hya-api)** | Generated `hya.v2` Protobuf/JSON types, gRPC stubs, and typed Rust client SDK (`SessionMirror`) |
| **[`crates/hya-bundle-sdk`](crates/hya-bundle-sdk)** | Rust SDK for authoring compiled Native ABI v3 bundles |
| **[`crates/hya-native-v3-wire`](crates/hya-native-v3-wire)** | Native ABI v3 messages and domain conversions |
| **[`packages/hya-tui`](packages/hya-tui)** | Interactive Bun/OpenTUI terminal frontend (`hya.v2` client + modular panes) |
| **[`packages/hya-tui-web`](packages/hya-tui-web)** | Real-PTY + xterm.js WebUI host rendering the identical TUI in the browser |
| **[`packages/hya-tui-sdk`](packages/hya-tui-sdk)** | `@hya/tui-sdk` v2 package and sandboxed extension runner for custom TUI panels |

See **[Architecture & Contributing](docs/developers/contributing.md)** for the full workspace layout. Official first-party bundles live in [`chrono-foundry/hya-bundles`](https://github.com/chrono-foundry/hya-bundles).

---

## Documentation

Full documentation is published at **[hyagent.ai/docs](https://hyagent.ai/docs/)** and in [`docs/`](docs/README.md):

| Section | What's Covered |
| --- | --- |
| [What is Hya?](docs/getting-started/introduction.md) · [Quickstart](docs/getting-started/quickstart.md) | Core concepts, first launch, adding providers, editing code, and `/undo` |
| [Installation & Updates](docs/getting-started/installation.md) | Linux, macOS, WSL 2, bundle profiles, `hya update`, and [offline mirrors](docs/advanced/offline-and-source.md) |
| [Interactive Mode](docs/guide/interactive.md) · [Keybindings](docs/reference/commands-and-keybindings.md) | TUI & WebUI layouts, `@file`, `!shell`, `/diff`, `/undo`, and every `/command` |
| [Models, Providers & Auth](docs/guide/models-and-auth.md) | API keys, OAuth flows, `models.toml`, local servers, and model roles |
| [Projects, Permissions & Trust](docs/guide/projects-and-permissions.md) | Multi-root Projects, checkout trust, modes, and `permissions.toml` |
| [Context & Memory](docs/guide/context-and-memory.md) · [Skills & MCP](docs/guide/skills-commands-and-mcp.md) | `AGENTS.md`, automatic 80% compaction, `SKILL.md`, `/commands`, and MCP |
| [Subagents & Workflows](docs/guide/subagents-and-workflows.md) · [Editor (ACP)](docs/guide/editor-integration.md) | Delegating to subagents, `*.hya.md` pipelines, and Zed ACP integration |
| [Headless & Autopilot](docs/advanced/automation.md) · [Daemon & Relay](docs/advanced/daemon-and-relay.md) | `hya exec`, `hya goal`, `hya loop`, `hya server`, and encrypted `hya://` relay |
| [Profiles & Bundles](docs/advanced/profiles-and-bundles.md) · [Limits & Tuning](docs/advanced/tuning.md) | Configuration profiles, `.hyabundle` management, Code Mode, and admission tuning |
| [CLI Reference](docs/reference/cli.md) · [Configuration](docs/reference/configuration.md) | Complete CLI flags, Config v3 (`config.toml`), [tools & bundles](docs/reference/tools-and-bundles.md), and [troubleshooting](docs/reference/troubleshooting.md) |
| [Extending Hya](docs/developers/extending-overview.md) · [Bundles](docs/developers/bundles.md) · [Native ABI v3](docs/developers/native-abi.md) | Authoring `.hyabundle` packages, Rust `cdylib` bundles, [plugins](docs/developers/plugins-and-hooks.md), and [`@hya/tui-sdk`](docs/developers/tui-extensions.md) |
| [`hya.v2` Protocol & SDK](docs/developers/protocol-and-sdk.md) · [Contributing](docs/developers/contributing.md) | `/v2` HTTP+SSE+WS, gRPC, [generated API](docs/protocol/api-reference.md), architecture, and contributor guide |

---

## Development

Prerequisites: **Rust `1.100.1`** (pinned in `rust-toolchain.toml`; MSRV `1.91`, edition 2024), **Bun `1.4.2`+**, and standard C/OpenSSL build headers on Linux (`build-essential pkg-config libssl-dev`).

```sh
git clone https://github.com/chrono-foundry/hya.git
cd hya

# Install TUI dependencies and build the core binary
(cd packages/hya-tui && bun install --frozen-lockfile)
(cd packages/hya-tui-web && bun install --frozen-lockfile)
cargo build-core

# Optional: install the official bundle profile into your user registry
./target/debug/hya bundle install --profile default -y

# Launch your local build
./target/debug/hya
```

Before opening a pull request, run `python3 scripts/check-changed.py` to format, lint, and test touched components.

See **[Architecture & Contributing](docs/developers/contributing.md)** and **[AGENTS.md](AGENTS.md)** for full contributor guidelines.

---

## Status

`hya` is under active development (unified version `0.67.2`, minimum compatible backend `0.56.0` for remote/daemon connections).
