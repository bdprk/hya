# Skills, Commands & MCP

Out of the box, Hya can read and edit files, search code, browse the web, and run shell commands. When you want to teach it domain playbooks, save favorite prompts as slash shortcuts, or plug into outside services like GitHub, Linear, Slack, or Postgres, you have three lightweight options—no custom code required.

## Domain playbooks with Skills (`SKILL.md`)

A **Skill** is a folder containing a `SKILL.md` guide (plus optional reference files or helper scripts). Unlike `AGENTS.md`—which loads into every conversation—Skills stay out of the way until needed: Hya keeps only a one-line `name: description` summary in view and reads the full `SKILL.md` instructions **only when a task calls for them** (or when you invoke the skill directly).

### Automatic discovery across tools

Already have skills from Claude Code, Codex, or shared agent folders? Hya discovers them automatically in this order (first match wins):

1. `<project>/.hya/skills/<name>/SKILL.md` *(loaded when checkout trust is `all`)*
2. `~/.config/hya/skills/<name>/SKILL.md`
3. `~/.claude/skills/<name>/SKILL.md`
4. `<project>/.agents/skills/<name>/SKILL.md` *(loaded when checkout trust is `all`)*
5. `~/.codex/skills/<name>/SKILL.md`
6. `~/.agents/skills/<name>/SKILL.md`

### Browsing and invoking Skills

- **`/skills`** opens a searchable browser showing every discovered skill, where it lives on disk, and any frontmatter warnings (press **`u`** to insert a skill into your composer).
- **`/skill:<name> <request>`** tells Hya to load and follow a specific skill right away:
  ```text
  /skill:db-migrations Add an index on orders(customer_id, created_at)
  ```
- **`/reload-skills`** picks up newly added or edited `SKILL.md` files without restarting your chat.

## Reusable `/commands` in `.hya/commands/`

If you find yourself typing the same prompt several times a week—like reviewing a branch before opening a PR or summarizing changes since the last tag—turn it into a Markdown command.

Save `.hya/commands/check-pr.md` in your repo to share it with your team (requires checkout trust `all`), or `~/.config/hya/commands/check-pr.md` to use it everywhere:

```markdown
---
description: Review branch changes against main before opening a PR
---
Run `git diff main...HEAD`, check every modified file for edge cases or missing tests, and list anything to fix before merging.

Extra focus: $ARGUMENTS
```

Run `/reload-commands` if Hya is already open, then call your new shortcut from the prompt:

```text
/check-pr focus on null handling and SQL queries
```

Hya also ships everyday built-in commands like **`/init`** (drafts an `AGENTS.md` for your repo) and **`/review`** (reviews uncommitted working-tree changes).

## External tool servers with MCP

**Model Context Protocol (MCP)** connects Hya to local `stdio` tool processes and remote HTTP or SSE servers—issue trackers, database inspectors, documentation search, browser automation, and internal APIs.

Declare MCP servers under `[mcp.<name>]` in `~/.config/hya/config.toml`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

# Local stdio server
[mcp.github]
command = ["npx", "-y", "@modelcontextprotocol/server-github"]
env = { GITHUB_PERSONAL_ACCESS_TOKEN = "{env:GITHUB_TOKEN}" }
description = "GitHub repositories, issues, and pull requests"

# Remote Streamable HTTP or SSE server
[mcp.docs]
url = "https://mcp.example.com/mcp"
transport = "http"
```

Hya starts stdio MCP servers and stdio plugins in their own sessions without a controlling terminal. They cannot prompt on `/dev/tty`. For SSH-backed servers, load your key into `ssh-agent`, configure host trust ahead of time, and pass `-o BatchMode=yes` to make SSH fail immediately if it needs input.

Tools from an MCP server appear as `mcp__<server>__<tool>` (for example `mcp__github__list_issues`) and go through your normal [permission modes and `permissions.toml` rules](projects-and-permissions.md) (such as `allow = ["mcp__github__*"]`).

Model providers accept tool names of at most 64 characters. When `mcp__<server>__<tool>` is longer, Hya shows the model a stable alias that fits: `mcp__<server>__` plus the start of the tool name, then `_` and a 10-character hash of the full name, for example `mcp__demo__xxxx…xxxx_3f9a0c12be`. If the shortened tool name ends in `_`, Hya uses `-` before the hash to avoid creating another `__` namespace separator. Calls still reach the server's original tool name. Permission rules still match the original `mcp__<server>__<tool>` name, `tool_exposure` keys still use the original tool name, and `allow = ["mcp__demo__*"]` covers aliased tools too. If a server name is so long (46 characters or more) that no alias fits, or a tool name contains characters other than letters, digits, `_`, and `-`, Hya skips that tool, logs a warning, and keeps the session and the server's other tools working.

After editing `config.toml`, run `hya server restart` so the daemon picks up new server entries.

### Managing servers live with `/mcp`

Run **`/mcp`** inside Hya to see every configured server and its connection health:

- Press **`Enter`** on a server to browse every tool it exposes.
- Press **`c`** to connect or **`x`** to disconnect a server on the fly.
- Press **`a`** when a remote MCP server asks for browser OAuth sign-in.

### Keeping big MCP catalogs lean with Code Mode

Connecting several large MCP servers can easily add dozens of tool schemas to every model turn. If you enable **Code Mode** (`tools.code.mode = "with_tools"` in `config.toml`), Hya keeps `exposure = "code"` MCP tools out of the raw prompt header and instead lets the agent search and call them in parallel from sandboxed TypeScript scripts—saving context tokens and round-trips.

See [Profiles, Bundles & Code Mode](../advanced/profiles-and-bundles.md) for Code Mode setup, [Authoring Skills, Commands & Workflows](../developers/authoring-skills-and-workflows.md) to write your own `SKILL.md` packages, and the [Configuration Reference](../reference/configuration.md) for all `[mcp.<name>]` options.
