# Context, Memory & AGENTS.md

Every model has a finite context window—the working desk shown in your status bar as `ctx ━━─── 42%`. Hya keeps long sessions fast and accurate with three simple tools: **`AGENTS.md`** for permanent repo knowledge, the **`todo`** list for active task state, and **automatic compaction** when the window reaches 80%.

## What goes into the system prompt

Hya sends these sources as separate system-level blocks, in order:

1. Hya's built-in kernel tool rules.
2. The agent's configured system prompt, if set.
3. Per-session instructions supplied by a client, if set. See [Editor Integration](editor-integration.md#adding-instructions-to-a-session) for an example.
4. The recorded initial context: the session environment and any loaded `AGENTS.md` files.

## Teaching Hya your repo conventions (`AGENTS.md`)

Instead of repeating build commands, folder boundaries, and style rules in every new chat, drop an **`AGENTS.md`** file in your repository.

When a session starts, Hya walks from your personal config down to your workspace and merges every `AGENTS.md` it finds (general rules first, repo-specific rules last):

1. **`~/.config/hya/AGENTS.md`** — your personal preferences across every project.
2. **Parent folders** — any `AGENTS.md` in directories above your repo.
3. **`<project-root>/AGENTS.md`** — loaded from every root in your active [Project](projects-and-permissions.md).

### Writing an effective `AGENTS.md`

Keep `AGENTS.md` short and concrete (50–150 lines works best), focusing on things Hya would otherwise have to discover by trial and error:

```markdown
# Build & Checks
- Typecheck & lint: `bun run check`
- Run tests for one package: `cargo test -p billing`

# Conventions
- Keep API request/response schemas in `crates/api-types/`.
- Never edit committed SQL migrations; add a new numbered migration instead.
```

- **Draft one automatically:** Run **`/init`** inside Hya—it inspects your repo layout, scripts, and toolchains and proposes a starter `AGENTS.md`.
- **Check what loaded:** Glance at the `[Context]` banner at the top of a session, or run **`/resources`**.
- **Refresh after edits:** Hya snapshots `AGENTS.md` on the first turn of a session so provider prompt caches stay warm and inexpensive. If you edit `AGENTS.md` mid-chat, run **`/reload-context`** to apply your updates on the next turn.

| Where to put it | Loaded when? | Best for |
| --- | --- | --- |
| `AGENTS.md` | Every session in that folder | Build/test commands, repo layout, hard safety invariants |
| [`SKILL.md`](skills-commands-and-mcp.md) | On demand when relevant | Detailed playbooks (migrations, release steps, API checklists) |
| [`.hya/commands/*.md`](skills-commands-and-mcp.md) | Only when you type `/name` | Repeatable task prompts like `/check-pr` |

## Tracking multi-step work with `todo`

Whenever a task spans more than a couple of edits, Hya maintains a structured **`todo`** checklist (`pending`, `in_progress`, `completed`). You can watch progress live above the prompt in `dock` mode, in the `Todos` sidebar pane in `workspace` mode, or anytime via **`/todos`**.

Because the todo list lives in durable session state rather than getting buried in chat scrollback, Hya always knows which steps are finished and what comes next—even hours into a large refactor.

## Automatic compaction at 80%

On routes that replay encrypted reasoning, the default `auto` accounting uses the
provider's known reasoning token total once per assistant message. This avoids
folding a turn early because its encrypted representation is large. Hya still
counts visible metadata and tool results and sends the original reasoning items.
Without a usable total, or with `token_accounting = "estimate"`, the local estimate
includes the encrypted payload.

You don't need to throw away a session when the `ctx` bar fills up. Whenever a conversation exceeds **80% of the effective context budget** (capped at 400K tokens by default so turns stay responsive and affordable), Hya automatically frees space in three steps, starting with the lightest touch:

1. **Shelve old tool outputs:** Large file reads and test logs from earlier turns move into local `artifact://` storage and leave behind a short reference line. Your chat screen still shows the full output, and if Hya ever needs the exact lines again, it can read that `artifact://` link on demand. Often this alone brings context usage right back down.
2. **Provider-native folding:** If usage is still above 80% and your provider supports native context folding (such as OpenAI Responses or Grok Build), Hya lets the provider fold older turns seamlessly.
3. **Structured summary + verbatim memory:** Otherwise, Hya folds completed work and touched file paths into a structured summary while **keeping your most recent prompts and the active `todo` list verbatim**—so your goals and constraints never drift. Hya keeps the newest prompts that fit within the user-message section's 48,000-character limit, which includes headings, separators, and the omission notice. A prompt longer than 8,000 characters keeps its start and end. Every raw message and tool call remains saved in your local session log.

With `token_accounting = "auto"` or `"provider"`, Hya keeps the latest provider
measurement for the active context when it checks whether shelving freed enough
space. It subtracts the estimated reduction in transcript size. A status update
alone frees no space. A fold starts a new context and clears the old measurement.
The `"estimate"` mode uses local counts throughout.

The TUI status area shows **Compacting context…** while automatic or manual compaction runs.

## Refused replies leave model context

When a model refuses to answer, the turn ends with a refusal notice instead of an error. Hya then leaves that whole turn out of what it sends to the model next: your refused prompt, the refusal text, and any tool calls from that turn. Later prompts start from the conversation as it was before the refused turn, so one refusal does not keep steering the replies that follow.

The refused exchange stays in your transcript and in the session log. It is only excluded from model context, and compaction leaves it out of the summary and of the kept prompts in the same way. A tool call the model requested in the refused round does not run; it is closed with `not run: the model refused` (code `REFUSED`).

## Manual `/compact`

Wrapping up one milestone and starting a related follow-up in the same chat? You can tidy the context window anytime without waiting for the 80% threshold:

- **`/compact`** (alias **`/summarize`**) folds earlier turns immediately while keeping your prompts, active todos, and recent context intact. The TUI refreshes the transcript when the command finishes.
- **`/new`** starts a clean slate when you are switching to a completely unrelated topic.

### Optional context tuning

Most users never need to change the defaults, but you can adjust how Hya measures tokens or raise/disable the 400K auto-compaction ceiling in `~/.config/hya/config.toml`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[context]
token_accounting = "auto"
compact_max_context = 400000
```

Set `compact_max_context = 0` to use a 1M-token model's full raw window before compacting. You can also choose how many recent steps keep their full inline tool outputs in `~/.config/hya/bundles/hya/compaction.toml`:

```toml
[compaction]
keep_recent = 6
```

For deeper runtime and cache tuning, see [Concurrency, Limits & Diagnostics](../advanced/tuning.md) and the [Configuration Reference](../reference/configuration.md).
