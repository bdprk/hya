# Editor Integration (ACP)

Prefer working inside **Zed** or another editor that speaks the [Agent Client Protocol (ACP v1)](https://agentclientprotocol.com/protocol/v1/overview)? Your editor can launch `hya acp` automatically—no plugins to compile and no separate API keys to maintain.

Behind the scenes, `hya acp` connects straight to your local Hya background server (starting it on demand). That means your editor, terminal TUI, and browser WebUI all share the exact same sessions, model credentials, and `permissions.toml` rules.

## Additional workspace roots

ACP advertises `sessionCapabilities.additionalDirectories`. On `session/new`, `session/load`, or `session/resume`, pass an `additionalDirectories` array of absolute paths to existing, trusted directories. Paths must not contain a `..` component. A rejected root returns ACP error `-32602` without creating or attaching a session.

On load and resume, use the session's original `cwd` and send the full list again: omitting it or sending `[]` clears the saved roots. A different `cwd` returns `-32602` without changing the session. Forking copies the source session's saved roots that still validate. A root that is gone, was replaced by a symlink, or is no longer trusted is dropped, and the fork still succeeds. `session/list` reports only the saved session roots in `additionalDirectories`. Project roots remain active for every session in the Project and are not included in that field.

## Connect Zed

Open `~/.config/zed/settings.json` and add `hya` under `agent_servers`:

```json
{
  "agent_servers": {
    "hya": {
      "type": "custom",
      "command": "hya",
      "args": ["acp"]
    }
  }
}
```

Open any project folder in Zed, open the Agent panel, select **hya**, and start chatting.

Want a separate entry pinned to a specific starting model? Pass `--model` before `acp`:

```json
{
  "agent_servers": {
    "hya-opus": {
      "type": "custom",
      "command": "hya",
      "args": ["--model", "anthropic/claude-opus-4-6", "acp"]
    }
  }
}
```

## Sign in from your editor

If your editor supports ACP terminal sign-in, Hya offers **Sign in to `<provider>`** for each configured provider without usable credentials. The editor opens a terminal and appends `--login <PROVIDER>` to its configured Hya command. Follow the API-key prompt or the provider's default OAuth flow. The sign-in process exits when finished; it does not start an ACP server.

If your editor does not offer terminal sign-in, run [`hya auth login <PROVIDER>`](../reference/cli.md#hya-auth) yourself. Hya does not offer editor logout: credentials are shared with the TUI and other clients of the daemon, so editor logout would sign those clients out too. Use `hya auth logout <PROVIDER>` to sign out of a specific provider.

## Connecting ACP orchestrators (Paseo, T3 Code)

Desktop orchestrators connect via `hya acp` the same way, and often open short-lived background sessions to generate thread titles, branch names, or commit messages. Give metadata generation its own `--temp` entry so throwaway threads clean themselves up automatically without cluttering `/sessions`:

- **T3 Code:** Under **Settings → Providers → Add provider → Local ACP command**, add `hya` with argument `acp` for coding threads, plus a second entry (`hya` with arguments `acp` and `--temp`) selected as your **Text generation model**.
- **Paseo:** Add `"hya": { "extends": "acp", "command": ["hya", "acp"] }` for regular sessions, and `"hya-temp": { "extends": "acp", "label": "hya (temp)", "command": ["hya", "acp", "--temp"] }` under `agents.metadataGeneration.providers`.

## What works inside the editor

- **Shared session history:** Your editor's history menu lists Hya sessions from the current folder. Reopen a chat to replay its transcript, reasoning, tool calls, and todo plan—or start a task in Zed and pick it up in your terminal with `hya -c`. Clients that expose renaming and archiving can change the shared session title or hide a session from the default list without deleting it.
- **Live streaming & inline diffs:** Replies, reasoning thoughts, tool calls, file edit diffs, todo checklist updates, and context-window usage stream live as Hya works.
- **Mode, model & effort menus:** Switch permission modes (`default`, `accept_edits`, `plan`, `dont_ask`, `bypass`), active models, and reasoning effort levels right from the editor's dropdowns.
- **Files, screenshots, `/commands` & MCP:** Mention files, paste or drop images, run Hya `/commands` and [Skills](skills-commands-and-mcp.md) from the editor's slash menu, and bring along any stdio or HTTP/SSE MCP servers configured in your editor.

The built-in `/help`, `/model`, `/clear`, and `/sessions` commands work only in the TUI. ACP hides them from the slash menu and rejects them before sending a prompt to the model. Use the editor's model and session menus instead. Project and user commands with the same names still work.

### Context compaction

Hya compacts context automatically as it fills up. Run `/compact` to request it
immediately. If the client advertises `session.compaction`, Hya sends
`compaction_update` notifications: `in_progress` when compaction starts,
`completed` with the saved summary when it folds context, `cancelled` if there
was nothing to fold or the turn was cancelled, and `failed` with an `error` if
compaction is interrupted by an error. Loading a saved session replays only
completed compactions. Hya sends no compaction updates to clients without this
capability.

### Adding instructions to a session

ACP clients can pass `systemPrompt` to `session/new`, `session/load`, or
`session/resume`. Hya supports `append` only, for example:

```json
{
  "mode": "append",
  "content": [{ "type": "text", "text": "Explain the tests you run." }]
}
```

Hya joins the text blocks with blank lines and puts the result in its own
system-level block after the kernel tool rules and the agent's configured
prompt, before the recorded environment and `AGENTS.md` context. `override`
is not supported; the kernel rules and agent prompt remain in place.

Loading or resuming without `systemPrompt` keeps the saved instructions.
Supplying different text replaces that block on the next turn, without changing
the other blocks. `session/fork` copies the saved instructions unless the
client supplies a replacement for the fork. Subagents do not inherit them.
The TUI's `/status` shows the instructions' byte length and a preview of
their first line, but does not edit them.

Requests with empty content, non-text blocks, an unsupported mode, or joined
text over 64 KiB (UTF-8, including separators) fail with `-32602` without
creating, loading, or resuming a session.

### Answering the agent's questions

When your ACP client advertises `elicitation.form` during initialization, Hya sends
one `elicitation/create` form per request, even when the agent asks several questions
at once. The form supports free text, single-choice and multi-select questions,
and a separate custom text field when the agent allows another answer. Hya trims
custom text before using it. Blank custom fields leave selected choices in place.

Form fields use zero-based keys such as `q0` and `q0_other`. Clients that
recognize the `_other` suffix can show the text input alongside the choices.
Hya also accepts the legacy `q0_custom` key in responses. For batches of
11 or more questions, Hya pads the indices to keep each question beside its
custom field. An 11-question batch starts with `q00` and `q00_other`.

Clients without form support receive one `session/request_permission` chooser per
single-choice question. The chooser offers the declared options and a Cancel
button. Cancel dismisses the whole request. If any question in a request needs
free text or multi-select, the tool reports that the client needs `elicitation.form`.
Use a form-capable client to answer those questions, such as Paseo with
`@getpaseo/plugin` 0.18.2 or later.

### Approving tool calls in the editor

Hya executes reads, edits, and shell commands inside its daemon and applies your [Project boundaries](projects-and-permissions.md). The daemon records `/undo` snapshots for structured edits such as `write` and `edit`. Files changed only by shell commands stay as they are after `/undo`. Permission prompts appear in your editor panel, and Hya groups calls that share a pattern into a single prompt.

| Editor choice | What it approves |
| --- | --- |
| **Allow for this step** | The current batch of matching tool calls |
| **Allow for this turn** | Matching calls for the rest of the current turn |
| **Allow for this session** | Matching calls for this session (revoke anytime in `/rules`) |
| **Always allow** | Saves a permanent rule in `permissions.toml` (when offered) |
| **Deny** | Rejects the tool call or group |

### Context usage and estimated cost

Hya includes the cumulative session cost in ACP `usage_update.cost` as
`{ "amount": ..., "currency": "USD" }` when it has priced usage. The total
includes subagents at any depth. If only some calls have a known price, the
amount covers only those calls; ACP has no separate partial marker. If no calls
have a known price, Hya omits `cost`. These are estimates based on the prices
resolved when the usage was recorded, not a provider invoice. See
[model pricing configuration](../reference/configuration.md).

### How editor sessions behave

- **Streaming and replay.** Each assistant text or thought block has a stable `messageId` across streaming and `session/load`. Append chunks with the same ID to that block and display new blocks in arrival order so progress reports stay beside the relevant tool calls. User input and its attachments share one `messageId`.
- **Unused chats leave zero clutter:** Opening the Agent panel without sending a message creates a temporary placeholder that disappears automatically when closed.
- **Closing a tab is safe:** Closing an editor tab cancels any active turn and stops session-scoped stdio MCP servers, while leaving your background server and saved conversation intact.
- If an editor MCP server reports a rate limit (`-32010`) during `tools/list`, Hya logs a warning and opens the session without that server's tools. Other servers remain available. Reopen the session after the limit clears to retry discovery.
- **Concurrent prompts wait cleanly:** If you send a message from Zed while the same session is finishing a turn in your terminal, `hya acp` waits a moment and runs your prompt next in line.
- **Survives `hya update` and `hya server restart`:** Both replace the background daemon with one on a new port. A running `hya acp` follows it on the next request (or starts a daemon, as at launch, if none is running), open sessions keep receiving updates, and the next prompt reattaches the session's editor MCP servers—no editor or orchestrator restart needed. A prompt that was running when the daemon stopped ends with an error; send the next one to continue. The `hya acp` process itself keeps the version it started with until the editor relaunches it.

## ACP capabilities for client authors

Hya advertises the following capabilities in `initialize`. Whether they appear as
controls in your editor depends on your ACP client.

| Capability | Methods and behavior |
| --- | --- |
| `sessionCapabilities.systemPrompt` | [Append system-level instructions](#adding-instructions-to-a-session) on `session/new`, `session/load`, or `session/resume`. Hya advertises `{}` with no `mode.override`. |
| `sessionCapabilities.title` | `session/set_title` takes `sessionId` and `title`, and returns the stored `title`. The change is shared with the TUI, appears in `session/list`, and is sent as a `session_info_update` in `session/update`. |
| `sessionCapabilities.archive` (unstable) | `session/archive` and `session/unarchive` take `sessionId` and toggle whether the session is archived. `session/list` reports each result's `archived` flag. Set `archived` to `"exclude"` (the default), `"include"` (both), or `"only"` (archived sessions only). |
| `sessionCapabilities.status` (unstable) | `session/status` takes `sessionId` and returns `status: "open"` if the session is attached in this `hya acp` process, or `status: "saved"` if the daemon knows it but it is not attached here. An unknown ID returns `-32002` with the `sessionId`. The lookup does not attach or modify the session. |
| `sessionCapabilities.options` (unstable) | `session/options` takes an absolute `cwd` and optional `sessionId` and returns `configOptions` without creating, loading, or changing a session. Omit `sessionId` to preview options for a new session. Hya advertises this capability only when the running daemon supports it; a daemon started by an older Hya answers `-32601` until you run `hya server restart`. |
| `agentCapabilities.auth.status` | `auth/status` returns `state` and may include `accounts`, a display-only list of saved accounts with no keys or tokens. Hya checks again on `session/new` and after `auth_required` failures, sending `auth/status_update` if the reported status changes. |

Auth state is `authenticated` if a usable model has credentials, `not_required`
if usable models exist and none require credentials (for example, with
`hya --model hya/offline acp`), or `unauthenticated` if no models are usable.

Hya also adapts to these client capabilities:

| Client capability | Behavior |
| --- | --- |
| `auth.terminal` | `initialize` returns `authMethods` with one `terminal` method for each provider declared in `models.toml` that lacks a usable credential. Its `id` is `login:<provider>`, its `name` is `Sign in to <provider>`, and its `args` are `["--login", "<provider>"]`. Providers that need no credential are not listed, including the local runtimes `ollama` and `lmstudio`. Without this capability, `authMethods` is empty. |
| `plan` | The todo list is sent as `plan_update` with `plan.type` set to `"items"`. `plan.planId` is the session ID, so it stays the same for the whole session. Clearing the list sends `plan_removed` with that `planId`. Clients without this capability receive whole `plan` updates, with empty `entries` after the list is cleared. |

Hya advertises no `agent` sign-in method, so `authenticate` returns `-32602` for
every `methodId`.

Subagent child sessions are not available over ACP. `session/list` leaves them
out, and `session/cancel` for a child session ID is ignored. These methods
return `-32602` for a child session ID and leave the session unchanged:
`session/load`, `session/resume`, `session/fork`, `session/prompt`,
`session/close`, `session/delete`, `session/set_mode`,
`session/set_config_option`, `session/set_title`, `session/archive`, and
`session/unarchive`.

When two editors share a session, each receives the other editor's prompts,
replies, and tool calls through `session/update`. If `session/load` replays a
tool call as `in_progress`, the editor receives a `tool_call_update` with the
same `toolCallId` when the call finishes.

A pending `session/request_permission` or `elicitation/create` request can be
resolved outside the editor, for example when the question is answered in the
TUI or the turn stops. Hya then sends `$/cancel_request` with the `requestId`
of that request. Hya ignores a response that arrives afterwards, so the
recorded decision does not change.

Clients can also set initial options in `session/new`, `session/load`,
`session/resume`, and `session/fork`. Use the IDs and values returned by
`session/options` to populate the `configOptions` request array. After it sets
up the session, Hya applies the entries in order, like
`session/set_config_option`, and then returns the resulting `configOptions`. A
malformed entry or a duplicate `configId` returns `-32602` and changes nothing.
For example, if these values are offered, a `session/new` request can send:

```json
{
  "cwd": "/home/alex/project",
  "mcpServers": [],
  "configOptions": [
    { "configId": "mode", "type": "select", "value": "plan" },
    { "configId": "model", "type": "select", "value": "hya/offline" }
  ]
}
```

If the model refuses to answer, `session/prompt` succeeds with
`stopReason: "refusal"` rather than a JSON-RPC error. For built-in
OpenAI-compatible Chat Completions, Hya maps `finish_reason: "content_filter"`
to a refusal and streams any `delta.refusal` text as assistant reply text.
The TUI shows `Ready · the model refused to answer` and marks the reply with
a refusal notice.

As ACP defines `refusal`, the refused prompt and everything after it in that
turn are not part of the next prompt: Hya leaves the turn out of later model
requests. An editor may remove that turn from its thread to match, as Zed
does. The turn stays in Hya's own transcript; see
[Refused replies leave model context](context-and-memory.md#refused-replies-leave-model-context).

The `session/prompt` response can include `usage` (an unstable ACP field). It
reports counts for that turn, not the whole conversation: `inputTokens`,
`outputTokens`, `thoughtTokens`, `cachedReadTokens`, and `cachedWriteTokens`.
`outputTokens` counts all generated tokens and already includes `thoughtTokens`.
`totalTokens` is `inputTokens + cachedReadTokens + cachedWriteTokens + outputTokens`.
Unstable ACP interfaces may change upstream.

### Provider errors and retries

When the model provider rejects a request (for example HTTP 400 for
insufficient credits), the prompt ends with JSON-RPC error `-32011` and
`data.code` `provider_error`; the message carries the provider's error text.
Transient failures, such as a refused connection or a 5xx response, are retried
for up to about six minutes. If your client advertises
`sessionCapabilities.notices`, each retry sends a `notice` session update with
severity `warning`, a title such as `Model request failed; retrying in 10s
(attempt 2 of 8)`, and the provider error as its description. Cancel the prompt
to stop retrying.

### Background work and the end of a prompt

If a turn is already running when you submit a prompt, ACP retries while it
runs. If that turn is waiting for a permission or question, ACP returns
`-32010` (session busy) without submitting your prompt. This can happen after
reconnecting or when a service wakes the session. Answer the request in the
original client or open the same session in the Hya TUI, then retry your prompt.

A turn can leave work running after the model's last reply: a finite
[background job](../reference/tools-and-bundles.md#background-jobs) (`bash` with
`background: true`), or subagents. When that work finishes, hya runs a wake-up
turn in the same session to report it. `session/prompt` stays open until this is
all done:

- The editor receives the wake-up turns' replies, tool calls, and permission
  requests as ordinary `session/update` notifications of the same prompt.
- `session/prompt` returns `end_turn` only after the last of those turns. Its
  `stopReason` comes from that turn, and `usage` includes it.
- Jobs started with `service: true` are not waited for.
- While the prompt is open, the session is busy, so another client cannot start
  a turn in it.
- Jobs end the prompt as soon as their notice has been delivered. Subagents
  end it as soon as the multi-agent supervisor reports that it owes the lead
  no wake-up turn: no member runs or owes a turn, no mail or report is on its
  way, and the team's synthesis turn has run. A slow step between a child's
  end and the lead's wake-up, such as writing the child's handoff, still
  belongs to the prompt. Older jobs and idle subagents from earlier prompts
  add no wait.
- With `hya/multi-agent` older than 0.2.6, which does not report this, the
  prompt stays open for about half a second after the last turn or message in
  the session's subagent tree when it created or ran subagents. A wake-up
  turn that starts later than that is not part of the prompt.
- `session/cancel` ends the prompt with `cancelled`, even if the model has
  already replied and only background work remains. It stops the session's
  finite jobs, which then send no completion notice, stops subagent turns, and
  cancels session service work such as title generation.
- As in the TUI, the next prompt resumes the subagent work a cancel stopped.
  That prompt then stays open until this work has finished and been reported.

A daemon started by an older hya does not support this. With such a daemon, the
prompt ends with the model's reply, as before, and the later report is only
visible in the TUI. Run `hya server restart` to upgrade the daemon.

## Quick troubleshooting

| Symptom | Fix |
| --- | --- |
| **Edits in an open tab aren't seen by Hya** | Save the buffer first (`Cmd+S` / `Ctrl+S`)—Hya reads files on disk through its daemon rather than unsaved editor memory. |
| **`hya: command not found` on launch** | Desktop GUI apps sometimes miss `~/.local/bin` in `PATH`. Run `which hya` in a terminal and put the full path (e.g. `"/home/alex/.local/bin/hya"`) in `"command"`. |
| **A new chat fails with ``MCP server `<name>` failed during <phase>``** | One of the MCP servers your editor passes could not start, so Hya refuses to open the session (JSON-RPC error `-32012`). The message names the server and the step that failed: `connect`, `initialize`, or `tools/list`. Start the server by hand, or remove it from the editor's MCP settings. Malformed MCP settings, such as a relative stdio command, still fail with `-32602 Invalid params`. |
| **Empty model dropdown or `auth_required`** | Configure a provider once via `hya provider add`, `hya auth login`, or `/key` in `hya` ([Models, Providers & Auth](models-and-auth.md))—or test offline with `"args": ["--model", "hya/offline", "acp"]`. |
| **Strange errors right after `hya update`** | Run `hya server restart` once so any already-running background daemon upgrades to match your new `hya` binary. |
| **Need access to a sibling repository** | Add the second folder as a root on your Project via `/project` in `hya` (or `additional_directories` in `permissions.toml`). |

For background server logs, custom ports, and environment variables, see [Background Server & Remote Relay](../advanced/daemon-and-relay.md) and [Troubleshooting, Paths & Environment](../reference/troubleshooting.md).
