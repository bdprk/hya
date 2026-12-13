# Built-in Tools, Agents & Bundles

Lookup tables for every core tool, bundle-provided tool, built-in agent role, official Registry v2 profile, and optional `hya-extra/*` package.

---

## Core `hya-bare` tools & Code Mode

These tools live in the core runtime and are available even under `hya --bare` (`profile = "bare"`).

| Tool | Default permission | What it does |
| --- | --- | --- |
| `read` | Allow *(inside Project)* | Paged UTF-8 file and directory reader (`path`, optional `offset` >= `1`, `limit`, 50 KiB page cap), image reader (`png`, `jpeg`, `gif`, `webp`), and URI scheme reader (`artifact://`, `skill://`, `local://`, `channel://`). |
| `write` | Ask | Create or overwrite a file on disk, `local://<name>`, or a writable custom URI scheme. |
| `edit` | Ask | Exact text replacement on an existing file (the optional `hya/hashline` bundle upgrades this to `LINE#HASH` anchor edits in full mode). |
| `bash` | Ask *(alias `shell`)* | Run a shell command (`command`, optional `cwd`, `timeout`, `background`, `service`, `tty`, `notify`), enforcing output caps and `--time-budget` supervision. With `background: true` it starts a background job and returns at once. Use `service: true` to keep it running after headless exit. |
| `job` | Allow; Ask for `input` | List, wait for, stop, or type into the session's background jobs (`op`: `list`, `wait`, `stop`, `input`; optional `ids`, `timeout`, `text`). `list` identifies services. |
| `grep` | Allow | Bounded regex or literal search across permitted files (`pattern`, optional `path`, `glob`, `literal`, `ignoreCase`, `context` `0..=5`, `limit` `1..=200`). |
| `todo` | Allow | Update the session's ordered checklist (`pending`, `in_progress`, `completed`, `blocked`). Kernel-exclusive; cannot be overridden. |
| `rewrite` | Allow | Fold earlier steps of the current turn behind a clean summary marker while keeping user messages and todos. Kernel-exclusive; cannot be overridden. |
| `skill` | Allow | Load the full Markdown instructions of a discovered or bundled `SKILL.md` by name. |
| `code-mode__run` | Ask *(opt-in)* | Run a traced async TypeScript program calling `tools.*` (`searchTools()`, `describeTool()`, and `agent()` / `agents.run` when `task` is available). Enable via `[tools.code]` in [Configuration Reference](configuration.md#toolscode-and-toolscodejudge). |

The `read` tool pages UTF-8 regular files under `local://` and `artifact://` using
`offset` and `limit`. URI query projections such as `?head=10` require a source file
of at most 16 MiB (16,777,216 bytes). The same source-file limit applies to both
schemes in the native bundle `ReadUri` RPC. When URI resolution reads artifact
metadata, its file must also be regular and at most 16 MiB. A symlinked `.hya` or
`.hya/tool-output` directory disables `artifact://` handles. Large tool results
still show a shortened excerpt, with no full-output handle.

Within one assistant message, shell commands can overlap each other, reads,
file creation and built-in `edit` calls without post-write normalizers.
When a normalizer is registered, Hya finishes the edit and its file snapshot
before starting a later shell command. A normalizer can restore the original
contents, so undo needs to distinguish the edit from any subsequent shell write.
Hya also runs `write` on existing files and tools that declare direct local
writes separately from shell commands.
Hya orders conflicting declared targets, including reads after writes to the same file.
It does not infer paths from shell command text. Submit dependent commands in separate
steps, for example finishing an edit before building the edited file. Exclusive calls,
unresolved effects and session-control calls run alone in their batch. Other sessions
schedule their own calls independently. Nested calls
from one Code Mode program or native tool call follow the same dependency rules.

A background job can continue after its shell call returns. If a post-write
normalizer rewrites an existing file while a job is running in that session,
Hya cannot tell which writer produced the final contents. In this case
`/undo` reports the file as skipped and leaves it unchanged, even if the
same undo also covers an earlier edit to that file. Wait for the job to
finish before editing to avoid that ambiguity.

`/undo` records structured file edits. Files changed only by foreground or background
shell commands stay as they are when you undo a turn. Workspace watches can report
shell changes before the next model round. Linux uses inotify and macOS uses
kqueue. Both take an initial inventory, then reconcile changed paths per session.
Nested tools can compare the opaque workspace state before and after a call.
If the workspace cannot be watched, Hya checks known file timestamps and sizes
and returns no state token. On macOS, files beyond the descriptor budget are
checked by metadata during reconciliation.

An enabled native bundle exporting the [workspace driver](../developers/native-abi.md#workspace-revisions-and-restore)
extends `/undo` and `/redo` to its workspace, including any shell changes the
driver captured. No command changes are needed. Local edits still use the built-in
file snapshots. The response's file list covers local paths only. When the
driver has already restored a file to its saved state, Hya reports success even
if the local redo snapshot exceeded the size limit. In that case redo relies
on the driver. Keep the same
bundle and backing store available for the turns you want to restore. If the
driver refuses a restore, the transcript remains in place. Earlier turns without
driver checkpoints keep their original local restore behavior.

The built-in `bash` tool defaults to a 120-second timeout. To allow a longer command, pass
`timeout` explicitly in seconds (an integer from 1 to 86,400), for example
`{"command":"cargo test","timeout":600}`. When the timeout expires, Bash kills the
command's process group, closes the capture pipe, and returns the stdout and stderr
captured so far with a timeout message. In tool results, `exit_code` is `null`,
`timed_out` contains the explanation, and `metadata.timedOut` is `true`. Results
up to 12,000 bytes stay in memory. Larger results show the first 4,000 and last 8,000
bytes with an omitted-byte count and a path to the full output in
`.hya/tool-output/`. Bash removes these output files after 7 days. If `.hya` or
`.hya/tool-output` is a symlink, Bash writes nothing through it: the full output
stays in an owner-only (`0700` directory, `0600` file) temporary file in the OS
temporary directory, and `metadata.outputPath` points there. Bash does not remove
that file; the 7-day cleanup covers only `.hya/tool-output/`.

Foreground Bash captures stdout and stderr through a pipe and saves at most 64 MiB
(67,108,864 bytes). If output exceeds the cap, Bash stops the running command's
process group and closes the pipe. On Linux and macOS, when output exceeds the cap, on timeout,
or on cancellation, Bash also signals pipe holders identified as descendants of
this call. Closing the pipe cuts off output even from processes whose descriptors
Bash cannot inspect. The cap notice appears in `status` and at the start of `output`.
If the shell already exited, the result keeps its exit code. Otherwise a
capture stop returns `exit_code: null`.

When the shell exits, Bash returns the result after collecting buffered output.
It discards subsequent descendant output until the pipe closes or the combined
output exceeds the cap. At that point Bash closes the pipe and, on Linux and macOS,
signals scoped holders individually. On Linux and macOS, if the call leaves tool processes
running, Bash appends a warning that they stop when hya exits. Start persistent
processes with `background: true, service: true`.
The headless [run time budget](../advanced/automation.md#1-one-shot-scripting--ci-hya-exec-and-hya--p)
can shorten the effective timeout.

### Background jobs

Use `bash` with `background: true` for long builds, test runs, and services. For a finite
job, use a call such as `{"command":"npm test","background":true}`. The call returns at once with
the job id in `job_id` and in `metadata.jobId`, the process group in `metadata.pgid`, and the
output file in `metadata.logPath`. The command's stdout and stderr go to
`.hya/jobs/<id>.log` in the session's working directory, so `read` and `grep` can open it.
If `.hya` or `.hya/jobs` is a symlink, Bash writes nothing through it: the log goes to an
owner-only (`0700` directory, `0600` file) temporary file in the OS temporary directory,
which Bash does not remove, and `metadata.logPath` points there.
The environment variable `HYA_JOB_ID` holds the job id.

- **Finite jobs.** A finite job stops when it exits, the model stops it, its explicit
  `timeout` passes, or the run's time budget expires. A finite job started by a subagent
  stops when that subagent's turn ends. After the lead's last turn, `hya exec` waits for its
  finite jobs and delivers completion notices as new turns. With `--time-budget` it stops
  waiting when the final window begins and stops any remaining finite jobs at exit.
- **Services.** Use `{"command":"npm run dev","background":true,"service":true}` for a
  server or watcher that must stay running after `hya exec` exits. A service starts in
  its own process session, can survive a subagent's turn, and is exempt from the run's
  time budget and headless exit cleanup. `service: true` requires `background: true`
  and rejects `tty: true` and `timeout`. Bash reports the flag as `metadata.service`.
  Check readiness in a separate foreground call, for example by curling the server's port.
- **Managed jobs.** A session can have up to 16 running jobs. Session archive and
  graceful `hya server` shutdown stop all tracked jobs, including services. While hya
  supervises a service, `job` can list, wait for, and stop it.
- **Output notices (`notify`).** `{"command":"npm run dev","background":true,"notify":"ready|error"}`
  watches the job's output while it runs. Each output line that matches the regex
  ([Rust `regex` syntax](https://docs.rs/regex/latest/regex/#syntax)) is delivered to the model
  as a notice, the same way as a completion notice: appended to the next tool result during a
  turn, or as the prompt of a new turn when the main session is idle. Matches that arrive
  close together are delivered in one notice. A notice holds at most 50 lines, each cut to
  500 characters, and counts the rest. `notify` and `tty` need `background: true`.
- **Terminal jobs (`tty`).** `{"command":"python3 -i","background":true,"tty":true}` runs the
  job in a pseudo-terminal (40 rows, 160 columns, `TERM=dumb`). The terminal is the job's
  stdin, stdout, stderr, and controlling terminal, and its output, including the echo of
  typed input, goes to the job's output file. Without `tty`, a job's stdin is empty.
- **Completion notice.** When a job ends on its own, the model gets one notice with the
  job id, the exit code, the runtime, the output file, and the last 20 lines of output. If the
  session is in a turn, the notice is appended to the next tool result. If the session is idle,
  Hya starts a turn with the notice as its prompt, for the main session only. A job that was
  stopped on request sends no notice.
- **`job` tool.** `{"op":"list"}` shows every job of the session with its status, runtime,
  service tag, and output file. `{"op":"wait","ids":["j1a2b3c"],"timeout":600}` blocks until
  one of the jobs finishes or the timeout elapses. Without `ids` it watches running finite
  jobs, running services with a `notify` pattern, and jobs with pending notices. Explicit
  ids can include any of the session's jobs. The default wait is 300 seconds (at most
  3,600), and the run's time budget can shorten it.
  `{"op":"stop","ids":["j1a2b3c"]}` kills the jobs' process groups. `wait` also returns
  when a watched job prints a line that matches its `notify` regex.
  `{"op":"input","ids":["j1a2b3c"],"text":"print(1 + 1)\n"}` writes `text` to the terminal
  of one running `tty` job; include `\n` to press Enter and `\u0003` to send Ctrl-C. It
  returns the output that follows, once the output has been quiet for 0.5 seconds or after
  `timeout` seconds (default 2), at most the last 16,000 bytes. Typed text can run commands,
  so `input` goes through the same permission check as a `bash` command, with `text` as the
  command. `job` reaches only the jobs of the calling session.
- **Durable record.** Each job is recorded in the session log as `job_started`,
  `job_finished`, and `job_notified` events. `SessionInfo.jobs` in the `hya.v2` API lists
  them, and the session stream sends a `jobUpdated` event for each change. A job's exit
  `status` is `exited`, `stopped`, `timed_out`, `budget`, `shutdown`, or `lost`.
  `BackgroundJob.tty`, `BackgroundJob.notify`, and `BackgroundJob.service` record how the
  job was started. For a service that survives headless exit the final event can be
  `job_started`. If another hya process resumes the session, it marks previously running
  jobs `lost`, meaning the process that supervised them is gone.
- **TUI.** The default status bar shows how many background jobs are running (the `jobs`
  segment), and `/jobs` lists the session's jobs, tagging services, terminal jobs, and
  `notify` patterns.

### When the hya process dies

On Linux and macOS, foreground commands and finite background jobs are cleaned up when the hya
process that runs them exits (`hya server`, or `hya exec` and `hya -p` when no server owns
the database), even after `kill -9`, the OOM killer, or a crash. This includes processes
that left the process group with `setsid` or a double fork.

These tool processes carry `HYA_TOOL_OWNER=<pid namespace>:<pid>:<start time>`,
which identifies the owning hya process. Linux uses the PID namespace inode
and start time in clock ticks since boot. macOS uses namespace `0` and start
time in microseconds since the Unix epoch. Children inherit the marker. On
macOS a descriptor also identifies tools when the OS hides their environment.
Two mechanisms use this identity.

- **Watchdog.** Before its first owned `bash` command, a hya process starts a small helper,
  `hya __reap-tools <owner>`, in its own session. The helper waits for the owner to exit and
  then kills every process of the same user whose `HYA_TOOL_OWNER` names that owner. While
  the owner runs, the helper only waits.
- **Startup sweep.** When a hya command opens a session database (for example `hya server`,
  `hya exec`, or `hya -p`), it kills, in the background, processes of the same user whose
  `HYA_TOOL_OWNER` names a hya process that is no longer running. This catches tool processes
  whose watchdog was killed too.

A process is signalled only if it belongs to the same user and PID namespace and carries a
`HYA_TOOL_OWNER` whose owner is no longer running. The owner's PID and start time are both
compared, so a reused PID does not keep orphans alive or protect a dead owner's processes.
Several hya processes on one machine (profiles, servers, `hya exec` next to a server) never
stop each other's tool processes while their owner runs. If the OS denies access
to process identity, Hya skips that process. On macOS clearing the environment
alone may leave the inherited descriptor in place. A detached process that
closes this descriptor may be absent from the immediate warning. If macOS
also hides its environment, Hya cannot identify it for cleanup.

To keep a process running after exit on either platform, use `background: true`
with `service: true`. This starts the job in its own session without ownership
markers. A server started with `hya server start` also outlives the invoking tool.

Hya does not use `PR_SET_PDEATHSIG`: Linux sends that signal when the *thread* that started
the child exits, not the process, so it would kill healthy commands when a runtime worker
thread retires, and it does not reach grandchildren. Outside Linux and macOS, Hya
stops tools only on timeout, cancellation,
`job` `stop`, or shutdown.

---

## Full-mode tools from official bundles

With the `default` profile installed and `bundles.builtin.profile = "full"`, Native ABI v3 bundles extend and override the core toolset. Disable any bundle in `config.toml` under `bundles.builtin.disable` to remove its tools cleanly.

### `hya/hashline` (`overrides: hya/bare`, optional)

No profile installs `hya/hashline`. Install it on its own with `hya bundle install hya/hashline -y`. It replaces core `read`, `write`, `edit`, and `grep` with content-hashed `LINE#HASH` anchors so edits never silently corrupt shifted lines. Disable `hya/hashline` to fall back to standard exact-string file tools:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[bundles.builtin]
profile = "full"
disable = ["hya/hashline"]
```

| Tool | Default permission | What it does |
| --- | --- | --- |
| `read` | Allow | Read UTF-8 text with `LINE#HASH` anchors (or `raw: true`), directories, images/PDFs, and custom URI schemes. |
| `write` | Ask | Atomic file write (strips copied `LINE#HASH` prefixes when requested) and `local://` / custom URI writes. |
| `edit` | Ask | Hashline-verified `replace`, `append`, `prepend`, or `replace_text` with stale-anchor recovery. |
| `grep` | Allow | Regex or literal content search returning `LINE#HASH`-anchored matches. |

### `hya/coding-extras` (Search, Patching, Questions, LSP & Formatters)

Provides 7 workspace tools plus the `lsp-formatter` background service (runs configured formatters and collects LSP error diagnostics automatically after every `write` or `edit`).

| Tool | Default permission | What it does |
| --- | --- | --- |
| `ls` | Allow | Compact directory tree listing (respects ignore files). |
| `glob` | Allow | Fast breadth-first filename glob search (up to 100 matches). |
| `find` | Allow | Structured file and directory search. |
| `apply_patch` | Ask *(alias `patch`)* | Multi-file unified patch application (advertised automatically to `gpt*` / `*codex*` models). |
| `ask_user` | Interactive *(alias `question`)* | Structured multiple-choice or free-text prompt (auto-hidden in headless runs). |
| `lsp` | Allow | Query language servers (`goToDefinition`, `findReferences`, `hover`, `documentSymbol`, `workspaceSymbol`, `goToImplementation`, `prepareCallHierarchy`, `incomingCalls`, `outgoingCalls`). |
| `project_activity` | Allow | Summarize recent work across sessions in the active Project. |

### `hya/multi-agent` & `hya/agent-channels` (Subagents & Team Mail)

See [Subagents & Workflows](../guide/subagents-and-workflows.md) for usage patterns.

| Tool | Bundle | Default permission | What it does |
| --- | --- | --- | --- |
| `list_agents` | `hya/multi-agent` | Allow | List spawnable agent roles in the active catalog. |
| `search_agent` | `hya/multi-agent` | Allow | Search available agents by keyword. |
| `task` | `hya/multi-agent` | Allow | Spawn one or more resident child subagents in parallel (`tasks[]`, `wait?: boolean`). |
| `wait` | `hya/multi-agent` | Allow | Wait for direct child subagents (`any` or `all`) or incoming channel mail. |
| `archive` | `hya/multi-agent` | Allow | Stop and archive a child subagent (revives automatically on follow-up mail). |
| `report` | `hya/multi-agent` | Allow *(subagents only)* | Submit a subagent's final report (`done` or `failed`) and end its turn. |
| `send` | `hya/agent-channels` | Allow | Send mail to a child DM, `^parent`, or a `#announce` channel (read history via `read channel://<id>?last=N`). |
| `list_channel` | `hya/agent-channels` | Allow | List visible channels, unread message counts, and direct-child heartbeats. |

### `hya/plan`, `hya/network` & `hya/workflow`

| Tool | Bundle | Default permission | What it does |
| --- | --- | --- | --- |
| `plan_exit` | `hya/plan` | Interactive *(alias `plan`)* | Submit a completed plan from `hya-plan` for user approval before editing files (auto-hidden in headless runs). |
| `webfetch` | `hya/network` | Ask *(alias `fetch`)* | Fetch an HTTP(S) URL as `markdown`, `text`, or `html` (5 MiB cap; blocks loopback and private IPs by default). |
| `websearch` | `hya/network` | Ask *(alias `search`)* | Search the web via Exa (default) or Parallel. |
| `workflow` | `hya/workflow` | Allow / Ask | Inspect or run multi-stage `*.hya.md` Workflow DAGs (`list`, `info`, `select`, `run`, `state`). |

---

## Built-in agent roles

`hya/core-agents` sets `default_agent: hya-main`. Under `--bare` (when no bundle defines a default agent), the compiled-in `hya-bare` agent is used.

| Agent ID | Source | Kind | Tool access | Purpose |
| --- | --- | --- | --- | --- |
| `hya-main` | `hya/core-agents` | Main *(default)* | Full toolset (`can_spawn: ["*"]`) | Everyday coding, debugging, refactoring, and delegating subtasks. |
| `hya-bare` | Core runtime | Main *(`--bare` default)* | Core `hya-bare` tools only | Minimal single-agent kernel mode with zero bundles. |
| `hya-plan` | `hya/plan` | Main | Read-only (denies `write`, `edit`, `apply_patch`, `bash`) + `plan_exit` | Explore code and draft an implementation plan for approval. |
| `hya-task` | `hya/multi-agent` | Subagent *(default)* | Full toolset | Focused implementation, testing, or multi-step subtasks via `task`. |
| `hya-scout` | `hya/multi-agent` | Subagent | Read-only (denies file edits, `bash`, `task`, `archive`) | Fast parallel codebase search and inspection. |
| `hya-reviewer` | `hya/multi-agent` | Subagent | Read-only + `bash` (denies `write`, `edit`, `apply_patch`) | Code review and running test/lint commands without editing files. |

*(Internal private agents — `hya-title` in `hya/core-agents`, `hya-goal-guide` and `hya-goal-verifier` in `hya/goal`, and `hya-pir-*` in `hya/workflow` — run automatically behind session titling, `hya goal`, and `plan-impl-review`.)*

---

## Official Registry v2 profiles

Install any profile with `hya bundle install --profile <name> -y` (see [Profiles & Bundles](../advanced/profiles-and-bundles.md)). Every built-in bundle has zero hard `requires:` dependencies and can be enabled or disabled independently.

### Profile comparison (`default` · `minimal` · `providers` · `tui`)

| Profile | Count | Included bundles |
| --- | ---: | --- |
| **`default`** | **21** | All 21 first-party bundles listed in the table below. |
| **`minimal`** | **11** | `hya/core-agents`, `hya/core-skills`, `hya/core-commands`, `hya/basic-tui-components`, `hya/provider-anthropic`, `hya/provider-google`, `hya/provider-openai`, `hya/provider-grok`, `hya/openai-oauth`, `hya/coding-extras`, `hya/workspace-files`. |
| **`providers`** | **5** | `hya/provider-anthropic`, `hya/provider-google`, `hya/provider-openai`, `hya/provider-grok`, `hya/openai-oauth`. |
| **`tui`** | **4** | `hya/core-agents`, `hya/core-skills`, `hya/core-commands`, `hya/basic-tui-components`. |

### All 21 bundles in `default`

| Bundle ID | Runtime | What it provides |
| --- | --- | --- |
| `hya/coding-extras` | Native ABI v3 | `ls`, `glob`, `find`, `apply_patch`, `ask_user`, `lsp`, `project_activity`, plus post-edit formatter/LSP hooks. |
| `hya/multi-agent` | Native ABI v3 + TUI v2 | Subagent supervisor, `task`/`wait`/`report`/`archive`/`list_agents`/`search_agent`, `hya-task`/`hya-scout`/`hya-reviewer`, and `/subagents` UI panes. |
| `hya/agent-channels` | Native ABI v3 + static + TUI v2 | Team mailbox (`send`, `list_channel`), `channel://` URI handler, unread-mail steering hook, and mail status badge. |
| `hya/network` | Native ABI v3 | `webfetch` and `websearch` tools with SSRF protection and Exa/Parallel search. |
| `hya/plan` | Native ABI v3 + TUI v2 | Read-only `hya-plan` agent, `plan_exit` approval tool, and plan card renderer. |
| `hya/goal` | Native ABI v3 | Autonomous `hya goal` driver, evaluator loop, and goal skills. |
| `hya/loop` | Native ABI v3 | Autonomous `hya loop` (`--until` / `--while`) verifier/planner driver. |
| `hya/workflow` | Native ABI v3 + TUI v2 | Durable `*.hya.md` Workflow DAG engine, `workflow` tool, `hya workflow` CLI, `/workflow` TUI pane, and `plan-impl-review`. |
| `hya/compaction` | Native ABI v3 | Automatic 80% context window `Rewriter` (`shake` + `remote` summarization) before kernel `Rewrite`. |
| `hya/workspace-files` | Native ABI v3 | Workspace file search, Git diff/worktree APIs, and `references` directory mounts. |
| `hya/session-title` | Native ABI v3 | Automatic root session titling from the first prompt via `hya-title`. |
| `hya/direct-shell` | Native ABI v3 | Interactive `!<command>` user shell execution hook. |
| `hya/core-agents` | Static | Default `hya-main` agent and private `hya-title` agent. |
| `hya/core-skills` | Static | Built-in `agent-bundle-authoring` and `secure-self-update` skills. |
| `hya/core-commands` | Static | Built-in `/init` and `/review` slash command templates. |
| `hya/basic-tui-components` | Static + TUI v2 | Projects, Sessions, Todos, Context, and Jobs TUI panels. |
| `hya/provider-anthropic` | JS (process) | Portable TypeScript Anthropic provider (`anthropic`, `claude-sdk`, `anthropic-sdk`): Claude Agent SDK subscription transport plus direct Anthropic Messages API & compatible gateways. |
| `hya/provider-openai` | Native ABI v3 | OpenAI Chat Completions & Responses provider codec (`openai`). |
| `hya/provider-google` | Native ABI v3 | Google Gemini API provider codec (`google`). |
| `hya/provider-grok` | Native ABI v3 | xAI Grok provider codec (`grok`). |
| `hya/openai-oauth` | Native ABI v3 | ChatGPT subscription OAuth provider and loopback sign-in flow (`chatgpt-plan`). |

The first-party `hya/hashline` bundle is in the registry but in no profile. See [`hya/hashline`](#full-mode-tools-from-official-bundles) above.

---

## Optional `hya-extra/*` & example bundles

Browse all community and optional official packages with `hya bundle search --remote ""`, and install any package with `hya bundle install <id> -y` (see [Authoring & Publishing Bundles](../developers/bundles.md)).

| Bundle ID | Runtime | What it adds |
| --- | --- | --- |
| `hya-extra/zvec-grep` | Static | `zvec-grep` semantic code search MCP configuration and usage skill. |
| `hya-extra/scout` | Static | Read-only `scout` subagent combining `zvec-grep` with `read`, `grep`, and `glob`. |
| `hya-extra/jev-model-router` | JS | `chat.params` hook classifying prompt difficulty via TypeSafe Jev to route models dynamically. |
| `hya-extra/model-fallback` | JS | `model.fallback` hook defining custom per-model failover chains before streaming begins. |
| `hya-extra/token-summary` | JS | `token-summary__token_summary` tool and `/usage` session API aggregating token spend across a team tree. |
| `hya-extra/orchestrator` | JS | `orchestrator` lead agent coordinating `orchestrator-scout`, `orchestrator-editor`, and `orchestrator-runner` via traced JS programs. |
| `hya-extra/disk-inspector` | JS + TUI v2 | Disk usage inspection backend API (`/info`) and custom `@hya/tui-sdk` v2 panel. |
| `hya/argus-example` / `hya/cli-driver-example` | Native / JS | Reference SDK example bundles demonstrating custom tools, CLI drivers, and Native ABI v3 bindings. |
