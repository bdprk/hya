# Headless CLI & Verified Autopilot

When you want to run Hya from shell scripts, Makefiles, cron jobs, or CI pipelines without opening an interactive terminal UI, choose one of three non-interactive modes based on how completion should be verified:

| Mode | Command | When it stops |
| --- | --- | --- |
| **One-shot run** | `hya exec "<prompt>"` or `hya -p "<prompt>"` | After the agent finishes and no continuation is needed |
| **Goal mode** | `hya goal "<goal>"` | When an independent **judge** confirms the goal is met (or `--max-iterations` runs out) |
| **Loop mode** | `hya loop --target "<target>" --until "<cmd>"` | When your **shell command exits `0`** and the verifier agrees (or `--max-iterations` runs out) |

---

## 1. One-shot scripting & CI (`hya exec` and `hya -p`)

`hya exec` (and its root shortcut `hya -p`) lets the agent inspect files and run allowed tools in response to one prompt. It prints responses to `stdout` and exits with a standard status code.

If the agent would stop before any known tool has run and no earlier continuation notice was sent, Hya sends one notice asking it to start work if needed. This can add one model call and a second answer for a question that needs no tools. The check applies to each invocation, including resumed sessions. The built-in `hya/offline` stub skips this notice.

```sh
# Ask a question and print the answer
hya exec "What ports does docker-compose.yml expose?"

# Equivalent root shortcut
hya -p "Summarize the public API in crates/hya-api/src/lib.rs"

# Read the prompt from stdin by passing `-`
{ printf 'Review this diff for bugs and missing edge cases:\n\n'; git diff HEAD~1; } | hya exec -
```

### Ephemeral vs persisted runs

By default, `hya exec` records the session in `~/.local/state/hya/sessions.db` (or `--db <PATH>`), allowing follow-up turns with `hya exec -c "..."` (most recent session for the directory) or `hya exec -s <SESSION_ID> "..."`.

In CI jobs or parallel shell pipelines where runs should never share state or wait on a SQLite write lock, pass `--ephemeral` to run entirely in memory:

```sh
# Multi-step scripted conversation on a dedicated database
hya --db ./ci-review.db exec "List failing tests in packages/hya-tui"
hya --db ./ci-review.db exec -c "Fix the first failure and re-run the test"

# Isolated in-memory run with zero disk state
hya exec --ephemeral - < prompt.md
```

You can also bound total wall-clock execution time with `--time-budget <SECS>`, which injects wrap-up notices before the deadline and caps individual `bash` calls so a hung command cannot stall a CI runner:

```sh
hya exec --ephemeral --time-budget 300 "Run the test suite and report any flaky tests"
```

In direct `hya exec` runs, hya checks for absolute paths named in the prompt
that were absent at the start and are still missing when the model finishes.
For example, a prompt might ask for a report at `/work/report.txt`. The check
skips relative paths and one-segment paths such as `/health`.

- Without a time budget, once the lead has used a tool and would otherwise
  finish, hya can send **one** reminder about missing paths inside the session
  work directory. It skips paths containing `..` components and symbolic links.
  The lead can finish with a path still absent, for example when the prompt
  used it as an example or asked for its removal.
- `--time-budget` enables the deliverable gate across absolute paths. While a
  path is missing, hya asks the model to create the outputs the request calls
  for. If a path was only an example, the model can explain that in its final
  message. The gate stops after at most two consecutive replies without a
  tool call or when the deadline expires.

After a tool runs, `hya exec --time-budget <SECS>` can ask the model for one
completion check before exit when enough time remains. It asks the model
to reuse checks that still cover the final state and investigate only missing
or stale evidence. Its cleanup reminder covers unintended changes the agent
made in the workspace. Without a budget, hya skips this broader review.

The built-in `bash` tool kills a command's process group when its effective timeout expires
and returns the output captured so far. In a budgeted run, an omitted `timeout` is limited
to one fifth of the total budget, and an explicit `timeout` is limited to two fifths. The
time remaining in the run can shorten either limit further. See
[Tools & Bundles](../reference/tools-and-bundles.md#core-hya-bare-tools--code-mode)
for the tool's default and argument range.

A `bash` call with `background: true` starts a
[background job](../reference/tools-and-bundles.md#background-jobs) instead. When the lead
would end the run while one of its finite background jobs is still running, `hya exec`
waits for its notices and continues with another turn. Without a budget it waits for all
finite jobs to finish. With `--time-budget` it waits until the final window begins, then
stops any remaining finite jobs at exit. Use `background: true, service: true` to start a
service that survives headless exit. It runs in its own process session, and `hya exec`
exits without waiting for it.

### Streaming JSONL events (`--json`)

Pass `--json` to `hya exec` to stream committed event envelopes as newline-delimited JSON (JSONL) on `stdout` instead of plain transcript text. In-process runs can add `--include-subagents` to include events from child and grandchild sessions in the same stream:

```sh
# Stream every committed event envelope as JSONL
hya exec --ephemeral --json "Audit Cargo.toml dependencies" | jq -c '{seq, event}'

# Include child subagent events during an in-process run
hya exec --ephemeral --json --include-subagents "Investigate test failures across crates"
```

### Headless checkout trust and permissions

Headless runs enforce two independent safety layers—**checkout trust** (whether Hya loads repo-local config, skills, and project bundles from the working tree) and **tool permissions** (which commands and edits can run without an interactive prompt):

- **Checkout trust (`limited` by default):** If a repository does not have an explicit `trust = "all"` entry in `permissions.toml`, headless commands open it in `limited` mode so untrusted `.hya/` project files, hooks, and MCP servers in a freshly cloned checkout cannot execute code automatically. Pass `--trust all` (in-process override for `exec`, `-p`, `goal`, and `loop`) or run `hya trust set all .` when you intentionally want repository-defined extensions loaded.
- **Unattended permissions:** There is no human at the terminal to answer approval prompts—if a routed `hya exec` turn hits an unapproved action or permission group, Hya automatically declines it rather than hanging. Grant explicit `allow` rules for the commands your script needs, or pass `--yolo` inside a disposable CI container or VM to bypass interactive prompts while still respecting explicit `deny` rules:

```sh
# Recommended on shared hosts: allow only the specific commands needed
hya permissions add allow 'Bash(cargo test *)' --project .
hya exec "Run cargo test and summarize any failures"

# Inside an isolated, disposable CI container or ephemeral VM
hya exec --ephemeral --yolo "Fix lint warnings and verify the build"
```

See [Projects & Permissions](../guide/projects-and-permissions.md) for rule syntax and trust tiers.

---

## 2. Judge-verified autopilot (`hya goal`)

In a single turn, a model may stop early after fixing the first error it sees while leaving compilation or edge cases unfinished. **`hya goal`** solves premature completion by separating the **worker** from an independent **judge**.

Provided by the official `hya/goal` bundle, `hya goal` runs iterative worker turns and hands the resulting transcript to a separate, tool-free evaluator (`hya-goal-verifier` or a registered `hya/goal:evaluate` hook) after each round. The worker does not grade its own homework: if the judge sees unmet requirements or unverified claims, it sends structured feedback back to the worker for another iteration until the goal is genuinely satisfied or `--max-iterations` (default `6`) is reached.

```sh
hya goal "Add unit tests for src/billing.rs and ensure cargo test passes" \
  --max-iterations 6
```

You can assign a dedicated model to act as the judge—either per run with `--evaluator-model` or persistently in `~/.config/hya/config.toml`:

```sh
hya goal "Eliminate all compiler warnings across the workspace" \
  --evaluator-model anthropic/claude-sonnet-4-6 \
  --max-iterations 5
```

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[bundles."hya/goal".goal]
evaluator_model = "anthropic/claude-sonnet-4-6"
```

### Structuring complex goals

Plain sentences work for everyday tasks. For larger unattended changes, pass a structured goal prompt with explicit verification criteria and boundaries so the judge knows exactly what evidence to demand before approving completion:

```sh
hya goal "$(cat <<'EOF'
## Objective
Migrate src/config.js to strict TypeScript.

## Success criteria
- src/config.ts compiles with strict types and src/config.js is removed.
- All existing callers import from src/config.ts.

## Verification
Run `npm run typecheck && npm test` and confirm zero errors.

## Boundaries
Do not rename exported functions or alter runtime config keys.
EOF
)" --max-iterations 6
```

---

## 3. Command-verified autopilot (`hya loop`)

When a deterministic shell command—a test suite, typechecker, linter, or migration check—can tell you whether the job is done via its exit code, **`hya loop`** (from the `hya/loop` bundle) pairs that shell gate with an independent verifier.

- **`--until "<cmd>"`** keeps iterating while `<cmd>` exits `1`, and stops once `<cmd>` exits `0` and the verifier confirms the `--target` is met.
- **`--while "<cmd>"`** inverts the check—continuing while `<cmd>` exits `0` and stopping when it exits `1`.
- **`--max-iterations <N>`** (alias for `--budget <N>`, clamped to `1..=100`) bounds total iterations.

```sh
hya loop \
  --target "All workspace clippy lints and unit tests pass cleanly" \
  --until "cargo clippy --workspace -- -D warnings && cargo test --workspace" \
  --max-iterations 8
```

> [!IMPORTANT]
> **Exit-code safety guard:** `--until` and `--while` treat only exit codes `0` and `1` as boolean check outcomes. Any other exit code (such as `127` for a missing binary or `2` for a mistyped flag) or a command timeout aborts the loop immediately as a broken condition instead of burning tokens against a faulty check.

Note that `hya goal` and `hya loop` are contributed by the `hya/goal` and `hya/loop` bundles (installed by the `default` profile). If you run with `--bare`, neither subcommand is mounted unless you explicitly select its bundle (for example `hya --bundles loop loop --target "..." --until "..."`).

---

## 4. Lean & isolated execution (`--bare` and `--pure`)

For deterministic benchmarks, hermetic CI checks, or minimal container environments, Hya provides two orthogonal isolation flags that work across `hya exec`, `hya -p`, `hya server`, and interactive `hya`:

| Flag | What it strips | What remains active |
| --- | --- | --- |
| **`--bare`** | All installed user and project bundles (including `hya/goal`, `hya/loop`, `hya/workflow`, `hya/multi-agent`, and TUI extensions) | The minimal `hya-bare` agent, the 8 core tools (`read`, `write`, `edit`, `bash`, `grep`, `todo`, `rewrite`, `skill`), optional Code Mode, `AGENTS.md`, disk skills, MCP servers, and configured plugins |
| **`--pure`** | External workspace and user context: `AGENTS.md` files, disk skills, MCP servers, user/project bundles and plugins, and Code Mode | Built-in/selected core runtime and your explicit prompt and model settings |

Combine both flags when you want a completely clean, zero-extension kernel run with no repository instructions or ambient tools influencing the model:

```sh
# Fast 8-tool core run that still reads the repo's AGENTS.md
hya exec --bare --ephemeral "Fix the failing assertion in tests/math.test.ts"

# Hermetic evaluation run: 8 core tools, zero bundles, zero AGENTS.md/MCP/skills
hya exec --bare --pure --ephemeral "Implement binary search in src/search.rs"
```

> [!NOTE]
> Because `--bare`, `--bundles`, `--pure`, `--trust`, and `--time-budget` configure the runtime environment of the process executing the session, passing them to `hya exec` while a background daemon already owns `--db` will refuse to route into that daemon. Add `--ephemeral` (or a separate `--db /tmp/run.db`) so the isolated run executes in its own process.

See the [CLI Reference](../reference/cli.md) for the full flag capability matrix across subcommands, and [Profiles, Bundles & Code Mode](profiles-and-bundles.md) for selective `--bundles` composition.
