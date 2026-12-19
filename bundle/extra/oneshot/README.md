# Offline benchmark runs

The `benchmark` installation profile contains all `default` pins and one
additional package, `hya-extra/oneshot`. It needs Bun on PATH and a host
that lists `--oneshot` in `hya exec --help`. Use a separate Hya home for
evaluation, with the desired provider and model configured there.

```sh
hya bundle install --registry "file://$PWD/bundle/dist/registry.json" --profile benchmark -y
hya exec --ephemeral --oneshot --time-budget 900 - < public-task.txt
```

Use the trusted local snapshot built for the host platform. The
benchmark profile is distributed separately from the official registry.
Profile installation never enables a run. The opt-in applies to one new local
`exec` session. A positive budget is required. Resuming, routing via a
daemon, `--bare`, `--pure` and `--actions` are incompatible. Selecting a
model, setting a deadline or writing a flag in task text cannot opt in.
A missing or disabled package aborts before model work. No opt-in comes
from project configuration. Use a fresh session and working directory
for every trial.

## What changes during a run

* The system prompt explains the benchmark rules and asks for parallel
  independent reads and early delivery. A preflight hook rejects recognizable
  invocations of outside engines, model inference and searches for private
  evaluation materials. It inspects action fields only. This check can miss
  indirect calls or mistake a same-named binary for a solver. Enforce isolation
  and network restrictions in the evaluation environment.
* Use explicitly authorized, bounded background jobs for independent long
  work. A wait can return early while the job keeps its original lifetime.
  The hook limits `job wait`, reports known handles and log offsets, and
  suppresses duplicate launches while the same job appears active. Reconcile
  status with `job list` before retrying. It never moves foreground commands
  into the background, extends permissions or takes over process cleanup.
* Only precise public file requirements are compared automatically. Examples
  include exact text, byte or line counts, final newline, required JSON
  fields and equality to a distinct reference file. Evidence needs a paired,
  successful full read. Writes invalidate prior evidence. Model self-tests,
  completion notices and progress percentages cannot establish success.
  The host retains its completion review. The bundle summarizes open gaps
  and asks the model to avoid repeating work when evidence is unchanged.
* On the provider request only, earlier large repeated tool outputs in the
  same assistant turn can use a shorter reference or a reversible line edit
  against a later complete result. The newest output and stored transcript
  keep their original contents. All calls retain normal permission checks.
* The package runs in the root session only. It receives full history over
  the local process protocol. It does not open task files independently,
  execute commands, call a second model, or contact a grading service.
  No model, task, expected answer or benchmark dataset selects a strategy.

## Verification and measurement

From the repository root, point `HYA_BIN` at the host built from the same
revision. The first test uses a loopback provider and an inert marker script.
The startup probe uses the offline echo provider. Its output must be a new
file, outside the task worktree.

```sh
bun test bundle/extra/oneshot
python3 bundle/scripts/test-oneshot.py "$HYA_BIN" bundle/dist/registry.json
python3 bundle/scripts/test-snapshot.py "$HYA_BIN" bundle/dist --profile benchmark
python3 bundle/scripts/benchmark-startup.py --hya "$HYA_BIN" \
  --registry bundle/dist/registry.json --output "$OUT/startup.jsonl" --pairs 20
```

The probe alternates fresh installation with copies of a checked, unused
installation. Each run has its own home, workspace and session. It reports
the one-time preinstall cost separately and amortized. The OS file cache
remains intact. It measures local setup and time to observed assistant text.
It cannot measure remote model latency or scoring. Only use preinstallation
where the benchmark allows it.

For optional diagnostics, set `HYA_STARTUP_TRACE_FILE` to a private absolute
path outside the task directory. Alongside host startup events, the bundle
appends numeric `oneshot_timing` snapshots for model requests, tool results
and shutdown. The last available snapshot can predate exit. The clock
starts with the host run budget. External preparation, export and grading
have separate clocks.

## Linux benchmark candidates

The benchmark branch builds a release-mode CLI and its local bundle catalog
on Ubuntu 22.04 for x86_64 and ARM64. The read-only workflow uploads
candidates to CI after extracting each archive and testing both installation
profiles against a loopback provider. Publication is a separate step after
the distribution changes in #633 land. The candidate version is
`0.67.3-rc.1`. Use that exact tag without a leading `v` to keep it outside
the official release workflow. Publish as a prerelease with latest promotion
disabled. The official registry and the regular version tags stay unchanged.

Verify the archive against the SHA-256 pinned by the evaluation contract.
Inside the extracted directory, `benchmark.json` identifies the source
commit, target, candidate version and Bun version. The build sets the
host version in a temporary source copy. Check that `bin/hya --version`
reports the version pinned in the contract. Supply the matching Bun
on PATH and use a fresh home per trial.

```sh
sha256sum -c SHA256SUMS
export HYA_HOME="$PWD/trial-home"
export HYA_BIN="$PWD/bin/hya"
"$HYA_BIN" bundle install --registry "file://$PWD/dist/registry.json" --profile benchmark -y
```
