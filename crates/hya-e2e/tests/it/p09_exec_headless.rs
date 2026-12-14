//! T2.38–T2.44, T2.46–T2.49 (exec side), T2.53 — headless `hya exec` golden paths
//! (running directly against `HeadlessEnv` without booting an unused `hya server`):
//! - live subagent notices, `--include-subagents` JSONL, 2-notice cap, stalled-worker archive,
//! - time-budget opening & single `FINAL` header, grace cutoff, open-todo non-continuation,
//! - announcement continuation, ignored-notice cap, DSML leak & spurious `<summary>` recovery,
//! - single-turn kernel Rewrite step folding (`T2.53`),
//! - Bash timeout and process-group cleanup (full + `--bare`) and large-output spill path,
//! - one-shot `hya exec` suppresses background `hya/session-title` auto-titling,
//! - tool processes do not outlive a `SIGKILL`ed `hya exec` (T2.65, Linux and macOS).
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Output;
use std::time::Duration;

use crate::common::{
    BackendExt as _, E2eEnvBuilder, EnvExt as _, FakeExt as _, HeadlessEnv, ScriptStep, text_step,
    tool_step,
};
use serde_json::json;

const NOTICE: &str = "no tool was executed";
const ROOT: &str = "You are hya";
fn bash(command: &str) -> ScriptStep {
    tool_step("bash", json!({ "command": command }))
}

async fn run_exec(env: &HeadlessEnv, db_name: &str, flags: &[&str], prompt: &str) -> Output {
    let mut cmd = env.exec_command(db_name);
    cmd.arg("--json").args(flags).arg(prompt);
    let output = tokio::time::timeout(Duration::from_secs(60), cmd.output())
        .await
        .expect("exec finished within 60 s")
        .expect("spawn hya exec");
    assert!(
        output.status.success(),
        "exec failed: {}; {}",
        String::from_utf8_lossy(&output.stderr),
        env.diagnostics()
    );
    output
}

fn route_strings(env: &HeadlessEnv, marker: &str) -> Vec<String> {
    env.fake
        .route_requests(marker)
        .unwrap()
        .expect("route")
        .iter()
        .map(ToString::to_string)
        .collect()
}

#[tokio::test]
async fn yolo_exec_runs_unanalyzable_bash() {
    use hya_native_v3_wire::domain::{Envelope, Event};

    let env = E2eEnvBuilder::new()
        .route(
            ROOT,
            vec![
                bash(
                    r#"for d in /proc/[0-9]*; do
  cmd=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null)
  case "$cmd" in
    *init*) echo "$d: $cmd"
  fi
done"#,
                ),
                bash("cat <<'EOF' | time bash -c 'cat'\nheredoc-ok\nEOF"),
                bash("perl -e '\nprint qq(perl-ok\\n);\n'"),
                bash("perl -e '\n# Let's print a message\nprint qq(hello);\n'"),
                text_step("Done."),
            ],
        )
        .build_headless()
        .await
        .unwrap();
    let output = run_exec(&env, "yolo.db", &[], "run bash").await;
    let mut results = Vec::new();
    for line in std::str::from_utf8(&output.stdout).unwrap().lines() {
        match serde_json::from_str::<Envelope>(line).unwrap().event {
            Event::PermissionBatchDecided { batch, .. } => {
                assert_eq!((batch.pending_count, batch.denied_count), (0, 0));
            }
            Event::ToolResult { output, .. } => results.push(output),
            Event::ToolError { message_text, .. } => panic!("{message_text}"),
            _ => {}
        }
    }
    assert_eq!(results.len(), 4);
    for (result, (exit, message)) in results.iter().zip([
        (2, "syntax error"),
        (0, "heredoc-ok"),
        (0, "perl-ok"),
        (2, "syntax error"),
    ]) {
        assert_eq!(result["metadata"]["exit"], exit, "{result}");
        assert!(
            result["output"].as_str().unwrap().contains(message),
            "{result}"
        );
    }
}

#[tokio::test]
async fn yolo_exec_explains_bash_denials() {
    use hya_native_v3_wire::domain::{Envelope, Event, permission::PermissionOutcome};

    let deny_rules = &["Bash(git push *)", "Bash(rm -rf *)"];
    for (rules, command, selector, analysis_failed) in [
        (&["Bash"][..], "time --help", "Bash", false),
        (
            deny_rules,
            "rm -rf unused | time cat",
            "Bash(rm -rf *)",
            false,
        ),
        (deny_rules, "echo 'unclosed", "Bash(git push *)", true),
    ] {
        let env = E2eEnvBuilder::new()
            .route(ROOT, vec![bash(command), text_step("Done.")])
            .build_headless()
            .await
            .unwrap();
        let config = env.backend.xdg_config_home().join("hya/permissions.toml");
        let original = std::fs::read_to_string(&config).unwrap();
        std::fs::write(
            &config,
            original.replacen(
                "schema_version = 1",
                &format!("schema_version = 1\ndeny = {rules:?}"),
                1,
            ),
        )
        .unwrap();
        let output = run_exec(&env, "yolo-deny.db", &[], "run bash").await;
        let mut errors = Vec::new();
        let mut rule_ids = Vec::new();
        for line in std::str::from_utf8(&output.stdout).unwrap().lines() {
            match serde_json::from_str::<Envelope>(line).unwrap().event {
                Event::ToolError { value, .. } => errors.push(value.unwrap()),
                Event::PermissionBatchDecided { batch, .. } => {
                    assert_eq!(batch.pending_count, 0, "{command}");
                    for attribution in batch.attribution {
                        if attribution.outcome == PermissionOutcome::Denied {
                            rule_ids.extend(attribution.rule_ids);
                        }
                    }
                }
                _ => {}
            }
        }
        assert_eq!(errors.len(), 1, "{command}");
        let error = &errors[0];
        assert_eq!(error["error"]["type"], "permission");
        let message = error["error"]["message"].as_str().unwrap();
        let reason = format!("blocked by deny rule {selector}");
        let expected = if analysis_failed {
            format!(
                "{reason} because static shell analysis failed (syntax error or unsupported shell construct)"
            )
        } else {
            reason
        };
        assert!(message.ends_with(&expected), "{message}");
        assert_eq!(rule_ids, [format!("deny:{selector}")], "{command}");
    }
}

/// T2.40–T2.44, T2.46–T2.48, T2.53 — headless continuation, time-budget/grace,
/// DSML & spurious `<summary>` recovery, step folding, Bash timeout cleanup, and auto-title suppression.
#[tokio::test]
async fn exec_headless_golden_paths() -> Result<(), Box<dyn std::error::Error>> {
    exec_continuation_budget_grace_recovery_and_step_fold().await;
    #[cfg(unix)]
    exec_bash_timeout_and_spilled_output().await?;
    exec_suppresses_auto_title_on_root_session().await;
    Ok(())
}

async fn exec_continuation_budget_grace_recovery_and_step_fold() {
    // 1. T2.40, T2.41, T2.42, T2.44: 40s budget names budget in opening, delivers FINAL
    // once across tool results & continuation, quotes announced next step, and exits on
    // plain summary even with an open todo pending.
    {
        let env = E2eEnvBuilder::new()
            .route(
                ROOT,
                vec![
                    tool_step(
                        "todo",
                        json!({"ops": [{"op": "add", "content": "open-item"}]}),
                    ),
                    bash("echo working"),
                    text_step("Now verify the file format:"),
                    bash("echo checked"),
                    text_step("Done. Changed files:\n- a.txt"),
                    text_step("ROOT_EXTRA"),
                ],
            )
            .build_headless()
            .await
            .expect("headless env");
        let _ = run_exec(&env, "budget.db", &["--time-budget", "40"], "do task").await;
        let reqs = route_strings(&env, ROOT);
        assert_eq!(reqs.len(), 5, "{}", env.diagnostics());
        assert!(reqs[0].contains("HEADLESS RUN — time budget: 40s"));
        assert!(reqs[2].contains("HEADLESS RUN — FINAL"));
        assert!(reqs[3].contains("Now verify the file format:"));
        assert_eq!(
            reqs[3].matches("HEADLESS RUN — FINAL").count(),
            1,
            "FINAL deadline header must not repeat on continuation"
        );
        assert_eq!(env.fake.route_remaining(ROOT).unwrap(), Some(1));
    }

    // 2. T2.46: within grace (30s budget) no continuation turn starts.
    {
        let env = E2eEnvBuilder::new()
            .route(
                ROOT,
                vec![text_step("Now let me:"), text_step("ROOT_EXTRA")],
            )
            .build_headless()
            .await
            .expect("headless env");
        let _ = run_exec(&env, "grace.db", &["--time-budget", "30"], "do task").await;
        assert_eq!(route_strings(&env, ROOT).len(), 1);
        assert_eq!(env.fake.route_remaining(ROOT).unwrap(), Some(1));
    }

    // 3. T2.47 + T2.48 + unknown/malformed tool surface: DSML leak recovery, spurious
    // `<summary>` recovery, and structured ToolError handling in one exec run.
    {
        let env = E2eEnvBuilder::new()
            .route(
                ROOT,
                vec![
                    text_step("<｜DSML｜ invoke>bash\n<parameter name=\"command\">echo recovered > recovered.txt</parameter>\n</｜DSML｜ invoke>"),
                    bash("echo recovered > recovered.txt"),
                    text_step("<analysis>Work remains.</analysis><summary>Check the output.</summary>"),
                    tool_step("no_such_tool", json!({})),
                    tool_step("read", json!({})),
                    text_step("FINAL_ANSWER"),
                    text_step("ROOT_EXTRA"),
                ],
            )
            .build_headless()
            .await
            .expect("headless env");
        let output = run_exec(&env, "recovery.db", &[], "do task").await;
        let reqs = route_strings(&env, ROOT);
        assert_eq!(reqs.len(), 6, "{}", env.diagnostics());
        assert!(!reqs[0].contains(NOTICE));
        assert!(
            reqs[1].contains(NOTICE)
                && reqs[1].contains(
                    "Re-issue the intended tool call now using the tool-calling interface"
                )
        );
        assert!(
            reqs[3].contains("internal <summary> block")
                && reqs[3].contains("deliver your normal final answer")
        );
        assert_eq!(
            env.read_project_file("recovered.txt").unwrap(),
            "recovered\n"
        );
        let events: Vec<hya_native_v3_wire::domain::Envelope> =
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(
                    e.event,
                    hya_native_v3_wire::domain::Event::MessageStarted {
                        role: hya_native_v3_wire::domain::Role::User,
                        ..
                    }
                ))
                .count(),
            1
        );
        let errors: Vec<_> = events
            .iter()
            .filter_map(|e| match &e.event {
                hya_native_v3_wire::domain::Event::ToolError {
                    message_text,
                    value,
                    ..
                } => Some((message_text, value)),
                _ => None,
            })
            .collect();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].0, "unknown tool: no_such_tool");
        assert_eq!(errors[1].1.as_ref().unwrap()["error"]["type"], "input");
        assert_eq!(env.fake.route_remaining(ROOT).unwrap(), Some(1));
    }

    // 4. T2.43: two ignored announcement notices in a row end the run.
    {
        let env = E2eEnvBuilder::new()
            .route(
                ROOT,
                vec![
                    text_step("Let me check:"),
                    text_step("Let me check:"),
                    text_step("Let me check:"),
                    text_step("ROOT_EXTRA"),
                ],
            )
            .build_headless()
            .await
            .expect("headless env");
        let _ = run_exec(&env, "cap.db", &[], "do task").await;
        assert_eq!(route_strings(&env, ROOT).len(), 3);
        assert_eq!(env.fake.route_remaining(ROOT).unwrap(), Some(1));
    }

    // 5. T2.53: single turn with 12 large ~11k-token bash steps triggers kernel Rewrite.
    {
        const STEPS: usize = 12;
        const PROMPT: &str = "do the long task";
        let filler = "lorem ipsum dolor sit amet ".repeat(2_200);
        let mut script: Vec<_> = (0..STEPS)
            .map(|step| bash(&format!("true # STEP_{step}_BEGIN {filler}")))
            .collect();
        script.push(text_step("FINAL_ANSWER"));

        let env = E2eEnvBuilder::new()
            .route(ROOT, script)
            .build_headless()
            .await
            .expect("headless env");
        let models_path = env.backend.xdg_config_home().join("hya/models.toml");
        let original = std::fs::read_to_string(&models_path).unwrap();
        let updated = original.replacen(
            "id = \"model\"\n",
            "id = \"model\"\nlimit = { context = 120000 }\n",
            1,
        );
        assert_ne!(original, updated, "models.toml should contain model entry");
        std::fs::write(&models_path, updated).unwrap();

        let mut cmd = env.exec_command("stepfold.db");
        cmd.args(["--json", PROMPT])
            .env("HYA_COMPACTION_KEEP_RECENT", "1");
        let output = tokio::time::timeout(Duration::from_secs(60), cmd.output())
            .await
            .expect("stepfold finished")
            .expect("spawn stepfold");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("FINAL_ANSWER"));
        let reqs = route_strings(&env, ROOT);
        assert_eq!(reqs.len(), STEPS + 1);
        let last = reqs.last().unwrap();
        assert!(last.contains("Earlier context was compacted by the harness"));
        assert!(last.contains(PROMPT));
        assert!(last.contains(&format!("STEP_{}_BEGIN", STEPS - 1)));
        assert!(!last.contains("STEP_0_BEGIN"));
    }
}

/// T2.66 — a tool-free initial reply gets one chance to continue the run.
#[tokio::test]
async fn exec_continues_once_when_no_tool_has_run() {
    const NO_TOOL_NOTICE: &str = "No tool has run in this run yet";

    for call_tool in [true, false] {
        let mut script = vec![text_step(
            "Your recent changes seem to have slipped away — I'll hunt them down.",
        )];
        if call_tool {
            script.push(bash("echo hunted > hunted.txt"));
        }
        script.extend([text_step("Work complete."), text_step("ROOT_EXTRA")]);
        let env = E2eEnvBuilder::new()
            .route(ROOT, script)
            .build_headless()
            .await
            .expect("headless env");

        let _ = run_exec(&env, "no-tool.db", &[], "do task").await;

        let reqs = route_strings(&env, ROOT);
        assert_eq!(reqs.len(), if call_tool { 3 } else { 2 });
        assert!(reqs[1].contains(NO_TOOL_NOTICE));
        assert_eq!(env.fake.route_remaining(ROOT).unwrap(), Some(1));
        if call_tool {
            assert_eq!(env.read_project_file("hunted.txt").unwrap(), "hunted\n");
        }
    }
}

#[cfg(unix)]
async fn exec_bash_timeout_and_spilled_output() -> Result<(), Box<dyn std::error::Error>> {
    // Verifies both 60k spilled output on disk and 1s timeout process-group kill.
    let timed_call = tool_step(
        "bash",
        json!({"command": "echo $$ > sleep.pid; echo started; exec sleep 60", "timeout": 1}),
    );
    let env = E2eEnvBuilder::new()
        .route(
            ROOT,
            vec![
                bash(r"head -c 60000 /dev/zero | tr '\0' x"),
                timed_call,
                text_step("Done."),
            ],
        )
        .build_headless()
        .await?;
    let output = run_exec(
        &env,
        "bash-timeout.db",
        &["--time-budget", "180"],
        "run bash",
    )
    .await;
    let events: Vec<hya_native_v3_wire::domain::Envelope> = std::str::from_utf8(&output.stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let results: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.event {
            hya_native_v3_wire::domain::Event::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .collect();
    let [spill, timed_out] = results.as_slice() else {
        panic!("expected spill and timeout results: {results:?}");
    };
    assert_eq!(spill["metadata"]["exit"], 0);
    let spilled = std::path::Path::new(
        spill["metadata"]["outputPath"]
            .as_str()
            .ok_or("outputPath")?,
    );
    assert_eq!(
        spilled.parent(),
        Some(
            env.backend
                .project()
                .canonicalize()?
                .join(".hya/tool-output")
                .as_path()
        )
    );
    assert_eq!(std::fs::read(spilled)?, vec![b'x'; 60000]);

    assert!(timed_out.get("still_running").is_none());
    assert_eq!(timed_out["exit_code"], serde_json::Value::Null);
    assert_eq!(timed_out["metadata"]["timedOut"], true);
    let note = timed_out["timed_out"]
        .as_str()
        .ok_or("missing timeout note")?;
    assert!(note.contains("timed out after 1s"));
    assert!(note.contains("killed its process group"));
    assert!(note.contains("larger explicit `timeout` in seconds"));
    assert_eq!(timed_out["output"], format!("started\n[stopped: {note}]"));
    let pid = env
        .read_project_file("sleep.pid")?
        .trim()
        .parse::<libc::pid_t>()?;
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );

    Ok(())
}

async fn exec_suppresses_auto_title_on_root_session() {
    let env = E2eEnvBuilder::new()
        .scripts(vec![
            text_step("UNTITLED_EXEC_OK"),
            text_step("UNTITLED_EXEC_OK"),
        ])
        .build_headless()
        .await
        .expect("headless env");
    env.fake.set_title_reply("Must not be requested").unwrap();

    let output = run_exec(&env, "untitled-exec.db", &[], "one-shot exec task").await;

    assert!(
        String::from_utf8_lossy(&output.stdout).contains("UNTITLED_EXEC_OK"),
        "{}",
        env.diagnostics()
    );
    let titles = env.fake.title_requests().unwrap();
    assert!(
        titles.is_empty(),
        "expected hya exec to suppress auto-titling, got {titles:?}; {}",
        env.diagnostics()
    );
}

/// A process a test started, identified by PID and start time.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Copy, Debug)]
struct Proc {
    pid: u32,
    start: u64,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Proc {
    #[cfg(target_os = "linux")]
    /// `/proc/<pid>/stat`: state, parent, and start time.
    fn stat(pid: u32) -> Option<(char, u32, u64)> {
        let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let mut f = s.rsplit_once(") ")?.1.split_ascii_whitespace();
        let state = f.next()?.chars().next()?;
        let parent = f.next()?.parse().ok()?;
        Some((state, parent, f.nth(17)?.parse().ok()?))
    }

    #[cfg(target_os = "macos")]
    fn stat(pid: u32) -> Option<(char, u32, u64)> {
        let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let len = size_of::<libc::proc_bsdinfo>() as i32;
        // SAFETY: the result is read only when proc_pidinfo filled the entire buffer.
        let n = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                len,
            )
        };
        if n != len {
            return None;
        }
        let info = unsafe { info.assume_init() };
        Some((
            if info.pbi_status == libc::SZOMB {
                'Z'
            } else {
                'R'
            },
            info.pbi_ppid,
            info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
        ))
    }

    fn new(pid: u32) -> Option<Self> {
        Self::stat(pid).map(|(_, _, start)| Self { pid, start })
    }

    /// Still running: same PID and start time, not a zombie.
    fn running(self) -> bool {
        Self::stat(self.pid).is_some_and(|(s, _, start)| start == self.start && s != 'Z')
    }

    fn kill(self) {
        if self.running() {
            unsafe { libc::kill(self.pid as libc::pid_t, libc::SIGKILL) };
        }
    }
}

/// Kills the processes a test started if it fails before they are gone.
#[cfg(any(target_os = "linux", target_os = "macos"))]
struct Reap(Vec<Proc>);

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for Reap {
    fn drop(&mut self) {
        self.0.iter().for_each(|p| p.kill());
    }
}

/// The `hya __reap-tools` watchdog that hya process `parent` started.
#[cfg(target_os = "macos")]
fn watchdog_of(parent: u32) -> Option<Proc> {
    let ps = std::process::Command::new("/bin/ps")
        .args(["-axww", "-o", "pid=,ppid=,command="])
        .output()
        .ok()?;
    String::from_utf8_lossy(&ps.stdout)
        .lines()
        .find_map(|line| {
            let mut cols = line.split_whitespace();
            let pid = cols.next()?.parse().ok()?;
            if cols.next()?.parse::<u32>().ok()? != parent {
                return None;
            }
            let (_, owner) = line.rsplit_once(" __reap-tools ")?;
            (owner.split(':').nth(1)?.parse::<u32>().ok()? == parent).then(|| Proc::new(pid))?
        })
}

#[cfg(target_os = "linux")]
fn watchdog_of(parent: u32) -> Option<Proc> {
    std::fs::read_dir("/proc").ok()?.flatten().find_map(|e| {
        let pid = e.file_name().to_str()?.parse().ok()?;
        // Check the parent first: reading `cmdline` can block on a stuck process.
        if Proc::stat(pid)?.1 != parent {
            return None;
        }
        let cmd = std::fs::read(e.path().join("cmdline")).ok()?;
        let mut args = cmd.split(|&b| b == 0).skip(1);
        // The startup sweep uses the same subcommand with "orphans"
        // instead of an owner marker.
        if args.next()? != b"__reap-tools" {
            return None;
        }
        let owner = args.next()?;
        if owner.is_empty() || owner == b"orphans" {
            return None;
        }
        Proc::new(pid)
    })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn until(what: &str, secs: u64, mut ok: impl FnMut() -> bool) {
    let end = std::time::Instant::now() + Duration::from_secs(secs);
    while !ok() {
        assert!(std::time::Instant::now() < end, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Starts `hya exec` whose model runs a background job, a `tty` job, and a
/// foreground command that also starts a `setsid` grandchild, all sleeping.
/// Returns the `hya exec` child and the four tool processes once they run.
#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn exec_with_tools(env: &HeadlessEnv, db: &str) -> (tokio::process::Child, Vec<Proc>) {
    let mut cmd = env.exec_command(db);
    cmd.args(["--json", "start the tools"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let hya = cmd.spawn().expect("spawn hya exec");
    let files = ["job.pid", "tty.pid", "fg.pid", "escaped.pid"].map(|f| format!("{db}-{f}"));
    let mut procs = Vec::new();
    until("tool processes started", 60, || {
        procs = files
            .iter()
            .filter_map(|f| env.read_project_file(f).ok()?.trim().parse().ok())
            .filter_map(Proc::new)
            .collect();
        procs.len() == files.len()
    })
    .await;
    (hya, procs)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn tool_script(db: &str) -> Vec<ScriptStep> {
    vec![
        tool_step(
            "bash",
            json!({"command": format!(r#"printf '%s' "$HYA_TOOL_OWNER" > {db}-owner; echo $$ > {db}-job.pid; exec sleep 300"#), "background": true}),
        ),
        tool_step(
            "bash",
            // Ignore the hangup the kernel sends when hya's end of the terminal closes.
            json!({"command": format!("trap '' HUP; echo $$ > {db}-tty.pid; exec sleep 300"), "background": true, "tty": true}),
        ),
        tool_step(
            "bash",
            json!({"command": format!(r#"python3 -c 'import os; os.setsid(); open("{db}-escaped.pid", "w").write(str(os.getpid())); os.execlp("sleep", "sleep", "300")' & echo $$ > {db}-fg.pid; exec sleep 300"#), "timeout": 600}),
        ),
    ]
}

/// T2.65 — `SIGKILL` of `hya exec` mid-turn: its watchdog stops the foreground
/// command, a `setsid` grandchild, a background job, and a `tty` job at once.
/// When the watchdog dies too, startup sweeping still cleans up the orphans.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn killed_exec_leaves_no_tool_processes() {
    let mut steps = tool_script("dies");
    steps.extend(tool_script("both"));
    steps.extend([text_step("NEXT_START_DONE"), text_step("NEXT_START_DONE")]);
    let env = E2eEnvBuilder::new()
        .route(ROOT, steps)
        .build_headless()
        .await
        .expect("headless env");

    // 1. Only hya dies: the watchdog stops every tool process, then exits.
    let (mut hya, procs) = exec_with_tools(&env, "dies").await;
    let mut reap = Reap(procs.clone());
    let pid = hya.id().expect("hya pid");
    let watchdog = watchdog_of(pid);
    reap.0.extend(watchdog);
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    let _ = hya.wait().await;
    until(
        &format!("tool processes {procs:?} stop after hya exec was killed"),
        10,
        || procs.iter().all(|p| !p.running()),
    )
    .await;
    let watchdog = watchdog.expect("hya exec started a __reap-tools watchdog");
    until("the watchdog exits", 10, || !watchdog.running()).await;
    drop(reap);

    // 2. Kill the watchdog while hya is alive, then exercise startup recovery.
    let (mut hya, procs) = exec_with_tools(&env, "both").await;
    let mut reap = Reap(procs.clone());
    let pid = hya.id().expect("hya pid");
    let watchdog = watchdog_of(pid).expect("hya exec started a __reap-tools watchdog");
    reap.0.push(watchdog);
    // Read the marker while the owner is alive. Any concurrent hya start can
    // legitimately sweep these tools once the owner has exited.
    let owner = env
        .read_project_file("both-owner")
        .expect("tool owner marker");
    assert!(
        owner.split(':').nth(1) == Some(pid.to_string().as_str()),
        "{owner}"
    );
    watchdog.kill();
    until("the watchdog is killed", 10, || !watchdog.running()).await;
    assert!(
        procs.iter().all(|p| p.running()),
        "tools survive killing the watchdog while their owner is alive: {procs:?}"
    );
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    let _ = hya.wait().await;
    let mut next = env.exec_command("next.db");
    next.env("HYA_TEST_SWEEP_OWNERS", &owner)
        .args(["--json", "next start"]);
    let out = tokio::time::timeout(Duration::from_secs(60), next.output())
        .await
        .expect("next start finished within 60 s")
        .expect("spawn hya exec");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("NEXT_START_DONE"));
    until(
        &format!("orphaned tools {procs:?} are gone after the next hya start"),
        10,
        || procs.iter().all(|p| !p.running()),
    )
    .await;
    drop(reap);
}

/// T2.65 — A hangup drains a finite job like SIGTERM and leaves services running.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn hangup_ends_headless_job_wait() {
    for sig in [libc::SIGTERM, libc::SIGHUP] {
        let env = E2eEnvBuilder::new()
            .route(
                ROOT,
                vec![
                    tool_step(
                        "bash",
                        json!({"command": "echo $$ > service.pid; exec sleep 60", "background": true, "service": true}),
                    ),
                    tool_step(
                        "bash",
                        json!({"command": "echo $$ > finite.pid; exec sleep 60", "background": true}),
                    ),
                    text_step("Waiting on the finite job."),
                ],
            )
            .build_headless()
            .await
            .unwrap();
        let events = env.project_path("events.jsonl");
        let mut hya = env
            .exec_command("signal.db")
            .args(["--json", "start a service and a finite job"])
            .stdout(std::fs::File::create(&events).unwrap())
            .spawn()
            .unwrap();
        let mut reap = Reap(Vec::new());
        for file in ["service.pid", "finite.pid"] {
            let mut process = None;
            until(file, 15, || {
                process = env
                    .read_project_file(file)
                    .ok()
                    .and_then(|pid| Proc::new(pid.trim().parse().ok()?));
                process.is_some()
            })
            .await;
            reap.0.push(process.unwrap());
        }
        let [service, finite] = reap.0.as_slice() else {
            unreachable!()
        };
        until(
            "assistant turn finished before sending the signal",
            15,
            || {
                std::fs::read_to_string(&events)
                    .unwrap()
                    .lines()
                    .any(|line| {
                        serde_json::from_str::<serde_json::Value>(line).is_ok_and(|e| {
                            e["event"]["type"] == "message_finished"
                                && e["event"]["role"] == "assistant"
                        })
                    })
            },
        )
        .await;
        assert!(service.running() && finite.running());
        let pid = hya.id().unwrap() as libc::pid_t;
        assert_eq!(unsafe { libc::kill(pid, sig) }, 0);
        let status = tokio::time::timeout(Duration::from_secs(5), hya.wait())
            .await
            .unwrap_or_else(|_| panic!("hya did not exit after signal {sig}"))
            .unwrap();
        assert_eq!(status.code(), Some(143), "signal {sig}: {status}");
        assert!(!finite.running(), "finite job survived signal {sig}");
        assert!(service.running(), "service stopped on signal {sig}");
    }
}

/// T2.65 — A service keeps serving after headless exit and a startup sweep.
#[cfg(all(any(target_os = "linux", target_os = "macos"), debug_assertions))]
#[tokio::test]
async fn service_survives_headless_exit_and_startup_sweep() {
    // Use our test executable as the marked control. macOS hides the
    // environment of system executables such as /bin/sleep.
    if std::env::var_os("HYA_E2E_SWEEP_CONTROL").is_some() {
        std::thread::sleep(Duration::from_secs(60));
        return;
    }
    let env = E2eEnvBuilder::new()
        .route(
            ROOT,
            vec![
                tool_step(
                    "bash",
                    json!({
                        "command": "echo $$ > service.pid; exec python3 serve.py",
                        "background": true,
                        "service": true
                    }),
                ),
                bash(
                    "printf '%s' \"$HYA_TOOL_OWNER\" > owner; \
                     for i in {1..100}; do test -s port && break; sleep 0.05; done; \
                     curl -fsS \"http://127.0.0.1:$(cat port)/README.md\"",
                ),
                tool_step("job", json!({"op": "list"})),
                text_step("SERVICE_STARTED"),
                text_step("SWEEP_START_DONE"),
                text_step("SWEEP_START_DONE"),
            ],
        )
        .build_headless()
        .await
        .unwrap();
    std::fs::write(
        env.project_path("serve.py"),
        "import os\nassert 'HYA_TOOL_OWNER' not in os.environ\nfrom http.server import HTTPServer, SimpleHTTPRequestHandler\n\
         server = HTTPServer(('127.0.0.1', 0), SimpleHTTPRequestHandler)\n\
         with open('port', 'w') as port: port.write(str(server.server_port))\n\
         server.serve_forever()\n",
    )
    .unwrap();

    // Inherit a live owner's marker so unrelated sweeps spare the first hya.
    // Skipping mark() alone would still pass that marker to its service.
    let mut marker_owner = tokio::process::Command::new("sleep")
        .arg("300")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let parent = Proc::new(marker_owner.id().unwrap()).unwrap();
    let mut cmd = env.exec_command("service.db");
    #[cfg(target_os = "linux")]
    let ns = std::fs::read_link("/proc/self/ns/pid").unwrap();
    #[cfg(target_os = "linux")]
    let namespace = ns
        .to_str()
        .unwrap()
        .strip_prefix("pid:[")
        .unwrap()
        .trim_end_matches(']');
    #[cfg(target_os = "macos")]
    let namespace = "0";
    let inherited = format!("{namespace}:{}:{}", parent.pid, parent.start);
    cmd.env("HYA_TOOL_OWNER", &inherited)
        .args(["--json", "start a service"]);
    let out = tokio::time::timeout(Duration::from_secs(15), cmd.output()).await;
    let service = env
        .read_project_file("service.pid")
        .ok()
        .and_then(|s| Proc::new(s.trim().parse().unwrap()));
    let _reap = Reap(service.into_iter().collect());
    let out = out
        .expect("hya exited without waiting for the service")
        .unwrap();
    assert!(
        out.status.success(),
        "{}\n{}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout),
    );
    let stream = String::from_utf8(out.stdout).unwrap();
    assert!(stream.contains("SERVICE_STARTED"), "{stream}");
    assert!(
        stream.lines().any(|line| {
            let event = &serde_json::from_str::<serde_json::Value>(line).unwrap()["event"];
            event["type"] == "job_started" && event["service"] == true
        }),
        "service start was not recorded: {stream}"
    );
    assert!(stream.contains("[service]"), "{stream}");
    assert!(
        stream.contains("hya-e2e project"),
        "in-run probe failed: {stream}"
    );
    let service = service.expect("recorded service still exists");
    let pid = service.pid as libc::pid_t;
    assert_eq!(unsafe { libc::getsid(pid) }, pid);
    let port = env.read_project_file("port").unwrap();
    let probe = || async {
        assert!(service.running());
        let body = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{port}/README.md"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, "hya-e2e project\n");
    };
    probe().await;

    // The first hya's watchdog only targets its own marker. A control with
    // the inherited marker proves the startup sweep ran before the final probe.
    marker_owner.kill().await.unwrap();
    let owner = env.read_project_file("owner").unwrap();
    let mut control = tokio::process::Command::new(std::env::current_exe().unwrap())
        .arg("service_survives_headless_exit_and_startup_sweep")
        .env("HYA_E2E_SWEEP_CONTROL", "1")
        .stdout(std::process::Stdio::null())
        .env("HYA_TOOL_OWNER", &inherited)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut next = env.exec_command("sweep.db");
    next.env("HYA_TEST_SWEEP_OWNERS", format!("{owner},{inherited}"))
        .args(["--json", "sweep orphans"]);
    let out = tokio::time::timeout(Duration::from_secs(15), next.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("SWEEP_START_DONE"));
    let status = tokio::time::timeout(Duration::from_secs(10), control.wait())
        .await
        .expect("startup sweep stopped the marked control")
        .unwrap();
    use std::os::unix::process::ExitStatusExt as _;
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    probe().await;
}

#[tokio::test]
async fn finite_job_completion_continues_headless_run() {
    use hya_native_v3_wire::domain::{Envelope, Event, JobEndReason};

    for stops in [
        vec![text_step("Build started.")],
        vec![text_step("Now let me verify the build."); 3],
    ] {
        let expected_requests = stops.len() + 2;
        let mut steps = vec![tool_step(
            "bash",
            json!({"command": "sleep 2; echo build-done", "background": true}),
        )];
        steps.extend(stops);
        steps.push(text_step("FINISHED_AFTER_JOB"));
        let env = E2eEnvBuilder::new()
            .route(ROOT, steps)
            .build_headless()
            .await
            .unwrap();
        let out = run_exec(&env, "finite.db", &[], "run a finite build").await;
        let stream = String::from_utf8(out.stdout).unwrap();
        let events: Vec<_> = stream
            .lines()
            .map(|line| serde_json::from_str::<Envelope>(line).unwrap().event)
            .collect();
        let id = events
            .iter()
            .find_map(|e| match e {
                Event::JobStarted { id, .. } => Some(id),
                _ => None,
            })
            .unwrap();
        let ends: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                Event::JobFinished {
                    id: j,
                    reason,
                    exit_code,
                    ..
                } if j == id => Some((*reason, *exit_code)),
                _ => None,
            })
            .collect();
        assert_eq!(ends, [(JobEndReason::Exited, Some(0))], "{stream}");
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::JobNotified { id: j, .. } if j == id))
        );
        let requests = route_strings(&env, ROOT);
        assert_eq!(requests.len(), expected_requests, "{requests:?}");
        let last = requests.last().unwrap();
        assert!(last.contains(&format!("BACKGROUND JOB {id} FINISHED · exited 0")));
        assert!(last.contains("build-done"));
        assert!(stream.contains("FINISHED_AFTER_JOB"), "{stream}");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn foreground_leftover_warns_and_is_reaped_on_exit() {
    let env = E2eEnvBuilder::new()
        .route(
            ROOT,
            vec![
                bash("nohup sleep 300 >/dev/null 2>&1 & echo $! > child.pid"),
                text_step("DONE_AFTER_NOHUP"),
            ],
        )
        .build_headless()
        .await
        .unwrap();
    let out = run_exec(&env, "foreground.db", &[], "start a foreground child").await;
    let pid = env
        .read_project_file("child.pid")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let proc = Proc::new(pid);
    let _reap = Reap(proc.into_iter().collect());
    let stream = String::from_utf8(out.stdout).unwrap();
    assert!(
        stream.contains("Foreground Bash left processes running"),
        "{stream}"
    );
    assert!(
        stream.contains("background: true, service: true"),
        "{stream}"
    );
    until("foreground child is reaped after hya exits", 10, || {
        proc.is_none_or(|p| !p.running())
    })
    .await;
}
