//! T1.7, T1.8, T2.32–T2.34 — permissions (`once`/`reject`/`always`/mid-session `yolo`),
//! ADR-0026 multi-root Project `ExternalDirectory` scope + `bash` cwd exemption,
//! `--yolo` bypass, `ask_user` / legacy `question` interaction plane, and the direct
//! shell turn's own approval against Deny rules, full and bare plus `hya/direct-shell`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::common::{
    BackendExt as _, E2eEnv, E2eEnvBuilder, E2eError, EnvExt as _, FakeExt as _,
    fake_requests_from, text_step, tool_step, unique_temp_dir,
};
use hya_api::v2 as pb;
use hya_native_v3_wire::domain::SessionId;
use serde_json::{Value, json};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        Self(unique_temp_dir(label).expect("create fixture dir"))
    }
    fn path(&self) -> &Path {
        &self.0
    }
    fn write_file(&self, name: &str, body: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, body).expect("write fixture file");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn create_project(env: &E2eEnv, name: &str, roots: &[&Path]) -> pb::ProjectInfo {
    env.client
        .create_project(&pb::CreateProjectRequest {
            name: name.to_string(),
            roots: roots.iter().map(|r| r.display().to_string()).collect(),
        })
        .await
        .expect("create project")
}

async fn create_session_in_project(env: &E2eEnv, project: &str) -> SessionId {
    let resp = env
        .client
        .create_session(&pb::CreateSessionRequest {
            agent: "hya-bare".into(),
            model: "fake/model".into(),
            workdir: None,
            project_id: project.to_string(),
            ..Default::default()
        })
        .await
        .expect("create session in project");
    resp.session
        .and_then(|s| s.id.parse().ok())
        .expect("session id")
}

async fn prompt_capturing_ask(
    env: &E2eEnv,
    session: SessionId,
    prompt_text: &str,
    reply: &str,
) -> (Result<pb::TurnInfo, E2eError>, Option<Value>) {
    let watch = async {
        let id = env.wait_permission_id(Duration::from_secs(10)).await.ok()?;
        let pending = env.list_permissions().await.ok()?;
        let row = pending
            .as_array()?
            .iter()
            .find(|row| row["id"] == json!(id))?
            .clone();
        env.reply_permission(&id, reply).await.ok()?;
        Some(row)
    };
    tokio::join!(env.prompt(session, prompt_text), watch)
}

fn assert_no_pending(env: &E2eEnv, pending: &Value, context: &str) {
    assert!(
        pending.as_array().is_none_or(Vec::is_empty),
        "{context}; pending={pending}; {}",
        env.diagnostics()
    );
}

/// T1.7, T2.32–T2.34 — manual permissions, multi-root Project scope, bash cwd exemption, and yolo bypass.
#[tokio::test]
async fn permissions_project_scope_and_yolo() {
    manual_permissions_project_scope_and_yolo_switch().await;
    yolo_allows_external_directory().await;
}

async fn manual_permissions_project_scope_and_yolo_switch() {
    let root_a = TempDir::new("scope-root-a");
    let root_b = TempDir::new("scope-root-b");
    let root_d = TempDir::new("scope-root-d");
    let outside = TempDir::new("scope-outside");
    let bash_root = TempDir::new("scope-bash-root");
    let bash_outside = TempDir::new("scope-bash-outside");

    let in_b = root_b.write_file("in-b.txt", "READ_B_MARKER");
    let outside_a = outside.write_file("foo.txt", "READ_C_FOO_MARKER");
    let outside_b = outside.write_file("bar.txt", "READ_C_BAR_MARKER");

    let env = E2eEnvBuilder::new()
        .yolo(false)
        .permission_model("default")
        .build()
        .await
        .expect("e2e env");

    // 1. T1.7: `once` permits disk side effect; `reject` blocks disk side effect.
    let perm_session = env.create_session().await.expect("perm session");
    env.fake
        .push_scripts([
            tool_step(
                "bash",
                json!({ "command": "printf once-ok > e2e-perm-once.txt" }),
            ),
            text_step("PERM_ONCE_DONE"),
            tool_step(
                "bash",
                json!({ "command": "printf reject-leak > e2e-perm-reject.txt" }),
            ),
            text_step("PERM_REJECT_DONE"),
        ])
        .unwrap();
    env.prompt_with_permission_reply(perm_session, "run once", "once", Duration::from_secs(30))
        .await
        .expect("once turn");
    assert_eq!(
        env.read_project_file("e2e-perm-once.txt").unwrap(),
        "once-ok"
    );

    env.prompt_with_permission_reply(
        perm_session,
        "run reject",
        "reject",
        Duration::from_secs(30),
    )
    .await
    .expect("reject turn");
    assert!(
        !env.project_path("e2e-perm-reject.txt").exists(),
        "rejected shell must not write file"
    );

    // 3. T2.32: multi-root Project scope; a read-only ExternalDirectory approval is never saved,
    //    because saved directory rules do not distinguish reads from writes.
    let project1 = create_project(&env, "proj-scope-1", &[root_a.path(), root_b.path()]).await;
    let session1 = create_session_in_project(&env, &project1.id).await;

    let before = env.fake_requests().unwrap().len();
    env.fake
        .push_scripts([
            tool_step("read", json!({ "path": in_b.display().to_string() })),
            text_step("READ_B_DONE"),
        ])
        .unwrap();
    env.prompt(session1, "read in root b")
        .await
        .expect("in-root read must not ask");
    assert_no_pending(
        &env,
        &env.list_permissions().await.unwrap(),
        "root #2 read must never ask",
    );
    assert!(fake_requests_from(&env.fake_requests().unwrap(), before).contains("READ_B_MARKER"));

    let before = env.fake_requests().unwrap().len();
    env.fake
        .push_scripts([
            tool_step("read", json!({ "path": outside_a.display().to_string() })),
            text_step("READ_C_FOO_DONE"),
        ])
        .unwrap();
    let (turn, ask) = prompt_capturing_ask(&env, session1, "read outside foo", "once").await;
    turn.expect("outside read answered once");
    let ask = ask.expect("outside read must ask ExternalDirectory");
    assert_eq!(ask["payload"]["action"], json!("externaldirectory"));
    assert_eq!(ask["payload"]["always"], json!([]));
    assert_eq!(
        ask["payload"]["resource"],
        json!(format!(
            "{}/*",
            std::fs::canonicalize(outside.path()).unwrap().display()
        ))
    );
    assert!(
        fake_requests_from(&env.fake_requests().unwrap(), before).contains("READ_C_FOO_MARKER")
    );

    let session2 = create_session_in_project(&env, &project1.id).await;
    let before = env.fake_requests().unwrap().len();
    env.fake
        .push_scripts([
            tool_step("read", json!({ "path": outside_b.display().to_string() })),
            text_step("READ_C_BAR_DONE"),
        ])
        .unwrap();
    let (turn, ask) = prompt_capturing_ask(&env, session2, "read sibling bar", "once").await;
    turn.expect("sibling session outside read");
    assert!(
        ask.is_some(),
        "an unsaved outside read must ask again in a sibling session"
    );
    assert!(
        fake_requests_from(&env.fake_requests().unwrap(), before).contains("READ_C_BAR_MARKER")
    );

    let project2 = create_project(&env, "proj-scope-2", &[root_d.path()]).await;
    let session3 = create_session_in_project(&env, &project2.id).await;
    env.fake
        .push_scripts([
            tool_step("read", json!({ "path": outside_a.display().to_string() })),
            text_step("READ_C_FOO_AGAIN_DONE"),
        ])
        .unwrap();
    let (turn, ask) =
        prompt_capturing_ask(&env, session3, "read foo from different project", "once").await;
    turn.expect("different project outside read");
    assert!(
        ask.is_some(),
        "a different Project must ask again for the same outside directory"
    );

    // 4. T2.34: `bash` with cwd outside every root asks Action::Bash, NEVER ExternalDirectory.
    let project3 = create_project(&env, "proj-bash-cwd", &[bash_root.path()]).await;
    let bash_session = create_session_in_project(&env, &project3.id).await;
    env.fake
        .push_scripts([
            tool_step(
                "bash",
                json!({
                    "command": "printf bash-cwd-ok > marker.txt",
                    "cwd": bash_outside.path().display().to_string(),
                }),
            ),
            text_step("BASH_CWD_DONE"),
        ])
        .unwrap();
    let mut seen_actions = Vec::new();
    let drain = async {
        loop {
            if let Ok(pending) = env.list_permissions().await
                && let Some(rows) = pending.as_array()
                && let Some(row) = rows.first()
            {
                let id = row["id"].as_str().unwrap_or_default().to_string();
                let action = row["payload"]["action"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                seen_actions.push(action);
                if !id.is_empty() {
                    let _ = env.reply_permission(&id, "once").await;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        result = env.prompt(bash_session, "run bash with outside cwd") => {
            result.expect("bash with outside cwd");
        }
        () = drain => unreachable!(),
    }
    assert!(
        !seen_actions.iter().any(|a| a == "externaldirectory"),
        "bash cwd must never raise ExternalDirectory: {seen_actions:?}"
    );
    assert_eq!(
        std::fs::read_to_string(bash_outside.path().join("marker.txt")).unwrap(),
        "bash-cwd-ok"
    );

    // 5. T1.7: switching mid-session to `yolo` unblocks the pending ask and skips later asks.
    let yolo_session = env.create_session().await.expect("yolo session");
    let info = env
        .get_json(&format!("/v2/sessions/{yolo_session}"))
        .await
        .unwrap();
    assert_eq!(info["permissionMode"], json!("default"));
    env.fake
        .push_scripts([
            tool_step(
                "bash",
                json!({ "command": "printf first > e2e-yolo-first.txt" }),
            ),
            text_step("YOLO_FIRST_DONE"),
            tool_step(
                "bash",
                json!({ "command": "printf second > e2e-yolo-second.txt" }),
            ),
            text_step("YOLO_SECOND_DONE"),
        ])
        .unwrap();
    let switch = async {
        let _ = env
            .wait_permission_id(Duration::from_secs(30))
            .await
            .expect("first shell asks");
        env.patch_json(
            &format!("/v2/sessions/{yolo_session}"),
            &json!({ "permissionMode": "yolo" }),
        )
        .await
        .expect("switch to yolo")
    };
    let (first, updated) = tokio::join!(env.prompt(yolo_session, "first shell"), switch);
    first.expect("first turn finishes after yolo switch");
    assert_eq!(updated["permissionMode"], json!("bypass"));
    assert_eq!(
        env.read_project_file("e2e-yolo-first.txt").unwrap(),
        "first"
    );

    env.prompt(yolo_session, "second shell")
        .await
        .expect("second turn runs without asking");
    assert_eq!(
        env.read_project_file("e2e-yolo-second.txt").unwrap(),
        "second"
    );
    assert_no_pending(
        &env,
        &env.list_permissions().await.unwrap(),
        "nothing pending after yolo switch",
    );
}

async fn yolo_allows_external_directory() {
    let root = TempDir::new("yolo-root");
    let outside = TempDir::new("yolo-outside");
    let target = outside.write_file("yolo-target.txt", "READ_YOLO_MARKER");

    let env = E2eEnvBuilder::new().build().await.expect("e2e env");

    // 1. T2.33: `--yolo` auto-approves reads outside every Project root without asking.
    let project = create_project(&env, "proj-yolo", &[root.path()]).await;
    let session = create_session_in_project(&env, &project.id).await;
    let before = env.fake_requests().unwrap().len();
    env.fake
        .push_scripts([
            tool_step("read", json!({ "path": target.display().to_string() })),
            text_step("READ_YOLO_DONE"),
        ])
        .unwrap();
    env.prompt(session, "read outside file in yolo mode")
        .await
        .expect("yolo outside read");
    assert_no_pending(
        &env,
        &env.list_permissions().await.unwrap(),
        "yolo mode must not raise ExternalDirectory",
    );
    assert!(fake_requests_from(&env.fake_requests().unwrap(), before).contains("READ_YOLO_MARKER"));
}

async fn create_session_at(env: &E2eEnv, workdir: &Path, agent: &str) -> SessionId {
    env.client
        .create_session(&pb::CreateSessionRequest {
            agent: agent.into(),
            model: "fake/model".into(),
            workdir: Some(workdir.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .await
        .unwrap()
        .session
        .unwrap()
        .id
        .parse()
        .unwrap()
}

#[tokio::test]
async fn batch_scheduling_leaves_other_sessions_free_during_shell() {
    use hya_native_v3_wire::domain::Event;
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = TempDir::new("batch-shell");
    let git_log = fixture.path().join("git-status");
    let git = fixture.write_file(
        "git",
        r#"#!/bin/sh
case " $* " in
    *" status --porcelain=v1 -z --untracked-files=all --no-renames "*) printf 'status\n' >> "$HYA_TEST_GIT_LOG" ;;
esac
export PATH="$HYA_TEST_ORIGINAL_PATH"
exec git "$@"
"#,
    );
    std::fs::set_permissions(git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var("PATH").unwrap();
    let env = E2eEnvBuilder::new()
        .bare(true)
        .backend_env("PATH", format!("{}:{path}", fixture.path().display()))
        .backend_env("HYA_TEST_ORIGINAL_PATH", path)
        .backend_env("HYA_TEST_GIT_LOG", git_log.to_string_lossy())
        .build()
        .await
        .unwrap();
    env.fake.route_session(
            "hold shell",
            vec![
                tool_step(
                    "bash",
                    json!({"command": "touch ready; while [ ! -f release ]; do sleep 0.02; done", "timeout": 15}),
                ),
                text_step("hold done"),
            ],
        ).unwrap();
    env.fake
        .route_session(
            "concurrent read",
            vec![
                tool_step("read", json!({"path": "README.md"})),
                text_step("read done"),
            ],
        )
        .unwrap();
    env.fake.route_session(
            "shell batch",
            vec![
                hya_e2e::ScriptStep::ToolCalls(vec![
                    ("bash".into(), json!({
                        "command": "touch first; while [ ! -f second ] || [ ! -f input.txt ]; do sleep 0.02; done; printf first-%s finished",
                        "timeout": 10,
                    })),
                    ("shell".into(), json!({
                        "command": "while [ ! -f first ]; do sleep 0.02; done; touch second",
                        "timeout": 10,
                    })),
                    // Both shells must overlap, and the independent write must run before they finish.
                    ("write".into(), json!({"path": "input.txt", "content": "batch-input"})),
                    ("read".into(), json!({"path": "input.txt"})),
                ]),
                text_step("batch done"),
            ],
        ).unwrap();
    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(env.backend.project())
            .status()
            .unwrap()
            .success()
    );
    let holder = env.create_session().await.unwrap();
    let reader = env.create_session().await.unwrap();
    let (held, read) = tokio::join!(env.prompt(holder, "hold shell"), async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !env.project_path("ready").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("shell started");
        let read = tokio::time::timeout(
            Duration::from_secs(5),
            env.prompt(reader, "concurrent read"),
        )
        .await;
        std::fs::write(env.project_path("release"), "").unwrap();
        read
    });
    held.unwrap();
    read.expect("same-directory read must finish before the shell is released")
        .unwrap();
    assert!(
        env.fake_requests()
            .unwrap()
            .iter()
            .any(|r| r["messages"].to_string().contains("hya-e2e project")),
        "the read must return file content"
    );

    let before = env.fake_requests().unwrap().len();
    let batch = env.create_session().await.unwrap();
    env.prompt(batch, "shell batch").await.unwrap();
    assert!(fake_requests_from(&env.fake_requests().unwrap(), before).contains("first-finished"));
    let events = env.events(batch, None).await.unwrap();
    let read = events
        .iter()
        .find_map(|e| match &e.event {
            Event::ToolCallRequested { call, name, .. } if name.as_str() == "read" => Some(*call),
            _ => None,
        })
        .expect("read requested");
    assert!(events.iter().any(|e| matches!(
        &e.event,
        Event::ToolResult { call, output, .. } if *call == read && output.to_string().contains("batch-input")
    )), "{events:?}");
    assert!(
        events
            .iter()
            .all(|e| !matches!(e.event, Event::ToolError { .. })),
        "{events:?}"
    );
    assert!(!git_log.exists(), "daemon ran a Bash Git snapshot");
}

#[tokio::test]
#[ignore = "installs official coding-extras and plan bundles from the registry"]
async fn batch_scheduling_leaves_other_sessions_free_during_questions() {
    let other = TempDir::new("batch-other");
    let mut env = E2eEnvBuilder::new().build_headless().await.unwrap();
    env.fake
        .route_session(
            "hold ask_user",
            vec![
                tool_step(
                    "ask_user",
                    json!({"questions": [{
                        "header": "Hold", "question": "Continue?", "options": [
                            {"label": "Yes", "description": "Continue"},
                            {"label": "No", "description": "Stop"}
                        ],
                    }]}),
                ),
                text_step("ask done"),
            ],
        )
        .unwrap();
    env.fake
        .route_session(
            "hold plan_exit",
            vec![tool_step("plan_exit", json!({})), text_step("plan done")],
        )
        .unwrap();
    for bundle in [
        "hya/core-agents",
        "hya/coding-extras@0.2.2",
        "hya/plan@0.2.1",
    ] {
        let installed = env
            .backend
            .bundle_cli(&["bundle", "install", "-y", bundle])
            .unwrap();
        assert!(
            installed.status.success(),
            "{bundle}: {}",
            String::from_utf8_lossy(&installed.stderr)
        );
    }
    env.reopen().unwrap();

    let workdir = env.backend.project();
    let (peer_url, _peer) = super::p03_mcp_and_custom_resources::scheduler_peer().await;
    let mut blocked = Vec::new();
    for (tool, agent) in [("ask_user", "hya-main"), ("plan_exit", "hya-plan")] {
        let holder = create_session_at(&env, &workdir, agent).await;
        let same = create_session_at(&env, &workdir, "hya-main").await;
        let different = create_session_at(&env, other.path(), "hya-main").await;
        let (_same_mcp, _different_mcp) = tokio::join!(
            super::p03_mcp_and_custom_resources::attach_scheduler_peer(&env, same, &peer_url),
            super::p03_mcp_and_custom_resources::attach_scheduler_peer(&env, different, &peer_url)
        );
        let marker = format!("same directory during {tool}");
        let other_marker = format!("different directory during {tool}");
        for prompt in [&marker, &other_marker] {
            env.fake
                .route_session(
                    prompt,
                    [
                        tool_step(
                            "bash",
                            json!({"command": format!("printf done > {tool}-bash.txt")}),
                        ),
                        tool_step("mcp__scheduler__probe", json!({})),
                        text_step("other done"),
                    ],
                )
                .unwrap();
        }
        let before = env.fake_requests().unwrap().len();
        let (held, other_calls) = tokio::join!(env.prompt(holder, format!("hold {tool}")), async {
            let question = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let pending = env
                        .client
                        .list_interactions(Some(pb::InteractionType::Question))
                        .await
                        .unwrap();
                    if let Some(question) = pending
                        .into_iter()
                        .find(|q| q.session == holder.to_string())
                    {
                        break question;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("question posted to the interaction plane");
            let other_calls = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::try_join!(
                    env.prompt(same, &marker),
                    env.prompt(different, &other_marker)
                )
            })
            .await;
            env.client
                .respond_interaction(
                    &question.id,
                    &pb::RespondInteractionRequest {
                        response: Some(pb::respond_interaction_request::Response::Question(
                            pb::QuestionResponse {
                                rejected: true,
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            other_calls
        });
        held.unwrap();
        let Ok(other_calls) = other_calls else {
            blocked.push(tool);
            continue;
        };
        other_calls.unwrap();
        let requests = fake_requests_from(&env.fake_requests().unwrap(), before);
        assert_eq!(
            requests.matches("scheduler-probe-ok").count(),
            2,
            "{requests}"
        );
        for dir in [workdir.as_path(), other.path()] {
            assert_eq!(
                std::fs::read_to_string(dir.join(format!("{tool}-bash.txt"))).unwrap(),
                "done"
            );
        }
    }
    assert!(
        blocked.is_empty(),
        "other sessions blocked by pending {blocked:?}"
    );
}
