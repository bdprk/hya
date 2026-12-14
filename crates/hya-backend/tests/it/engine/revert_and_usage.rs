//! Session revert/unrevert, per-round model usage attribution, bundle usage
//! tree reads, and calibrated token accounting.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::engine::support;

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::provider_test_support::{FakeProvider, FakeStep};
use async_trait::async_trait;
use futures::stream;
use hya_backend::core_kernel::kernel::request::projection_to_messages;
use hya_backend::engine::bundle_apis::session_usage_report;
use hya_backend::engine::{
    AgentSpec, CalibratedTokenizer, EventBus, HostSessionReads, RevertError, RevertTarget,
    SessionEngine, StoreSessionReads, TokenAccounting, TokenAccountingMode, TokenSource, Tokenizer,
    UsageScope,
};
use hya_backend::provider::{
    Capabilities, CompletionRequest, EventStream, Provider, ProviderError, ProviderRouter,
    ReasoningReplayPolicy,
};
use hya_backend::store::SessionStore;
use hya_backend::tool::{PermissionPlane, PermissionPolicy};
use hya_native_v3_wire::domain::{
    AgentName, Event, FileState, FinishReason, Message, MessageId, ModelRef, Part, PartId,
    Projection, Role, SessionId, TokenUsage, ToolCallId, ToolName, ToolPartState, UsagePurpose,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Session revert / unrevert
// ---------------------------------------------------------------------------

struct RecordingProvider {
    inner: FakeProvider,
    users: Arc<Mutex<Vec<Vec<String>>>>,
}

#[async_trait]
impl Provider for RecordingProvider {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities> {
        self.inner.capabilities(model)
    }

    async fn stream(
        &self,
        req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        let users = req
            .messages
            .iter()
            .filter_map(|m| match m {
                Message::User { parts, .. } => Some(
                    parts
                        .iter()
                        .filter_map(|p| match p {
                            Part::Text { text, .. } => Some(text.clone()),
                            _ => None,
                        })
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect();
        self.users.lock().unwrap().push(users);
        self.inner.stream(req, session, message).await
    }
}

struct RevertFixture {
    engine: SessionEngine,
    session: SessionId,
    agent: AgentSpec,
    users: Arc<Mutex<Vec<Vec<String>>>>,
}

async fn revert_fixture(dir: &Path, script: Vec<Vec<FakeStep>>) -> RevertFixture {
    let users = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(RecordingProvider {
        inner: FakeProvider::scripted_turns(script),
        users: Arc::clone(&users),
    });
    let engine = support::engine_with_provider(provider, crate::common::bypass()).await;
    let session = support::create_root_session(&engine, "hya-main", "fake", dir).await;
    let mut agent = support::agent_spec("hya-main", "fake", dir);
    agent.system_prompt = "x".into();
    RevertFixture {
        engine,
        session,
        agent,
        users,
    }
}

fn tool_turn(name: &str, input: serde_json::Value) -> Vec<Vec<FakeStep>> {
    vec![
        vec![
            FakeStep::ToolCall {
                name: name.into(),
                input,
            },
            FakeStep::Finish(FinishReason::ToolCalls),
        ],
        vec![
            FakeStep::Text("done".into()),
            FakeStep::Finish(FinishReason::Stop),
        ],
    ]
}

fn text_turn(text: &str) -> Vec<Vec<FakeStep>> {
    vec![vec![
        FakeStep::Text(text.into()),
        FakeStep::Finish(FinishReason::Stop),
    ]]
}

impl RevertFixture {
    async fn prompt(&self, text: &str) -> MessageId {
        let user = self
            .engine
            .admit_user_prompt(self.session, text.into())
            .await
            .unwrap();
        self.engine
            .run_turn(self.session, &self.agent, CancellationToken::new())
            .await
            .unwrap();
        user
    }

    async fn visible(&self) -> Vec<MessageId> {
        self.engine
            .store()
            .read_projection(self.session)
            .await
            .unwrap()
            .session
            .messages
            .iter()
            .map(|m| m.id)
            .collect()
    }
}

fn read_opt(path: &Path) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

fn git_cmd(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .args(["-c", "user.email=t@t", "-c", "user.name=t"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
}

#[tokio::test]
async fn reported_uri_preserves_the_declared_local_write_for_undo() {
    undo_mixed_write(false, true).await;
}

#[tokio::test]
async fn reported_uri_and_local_directory_preserve_the_child_write_for_undo() {
    undo_mixed_write(true, true).await;
    undo_mixed_write(true, false).await;
}

async fn undo_mixed_write(directory: bool, existing: bool) {
    use hya_backend::tool::effects::{
        Candidate, EffectClass, EffectQuery, EffectSelector, Exclusivity, ReportedEffects,
    };
    struct Query(bool);
    impl EffectQuery for Query {
        fn query<'a>(
            &'a self,
            _: &'a Path,
            calls: &'a [Candidate<'a>],
        ) -> futures::future::BoxFuture<
            'a,
            Result<Vec<ReportedEffects>, hya_backend::tool::ToolError>,
        > {
            Box::pin(async move {
                assert_eq!(calls.len(), 1);
                Ok(vec![ReportedEffects {
                    class: EffectClass::WorkspaceWrite,
                    exclusivity: Exclusivity::Concurrent,
                    reads: vec![],
                    writes: if self.0 {
                        vec!["out".into(), "virt://entry".into()]
                    } else {
                        vec!["virt://entry".into()]
                    },
                }])
            })
        }
    }
    let tools = support::stand_in_registry();
    let mut write = tools
        .resolve("write")
        .unwrap()
        .with_effect_selector(Some(EffectSelector {
            effect_class: EffectClass::WorkspaceWrite,
            exclusivity: Some(Exclusivity::Concurrent),
            read_set: vec![],
            write_set: if directory {
                vec![]
            } else {
                vec!["/path".into()]
            },
        }));
    write.effect_query = Some(Arc::new(Query(directory)));
    tools.remove("write");
    tools.register_resolved(write, &[], None).unwrap();
    let dir = support::TestDir::new("revert-uri");
    let file = dir.path().join("out/local.txt");
    let input_path = if existing {
        std::fs::create_dir(dir.path().join("out")).unwrap();
        std::fs::write(&file, "before").unwrap();
        std::os::unix::fs::symlink("local.txt", dir.path().join("out/link.txt")).unwrap();
        "out/link.txt"
    } else {
        "out/local.txt"
    };
    let write = tool_turn("write", json!({"path":input_path,"content":"after"}));
    let mut script = write.clone();
    if existing {
        script.extend(tool_turn(
            "edit",
            json!({"path":input_path,"old":"after","new":"middle"}),
        ));
        if directory {
            script.extend(tool_turn(
                "write",
                json!({"path":"out/local.txt","content":"after"}),
            ));
        } else {
            script.extend(write);
        }
    }
    let provider = FakeProvider::scripted_turns(script);
    let engine = support::engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(Arc::new(provider))),
        support::test_runtime(Arc::new(tools)),
        crate::common::bypass(),
    )
    .await;
    let session = support::create_root_session(&engine, "hya-main", "fake", dir.path()).await;
    let agent = support::agent_spec("hya-main", "fake", dir.path());
    let prompt = async |text: &str| {
        let user = engine
            .admit_user_prompt(session, text.into())
            .await
            .unwrap();
        engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .unwrap();
        user
    };
    prompt("write").await;
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "after");
    let first = engine.replay(session).await.unwrap();
    let undo = engine
        .revert_session(session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(undo.files.len(), 1, "{:?}", undo.files);
    assert!(undo.files[0].error.is_none(), "{:?}", undo.files);
    assert_eq!(read_opt(&file).as_deref(), existing.then_some("before"));
    engine.unrevert_session(session).await.unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "after");
    if existing {
        // Undo the first edit once whether the second write names the
        // same link or its target and restores the initial bytes.
        let edit = prompt("edit").await;
        assert_eq!(read_opt(&file).as_deref(), Some("middle"));
        prompt("write").await;
        assert_eq!(read_opt(&file).as_deref(), Some("after"));
        let undo = engine
            .revert_session(session, RevertTarget::Message(edit))
            .await
            .unwrap();
        assert_eq!(
            read_opt(&file).as_deref(),
            Some("after"),
            "{:?}",
            undo.files
        );
        assert_eq!(undo.files.len(), 1);
        assert!(undo.files[0].error.is_none(), "{:?}", undo.files);
    }
    // The file watch reports the target name even if the tool used a link.
    for entry in first {
        if let Event::FilesObserved {
            external: true,
            files,
            ..
        } = entry.event
        {
            assert!(
                !files
                    .iter()
                    .any(|f| f.path.ends_with("/out/local.txt") && f.size == Some(5)),
                "own write reported as external: {files:?}"
            );
        }
    }
}

#[tokio::test]
async fn undo_does_not_follow_a_replaced_destination() {
    for redo in [false, true] {
        let dir = support::TestDir::new("revert-replaced-destination");
        let root = dir.path().canonicalize().unwrap();
        let (link, a, b) = (root.join("link"), root.join("a"), root.join("b"));
        std::fs::write(&a, "original").unwrap();
        std::fs::write(&b, "unrelated").unwrap();
        std::os::unix::fs::symlink("a", &link).unwrap();
        let fx = revert_fixture(
            &root,
            tool_turn("write", json!({"path":"link","content":"tool"})),
        )
        .await;
        fx.prompt("write").await;
        assert_eq!(read_opt(&a).as_deref(), Some("tool"));
        let undo = || {
            fx.engine
                .revert_session(fx.session, RevertTarget::LastUserMessage)
        };
        if redo {
            assert!(undo().await.unwrap().files[0].error.is_none());
            // A matching snapshot alone must not let redo follow a different link.
            std::fs::write(&b, "original").unwrap();
        }
        std::fs::rename(&a, root.join("c")).unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("c", &link).unwrap();
        std::os::unix::fs::symlink("b", &a).unwrap();
        let files = if redo {
            fx.engine.unrevert_session(fx.session).await.unwrap()
        } else {
            undo().await.unwrap().files
        };
        let untouched = if redo { "original" } else { "unrelated" };
        assert_eq!(read_opt(&b).as_deref(), Some(untouched), "{files:?}");
        assert_eq!(
            read_opt(&link).as_deref(),
            Some(if redo { "original" } else { "tool" })
        );
        assert!(files[0].error.is_some(), "{files:?}");
    }
}

#[tokio::test]
async fn chained_undo_keeps_an_observed_change_without_a_restorable_preimage() {
    let dir = support::TestDir::new("undo-observed");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("a.txt");
    let script = [
        tool_turn("write", json!({"path":"a.txt","content":"first"})),
        text_turn("observed"),
    ]
    .concat();
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("create").await;
    let second = fx.prompt("observe").await;
    std::fs::write(&file, "shell").unwrap();
    fx.engine
        .store()
        .append_event(
            fx.session,
            &Event::FilesChanged {
                session: fx.session,
                message: *fx.visible().await.last().unwrap(),
                call: None,
                files: vec![hya_native_v3_wire::domain::FileChange {
                    path: file.to_str().unwrap().into(),
                    before: FileState::Omitted {
                        size: 5,
                        reason: "concurrent write".into(),
                    },
                    observed: true,
                    pinned: true,
                }],
            },
        )
        .await
        .unwrap();
    for message in [second, first] {
        let undo = fx
            .engine
            .revert_session(fx.session, RevertTarget::Message(message))
            .await
            .unwrap();
        assert_eq!(
            read_opt(&file).as_deref(),
            Some("shell"),
            "{:?}",
            undo.files
        );
        assert_eq!(undo.files.len(), 1);
        assert!(undo.files[0].observed && !undo.files[0].restored.restorable());
    }
    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("shell"));
}

#[tokio::test]
async fn skipped_link_does_not_name_a_later_write_to_a_stable_destination() {
    let dir = support::TestDir::new("revert-skipped-link");
    let root = dir.path().canonicalize().unwrap();
    let link = root.join("link");
    let target = root.join("target");
    let other = root.join("other");
    std::fs::write(&target, "before").unwrap();
    std::fs::write(&other, "other").unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let script = [
        text_turn("moved"),
        tool_turn("write", json!({"path":"link","content":"edited"})),
    ]
    .concat();
    let fx = revert_fixture(&root, script).await;
    fx.prompt("link moved during write").await;
    let message = *fx.visible().await.last().unwrap();
    // Two tool calls can record changes under the same assistant message.
    for before in [
        FileState::Absent,
        FileState::Omitted {
            size: 0,
            reason: "link target changed during write".into(),
        },
    ] {
        fx.engine
            .store()
            .append_event(
                fx.session,
                &Event::FilesChanged {
                    session: fx.session,
                    message,
                    call: None,
                    files: vec![hya_native_v3_wire::domain::FileChange {
                        path: link.to_str().unwrap().into(),
                        before,
                        observed: false,
                        pinned: false,
                    }],
                },
            )
            .await
            .unwrap();
    }
    fx.prompt("stable write").await;
    assert_eq!(read_opt(&target).as_deref(), Some("edited"));
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&other, &link).unwrap();
    fx.engine
        .revert_session(fx.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(read_opt(&other).as_deref(), Some("other"));
    assert_eq!(read_opt(&target).as_deref(), Some("before"));
}

#[tokio::test]
async fn undo_uses_the_destination_at_write_time_even_if_a_link_moves() {
    let dir = support::TestDir::new("revert-retarget");
    let root = dir.path().canonicalize().unwrap();
    let (link, a, b) = (root.join("link"), root.join("a"), root.join("b"));
    std::fs::write(&a, "x").unwrap();
    std::fs::write(&b, "y").unwrap();
    std::os::unix::fs::symlink("a", &link).unwrap();
    let script = [
        tool_turn("write", json!({"path":"link","content":"new"})),
        tool_turn("write", json!({"path":"b","content":"x"})),
    ]
    .concat();
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("write link").await;
    fx.prompt("write b").await;
    assert_eq!(read_opt(&a).as_deref(), Some("new"));
    assert_eq!(read_opt(&b).as_deref(), Some("x"));
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink("b", &link).unwrap();
    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(first))
        .await
        .unwrap();
    assert_eq!(read_opt(&b).as_deref(), Some("y"), "{:?}", undo.files);
    assert_eq!(read_opt(&a).as_deref(), Some("x"));
    assert_eq!(undo.files.len(), 2);
    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&a).as_deref(), Some("new"));
    assert_eq!(read_opt(&b).as_deref(), Some("x"));
}

// APFS requires valid UTF-8 file names.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn undo_does_not_replace_non_utf8_target_names_with_lossy_strings() {
    use std::os::unix::ffi::OsStrExt;
    for undo_earlier in [false, true] {
        let dir = support::TestDir::new("revert-raw-link");
        let root = dir.path().canonicalize().unwrap();
        let file = root.join(std::ffi::OsStr::from_bytes(b"file-\xff"));
        let other = root.join("file-\u{fffd}");
        std::fs::write(&file, "x").unwrap();
        std::fs::write(&other, "y").unwrap();
        let script = ["earlier", "y"]
            .map(|value| tool_turn("write", json!({"path":"link","content":value})))
            .concat();
        let fx = revert_fixture(&root, script).await;
        fx.prompt("ordinary file").await;
        std::fs::remove_file(root.join("link")).unwrap();
        std::os::unix::fs::symlink(&file, root.join("link")).unwrap();
        fx.prompt("write").await;
        assert_eq!(read_opt(&file).as_deref(), Some("y"));
        let undo = fx
            .engine
            .revert_session(fx.session, RevertTarget::LastUserMessage)
            .await
            .unwrap();
        assert_eq!(read_opt(&other).as_deref(), Some("y"), "{:?}", undo.files);
        assert_eq!(read_opt(&file).as_deref(), Some("x"), "{:?}", undo.files);
        if undo_earlier {
            let earlier = fx
                .engine
                .revert_session(fx.session, RevertTarget::LastUserMessage)
                .await
                .unwrap();
            assert!(earlier.files[0].error.is_some());
            assert_eq!(read_opt(&file).as_deref(), Some("x"));
        }
        let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
        assert_eq!(read_opt(&file).as_deref(), Some("y"), "{redo:?}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn redo_keeps_the_pinned_destination_when_an_earlier_undo_followed_a_link() {
    use std::os::unix::ffi::OsStrExt;
    let dir = support::TestDir::new("revert-pinned-redo");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join(std::ffi::OsStr::from_bytes(b"file-\xff"));
    let link = root.join("link");
    std::fs::write(&file, "base").unwrap();
    std::os::unix::fs::symlink(&file, &link).unwrap();
    let script = ["x", "y"]
        .map(|value| tool_turn("write", json!({"path":"link","content":value})))
        .concat();
    let fx = revert_fixture(&root, script).await;
    fx.prompt("link").await;
    std::fs::remove_file(&link).unwrap();
    std::fs::write(&link, "x").unwrap();
    fx.prompt("ordinary file").await;
    let undo = || {
        fx.engine
            .revert_session(fx.session, RevertTarget::LastUserMessage)
    };
    undo().await.unwrap();
    assert_eq!(read_opt(&link).as_deref(), Some("x"));
    std::fs::rename(&link, root.join("moved")).unwrap();
    std::os::unix::fs::symlink(&file, &link).unwrap();
    undo().await.unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("base"));
    let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("base"), "{redo:?}");
    assert!(redo[0].error.is_some());
}

#[tokio::test]
async fn undo_and_redo_keep_the_name_already_in_the_session_history() {
    for upgrade_before_write in [true, false] {
        let dir = support::TestDir::new("revert-existing-link");
        let root = dir.path().canonicalize().unwrap();
        let link = root.join("link");
        std::fs::write(&link, "a").unwrap();
        let second = if upgrade_before_write {
            tool_turn("write", json!({"path":"link","content":"c"}))
        } else {
            text_turn("c")
        };
        let fx = revert_fixture(&root, [text_turn("b"), second].concat()).await;
        // Replay the original event shape, before resolved destinations were recorded.
        let legacy_write = async |content: &str| {
            use hya_backend::core_kernel::kernel::file_snapshot::BatchBlobBudget;
            let store = fx.engine.store();
            let before = BatchBlobBudget::default()
                .snapshot_path(store, fx.session, &link)
                .await
                .unwrap();
            let user = fx.prompt(content).await;
            std::fs::write(&link, content).unwrap();
            store
                .append_event(
                    fx.session,
                    &Event::FilesChanged {
                        session: fx.session,
                        message: *fx.visible().await.last().unwrap(),
                        call: None,
                        files: vec![
                            serde_json::from_value(json!({"path":link,"before":before})).unwrap(),
                        ],
                    },
                )
                .await
                .unwrap();
            user
        };
        let first = legacy_write("b").await;
        let make_link = || {
            std::fs::rename(&link, root.join("target")).unwrap();
            std::os::unix::fs::symlink("target", &link).unwrap();
        };
        if upgrade_before_write {
            make_link();
            fx.prompt("second").await;
        } else {
            legacy_write("c").await;
        }
        fx.engine
            .revert_session(fx.session, RevertTarget::LastUserMessage)
            .await
            .unwrap();
        assert_eq!(read_opt(&link).as_deref(), Some("b"));
        if !upgrade_before_write {
            make_link();
        }
        std::fs::write(&link, "external").unwrap();
        fx.engine
            .revert_session(fx.session, RevertTarget::Message(first))
            .await
            .unwrap();
        assert_eq!(read_opt(&link).as_deref(), Some("a"));
        let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
        assert_eq!(redo.len(), 1, "{redo:?}");
        assert!(redo[0].error.is_none());
        assert_eq!(read_opt(&link).as_deref(), Some("external"));
    }
}

async fn write_revert_redo_and_prompt_commit() {
    let dir = support::TestDir::new("revert-write");
    let canon = dir.path().canonicalize().unwrap();
    let a = canon.join("a.txt");
    let script = [
        tool_turn("write", json!({"path": "a.txt", "content": "one"})),
        tool_turn("write", json!({"path": "a.txt", "content": "two"})),
        text_turn("three"),
    ]
    .concat();
    let fx = revert_fixture(&canon, script).await;
    let u1 = fx.prompt("first").await;
    let u2 = fx.prompt("second").await;
    assert_eq!(read_opt(&a).as_deref(), Some("two"));
    let all = fx.visible().await;
    assert_eq!(all.len(), 4);

    let projection = fx.engine.store().read_projection(fx.session).await.unwrap();
    let changes: Vec<_> = projection
        .session
        .messages
        .iter()
        .filter(|m| m.role == Role::Assistant)
        .map(|m| m.file_changes.clone())
        .collect();
    assert_eq!(changes[0][0].path, a.to_string_lossy());
    assert_eq!(changes[0][0].before, FileState::Absent);
    assert!(matches!(
        changes[1][0].before,
        FileState::Stored { size: 3, .. }
    ));
    assert_eq!(projection.session.files[a.to_str().unwrap()].size, Some(3));
    let events = fx.engine.replay(fx.session).await.unwrap();
    assert_eq!(
        events
            .windows(2)
            .filter(|pair| matches!(
                (&pair[0].event, &pair[1].event),
                (
                    Event::ToolResult { .. },
                    Event::FilesObserved {
                        external: false,
                        ..
                    }
                )
            ))
            .count(),
        2
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.event, Event::FilesObserved { external: true, .. }))
    );

    // Revert u2 -> "one"; revert u1 -> deleted; unrevert -> "two".
    let outcome = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(u2))
        .await
        .unwrap();
    assert_eq!(outcome.message, u2);
    assert_eq!(read_opt(&a).as_deref(), Some("one"));
    assert_eq!(fx.visible().await, all[..2].to_vec());

    let outcome = fx
        .engine
        .revert_session(fx.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(outcome.message, u1);
    assert!(!a.exists());
    assert!(fx.visible().await.is_empty());

    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&a).as_deref(), Some("two"));
    assert_eq!(fx.visible().await, all);
    assert!(
        fx.engine
            .store()
            .read_projection(fx.session)
            .await
            .unwrap()
            .session
            .revert
            .is_none()
    );

    // Revert u2 and send a new prompt: commits the revert and hides u2 from the model.
    fx.engine
        .revert_session(fx.session, RevertTarget::Message(u2))
        .await
        .unwrap();
    let u3 = fx.prompt("third").await;
    assert_eq!(
        fx.users.lock().unwrap().last().unwrap(),
        &["first", "third"]
    );
    assert_eq!(fx.visible().await[0], u1);
    assert_eq!(fx.visible().await[2], u3);
    assert!(matches!(
        fx.engine.unrevert_session(fx.session).await,
        Err(RevertError::NoRevertPending)
    ));
}

#[tokio::test]
async fn workspace_restore_retries_after_lost_reply_and_preserves_local_redo() {
    use futures::future::BoxFuture;
    use hya_backend::engine::{RuntimeSource, RuntimeSourceId, RuntimeSourceOwner};
    use hya_backend::tool::host_runtime::{DriverReport, DriverRequest, HostError, NativeDriver};

    const LARGE: usize = 2 * 1024 * 1024 + 1;

    #[derive(Default)]
    struct Driver(Mutex<Option<serde_json::Value>>);
    impl NativeDriver for Driver {
        fn name(&self) -> &str {
            "hya.workspace.v1"
        }
        fn run<'a>(
            &'a self,
            request: DriverRequest,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<DriverReport, HostError>> {
            Box::pin(async move {
                let file = request.workdir.join("shared.txt");
                let current = std::fs::read_to_string(&file).unwrap();
                let args = request.args;
                let report = |stdout: String| {
                    Ok(DriverReport {
                        stdout,
                        ..Default::default()
                    })
                };
                if args["action"] == "state" {
                    return report(current);
                }
                if request.workdir.join("refuse").exists() {
                    return Ok(DriverReport {
                        exit_code: 1,
                        stderr: "restore declined".into(),
                        ..Default::default()
                    });
                }
                let target = args["target"].as_str().unwrap();
                let mut last = self.0.lock().unwrap();
                if last.as_ref() == Some(&args) && args["operation_id"].is_string() {
                    assert_eq!(current, target);
                    return report(current);
                }
                if args["expected"] != current {
                    return Ok(DriverReport {
                        exit_code: 1,
                        stderr: "revision mismatch".into(),
                        ..Default::default()
                    });
                }
                std::fs::write(&file, target).unwrap();
                let large = request.workdir.join("large.txt");
                if target == "after" {
                    std::fs::write(large, vec![b'x'; LARGE]).unwrap();
                } else if target == "before" {
                    std::fs::write(large, "small").unwrap();
                } else {
                    std::fs::write(large, "base").unwrap();
                }
                if last.is_none() {
                    *last = Some(args);
                    return Err(HostError::Cancelled);
                }
                assert_ne!(last.as_ref().unwrap()["operation_id"], args["operation_id"]);
                report(target.into())
            })
        }
    }
    struct Owner(Vec<Arc<dyn NativeDriver>>);
    impl RuntimeSourceOwner for Owner {
        fn drivers(&self) -> &[Arc<dyn NativeDriver>] {
            &self.0
        }
    }

    let runtime = support::builtin_test_runtime();
    runtime
        .refresh(|r| {
            r.upsert_sources(vec![RuntimeSource::new(
                RuntimeSourceId::bundle("acme/files"),
                [1; 32],
                Arc::new(Owner(vec![Arc::new(Driver::default())])),
                vec![],
            )])
        })
        .unwrap();
    let dir = support::TestDir::new("workspace-retry");
    let file = dir.path().join("shared.txt");
    std::fs::write(&file, "first").unwrap();
    let local = dir.path().join("local.txt");
    let redirected = dir.path().join("redirected.txt");
    std::fs::write(&redirected, "original").unwrap();
    let large = dir.path().join("large.txt");
    std::fs::write(&large, "base").unwrap();
    let refuse = dir.path().join("refuse");
    std::fs::write(&local, "original").unwrap();
    let mut script = tool_turn("write", json!({"path":"shared.txt","content":"after"}));
    script[0].insert(
        0,
        FakeStep::ToolCall {
            name: "write".into(),
            input: json!({"path":"redirected.txt","content":"edited"}),
        },
    );
    script[0].insert(
        0,
        FakeStep::ToolCall {
            name: "write".into(),
            input: json!({"path":"large.txt", "content":"x".repeat(LARGE)}),
        },
    );
    script[0].insert(
        0,
        FakeStep::ToolCall {
            name: "write".into(),
            input: json!({"path":"local.txt", "content":"tool"}),
        },
    );
    let mut first = tool_turn("write", json!({"path":"shared.txt","content":"before"}));
    first[0].insert(
        0,
        FakeStep::ToolCall {
            name: "write".into(),
            input: json!({"path":"large.txt","content":"small"}),
        },
    );
    first.extend(script);
    let provider = FakeProvider::scripted_turns(first);
    let engine = support::engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(Arc::new(provider))),
        runtime,
        crate::common::bypass(),
    )
    .await;
    let session = support::create_root_session(&engine, "hya-main", "fake", dir.path()).await;
    let agent = support::agent_spec("hya-main", "fake", dir.path());
    let earlier = engine
        .admit_user_prompt(session, "first".into())
        .await
        .unwrap();
    engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "before");
    assert_eq!(read_opt(&large).as_deref(), Some("small"));
    let user = engine
        .admit_user_prompt(session, "write".into())
        .await
        .unwrap();
    engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "after");
    assert_eq!(std::fs::metadata(&large).unwrap().len(), LARGE as u64);
    let undo = || engine.revert_session(session, RevertTarget::LastUserMessage);
    // A refused attempt must not freeze the redo preimages of a later attempt.
    std::fs::write(&refuse, "").unwrap();
    assert!(matches!(undo().await, Err(RevertError::Workspace(_))));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "after");
    std::fs::remove_file(&refuse).unwrap();
    std::fs::write(&local, "manual").unwrap();
    // The next attempt commits remotely but loses the reply.
    assert!(matches!(undo().await, Err(RevertError::Workspace(_))));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "before");
    let projection = engine.store().read_projection(session).await.unwrap();
    assert!(projection.session.messages.iter().any(|m| m.id == user));
    // A refusal on a different target must not invalidate the pending retry.
    assert!(matches!(
        engine
            .revert_session(session, RevertTarget::Message(earlier))
            .await,
        Err(RevertError::Workspace(_))
    ));
    let undo = undo().await.unwrap();
    assert_eq!(undo.files.len(), 4);
    assert_eq!(read_opt(&large).as_deref(), Some("small"));
    let oversized = undo
        .files
        .iter()
        .find(|f| f.path.ends_with("/large.txt"))
        .unwrap();
    assert!(!oversized.saved.restorable());
    assert!(oversized.error.is_none(), "{oversized:?}");
    assert!(
        undo.files
            .iter()
            .filter(|f| f.path != oversized.path)
            .all(|f| f.can_redo() && f.saved != f.restored),
        "{:?}",
        undo.files
    );
    assert_eq!(std::fs::read_to_string(&local).unwrap(), "original");
    // The second undo must keep the driver's original redo state.
    engine
        .revert_session(session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(read_opt(&large).as_deref(), Some("base"));
    // A matching destination after the driver returned may be a different file.
    let moved = dir.path().join("moved.txt");
    std::fs::rename(&redirected, &moved).unwrap();
    std::fs::write(dir.path().join("other.txt"), "edited").unwrap();
    std::os::unix::fs::symlink("other.txt", &redirected).unwrap();
    let redo = engine.unrevert_session(session).await.unwrap();
    assert!(
        redo.iter()
            .any(|f| f.path.ends_with("/redirected.txt") && f.error.is_some()),
        "{redo:?}"
    );
    assert_eq!(std::fs::metadata(&large).unwrap().len(), LARGE as u64);
    assert_eq!(
        redo.iter().filter(|f| f.error.is_some()).count(),
        1,
        "{redo:?}"
    );
    assert_eq!(read_opt(&moved).as_deref(), Some("original"));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "after");
    assert_eq!(std::fs::read_to_string(&local).unwrap(), "manual");
    assert_eq!(std::fs::read(&large).unwrap(), vec![b'x'; LARGE]);
}

#[cfg(unix)]
#[tokio::test]
async fn undo_and_redo_atomically_replace_file_contents_and_preserve_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = support::TestDir::new("revert-atomic");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("file.txt");
    std::fs::write(&file, "original").unwrap();
    let fx = revert_fixture(
        &root,
        tool_turn("write", json!({"path": "file.txt", "content": "tool"})),
    )
    .await;
    let turn = fx.prompt("write").await;
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o640)).unwrap();
    let before_undo = root.join("before-undo.txt");
    std::fs::hard_link(&file, &before_undo).unwrap();

    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(turn))
        .await
        .unwrap();
    assert!(undo.files[0].error.is_none(), "{:?}", undo.files[0]);
    assert_eq!(read_opt(&file).as_deref(), Some("original"));
    assert_eq!(read_opt(&before_undo).as_deref(), Some("tool"));
    assert_eq!(
        std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o640
    );

    let before_redo = root.join("before-redo.txt");
    std::fs::hard_link(&file, &before_redo).unwrap();
    let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
    assert!(redo[0].error.is_none(), "{:?}", redo[0]);
    assert_eq!(read_opt(&file).as_deref(), Some("tool"));
    assert_eq!(read_opt(&before_redo).as_deref(), Some("original"));
    assert_eq!(
        std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o640
    );
}

#[tokio::test]
async fn redo_preserves_edits_and_survives_skipped_or_failed_second_undo() {
    redo_detects_an_edit_after_undo_skips_an_oversized_preimage().await;
    redo_survives_a_second_undo_skipping_an_oversized_preimage().await;
    #[cfg(unix)]
    for external_edit in [false, true] {
        redo_after_failed_second_undo(external_edit).await;
    }
    redo_preserves_a_restorable_edit_between_two_undos().await;
    redo_preserves_an_edit_skipped_by_a_second_undo().await;
}

async fn redo_detects_an_edit_after_undo_skips_an_oversized_preimage() {
    let dir = support::TestDir::new("revert-omitted-edit");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("file.txt");
    std::fs::write(&file, vec![b'x'; 3 * 1024 * 1024]).unwrap();
    let script = tool_turn("write", json!({"path": "file.txt", "content": "one"}));
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("write the file").await;
    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(first))
        .await
        .unwrap();
    assert!(matches!(undo.files[0].restored, FileState::Omitted { .. }));
    assert!(undo.files[0].saved.restorable());
    assert!(undo.files[0].error.is_none());
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    std::fs::write(&file, "edited").unwrap();
    let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("edited"));
    assert!(
        redo[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("file changed")),
        "{redo:?}"
    );
}

async fn redo_survives_a_second_undo_skipping_an_oversized_preimage() {
    let dir = support::TestDir::new("revert-omitted-preimage");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("file.txt");
    std::fs::write(&file, vec![b'x'; 3 * 1024 * 1024]).unwrap();
    let script = ["one", "two"]
        .map(|content| tool_turn("write", json!({"path": "file.txt", "content": content})))
        .concat();
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("first").await;
    let second = fx.prompt("second").await;
    fx.engine
        .revert_session(fx.session, RevertTarget::Message(second))
        .await
        .unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(first))
        .await
        .unwrap();
    assert!(matches!(undo.files[0].restored, FileState::Omitted { .. }));
    assert!(undo.files[0].error.is_none());
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    let cached = fx.engine.read_projection(fx.session).await.unwrap();
    let replayed = hya_native_v3_wire::domain::Projection::from_events(
        &fx.engine.replay(fx.session).await.unwrap(),
    );
    assert_eq!(cached.session.revert, replayed.session.revert);
    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("two"));
}

#[cfg(unix)]
async fn redo_after_failed_second_undo(external_edit: bool) {
    use std::os::unix::fs::PermissionsExt;

    let dir = support::TestDir::new("revert-staging-failure");
    let root = dir.path().canonicalize().unwrap();
    let subdir = root.join("subdir");
    std::fs::create_dir(&subdir).unwrap();
    let file = subdir.join("file.txt");
    std::fs::write(&file, "zero").unwrap();
    let script = ["one", "two"]
        .map(|content| {
            tool_turn(
                "write",
                json!({"path": "subdir/file.txt", "content": content}),
            )
        })
        .concat();
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("first").await;
    let second = fx.prompt("second").await;
    assert_eq!(read_opt(&file).as_deref(), Some("two"));
    let first_undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(second))
        .await
        .unwrap();
    assert!(
        first_undo.files[0].error.is_none(),
        "{:?}",
        first_undo.files[0]
    );
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    let permissions = std::fs::metadata(&subdir).unwrap().permissions();
    std::fs::set_permissions(&subdir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(first))
        .await;
    std::fs::set_permissions(&subdir, permissions).unwrap();
    let undo = undo.unwrap();
    assert!(undo.files[0].error.is_some(), "{:?}", undo.files[0]);
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    if external_edit {
        std::fs::write(&file, "edited").unwrap();
    }
    let replayed = hya_native_v3_wire::domain::Projection::from_events(
        &fx.engine.replay(fx.session).await.unwrap(),
    );
    assert_eq!(replayed.session.revert.unwrap().files, first_undo.files);
    let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
    if external_edit {
        assert!(
            redo[0]
                .error
                .as_deref()
                .is_some_and(|error| error.contains("file changed")),
            "{:?}",
            redo[0]
        );
        assert_eq!(read_opt(&file).as_deref(), Some("edited"));
    } else {
        assert!(redo[0].error.is_none(), "{:?}", redo[0]);
        assert_eq!(read_opt(&file).as_deref(), Some("two"));
    }
}

async fn redo_preserves_a_restorable_edit_between_two_undos() {
    for edit in [None, Some("user edit")] {
        let dir = support::TestDir::new("revert-edit-between-undos");
        let root = dir.path().canonicalize().unwrap();
        let file = root.join("file.txt");
        std::fs::write(&file, "zero").unwrap();
        let script = [
            tool_turn("write", json!({"path": "other.txt", "content": "one"})),
            tool_turn("write", json!({"path": "file.txt", "content": "two"})),
        ]
        .concat();
        let fx = revert_fixture(&root, script).await;
        let first = fx.prompt("write the other file").await;
        let second = fx.prompt("write the file").await;
        let undo = fx
            .engine
            .revert_session(fx.session, RevertTarget::Message(second))
            .await
            .unwrap();
        assert!(undo.files[0].can_redo());
        assert_eq!(read_opt(&file).as_deref(), Some("zero"));
        if let Some(content) = edit {
            std::fs::write(&file, content).unwrap();
        }

        let undo = fx
            .engine
            .revert_session(fx.session, RevertTarget::Message(first))
            .await
            .unwrap();
        assert!(undo.files.iter().all(|file| file.can_redo()));
        assert!(!root.join("other.txt").exists());
        assert_eq!(read_opt(&file).as_deref(), Some("zero"));
        let cached = fx.engine.read_projection(fx.session).await.unwrap();
        let replayed = hya_native_v3_wire::domain::Projection::from_events(
            &fx.engine.replay(fx.session).await.unwrap(),
        );
        assert_eq!(cached.session.revert, replayed.session.revert);

        let redo = fx.engine.unrevert_session(fx.session).await.unwrap();
        assert!(redo.iter().all(|file| file.error.is_none()), "{redo:?}");
        assert_eq!(read_opt(&root.join("other.txt")).as_deref(), Some("one"));
        assert_eq!(read_opt(&file).as_deref(), Some(edit.unwrap_or("two")));
    }
}

async fn redo_preserves_an_edit_skipped_by_a_second_undo() {
    let dir = support::TestDir::new("revert-skipped-redo");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("file.txt");
    let script = ["one", "two"]
        .map(|content| tool_turn("write", json!({"path": "file.txt", "content": content})))
        .concat();
    let fx = revert_fixture(&root, script).await;
    let first = fx.prompt("first").await;
    let second = fx.prompt("second").await;
    fx.engine
        .revert_session(fx.session, RevertTarget::Message(second))
        .await
        .unwrap();
    assert_eq!(read_opt(&file).as_deref(), Some("one"));

    let edit = "x".repeat(3 * 1024 * 1024);
    std::fs::write(&file, &edit).unwrap();
    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::Message(first))
        .await
        .unwrap();
    assert!(undo.files[0].error.is_some());
    assert!(std::fs::read_to_string(&file).unwrap() == edit);

    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(std::fs::metadata(&file).unwrap().len(), edit.len() as u64);
    assert!(std::fs::read_to_string(&file).unwrap() == edit);
}

#[tokio::test]
async fn undo_keeps_shell_changes_after_an_identical_write() {
    let dir = support::TestDir::new("same-write");
    let file = dir.path().join("a.txt");
    std::fs::write(&file, "original").unwrap();
    let mut steps = tool_turn("write", json!({"path":"a.txt", "content":"original"}));
    steps[0].insert(
        1,
        FakeStep::ToolCall {
            name: "bash".into(),
            input: json!({"command":"printf shell > a.txt"}),
        },
    );
    let f = revert_fixture(dir.path(), steps).await;
    f.prompt("write then run shell").await;
    assert_eq!(read_opt(&file).as_deref(), Some("shell"));
    let undo = f
        .engine
        .revert_session(f.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert!(undo.files.is_empty(), "{:?}", undo.files);
    assert_eq!(read_opt(&file).as_deref(), Some("shell"));
}

async fn undo_restores_structured_edits_and_leaves_shell_changes() {
    let dir = support::TestDir::new("revert-structured");
    let root = dir.path().canonicalize().unwrap();
    git_cmd(&root, &["init", "-q"]);
    std::fs::write(root.join("structured.txt"), "original").unwrap();
    let script = vec![
        vec![
            FakeStep::ToolCall {
                name: "bash".into(),
                input: json!({"command": "printf shell > from-shell.txt"}),
            },
            FakeStep::ToolCall {
                name: "edit".into(),
                input: json!({"path": "structured.txt", "old": "original", "new": "edited"}),
            },
            FakeStep::ToolCall {
                name: "write".into(),
                input: json!({"path": "new.txt", "content": "new"}),
            },
            FakeStep::Finish(FinishReason::ToolCalls),
        ],
        vec![
            FakeStep::Text("done".into()),
            FakeStep::Finish(FinishReason::Stop),
        ],
    ];
    let fx = revert_fixture(&root, script).await;
    fx.prompt("edit the files").await;
    assert_eq!(
        read_opt(&root.join("from-shell.txt")).as_deref(),
        Some("shell")
    );
    assert_eq!(
        read_opt(&root.join("structured.txt")).as_deref(),
        Some("edited")
    );
    assert_eq!(read_opt(&root.join("new.txt")).as_deref(), Some("new"));
    let undo = fx
        .engine
        .revert_session(fx.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(undo.files.len(), 2);
    assert_eq!(
        read_opt(&root.join("from-shell.txt")).as_deref(),
        Some("shell")
    );
    assert_eq!(
        read_opt(&root.join("structured.txt")).as_deref(),
        Some("original")
    );
    assert!(!root.join("new.txt").exists());

    fx.engine.unrevert_session(fx.session).await.unwrap();
    assert_eq!(
        read_opt(&root.join("from-shell.txt")).as_deref(),
        Some("shell")
    );
    assert_eq!(
        read_opt(&root.join("structured.txt")).as_deref(),
        Some("edited")
    );
    assert_eq!(read_opt(&root.join("new.txt")).as_deref(), Some("new"));
}

async fn revert_validation_busy_oversized_and_read_timeout() {
    // 1. Target validation + busy refusal.
    let dir = support::TestDir::new("revert-val");
    let canon = dir.path().canonicalize().unwrap();
    let fx = revert_fixture(&canon, text_turn("a")).await;
    assert!(matches!(
        fx.engine
            .revert_session(fx.session, RevertTarget::LastUserMessage)
            .await,
        Err(RevertError::NothingToRevert)
    ));
    let u1 = fx.prompt("first").await;
    let assistant = fx.visible().await[1];
    assert!(matches!(
        fx.engine
            .revert_session(fx.session, RevertTarget::Message(assistant))
            .await,
        Err(RevertError::NotUserMessage(id)) if id == assistant
    ));
    let unknown = MessageId::new();
    assert!(matches!(
        fx.engine
            .revert_session(fx.session, RevertTarget::Message(unknown))
            .await,
        Err(RevertError::MessageNotFound(id)) if id == unknown
    ));
    let lease = fx.engine.try_begin_turn(fx.session).unwrap();
    assert!(matches!(
        fx.engine
            .revert_session(fx.session, RevertTarget::LastUserMessage)
            .await,
        Err(RevertError::Busy)
    ));
    drop(lease);
    fx.engine
        .revert_session(fx.session, RevertTarget::Message(u1))
        .await
        .unwrap();
    assert!(matches!(
        fx.engine
            .revert_session(fx.session, RevertTarget::Message(u1))
            .await,
        Err(RevertError::AlreadyReverted(id)) if id == u1
    ));
    let lease = fx.engine.try_begin_turn(fx.session).unwrap();
    assert!(matches!(
        fx.engine.unrevert_session(fx.session).await,
        Err(RevertError::Busy)
    ));
    drop(lease);

    // 2. Oversized prior file is omitted and not restored.
    let dir_big = support::TestDir::new("revert-big");
    let canon_big = dir_big.path().canonicalize().unwrap();
    let big = canon_big.join("big.txt");
    std::fs::write(&big, "x".repeat(3 * 1024 * 1024)).unwrap();
    let fx_big = revert_fixture(
        &canon_big,
        tool_turn("write", json!({"path": "big.txt", "content": "small"})),
    )
    .await;
    fx_big.prompt("shrink").await;
    let proj = fx_big
        .engine
        .store()
        .read_projection(fx_big.session)
        .await
        .unwrap();
    assert!(matches!(
        &proj.session.messages[1].file_changes[0].before,
        FileState::Omitted { reason, .. } if reason == "too_large"
    ));
    let outcome = fx_big
        .engine
        .revert_session(fx_big.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert_eq!(read_opt(&big).as_deref(), Some("small"));
    assert!(!outcome.files[0].restored.restorable());

    // 3. Healthy revert budget scan exceeding read_timeout still succeeds.
    let db_dir = support::TestDir::new("revert-timeout");
    let workdir = db_dir.path().join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let workdir = workdir.canonicalize().unwrap();
    let file = workdir.join("a.txt");
    std::fs::write(&file, "before").unwrap();
    let db = db_dir.path().join("hya.db");
    let db_str = db.to_str().unwrap();
    let (perm, _rx) = PermissionPlane::new(crate::common::bypass());
    let session = {
        let store = SessionStore::connect(db_str).await.unwrap();
        let engine = SessionEngine::new(
            store,
            Arc::new(
                ProviderRouter::new().with(Arc::new(FakeProvider::scripted_turns(tool_turn(
                    "write",
                    json!({"path": "a.txt", "content": "after"}),
                )))),
            ),
            support::builtin_test_runtime(),
            perm.clone(),
            EventBus::default(),
        );
        let session = support::create_root_session(&engine, "hya-main", "fake", &workdir).await;
        engine
            .admit_user_prompt(session, "overwrite".into())
            .await
            .unwrap();
        engine
            .run_turn(
                session,
                &support::agent_spec("hya-main", "fake", &workdir),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let mut tx = engine.store().begin_transaction().await.unwrap();
        sqlx::query(
            "WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM cnt LIMIT 60000) \
             INSERT INTO file_blob (session_id, hash, size, content) \
             SELECT ?, printf('pad_%060d', x), 100, zeroblob(400) FROM cnt",
        )
        .bind(session.storage_key())
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        session
    };
    let read_timeout = std::time::Duration::from_millis(2);
    let slow_store = SessionStore::connect_with_timeouts(
        db_str,
        std::time::Duration::from_secs(5),
        read_timeout,
    )
    .await
    .unwrap();
    let engine = SessionEngine::new(
        slow_store,
        Arc::new(ProviderRouter::new()),
        support::builtin_test_runtime(),
        perm.clone(),
        EventBus::default(),
    );
    let outcome = match engine
        .revert_session(session, RevertTarget::LastUserMessage)
        .await
    {
        Ok(outcome) => outcome,
        // HT-3.2 enforces `read_timeout` on healthy reads so slow queries
        // cannot pin WAL read marks. Verify clean timeout + healthy retry.
        Err(hya_backend::engine::RevertError::Core(
            hya_backend::core_kernel::CoreError::Store(
                hya_backend::store::StoreError::StorageTimeout { timeout, .. },
            ),
        )) if timeout == read_timeout => {
            let normal_store = SessionStore::connect_with_timeouts(
                db_str,
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            let normal_engine = SessionEngine::new(
                normal_store,
                Arc::new(ProviderRouter::new()),
                support::builtin_test_runtime(),
                perm,
                EventBus::default(),
            );
            normal_engine
                .revert_session(session, RevertTarget::LastUserMessage)
                .await
                .expect("healthy revert must succeed under normal READ_TIMEOUT")
        }
        Err(other) => panic!("unexpected revert failure: {other:?}"),
    };
    assert_eq!(outcome.files.len(), 1);
    assert_eq!(read_opt(&file).as_deref(), Some("before"));
}

#[tokio::test]
async fn revert_snapshots_every_file_before_writing_and_keeps_unsaved_files() {
    // A failed snapshot of the third file leaves every file untouched and records no revert.
    let dir = support::TestDir::new("revert-two-phase");
    let canon = dir.path().canonicalize().unwrap();
    let script = ["a", "b", "c"]
        .map(|n| tool_turn("write", json!({"path": format!("{n}.txt"), "content": n})))
        .concat();
    let fx = revert_fixture(&canon, script).await;
    let u1 = fx.prompt("a").await;
    fx.prompt("b").await;
    fx.prompt("c").await;
    for n in ["a", "b", "c"] {
        std::fs::write(canon.join(format!("{n}.txt")), format!("{n}-user")).unwrap();
    }
    let mut tx = fx.engine.store().begin_transaction().await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_c BEFORE INSERT ON file_blob \
         WHEN NEW.content = CAST('c-user' AS BLOB) BEGIN SELECT RAISE(ABORT, 'injected'); END",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(
        fx.engine
            .revert_session(fx.session, RevertTarget::Message(u1))
            .await
            .is_err()
    );
    for n in ["a", "b", "c"] {
        let content = read_opt(&canon.join(format!("{n}.txt")));
        assert_eq!(content, Some(format!("{n}-user")));
    }
    let proj = fx.engine.store().read_projection(fx.session).await.unwrap();
    assert!(proj.session.revert.is_none());

    // A current file too large to save is left unchanged, and redo keeps it.
    let dir_big = support::TestDir::new("revert-unsaved");
    let canon_big = dir_big.path().canonicalize().unwrap();
    let big = canon_big.join("big.txt");
    let fx_big = revert_fixture(
        &canon_big,
        tool_turn("write", json!({"path": "big.txt", "content": "small"})),
    )
    .await;
    fx_big.prompt("create").await;
    let grown = "x".repeat(3 * 1024 * 1024);
    std::fs::write(&big, &grown).unwrap();
    let outcome = fx_big
        .engine
        .revert_session(fx_big.session, RevertTarget::LastUserMessage)
        .await
        .unwrap();
    assert!(read_opt(&big).as_deref() == Some(grown.as_str()));
    assert!(!outcome.files[0].saved.restorable());
    assert!(outcome.files[0].error.is_some());
    fx_big
        .engine
        .unrevert_session(fx_big.session)
        .await
        .unwrap();
    assert!(read_opt(&big).as_deref() == Some(grown.as_str()));
}

// ---------------------------------------------------------------------------
// Per-round usage attribution & bundle usage reads
// ---------------------------------------------------------------------------

enum UsageOutcome {
    PreStreamFailure,
    Tool(String, TokenUsage),
    Text(TokenUsage),
    UsageThenError(TokenUsage, ProviderError),
    CancelAndHang(CancellationToken),
}

struct UsageProvider {
    claimed: &'static str,
    price: Option<hya_backend::provider::ModelCost>,
    outcomes: Mutex<VecDeque<UsageOutcome>>,
}

impl UsageProvider {
    fn new(claimed: &'static str, outcomes: Vec<UsageOutcome>) -> Self {
        Self {
            claimed,
            price: None,
            outcomes: Mutex::new(outcomes.into()),
        }
    }
}

#[async_trait]
impl Provider for UsageProvider {
    fn id(&self) -> &str {
        "usage"
    }

    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities> {
        (model.as_str() == self.claimed).then(|| Capabilities {
            streaming_tool_calls: true,
            usage_reporting: true,
            max_context: 200_000,
            cost: self.price,
            ..Capabilities::default()
        })
    }

    async fn stream(
        &self,
        _req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(UsageOutcome::PreStreamFailure);
        let wrap = |events: Vec<Event>| -> EventStream {
            Box::pin(stream::iter(events.into_iter().map(Ok)))
        };
        match outcome {
            UsageOutcome::PreStreamFailure => Err(ProviderError::Transport("reset".into())),
            UsageOutcome::Tool(path, usage) => Ok(wrap(FakeProvider::materialize(
                &[
                    FakeStep::ToolCall {
                        name: "read".into(),
                        input: json!({ "path": path }),
                    },
                    FakeStep::Usage(usage),
                    FakeStep::Finish(FinishReason::ToolCalls),
                ],
                session,
                message,
            ))),
            UsageOutcome::Text(usage) => Ok(wrap(FakeProvider::materialize(
                &[
                    FakeStep::Text("done".into()),
                    FakeStep::Usage(usage),
                    FakeStep::Finish(FinishReason::Stop),
                ],
                session,
                message,
            ))),
            UsageOutcome::UsageThenError(usage, error) => Ok(Box::pin(stream::iter([
                Ok(Event::MessageFinished {
                    session,
                    message,
                    role: Role::Assistant,
                    finish: FinishReason::Stop,
                    tokens: Some(usage),
                    cause: None,
                }),
                Err(error),
            ]))),
            UsageOutcome::CancelAndHang(cancel) => {
                cancel.cancel();
                Ok(Box::pin(stream::pending()))
            }
        }
    }
}

fn sample_usage(input: u64, output: u64, reasoning: Option<u64>) -> TokenUsage {
    TokenUsage {
        input,
        output,
        reasoning: reasoning.unwrap_or(0),
        cache_read: 3,
        cache_write: 2,
        reasoning_unknown: reasoning.is_none(),
    }
}

async fn usage_fixture(
    script: impl FnOnce(String) -> Vec<UsageProvider>,
    fallbacks: Option<HashMap<ModelRef, Vec<ModelRef>>>,
) -> (support::TestDir, SessionEngine, SessionId, AgentSpec) {
    let dir = support::TestDir::new("usage-attr");
    let file = dir.path().join("a.txt");
    std::fs::write(&file, "alpha").unwrap();
    let router = script(file.to_string_lossy().into_owned())
        .into_iter()
        .fold(ProviderRouter::new(), |r, p| r.with(Arc::new(p)));
    let mut engine = support::engine_with_router_and_runtime(
        Arc::new(router),
        support::builtin_test_runtime(),
        crate::common::policy(&["Read"], &[]),
    )
    .await;
    if let Some(fallbacks) = fallbacks {
        engine = engine.with_model_fallbacks(fallbacks);
    }
    let session = support::create_root_session(&engine, "build", "model-a", dir.path()).await;
    engine
        .admit_user_prompt(session, "read the file".into())
        .await
        .unwrap();
    let agent = support::agent_spec("build", "model-a", dir.path());
    (dir, engine, session, agent)
}

async fn usage_records(
    engine: &SessionEngine,
    session: SessionId,
) -> Vec<(
    Option<MessageId>,
    Option<u32>,
    ModelRef,
    UsagePurpose,
    TokenUsage,
)> {
    engine
        .replay(session)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::UsageRecorded {
                message,
                step,
                model,
                purpose,
                tokens,
                ..
            } => Some((message, step, model, purpose, tokens)),
            _ => None,
        })
        .collect()
}

async fn usage_attribution_across_fallback_retry_cancel_and_error() {
    let a = ModelRef::new("model-a");
    let b = ModelRef::new("model-b");
    let fb = || Some(HashMap::from([(a.clone(), vec![a.clone(), b.clone()])]));

    // 1. Multi-round turn across primary + fallback attributes each round to its serving model.
    let round_a = sample_usage(100, 20, None);
    let round_b = sample_usage(40, 9, Some(4));
    let (_dir, engine, session, agent) = usage_fixture(
        |path| {
            vec![
                UsageProvider::new(
                    "model-a",
                    vec![
                        UsageOutcome::Tool(path, round_a),
                        UsageOutcome::PreStreamFailure,
                    ],
                ),
                UsageProvider::new("model-b", vec![UsageOutcome::Text(round_b)]),
            ]
        },
        fb(),
    )
    .await;
    assert_eq!(
        engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let records = usage_records(&engine, session).await;
    assert_eq!(records.len(), 2);
    let msg_id = records[0].0.expect("turn round message");
    assert_eq!(
        (records[0].1, &records[0].2, records[0].3, records[0].4),
        (Some(0), &a, UsagePurpose::Turn, round_a)
    );
    assert_eq!(
        (records[1].0, records[1].1, &records[1].2, records[1].4),
        (Some(msg_id), Some(1), &b, round_b)
    );
    let proj = engine.read_projection(session).await.unwrap();
    assert_eq!(proj.session.usage.by_model[&a].output, 20);
    assert_eq!(proj.session.usage.by_model[&a].reasoning_unknown_output, 20);
    assert_eq!(
        proj.session.usage.by_model[&b]
            .output_split()
            .visible_exact(),
        Some(5)
    );
    let mut sum = round_a;
    sum.add(round_b);
    assert_eq!(
        proj.session
            .messages
            .iter()
            .find(|m| m.id == msg_id)
            .unwrap()
            .tokens,
        Some(sum)
    );

    // 2. Billed retry stays pinned on the fallback model that served the interrupted stream.
    let first = sample_usage(40, 9, Some(4));
    let next = sample_usage(20, 6, Some(1));
    let (_dir, engine, session, agent) = usage_fixture(
        |_| {
            vec![
                UsageProvider::new(
                    "model-a",
                    vec![UsageOutcome::PreStreamFailure, UsageOutcome::Text(next)],
                ),
                UsageProvider::new(
                    "model-b",
                    vec![
                        UsageOutcome::UsageThenError(
                            first,
                            ProviderError::Decode("unexpected EOF in response body".into()),
                        ),
                        UsageOutcome::Text(next),
                    ],
                ),
            ]
        },
        fb(),
    )
    .await;
    assert_eq!(
        engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let records = usage_records(&engine, session).await;
    let billed: Vec<_> = records.iter().map(|(_, s, m, _, t)| (*s, m, *t)).collect();
    assert_eq!(billed, [(Some(0), &b, first), (Some(1), &b, next)]);
    assert_eq!(
        engine
            .read_projection(session)
            .await
            .unwrap()
            .session
            .usage
            .by_model[&b]
            .output,
        first.output + next.output
    );

    // 3. Cancelled turn keeps usage of earlier billed rounds; errored round keeps received usage.
    let cancel = CancellationToken::new();
    let round_c = sample_usage(70, 11, None);
    let hang = cancel.clone();
    let (_dir, engine, session, agent) = usage_fixture(
        |path| {
            vec![UsageProvider::new(
                "model-a",
                vec![
                    UsageOutcome::Tool(path, round_c),
                    UsageOutcome::CancelAndHang(hang),
                ],
            )]
        },
        None,
    )
    .await;
    assert_eq!(
        engine.run_turn(session, &agent, cancel).await.unwrap(),
        FinishReason::Cancelled
    );
    let proj = engine.read_projection(session).await.unwrap();
    let assistant = proj
        .session
        .messages
        .iter()
        .find(|m| m.role == Role::Assistant)
        .unwrap();
    assert_eq!(assistant.finish, Some(FinishReason::Cancelled));
    assert_eq!(assistant.tokens, None);
    assert_eq!(proj.session.usage.by_model[&a].output, 11);

    let round_e = sample_usage(55, 6, Some(0));
    let (_dir, engine, session, agent) = usage_fixture(
        |_| {
            vec![UsageProvider::new(
                "model-a",
                vec![UsageOutcome::UsageThenError(
                    round_e,
                    ProviderError::Decode("invalid usage frame".into()),
                )],
            )]
        },
        None,
    )
    .await;
    assert!(
        engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .is_err()
    );
    let proj = engine.read_projection(session).await.unwrap();
    assert_eq!(proj.session.usage.total().input, 55);
    assert_eq!(
        proj.session
            .messages
            .iter()
            .find(|m| m.role == Role::Assistant)
            .unwrap()
            .finish,
        Some(FinishReason::Error)
    );
}

async fn usage_projection_records_reported_and_never_estimates_missing() {
    let dir = support::TestDir::new("usage-proj");
    let engine = support::engine_with_provider(
        Arc::new(FakeProvider::scripted(vec![
            FakeStep::Text("measured answer".into()),
            FakeStep::Usage(TokenUsage {
                input: 120,
                output: 34,
                reasoning: 0,
                cache_read: 10,
                cache_write: 5,
                reasoning_unknown: false,
            }),
            FakeStep::Finish(FinishReason::Stop),
        ])),
        PermissionPolicy::default(),
    )
    .await;
    let session = support::create_root_session(&engine, "hya-main", "fake", dir.path()).await;
    engine
        .admit_user_prompt(session, "hi".into())
        .await
        .unwrap();
    assert_eq!(
        engine
            .run_turn(
                session,
                &support::agent_spec("hya-main", "fake", dir.path()),
                CancellationToken::new(),
            )
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let proj = engine.read_projection(session).await.unwrap();
    let totals = proj.session.usage.by_model[&ModelRef::new("fake")];
    assert_eq!(
        (
            totals.input,
            totals.cache_read,
            totals.cache_write,
            totals.prompt(),
            totals.output,
            totals.rounds,
        ),
        (120, 10, 5, 135, 34, 1)
    );
    assert_eq!(proj.session.usage.by_purpose[&UsagePurpose::Turn], totals);

    for model in ["qwen/family-test", "somecustom/mystery-9b"] {
        let engine = support::engine_with_provider(
            Arc::new(FakeProvider::scripted(vec![
                FakeStep::Text("plain answer".into()),
                FakeStep::Finish(FinishReason::Stop),
            ])),
            PermissionPolicy::default(),
        )
        .await;
        let session = support::create_root_session(&engine, "hya-main", model, dir.path()).await;
        engine
            .admit_user_prompt(session, "hi".into())
            .await
            .unwrap();
        engine
            .run_turn(
                session,
                &support::agent_spec("hya-main", model, dir.path()),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let proj = engine.read_projection(session).await.unwrap();
        assert!(proj.session.usage.is_empty(), "{model}");
    }
}

#[tokio::test]
async fn fork_preserves_last_round_usage_without_compaction() {
    let dir = support::TestDir::new("fork-round-usage");
    let mut script = tool_turn("write", json!({"path": "file.txt", "content": "one"}));
    for (round, input) in script.iter_mut().zip([4_000, 5_000]) {
        round.insert(
            round.len() - 1,
            FakeStep::Usage(TokenUsage {
                input,
                ..TokenUsage::default()
            }),
        );
    }
    let fx = revert_fixture(dir.path(), script).await;
    fx.prompt("write the file").await;
    let source = fx.engine.read_projection(fx.session).await.unwrap();
    assert_eq!(
        source
            .session
            .messages
            .last()
            .unwrap()
            .tokens
            .unwrap()
            .input,
        9_000
    );
    let fork = SessionId::new();
    fx.engine
        .copy_messages_to_session(fork, &source, None)
        .await
        .unwrap();
    let fork = fx.engine.read_projection(fork).await.unwrap();
    let accounting = TokenAccounting::new(TokenAccountingMode::Provider);
    let usage = |projection: &Projection| {
        let messages = projection_to_messages(
            &AgentName::new("hya-main"),
            projection,
            &ModelRef::new("fake"),
            &HashMap::new(),
        );
        accounting.tokens_in_use(&messages, true)
    };
    assert_eq!(usage(&source).tokens, 5_000);
    assert_eq!(usage(&fork).tokens, 5_000);
}

#[tokio::test]
async fn compaction_summarizer_usage_is_recorded() {
    let (turn, summary) = (sample_usage(100, 20, None), sample_usage(70, 15, Some(5)));
    let (_dir, engine, session, agent) = usage_fixture(
        |_| {
            let mut provider = UsageProvider::new(
                "model-a",
                vec![UsageOutcome::Text(turn), UsageOutcome::Text(summary)],
            );
            provider.price = hya_backend::provider::ModelCost::checked(10., 20., None, None);
            vec![provider]
        },
        None,
    )
    .await;
    engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    engine.summarize_session(session).await.unwrap();
    let records = usage_records(&engine, session).await;
    assert!(
        records.contains(&(
            None,
            None,
            ModelRef::new("model-a"),
            UsagePurpose::Compaction,
            summary
        )),
        "{records:?}"
    );
    let summary_cost = engine
        .replay(session)
        .await
        .unwrap()
        .into_iter()
        .find_map(|envelope| match envelope.event {
            Event::UsageRecorded {
                purpose: UsagePurpose::Compaction,
                cost,
                ..
            } => cost,
            _ => None,
        })
        .expect("priced summarizer event");
    assert!((summary_cost - 0.001_05).abs() < 1e-12);
    let proj = engine.read_projection(session).await.unwrap();
    assert_eq!(
        proj.session.usage.by_purpose[&UsagePurpose::Compaction].output,
        15
    );
}

#[tokio::test]
async fn recorded_cost_survives_route_price_changes_and_includes_descendants() {
    use hya_native_v3_wire::domain::{CostTotal, Projection, SessionKind};
    let usage = sample_usage(1_000, 200, Some(180));
    let new_provider = |input| {
        let mut provider = UsageProvider::new("model-a", vec![UsageOutcome::Text(usage)]);
        provider.price = hya_backend::provider::ModelCost::checked(input, 20., Some(2.), Some(3.));
        provider
    };
    let (_dir, engine, root, agent) = usage_fixture(|_| vec![new_provider(10.)], None).await;
    engine
        .run_turn(root, &agent, CancellationToken::new())
        .await
        .unwrap();
    let first = engine.read_projection(root).await.unwrap();
    let amount = 0.014_012;
    let assert_amount = |actual: Option<f64>, expected: f64| {
        assert!(
            (actual.unwrap() - expected).abs() < 1e-12,
            "{actual:?} != {expected}"
        );
    };
    assert_amount(first.session.cost.amount, amount);
    assert!(!first.session.cost.partial);
    assert_amount(first.session.messages.last().unwrap().cost.amount, amount);

    let router = Arc::new(ProviderRouter::new().with(Arc::new(new_provider(50.))));
    engine.publish_provider_catalog(
        router,
        Arc::new(engine.provider_snapshot().catalog().clone()),
    );
    let replayed = Projection::from_events(&engine.replay(root).await.unwrap());
    assert_eq!(replayed.session.cost, first.session.cost);
    assert_eq!(
        replayed.session.messages.last().unwrap().cost,
        first.session.cost
    );

    let (child, grandchild, sibling) = (SessionId::new(), SessionId::new(), SessionId::new());
    for (session, parent, cost) in [
        (child, Some(root), Some(1.)),
        (grandchild, Some(child), None),
        (sibling, None, Some(10.)),
    ] {
        engine
            .store()
            .append_event(
                session,
                &Event::SessionCreated {
                    session,
                    parent,
                    agent: "build".into(),
                    model: "model-a".into(),
                    workdir: "/tmp".into(),
                    project: None,
                    kind: SessionKind::Project,
                },
            )
            .await
            .unwrap();
        engine
            .store()
            .append_event(
                session,
                &Event::UsageRecorded {
                    session,
                    message: None,
                    step: None,
                    model: "model-a".into(),
                    purpose: UsagePurpose::Title,
                    tokens: usage,
                    cost,
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        engine
            .read_projection(grandchild)
            .await
            .unwrap()
            .session
            .cost,
        CostTotal {
            amount: None,
            partial: true
        }
    );
    let total = engine.session_total_cost(&first).await.unwrap();
    assert_amount(total.amount, amount + 1.);
    assert!(total.partial);
    assert_eq!(
        engine.read_projection(root).await.unwrap().session.cost,
        first.session.cost
    );

    engine.rebind_session_generation(root).unwrap();
    engine
        .admit_user_prompt(root, "another turn".into())
        .await
        .unwrap();
    engine
        .run_turn(root, &agent, CancellationToken::new())
        .await
        .unwrap();
    let replayed = Projection::from_events(&engine.replay(root).await.unwrap());
    assert_amount(replayed.session.cost.amount, amount * 2. + 0.04);
}

async fn bundle_usage_tree_scope_folds_descendants_and_merges_totals() {
    let store = SessionStore::connect_memory().await.unwrap();
    let (root, child, grandchild) = (SessionId::new(), SessionId::new(), SessionId::new());
    for (session, parent, agent) in [
        (root, None, "build"),
        (child, Some(root), "explore"),
        (grandchild, Some(child), "explore"),
    ] {
        store
            .append_event(
                session,
                &Event::SessionCreated {
                    session,
                    parent,
                    agent: AgentName::new(agent),
                    model: ModelRef::new("fake/model"),
                    workdir: "/tmp".into(),
                    project: None,
                    kind: hya_native_v3_wire::domain::SessionKind::Project,
                },
            )
            .await
            .unwrap();
    }
    let tok = |input, output, reasoning, unknown| TokenUsage {
        input,
        output,
        reasoning,
        reasoning_unknown: unknown,
        ..TokenUsage::default()
    };
    for (session, model, tokens) in [
        (root, "fake/model", tok(10, 5, 2, false)),
        (child, "fake/model", tok(7, 3, 0, true)),
        (grandchild, "other/model", tok(1, 1, 1, false)),
    ] {
        store
            .append_event(
                session,
                &Event::UsageRecorded {
                    session,
                    message: None,
                    step: None,
                    model: ModelRef::new(model),
                    cost: None,
                    purpose: UsagePurpose::Turn,
                    tokens,
                },
            )
            .await
            .unwrap();
    }

    let report = session_usage_report(&store, root, UsageScope::Tree)
        .await
        .unwrap();
    let rows: Vec<_> = report.sessions.iter().map(|r| r.session).collect();
    assert_eq!(rows, [root, child, grandchild]);
    let val = serde_json::to_value(&report).unwrap();
    assert_eq!(val["scope"], "tree");
    assert_eq!(val["total"]["by_model"]["fake/model"]["input"], 17);
    assert_eq!(val["total"]["by_model"]["fake/model"]["output"], 8);
    assert_eq!(
        val["total"]["by_model"]["fake/model"]["split"],
        json!({"thinking": 2, "visible": 3, "unknown": 3})
    );
    assert_eq!(val["total"]["total"]["output"], 9);

    let single = StoreSessionReads::new(store.clone())
        .session_usage(child, UsageScope::Session)
        .await
        .unwrap();
    assert_eq!(
        (single.sessions.len(), single.total.total.totals.input),
        (1, 7)
    );
    let from_leaf = session_usage_report(&store, grandchild, UsageScope::Root)
        .await
        .unwrap();
    assert_eq!((from_leaf.root, from_leaf.sessions.len()), (root, 3));
    let subtree = session_usage_report(&store, child, UsageScope::Tree)
        .await
        .unwrap();
    assert_eq!(subtree.sessions.len(), 2);
    assert!(
        session_usage_report(&store, SessionId::new(), UsageScope::Tree)
            .await
            .is_err()
    );
}

// ---------------------------------------------------------------------------
// Calibrated token accounting & reasoning replay parity
// ---------------------------------------------------------------------------

const FIXTURES: &[(&str, &str, usize)] = &[
    (
        "rust_code",
        "pub fn resolved_threshold(cfg: &CompactionConfig, max_context: Option<u32>) -> usize {\n    let Some(window) = max_context.filter(|w| *w > 0) else {\n        return cfg.token_threshold;\n    };\n    if !(cfg.context_fraction > 0.0 && cfg.context_fraction <= 1.0) {\n        return cfg.token_threshold;\n    }\n    let scaled = f64::from(window) * f64::from(cfg.context_fraction);\n    (scaled as usize).max(MIN_RESOLVED_THRESHOLD)\n}\n",
        113,
    ),
    (
        "json_blob",
        "{\n  \"session\": \"01JQ7X8Z9ABCDEFGHJKMNPQRST\",\n  \"messages\": [\n    {\n      \"role\": \"user\",\n      \"tokens\": {\n        \"input\": 18422,\n        \"output\": 512,\n        \"cache_read\": 16384\n      }\n    },\n    {\n      \"role\": \"assistant\",\n      \"finish\": \"tool_calls\",\n      \"tools\": [\n        \"read\",\n        \"grep\",\n        \"bash\"\n      ]\n    }\n  ],\n  \"paths\": [\n    \"crates/hya-core/src/compaction.rs\",\n    \"crates/hya-tool/src/handle/artifact.rs\"\n  ]\n}",
        143,
    ),
    (
        "markdown_prose",
        "## Compaction ladder\n\nThe turn loop walks a fixed escalation order, cheapest and most recoverable\nfirst, and stops at the first rung that brings the transcript under the\ntrigger. Spilling tool output is lossless because the body moves to an\n`artifact://` handle and only the pointer stays in the transcript.\n",
        65,
    ),
    (
        "chinese",
        "本次我们开始开发上下文管理功能，首先阅读当前仓库，分析系统如何管理上下文。压缩工具的实现完全参考分级设计进行，使用多个工具分级依次尝试，从而实现当高效压缩工具有效时直接调用高效的压缩工具。",
        64,
    ),
    (
        "mixed_cjk",
        "接下来我们需要为 hya 引入类似 omp 的 artifact:// 等路径工具，即引入包括 skill:// 在内的这类基于 url 的索引工具，替换现有的索引工具，为 hya 带来统一化的外部工具调用体验。",
        59,
    ),
    (
        "indented_code",
        "impl Tool for ShellTool {\n    async fn execute(&self, ctx: &ToolCtx, input: Value) -> Result<Value, ToolError> {\n        let args: ShellArgs = serde_json::from_value(input)?;\n        let artifacts = ctx.handles.artifacts();\n        let mut sink = OutputSink::new(artifacts.clone());\n        for chunk in stream {\n            sink.push(&chunk)?;\n        }\n        Ok(sink.finish()?)\n    }\n}\n",
        93,
    ),
    (
        "numeric_table",
        "threshold=150000 reserve=16384 window=200000 fraction=0.75\ninput=18422 output=512 cache_read=16384 cache_write=0\n1234567890 987654321 42 3.14159265358979 0xDEADBEEF\n",
        60,
    ),
    (
        "log_output",
        "error[E0433]: failed to resolve: use of undeclared crate or module `handle`\n  --> crates/hya-tool/src/shell.rs:354:41\n   |\n354 |         let artifact_root = normalize(&absolutize(&ctx.workdir));\n   |                                         ^^^^^^^^^^ not found in this scope\nwarning: unused import: `std::sync::Arc`\n",
        78,
    ),
];

const BLOB_FIXTURES: &[(&str, &str, usize)] = &[
    (
        "base64_attachment",
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==",
        52,
    ),
    (
        "hex_digest_table",
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08\n",
        80,
    ),
    (
        "long_identifier_run",
        "averyveryverylongunbrokenidentifiernamethatkeepsgoingwithoutanyseparators",
        18,
    ),
];

fn rel_err(predicted: usize, truth: usize) -> f64 {
    (predicted as f64 - truth as f64) / truth as f64
}

fn calibrated_tokenizer_accuracy_safety_and_blobs() {
    let tok = CalibratedTokenizer;
    assert_eq!((tok.count_text(""), tok.name()), (0, "calibrated"));
    assert!(tok.count_text("a") >= 1);

    let (mut cal_tot, mut base_tot, mut cal_max, mut base_max) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    for (name, text, truth) in FIXTURES {
        let err = rel_err(tok.count_text(text), *truth);
        let base = rel_err(text.len() / 4, *truth);
        assert!(err.abs() <= 0.20 && err > -0.15, "{name}: {err:+.3}");
        if *name == "json_blob" || *name == "numeric_table" {
            assert!(base < -0.20 && err.abs() < base.abs(), "{name}");
        }
        cal_tot += err.abs();
        base_tot += base.abs();
        cal_max = cal_max.max(err.abs());
        base_max = base_max.max(base.abs());
    }
    assert!(cal_tot < base_tot && cal_max < base_max);

    for (name, text, truth) in BLOB_FIXTURES {
        let err = rel_err(tok.count_text(text), *truth);
        assert!(err > -0.25 && err < 1.0, "{name}: {err:+.3}");
        let base = rel_err(text.len() / 4, *truth);
        if base < -0.25 {
            assert!(err.abs() < base.abs(), "{name}");
        }
    }
}

fn user_msg(text: &str) -> Message {
    Message::User {
        id: MessageId::new(),
        parts: vec![Part::Text {
            id: PartId::new(),
            text: text.into(),
        }],
    }
}

fn assistant_msg(parts: Vec<Part>, tokens: Option<TokenUsage>) -> Message {
    Message::Assistant {
        id: MessageId::new(),
        agent: AgentName::new("build"),
        model: ModelRef::new("test/model"),
        parts,
        finish: Some(FinishReason::Stop),
        tokens,
        last_round: None,
        last_step_start: None,
    }
}

fn token_accounting_modes_cache_anchor_and_tool_payloads() {
    let make = |reported| {
        vec![
            user_msg(&"x".repeat(4_000)),
            assistant_msg(
                vec![Part::Text {
                    id: PartId::new(),
                    text: "ok".into(),
                }],
                reported,
            ),
        ]
    };
    let auto = TokenAccounting::new(TokenAccountingMode::Auto);
    let est = auto.estimate(&make(None));
    let plausible = TokenUsage {
        input: est as u64,
        output: 10,
        ..TokenUsage::default()
    };
    let implausible = TokenUsage {
        input: 3,
        output: 1,
        ..TokenUsage::default()
    };
    assert_eq!(
        auto.tokens_in_use(&make(None), true).source,
        TokenSource::Estimate
    );
    assert_eq!(
        auto.tokens_in_use(&make(Some(plausible)), false).source,
        TokenSource::Estimate
    );
    assert_eq!(
        auto.tokens_in_use(&make(Some(implausible)), true).source,
        TokenSource::Estimate
    );
    assert_eq!(
        auto.tokens_in_use(&make(Some(plausible)), true).source,
        TokenSource::Provider
    );

    let prov = TokenAccounting::new(TokenAccountingMode::Provider);
    let p_count = prov.tokens_in_use(&make(Some(implausible)), true);
    assert_eq!((p_count.source, p_count.tokens), (TokenSource::Provider, 3));
    assert_eq!(
        prov.tokens_in_use(
            &make(Some(TokenUsage {
                input: 500,
                cache_read: 1_000,
                cache_write: 700,
                ..TokenUsage::default()
            })),
            true,
        )
        .tokens,
        2_200
    );

    let est_mode = TokenAccounting::new(TokenAccountingMode::Estimate);
    let e_count = est_mode.tokens_in_use(
        &make(Some(TokenUsage {
            input: 999_999,
            ..TokenUsage::default()
        })),
        true,
    );
    assert_eq!(e_count.source, TokenSource::Estimate);
    assert!(e_count.tokens < 999_999);

    // Latest-round anchor beats cumulative message tokens.
    let mut messages = make(Some(TokenUsage {
        input: 50_000,
        output: 1,
        ..TokenUsage::default()
    }));
    if let Message::Assistant { last_round, .. } = &mut messages[1] {
        *last_round = Some(TokenUsage {
            input: 120,
            cache_read: 30,
            cache_write: 20,
            ..TokenUsage::default()
        });
    }
    messages.push(user_msg("appended after the last round"));
    let appended = prov.estimate(&messages[2..]);
    let anchored = prov.tokens_in_use(&messages, true);
    assert_eq!(
        (anchored.source, anchored.tokens),
        (TokenSource::Provider, 170 + appended)
    );

    // Mode parse round-trip and tool payload estimation.
    for mode in [
        TokenAccountingMode::Auto,
        TokenAccountingMode::Provider,
        TokenAccountingMode::Estimate,
    ] {
        assert_eq!(TokenAccountingMode::parse(mode.as_str()), Some(mode));
    }
    assert_eq!(
        TokenAccountingMode::parse("  AUTO "),
        Some(TokenAccountingMode::Auto)
    );
    assert_eq!(TokenAccountingMode::parse("nonsense"), None);

    let tool_only = vec![assistant_msg(
        vec![Part::Tool {
            id: PartId::new(),
            call_id: ToolCallId::new(),
            name: ToolName::new("grep"),
            state: ToolPartState::Completed {
                input: json!({ "pattern": "fn main" }),
                output: serde_json::Value::String("hit\n".repeat(500)),
                time_ms: 4,
            },
            provider_data: None,
        }],
        None,
    )];
    assert!(est_mode.estimate(&tool_only) > 400);
}

fn reasoning_replay_estimation_matches_route_policies() {
    let reasoning = |text: &str, signed: bool| Part::Reasoning {
        id: PartId::new(),
        text: text.into(),
        provider_data: signed.then(|| json!({"type": "thinking", "signature": "sig"})),
    };
    let chat = |text: &str| Part::Reasoning {
        id: PartId::new(),
        text: text.into(),
        provider_data: Some(json!({"type": "reasoning_content"})),
    };
    let fixture = || {
        vec![
            user_msg("q1"),
            assistant_msg(vec![reasoning(&"o".repeat(400), true)], None),
            user_msg("q2"),
            assistant_msg(
                vec![
                    reasoning(&"c".repeat(400), true),
                    reasoning(&"u".repeat(400), false),
                ],
                None,
            ),
        ]
    };
    let accounting = TokenAccounting::new(TokenAccountingMode::Estimate);
    let messages = fixture();
    let none = accounting.estimate_with_reasoning_policy(&messages, ReasoningReplayPolicy::None);
    assert_eq!(none, accounting.estimate(&[user_msg("q1"), user_msg("q2")]));

    let anthropic = accounting
        .estimate_with_reasoning_policy(&messages, ReasoningReplayPolicy::SignedCurrentTurn);
    let current_signed =
        accounting.estimate(&[assistant_msg(vec![reasoning(&"c".repeat(400), true)], None)]);
    assert_eq!(anthropic, none + current_signed);
    assert!(accounting.estimate(&messages) > anthropic);

    let mut with_chat = fixture();
    with_chat.insert(2, assistant_msg(vec![chat(&"p".repeat(400))], None));
    with_chat.push(assistant_msg(vec![chat(&"n".repeat(400))], None));
    let chat_replayed = accounting.estimate(&[
        assistant_msg(vec![chat(&"p".repeat(400))], None),
        assistant_msg(vec![chat(&"n".repeat(400))], None),
    ]);
    assert_eq!(
        accounting
            .estimate_with_reasoning_policy(&with_chat, ReasoningReplayPolicy::ReasoningContent),
        accounting.estimate_with_reasoning_policy(&with_chat, ReasoningReplayPolicy::None)
            + chat_replayed
    );
}

// Consolidated scenario suites.
#[tokio::test]
async fn revert_and_usage_suite_1() {
    write_revert_redo_and_prompt_commit().await;
    undo_restores_structured_edits_and_leaves_shell_changes().await;
    revert_validation_busy_oversized_and_read_timeout().await;
}

#[tokio::test]
async fn revert_and_usage_suite_2() {
    usage_attribution_across_fallback_retry_cancel_and_error().await;
    usage_projection_records_reported_and_never_estimates_missing().await;
    bundle_usage_tree_scope_folds_descendants_and_merges_totals().await;
}

#[test]
fn revert_and_usage_suite_3() {
    calibrated_tokenizer_accuracy_safety_and_blobs();
    token_accounting_modes_cache_anchor_and_tool_payloads();
    reasoning_replay_estimation_matches_route_policies();
}
