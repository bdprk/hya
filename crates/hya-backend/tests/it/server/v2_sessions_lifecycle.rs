//! Session lifecycle over `/v1`: archive/unarchive, `RefreshSessionContext`,
//! ephemeral session reaper & startup sweep, background auto-titling,
//! `RevertSession`/`ForkSession`, and restart interruption recovery.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::fixtures::TestTurn as _;
use crate::test_store::TestLog as _;
#[path = "support/restart_fixture.rs"]
mod restart_fixture;

use futures::future::BoxFuture;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::provider_test_support::{FakeProvider, FakeStep};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::stream;
use hya_api::v2 as pb;
use hya_backend::core_kernel::CoreError;
use hya_backend::engine::{
    BoundSidecarFactory, CreateSession, SessionEngine, SidecarEnvironment, SidecarHandle,
    SidecarStart, TurnBinding,
};
use hya_backend::provider::{CompletionRequest, EventStream, Provider, ProviderError};
use hya_backend::server::{AppState, AppStateBuilder, EphemeralGrace, router};
use hya_backend::store::SessionStore;
use hya_backend::tool::PermissionPolicy;
use hya_native_v3_wire::domain::{
    AgentName, Event, FinishCause, FinishReason, MessageId, ModelRef, Role, SessionId,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore};
use tower::ServiceExt;

use crate::server::harness::{
    GatedProvider, TextProvider, assert_bad, assert_err, collect_sse, create_session,
    create_session_id, create_session_with, default_caps, engine_on, get_json, grpc_channel,
    id_str, ok_get, ok_patch, ok_post, patch, post, run_prompt, start_turn, state_of,
    state_with_provider, state_with_rules, text_events, wait_not_busy, wait_turn,
};
use crate::server::support;

#[tokio::test]
async fn list_sessions_keeps_reverse_creation_order_across_a_rename() {
    let app = router(state_with_provider(TextProvider).await.build());
    let dir = std::env::temp_dir();
    let a = create_session(&app, &dir).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let b = create_session(&app, &dir).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let c = create_session(&app, &dir).await;

    // The most recently updated session must not displace the newest one.
    tokio::time::sleep(Duration::from_millis(10)).await;
    ok_patch(
        &app,
        &format!("/v2/sessions/{a}"),
        json!({"title": "older"}),
    )
    .await;
    let first = ok_get(&app, "/v2/sessions?page.limit=1").await;
    assert_eq!(first["sessions"][0]["id"], c);
    let cursor = id_str(&first["page"]["nextCursor"]);
    ok_patch(
        &app,
        &format!("/v2/sessions/{c}"),
        json!({"title": "renamed"}),
    )
    .await;
    let rest = ok_get(
        &app,
        &format!("/v2/sessions?page.limit=2&page.cursor={cursor}"),
    )
    .await;
    assert_eq!(rest["sessions"][0]["id"], b);
    assert_eq!(rest["sessions"][1]["id"], a);
}

#[tokio::test]
async fn duplicate_session_created_keeps_child_in_parent_listing() {
    let store = SessionStore::connect_memory().await.unwrap();
    let dir = std::env::temp_dir();
    let (engine, _asks) = engine_on(store.clone(), TextProvider, PermissionPolicy::default());
    let app = router(state_of(store.clone(), engine.clone(), &dir).build());
    let root = create_session(&app, &dir).await;
    let child = create_session_id(
        &app,
        json!({"parent": root, "workdir": dir.to_string_lossy()}),
    )
    .await;
    let child_listing = format!("/v2/sessions?parent={root}");
    let child_uri = format!("/v2/sessions/{child}");
    assert_eq!(
        ok_get(&app, &child_listing).await["sessions"][0]["id"],
        json!(child)
    );

    let child_id = child.parse().unwrap();
    let envelopes = store
        .append_batch_ok(
            child_id,
            vec![Event::SessionCreated {
                session: child_id,
                parent: None,
                agent: AgentName::new("build"),
                model: ModelRef::new("fake"),
                workdir: "/other".into(),
                project: None,
                kind: Default::default(),
            }],
        )
        .await;
    engine.publish_envelopes(envelopes);

    assert_eq!(id_str(&ok_get(&app, &child_uri).await["parent"]), root);
    assert_eq!(
        ok_get(&app, &child_listing).await["sessions"][0]["id"],
        json!(child)
    );
}

#[tokio::test]
async fn session_instructions_create_update_and_clear_over_v2() {
    let state = state_with_provider(TextProvider).await.build();
    let app = router(state.clone());
    let dir = std::env::temp_dir();
    let mut grpc = pb::session_client::SessionClient::new(grpc_channel(state).await);

    let invalid = pb::CreateSessionRequest {
        workdir: Some(dir.to_string_lossy().into_owned()),
        instructions: Some(String::new()),
        ..Default::default()
    };
    assert_eq!(
        grpc.create_session(invalid.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert!(
        grpc.list_sessions(pb::ListSessionsRequest::default())
            .await
            .unwrap()
            .into_inner()
            .sessions
            .is_empty()
    );
    let created = grpc
        .create_session(pb::CreateSessionRequest {
            instructions: Some("Use short answers.".into()),
            ..invalid
        })
        .await
        .unwrap()
        .into_inner()
        .session
        .unwrap();
    assert_eq!(created.instructions.as_deref(), Some("Use short answers."));
    let uri = format!("/v2/sessions/{}", created.id);

    let unchanged = ok_patch(&app, &uri, json!({"title": "Editor session"})).await;
    assert_eq!(unchanged["instructions"], "Use short answers.");
    let same = ok_patch(
        &app,
        &uri,
        json!({"instructions": {"text": "Use short answers."}}),
    )
    .await;
    assert_eq!(same["lastSeq"], unchanged["lastSeq"]);
    assert_bad(
        patch(
            &app,
            &uri,
            json!({"title": "Must not apply", "instructions": {"text": "é".repeat(32 * 1024 + 1)}}),
        )
        .await,
    );
    assert_eq!(ok_get(&app, &uri).await["title"], "Editor session");
    let replaced = ok_patch(
        &app,
        &uri,
        json!({"instructions": {"text": "Use examples."}}),
    )
    .await;
    assert_eq!(replaced["instructions"], "Use examples.");
    assert_eq!(
        grpc.update_session(pb::UpdateSessionRequest {
            session: created.id,
            instructions: Some(pb::SessionInstructionsPatch::default()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .instructions,
        None
    );
    assert!(ok_get(&app, &uri).await.get("instructions").is_none());
}

// ---- Archive ----

async fn session_archive_filters_inflight_unarchive_and_grpc_parity() {
    let gate = Arc::new(Semaphore::new(0));
    let state = state_with_provider(GatedProvider::new(Arc::clone(&gate)))
        .await
        .build();
    let app = router(state.clone());
    let dir = std::env::temp_dir();

    let root = create_session(&app, &dir).await;
    let other = create_session(&app, &dir).await;
    let child = create_session_id(
        &app,
        json!({"parent": root, "workdir": dir.to_string_lossy()}),
    )
    .await;
    let root_uri = format!("/v2/sessions/{root}");

    // Archive sets flag & stamp, preserves stamp on repeat, refuses children, filters listings.
    let body = ok_patch(&app, &root_uri, json!({"archived": true})).await;
    let stamp = body["archivedAt"].clone();
    assert!(body["archived"] == json!(true) && stamp.is_string());
    assert_eq!(
        ok_patch(&app, &root_uri, json!({"archived": true})).await["archivedAt"],
        stamp
    );
    assert_bad(
        patch(
            &app,
            &format!("/v2/sessions/{child}"),
            json!({"archived": true}),
        )
        .await,
    );

    let list_ids = |q: &'static str| {
        let app = app.clone();
        async move {
            ok_get(&app, &format!("/v2/sessions{q}")).await["sessions"]
                .as_array()
                .map_or_else(Vec::new, |r| r.iter().map(|x| id_str(&x["id"])).collect())
        }
    };
    assert!(!list_ids("").await.contains(&root));
    assert!(list_ids("?includeArchived=true").await.contains(&root));
    assert_eq!(list_ids("?archivedOnly=true").await, vec![root.clone()]);

    // gRPC UpdateSession & ListSessions archive parity.
    let mut grpc = pb::session_client::SessionClient::new(grpc_channel(state).await);
    let grpc_arch = grpc
        .list_sessions(pb::ListSessionsRequest {
            archived_only: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        grpc_arch
            .sessions
            .iter()
            .map(|s| s.id.as_str())
            .collect::<Vec<_>>(),
        vec![root.as_str()]
    );
    assert!(
        !grpc
            .update_session(pb::UpdateSessionRequest {
                session: root.clone(),
                archived: Some(false),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .archived
    );
    assert!(list_ids("").await.contains(&root) && list_ids("").await.contains(&other));

    // Archiving an inflight session lets its turn finish.
    let turn = start_turn(&app, &root, json!({"prompt": {"text": "work"}})).await;
    let patched = ok_patch(&app, &root_uri, json!({"archived": true})).await;
    assert_eq!(
        (&patched["archived"], &patched["busy"]),
        (&json!(true), &json!(true))
    );
    gate.add_permits(1);
    assert_eq!(
        wait_turn(&app, &root, &turn).await["finish"],
        json!("FINISH_REASON_STOP")
    );
    wait_not_busy(&app, &root).await;
    assert_eq!(ok_get(&app, &root_uri).await["archived"], json!(true));

    // A new prompt streams implicit unarchive; a shell turn unarchives too.
    let announced = collect_sse(&app, &format!("/v2/sessions/{root}/events/stream"), |f| {
        f["event"]["sessionUpdated"]["archived"] == json!(false)
    })
    .await;
    gate.add_permits(1);
    let turn2 = start_turn(&app, &root, json!({"prompt": {"text": "again"}})).await;
    assert!(ok_get(&app, &root_uri).await.get("archived").is_none());
    assert!(
        announced
            .await
            .unwrap()
            .iter()
            .any(|f| f["event"]["sessionUpdated"]["archived"] == json!(false))
    );
    wait_turn(&app, &root, &turn2).await;
    wait_not_busy(&app, &root).await;

    let _ = ok_patch(&app, &root_uri, json!({"archived": true})).await;
    let _ = ok_post(
        &app,
        &format!("/v2/sessions/{root}/turns"),
        json!({"shell": {"command": "true"}}),
    )
    .await;
    assert!(ok_get(&app, &root_uri).await.get("archived").is_none());
}

/// With no bundle claiming the `!` command, a shell turn is refused with the
/// bundle to enable and admits nothing.
async fn shell_turn_without_a_bang_runner_names_direct_shell() {
    let (base, store) = super::harness::engine_and_store(FakeProvider::scripted(vec![])).await;
    let dir = std::env::temp_dir();
    let engine = Arc::new((*base).clone().with_hook_list(Vec::new()));
    let state = state_of(store.clone(), engine, &dir).build();
    let app = router(state.clone());
    let session = create_session(&app, &dir).await;
    let id: SessionId = session.parse().unwrap();
    let before = state.engine.replay(id).await.unwrap().len();

    let (status, body) = post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "true"}}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], json!("invalid_argument"));
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("hya/direct-shell"),
        "{body}"
    );
    assert_eq!(state.engine.replay(id).await.unwrap().len(), before);
}

async fn shell_turn_without_bang_runner_leaves_archived_and_model_untouched() {
    let (base, store) = super::harness::engine_and_store(FakeProvider::scripted(vec![])).await;
    let dir = std::env::temp_dir();
    let engine = Arc::new((*base).clone().with_hook_list(Vec::new()));
    let state = state_of(store.clone(), engine, &dir).build();
    let app = router(state.clone());
    let session = create_session(&app, &dir).await;
    let id: SessionId = session.parse().unwrap();

    let _ = ok_patch(
        &app,
        &format!("/v2/sessions/{session}"),
        json!({"archived": true}),
    )
    .await;
    let before_proj = state.engine.read_projection(id).await.unwrap();
    let before_len = state.engine.replay(id).await.unwrap().len();
    assert!(before_proj.session.archived.is_some());

    let (status, body) = post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({
            "shell": {
                "command": "true",
                "model": { "provider": "other", "model": "changed" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], json!("invalid_argument"));

    let after_proj = state.engine.read_projection(id).await.unwrap();
    assert!(
        after_proj.session.archived.is_some(),
        "refused shell turn must leave archived session archived"
    );
    assert_eq!(
        after_proj.session.model, before_proj.session.model,
        "refused shell turn must not switch session model"
    );
    assert_eq!(state.engine.replay(id).await.unwrap().len(), before_len);
}

async fn shell_turn_keeps_session_agent_reports_failures_and_exact_message_id() {
    use hya_backend::tool::host_runtime::{NativeToolBeforeInput, NativeToolBeforeOutcome};

    struct VetoHook {
        veto_prefix: &'static str,
    }

    impl hya_backend::engine::NativeHook for VetoHook {
        crate::doubles::hook!("veto-hook", ToolExecuteBefore);
        fn tool_execute_before<'a>(
            &'a self,
            input: NativeToolBeforeInput,
        ) -> BoxFuture<
            'a,
            Result<NativeToolBeforeOutcome, hya_backend::tool::host_runtime::HostError>,
        > {
            Box::pin(async move {
                if input.input["command"].as_str() == Some("bad-input") {
                    return Ok(NativeToolBeforeOutcome::Continue { input: json!({}) });
                }
                if input.input["command"]
                    .as_str()
                    .is_some_and(|cmd| cmd.starts_with(self.veto_prefix))
                {
                    return Ok(NativeToolBeforeOutcome::Veto {
                        reason: "vetoed by hook".into(),
                    });
                }
                Ok(NativeToolBeforeOutcome::Continue { input: input.input })
            })
        }
    }

    let dir = support::tempdir("shell-fidelity");
    let rules = crate::common::policy(&["Bash"], &["Bash(denied-cmd*)"]);
    let store = SessionStore::connect_memory().await.unwrap();
    let (base_engine, _asks) = engine_on(store.clone(), FakeProvider::scripted(vec![]), rules);
    let engine = Arc::new((*base_engine).clone().with_hooks(Arc::new(VetoHook {
        veto_prefix: "veto-me",
    })));
    engine
        .runtime_registry()
        .set_known_bundle_tools(std::collections::BTreeSet::from([
            "apply_patch".to_owned(),
            "task".to_owned(),
            "archive".to_owned(),
        ]));
    let state = state_of(store.clone(), Arc::clone(&engine), &dir).build();
    let app = router(state.clone());
    let session = create_session(&app, &dir).await;
    let sid: SessionId = session.parse().unwrap();

    // 0. ShellTurn.agent is ignored: the session agent `build` allows `bash`,
    // `hya-scout` denies `harness:tool/bash` in its resource view.
    let ok_default = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "true"}}),
    )
    .await;
    assert_eq!(
        ok_default["turn"]["state"],
        json!("TURN_STATE_FINISHED"),
        "{ok_default}"
    );
    assert_eq!(
        ok_default["turn"]["finish"],
        json!("FINISH_REASON_STOP"),
        "{ok_default}"
    );
    let as_scout = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "true", "agent": "hya-scout"}}),
    )
    .await;
    assert_eq!(
        as_scout["turn"]["state"],
        json!("TURN_STATE_FINISHED"),
        "ShellTurn.agent=hya-scout must not apply hya-scout's tool view: {as_scout}"
    );
    assert_eq!(
        as_scout["turn"]["finish"],
        json!("FINISH_REASON_STOP"),
        "{as_scout}"
    );
    let scout_msg: MessageId = as_scout["turn"]["id"].as_str().unwrap().parse().unwrap();
    let events = state.engine.replay(sid).await.unwrap();
    assert!(
        events.iter().any(|e| matches!(
            &e.event,
            Event::MessageStarted { message, agent: None, .. } if *message == scout_msg
        )),
        "the shell turn records no agent"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.event, Event::AgentSwitched { .. })),
        "a shell turn never switches the session agent"
    );
    assert_eq!(
        state
            .engine
            .read_projection(sid)
            .await
            .unwrap()
            .session
            .agent,
        Some(AgentName::new("build"))
    );

    // 1. Tool execution error (hook drops required `command` field -> bash ToolError::Input) ->
    // TURN_STATE_FAILED / FINISH_REASON_ERROR (never hardcoded Stop).
    let failed = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "bad-input"}}),
    )
    .await;
    assert_eq!(
        failed["turn"]["state"],
        json!("TURN_STATE_FAILED"),
        "{failed}"
    );
    assert_eq!(
        failed["turn"]["finish"],
        json!("FINISH_REASON_ERROR"),
        "{failed}"
    );

    // 2. Denied command -> TURN_STATE_FAILED / FINISH_REASON_ERROR.
    let denied = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "denied-cmd arg"}}),
    )
    .await;
    assert_eq!(
        denied["turn"]["state"],
        json!("TURN_STATE_FAILED"),
        "{denied}"
    );
    assert_eq!(
        denied["turn"]["finish"],
        json!("FINISH_REASON_ERROR"),
        "{denied}"
    );

    // 3. Vetoed command -> TURN_STATE_FAILED / FINISH_REASON_ERROR.
    let vetoed = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "veto-me now"}}),
    )
    .await;
    assert_eq!(
        vetoed["turn"]["state"],
        json!("TURN_STATE_FAILED"),
        "{vetoed}"
    );
    assert_eq!(
        vetoed["turn"]["finish"],
        json!("FINISH_REASON_ERROR"),
        "{vetoed}"
    );

    // 4. Active shell turn cancelled by CancelTurn { onlyIfCurrent: true } via run.admitted + run.token().
    let mut bus_rx = engine.bus().subscribe();
    let app_for_shell = app.clone();
    let session_for_shell = session.clone();
    let shell_task = tokio::spawn(async move {
        ok_post(
            &app_for_shell,
            &format!("/v2/sessions/{session_for_shell}/turns"),
            json!({"shell": {"command": "sleep 30"}}),
        )
        .await
    });
    let admitted_msg = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(env) = bus_rx.recv().await
                && let Event::MessageStarted {
                    session: s,
                    message,
                    role: Role::Assistant,
                    ..
                } = env.event
                && s == sid
            {
                break message;
            }
        }
    })
    .await
    .expect("shell turn started");
    let cancel_reply = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns/{admitted_msg}/cancel"),
        json!({"onlyIfCurrent": true}),
    )
    .await;
    assert_eq!(
        cancel_reply["state"],
        json!("TURN_STATE_CANCELLED"),
        "CancelTurn(only_if_current=true) must match active shell turn: {cancel_reply}"
    );
    let cancelled = tokio::time::timeout(Duration::from_secs(5), shell_task)
        .await
        .expect("cancelled shell turn exits promptly")
        .unwrap();
    assert_eq!(cancelled["turn"]["id"], json!(admitted_msg.to_string()));
    assert_eq!(
        cancelled["turn"]["state"],
        json!("TURN_STATE_CANCELLED"),
        "{cancelled}"
    );
    assert_eq!(
        cancelled["turn"]["finish"],
        json!("FINISH_REASON_CANCELLED"),
        "{cancelled}"
    );

    // 5. Concurrent engine-side assistant append right after shell MessageFinished:
    // HTTP response MUST still return the shell turn's exact MessageId and finish.
    let mut bus_rx = engine.bus().subscribe();
    let engine_racer = Arc::clone(&engine);
    let racer = tokio::spawn(async move {
        let shell_msg = loop {
            if let Ok(env) = bus_rx.recv().await
                && let Event::MessageFinished {
                    session: s,
                    message,
                    role: Role::Assistant,
                    ..
                } = env.event
                && s == sid
            {
                break message;
            }
        };
        let extra = MessageId::new();
        engine_racer
            .store()
            .append_batch_ok(
                sid,
                vec![
                    crate::events::started(sid, extra, Role::Assistant),
                    crate::events::finished(sid, extra, Role::Assistant, FinishReason::Stop),
                ],
            )
            .await;
        (shell_msg, extra)
    });
    let raced = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"shell": {"command": "denied-cmd race"}}),
    )
    .await;
    let (shell_msg, extra_msg) = tokio::time::timeout(Duration::from_secs(5), racer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raced["turn"]["id"], json!(shell_msg.to_string()));
    assert_ne!(raced["turn"]["id"], json!(extra_msg.to_string()));
    assert_eq!(raced["turn"]["state"], json!("TURN_STATE_FAILED"));
    assert_eq!(raced["turn"]["finish"], json!("FINISH_REASON_ERROR"));
}

// ---- RefreshSessionContext ----

struct RecordingSystemProvider(Arc<Mutex<Vec<String>>>);
#[async_trait]
impl Provider for RecordingSystemProvider {
    crate::doubles::provider!("fake", default_caps());
    async fn stream(
        &self,
        req: CompletionRequest,
        s: SessionId,
        m: MessageId,
    ) -> Result<EventStream, ProviderError> {
        self.0
            .lock()
            .unwrap()
            .push(req.system.clone().unwrap_or_default());
        Ok(Box::pin(stream::iter(
            text_events(s, m, "done").into_iter().map(Ok),
        )))
    }
}

async fn refresh_context_invalidates_agents_md_and_checks_unknown_session() {
    let dir = support::tempdir("refresh-context");
    std::fs::write(dir.join("AGENTS.md"), "RULE_ONE_MARKER\n").unwrap();
    let systems = Arc::new(Mutex::new(Vec::new()));
    let state = state_with_provider(RecordingSystemProvider(Arc::clone(&systems)))
        .await
        .build();
    let engine = state.engine.clone();
    let app = router(state);

    assert_eq!(
        post(
            &app,
            &format!("/v2/sessions/{}/refresh-context", SessionId::new()),
            json!({})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let session = create_session(&app, &dir).await;
    let refresh_uri = format!("/v2/sessions/{session}/refresh-context");
    assert_eq!(
        ok_post(&app, &refresh_uri, json!({})).await["pending"],
        Value::Null
    );

    run_prompt(&app, &session, "hi").await;
    std::fs::write(dir.join("AGENTS.md"), "RULE_TWO_MARKER\n").unwrap();
    run_prompt(&app, &session, "hi").await;
    assert_eq!(
        ok_post(&app, &refresh_uri, json!({})).await["pending"],
        true
    );
    run_prompt(&app, &session, "hi").await;

    let recorded = systems.lock().unwrap().clone();
    assert_eq!(recorded.len(), 3);
    assert!(recorded[0].contains("RULE_ONE_MARKER") && recorded[1].contains("RULE_ONE_MARKER"));
    assert!(recorded[2].contains("RULE_TWO_MARKER") && !recorded[2].contains("RULE_ONE_MARKER"));
    let kinds: Vec<_> = engine
        .replay(session.parse().unwrap())
        .await
        .unwrap()
        .iter()
        .filter_map(|e| match &e.event {
            Event::InitialContextRecorded { .. } => Some("recorded"),
            Event::InitialContextInvalidated { .. } => Some("invalidated"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["recorded", "invalidated", "recorded"]);
    let _ = std::fs::remove_dir_all(&dir);
}

async fn delete_session_finishes_when_the_stored_parent_points_to_itself() {
    let store = SessionStore::connect_memory().await.unwrap();
    let session = SessionId::new();
    let workdir = std::env::temp_dir();
    store
        .append_ok(
            session,
            &Event::SessionCreated {
                session,
                parent: Some(session),
                agent: AgentName::new("hya-bare"),
                model: ModelRef::new("hya/offline"),
                workdir: workdir.to_string_lossy().into_owned(),
                project: None,
                kind: Default::default(),
            },
        )
        .await;
    assert_eq!(store.list_child_sessions(session).await.unwrap(), [session]);

    let (engine, _) = engine_on(store.clone(), TextProvider, PermissionPolicy::default());
    let app = router(state_of(store.clone(), engine, workdir).build());
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        app.oneshot(
            Request::delete(format!("/v2/sessions/{session}"))
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("the parent cycle must not hang deletion")
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(!store.session_exists(session).await.unwrap());
}

// ---- Ephemeral Sessions ----

fn ephemeral_state(store: SessionStore, grace: EphemeralGrace) -> AppStateBuilder {
    let (engine, _) = engine_on(store.clone(), TextProvider, PermissionPolicy::default());
    state_of(store.clone(), engine, std::env::temp_dir()).with_ephemeral_grace(grace)
}

async fn watch_session(app: &axum::Router, session: &str) -> Body {
    let resp = app
        .clone()
        .oneshot(
            Request::get(format!("/v2/sessions/{session}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    resp.into_body()
}

async fn session_exists(app: &axum::Router, session: &str) -> bool {
    get_json(app, &format!("/v2/sessions/{session}")).await.0 == StatusCode::OK
}

async fn gone_within(app: &axum::Router, session: &str, within: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if !session_exists(app, session).await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

async fn ephemeral_watched_reconnected_unclaimed_and_scratch_preservation() {
    let scratch = support::tempdir("ephemeral-scratch");
    let grace = EphemeralGrace {
        unwatched: Duration::from_millis(80),
        unclaimed: Duration::from_millis(80),
        startup: Duration::from_secs(60),
    };
    let app = router(
        ephemeral_state(SessionStore::connect_memory().await.unwrap(), grace)
            .with_scratch_root(&scratch)
            .build(),
    );

    // Watched session kept across multiple viewers and reconnect within grace, then reaped with notices.
    let session = create_session_id(
        &app,
        json!({"workdir": std::env::temp_dir().to_string_lossy(), "ephemeral": true}),
    )
    .await;
    let (first, second) = (
        watch_session(&app, &session).await,
        watch_session(&app, &session).await,
    );
    let (saw_del, saw_proj) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (d, p, target) = (saw_del.clone(), saw_proj.clone(), session.clone());
    let global = collect_sse(&app, "/v2/events/stream", move |f| {
        if f["event"]["sessionDeleted"].is_object() && f["event"]["session"] == target {
            d.store(true, Ordering::SeqCst);
        }
        if f["event"]["projectsUpdated"].is_object() {
            p.store(true, Ordering::SeqCst);
        }
        d.load(Ordering::SeqCst) && p.load(Ordering::SeqCst)
    })
    .await;

    drop(first);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(session_exists(&app, &session).await, "still watched");
    drop(second);
    tokio::time::sleep(Duration::from_millis(15)).await;
    let reconnected = watch_session(&app, &session).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(session_exists(&app, &session).await, "reconnected in grace");
    drop(reconnected);
    assert!(gone_within(&app, &session, Duration::from_secs(2)).await);
    let _ = global.await.unwrap();
    assert!(saw_del.load(Ordering::SeqCst) && saw_proj.load(Ordering::SeqCst));

    // Unclaimed temporary ephemeral session is reaped, leaving its scratch dir intact.
    let body = create_session_with(
        &app,
        json!({"kind": "SESSION_KIND_TEMPORARY", "ephemeral": true}),
    )
    .await
    .1;
    let temp_id = id_str(&body["session"]["id"]);
    let workdir = PathBuf::from(body["session"]["workdir"].as_str().unwrap());
    std::fs::write(workdir.join("notes.txt"), "kept").unwrap();
    assert!(gone_within(&app, &temp_id, Duration::from_secs(2)).await);
    assert_eq!(
        std::fs::read_to_string(workdir.join("notes.txt")).unwrap(),
        "kept"
    );
    let _ = std::fs::remove_dir_all(&scratch);
}

async fn ephemeral_used_non_ephemeral_and_child_sessions_are_never_reaped() {
    let grace = EphemeralGrace {
        unwatched: Duration::from_millis(40),
        unclaimed: Duration::from_secs(60),
        startup: Duration::from_secs(60),
    };
    let app = router(ephemeral_state(SessionStore::connect_memory().await.unwrap(), grace).build());
    let wd = std::env::temp_dir().to_string_lossy().into_owned();

    let prompted = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let titled = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let archived = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let forked = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let watchers = [
        watch_session(&app, &prompted).await,
        watch_session(&app, &titled).await,
        watch_session(&app, &archived).await,
        watch_session(&app, &forked).await,
    ];

    run_prompt(&app, &prompted, "hi").await;
    let _ = ok_patch(
        &app,
        &format!("/v2/sessions/{titled}"),
        json!({"title": "Named"}),
    )
    .await;
    let _ = ok_patch(
        &app,
        &format!("/v2/sessions/{archived}"),
        json!({"archived": true}),
    )
    .await;
    assert_ne!(
        ok_post(&app, &format!("/v2/sessions/{forked}/fork"), json!({})).await["session"]["ephemeral"],
        true
    );

    let plain = create_session_id(&app, json!({"workdir": wd})).await;
    let child_obj = create_session_with(
        &app,
        json!({"workdir": wd, "parent": plain, "ephemeral": true}),
    )
    .await
    .1["session"]
        .clone();
    assert_ne!(child_obj["ephemeral"], true);
    let child = id_str(&child_obj["id"]);
    let pre_obj = create_session_with(
        &app,
        json!({"workdir": wd, "title": "Pre", "ephemeral": true}),
    )
    .await
    .1["session"]
        .clone();
    assert_ne!(pre_obj["ephemeral"], true);
    let pretitled = id_str(&pre_obj["id"]);

    let parent = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let parent_watch = watch_session(&app, &parent).await;
    let kept = create_session_id(&app, json!({"parent": parent, "title": "Keep"})).await;
    let _child_watch = watch_session(&app, &kept).await;
    run_prompt(&app, &kept, "keep").await;
    let messages = format!("/v2/sessions/{kept}/messages");
    let history = ok_get(&app, &messages).await["messages"].clone();
    assert_eq!(history.as_array().unwrap().len(), 2);
    drop(parent_watch);
    drop(watchers);
    for s in [&plain, &child, &pretitled] {
        drop(watch_session(&app, s).await);
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_ne!(
        ok_get(&app, &format!("/v2/sessions/{parent}")).await["ephemeral"],
        true
    );
    assert_eq!(ok_get(&app, &messages).await["messages"], history);
    for s in [
        &prompted, &titled, &archived, &forked, &plain, &child, &pretitled,
    ] {
        assert!(session_exists(&app, s).await, "{s} should stay");
    }
}

/// A temp chat goes once unwatched even after use, registers no Project for
/// its directory, and leaves an ordinary fork behind.
async fn a_used_temp_chat_is_dropped_once_unwatched_and_registers_no_project() {
    let grace = EphemeralGrace {
        unwatched: Duration::from_millis(40),
        unclaimed: Duration::from_secs(60),
        startup: Duration::from_secs(60),
    };
    let app = router(ephemeral_state(SessionStore::connect_memory().await.unwrap(), grace).build());
    let dir = support::tempdir("temp-chat");
    let session = create_session_with(
        &app,
        json!({"workdir": dir.to_string_lossy(), "tempChat": true}),
    )
    .await
    .1["session"]
        .clone();
    assert_eq!(session["tempChat"], true);
    assert_eq!(session["kind"], "SESSION_KIND_TEMPORARY");
    assert!(session["projectId"].as_str().unwrap_or_default().is_empty());
    let id = id_str(&session["id"]);
    let watcher = watch_session(&app, &id).await;
    run_prompt(&app, &id, "hi").await;
    let fork =
        ok_post(&app, &format!("/v2/sessions/{id}/fork"), json!({})).await["session"].clone();
    assert_ne!(fork["tempChat"], true);
    let projects = get_json(&app, "/v2/projects").await.1;
    assert!(
        !projects.to_string().contains(&*dir.to_string_lossy()),
        "{projects}"
    );

    drop(watcher);
    assert!(gone_within(&app, &id, Duration::from_secs(2)).await);
    assert!(session_exists(&app, &id_str(&fork["id"])).await);
    let _ = std::fs::remove_dir_all(&dir);
}

async fn temp_chat_watches_are_excluded_during_reaping() {
    use hya_backend::tool::host_runtime::{
        HostError, NativeSessionCloseInput, NativeSessionLifecycleInput,
    };

    struct LifecycleHook {
        store: SessionStore,
        initial: Mutex<Option<(bool, bool)>>,
        deleting: Notify,
        finish: Notify,
    }

    impl hya_backend::engine::NativeHook for LifecycleHook {
        crate::doubles::hook!("temp-chat-lifecycle", SessionStart, SessionClose);

        fn session_start<'a>(
            &'a self,
            input: NativeSessionLifecycleInput,
        ) -> BoxFuture<'a, Result<(), HostError>> {
            Box::pin(async move {
                let projection = self
                    .store
                    .read_projection_shared(input.session)
                    .await
                    .unwrap();
                let temp_chat = projection
                    .session
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("tempChat"))
                    == Some(&Value::Bool(true));
                *self.initial.lock().unwrap() = Some((temp_chat, projection.session.ephemeral));
                Ok(())
            })
        }

        fn session_close<'a>(
            &'a self,
            _: NativeSessionCloseInput,
        ) -> BoxFuture<'a, Result<(), HostError>> {
            Box::pin(async move {
                self.deleting.notify_one();
                self.finish.notified().await;
                Ok(())
            })
        }
    }

    let store = SessionStore::connect_memory().await.unwrap();
    let hook = Arc::new(LifecycleHook {
        store: store.clone(),
        initial: Mutex::default(),
        deleting: Notify::new(),
        finish: Notify::new(),
    });
    let (engine, _) = engine_on(store.clone(), TextProvider, PermissionPolicy::default());
    let state = state_of(
        store.clone(),
        Arc::new((*engine).clone().with_hooks(hook.clone())),
        std::env::temp_dir(),
    )
    .with_ephemeral_grace(EphemeralGrace {
        unwatched: Duration::from_millis(40),
        unclaimed: Duration::from_millis(40),
        startup: Duration::from_secs(60),
    })
    .build();
    let app = router(state.clone());
    let mut grpc = pb::events_client::EventsClient::new(grpc_channel(state).await);
    let workdir = std::env::temp_dir();
    // Keep the unclaimed grace period from elapsing during initial subscription.
    // A blocking task prevents paused Tokio time from jumping while SQLite runs.
    tokio::time::pause();
    let (hold_clock, release) = tokio::sync::oneshot::channel::<()>();
    let clock = tokio::task::spawn_blocking(move || {
        let _ = release.blocking_recv();
    });
    let id = create_session_id(
        &app,
        json!({"workdir": workdir, "tempChat": true, "ephemeral": true}),
    )
    .await;
    assert_eq!(*hook.initial.lock().unwrap(), Some((true, true)));

    let watcher = watch_session(&app, &id).await;
    tokio::time::resume();
    drop(hold_clock);
    clock.await.unwrap();
    let control = create_session_id(&app, json!({"workdir": workdir, "ephemeral": true})).await;
    assert!(gone_within(&app, &control, Duration::from_secs(2)).await);
    assert!(
        session_exists(&app, &id).await,
        "the open stream keeps the temp chat"
    );
    drop(watcher);

    tokio::time::timeout(Duration::from_secs(2), hook.deleting.notified())
        .await
        .unwrap();
    assert!(
        session_exists(&app, &id).await,
        "deletion is still in progress"
    );
    let response = app
        .clone()
        .oneshot(
            Request::get(format!("/v2/sessions/{id}/events/stream"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["code"],
        "session_not_found"
    );
    let error = grpc
        .stream_session_events(pb::StreamSessionEventsRequest {
            session: id.clone(),
            ..Default::default()
        })
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), tonic::Code::NotFound);

    hook.finish.notify_one();
    assert!(gone_within(&app, &id, Duration::from_secs(2)).await);
}

async fn opening_an_empty_mcp_lease_clears_the_previous_editors_tools() {
    use axum::response::IntoResponse;

    let peer = axum::Router::new().route(
        "/mcp",
        axum::routing::post(|axum::Json(request): axum::Json<Value>| async move {
            let result = match request["method"].as_str() {
                Some("initialize") => {
                    json!({"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}})
                }
                Some("notifications/initialized") => return StatusCode::ACCEPTED.into_response(),
                Some("tools/list") => json!({"tools": [{
                    "name": "ping",
                    "description": "Ping",
                    "inputSchema": {"type": "object"}
                }]}),
                Some("resources/list") => json!({"resources": []}),
                Some("resources/templates/list") => json!({"resourceTemplates": []}),
                method => panic!("unexpected MCP method {method:?}"),
            };
            axum::Json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
                .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        axum::serve(listener, peer)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });

    let state = state_with_provider(TextProvider).await.build();
    let app = router(state.clone());
    let workdir = std::env::temp_dir();
    let session = create_session(&app, &workdir).await;
    let id = session.parse().unwrap();
    let has_peer_tool = || async {
        state
            .engine
            .bind_session_runtime(id, &workdir)
            .await
            .unwrap()
            .tool_schemas()
            .iter()
            .any(|tool| tool.name.as_str() == "mcp__peerA__ping")
    };

    let mut mcp = pb::mcp_client::McpClient::new(grpc_channel(state.clone()).await);
    let mut first = mcp
        .open_mcp_session(pb::OpenMcpSessionRequest {
            session: session.clone(),
            peers: vec![pb::SessionMcpPeer {
                name: "peerA".into(),
                url: url.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.message().await.unwrap().unwrap().session, session);
    assert!(has_peer_tool().await);

    let mut empty = mcp
        .open_mcp_session(pb::OpenMcpSessionRequest {
            session: session.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(empty.message().await.unwrap().unwrap().session, session);
    assert!(!has_peer_tool().await, "the first stream is still open");
    drop(first);
    drop(empty);

    // Release the current lease by closing its stream, without a replacement.
    let mut current = mcp
        .open_mcp_session(pb::OpenMcpSessionRequest {
            session: session.clone(),
            peers: vec![pb::SessionMcpPeer {
                name: "peerA".into(),
                url: url.clone(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.message().await.unwrap().unwrap().session, session);
    assert!(has_peer_tool().await);
    drop(current);
    tokio::time::timeout(Duration::from_secs(5), async {
        while has_peer_tool().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stream closure must release session tools");

    // Admission with only a directory creates a new, independently scoped session.
    let mut created = mcp
        .open_mcp_session(pb::OpenMcpSessionRequest {
            workdir: workdir.to_string_lossy().into_owned(),
            peers: vec![pb::SessionMcpPeer {
                name: "peerA".into(),
                url,
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let other = created.message().await.unwrap().unwrap().session;
    assert_ne!(other, session);
    assert!(session_exists(&app, &other).await);
    assert!(!has_peer_tool().await);
    drop(created);

    for (request, expected) in [
        (
            pb::OpenMcpSessionRequest::default(),
            tonic::Code::InvalidArgument,
        ),
        (
            pb::OpenMcpSessionRequest {
                session: SessionId::new().to_string(),
                ..Default::default()
            },
            tonic::Code::NotFound,
        ),
    ] {
        let error = mcp.open_mcp_session(request).await.err().unwrap();
        assert_eq!(error.code(), expected);
    }

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
}

async fn ephemeral_startup_sweep_drops_abandoned_and_spares_used_plain_and_rewatched() {
    let dir = support::tempdir("ephemeral-sweep");
    let db = dir.join("sessions.db").to_string_lossy().into_owned();
    let (abandoned, rewatched, used, plain, parent, child) = {
        let (engine, _) = engine_on(
            SessionStore::connect(&db).await.unwrap(),
            TextProvider,
            PermissionPolicy::default(),
        );
        let mut ids = Vec::new();
        for i in 0..6 {
            ids.push(
                engine
                    .create(crate::fixtures::project(
                        (i == 5).then(|| ids[4]),
                        "build",
                        "fake",
                        std::env::temp_dir().to_string_lossy().into_owned(),
                    ))
                    .await
                    .unwrap(),
            );
        }
        for &id in ids.iter().take(3) {
            engine.set_session_ephemeral(id, true).await.unwrap();
        }
        engine.set_title(ids[2], "Used".into()).await.unwrap();
        // Older databases can still mark a parent with a child as ephemeral.
        engine.set_session_ephemeral(ids[4], true).await.unwrap();
        (ids[0], ids[1], ids[2], ids[3], ids[4], ids[5])
    };
    let app = router(
        ephemeral_state(
            SessionStore::connect(&db).await.unwrap(),
            EphemeralGrace {
                unwatched: Duration::from_secs(60),
                unclaimed: Duration::from_secs(60),
                startup: Duration::from_millis(45),
            },
        )
        .build(),
    );
    let viewer = watch_session(&app, &rewatched.to_string()).await;
    assert!(gone_within(&app, &abandoned.to_string(), Duration::from_secs(2)).await);
    tokio::time::sleep(Duration::from_millis(60)).await;
    for s in [rewatched, used, plain, parent, child] {
        assert!(session_exists(&app, &s.to_string()).await);
    }
    drop(viewer);
    let _ = std::fs::remove_dir_all(&dir);
}

fn write_turn(content: &str) -> Vec<Vec<FakeStep>> {
    vec![
        FakeStep::tool_round("write", json!({"path": "a.txt", "content": content})),
        FakeStep::text_round("done"),
    ]
}

async fn edit_fixture(
    label: &str,
    script: Vec<Vec<FakeStep>>,
) -> (axum::Router, Arc<SessionEngine>, PathBuf) {
    let dir = support::tempdir(label).canonicalize().unwrap();
    let rules = crate::common::policy(&["Edit", "Read"], &[]);
    let (state, _, engine) =
        state_with_rules(FakeProvider::scripted_turns(script), rules, dir.clone()).await;
    (router(state.build()), engine, dir)
}

async fn revert_hides_turns_restores_files_commits_and_maps_errors() {
    let (app, engine, dir) = edit_fixture(
        "v1-revert",
        [write_turn("one"), write_turn("two"), write_turn("three")].concat(),
    )
    .await;
    let a = dir.join("a.txt");
    let session = create_session(&app, &dir).await;
    let rev_uri = format!("/v2/sessions/{session}/revert");
    assert_eq!(
        post(&app, &rev_uri, json!({})).await.0,
        StatusCode::BAD_REQUEST
    );

    run_prompt(&app, &session, "first").await;
    run_prompt(&app, &session, "second").await;
    let msgs = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await["messages"]
        .as_array()
        .cloned()
        .unwrap();
    let (assistant_id, second_user) = (id_str(&msgs[1]["id"]), id_str(&msgs[2]["id"]));

    // Error mapping: assistant target -> 400, unknown msg -> 404, untilSeq -> 400, busy -> 409.
    assert_eq!(
        post(&app, &rev_uri, json!({"messageId": assistant_id}))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_err(
        post(
            &app,
            &rev_uri,
            json!({"messageId": "msg_00000000-0000-7000-8000-000000000000"}),
        )
        .await,
        StatusCode::NOT_FOUND,
        "not_found",
    );
    assert_eq!(
        post(&app, &rev_uri, json!({"untilSeq": "3"})).await.0,
        StatusCode::BAD_REQUEST
    );
    let lease = engine.try_begin_turn(session.parse().unwrap()).unwrap();
    assert_err(
        post(&app, &rev_uri, json!({})).await,
        StatusCode::CONFLICT,
        "session_busy",
    );
    drop(lease);

    // Revert hides turn & restores file, replays `sessionReverted`, undo restores both.
    let rev = ok_post(&app, &rev_uri, json!({})).await;
    assert_eq!(
        (
            &rev["session"]["revert"]["messageId"],
            &rev["session"]["revert"]["hiddenMessages"],
            &rev["files"][0]["action"]
        ),
        (&json!(second_user), &json!(2), &json!("restored"))
    );
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "one");
    assert_eq!(
        ok_get(&app, &format!("/v2/sessions/{session}/messages")).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(
        ok_get(&app, &format!("/v2/sessions/{session}/events")).await["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["sessionReverted"]["messageId"] == json!(second_user))
    );

    // Manual compaction must leave the hidden turn and its file edit available for redo.
    assert_bad(post(&app, &format!("/v2/sessions/{session}/compact"), json!({})).await);
    assert_eq!(
        ok_get(&app, &format!("/v2/sessions/{session}")).await["revert"],
        rev["session"]["revert"]
    );
    assert!(
        ok_post(&app, &rev_uri, json!({"undo": true})).await["session"]
            .get("revert")
            .is_none()
    );
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "two");
    assert_bad(post(&app, &rev_uri, json!({"undo": true})).await);

    // Next prompt commits a pending revert.
    let _ = ok_post(&app, &rev_uri, json!({})).await;
    run_prompt(&app, &session, "third").await;
    assert!(
        ok_get(&app, &format!("/v2/sessions/{session}"))
            .await
            .get("revert")
            .is_none()
    );
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "three");
    let _ = std::fs::remove_dir_all(&dir);
}

async fn fork_rejects_only_cuts_including_an_unfinished_reply() {
    let gate = Arc::new(Semaphore::new(0));
    let entered = Arc::new(Semaphore::new(0));
    let provider = GatedProvider::with_entered(gate.clone(), entered.clone());
    let app = router(state_with_provider(provider).await.build());
    let session = create_session(&app, &std::env::temp_dir()).await;
    let uri = format!("/v2/sessions/{session}/fork");
    let turn = start_turn(&app, &session, json!({"prompt": {"text": "mid-turn"}})).await;
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();

    for body in [json!({}), json!({"untilSeq": u64::MAX.to_string()})] {
        assert_err(
            post(&app, &uri, body).await,
            StatusCode::CONFLICT,
            "session_busy",
        );
    }
    let messages = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await;
    let cut = ok_post(
        &app,
        &uri,
        json!({"messageId": messages["messages"][0]["id"]}),
    )
    .await;
    assert_eq!(cut["promptText"], "mid-turn");

    gate.add_permits(1);
    assert_eq!(
        wait_turn(&app, &session, &turn).await["finish"],
        "FINISH_REASON_STOP"
    );
    let head = ok_post(&app, &uri, json!({})).await;
    let fork = id_str(&head["session"]["id"]);
    let copied = ok_get(&app, &format!("/v2/sessions/{fork}/messages")).await;
    assert_eq!(copied["messages"][1]["finish"], "FINISH_REASON_STOP");
}

async fn fork_copies_head_or_cut_preserves_metadata_and_maps_errors() {
    let (app, engine, dir) =
        edit_fixture("v1-fork", [write_turn("one"), write_turn("two")].concat()).await;
    let session = create_session(&app, &dir).await;
    let fork_uri = format!("/v2/sessions/{session}/fork");
    run_prompt(&app, &session, "first").await;
    run_prompt(&app, &session, "second").await;
    let msgs = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await["messages"]
        .as_array()
        .cloned()
        .unwrap();
    let (assistant_id, second_user) = (id_str(&msgs[1]["id"]), id_str(&msgs[2]["id"]));

    // Head fork copies all 4 messages, records `forkedFrom`, and titles `<id> (fork)`.
    let head = ok_post(&app, &fork_uri, json!({})).await;
    let head_id = id_str(&head["session"]["id"]);
    assert_eq!(
        (
            &head["session"]["forkedFrom"]["session"],
            &head["session"]["title"]
        ),
        (&json!(session), &json!(format!("{session} (fork)")))
    );
    assert_eq!(
        ok_get(&app, &format!("/v2/sessions/{head_id}/messages")).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    // Forking a titled session adds `(fork)` once and does not stack it.
    engine
        .set_title(session.parse().unwrap(), "Plan".into())
        .await
        .unwrap();
    let tf = ok_post(&app, &fork_uri, json!({})).await["session"].clone();
    assert_eq!(tf["title"], json!("Plan (fork)"));
    assert_eq!(
        ok_post(
            &app,
            &format!("/v2/sessions/{}/fork", tf["id"].as_str().unwrap()),
            json!({})
        )
        .await["session"]["title"],
        json!("Plan (fork)")
    );

    // Cut by messageId and untilSeq; bad targets return 400/404.
    let cut = ok_post(&app, &fork_uri, json!({"messageId": second_user})).await;
    assert_eq!(
        (
            &cut["promptText"],
            &cut["session"]["forkedFrom"]["messageId"]
        ),
        (&json!("second"), &json!(second_user))
    );
    assert_eq!(
        ok_get(
            &app,
            &format!(
                "/v2/sessions/{}/messages",
                cut["session"]["id"].as_str().unwrap()
            )
        )
        .await["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let started: u64 = ok_get(&app, &format!("/v2/sessions/{session}/events")).await["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["messageStarted"]["message"] == json!(second_user))
        .and_then(|e| e["seq"].as_str())
        .unwrap()
        .parse()
        .unwrap();
    let cut_seq = ok_post(
        &app,
        &fork_uri,
        json!({"untilSeq": (started - 1).to_string()}),
    )
    .await;
    assert_eq!(
        ok_get(
            &app,
            &format!(
                "/v2/sessions/{}/messages",
                cut_seq["session"]["id"].as_str().unwrap()
            )
        )
        .await["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        post(&app, &fork_uri, json!({"messageId": assistant_id}))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post(
            &app,
            &fork_uri,
            json!({"messageId": "msg_00000000-0000-7000-8000-000000000000"})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    // Forking a reverted session copies only visible messages; temporary kind is preserved.
    let _ = ok_post(&app, &format!("/v2/sessions/{session}/revert"), json!({})).await;
    let rev_fork = id_str(&ok_post(&app, &fork_uri, json!({})).await["session"]["id"]);
    assert_eq!(
        ok_get(&app, &format!("/v2/sessions/{rev_fork}/messages")).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let temp_src = engine
        .create(CreateSession {
            parent: None,
            agent: AgentName::new("build"),
            model: ModelRef::new("fake"),
            workdir: dir.to_string_lossy().into_owned(),
            project: None,
            kind: hya_native_v3_wire::domain::SessionKind::Temporary,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap();
    let temp_fork: SessionId = ok_post(&app, &format!("/v2/sessions/{temp_src}/fork"), json!({}))
        .await["session"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        engine
            .read_projection(temp_fork)
            .await
            .unwrap()
            .session
            .kind,
        hya_native_v3_wire::domain::SessionKind::Temporary
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---- Restart Interruption & Recovery ----

#[derive(Clone, Default)]
struct GatedSidecar {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}
impl SidecarEnvironment for GatedSidecar {
    fn factory_for(
        &self,
        _: &TurnBinding,
        _: &str,
    ) -> Result<Option<Arc<dyn BoundSidecarFactory>>, CoreError> {
        Ok(Some(Arc::new(self.clone())))
    }
}
impl BoundSidecarFactory for GatedSidecar {
    fn start<'a>(
        &'a self,
        _: SidecarStart,
    ) -> BoxFuture<'a, Result<Box<dyn SidecarHandle>, CoreError>> {
        Box::pin(async move { Ok(Box::new(self.clone()) as Box<dyn SidecarHandle>) })
    }
}
impl SidecarHandle for GatedSidecar {
    fn ready<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        })
    }
    fn shutdown<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move { Ok(()) })
    }
}

struct FailingSidecar;
impl SidecarEnvironment for FailingSidecar {
    fn factory_for(
        &self,
        _: &TurnBinding,
        _: &str,
    ) -> Result<Option<Arc<dyn BoundSidecarFactory>>, CoreError> {
        Err(CoreError::Invalid("sidecar preparation failed".into()))
    }
}

async fn restart_prestart_cancel_failure_and_chained_restore() {
    use restart_fixture::*;

    // 1. Pre-start sidecar interruption + chained restore tracks pending resume.
    let (store, provider, engine, agent, session) = fixture().await;
    let sidecar = Arc::new(GatedSidecar::default());
    let state = AppState::builder(
        store.clone(),
        Arc::new(
            next_engine(&store, provider.clone(), engine.runtime_owner())
                .with_sidecar_environment(sidecar.clone()),
        ),
        agent.clone(),
    )
    .build();
    assert_eq!(
        post_prompt(router(state.clone()), session).await,
        StatusCode::OK
    );
    entered(&sidecar.entered).await;
    state
        .stop_for_restart(Duration::from_secs(1))
        .await
        .unwrap();
    let first_row = store.list_pending_resumes().await.unwrap();
    assert_eq!(first_row.len(), 1);
    assert_eq!(
        messages(&store.read_projection(session).await.unwrap()),
        vec![
            (Role::User, Some(FinishReason::Stop), None),
            (
                Role::Assistant,
                Some(FinishReason::Cancelled),
                Some(FinishCause::Shutdown)
            ),
        ]
    );
    let sidecar2 = Arc::new(GatedSidecar::default());
    let second = AppState::builder(
        store.clone(),
        Arc::new(
            next_engine(&store, provider.clone(), engine.runtime_owner())
                .with_sidecar_environment(sidecar2.clone()),
        ),
        agent.clone(),
    )
    .build();
    assert_eq!(second.resume_interrupted_turns().await, vec![session]);
    entered(&sidecar2.entered).await;
    assert_eq!(restore_count(&store, session).await, 1);
    second
        .stop_for_restart(Duration::from_secs(1))
        .await
        .unwrap();
    let second_row = store.list_pending_resumes().await.unwrap();
    assert!(second_row.len() == 1 && second_row[0].message != first_row[0].message);

    // 2. User cancel via HTTP before restored assistant starts clears pending resume.
    let sidecar3 = Arc::new(GatedSidecar::default());
    let third = AppState::builder(
        store.clone(),
        Arc::new(
            next_engine(&store, provider.clone(), engine.runtime_owner())
                .with_sidecar_environment(sidecar3.clone()),
        ),
        agent.clone(),
    )
    .build();
    let app = router(third.clone());
    assert_eq!(third.resume_interrupted_turns().await, vec![session]);
    entered(&sidecar3.entered).await;
    let _ = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns/test/cancel"),
        Value::Null,
    )
    .await;
    wait_idle(app, session).await;
    let last = store
        .read_projection(session)
        .await
        .unwrap()
        .session
        .messages
        .pop()
        .unwrap();
    assert_eq!(
        (last.role, last.finish, last.cause),
        (
            Role::Assistant,
            Some(FinishReason::Cancelled),
            Some(FinishCause::UserCancel)
        )
    );
    assert!(
        store.list_pending_resumes().await.unwrap().is_empty()
            && provider.requests.lock().unwrap().is_empty()
    );

    // 3. Sidecar prep failure before restored assistant starts closes prompt with error.
    let (store, provider, engine, agent, session) = fixture().await;
    seed_interruption(&store, session).await;
    let state = AppState::builder(
        store.clone(),
        Arc::new(
            next_engine(&store, provider.clone(), engine.runtime_owner())
                .with_sidecar_environment(Arc::new(FailingSidecar)),
        ),
        agent,
    )
    .build();
    assert_eq!(state.resume_interrupted_turns().await, vec![session]);
    wait_idle(router(state), session).await;
    let last = store
        .read_projection(session)
        .await
        .unwrap()
        .session
        .messages
        .pop()
        .unwrap();
    assert_eq!(
        (last.role, last.finish, last.cause),
        (Role::Assistant, Some(FinishReason::Error), None)
    );
    assert!(
        last.error
            .unwrap()
            .message
            .contains("sidecar preparation failed")
    );
    assert!(store.list_pending_resumes().await.unwrap().is_empty());
}

async fn undo_after_interruption_drops_pending_restore() {
    use restart_fixture::*;

    for injected in [false, true] {
        let (store, provider, engine, agent, session) = fixture().await;
        engine.admit_ok(session, "work".into()).await;
        seed_interruption(&store, session).await;
        if injected {
            assert!(
                engine
                    .inject_restart_prompt(session)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        let app = router(AppState::builder(store.clone(), engine.clone(), agent.clone()).build());
        let _ = ok_post(&app, &format!("/v2/sessions/{session}/revert"), json!({})).await;
        let next = AppState::builder(
            store.clone(),
            Arc::new(next_engine(
                &store,
                provider.clone(),
                engine.runtime_owner(),
            )),
            agent,
        )
        .build();
        assert!(next.resume_interrupted_turns().await.is_empty());
        assert!(store.list_pending_resumes().await.unwrap().is_empty());
        assert!(
            store
                .read_projection(session)
                .await
                .unwrap()
                .session
                .revert
                .is_some()
        );
        assert!(provider.requests.lock().unwrap().is_empty());
    }
}

// Consolidated scenario suites.
#[tokio::test]
async fn v2_sessions_lifecycle_suite_1() {
    session_archive_filters_inflight_unarchive_and_grpc_parity().await;
    shell_turn_without_a_bang_runner_names_direct_shell().await;
    shell_turn_without_bang_runner_leaves_archived_and_model_untouched().await;
    shell_turn_keeps_session_agent_reports_failures_and_exact_message_id().await;
}

#[tokio::test]
async fn reaping_a_stale_candidate_preserves_live_session_state() {
    let store = SessionStore::connect_memory().await.unwrap();
    let (engine, _asks) = engine_on(store.clone(), TextProvider, PermissionPolicy::default());
    let create = || {
        crate::fixtures::project(
            None,
            "build",
            "fake",
            std::env::temp_dir().to_string_lossy().into_owned(),
        )
    };
    let s = engine.create(create()).await.unwrap();
    assert!(engine.prepare_ephemeral_reap(s).await.unwrap().is_none());
    engine.set_session_ephemeral(s, true).await.unwrap();
    let candidate = engine.prepare_ephemeral_reap(s).await.unwrap().unwrap();
    engine.set_title(s, "used".into()).await.unwrap();
    assert!(!candidate.commit().await.unwrap());
    assert_eq!(
        engine
            .read_projection(s)
            .await
            .unwrap()
            .session
            .title
            .as_deref(),
        Some("used")
    );
    assert!(engine.prepare_ephemeral_reap(s).await.unwrap().is_none());

    let leaf = engine.create(create()).await.unwrap();
    engine.set_session_ephemeral(leaf, true).await.unwrap();
    let candidate = engine.prepare_ephemeral_reap(leaf).await.unwrap().unwrap();
    assert!(candidate.commit().await.unwrap());
    assert!(!store.session_exists(leaf).await.unwrap());
    assert!(store.session_exists(s).await.unwrap());
}

#[tokio::test]
async fn ephemeral_reap_retries_after_transient_store_error() {
    use sqlx::Connection as _;
    let dir = support::tempdir("ephemeral-reap-retry");
    let db = dir.join("sessions.db").to_string_lossy().into_owned();
    let grace = EphemeralGrace {
        unwatched: Duration::from_millis(50),
        unclaimed: Duration::from_secs(60),
        startup: Duration::from_secs(60),
    };
    let app = router(ephemeral_state(SessionStore::connect(&db).await.unwrap(), grace).build());
    let wd = std::env::temp_dir().to_string_lossy().into_owned();
    let session = create_session_id(&app, json!({"workdir": wd, "ephemeral": true})).await;
    let watch = watch_session(&app, &session).await;
    // Inject a transient store failure: every event_log delete aborts.
    let mut raw = sqlx::SqliteConnection::connect(&format!("sqlite://{db}"))
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_event_log_delete BEFORE DELETE ON event_log \
         BEGIN SELECT RAISE(ABORT, 'injected transient failure'); END",
    )
    .execute(&mut raw)
    .await
    .unwrap();
    drop(watch);
    // Let the reaper fire (50 ms grace) and hit the injected error.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        session_exists(&app, &session).await,
        "delete must have failed while the trigger was present"
    );
    // The store recovers; a retried reap would now succeed.
    sqlx::query("DROP TRIGGER fail_event_log_delete")
        .execute(&mut raw)
        .await
        .unwrap();
    raw.close().await.unwrap();
    let reaped = gone_within(&app, &session, Duration::from_secs(3)).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        reaped,
        "unwatched ephemeral session {session} was never reaped after the transient store error (no reschedule)"
    );
}

#[tokio::test]
async fn v2_sessions_lifecycle_suite_2() {
    refresh_context_invalidates_agents_md_and_checks_unknown_session().await;
    delete_session_finishes_when_the_stored_parent_points_to_itself().await;
    ephemeral_watched_reconnected_unclaimed_and_scratch_preservation().await;
    ephemeral_used_non_ephemeral_and_child_sessions_are_never_reaped().await;
}

#[tokio::test]
async fn v2_sessions_lifecycle_suite_3() {
    a_used_temp_chat_is_dropped_once_unwatched_and_registers_no_project().await;
    temp_chat_watches_are_excluded_during_reaping().await;
    opening_an_empty_mcp_lease_clears_the_previous_editors_tools().await;
    ephemeral_startup_sweep_drops_abandoned_and_spares_used_plain_and_rewatched().await;
}

#[tokio::test]
async fn v2_sessions_lifecycle_suite_4() {
    revert_hides_turns_restores_files_commits_and_maps_errors().await;
    fork_rejects_only_cuts_including_an_unfinished_reply().await;
    fork_copies_head_or_cut_preserves_metadata_and_maps_errors().await;
    restart_prestart_cancel_failure_and_chained_restore().await;
    undo_after_interruption_drops_pending_restore().await;
}
