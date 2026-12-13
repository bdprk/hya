//! Core `/v1` HTTP contract: process/config/catalog/logs, session CRUD and
//! error model, event-driven turns and busy/cancel, filesystem endpoints,
//! MCP/project/VCS/workflow/schema surfaces, PTY lifecycle, and pagination.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::future::BoxFuture;
use futures::{SinkExt, StreamExt};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::provider_test_support::{FakeProvider, FakeStep};
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use hya_backend::server::{AppStateBuilder, ShutdownReason, build, router};
use hya_native_v3_wire::domain::FinishReason;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tower::ServiceExt;

use crate::server::harness::patch as patch_json;
use crate::server::harness::{
    assert_err, b64_decode, b64_encode, create_session, enc, get_json, id_str, ok_del, ok_get,
    ok_patch, ok_post, post, run_prompt, send_raw, serve_server, state_with_provider,
};
use crate::server::support;

async fn hello_state() -> AppStateBuilder {
    state_with_provider(FakeProvider::scripted_turns(vec![vec![
        FakeStep::Text("hello from the agent".into()),
        FakeStep::Finish(FinishReason::Stop),
    ]]))
    .await
}

async fn process_config_catalog_and_logs_answer() {
    let app = router(hello_state().await.build());
    assert_eq!(ok_get(&app, "/v2/health").await["ok"], json!(true));
    let _ = ok_get(&app, "/v2/location").await;
    assert!(ok_get(&app, "/v2/config").await["values"].is_object());
    assert_eq!(
        ok_patch(
            &app,
            "/v2/config",
            json!({"patch": {"v1Probe": {"nested": true}}})
        )
        .await["values"]["v1Probe"]["nested"],
        json!(true)
    );
    assert!(
        ok_get(&app, "/v2/models").await["models"]
            .as_array()
            .is_some_and(|r| !r.is_empty())
    );
    assert!(
        ok_get(&app, "/v2/tools").await["tools"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["name"] == "read"))
    );
    let _ = ok_post(
        &app,
        "/v2/logs",
        json!({"service": "tui", "level": "LOG_LEVEL_INFO", "message": "probe"}),
    )
    .await;
}

async fn session_crud_defaults_and_error_model() {
    let app = router(hello_state().await.build());
    let workdir = std::env::temp_dir().to_string_lossy().into_owned();

    // Empty agent falls back to the bound catalog's default agent, empty model
    // to the server default; an explicit model keeps the default agent.
    assert_eq!(
        ok_post(&app, "/v2/sessions", json!({"workdir": workdir})).await["session"]["agent"],
        json!("hya-main")
    );
    let explicit = ok_post(
        &app,
        "/v2/sessions",
        json!({"workdir": workdir, "model": "other/m"}),
    )
    .await;
    assert_eq!(
        (
            &explicit["session"]["agent"],
            &explicit["session"]["model"]["modelId"]
        ),
        (&json!("hya-main"), &json!("m"))
    );

    // Create, get, patch, list, delete, and 404 after delete.
    let session = create_session(&app, &std::env::temp_dir()).await;
    let uri = format!("/v2/sessions/{session}");
    let got = ok_get(&app, &uri).await;
    assert_eq!(
        (&got["id"], &got["agent"]),
        (&json!(session), &json!("build"))
    );
    assert_eq!(
        ok_patch(&app, &uri, json!({"title": "v1 probe"})).await["title"],
        json!("v1 probe")
    );
    assert!(
        ok_get(&app, "/v2/sessions").await["sessions"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["id"] == json!(session)))
    );
    assert_eq!(
        get_json(&app, "/v2/sessions/hysec_00000000000000000000")
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let _ = ok_del(&app, &uri).await;
    assert_err(
        get_json(&app, &uri).await,
        StatusCode::NOT_FOUND,
        "session_not_found",
    );

    // Invalid requests render the stable error envelope.
    assert_err(
        post(
            &app,
            "/v2/sessions/not-a-session/turns",
            json!({"prompt": {"text": "x"}}),
        )
        .await,
        StatusCode::BAD_REQUEST,
        "invalid_argument",
    );
    assert_err(
        post(&app, "/v2/sessions", json!({"agent": "build"})).await,
        StatusCode::BAD_REQUEST,
        "invalid_argument",
    );
    // Positional JSON arrays and null non-optional fields are rejected.
    for body in [json!([]), json!(["build"]), json!({"agent": null})] {
        assert_err(
            post(&app, "/v2/sessions", body).await,
            StatusCode::BAD_REQUEST,
            "invalid_argument",
        );
    }
    // Unknown field diagnostics list accepted fields rather than "there are no fields".
    let (unknown_status, unknown_body) = post(&app, "/v2/sessions", json!({"agnt": "build"})).await;
    assert_err(
        (unknown_status, unknown_body.clone()),
        StatusCode::BAD_REQUEST,
        "invalid_argument",
    );
    assert!(
        unknown_body["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("agent") && !m.contains("there are no fields")),
        "{unknown_body}"
    );
    // A valid JSON body followed by more data is rejected, not truncated.
    let resp = app
        .clone()
        .oneshot(
            Request::post("/v2/sessions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(format!("{} {{}}", json!({"workdir": workdir}))))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body: Value = serde_json::from_slice(
        &http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_err(
        (status, body.clone()),
        StatusCode::BAD_REQUEST,
        "invalid_argument",
    );
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("trailing characters")),
        "{body}"
    );
    let _ = ok_get(&app, "/v2/interactions").await;
}

async fn turn_lifecycle_busy_cancel_and_replay() {
    let state = hello_state().await.build();
    let engine = Arc::clone(&state.engine);
    let app = router(state);
    let session = create_session(&app, &std::env::temp_dir()).await;

    let admitted = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns"),
        json!({"prompt": {"text": "say hello"}}),
    )
    .await;
    let turn = id_str(&admitted["turn"]["id"]);
    assert_eq!(admitted["turn"]["state"], json!("TURN_STATE_RUNNING"));

    let waited = ok_post(
        &app,
        &format!("/v2/sessions/{session}/turns/{turn}/wait"),
        json!({}),
    )
    .await;
    assert_eq!(
        (&waited["state"], &waited["finish"]),
        (&json!("TURN_STATE_FINISHED"), &json!("FINISH_REASON_STOP"))
    );

    let msgs = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await;
    assert!(msgs["messages"].as_array().unwrap().iter().any(|m| {
        m["parts"].as_array().is_some_and(|p| {
            p.iter()
                .any(|x| x["text"]["text"] == json!("hello from the agent"))
        })
    }));

    let ev = ok_get(&app, &format!("/v2/sessions/{session}/events")).await;
    assert!(ev["events"].as_array().is_some_and(|e| !e.is_empty()));
    let next_seq = ev["nextSeq"]
        .as_str()
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| ev["nextSeq"].as_u64())
        .unwrap_or(0);
    assert!(next_seq > 0);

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
    assert!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .starts_with("text/event-stream")
    );

    // SessionInfo.busy reflects any engine turn lease and cancel stops it.
    let id: hya_native_v3_wire::domain::SessionId = session.parse().unwrap();
    let uri = format!("/v2/sessions/{session}");
    assert_ne!(ok_get(&app, &uri).await["busy"], json!(true));
    let lease = engine.try_begin_turn(id).unwrap();
    assert_eq!(ok_get(&app, &uri).await["busy"], json!(true));
    assert_eq!(
        ok_post(
            &app,
            &format!("/v2/sessions/{session}/turns/t/cancel"),
            Value::Null
        )
        .await["state"],
        json!("TURN_STATE_CANCELLED")
    );
    drop(lease);
    assert_ne!(ok_get(&app, &uri).await["busy"], json!(true));
}

async fn grpc_bundle_api_enforces_directory_header_host_and_relay_guards() {
    use hya_api::v2::{
        InvokeGlobalBundleApiRequest, InvokeSessionBundleApiRequest,
        bundle_api_client::BundleApiClient,
    };

    let state = hello_state().await.build();
    let mut grpc = BundleApiClient::new(hya_backend::server::V2Grpc::new(state));

    let global_req = || InvokeGlobalBundleApiRequest {
        body_json: None,
        bundle: "hya/workspace-files".into(),
        method: "GET".into(),
        path: "/fs/list".into(),
        query: std::collections::HashMap::new(),
        body: None,
    };
    let session_req = || InvokeSessionBundleApiRequest {
        body_json: None,
        session: hya_native_v3_wire::domain::SessionId::new().to_string(),
        bundle: "hya/workspace-files".into(),
        method: "GET".into(),
        path: "/fs/list".into(),
        query: std::collections::HashMap::new(),
        body: None,
    };

    // x-hya-directory metadata is refused identically to HTTP directory_header_guard.
    let mut g_dir = tonic::Request::new(global_req());
    g_dir
        .metadata_mut()
        .insert("x-hya-directory", "/tmp".parse().unwrap());
    let err = grpc.invoke_global_bundle_api(g_dir).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("x-hya-directory"));

    let mut s_dir = tonic::Request::new(session_req());
    s_dir
        .metadata_mut()
        .insert("x-hya-directory", "/tmp".parse().unwrap());
    let err = grpc.invoke_session_bundle_api(s_dir).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("x-hya-directory"));

    // Disallowed Host metadata is refused with PermissionDenied.
    let mut g_host = tonic::Request::new(global_req());
    g_host
        .metadata_mut()
        .insert("host", "evil.example:8080".parse().unwrap());
    let err = grpc.invoke_global_bundle_api(g_host).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    let mut s_host = tonic::Request::new(session_req());
    s_host
        .metadata_mut()
        .insert("host", "evil.example:8080".parse().unwrap());
    let err = grpc.invoke_session_bundle_api(s_host).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    // Relay-origin browser requests (Origin / Sec-Fetch-*) are refused with PermissionDenied.
    let mut g_relay = tonic::Request::new(global_req());
    g_relay
        .extensions_mut()
        .insert(hya_backend::server::Origin::Relay);
    g_relay
        .metadata_mut()
        .insert("host", "127.0.0.1:8080".parse().unwrap());
    g_relay
        .metadata_mut()
        .insert("origin", "https://evil.example".parse().unwrap());
    let err = grpc.invoke_global_bundle_api(g_relay).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    let mut s_relay = tonic::Request::new(session_req());
    s_relay
        .extensions_mut()
        .insert(hya_backend::server::Origin::Relay);
    s_relay
        .metadata_mut()
        .insert("host", "127.0.0.1:8080".parse().unwrap());
    s_relay
        .metadata_mut()
        .insert("sec-fetch-site", "cross-site".parse().unwrap());
    let err = grpc.invoke_session_bundle_api(s_relay).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
}

#[derive(Default)]
struct RecordingWorkflowApiHandler {
    seen: Mutex<Vec<Option<std::path::PathBuf>>>,
}

impl hya_backend::engine::BundleApiProvider for RecordingWorkflowApiHandler {
    fn request<'a>(
        &'a self,
        request: hya_backend::engine::BundleApiRequest,
    ) -> BoxFuture<'a, Result<hya_backend::engine::BundleApiReply, String>> {
        Box::pin(async move {
            let scope = request
                .query
                .get("directory")
                .filter(|dir| !dir.is_empty())
                .map(std::path::PathBuf::from);
            self.seen.lock().unwrap().push(scope);
            Ok(hya_backend::engine::BundleApiReply {
                status: 200,
                body: json!({ "workflows": [] }),
            })
        })
    }
}

async fn catalog_mcp_vcs_workflows_pty_and_runtime_schemas() {
    let wf_api = Arc::new(RecordingWorkflowApiHandler::default());
    let mcp_control =
        crate::server::mcp_fixture::TestMcpControl::new(std::collections::BTreeMap::from([
            (
                "disabled".into(),
                hya_backend::plugin::mcp::McpServerConfig {
                    enabled: Some(false),
                    ..Default::default()
                },
            ),
            (
                "failed".into(),
                hya_backend::plugin::mcp::McpServerConfig::default(),
            ),
        ]))
        .await;
    let state = hello_state().await.with_mcp_control(mcp_control).build();
    let wf_bundle = support::fixture_catalogs::catalog("hya/workflow");
    let wf_catalog =
        hya_backend::bundle::BundleCatalog::from_verified_catalogs(&[wf_bundle]).unwrap();
    let agent_catalog =
        Arc::new(hya_backend::engine::AgentCatalog::new(Arc::new(wf_catalog)).unwrap());
    let source = hya_backend::engine::RuntimeSource::new(
        hya_backend::engine::RuntimeSourceId::bundle("hya/workflow"),
        [0; 32],
        Arc::new(()),
        Vec::new(),
    )
    .with_apis(
        vec![hya_backend::engine::SourceApi {
            id: "list_workflows".to_owned(),
            method: hya_backend::engine::ApiMethod::Get,
            scope: hya_backend::engine::ApiScope::Global,
            path: hya_backend::engine::ApiPathTemplate::parse("/workflows").unwrap(),
            description: "List discovered workflow sources for a directory.".to_owned(),
            request_schema: None,
            response_schema: None,
        }],
        wf_api.clone(),
    );
    state
        .engine
        .runtime_registry()
        .refresh(|candidate| {
            candidate.replace_catalog(agent_catalog);
            candidate.upsert_sources(vec![source])
        })
        .unwrap();
    let app = router(state);

    // MCP reports disabled & failed preparations.
    let mcp = ok_get(&app, "/v2/mcp").await;
    assert_eq!(
        (&mcp["servers"][0]["name"], &mcp["servers"][0]["state"]),
        (&json!("disabled"), &json!("MCP_SERVER_STATE_DISCONNECTED"))
    );
    assert_eq!(
        (&mcp["servers"][1]["name"], &mcp["servers"][1]["state"]),
        (&json!("failed"), &json!("MCP_SERVER_STATE_FAILED"))
    );
    assert!(
        mcp["servers"][1]["error"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );

    // Runtime schemas generation-tagged table.
    let schemas = ok_get(&app, "/v2/runtime/schemas").await;
    assert_eq!(schemas["schemas"], json!([]));
    assert!(schemas["generation"].is_u64());

    // Projects ensure + VCS on non-git directory.
    let root = support::tempdir("v1-proj");
    let scope = root.to_string_lossy().into_owned();
    assert!(
        ok_get(&app, "/v2/projects").await["projects"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    let _ = ok_post(&app, "/v2/projects/ensure", json!({"path": scope})).await;
    assert_eq!(
        ok_get(&app, "/v2/projects").await["projects"][0]["roots"],
        json!([root.canonicalize().unwrap()])
    );
    let vcs = ok_get(&app, &format!("/v2/vcs?directory={}", enc(&scope))).await;
    assert!(vcs["branch"].is_null() || vcs["branch"] == json!(""));
    assert!(vcs["files"].as_array().is_none_or(Vec::is_empty));

    // Workflows scope forwarding + refusal of removed x-hya-directory header.
    let _ = ok_get(&app, "/v2/bundles/hya%2Fworkflow/api/workflows").await;
    let field_dir = std::env::temp_dir().join("hya-v2-list-workflows-field");
    let wf_uri = format!(
        "/v2/bundles/hya%2Fworkflow/api/workflows?directory={}",
        enc(&field_dir.to_string_lossy())
    );
    let _ = ok_get(&app, &wf_uri).await;
    assert_eq!(
        send_raw(
            &app,
            Method::GET,
            &wf_uri,
            &[("x-hya-directory", "/anywhere")],
            Value::Null
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        wf_api.seen.lock().unwrap().as_slice(),
        &[None, Some(field_dir)]
    );

    // PTY lifecycle: shells, create, get, connect-token, delete, 404.
    assert!(
        ok_get(&app, "/v2/pty/shells").await["shells"]
            .as_array()
            .is_none_or(|r| r.iter().all(|x| x.is_string()))
    );
    let id =
        id_str(&ok_post(&app, "/v2/pty", json!({"shell": "/bin/sh", "cwd": scope})).await["id"]);
    assert_eq!(
        ok_get(&app, &format!("/v2/pty/{id}")).await["id"],
        json!(id)
    );
    let tok = ok_post(&app, &format!("/v2/pty/{id}/connect-token"), Value::Null).await;
    assert!(tok["token"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(tok["url"].as_str().is_some_and(|u| u.contains("/connect")));
    let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
    assert_err(
        get_json(&app, &format!("/v2/pty/{id}")).await,
        StatusCode::NOT_FOUND,
        "not_found",
    );
    let _ = std::fs::remove_dir_all(&root);
}

type PtySocket = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

/// Serves a fresh state over TCP and starts a `/bin/sh` PTY in a scratch dir.
async fn served_sh_pty() -> (axum::Router, std::net::SocketAddr, String) {
    let state = hello_state().await.build();
    let app = router(state.clone());
    let (addr, _task) = serve_server(&build(state), std::future::pending()).await;
    let cwd = support::tempdir("v2-pty").to_string_lossy().into_owned();
    let id = id_str(&ok_post(&app, "/v2/pty", json!({"shell": "/bin/sh", "cwd": cwd})).await["id"]);
    (app, addr, id)
}

/// Attaches a WebSocket to PTY `id`; `query` is appended to the ticket URL.
async fn pty_connect(
    app: &axum::Router,
    addr: std::net::SocketAddr,
    id: &str,
    query: &str,
) -> PtySocket {
    let url =
        id_str(&ok_post(app, &format!("/v2/pty/{id}/connect-token"), Value::Null).await["url"]);
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio_tungstenite::client_async(format!("ws://{addr}{url}{query}"), tcp)
        .await
        .unwrap()
        .0
}

async fn pty_input(ws: &mut PtySocket, text: &str) {
    let frame = json!({"input": b64_encode(text.as_bytes())}).to_string();
    ws.send(WsMessage::Text(frame.into())).await.unwrap();
}

/// Output bytes up to and including `marker`; `None` when the socket ends or
/// 10 s pass first.
async fn pty_output_until(ws: &mut PtySocket, marker: &str) -> Option<Vec<u8>> {
    let marker = marker.as_bytes();
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut out = Vec::new();
        while let Some(Ok(WsMessage::Text(t))) = ws.next().await {
            let Some(b) = serde_json::from_str::<Value>(&t).unwrap()["output"]
                .as_str()
                .map(b64_decode)
            else {
                continue;
            };
            let tail = out.len().saturating_sub(marker.len());
            out.extend(b);
            if out[tail..].windows(marker.len()).any(|w| w == marker) {
                return Some(out);
            }
        }
        None
    })
    .await
    .ok()
    .flatten()
}

async fn pty_scrollback_trim_survives_multibyte_output() {
    let (app, addr, id) = served_sh_pty().await;
    let mut ws = pty_connect(&app, addr, &id, "").await;
    // 3.3 MB of 3-byte chars: the first 2 MiB trim lands inside a char.
    pty_input(
        &mut ws,
        "yes 中 | head -n 1100000 | tr -d '\\n'; echo; echo DONE\n",
    )
    .await;
    assert!(
        pty_output_until(&mut ws, "DONE").await.is_some(),
        "the PTY output reader died while trimming scrollback"
    );
    let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
}

async fn pty_attach_rounds_a_mid_char_cursor_up() {
    let (app, addr, id) = served_sh_pty().await;
    let mut ws = pty_connect(&app, addr, &id, "").await;
    pty_input(&mut ws, "printf 'h\\303\\251llo\\n'\n").await;
    assert!(pty_output_until(&mut ws, "llo\n").await.is_some());
    // Byte 2 is inside `é` (bytes 1..3); the replay starts at the next char.
    let mut ws = pty_connect(&app, addr, &id, "&cursor=2").await;
    let first = tokio::time::timeout(Duration::from_secs(10), ws.next()).await;
    let Ok(Some(Ok(WsMessage::Text(t)))) = first else {
        panic!("no replay frame for a mid-char cursor: {first:?}");
    };
    let replay = serde_json::from_str::<Value>(&t).unwrap()["output"]
        .as_str()
        .map(b64_decode);
    assert_eq!(replay.as_deref(), Some(&b"llo\n"[..]));
    let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
}

async fn pty_normal_exit_notifies_clients_and_allows_delete() {
    use hya_api::v2::{PtyServerFrame, pty_server_frame::Frame};

    let (app, addr, id) = served_sh_pty().await;
    let mut ws = pty_connect(&app, addr, &id, "").await;
    pty_input(&mut ws, "exit\n").await;
    let exit = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(WsMessage::Text(frame))) = ws.next().await {
            if let Some(Frame::Exit(code)) = serde_json::from_str::<PtyServerFrame>(&frame)
                .unwrap()
                .frame
            {
                return Some(code);
            }
        }
        None
    })
    .await
    .unwrap();
    assert_eq!(exit, Some(0));
    let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
}

async fn pty_process_group_stops(shutdown: Option<ShutdownReason>) {
    let state = hello_state().await.build();
    let app = router(state.clone());
    let streams = state.streams();
    let (stop, stopping) = tokio::sync::oneshot::channel();
    let (addr, server_task) = serve_server(&build(state), async move {
        if let Ok(reason) = stopping.await {
            streams.close(reason);
        }
    })
    .await;
    let cwd = support::tempdir("v2-pty-process-group");
    let id = id_str(&ok_post(&app, "/v2/pty", json!({"shell": "/bin/sh", "cwd": cwd})).await["id"]);
    let mut ws = pty_connect(&app, addr, &id, "").await;
    pty_input(&mut ws, "sleep 60 & echo BG=$! END; wait\n").await;
    let out = pty_output_until(&mut ws, " END").await.unwrap();
    let out = String::from_utf8(out).unwrap();
    let pid: libc::pid_t = out
        .split_once("BG=")
        .and_then(|(_, r)| r.split_once(" END"))
        .unwrap()
        .0
        .parse()
        .unwrap();
    drop(ws);
    if let Some(reason) = shutdown {
        stop.send(reason).unwrap();
    } else {
        let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
        drop(stop);
    }
    let gone = tokio::time::timeout(Duration::from_secs(5), async {
        // SAFETY: signal 0 only checks process liveness.
        while unsafe { libc::kill(pid, 0) } == 0
            && !std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .is_ok_and(|s| s.contains(") Z "))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok();
    if !gone {
        // SAFETY: the background `sleep` this test started.
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    if shutdown.is_some() {
        let _ = ok_del(&app, &format!("/v2/pty/{id}")).await;
    }
    assert!(
        gone,
        "the shell's job {pid} survived (shutdown={shutdown:?})"
    );
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn v2_api_core_pty_suite_shutdown_kills_the_shell_process_group() {
    pty_process_group_stops(Some(ShutdownReason::Signal)).await;
}

async fn pagination_preserves_contents_and_cursors() {
    let app = router(hello_state().await.build());
    let mut session = String::new();
    for _ in 0..5 {
        session = create_session(&app, &std::env::temp_dir()).await;
    }
    for _ in 0..3 {
        run_prompt(&app, &session, "hello").await;
    }

    for (path, field) in [
        ("/v2/sessions".to_owned(), "sessions"),
        (format!("/v2/sessions/{session}/messages"), "messages"),
    ] {
        let rows = ok_get(&app, &path).await[field]
            .as_array()
            .cloned()
            .unwrap();
        for offset in [0, 2, 4, rows.len()] {
            let cursor = hya_api::cursor::encode_offset(offset as u64);
            let page = ok_get(&app, &format!("{path}?page.limit=2&page.cursor={cursor}")).await;
            let expected: Vec<_> = rows.iter().skip(offset).take(2).cloned().collect();
            assert_eq!(
                page[field],
                if expected.is_empty() {
                    Value::Null
                } else {
                    json!(expected)
                }
            );
            let next = offset + expected.len();
            let more = next < rows.len();
            assert_eq!(page["page"]["hasMore"].as_bool().unwrap_or(false), more);
            assert_eq!(
                page["page"]["nextCursor"].as_str().unwrap_or(""),
                if more {
                    hya_api::cursor::encode_offset(next as u64)
                } else {
                    String::new()
                }
            );
        }
    }

    let path = format!("/v2/sessions/{session}/events");
    let all = ok_get(&app, &format!("{path}?includeRaw=true")).await;
    let raw = all["rawEnvelopes"].as_array().unwrap();
    let seq_of = |line: &Value| {
        serde_json::from_str::<Value>(line.as_str().unwrap()).unwrap()["seq"]
            .as_u64()
            .unwrap()
    };
    for offset in [0, raw.len() / 2, raw.len().saturating_sub(1), raw.len()] {
        let since = if offset == 0 {
            0
        } else {
            seq_of(&raw[offset - 1])
        };
        let page = ok_get(
            &app,
            &format!("{path}?includeRaw=true&limit=1&sinceSeq={since}"),
        )
        .await;
        let expected: Vec<_> = raw.iter().skip(offset).take(1).cloned().collect();
        assert_eq!(
            page["rawEnvelopes"],
            if expected.is_empty() {
                Value::Null
            } else {
                json!(expected)
            }
        );
        let next = expected.first().map_or(since, seq_of);
        let expected_events: Vec<_> = all["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| {
                let s: u64 = e["seq"].as_str().unwrap().parse().unwrap();
                s > since && s <= next
            })
            .cloned()
            .collect();
        assert_eq!(
            page["events"],
            if expected_events.is_empty() {
                Value::Null
            } else {
                json!(expected_events)
            }
        );
        assert_eq!(
            page["nextSeq"].as_str().unwrap().parse::<u64>().unwrap(),
            next
        );
    }
}

async fn refresh_bundles_activates_only_the_named_session_tree() {
    use hya_backend::bundle::{BundleCatalog, BundleSource, SourceFile};
    use hya_backend::engine::AgentCatalog;

    let state = hello_state().await.build();
    let engine = Arc::clone(&state.engine);
    let runtime = engine.runtime_registry();
    let base = runtime.base_catalog();
    let publish = |version: u8| {
        let bundle = hya_backend::bundle::prepare::prepare_package(BundleSource::new(
            "command-bundle",
            vec![
                SourceFile::new("bundle.yaml", format!("kind: Bundle\nschema_version: 2\nidentity: {{ id: acme/commands, version: {version}.0.0, publisher: acme }}\nassets: [{{ id: commands, path: commands.yaml }}, {{ id: greet, path: greet.md }}]")),
                SourceFile::new("commands.yaml", "schema_version: 1\ncommands: [{ name: greet, description: Say hello, template: greet }]"),
                SourceFile::new("greet.md", format!("Greeting {version} $ARGUMENTS")),
            ],
        )).unwrap();
        let templates = hya_backend::server::commands_from_bundles(bundle.bundles()).unwrap();
        runtime
            .refresh(|candidate| {
                let commands = BundleCatalog::from_verified_catalogs(&[&bundle]).unwrap();
                let catalog =
                    BundleCatalog::from_entries(base.bundles().entries().chain(commands.entries()))
                        .unwrap();
                candidate.replace_catalog(Arc::new(AgentCatalog::new(Arc::new(catalog)).unwrap()));
                candidate.upsert_sources(vec![
                    hya_backend::engine::RuntimeSource::new(
                        hya_backend::engine::RuntimeSourceId::bundle("acme/commands"),
                        [version; 32],
                        Arc::new(()),
                        Vec::new(),
                    )
                    .with_commands(templates),
                ])?;
                Ok(())
            })
            .unwrap();
    };
    publish(1);
    let app = router(state);
    let dir = support::tempdir("session-bundle-pin");
    let target = create_session(&app, &dir).await;
    let other = create_session(&app, &dir).await;
    publish(2);

    let template = |commands: Value| {
        commands["commands"]
            .as_array()
            .unwrap()
            .iter()
            .find(|command| command["name"] == "greet")
            .unwrap()["template"]
            .clone()
    };
    let target_url = format!("/v2/sessions/{target}");
    let target_commands = format!("/v2/commands?session={target}");
    let other_commands = format!("/v2/commands?session={other}");
    assert_eq!(
        template(ok_get(&app, "/v2/commands").await),
        "Greeting 2 $ARGUMENTS"
    );
    assert_eq!(
        template(ok_get(&app, &target_commands).await),
        "Greeting 1 $ARGUMENTS"
    );
    assert_eq!(ok_get(&app, &target_url).await["bundlesOutdated"], true);
    let listed = ok_get(&app, "/v2/sessions").await;
    assert!(
        listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| { row["id"] == target && row["bundlesOutdated"] == true })
    );

    // A refresh without a session publishes the catalog without re-pinning.
    ok_post(&app, "/v2/bundles:refresh", json!({})).await;
    assert_eq!(ok_get(&app, &target_url).await["bundlesOutdated"], true);
    let refreshed = ok_post(&app, "/v2/bundles:refresh", json!({ "session": target })).await;
    assert!(
        refreshed["bundles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|bundle| bundle["id"] == "acme/commands" && bundle["version"] == "2.0.0")
    );
    assert_eq!(refreshed["sessionIdleSecs"], "3600");
    assert_ne!(ok_get(&app, &target_url).await["bundlesOutdated"], true);
    assert_eq!(
        template(ok_get(&app, &target_commands).await),
        "Greeting 2 $ARGUMENTS"
    );
    assert_eq!(
        template(ok_get(&app, &other_commands).await),
        "Greeting 1 $ARGUMENTS"
    );
    assert_eq!(
        ok_get(&app, &format!("/v2/sessions/{other}")).await["bundlesOutdated"],
        true
    );
    let other_id = other.parse().unwrap();
    let lease = engine.try_begin_session_turn(other_id).await.unwrap();
    ok_post(&app, "/v2/bundles:refresh", json!({ "session": other })).await;
    assert_eq!(
        template(ok_get(&app, &other_commands).await),
        "Greeting 1 $ARGUMENTS"
    );
    drop(lease);
    assert_eq!(
        template(ok_get(&app, &other_commands).await),
        "Greeting 1 $ARGUMENTS"
    );

    let turn = crate::server::harness::start_turn(
        &app,
        &other,
        json!({"command": {"command": "greet", "arguments": "Sam"}}),
    )
    .await;
    let completed = crate::server::harness::wait_turn(&app, &other, &turn).await;
    assert_eq!(completed["state"], "TURN_STATE_FINISHED");
    let messages = ok_get(&app, &format!("/v2/sessions/{other}/messages")).await;
    assert!(
        messages.to_string().contains("Greeting 2 Sam"),
        "{messages}"
    );
}

async fn tui_hydrate_and_tail_before_message_pagination() {
    let provider = FakeProvider::scripted_turns(vec![
        vec![
            FakeStep::Text("reply one".into()),
            FakeStep::Finish(FinishReason::Stop),
        ],
        vec![
            FakeStep::Text("reply two".into()),
            FakeStep::Finish(FinishReason::Stop),
        ],
        vec![
            FakeStep::Text("reply three".into()),
            FakeStep::Finish(FinishReason::Stop),
        ],
    ]);
    let app = router(state_with_provider(provider).await.build());
    let dir = std::env::temp_dir().join(format!(
        "hya-hydrate-{}",
        hya_native_v3_wire::domain::SessionId::new()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let dir_str = dir.to_string_lossy().into_owned();

    // 1. Cold fresh-directory hydration ensures project + creates initial ephemeral session in ONE RPC.
    let first = ok_post(
        &app,
        "/v2/tui-hydrate",
        json!({
            "directory": dir_str,
            "ensureProject": true,
            "createEphemeralIfNone": true,
            "tailMessages": 2,
        }),
    )
    .await;
    assert_eq!(first["trusted"], json!(true));
    assert_eq!(first["projectCreated"], json!(true));
    assert_eq!(first["initialSessionCreated"], json!(true));
    let project_id = id_str(&first["activeProject"]["id"]);
    let session_id = id_str(&first["initialSession"]["id"]);
    assert!(!project_id.is_empty());
    assert!(!session_id.is_empty());
    assert!(
        first["bootstrap"]["models"]
            .as_array()
            .is_some_and(|m| !m.is_empty())
    );
    assert!(
        first["permissionModes"]
            .as_array()
            .is_some_and(|m| !m.is_empty())
    );
    assert!(
        first["projects"]
            .as_array()
            .is_some_and(|p| p.iter().any(|row| row["id"] == project_id))
    );
    assert!(
        first["sessions"]
            .as_array()
            .is_some_and(|s| s.iter().any(|row| row["id"] == session_id))
    );

    // 2. Run 3 turns (6 messages total) so we can verify tailMessages + reverse `before` pagination.
    run_prompt(&app, &session_id, "first prompt").await;
    run_prompt(&app, &session_id, "second prompt").await;
    run_prompt(&app, &session_id, "third prompt").await;

    // 3. Re-hydrate: resumes the now-durable session with only the last 2 messages + older cursor.
    let second = ok_post(
        &app,
        "/v2/tui-hydrate",
        json!({
            "directory": dir_str,
            "ensureProject": true,
            "createEphemeralIfNone": true,
            "tailMessages": 2,
        }),
    )
    .await;
    assert!(!second["projectCreated"].as_bool().unwrap_or(false));
    assert_eq!(second["initialSessionResumed"], json!(true));
    assert_eq!(second["initialSession"]["id"], json!(session_id));
    assert_eq!(second["hasOlderMessages"], json!(true));
    let tail = second["initialMessages"].as_array().unwrap();
    assert_eq!(tail.len(), 2);
    assert!(tail[0].to_string().contains("third prompt"), "{tail:?}");
    assert!(tail[1].to_string().contains("reply three"), "{tail:?}");

    // 4. Walk backwards with `ListMessages?before=<cursor>&page.limit=2`.
    let cursor1 = second["olderMessagesCursor"].as_str().unwrap();
    assert!(!cursor1.is_empty());
    let older1 = ok_get(
        &app,
        &format!(
            "/v2/sessions/{session_id}/messages?before={}&page.limit=2",
            enc(cursor1)
        ),
    )
    .await;
    assert_eq!(older1["page"]["hasMore"], json!(true));
    let older1_msgs = older1["messages"].as_array().unwrap();
    assert_eq!(older1_msgs.len(), 2);
    assert!(
        older1_msgs[0].to_string().contains("second prompt"),
        "{older1_msgs:?}"
    );
    assert!(
        older1_msgs[1].to_string().contains("reply two"),
        "{older1_msgs:?}"
    );

    let cursor2 = older1["page"]["nextCursor"].as_str().unwrap();
    let older2 = ok_get(
        &app,
        &format!(
            "/v2/sessions/{session_id}/messages?before={}&page.limit=2",
            enc(cursor2)
        ),
    )
    .await;
    assert!(!older2["page"]["hasMore"].as_bool().unwrap_or(false));
    let older2_msgs = older2["messages"].as_array().unwrap();
    assert_eq!(older2_msgs.len(), 2);
    assert!(
        older2_msgs[0].to_string().contains("first prompt"),
        "{older2_msgs:?}"
    );
    assert!(
        older2_msgs[1].to_string().contains("reply one"),
        "{older2_msgs:?}"
    );

    // 5. Direct `?tail=2` returns the same trailing slice.
    let direct_tail = ok_get(&app, &format!("/v2/sessions/{session_id}/messages?tail=2")).await;
    assert_eq!(direct_tail["page"]["hasMore"], json!(true));
    assert_eq!(direct_tail["messages"].as_array().unwrap().len(), 2);
    assert!(
        direct_tail["messages"][0]
            .to_string()
            .contains("third prompt")
    );

    // 6. Remote mode skips local project ensure and session auto-creation.
    let remote = ok_post(
        &app,
        "/v2/tui-hydrate",
        json!({
            "directory": dir_str,
            "remote": true,
            "ensureProject": true,
            "createEphemeralIfNone": true,
        }),
    )
    .await;
    assert_eq!(remote["trusted"], json!(true));
    assert!(remote.get("activeProject").is_none());
    assert!(remote.get("initialSession").is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

/// `/v2/settings` reads and edits the user's `config.toml` and
/// `permissions.toml` in place, keeps comments, masks secrets, rejects an
/// invalid result without writing it, and flags a `config.toml` change as
/// needing a restart.
#[tokio::test]
async fn settings_read_and_edit_user_files() {
    crate::common::run_isolated_subproc(
        "server::v2_api_core::settings_read_and_edit_user_files",
        "server::v2_api_core::settings_read_and_edit_user_files",
        || async {
            let dir = tempfile::tempdir().unwrap();
            let (cfg, perms) = (dir.path().join("config.toml"), dir.path().join("permissions.toml"));
            std::fs::write(
                &cfg,
                "schema_version = 3\n# keep me\nreasoning = \"low\"\n\n[tools.code.judge]\napi_key = \"sk-live\"\n",
            )
            .unwrap();
            // SAFETY: this body runs alone in its own test process.
            unsafe {
                std::env::set_var("HYA_CONFIG", &cfg);
                std::env::set_var("HYA_PERMISSIONS_CONFIG", &perms);
                std::env::remove_var("HYA_PROFILE");
            }
            let app = router(hello_state().await.build());

            let s = ok_get(&app, "/v2/settings").await;
            assert_eq!(s["config"]["path"], json!(cfg.to_string_lossy()));
            assert!(s["overrides"].as_array().unwrap().iter().any(|o|
                o["path"] == json!(["permissions_file"])
                    && o["source"] == "env:HYA_PERMISSIONS_CONFIG"
                    && o["value"] == json!(perms)
            ), "{s}");
            assert_eq!(s["config"]["values"]["reasoning"], json!("low"));
            assert_eq!(
                s["config"]["values"]["tools"]["code"]["judge"]["apiKey"],
                json!(null),
                "protojson keeps TOML keys as written: {s}"
            );
            assert_eq!(
                s["config"]["values"]["tools"]["code"]["judge"]["api_key"],
                json!("<redacted>")
            );
            // Protojson leaves out false fields.
            assert!(s["permissions"].get("exists").is_none(), "{s}");
            assert_eq!(s["profile"], json!("default"));
            assert!(s.get("restartRequired").is_none_or(|v| v == &json!(false)), "{s}");

            let original = std::fs::read_to_string(&cfg).unwrap();
            for invalid in [
                json!({"path":["projection_cache_budget_bytes"],"value":9_007_199_254_740_992.0}),
                json!({"path":["agents","general","reasoning"],"value":"bogus"}),
                json!({"path":["agents","general","model"],"value":"@missing"}),
                json!({"path":["profile"],"value":"missing"}),
                json!({"path":["mcp","bad name"],"value":{"url":"https://example.invalid/mcp"}}),
                json!({"path":["permission_preset"],"value":"missing"}),
            ] {
                assert_err(
                    patch_json(&app, "/v2/settings", json!({
                        "file": "SETTINGS_FILE_CONFIG",
                        "edits": [{"path":["reasoning"],"value":"high"}, invalid],
                    })).await,
                    StatusCode::BAD_REQUEST,
                    "invalid_argument",
                );
                assert_eq!(std::fs::read_to_string(&cfg).unwrap(), original);
            }
            let s = ok_get(&app, "/v2/settings").await;
            assert!(s.get("restartRequired").is_none(), "{s}");
            let s = ok_patch(
                &app,
                "/v2/settings",
                json!({"file": "SETTINGS_FILE_CONFIG", "edits": [
                    {"path": ["reasoning"], "value": "high"},
                    {"path": ["context", "compact_max_context"], "value": 200000},
                ]}),
            )
            .await;
            assert_eq!(s["config"]["values"]["context"]["compact_max_context"], json!(200000.0));
            assert_eq!(s["restartRequired"], json!(true));
            let raw = std::fs::read_to_string(&cfg).unwrap();
            assert!(raw.contains("# keep me\nreasoning = \"high\""), "{raw}");
            assert!(raw.contains("api_key = \"sk-live\""), "{raw}");

            // An invalid result is refused and leaves the file untouched.
            let (status, body) = patch_json(
                &app,
                "/v2/settings",
                json!({"file": "SETTINGS_FILE_CONFIG", "edits": [
                    {"path": ["context", "token_accounting"], "value": "guess"},
                ]}),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(std::fs::read_to_string(&cfg).unwrap(), raw);

            let s = ok_patch(
                &app,
                "/v2/settings",
                json!({"file": "SETTINGS_FILE_PERMISSIONS", "edits": [
                    {"path": ["deny"], "value": ["Read(.env)"]},
                ]}),
            )
            .await;
            assert_eq!(s["permissions"]["values"]["deny"], json!(["Read(.env)"]));
            assert!(std::fs::read_to_string(&perms).unwrap().contains("deny = [\"Read(.env)\"]"));

            let s = ok_patch(
                &app,
                "/v2/settings",
                json!({"file": "SETTINGS_FILE_CONFIG", "edits": [{"path": ["reasoning"]}]}),
            )
            .await;
            assert!(s["config"]["values"].get("reasoning").is_none(), "{s}");

            std::fs::write(&cfg, "schema_version = 3\nprojection_cache_budget_bytes = 9007199254740993\n").unwrap();
            let s = ok_get(&app, "/v2/settings").await;
            assert_eq!(s["config"]["values"], json!({}));
            assert!(s["config"]["error"].as_str().unwrap().contains("out of range"), "{s}");

            std::fs::write(&cfg, "").unwrap();
            let s = ok_get(&app, "/v2/settings").await;
            assert!(s["config"]["error"].as_str().unwrap().contains("schema_version"));
            assert!(s["permissions"].get("error").is_none(), "{s}");
            std::fs::remove_file(&cfg).unwrap();
            let s = ok_get(&app, "/v2/settings").await;
            assert!(s["config"].get("error").is_none(), "{s}");
            assert_eq!(s["config"]["values"], json!({}));
        },
    )
    .await;
}

#[tokio::test]
async fn settings_follow_running_server_until_restart() -> crate::common::TestResult {
    use crate::common::{ForegroundServer, Scratch};
    let scratch = Scratch::new("hya-settings")?;
    let cfg = scratch.0.join("config.toml");
    let perms = scratch.0.join("permissions.toml");
    std::fs::write(
        &cfg,
        "schema_version = 3\npermission_preset = 'review'\n[context] # header\ncompact_max_context = 1_000 # cap\n",
    )?;
    let rules = "schema_version = 1\n[presets.review]\ndefault_mode = 'plan'\n[presets.other]\ndefault_mode = 'default'\n";
    std::fs::write(&perms, rules)?;
    std::fs::create_dir(scratch.0.join("profiles"))?;
    std::fs::write(scratch.0.join("profiles/work.toml"), "reasoning = 'high'\n")?;
    let mut cmd = scratch.hya();
    cmd.env("HYA_CONFIG", &cfg).args([
        "--bare",
        "--model",
        "hya/offline",
        "server",
        "run",
        "--ephemeral",
        "--bind",
        "127.0.0.1:0",
    ]);
    let server = ForegroundServer::start(cmd, "hya server listening on ", None)?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let url = format!("{}/v2/settings", server.url);
    let patch = |file: &str, edits: Value| {
        client
            .patch(&url)
            .json(&json!({"file": format!("SETTINGS_FILE_{file}"), "edits": edits}))
            .send()
    };
    let state: Value = patch(
        "CONFIG",
        json!([{"path":["context"],"value":{"compact_max_context":1000}}]),
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert!(state.get("restartRequired").is_none(), "{state}");
    let overrides = state["overrides"].as_array().ok_or("missing overrides")?;
    for (key, source, value) in [
        (json!(["default_model"]), "cli:--model", "hya/offline"),
        (
            json!(["bundles", "builtin", "profile"]),
            "cli:--bare",
            "bare",
        ),
    ] {
        assert!(
            overrides
                .iter()
                .any(|o| o["path"] == key && o["source"] == source && o["value"] == value),
            "{state}"
        );
    }
    let live: Value = patch(
        "CONFIG",
        json!([{"path":["context","compact_max_context"],"value":42000}]),
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert!(live.get("restartRequired").is_none(), "{live}");
    client
        .post(format!("{}/v2/server:reload", server.url))
        .json(&json!({}))
        .send()
        .await?
        .error_for_status()?;
    let running: Value = client
        .get(format!("{}/v2/config", server.url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(running["values"]["context"]["compact_max_context"], 42000.0);
    patch(
        "CONFIG",
        json!([{"path":["permission_preset"],"value":"other"}]),
    )
    .await?
    .error_for_status()?;
    for preset in ["review", "other"] {
        let response = patch("PERMISSIONS", json!([{"path":["presets",preset]}])).await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(std::fs::read_to_string(&perms)?, rules);
    }
    let state: Value = patch(
        "CONFIG",
        json!([
            {"path":["profile"],"value":"work"},
            {"path":["permission_preset"]},
            {"path":["permissions_file"],"value":"next.toml"},
        ]),
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(state["profile"], "default");
    assert_eq!(state["config"]["values"]["profile"], "work");
    assert_eq!(state["permissions"]["path"], json!(perms));
    assert_eq!(state["restartRequired"], true);
    patch(
        "PERMISSIONS",
        json!([{"path":["projects",scratch.0,"trust"],"value":"limited"}]),
    )
    .await?
    .error_for_status()?;
    let trust: Value = client
        .get(format!("{}/v2/projects/trust", server.url))
        .query(&[("path", &scratch.0)])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(trust["trust"], "limited");
    let next = scratch.0.join("next.toml");
    assert!(!next.exists());
    std::fs::write(
        &next,
        "schema_version = 1\n[presets.future]\n[presets.other]\n",
    )?;
    std::fs::create_dir(scratch.0.join(".hya"))?;
    std::fs::write(scratch.0.join(".hya/config.toml"), "profile = 'project'\n")?;
    let project = scratch.0.join("profiles/project.toml");
    std::fs::write(&project, "permission_preset = 'other'\n")?;
    patch(
        "PERMISSIONS",
        json!([{"path":["projects",scratch.0,"trust"],"value":"all"}]),
    )
    .await?
    .error_for_status()?;
    let response = patch("PERMISSIONS", json!([{"path":["presets","other"]}])).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    std::fs::write(&project, "")?;
    // The active profile masks the base preset, but another Project may inherit it.
    std::fs::write(
        scratch.0.join("profiles/work.toml"),
        "permission_preset = 'other'\n",
    )?;
    // The role on the first root can be resolved only with its sibling.
    let sibling = scratch.0.join("sibling");
    std::fs::create_dir_all(sibling.join(".hya"))?;
    std::fs::write(
        scratch.0.join(".hya/config.toml"),
        "profile = 'project'\n[roles]\nmain = '@dep'\n",
    )?;
    std::fs::write(
        sibling.join(".hya/config.toml"),
        "[roles]\ndep = 'hya/offline'\n",
    )?;
    patch(
        "PERMISSIONS",
        json!([{"path":["projects",sibling,"trust"],"value":"all"}]),
    )
    .await?
    .error_for_status()?;
    #[cfg(unix)]
    let project_root = {
        let alias = scratch.0.join("sibling-link");
        std::os::unix::fs::symlink(&sibling, &alias)?;
        alias
    };
    #[cfg(not(unix))]
    let project_root = &sibling;
    client
        .post(format!("{}/v2/projects", server.url))
        .json(&json!({"name":"multi","roots":[scratch.0, project_root]}))
        .send()
        .await?
        .error_for_status()?;
    // A local profile on the first root outranks the sibling's shared one.
    std::fs::write(
        scratch.0.join("profiles/unused.toml"),
        "permission_preset = 'unused'\n",
    )?;
    std::fs::write(
        scratch.0.join(".hya/config.local.toml"),
        "profile = 'project'\n",
    )?;
    std::fs::write(
        sibling.join(".hya/config.toml"),
        "profile = 'unused'\n[roles]\ndep = 'hya/offline'\n",
    )?;
    patch(
        "PERMISSIONS",
        json!([{"path":["presets","unused"],"value":{"default_mode":"plan"}}]),
    )
    .await?
    .error_for_status()?;
    patch("PERMISSIONS", json!([{"path":["presets","unused"]}]))
        .await?
        .error_for_status()?;
    let before = std::fs::read_to_string(&cfg)?;
    let response = patch(
        "CONFIG",
        json!([{"path":["permission_preset"],"value":"future"}]),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(std::fs::read_to_string(&cfg)?, before);
    patch(
        "CONFIG",
        json!([{"path":["permission_preset"],"value":"other"}]),
    )
    .await?
    .error_for_status()?;
    std::fs::write(
        scratch.0.join("profiles/work.toml"),
        "permission_preset = 'review'\n",
    )?;
    let response = patch("PERMISSIONS", json!([{"path":["presets","other"]}])).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    std::fs::write(&perms, "invalid = [")?;
    std::fs::write(scratch.0.join("replacement.toml"), rules)?;
    patch(
        "CONFIG",
        json!([{"path":["permissions_file"],"value":"replacement.toml"}]),
    )
    .await?
    .error_for_status()?;
    assert!(std::fs::read_to_string(&cfg)?.contains("replacement.toml"));
    Ok(())
}

#[tokio::test]
async fn settings_respect_an_explicit_profiles_own_permissions_file() -> crate::common::TestResult {
    use crate::common::{ForegroundServer, Scratch};
    let scratch = Scratch::new("hya-profile-settings")?;
    let cfg = scratch.0.join("config.toml");
    std::fs::write(&cfg, "schema_version = 3\npermission_preset = 'base'\n")?;
    std::fs::write(
        scratch.0.join("permissions.toml"),
        "schema_version = 1\n[presets.base]\n",
    )?;
    let profiles = scratch.0.join("profiles");
    std::fs::create_dir(&profiles)?;
    std::fs::write(
        profiles.join("work.toml"),
        "permissions_file = 'policy.toml'\npermission_preset = 'work'\n",
    )?;
    let policy = profiles.join("policy.toml");
    std::fs::write(&policy, "schema_version = 1\n[presets.work]\n")?;
    let mut cmd = scratch.hya();
    cmd.env("HYA_CONFIG", &cfg).args([
        "--profile",
        "work",
        "--bare",
        "--model",
        "hya/offline",
        "server",
        "run",
        "--ephemeral",
        "--bind",
        "127.0.0.1:0",
    ]);
    let server = ForegroundServer::start(cmd, "hya server listening on ", None)?;
    let client = reqwest::Client::builder().no_proxy().build()?;
    for (file, path, value) in [
        (
            "CONFIG",
            json!(["context", "compact_max_context"]),
            json!(42000),
        ),
        ("PERMISSIONS", json!(["default_mode"]), json!("plan")),
    ] {
        client.patch(format!("{}/v2/settings", server.url))
            .json(&json!({"file": format!("SETTINGS_FILE_{file}"), "edits":[{"path":path, "value":value}]}))
            .send().await?.error_for_status()?;
    }
    assert!(std::fs::read_to_string(cfg)?.contains("42000"));
    assert!(std::fs::read_to_string(policy)?.contains("plan"));
    Ok(())
}

// Consolidated scenario suites.
#[tokio::test]
async fn v2_api_core_suite_1() {
    process_config_catalog_and_logs_answer().await;
    session_crud_defaults_and_error_model().await;
    turn_lifecycle_busy_cancel_and_replay().await;
    grpc_bundle_api_enforces_directory_header_host_and_relay_guards().await;
}

#[tokio::test]
async fn v2_api_core_suite_2() {
    catalog_mcp_vcs_workflows_pty_and_runtime_schemas().await;
    pagination_preserves_contents_and_cursors().await;
    refresh_bundles_activates_only_the_named_session_tree().await;
    tui_hydrate_and_tail_before_message_pagination().await;
}

#[tokio::test]
async fn v2_api_core_pty_suite() {
    pty_scrollback_trim_survives_multibyte_output().await;
    pty_attach_rounds_a_mid_char_cursor_up().await;
    pty_normal_exit_notifies_clients_and_allows_delete().await;
    pty_process_group_stops(None).await;
}
