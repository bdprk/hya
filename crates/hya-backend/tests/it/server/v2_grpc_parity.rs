//! Dual-transport conformance and single-port routing: HTTP and gRPC answer
//! identically over one `AppState`, every `List*` RPC matches across both
//! transports, single-port and extra listeners share state, and background
//! drivers start once.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::provider_test_support::{FakeProvider, FakeStep};
use axum::body::Bytes;
use axum::http::StatusCode;
use http_body_util::{BodyExt, Full};
use hya_api::v2 as pb;
use hya_backend::server::{AppState, V2Grpc, build, router};
use hya_native_v3_wire::domain::FinishReason;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::server::harness::{
    GatedProvider, assert_bad, assert_err, create_session_id, enc, engine_on, get_json,
    grpc_channel, grpc_code, grpc_json, id_str, ok_get, ok_patch, ok_post, post, put, serve_server,
    state_of, state_with_provider, wait_not_busy,
};
use crate::server::support;

fn parity_provider() -> FakeProvider {
    FakeProvider::scripted_turns(vec![vec![
        FakeStep::Text("grpc parity hello".into()),
        FakeStep::Finish(FinishReason::Stop),
    ]])
}

async fn parity_state() -> AppState {
    state_with_provider(parity_provider()).await.build()
}

fn normalize(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    let is_vol = matches!(
                        k.as_str(),
                        "timeCreated" | "timeUpdated" | "timeRecorded" | "id"
                    );
                    let val = if is_vol {
                        Value::String("<v>".into())
                    } else {
                        normalize(v)
                    };
                    (k.clone(), val)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
        other => other.clone(),
    }
}

async fn http_conn(addr: SocketAddr) -> hyper::client::conn::http1::SendRequest<Full<Bytes>> {
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (s, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(conn);
    s
}

fn http_req(
    addr: SocketAddr,
    m: &str,
    uri: &str,
    body: Option<Value>,
) -> hyper::Request<Full<Bytes>> {
    let bytes = Bytes::from(body.map(|b| b.to_string()).unwrap_or_default());
    hyper::Request::builder()
        .method(m)
        .uri(uri)
        .header("host", addr.to_string())
        .header("content-type", "application/json")
        .body(Full::new(bytes))
        .unwrap()
}

async fn tcp_ok(addr: SocketAddr, method: &str, uri: &str, body: Option<Value>) -> Value {
    let req = http_req(addr, method, uri, body);
    let resp = http_conn(addr).await.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    assert_eq!(status, 200, "{method} {uri}: {val}");
    val
}

async fn wait_tcp_notice_and_quiet(
    body: &mut hyper::body::Incoming,
    pred: impl Fn(&Value) -> bool,
    quiet: Duration,
) -> usize {
    let (mut text, mut matches, mut saw) = (String::new(), 0usize, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let wait = if saw {
            quiet
        } else {
            deadline.saturating_duration_since(tokio::time::Instant::now())
        };
        let Ok(Some(Ok(frame))) = tokio::time::timeout(wait, body.frame()).await else {
            break;
        };
        let Some(data) = frame.data_ref() else {
            continue;
        };
        text.push_str(&String::from_utf8_lossy(data));
        while let Some(end) = text.find("\n\n") {
            for line in text.drain(..end + 2).collect::<String>().lines() {
                if let Some(d) = line.strip_prefix("data:")
                    && let Ok(v) = serde_json::from_str::<Value>(d.trim())
                    && pred(&v)
                {
                    matches += 1;
                    saw = true;
                }
            }
        }
    }
    matches
}

async fn unknown_grpc_paths_answer_unimplemented() {
    let mut grpc = tonic::client::Grpc::new(grpc_channel(parity_state().await).await);
    for path in [
        "/hya.v2.Process/NoSuchRpc",
        "/hya.v2.NoSuchService/GetHealth",
    ] {
        grpc.ready().await.unwrap();
        let status = grpc
            .unary::<_, pb::GetHealthResponse, _>(
                tonic::Request::new(pb::GetHealthRequest {}),
                tonic::codegen::http::uri::PathAndQuery::from_static(path),
                tonic::codec::ProstCodec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented, "{path}");
    }
}

async fn http_and_grpc_answers_and_errors_match_across_representative_calls() {
    use pb::agent_models_client::AgentModelsClient;
    use pb::catalog_client::CatalogClient;
    use pb::events_client::EventsClient;
    use pb::process_client::ProcessClient;
    use pb::session_client::SessionClient;
    use pb::turn_client::TurnClient;

    let state = parity_state().await;
    let app = router(state.clone());
    let ch = grpc_channel(state).await;
    let mut process = ProcessClient::new(ch.clone());
    let mut catalog = CatalogClient::new(ch.clone());
    let mut session = SessionClient::new(ch.clone());
    let mut turn = TurnClient::new(ch.clone());
    let mut events = EventsClient::new(ch.clone());
    let mut agent_models = AgentModelsClient::new(ch);

    // Malformed pagination cursors rejected identically on both transports.
    for (cursor, q) in [("!", "%21"), ("AA", "AA"), ("AAAAAAAAAAAA", "AAAAAAAAAAAA")] {
        let page = Some(pb::PageRequest {
            cursor: cursor.into(),
            limit: 1,
        });
        let req_s = pb::ListSessionsRequest {
            page,
            ..Default::default()
        };
        assert_eq!(
            grpc_code(session.list_sessions(req_s).await),
            tonic::Code::InvalidArgument
        );
        assert_bad(get_json(&app, &format!("/v2/sessions?page.limit=1&page.cursor={q}")).await);
    }

    // Health, models, providers, and permission modes parity.
    let gh = grpc_json(process.get_health(pb::GetHealthRequest {}).await);
    assert_eq!(normalize(&gh), normalize(&ok_get(&app, "/v2/health").await));
    let gm = grpc_json(catalog.list_models(pb::ListModelsRequest::default()).await);
    assert_eq!(normalize(&gm), normalize(&ok_get(&app, "/v2/models").await));
    let gp = grpc_json(
        catalog
            .list_providers(pb::ListProvidersRequest::default())
            .await,
    );
    assert_eq!(
        normalize(&gp),
        normalize(&ok_get(&app, "/v2/providers").await)
    );
    let modes = grpc_json(
        catalog
            .list_permission_modes(pb::ListPermissionModesRequest::default())
            .await,
    );
    assert_eq!(modes, ok_get(&app, "/v2/permission-modes").await);
    assert_eq!(modes["modes"][4]["id"], json!("bypass"));

    // Session create, permission mode, turn, events, fork, revert parity.
    let wd = std::env::temp_dir().to_string_lossy().into_owned();
    let create = pb::CreateSessionRequest {
        agent: "build".into(),
        model: "fake".into(),
        workdir: Some(wd),
        ..Default::default()
    };
    let g_sess = grpc_json(session.create_session(create.clone()).await);
    let h_sess = ok_post(&app, "/v2/sessions", serde_json::to_value(&create).unwrap()).await;
    assert_eq!(
        (&g_sess["session"]["agent"], &h_sess["session"]["agent"]),
        (&json!("build"), &json!("build"))
    );
    let sid = id_str(&g_sess["session"]["id"]);
    let s_uri = format!("/v2/sessions/{sid}");

    let upd = pb::UpdateSessionRequest {
        session: sid.clone(),
        permission_mode: Some("yolo".into()),
        ..Default::default()
    };
    assert_eq!(
        grpc_json(session.update_session(upd).await)["permissionMode"],
        json!("bypass")
    );
    assert_eq!(
        ok_patch(&app, &s_uri, json!({"permissionMode": "manual"})).await["permissionMode"],
        json!("default")
    );
    let bad_upd = pb::UpdateSessionRequest {
        session: sid.clone(),
        permission_mode: Some("strict".into()),
        ..Default::default()
    };
    assert_eq!(
        grpc_code(session.update_session(bad_upd).await),
        tonic::Code::InvalidArgument
    );

    let prompt = pb::create_turn_request::Kind::Prompt(pb::PromptTurn {
        text: "say hello".into(),
        ..Default::default()
    });
    let created = turn
        .create_turn(pb::CreateTurnRequest {
            session: sid.clone(),
            kind: Some(prompt),
        })
        .await
        .unwrap()
        .into_inner();
    let tid = created.turn.unwrap().id;
    let wait = pb::WaitTurnRequest {
        session: sid.clone(),
        turn: tid,
        timeout_ms: 10_000,
    };
    let fin = turn.wait_turn(wait).await.unwrap().into_inner();
    assert_eq!(
        (fin.state, fin.finish),
        (
            pb::TurnState::Finished as i32,
            pb::FinishReason::Stop as i32
        )
    );

    let g_ev = grpc_json(
        events
            .list_events(pb::ListEventsRequest {
                session: sid.clone(),
                ..Default::default()
            })
            .await,
    );
    let h_ev = ok_get(&app, &format!("{s_uri}/events")).await;
    assert_eq!(
        g_ev["events"].as_array().map(Vec::len),
        h_ev["events"].as_array().map(Vec::len)
    );

    let g_fork = grpc_json(
        session
            .fork_session(pb::ForkSessionRequest {
                session: sid.clone(),
                ..Default::default()
            })
            .await,
    );
    let h_fork = ok_post(&app, &format!("{s_uri}/fork"), json!({})).await;
    assert_eq!(
        g_fork["session"]["forkedFrom"],
        h_fork["session"]["forkedFrom"]
    );
    assert_eq!(g_fork["session"]["forkedFrom"]["session"], json!(sid));

    wait_not_busy(&app, &sid).await;
    let g_rev = grpc_json(
        session
            .revert_session(pb::RevertSessionRequest {
                session: sid.clone(),
                ..Default::default()
            })
            .await,
    );
    assert!(g_rev["session"]["revert"]["messageId"].is_string());
    let rev_uri = format!("{s_uri}/revert");
    assert!(
        ok_post(&app, &rev_uri, json!({"undo": true})).await["session"]
            .get("revert")
            .is_none()
    );
    let undo_req = pb::RevertSessionRequest {
        session: sid.clone(),
        undo: true,
        ..Default::default()
    };
    assert_eq!(
        grpc_code(session.revert_session(undo_req).await),
        tonic::Code::InvalidArgument
    );
    assert_bad(post(&app, &rev_uri, json!({"undo": true})).await);

    // Unavailable controls and missing-session error parity.
    assert_eq!(
        grpc_code(
            agent_models
                .list_agent_models(pb::ListAgentModelsRequest::default())
                .await
        ),
        tonic::Code::Unavailable
    );
    assert_err(
        get_json(&app, "/v2/agent-models").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );
    let up = pb::UpsertProviderRequest {
        provider_id: "acme".into(),
        kind: "openai".into(),
        base_url: "https://acme.example/v2".into(),
        ..Default::default()
    };
    assert_eq!(
        grpc_code(catalog.upsert_provider(up).await),
        tonic::Code::Unavailable
    );
    assert_err(
        put(
            &app,
            "/v2/providers/acme",
            json!({"kind": "openai", "baseUrl": "https://acme.example/v2"}),
        )
        .await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );

    let missing = "hysec_00000000000000000000".to_owned();
    assert_eq!(
        grpc_code(
            session
                .get_session(pb::GetSessionRequest {
                    session: missing.clone()
                })
                .await
        ),
        tonic::Code::NotFound
    );
    assert_err(
        get_json(&app, &format!("/v2/sessions/{missing}")).await,
        StatusCode::NOT_FOUND,
        "session_not_found",
    );
}

async fn vcs_diff_honors_paths_over_http_and_grpc() {
    if !support::git_available() {
        return;
    }
    let repo = support::init_git_repo("vcs-diff-paths");
    std::fs::write(repo.join("other.md"), "other\n").unwrap();
    support::git(&repo, &["add", "other.md"]);
    support::git(&repo, &["commit", "-m", "other"]);
    for (f, c) in [
        ("README.md", "hello\nchanged\n"),
        ("other.md", "other\nchanged\n"),
        ("new.txt", "fresh\n"),
        ("skip.txt", "skip\n"),
    ] {
        std::fs::write(repo.join(f), c).unwrap();
    }
    let dir = repo.to_string_lossy().into_owned();
    let q = enc(&dir);
    let state = parity_state().await;
    let app = router(state.clone());

    let all = id_str(&ok_get(&app, &format!("/v2/vcs/diff?directory={q}")).await["diff"]);
    for file in ["README.md", "other.md", "new.txt", "skip.txt"] {
        assert!(all.contains(file));
    }

    let filtered = id_str(
        &ok_get(
            &app,
            &format!("/v2/vcs/diff?directory={q}&paths=README.md&paths=new.txt"),
        )
        .await["diff"],
    );
    assert!(
        filtered.contains("README.md")
            && filtered.contains("new.txt")
            && !filtered.contains("other.md")
            && !filtered.contains("skip.txt")
    );
    assert_bad(get_json(&app, &format!("/v2/vcs/diff?directory={q}&paths=../x")).await);

    let req = pb::GetVcsDiffRequest {
        directory: dir,
        raw: false,
        paths: vec!["README.md".into(), "new.txt".into()],
    };
    let grpc = pb::project_client::ProjectClient::new(grpc_channel(state).await)
        .get_vcs_diff(req)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc.diff, filtered);
    let _ = std::fs::remove_dir_all(&repo);
}

async fn every_list_rpc_has_http_grpc_page_parity() {
    use pb::agent_models_client::AgentModelsClient;
    use pb::auth_client::AuthClient;
    use pb::bundle_api_client::BundleApiClient;
    use pb::catalog_client::CatalogClient;
    use pb::events_client::EventsClient;
    use pb::interactions_client::InteractionsClient;
    use pb::messages_client::MessagesClient;
    use pb::project_client::ProjectClient;
    use pb::pty_client::PtyClient;
    use pb::session_client::SessionClient;

    let (engine, _) = engine_on(
        hya_backend::store::SessionStore::connect_memory()
            .await
            .unwrap(),
        parity_provider(),
        hya_backend::tool::PermissionPolicy::default(),
    );
    let owner = hya_backend::store::OwnerRunId::new();
    engine.store().claim_runtime_owner(owner).unwrap();
    let agent_models = hya_backend::app::PersistentAgentModelControl::load(
        engine.store().clone(),
        owner,
        engine.runtime_registry(),
        engine.clone(),
    )
    .await
    .unwrap();
    let state = state_of(engine, std::env::temp_dir())
        .with_agent_model_control(agent_models)
        .build();
    let app = router(state.clone());
    let ch = grpc_channel(state).await;
    let dir = std::env::current_dir()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(create_session_id(&app, json!({"workdir": dir})).await);
    }
    let sess = &ids[0];
    let proj = id_str(&ok_get(&app, "/v2/projects").await["projects"][0]["id"]);
    let mut covered = std::collections::BTreeSet::new();

    macro_rules! check {
        ($cli:ident::$fn:ident, $req:ident, $id:literal, $path:expr, $body:expr) => {{
            let mut body = $body;
            let mut prev = Value::Null;
            for round in 0..2 {
                if round == 1 {
                    if body.get("page").is_some() {
                        body["page"]["cursor"] =
                            json!(prev["page"]["nextCursor"].as_str().unwrap_or(""));
                    }
                    if body.get("sinceSeq").is_some() {
                        body["sinceSeq"] = json!(prev["nextSeq"].as_str().unwrap_or("0"));
                    }
                }
                let req: pb::$req = serde_json::from_value(body.clone()).unwrap();
                let q: Vec<String> = body
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| {
                        if k == "page" {
                            format!("page.limit=1&page.cursor={}", v["cursor"].as_str().unwrap())
                        } else {
                            format!(
                                "{k}={}",
                                v.as_str()
                                    .map(str::to_owned)
                                    .unwrap_or_else(|| v.to_string())
                            )
                        }
                    })
                    .collect();
                let actual = grpc_json($cli::new(ch.clone()).$fn(tonic::Request::new(req)).await);
                let expected = ok_get(&app, &format!("{}?{}", $path, q.join("&"))).await;
                assert_eq!(actual, expected, "{} round {round}", $id);
                if $id == "Session.ListSessions" {
                    assert_eq!(actual["sessions"].as_array().unwrap().len(), 1);
                    if round == 0 {
                        assert!(actual["page"]["hasMore"].as_bool().unwrap());
                    } else {
                        assert_ne!(actual["sessions"], prev["sessions"]);
                    }
                }
                prev = actual;
            }
            covered.insert($id);
        }};
    }

    let p = json!({"limit": 1, "cursor": ""});
    let dp = json!({"directory": dir, "page": p});
    let d = json!({"directory": dir});
    let sd = json!({"session": sess, "directory": dir});
    check!(
        SessionClient::list_sessions,
        ListSessionsRequest,
        "Session.ListSessions",
        "/v2/sessions",
        json!({"page": p})
    );
    check!(
        AgentModelsClient::list_agent_models,
        ListAgentModelsRequest,
        "AgentModels.ListAgentModels",
        "/v2/agent-models",
        sd.clone()
    );
    let rows = AgentModelsClient::new(ch.clone())
        .list_agent_models(pb::ListAgentModelsRequest::default())
        .await
        .unwrap()
        .into_inner()
        .agents;
    let general = rows.iter().find(|row| row.agent_id == "general").unwrap();
    assert_eq!(general.effort_source, pb::AgentEffortSource::None as i32);
    check!(
        CatalogClient::list_agents,
        ListAgentsRequest,
        "Catalog.ListAgents",
        "/v2/agents",
        dp.clone()
    );
    // Without a provider or bundle manager both bindings report the same failure.
    assert_err(
        get_json(&app, "/v2/auth").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );
    assert_eq!(
        grpc_code(
            AuthClient::new(ch.clone())
                .list_provider_auth(pb::ListProviderAuthRequest::default())
                .await
        ),
        tonic::Code::Unavailable,
    );
    covered.insert("Auth.ListProviderAuth");
    assert_err(
        get_json(&app, "/v2/auth/provider-types").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );
    assert_eq!(
        grpc_code(
            AuthClient::new(ch.clone())
                .list_provider_types(pb::ListProviderTypesRequest {})
                .await
        ),
        tonic::Code::Unavailable,
    );
    covered.insert("Auth.ListProviderTypes");
    check!(
        BundleApiClient::list_bundle_apis,
        ListBundleApisRequest,
        "BundleApi.ListBundleApis",
        "/v2/bundle-apis",
        sd.clone()
    );
    assert_err(
        get_json(&app, "/v2/bundle-registries").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );
    assert_eq!(
        grpc_code(
            CatalogClient::new(ch.clone())
                .list_bundle_registries(pb::ListBundleRegistriesRequest::default())
                .await
        ),
        tonic::Code::Unavailable,
    );
    covered.insert("Catalog.ListBundleRegistries");
    assert_err(
        get_json(&app, "/v2/bundles").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
    );
    assert_eq!(
        grpc_code(
            CatalogClient::new(ch.clone())
                .list_bundles(pb::ListBundlesRequest::default())
                .await
        ),
        tonic::Code::Unavailable,
    );
    covered.insert("Catalog.ListBundles");
    check!(
        CatalogClient::list_commands,
        ListCommandsRequest,
        "Catalog.ListCommands",
        "/v2/commands",
        dp.clone()
    );
    check!(
        InteractionsClient::list_interactions,
        ListInteractionsRequest,
        "Interactions.ListInteractions",
        "/v2/interactions",
        json!({"session": sess, "directory": dir, "page": p})
    );
    check!(
        AgentModelsClient::list_model_effort_preferences,
        ListModelEffortPreferencesRequest,
        "AgentModels.ListModelEffortPreferences",
        "/v2/model-effort-preferences",
        json!({})
    );
    check!(
        CatalogClient::list_models,
        ListModelsRequest,
        "Catalog.ListModels",
        "/v2/models",
        dp.clone()
    );
    check!(
        CatalogClient::list_permission_modes,
        ListPermissionModesRequest,
        "Catalog.ListPermissionModes",
        "/v2/permission-modes",
        sd
    );
    check!(
        InteractionsClient::list_saved_rules,
        ListSavedRulesRequest,
        "Interactions.ListSavedRules",
        "/v2/permissions/rules",
        dp.clone()
    );
    check!(
        ProjectClient::list_projects,
        ListProjectsRequest,
        "Project.ListProjects",
        "/v2/projects",
        json!({"page": p})
    );
    check!(
        ProjectClient::list_project_directories,
        ListProjectDirectoriesRequest,
        "Project.ListProjectDirectories",
        format!("/v2/projects/{proj}/directories"),
        json!({"project": proj})
    );
    check!(
        CatalogClient::list_providers,
        ListProvidersRequest,
        "Catalog.ListProviders",
        "/v2/providers",
        dp.clone()
    );
    check!(
        PtyClient::list_shells,
        ListShellsRequest,
        "Pty.ListShells",
        "/v2/pty/shells",
        json!({})
    );
    check!(
        EventsClient::list_events,
        ListEventsRequest,
        "Events.ListEvents",
        format!("/v2/sessions/{sess}/events"),
        json!({"session": sess, "limit": 1, "sinceSeq": "0"})
    );
    check!(
        MessagesClient::list_messages,
        ListMessagesRequest,
        "Messages.ListMessages",
        format!("/v2/sessions/{sess}/messages"),
        json!({"session": sess, "page": p})
    );
    check!(
        CatalogClient::list_skills,
        ListSkillsRequest,
        "Catalog.ListSkills",
        "/v2/skills",
        dp.clone()
    );
    check!(
        CatalogClient::list_tools,
        ListToolsRequest,
        "Catalog.ListTools",
        "/v2/tools",
        dp.clone()
    );
    check!(
        CatalogClient::list_tui_extensions,
        ListTuiExtensionsRequest,
        "Catalog.ListTuiExtensions",
        "/v2/tui-extensions",
        d.clone()
    );

    check!(
        InteractionsClient::list_session_grants,
        ListSessionGrantsRequest,
        "Interactions.ListSessionGrants",
        "/v2/permissions/grants",
        json!({"session": sess, "page": p})
    );

    // This fixture has no parked calls. The grouped-wire fixture checks
    // successive pages against a live group on both transports.
    let missing = hya_native_v3_wire::domain::PermissionRequestId::new().to_string();
    assert_err(
        get_json(
            &app,
            &format!("/v2/interactions/{missing}/members?page.limit=1"),
        )
        .await,
        StatusCode::NOT_FOUND,
        "not_found",
    );
    assert_eq!(
        grpc_code(
            InteractionsClient::new(ch)
                .list_interaction_members(pb::ListInteractionMembersRequest {
                    request: missing,
                    page: Some(pb::PageRequest {
                        limit: 1,
                        cursor: String::new()
                    }),
                },)
                .await
        ),
        tonic::Code::NotFound,
    );
    covered.insert("Interactions.ListInteractionMembers");

    let catalog: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../packages/hya-tui/src/operations.json"
    ))
    .unwrap();
    let expected: std::collections::BTreeSet<_> = catalog
        .iter()
        .filter_map(|op| op["operationId"].as_str())
        .filter(|id| id.split('.').nth(1).unwrap().starts_with("List"))
        .collect();
    assert_eq!(covered, expected);
}

async fn one_server_and_extra_listener_share_http_grpc_state() {
    let gate = Arc::new(Semaphore::new(0));
    let state = state_with_provider(GatedProvider::new(Arc::clone(&gate)))
        .await
        .with_scratch_root(support::tempdir("one-server-scratch"))
        .build();
    let server = build(state);
    let (main, _m) = serve_server(&server, std::future::pending()).await;
    let (extra, _e) = serve_server(&server, std::future::pending()).await;

    assert_eq!(
        tcp_ok(main, "GET", "/v2/health", None).await["ok"],
        json!(true)
    );
    let connect = |addr: SocketAddr| async move {
        tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap()
    };
    let (main_ch, extra_ch) = (connect(main).await, connect(extra).await);
    assert!(
        pb::process_client::ProcessClient::new(main_ch.clone())
            .get_health(pb::GetHealthRequest::default())
            .await
            .unwrap()
            .into_inner()
            .ok
    );
    assert!(
        pb::relay_control_client::RelayControlClient::new(main_ch.clone())
            .get_relay_status(pb::GetRelayStatusRequest::default())
            .await
            .is_ok()
    );

    let wd = std::env::temp_dir().to_string_lossy().into_owned();
    let req = pb::CreateSessionRequest {
        agent: "build".into(),
        model: "fake".into(),
        workdir: Some(wd.clone()),
        ..Default::default()
    };
    let grpc_id = pb::session_client::SessionClient::new(main_ch)
        .create_session(req)
        .await
        .unwrap()
        .into_inner()
        .session
        .unwrap()
        .id;
    let _ = tcp_ok(main, "GET", &format!("/v2/sessions/{grpc_id}"), None).await;

    let project = id_str(
        &tcp_ok(
            main,
            "POST",
            "/v2/projects",
            Some(json!({"name": "p", "roots": [wd]})),
        )
        .await["id"],
    );
    let session = id_str(
        &tcp_ok(
            main,
            "POST",
            "/v2/sessions",
            Some(json!({"agent": "build", "model": "fake", "projectId": project})),
        )
        .await["session"]["id"],
    );
    let got = pb::session_client::SessionClient::new(extra_ch.clone())
        .get_session(pb::GetSessionRequest {
            session: session.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.id, session);

    let dir = support::tempdir("one-server-pty");
    let pty_id = id_str(
        &tcp_ok(
            main,
            "POST",
            "/v2/pty",
            Some(json!({"shell": "/bin/sh", "cwd": dir.to_string_lossy()})),
        )
        .await["id"],
    );
    assert_eq!(
        pb::pty_client::PtyClient::new(extra_ch.clone())
            .get_pty(pb::GetPtyRequest { id: pty_id.clone() })
            .await
            .unwrap()
            .into_inner()
            .id,
        pty_id
    );
    let _ = tcp_ok(main, "DELETE", &format!("/v2/pty/{pty_id}"), None).await;

    let _ = tcp_ok(
        main,
        "POST",
        &format!("/v2/sessions/{session}/turns"),
        Some(json!({"prompt": {"text": "work"}})),
    )
    .await;
    let mut projects = pb::project_client::ProjectClient::new(extra_ch);
    let get_proj = pb::GetProjectRequest { project };
    assert!(
        projects
            .get_project(get_proj.clone())
            .await
            .unwrap()
            .into_inner()
            .busy
    );
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while projects
            .get_project(get_proj.clone())
            .await
            .unwrap()
            .into_inner()
            .busy
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("busy clears on extra listener");
    let _ = std::fs::remove_dir_all(&dir);
}

async fn one_state_runs_the_background_drivers_once() {
    let gate = Arc::new(Semaphore::new(0));
    let app = state_with_provider(GatedProvider::new(Arc::clone(&gate)))
        .await
        .with_scratch_root(support::tempdir("one-drivers-scratch"))
        .build();
    let (_r1, _g, server, _r2) = (
        router(app.clone()),
        V2Grpc::new(app.clone()),
        build(app.clone()),
        router(app),
    );
    let (addr, _task) = serve_server(&server, std::future::pending()).await;

    let wd = std::env::temp_dir().to_string_lossy().into_owned();
    let project = id_str(
        &tcp_ok(
            addr,
            "POST",
            "/v2/projects",
            Some(json!({"name": "p", "roots": [wd]})),
        )
        .await["id"],
    );
    let session = id_str(
        &tcp_ok(
            addr,
            "POST",
            "/v2/sessions",
            Some(json!({"agent": "build", "model": "fake", "projectId": project})),
        )
        .await["session"]["id"],
    );

    let resp = http_conn(addr)
        .await
        .send_request(http_req(
            addr,
            "GET",
            "/v2/events/stream?interactionsOnly=true",
            None,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let mut global = resp.into_body();
    let is_proj = |f: &Value| f["event"]["projectsUpdated"].is_object();

    let turn = id_str(
        &tcp_ok(
            addr,
            "POST",
            &format!("/v2/sessions/{session}/turns"),
            Some(json!({"prompt": {"text": "work"}})),
        )
        .await["turn"]["id"],
    );
    assert_eq!(
        wait_tcp_notice_and_quiet(&mut global, is_proj, Duration::from_millis(60)).await,
        1
    );
    gate.add_permits(1);
    let _ = tcp_ok(
        addr,
        "POST",
        &format!("/v2/sessions/{session}/turns/{turn}/wait?timeoutMs=10000"),
        None,
    )
    .await;
    assert_eq!(
        wait_tcp_notice_and_quiet(&mut global, is_proj, Duration::from_millis(60)).await,
        1
    );
}

// Consolidated scenario suites.
#[tokio::test]
async fn v2_grpc_parity_suite_1() {
    unknown_grpc_paths_answer_unimplemented().await;
    http_and_grpc_answers_and_errors_match_across_representative_calls().await;
    vcs_diff_honors_paths_over_http_and_grpc().await;
}

#[tokio::test]
async fn http_message_cache_matches_grpc_and_cold_replay_after_same_ms_equal_length_replace() {
    use hya_native_v3_wire::domain::{Event, MessageId, PartId, Role, SessionId, SessionKind};
    use sqlx::Connection as _;

    let dir = std::env::temp_dir().join(format!("hya-msg-cache-parity-{}", SessionId::new()));
    std::fs::create_dir(&dir).unwrap();
    let db = dir.join("parity.db");
    let session = SessionId::new();
    let user_msg = MessageId::new();
    let user_part = PartId::new();
    let asst_msg = MessageId::new();
    let asst_part = PartId::new();

    // Seed a user message and a finished assistant message via public store API.
    {
        let seed_store = hya_backend::store::SessionStore::connect(db.to_str().unwrap())
            .await
            .unwrap();
        seed_store
            .append_events(
                session,
                vec![
                    Event::SessionCreated {
                        session,
                        parent: None,
                        agent: "build".into(),
                        model: "fake".into(),
                        workdir: "/tmp".into(),
                        project: None,
                        kind: SessionKind::Project,
                    },
                    Event::MessageStarted {
                        session,
                        message: user_msg,
                        role: Role::User,
                        agent: None,
                        model: None,
                    },
                    Event::TextStart {
                        session,
                        message: user_msg,
                        part: user_part,
                    },
                    Event::TextDelta {
                        session,
                        message: user_msg,
                        part: user_part,
                        delta: "AAAA".into(),
                    },
                    Event::MessageStarted {
                        session,
                        message: asst_msg,
                        role: Role::Assistant,
                        agent: Some("build".into()),
                        model: None,
                    },
                    Event::TextStart {
                        session,
                        message: asst_msg,
                        part: asst_part,
                    },
                    Event::TextDelta {
                        session,
                        message: asst_msg,
                        part: asst_part,
                        delta: "1111".into(),
                    },
                    Event::MessageFinished {
                        session,
                        message: asst_msg,
                        role: Role::Assistant,
                        finish: FinishReason::Stop,
                        cause: None,
                        tokens: None,
                    },
                ],
            )
            .await
            .unwrap();
        let _ = seed_store.drain_for_exit(Duration::from_secs(5)).await;
    }

    // Pin initial rows' timestamps ahead of wall-clock `now` so the subsequent
    // `TextReplace` appends keep `MessageProjection.time_updated` bit-identical
    // (simulating a same-millisecond equal-length replacement deterministically).
    {
        let mut conn = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(&db),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE event_log SET ts = ts + 60000")
            .execute(&mut conn)
            .await
            .unwrap();
    }

    let store = hya_backend::store::SessionStore::connect(db.to_str().unwrap())
        .await
        .unwrap();
    let (engine, _asks) = engine_on(
        store.clone(),
        parity_provider(),
        hya_backend::tool::PermissionPolicy::default(),
    );
    let state = state_of(engine, &dir).build();
    let app = router(state.clone());
    let mut grpc = pb::messages_client::MessagesClient::new(grpc_channel(state.clone()).await);

    // Warm the HTTP per-message serialization cache for both messages.
    let first_http = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await;
    assert_eq!(
        first_http["messages"][0]["parts"][0]["text"]["text"],
        "AAAA"
    );
    assert_eq!(
        first_http["messages"][1]["parts"][0]["text"]["text"],
        "1111"
    );
    let before_ts_user = first_http["messages"][0]["timeUpdated"].clone();
    let before_ts_asst = first_http["messages"][1]["timeUpdated"].clone();

    // Apply equal-byte-length `TextReplace` keeping `time_updated`, part ID,
    // parts count, and text byte length identical.
    store
        .append_events(
            session,
            vec![
                Event::TextReplace {
                    session,
                    message: user_msg,
                    part: user_part,
                    text: "BBBB".into(),
                },
                Event::TextReplace {
                    session,
                    message: asst_msg,
                    part: asst_part,
                    text: "2222".into(),
                },
            ],
        )
        .await
        .unwrap();

    let http_after = ok_get(&app, &format!("/v2/sessions/{session}/messages")).await;
    let grpc_after = grpc_json(
        grpc.list_messages(pb::ListMessagesRequest {
            session: session.to_string(),
            ..Default::default()
        })
        .await,
    );

    // Verify `timeUpdated` did not change (proving the old length-based cache
    // signature would have collided).
    assert_eq!(http_after["messages"][0]["timeUpdated"], before_ts_user);
    assert_eq!(http_after["messages"][1]["timeUpdated"], before_ts_asst);

    // Cold replay from a brand-new read-only store instance.
    let _ = store.drain_for_exit(Duration::from_secs(5)).await;
    let cold_store = hya_backend::store::SessionStore::connect_read_only(db.to_str().unwrap())
        .await
        .unwrap();
    let cold_proj = cold_store.read_projection_core(session).await.unwrap();
    let cold_texts: Vec<&str> = cold_proj
        .session
        .messages
        .iter()
        .map(|m| match &m.parts[0] {
            hya_native_v3_wire::domain::PartProjection::Text { text, .. } => text.as_str(),
            other => panic!("expected text part, got {other:?}"),
        })
        .collect();
    assert_eq!(cold_texts, vec!["BBBB", "2222"]);

    // HTTP, gRPC, and cold replay MUST agree identically.
    assert_eq!(
        http_after["messages"][0]["parts"][0]["text"]["text"],
        "BBBB"
    );
    assert_eq!(
        http_after["messages"][1]["parts"][0]["text"]["text"],
        "2222"
    );
    assert_eq!(http_after, grpc_after);

    drop(cold_store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v2_grpc_parity_suite_2() {
    every_list_rpc_has_http_grpc_page_parity().await;
    one_server_and_extra_listener_share_http_grpc_state().await;
    one_state_runs_the_background_drivers_once().await;
}
