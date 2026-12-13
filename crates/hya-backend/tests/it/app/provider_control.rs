//! Provider View backend and remote model cache integration tests.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::future::BoxFuture;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use http_body_util::BodyExt;
use hya_backend::engine::{AgentSpec, EventBus, SessionEngine};
use hya_backend::store::SessionStore;
use hya_backend::tool::{PermissionPlane, PermissionPolicy};
use hya_native_v3_wire::domain::{AgentName, ModelRef};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::app::support::{self, EnvVarGuard, env_lock};

#[derive(Default)]
struct Seen {
    model_list_auth: Vec<Option<String>>,
    chat_bodies: Vec<Value>,
    chat_auth: Vec<Option<String>>,
}

#[derive(Clone, Default)]
struct Fake {
    seen: Arc<StdMutex<Seen>>,
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

async fn list_models(State(fake): State<Fake>, headers: HeaderMap) -> axum::response::Response {
    let auth = bearer(&headers);
    fake.seen.lock().unwrap().model_list_auth.push(auth.clone());
    if auth.as_deref() == Some("Bearer bad-key") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    axum::Json(json!({
        "data": [
            {"id": "alpha", "name": "Alpha", "context_length": 64000},
            {"id": "vendor/beta:free"}
        ]
    }))
    .into_response()
}

async fn chat(
    State(fake): State<Fake>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> axum::response::Response {
    {
        let mut seen = fake.seen.lock().unwrap();
        seen.chat_auth.push(bearer(&headers));
        seen.chat_bodies.push(body);
    }
    let sse = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"h\"},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    ([(header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
}

async fn fake_provider() -> (String, Fake) {
    let fake = Fake::default();
    let app = axum::Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/chat/completions", post(chat))
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{address}/v1"), fake)
}

struct Env {
    root: PathBuf,
    config: PathBuf,
    auth: PathBuf,
    cache_home: PathBuf,
    _guard: EnvVarGuard,
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn env(label: &str, config_yaml: Option<&str>) -> Env {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "hya-provider-control-{label}-{}-{nanos}-{seq}",
        std::process::id()
    ));
    let config_home = root.join("config");
    let cache_home = root.join("cache");
    let data_home = root.join("data");
    let home = root.join("home");
    std::fs::create_dir_all(config_home.join("hya")).unwrap();
    std::fs::create_dir_all(&home).unwrap();
    let config = config_home.join("hya/config.toml");
    if let Some(toml) = config_yaml {
        if let Some(i) = toml.find("[providers") {
            std::fs::write(&config, &toml[..i]).unwrap();
            std::fs::write(
                config.with_file_name("models.toml"),
                format!("schema_version = 1\n{}", &toml[i..]),
            )
            .unwrap();
        } else {
            std::fs::write(&config, toml).unwrap();
        }
    }
    let mut guard = EnvVarGuard::new();
    guard.set("XDG_CONFIG_HOME", &config_home);
    guard.set("XDG_CACHE_HOME", &cache_home);
    guard.set("XDG_DATA_HOME", &data_home);
    guard.set("HYA_HOME", "");
    guard.set("HOME", &home);
    guard.set("HYA_MODELS_CONFIG", "");
    guard.set("HYA_DISABLE_MODELS_FETCH", "1");
    guard.set("HYA_DISABLE_LOCAL_DISCOVERY", "1");
    Env {
        auth: data_home.join("hya"),
        root,
        config,
        cache_home,
        _guard: guard,
    }
}

fn full_kinds() -> Arc<hya_backend::app::provider_kinds::ProviderKinds> {
    let mut kinds = hya_backend::app::provider_kinds::ProviderKinds::core();
    kinds
        .register(
            "fixture/anthropic",
            hya_backend::provider::ProviderKindEntry {
                protocol: crate::provider_test_support::stub_protocol("anthropic"),
                auth_flow: None,
            },
        )
        .unwrap();
    Arc::new(kinds)
}

async fn app(
    engine_router: hya_backend::provider::ProviderRouter,
) -> (axum::Router, hya_backend::server::AppState) {
    app_with_kinds(engine_router, full_kinds()).await
}

async fn app_with_kinds(
    engine_router: hya_backend::provider::ProviderRouter,
    kinds: Arc<hya_backend::app::provider_kinds::ProviderKinds>,
) -> (axum::Router, hya_backend::server::AppState) {
    let (permission, _rx) = PermissionPlane::new(PermissionPolicy::default());
    let engine = Arc::new(SessionEngine::new(
        SessionStore::connect_memory().await.unwrap(),
        Arc::new(engine_router),
        support::test_runtime(Arc::new(hya_backend::app::bare_tool_registry()), &[]),
        permission,
        EventBus::default(),
    ));
    let state = hya_backend::server::AppState::builder(
        Arc::clone(&engine),
        Arc::new(AgentSpec {
            name: AgentName::new("build"),
            model: ModelRef::new("hya/offline"),
            system_prompt: "x".to_string(),
            workdir: std::env::temp_dir(),
            reasoning: None,
        }),
    )
    .with_provider_control(Arc::new(hya_backend::app::ProviderManager::new(
        engine, kinds,
    )))
    .build();
    (hya_backend::server::router(state.clone()), state)
}

async fn send(app: &axum::Router, method: Method, uri: &str, body: Value) -> (StatusCode, Value) {
    let body = if body.is_null() {
        Body::empty()
    } else {
        Body::from(body.to_string())
    };
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header(header::CONTENT_TYPE, "application/json")
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, json)
}

fn model<'a>(provider: &'a Value, id: &str) -> Option<&'a Value> {
    provider["models"]
        .as_array()?
        .iter()
        .find(|model| model["modelId"] == id)
}

/// An OAuth flow that is never run: it only gives its kind an OAuth type.
struct NoLoginFlow;

impl hya_backend::provider::ProviderAuthFlow for NoLoginFlow {
    fn oauth_type(&self) -> &str {
        "acme-oauth"
    }
    fn default_base_url(&self) -> &str {
        "http://127.0.0.1:9/v1"
    }
    fn default_model(&self) -> &str {
        "m"
    }
    fn login<'a>(
        &'a self,
        _: hya_backend::provider::OAuthLoginRequest,
        _: Arc<dyn hya_backend::provider::OAuthHttpClient>,
    ) -> BoxFuture<
        'a,
        Result<hya_backend::provider::OAuthCredential, hya_backend::provider::OAuthError>,
    > {
        Box::pin(async move { unreachable!("the listing never logs in") })
    }
    fn refresh<'a>(
        &'a self,
        _: &'a hya_backend::provider::OAuthCredential,
        _: Arc<dyn hya_backend::provider::OAuthHttpClient>,
    ) -> BoxFuture<
        'a,
        Result<hya_backend::provider::OAuthCredential, hya_backend::provider::OAuthError>,
    > {
        Box::pin(async move { unreachable!("the listing never refreshes") })
    }
}

#[tokio::test]
async fn provider_list_carries_registered_kinds_without_aliases() {
    crate::common::run_isolated_subproc(
        "app_provider_control_list_kinds",
        "app::provider_control::provider_list_carries_registered_kinds_without_aliases",
        provider_list_carries_registered_kinds_without_aliases_inner,
    )
    .await;
}

async fn provider_list_carries_registered_kinds_without_aliases_inner() {
    let _lock = env_lock().await;
    let _env = env("protocols", None);
    let mut kinds = hya_backend::app::provider_kinds::ProviderKinds::core();
    for (label, auth_flow) in [
        (
            "acme-wire",
            Some(Arc::new(NoLoginFlow) as Arc<dyn hya_backend::provider::ProviderAuthFlow>),
        ),
        ("anthropic", None),
    ] {
        kinds
            .register(
                "test/bundle",
                hya_backend::provider::ProviderKindEntry {
                    protocol: crate::provider_test_support::stub_protocol(label),
                    auth_flow,
                },
            )
            .unwrap();
    }
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, _) = app_with_kinds(offline, Arc::new(kinds)).await;

    let (status, body) = send(&app, Method::GET, "/v2/providers", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let stub = "stub protocol (OpenAI Chat wire)";
    assert_eq!(
        body["protocols"],
        json!([
            {"kind": "acme-wire", "description": stub, "supportsOauth": true},
            {"kind": "anthropic", "description": stub},
            {"kind": "openai", "description": "OpenAI Chat Completions (<base>/chat/completions)"},
        ])
    );
}

#[tokio::test]
async fn upsert_fetches_models_saves_keys_and_edits_models_live() {
    crate::common::run_isolated_subproc(
        "app_provider_control_upsert_live",
        "app::provider_control::upsert_fetches_models_saves_keys_and_edits_models_live",
        upsert_fetches_models_saves_keys_and_edits_models_live_inner,
    )
    .await;
}

async fn upsert_fetches_models_saves_keys_and_edits_models_live_inner() {
    let _lock = env_lock().await;
    let env = env("upsert", None);
    let (base_url, fake) = fake_provider().await;
    let (new_url, new_endpoint) = fake_provider().await;
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, state) = app(offline).await;
    let mut updates = state.subscribe_catalog_updates();

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": " openai ", "baseUrl": base_url, "apiKey": " sk-first "}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["ok"], true);
    assert_eq!(body["discovery"]["modelCount"], 2);
    let provider = &body["provider"];
    assert_eq!(provider["summary"]["kind"], "openai");
    assert_eq!(provider["summary"]["keySource"], "saved");
    assert_eq!(provider["summary"]["auth"], "AUTH_STATUS_CREDENTIALED");
    let alpha = model(provider, "alpha").expect("alpha fetched");
    assert_eq!(alpha["source"], "remote");
    assert_eq!(alpha["displayName"], "Alpha");
    assert_eq!(alpha["contextLimit"], "64000");
    assert!(model(provider, "vendor/beta:free").is_some());
    assert_eq!(updates.try_recv().unwrap()["type"], "catalog.updated");
    assert_eq!(
        fake.seen.lock().unwrap().model_list_auth,
        vec![Some("Bearer sk-first".to_string())]
    );

    let config = std::fs::read_to_string(env.config.with_file_name("models.toml")).unwrap();
    assert!(
        config.contains("[providers.gw]") && !config.contains("sk-first"),
        "{config}"
    );
    let key_file = env.auth.join("auth.json");
    assert!(!env.root.join("config/hya/auth").exists());
    assert!(!env.root.join("config/hya/auth.json").exists());
    assert!(
        std::fs::read_to_string(&key_file)
            .unwrap()
            .contains("sk-first")
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            std::fs::metadata(&key_file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    // Model probe runs through the live route with the saved key.
    let (status, probe) = send(
        &app,
        Method::POST,
        "/v2/providers/gw/test",
        json!({"modelId": "alpha"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{probe}");
    assert_eq!(probe["ok"], true);
    assert_eq!(probe["text"], "h");
    assert_eq!(probe["finishReason"], "length");
    {
        let seen = fake.seen.lock().unwrap();
        let req = seen.chat_bodies.last().unwrap();
        assert_eq!(req["model"], "alpha");
        assert_eq!(req["max_tokens"], 1);
        assert!(req.get("tools").is_none());
        assert_eq!(
            seen.chat_auth.last().unwrap().as_deref(),
            Some("Bearer sk-first")
        );
    }

    // Endpoint change without apiKey preserves the saved credential.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": new_url}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["provider"]["summary"]["keySource"], "saved");
    assert_eq!(
        new_endpoint.seen.lock().unwrap().model_list_auth,
        vec![Some("Bearer sk-first".to_string())]
    );

    // Replacing and removing keys applies live without restart.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/auth/gw",
        json!({"apiKey": "sk-second"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["modelCount"], 2);
    assert_eq!(
        new_endpoint
            .seen
            .lock()
            .unwrap()
            .model_list_auth
            .last()
            .unwrap()
            .as_deref(),
        Some("Bearer sk-second")
    );
    assert_eq!(
        send(
            &app,
            Method::POST,
            "/v2/providers/gw/test",
            json!({"modelId": "alpha"})
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        new_endpoint
            .seen
            .lock()
            .unwrap()
            .chat_auth
            .last()
            .unwrap()
            .as_deref(),
        Some("Bearer sk-second")
    );

    let registrations = env.auth.join("auth-registrations.json");
    std::fs::write(
        &registrations,
        r#"{"gw":{"2":{"oauth_type":"chatgpt-plan","client_id":"saved-client"}}}"#,
    )
    .unwrap();
    let (status, body) = send(&app, Method::DELETE, "/v2/auth/gw", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["provider"]["summary"]["keySource"], "none");
    assert_eq!(
        body["provider"]["summary"]["auth"],
        "AUTH_STATUS_UNAUTHENTICATED"
    );
    assert_eq!(
        hya_backend::app::auth::load_token_in(&env.auth, "gw").unwrap(),
        None
    );
    assert!(
        hya_backend::app::auth::accounts_in(&env.auth, "gw")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(registrations).unwrap()).unwrap(),
        json!({})
    );
    assert!(model(&body["provider"], "alpha").is_none());
    let (status, body) = send(&app, Method::POST, "/v2/providers/gw/refresh", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["modelCount"], 2);
    assert_eq!(
        send(
            &app,
            Method::POST,
            "/v2/providers/gw/test",
            json!({"modelId": "alpha"})
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        new_endpoint.seen.lock().unwrap().chat_auth.last().unwrap(),
        &None
    );

    // Model override, patch, clear, bare entry, delete, and refresh.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw/models",
        json!({"modelId": "alpha", "displayName": "Alpha (mine)", "outputLimit": 1024}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let alpha = model(&body["provider"], "alpha").unwrap();
    assert_eq!(alpha["source"], "override");
    assert_eq!(alpha["contextLimit"], "64000");
    assert_eq!(alpha["outputLimit"], "1024");

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw/models",
        json!({"modelId": "alpha", "contextLimit": 32000}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let alpha = model(&body["provider"], "alpha").unwrap();
    assert_eq!(alpha["displayName"], "Alpha (mine)");
    assert_eq!(alpha["contextLimit"], "32000");
    assert_eq!(alpha["outputLimit"], "1024");

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw/models",
        json!({"modelId": "alpha", "displayName": "", "outputLimit": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        model(&body["provider"], "alpha").unwrap()["displayName"],
        "Alpha"
    );

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw/models",
        json!({"modelId": "bare/m"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        model(&body["provider"], "bare/m").unwrap()["source"],
        "config"
    );

    let (status, body) = send(
        &app,
        Method::DELETE,
        "/v2/providers/gw/models?modelId=alpha",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        model(&body["provider"], "alpha").unwrap()["source"],
        "remote"
    );
    assert_eq!(
        send(
            &app,
            Method::DELETE,
            "/v2/providers/gw/models?modelId=alpha",
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    let (status, body) = send(&app, Method::POST, "/v2/providers/gw/refresh", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["modelCount"], 2);
    let (status, list) = send(&app, Method::GET, "/v2/providers", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        !list["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == "hya")
    );
    let (status, listed) = send(&app, Method::GET, "/v2/auth", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        listed
            .get("providerIds")
            .is_none_or(|ids| ids == &json!([]))
    );
}

#[tokio::test]
async fn failed_fetches_do_not_fail_upsert_and_bad_input_is_rejected() {
    crate::common::run_isolated_subproc(
        "app_provider_control_failed_fetches",
        "app::provider_control::failed_fetches_do_not_fail_upsert_and_bad_input_is_rejected",
        failed_fetches_do_not_fail_upsert_and_bad_input_is_rejected_inner,
    )
    .await;
}

async fn failed_fetches_do_not_fail_upsert_and_bad_input_is_rejected_inner() {
    let _lock = env_lock().await;
    let env = env(
        "failures",
        Some("schema_version = 3\ndefault_model = \"hya/offline\"\n\n[providers]\n"),
    );
    let (base_url, _fake) = fake_provider().await;
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, _state) = app(offline).await;

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "anthropic", "baseUrl": "http://127.0.0.1:9/v1"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["discovery"].get("ok").is_none());
    assert!(
        body["discovery"]["errorMessage"]
            .as_str()
            .is_some_and(|m| !m.is_empty())
    );

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/rejected",
        json!({"kind": "openai", "baseUrl": base_url, "apiKey": "bad-key"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["result"], "auth_rejected");
    assert_eq!(
        body["provider"]["summary"]["auth"],
        "AUTH_STATUS_AUTH_REJECTED"
    );

    for payload in [
        json!({"kind": "bogus", "baseUrl": "https://x.example"}),
        json!({"kind": "openai", "baseUrl": "ftp://x.example"}),
        json!({"kind": "openai", "baseUrl": "https://user:pw@x.example"}),
        json!({"kind": "openai", "baseUrl": "not a url"}),
        // Only a process provider that declared `endpoint: none` may omit it.
        json!({"kind": "openai", "baseUrl": ""}),
    ] {
        let (status, body) = send(&app, Method::PUT, "/v2/providers/other", payload.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{payload}: {body}");
    }
    assert!(
        !std::fs::read_to_string(env.config.with_file_name("models.toml"))
            .unwrap()
            .contains("other")
    );
    assert_eq!(
        send(
            &app,
            Method::POST,
            "/v2/providers/nope/refresh",
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(
            &app,
            Method::PUT,
            "/v2/providers/nope/models",
            json!({"modelId": "m"})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn deferred_discovery_publishes_one_global_catalog_notice() {
    crate::common::run_isolated_subproc(
        "app_provider_control_deferred_discovery",
        "app::provider_control::deferred_discovery_publishes_one_global_catalog_notice",
        deferred_discovery_publishes_one_global_catalog_notice_inner,
    )
    .await;
}

async fn deferred_discovery_publishes_one_global_catalog_notice_inner() {
    let _lock = env_lock().await;
    let (base_url, endpoint) = fake_provider().await;
    let files = env(
        "deferred-notice",
        Some(&format!(
            "schema_version = 3\n\n[providers.gw]\nkind = \"openai\"\nbase_url = \"{base_url}\"\nmodels = [\"configured\"]\n\n[providers.retired]\nkind = \"openai\"\nbase_url = \"{base_url}\"\nmodels = [\"configured\"]\n"
        )),
    );
    let store = SessionStore::connect_memory().await.unwrap();
    let config = hya_backend::app::resolve_runtime(None, hya_backend::app::RuntimeFlags::default())
        .await
        .unwrap();
    let mut runtime = hya_backend::app::ServerEngine::build(store, config)
        .await
        .unwrap()
        .assemble(|state| state)
        .unwrap();
    let router = hya_backend::server::router(runtime.app_state().clone());
    // Both entries are pending. A startup job must not revive a deleted provider.
    let (status, body) = send(
        &router,
        Method::DELETE,
        "/v2/providers/retired",
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["removed"], true);
    let mut notices = runtime.app_state().subscribe_catalog_updates();
    assert!(endpoint.seen.lock().unwrap().model_list_auth.is_empty());

    // The live permissions snapshot stays usable during a malformed disk edit.
    std::fs::write(files.config.with_file_name("permissions.toml"), "bad = [").unwrap();
    runtime.spawn_provider_catalog_refresh(|error| panic!("deferred discovery: {error:#}"));
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .expect("catalog notice deadline")
        .unwrap();
    assert_eq!(notice["type"], "catalog.updated");
    assert!(notice["properties"].get("projectId").is_none());
    assert!(notice["properties"]["generation"].as_u64().is_some());
    assert_eq!(notice["properties"]["bundlesChanged"], json!(false));
    let (status, body) = send(&router, Method::GET, "/v2/providers/gw", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(model(&body, "alpha").is_some(), "{body}");
    let (status, body) = send(&router, Method::GET, "/v2/providers/retired", Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(endpoint.seen.lock().unwrap().model_list_auth.len(), 1);
    assert!(matches!(
        notices.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));

    runtime
        .drain(hya_backend::server::ShutdownReason::Stop, || {})
        .await;
    runtime.finish_shutdown().await.unwrap();
}

async fn seed_cache(provider: &str, rows: Vec<hya_backend::app::model_cache::CachedModel>) {
    use hya_backend::app::model_cache::{CatalogScope, store_provider_or_warn};

    let scope = CatalogScope::new("openai", "http://127.0.0.1:9/v1", &Default::default(), None);
    store_provider_or_warn(provider, &scope, &rows).await;
}

fn cached_row(id: &str) -> hya_backend::app::model_cache::CachedModel {
    hya_backend::app::model_cache::CachedModel {
        id: id.to_string(),
        tools: Some(true),
        fetched_at_ms: 1,
        ..hya_backend::app::model_cache::CachedModel::default()
    }
}

#[tokio::test]
async fn offline_account_switch_uses_the_active_accounts_catalog() {
    crate::common::run_isolated_subproc(
        "app_provider_control_offline_account_switch",
        "app::provider_control::offline_account_switch_uses_the_active_accounts_catalog",
        offline_account_switch_uses_the_active_accounts_catalog_inner,
    )
    .await;
}

async fn offline_account_switch_uses_the_active_accounts_catalog_inner() {
    use hya_backend::app::{auth, config};

    let _lock = env_lock().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = axum::Router::new().route(
        "/v1/models",
        get(|headers: HeaderMap| async move {
            let id = match bearer(&headers).as_deref() {
                Some("Bearer key-a") => "a-only",
                Some("Bearer key-b") => "b-only",
                auth => panic!("unexpected discovery authorization: {auth:?}"),
            };
            axum::Json(json!({"data": [{"id": id}]}))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, endpoint).await.unwrap() });
    let env = env(
        "cache-offline-switch",
        Some(&format!(
            "schema_version = 3\n[providers.gateway]\nkind = \"openai\"\nbase_url = \"http://{address}/v1\"\nmodels = [\"shared\"]\nheaders = {{ X-Tenant = 'work' }}\n"
        )),
    );
    let store = auth::JsonFileCredentialStore::new(env.auth.join("auth.json"));
    for (label, token) in [("work", "key-a"), ("personal", "key-b")] {
        store
            .save_account(
                "gateway",
                &auth::AuthCredential::Api {
                    token: token.into(),
                },
                auth::SaveAccountOptions {
                    label: Some(label.into()),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    store.activate_by_ref("gateway", "work").unwrap();
    let kinds = full_kinds();
    let refresh = |router, id| {
        let kinds = Arc::clone(&kinds);
        async move {
            let (app, _) = app_with_kinds(router, kinds).await;
            let (status, body) = send(
                &app,
                Method::POST,
                "/v2/providers/gateway/refresh",
                Value::Null,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(model(&body["provider"], id).is_some(), "{body}");
        }
    };
    let (offline, _) = hya_backend::app::offline_router(None);
    refresh(offline, "a-only").await;
    let startup = || config::resolve(config::parse().unwrap().unwrap(), &kinds);
    let has_model = |loaded: &config::ResolvedConfig, id| {
        loaded.catalog.models().iter().any(|m| m.model_id == id)
    };
    let a = startup().await.unwrap();
    assert!(has_model(&a, "a-only"));
    assert!(a.pending_discovery.is_empty());

    store.activate_by_ref("gateway", "personal").unwrap();
    let b = startup().await.unwrap();
    assert!(has_model(&b, "shared"));
    assert!(
        !has_model(&b, "a-only"),
        "startup reused the previous account's catalog"
    );
    assert_eq!(b.pending_discovery.len(), 1);

    refresh(b.router, "b-only").await;
    assert!(has_model(&startup().await.unwrap(), "b-only"));
    store.activate_by_ref("gateway", "work").unwrap();
    let a = startup().await.unwrap();
    assert!(!has_model(&a, "b-only"));
    assert_eq!(a.pending_discovery.len(), 1);

    refresh(a.router, "a-only").await;
    server.abort();
    let _ = server.await;
    let before = startup().await.unwrap();
    assert!(has_model(&before, "a-only"));
    assert!(before.pending_discovery.is_empty());

    let path = env.config.with_file_name("models.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, config.replace("X-Tenant", "x-tenant")).unwrap();
    let after = startup().await.unwrap();
    assert!(
        has_model(&after, "a-only") && after.pending_discovery.is_empty(),
        "after changing only header case: a-only={}, pending={}",
        has_model(&after, "a-only"),
        after.pending_discovery.len()
    );
}

#[tokio::test]
async fn model_cache_restores_metadata_merges_pinned_and_queues_miss() {
    crate::common::run_isolated_subproc(
        "app_provider_control_model_cache",
        "app::provider_control::model_cache_restores_metadata_merges_pinned_and_queues_miss",
        model_cache_restores_metadata_merges_pinned_and_queues_miss_inner,
    )
    .await;
}

async fn model_cache_restores_metadata_merges_pinned_and_queues_miss_inner() {
    use hya_backend::provider::ModelCatalogSource as S;

    let _lock = env_lock().await;

    // Warm cache hit restores rich metadata without waiting on unreachable discovery.
    let env_hit = env(
        "cache-rich",
        Some(
            "schema_version = 3\ndefault_model = \"gateway/rich-model\"\n\n[providers.gateway]\nkind = \"openai\"\nbase_url = \"http://127.0.0.1:9/v1\"\nmodels = []\n",
        ),
    );
    seed_cache(
        "gateway",
        vec![
            hya_backend::app::model_cache::CachedModel {
                display_name: Some("Rich Model".into()),
                context_limit: 128_000,
                output_limit: 16_384,
                reasoning_default: Some("medium".into()),
                reasoning_variants: vec![
                    "none".into(),
                    "low".into(),
                    "medium".into(),
                    "high".into(),
                ],
                ..cached_row("rich-model")
            },
            cached_row("other-model"),
        ],
    )
    .await;
    let started = Instant::now();
    let kinds = full_kinds();
    let loaded = hya_backend::app::config::resolve(
        hya_backend::app::config::parse().unwrap().unwrap(),
        &kinds,
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    let rich = loaded
        .catalog
        .models()
        .iter()
        .find(|m| m.model_id == "rich-model")
        .unwrap();
    assert_eq!(rich.capabilities.max_context, 128_000);
    assert_eq!(rich.capabilities.max_output, 16_384);
    assert_eq!(rich.display_name.as_deref(), Some("Rich Model"));
    assert_eq!(rich.source, S::Discovered);
    assert_eq!(
        rich.reasoning_variants,
        vec!["none", "low", "medium", "high"]
    );
    assert_eq!(rich.reasoning_default, None);
    assert_eq!(loaded.pending_discovery.len(), 1);
    assert!(
        env_hit
            .cache_home
            .join("hya/models-discovered/gateway.json")
            .is_file()
    );
    drop(env_hit);

    // Pinned provider merges cached rows with config entries (config fields win, no refresh).
    let _env_merge = env(
        "cache-merge",
        Some(
            "schema_version = 3\ndefault_model = \"gateway/shared\"\n\n[providers.gateway]\nkind = \"openai\"\nbase_url = \"http://127.0.0.1:9/v1\"\nmodels = [{ id = \"shared\", name = \"Shared (config)\", limit = { output = 2048 } }, \"pinned\"]\n",
        ),
    );
    seed_cache(
        "gateway",
        vec![
            hya_backend::app::model_cache::CachedModel {
                display_name: Some("Shared (remote)".into()),
                context_limit: 64_000,
                output_limit: 8_192,
                ..cached_row("shared")
            },
            cached_row("remote"),
        ],
    )
    .await;
    let kinds = full_kinds();
    let loaded = hya_backend::app::config::resolve(
        hya_backend::app::config::parse().unwrap().unwrap(),
        &kinds,
    )
    .await
    .unwrap();
    let find = |id: &str| {
        loaded
            .catalog
            .models()
            .iter()
            .find(|m| m.model_id == id)
            .unwrap()
            .clone()
    };
    let shared = find("shared");
    assert_eq!(shared.source, S::Overridden);
    assert_eq!(shared.display_name.as_deref(), Some("Shared (config)"));
    assert_eq!(shared.capabilities.max_context, 64_000);
    assert_eq!(shared.capabilities.max_output, 2_048);
    assert_eq!(find("remote").source, S::Discovered);
    assert_eq!(find("pinned").source, S::Configured);
    assert!(loaded.pending_discovery.is_empty());
    drop(_env_merge);

    // Pinned provider without cached rows starts immediately and queues discovery.
    let _env_miss = env(
        "cache-pinned-miss",
        Some(
            "schema_version = 3\ndefault_model = \"gateway/pinned\"\n\n[providers.gateway]\nkind = \"openai\"\nbase_url = \"http://127.0.0.1:9/v1\"\nmodels = [\"pinned\"]\n",
        ),
    );
    let started = Instant::now();
    let kinds = full_kinds();
    let loaded = hya_backend::app::config::resolve(
        hya_backend::app::config::parse().unwrap().unwrap(),
        &kinds,
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(loaded.pending_discovery.len(), 1);
    assert_eq!(loaded.catalog.default_model().as_str(), "gateway/pinned");
}

#[tokio::test]
async fn listing_models_reloads_standalone_declarations_and_removals() {
    crate::common::run_isolated_subproc(
        "app_provider_control_listing_models",
        "app::provider_control::listing_models_reloads_standalone_declarations_and_removals",
        listing_models_reloads_standalone_declarations_and_removals_inner,
    )
    .await;
}

async fn listing_models_reloads_standalone_declarations_and_removals_inner() {
    let _lock = env_lock().await;
    let env = env("live-reload", None);
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, state) = app(offline).await;
    let path = env.config.with_file_name("models.toml");
    std::fs::write(
        &path,
        r#"
schema_version = 1
[providers.anthropic]
api_key = "test"
"#,
    )
    .unwrap();

    let (status, body) = send(&app, Method::GET, "/v2/models", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let row = body["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "anthropic/claude-sonnet-4-6")
        .unwrap();
    assert_eq!(row["contextLimit"], "1000000");
    assert_eq!(row["outputLimit"], "128000");
    assert_eq!(row["imageInput"], true);
    assert_eq!(row["reasoning"], true);
    let snapshot = state.engine.provider_snapshot();
    let model = hya_native_v3_wire::domain::ModelRef::new("anthropic/claude-sonnet-4-6");
    assert!(snapshot.router().resolve(&model).is_some());

    std::fs::remove_file(path).unwrap();
    let (status, body) = send(&app, Method::GET, "/v2/models", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["models"][0]["id"], "hya/offline");
    assert!(
        state
            .engine
            .provider_snapshot()
            .router()
            .resolve(&model)
            .is_none()
    );
}

#[tokio::test]
async fn provider_types_list_presets_protocols_and_sign_ins_and_providers_can_be_removed() {
    crate::common::run_isolated_subproc(
        "app_provider_control_types_and_remove",
        "app::provider_control::provider_types_list_presets_protocols_and_sign_ins_and_providers_can_be_removed",
        provider_types_and_remove_inner,
    )
    .await;
}

async fn provider_types_and_remove_inner() {
    let _lock = env_lock().await;
    let env = env("types", None);
    let mut kinds = hya_backend::app::provider_kinds::ProviderKinds::core();
    kinds
        .register(
            "test/bundle",
            hya_backend::provider::ProviderKindEntry {
                protocol: crate::provider_test_support::stub_protocol("acme-wire"),
                auth_flow: Some(Arc::new(NoLoginFlow)),
            },
        )
        .unwrap();
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, _) = app_with_kinds(offline, Arc::new(kinds)).await;

    let (status, body) = send(&app, Method::GET, "/v2/auth/provider-types", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let types = body["types"].as_array().unwrap();
    let ids: Vec<&str> = types.iter().filter_map(|t| t["id"].as_str()).collect();
    // Presets whose protocol is registered (`openai` is core), not those
    // that need a missing bundle (`anthropic`, `google`).
    assert!(
        ids.contains(&"preset:openrouter") && ids.contains(&"preset:ollama"),
        "{ids:?}"
    );
    assert!(
        !ids.contains(&"preset:anthropic") && !ids.contains(&"preset:google"),
        "{ids:?}"
    );
    assert!(
        ids.contains(&"protocol:openai") && ids.contains(&"protocol:acme-wire"),
        "{ids:?}"
    );
    let sign_in = types
        .iter()
        .find(|t| t["id"] == "sign-in:acme-oauth")
        .unwrap();
    assert_eq!(sign_in["auth"], "PROVIDER_TYPE_AUTH_SIGN_IN");
    assert_eq!(sign_in["oauthType"], "acme-oauth");
    assert_eq!(sign_in["suggestedProviderId"], "acme");
    // Types name the bundle that registered their protocol or flow.
    assert_eq!(sign_in["bundleId"], "test/bundle");
    let wire = types
        .iter()
        .find(|t| t["id"] == "protocol:acme-wire")
        .unwrap();
    assert_eq!(wire["bundleId"], "test/bundle");
    let core = types.iter().find(|t| t["id"] == "protocol:openai").unwrap();
    assert_eq!(core.get("bundleId"), None, "{core}");
    assert_eq!(sign_in["fields"][0]["key"], "provider_id");
    let ollama = types.iter().find(|t| t["id"] == "preset:ollama").unwrap();
    assert_eq!(ollama["auth"], "PROVIDER_TYPE_AUTH_NONE");
    assert!(
        !ollama["fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["key"] == "api_key"),
        "a local server asks for no key: {ollama}"
    );

    // Every "Add provider" form ends with the optional proxy field.
    for t in types {
        let last = t["fields"].as_array().unwrap().last().unwrap();
        assert_eq!(last["key"], "proxy", "{t}");
        assert_eq!(last["kind"], "FORM_FIELD_KIND_URL", "{t}");
        assert_eq!(last["label"], "HTTP proxy", "{t}");
        assert_ne!(last["required"], true, "{t}");
    }

    // Unknown sign-ins are refused before anything runs.
    let (status, body) = send(
        &app,
        Method::POST,
        "/v2/auth/logins",
        json!({"providerId": "acme", "oauthType": "missing"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, _) = send(&app, Method::GET, "/v2/auth/logins/nope", Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    for id in ["logins", "provider-types"] {
        let path = format!("/v2/auth/{id}");
        let (status, body) = send(&app, Method::PUT, &path, json!({"apiKey":"fixture"})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            hya_backend::app::auth::load_token_in(&env.auth, id)
                .unwrap()
                .as_deref(),
            Some("fixture")
        );
        let (status, body) = send(&app, Method::DELETE, &path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(
            hya_backend::app::auth::load_token_in(&env.auth, id)
                .unwrap()
                .is_none()
        );
    }

    // Add a provider with a key, then remove it with the key.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": "http://127.0.0.1:9/v1", "apiKey": "sk-test"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        std::fs::read_to_string(env.config.with_file_name("models.toml"))
            .unwrap()
            .contains("[providers.gw]")
    );
    let (status, body) = send(&app, Method::DELETE, "/v2/providers/gw", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["removed"], true);
    assert!(
        !std::fs::read_to_string(env.config.with_file_name("models.toml"))
            .unwrap()
            .contains("[providers.gw]")
    );
    assert_eq!(
        hya_backend::app::auth::load_token_in(&env.auth, "gw").unwrap(),
        None
    );
    let (_, body) = send(&app, Method::GET, "/v2/providers", Value::Null).await;
    assert!(
        !body["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == "gw"),
        "{body}"
    );
}

#[tokio::test]
async fn upsert_proxy_routes_discovery_shows_redacted_and_is_removable() {
    crate::common::run_isolated_subproc(
        "app_provider_control_proxy",
        "app::provider_control::upsert_proxy_routes_discovery_shows_redacted_and_is_removable",
        upsert_proxy_inner,
    )
    .await;
}

async fn upsert_proxy_inner() {
    let _lock = env_lock().await;
    let env = env("proxy", None);
    // The fake provider stands in for the proxy: it answers `GET /v1/models`
    // whatever host the absolute-form request line names, and `.invalid`
    // never resolves, so discovery can only succeed through the proxy.
    let (base_url, fake) = fake_provider().await;
    let host = base_url
        .trim_start_matches("http://")
        .trim_end_matches("/v1");
    let proxy = format!("http://user:s3cret@{host}");
    let models_toml = env.config.with_file_name("models.toml");
    let (offline, _) = hya_backend::app::offline_router(None);
    let (app, _) = app(offline).await;
    let url = "http://upstream.invalid:9/v1";

    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": url, "proxy": proxy}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["ok"], true, "{body}");
    assert_eq!(body["discovery"]["modelCount"], 2);
    assert_eq!(fake.seen.lock().unwrap().model_list_auth.len(), 1);
    let shown = body["provider"]["summary"]["proxy"].as_str().unwrap();
    assert!(
        shown.contains("***") && !shown.contains("s3cret"),
        "{shown}"
    );
    assert!(
        std::fs::read_to_string(&models_toml)
            .unwrap()
            .contains(&format!("proxy = \"{proxy}\""))
    );

    // Absent keeps it.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": url}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["ok"], true, "{body}");
    assert!(
        std::fs::read_to_string(&models_toml)
            .unwrap()
            .contains("proxy =")
    );

    // Anything but http(s) is refused and leaves the entry alone.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": url, "proxy": "socks5://127.0.0.1:1080"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_argument");
    assert!(
        std::fs::read_to_string(&models_toml)
            .unwrap()
            .contains("proxy =")
    );

    // Empty removes it, and the unreachable host is then unreachable.
    let (status, body) = send(
        &app,
        Method::PUT,
        "/v2/providers/gw",
        json!({"kind": "openai", "baseUrl": url, "proxy": ""}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["discovery"]["result"], "unavailable", "{body}");
    assert_eq!(body["provider"]["summary"]["proxy"], Value::Null);
    assert!(
        !std::fs::read_to_string(&models_toml)
            .unwrap()
            .contains("proxy")
    );
}
