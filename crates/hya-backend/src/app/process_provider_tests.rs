#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use futures::StreamExt as _;
use hya_native_v3_wire::domain::{
    Event, FinishReason, Message, MessageId, ModelRef, Part, PartId, SessionId, TokenUsage,
};
use serde_json::json;

use crate::app::installed_bundle_refresh::ActiveBundles;
use crate::app::provider_kinds::load_from_active;
use crate::bundle::{BundleSource, SourceFile, prepare::prepare_package};
use crate::provider::{
    AuthPresence, CompletionRequest, ProviderDiscoveryOutcome, ReasoningEffort,
    ReasoningReplayPolicy, RouteCredential,
};

const MOCK_PROVIDER_PY: &str = r#"
import json, os, sys, threading, time

attempts = {}
cancelled = set()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        assert os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") == "fixture-token"
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocol_version": 1,
                "plugin": {"id": "mock-prov", "version": "0.1.0", "kind": "bun"},
                "hooks": [],
                "tools": [],
                "providers": [{
                    "kind": "mock-proc",
                    "aliases": ["claude-sdk"],
                    "description": "Mock process provider",
                    "min_output_tokens": 16,
                    "prompt_cache": True,
                    "tool_images": True,
                    "reasoning_replay": "signed_current_turn",
                    "reasoning_variant_labels": ["low", "medium", "high"],
                    "supports_subscription_auth": True
                }]
            }
        })
    elif method == "shutdown":
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        break
    elif method == "provider/models":
        cred = params.get("credential")
        if cred:
            assert params["kind"] == "claude-sdk"
        hdrs = params.get("headers") or {}
        if params.get("provider_id") == "relay" and cred:
            assert params["base_url"] == "https://account.example/v1"
            assert hdrs.get("x-account") == "active" and hdrs.get("x-provider") == "current"
        if hdrs.get("x-test-mode") == "auth_required":
            send({"jsonrpc": "2.0", "id": req_id, "result": {"auth": "auth_required", "models": []}})
        elif cred is None:
            # Subscription auth mode (no API key!)
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "auth": "credentialed",
                    "models": [{
                        "id": "claude-sub-1",
                        "display_name": "Claude Sub 1",
                        "reasoning_default": "medium",
                        "reasoning_variants": ["low", "medium", "high"],
                        "context_limit": 200000,
                        "output_limit": 16384,
                        "tools": True,
                        "image_input": True,
                        "cost": {"input": 3.0, "output": 15.0, "cache_read": 0.3, "cache_write": 3.75}
                    }]
                }
            })
        elif cred.get("token") == "sk-good":
            send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "auth": "credentialed",
                    "models": [{
                        "id": "claude-api-1",
                        "display_name": "Claude API 1",
                        "context_limit": 200000,
                        "output_limit": 8192
                    }]
                }
            })
        else:
            send({"jsonrpc": "2.0", "id": req_id, "result": {"auth": "auth_rejected", "models": []}})
    elif method == "provider/stream_cancel":
        sid = params.get("stream_id")
        cancelled.add(sid)
        marker = os.environ.get("CLAUDE_CONFIG_DIR")
        if marker:
            with open(os.path.join(marker, "cancelled.txt"), "w") as f:
                f.write(sid)
    elif method == "provider/stream_start":
        sid = params["stream_id"]
        assert params["kind"] == "claude-sdk" and params["credential"]["token"] == "sk-good"
        sess = params["session"]
        msg_id = params["message"]
        model = params["model"]
        hdrs = params.get("headers") or {}
        send({"jsonrpc": "2.0", "id": req_id, "result": {"ok": True}})

        if hdrs.get("x-test-mode") == "retry429":
            n = attempts.get(model, 0) + 1
            attempts[model] = n
            if n == 1:
                send({
                    "jsonrpc": "2.0",
                    "method": "provider/stream_end",
                    "params": {
                        "stream_id": sid,
                        "error": {"kind": "http_status", "status": 429, "message": "rate limited", "retry_after_ms": 10}
                    }
                })
                continue

        if hdrs.get("x-test-mode") == "env-check":
            # Emit observed env vars to verify curated forwarding.
            info = json.dumps({
                "claude_dir": os.environ.get("CLAUDE_CONFIG_DIR"),
                "unrelated": os.environ.get("HYA_UNRELATED_SECRET")
            })
            p_id = "00000000-0000-4000-8000-000000000099"
            send({"jsonrpc": "2.0", "method": "provider/stream_event", "params": {"stream_id": sid, "events": [
                {"type": "text_start", "session": sess, "message": msg_id, "part": p_id},
                {"type": "text_delta", "session": sess, "message": msg_id, "part": p_id, "delta": info},
                {"type": "text_end", "session": sess, "message": msg_id, "part": p_id},
                {"type": "message_finished", "session": sess, "message": msg_id, "role": "assistant", "finish": "stop"}
            ]}})
            send({"jsonrpc": "2.0", "method": "provider/stream_end", "params": {"stream_id": sid, "error": None}})
            continue

        if hdrs.get("x-test-mode") == "hang-for-cancel":
            p_id = "00000000-0000-4000-8000-000000000010"
            send({"jsonrpc": "2.0", "method": "provider/stream_event", "params": {"stream_id": sid, "events": [
                {"type": "text_start", "session": sess, "message": msg_id, "part": p_id},
                {"type": "text_delta", "session": sess, "message": msg_id, "part": p_id, "delta": "partial"}
            ]}})
            continue

        r_part = "00000000-0000-4000-8000-000000000001"
        t_part = "00000000-0000-4000-8000-000000000002"
        c_part = "00000000-0000-4000-8000-000000000003"
        c_id = "00000000-0000-4000-8000-000000000004"
        send({"jsonrpc": "2.0", "method": "provider/stream_event", "params": {"stream_id": sid, "events": [
            {"type": "reasoning_start", "session": sess, "message": msg_id, "part": r_part, "reason": "thinking"},
            {"type": "reasoning_delta", "session": sess, "message": msg_id, "part": r_part, "delta": "step 1"},
            {"type": "reasoning_end", "session": sess, "message": msg_id, "part": r_part, "provider_data": {"signature": "sig-123"}},
            {"type": "text_start", "session": sess, "message": msg_id, "part": t_part},
            {"type": "text_delta", "session": sess, "message": msg_id, "part": t_part, "delta": "hello from process"},
            {"type": "text_end", "session": sess, "message": msg_id, "part": t_part},
            {"type": "tool_input_start", "session": sess, "message": msg_id, "part": c_part, "call": c_id, "name": "read"},
            {"type": "tool_input_delta", "session": sess, "message": msg_id, "part": c_part, "call": c_id, "name": "read", "delta": "{\"path\":\"README.md\"}"},
            {"type": "tool_call_requested", "session": sess, "message": msg_id, "part": c_part, "call": c_id, "name": "read", "input": {"path": "README.md"}},
            {"type": "message_finished", "session": sess, "message": msg_id, "role": "assistant", "finish": "tool_calls", "tokens": {"input": 100, "output": 25, "cache_read": 10, "cache_write": 5, "reasoning": 7}}
        ]}})
        send({"jsonrpc": "2.0", "method": "provider/stream_end", "params": {"stream_id": sid, "error": None}})
"#;

#[tokio::test]
async fn process_provider_end_to_end_discovery_streaming_retry_cancel_and_env() {
    if std::env::var_os("HYA_PROCESS_PROVIDER_TEST_DIR").is_none() {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", std::thread::current().name().unwrap()])
            .env("HYA_PROCESS_PROVIDER_TEST_DIR", dir.path())
            .env("HYA_CONFIG", dir.path().join("config.toml"))
            .env("HYA_MODELS_CONFIG", dir.path().join("models.toml"))
            .env("HOME", dir.path())
            .env("XDG_DATA_HOME", dir.path())
            .env("CLAUDE_CONFIG_DIR", dir.path())
            .env("CLAUDE_CODE_OAUTH_TOKEN", "fixture-token")
            .env("HYA_UNRELATED_SECRET", "must-not-leak")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let env_dir =
        std::path::PathBuf::from(std::env::var_os("HYA_PROCESS_PROVIDER_TEST_DIR").unwrap());
    std::fs::write(
        env_dir.join("models.toml"),
        r#"schema_version = 1
[catalog]
discover_local = false
models_dev = false
litellm = false
[providers.anthropic]
kind = "claude-sdk"
base_url = "https://api.anthropic.com/v1"
api_key = "sk-good"
models = ["claude-sub-1"]
"#,
    )
    .unwrap();
    let prepare = |id: &str, publisher: &str, namespace: &str, script: &str| {
        prepare_package(BundleSource::new(
            namespace,
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    format!(
                        r#"kind: Bundle
schema_version: 2
identity:
  id: {id}
  version: 0.1.0
  publisher: {publisher}
namespace: {namespace}
runtime:
  kind: js
  mode: process
  command: [python3, '${{BUNDLE_ROOT}}/dist/main.py']
  capabilities: [providers]
assets:
  - {{ id: main, path: dist/main.py }}
"#
                    )
                    .into_bytes(),
                ),
                SourceFile::new("dist/main.py", script.as_bytes()),
            ],
        ))
        .unwrap()
    };
    let mut prepared = prepare(
        "hya/provider-anthropic",
        "hya",
        "mock-prov",
        MOCK_PROVIDER_PY,
    );
    prepared.set_verified_trust(crate::bundle::TrustTier::Official);
    let other = prepare(
        "acme/other",
        "acme",
        "other",
        &MOCK_PROVIDER_PY
            .replace("mock-prov", "other")
            .replace("mock-proc", "other-kind")
            .replace("claude-sdk", "other-sdk")
            .replace("== \"fixture-token\"", "is None"),
    );
    let active = ActiveBundles {
        unsatisfied: Vec::new(),
        prerequisite_failures: Default::default(),
        installed: vec![prepared.clone(), other],
        profile_overrides: Default::default(),
        unreadable: Vec::new(),
        preloaded: None,
    };
    let kinds = load_from_active(&active).await.unwrap();
    assert!(kinds.protocol("mock-proc").is_some());
    // "Add provider" names the bundle that registered the kind.
    assert_eq!(kinds.source("mock-proc"), Some("hya/provider-anthropic"));
    assert!(kinds.protocol("claude-sdk").is_some());
    let pk = kinds.process_provider("claude-sdk").unwrap();
    assert_eq!(pk.kind(), "mock-proc");
    assert!(pk.supports_subscription_auth());
    assert_eq!(
        pk.protocol_facts().reasoning_replay_policy(),
        ReasoningReplayPolicy::SignedCurrentTurn
    );
    assert_eq!(
        pk.reasoning_variant_labels(),
        &["low".to_string(), "medium".to_string(), "high".to_string()]
    );

    // Preload reuse check.
    assert!(
        kinds
            .preloaded_process(&prepared.bundles()[0], None, true)
            .is_some()
    );

    // 1. Discovery without API key (subscription auth -> credentialed) via discover_raw and probe_provider.
    let sub = crate::app::config::discover_raw(
        &kinds,
        "anthropic",
        None,
        pk.protocol_facts(),
        "https://api.anthropic.com/v1",
        None,
        &BTreeMap::new(),
        None,
    )
    .await;
    match sub {
        ProviderDiscoveryOutcome::Discovered { models, auth } => {
            assert_eq!(auth, AuthPresence::Credentialed);
            assert_eq!(models.len(), 1);
            assert_eq!(models[0].id, "claude-sub-1");
            assert_eq!(models[0].context_limit, Some(200_000));
            assert_eq!(models[0].cost.unwrap().output, 15.0);
        }
        _ => panic!("expected Discovered for subscription auth"),
    }
    use crate::app::provider_control::SavedProviderKey;
    let probed = crate::app::config::probe_provider(
        "anthropic",
        "claude-sdk",
        "https://api.anthropic.com/v1",
        SavedProviderKey::Set("sk-good"),
        None,
        &kinds,
    )
    .await
    .unwrap();
    assert!(probed.ok());
    assert_eq!(probed.model_count(), 1);

    // 2. Discovery with API key + rejected + auth_required.
    let api_ok = pk
        .discover(
            "anthropic",
            Some("claude-sdk"),
            "https://api.anthropic.com/v1",
            Some(RouteCredential::new("sk-good", None)),
            &BTreeMap::new(),
            None,
        )
        .await;
    assert!(matches!(
        api_ok,
        ProviderDiscoveryOutcome::Discovered { ref models, auth: AuthPresence::Credentialed }
            if models.len() == 1 && models[0].id == "claude-api-1"
    ));
    let api_bad = pk
        .discover(
            "anthropic",
            Some("claude-sdk"),
            "https://api.anthropic.com/v1",
            Some(RouteCredential::new("sk-bad", None)),
            &BTreeMap::new(),
            None,
        )
        .await;
    assert!(matches!(api_bad, ProviderDiscoveryOutcome::AuthRejected));
    let auth_req = pk
        .discover(
            "anthropic",
            Some("claude-sdk"),
            "https://api.anthropic.com/v1",
            None,
            &BTreeMap::from([("x-test-mode".into(), "auth_required".into())]),
            None,
        )
        .await;
    assert!(matches!(auth_req, ProviderDiscoveryOutcome::AuthRequired));

    // 3. Full streaming (reasoning + text + tool call + usage) via ProviderRouter.
    let parsed = crate::app::config::parse().unwrap().unwrap();
    let router = crate::app::config::resolve(parsed, &kinds)
        .await
        .unwrap()
        .router;
    assert_eq!(
        router.reasoning_replay_policy(&ModelRef::new("anthropic/claude-sub-1")),
        ReasoningReplayPolicy::SignedCurrentTurn
    );

    let make_req = |headers: BTreeMap<String, String>| CompletionRequest {
        model: ModelRef::new("anthropic/claude-sub-1"),
        system: Some("sys".into()),
        messages: vec![Message::User {
            id: MessageId::new(),
            parts: vec![Part::Text {
                id: PartId::new(),
                text: "hi".into(),
            }],
        }],
        tools: Vec::new(),
        temperature: None,
        max_output_tokens: Some(1024),
        reasoning: Some(ReasoningEffort::High),
        headers,
        account_selector: None,
        skip_transient_retry: false,
    };

    let events: Vec<Event> = router
        .stream(
            make_req(BTreeMap::new()),
            SessionId::new(),
            MessageId::new(),
        )
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ReasoningEnd { provider_data: Some(d), .. } if d["signature"] == "sig-123"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::TextDelta { delta, .. } if delta == "hello from process"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ToolCallRequested { name, input, .. }
            if name.as_str() == "read" && input == &json!({"path": "README.md"})
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::MessageFinished {
            finish: FinishReason::ToolCalls,
            tokens: Some(TokenUsage {
                input: 100,
                output: 25,
                cache_read: 10,
                cache_write: 5,
                reasoning: 7,
                ..
            }),
            ..
        }
    )));

    // 4. Retryable pre-stream 429 succeeds on attempt 2.
    let retried: Vec<Event> = router
        .stream(
            make_req(BTreeMap::from([("x-test-mode".into(), "retry429".into())])),
            SessionId::new(),
            MessageId::new(),
        )
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(retried.iter().any(|e| matches!(
        e,
        Event::TextDelta { delta, .. } if delta == "hello from process"
    )));

    // 5. Curated env forwarding: CLAUDE_CONFIG_DIR present, HYA_UNRELATED_SECRET absent.
    let env_events: Vec<Event> = router
        .stream(
            make_req(BTreeMap::from([("x-test-mode".into(), "env-check".into())])),
            SessionId::new(),
            MessageId::new(),
        )
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let env_json: serde_json::Value = env_events
        .iter()
        .find_map(|e| match e {
            Event::TextDelta { delta, .. } => serde_json::from_str(delta).ok(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        env_json["claude_dir"].as_str(),
        Some(env_dir.to_string_lossy().as_ref())
    );
    assert!(env_json["unrelated"].is_null());

    // 6. Drop stream mid-flight sends provider/stream_cancel.
    let mut hang = router
        .stream(
            make_req(BTreeMap::from([(
                "x-test-mode".into(),
                "hang-for-cancel".into(),
            )])),
            SessionId::new(),
            MessageId::new(),
        )
        .await
        .unwrap();
    let first = hang.next().await.unwrap().unwrap();
    assert!(matches!(first, Event::TextStart { .. }));
    drop(hang);
    let cancel_file = env_dir.join("cancelled.txt");
    let mut saw_cancel = false;
    for _ in 0..40 {
        if cancel_file.is_file() {
            saw_cancel = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_cancel, "expected provider/stream_cancel on stream drop");

    // Preview with a retained key must resolve the active account just as
    // normal discovery does, including the account's endpoint and headers.
    std::fs::write(
        env_dir.join("models.toml"),
        "schema_version = 1\n[providers.relay]\nkind = 'mock-proc'\nbase_url = 'https://provider.example/v1/'\nheaders = { x-provider = 'current' }\n",
    ).unwrap();
    crate::app::auth::save_token_with_options(
        "relay",
        "sk-good",
        crate::app::auth::SaveAccountOptions {
            base_url: Some("https://account.example/v1".into()),
            headers: BTreeMap::from([("x-account".into(), "active".into())]),
            ..Default::default()
        },
    )
    .unwrap();
    for (endpoint, model) in [
        ("https://provider.example/v1", "claude-api-1"),
        ("https://other.example/v1", "claude-sub-1"),
    ] {
        let preview = crate::app::config::probe_provider(
            "relay",
            "claude-sdk",
            endpoint,
            SavedProviderKey::Keep,
            None,
            &kinds,
        )
        .await
        .unwrap();
        assert_eq!(preview.model_ids(), [model]);
    }
}

#[tokio::test]
async fn process_provider_multi_account_pre_stream_429_failover_and_bound_endpoints() {
    use crate::engine::{AgentSpec, EventBus, RuntimeRegistry, SessionEngine};
    use crate::provider::http::{ResolvedAccount, RetryConfig};
    use crate::provider::{
        ProcessProvider, Provider as _, ProviderAccountCandidate, ProviderError, ProviderRouter,
    };
    use crate::store::SessionStore;
    use crate::tool::host_runtime::{
        HookPoint, HostError, NativeHook, NativeProviderAccountSelectInput,
        NativeProviderAccountSelectOutcome, NativeProviderAttemptObservation,
    };
    use crate::tool::{PermissionPlane, PermissionPolicy};
    use futures::future::BoxFuture;
    use hya_native_v3_wire::domain::{AgentName, FinishReason, ModelRef, SessionKind};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use tokio_util::sync::CancellationToken;

    const POOL_MOCK_PY: &str = r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocol_version": 1,
            "plugin": {"id": "mock-pool-prov", "version": "0.1.0", "kind": "bun"},
            "tools": [],
            "hooks": [],
            "providers": [{
                "kind": "mock-pool-anthropic",
                "aliases": [],
                "description": "Mock Anthropic pool provider",
                "prompt_cache": True,
                "tool_images": True,
                "min_output_tokens": 1,
                "reasoning_replay": "signed_current_turn",
                "reasoning_variant_labels": ["low", "high"],
                "supports_subscription_auth": False
            }]
        }})
    elif method == "shutdown":
        send({"jsonrpc": "2.0", "id": mid, "result": {}})
        break
    elif method == "provider/stream_start":
        sid = params["stream_id"]
        sess = params["session"]
        msg_id = params["message"]
        token = (params.get("credential") or {}).get("token", "")
        base_url = params.get("base_url", "")
        hdr = (params.get("headers") or {}).get("X-Relay-Slot", "")
        send({"jsonrpc": "2.0", "id": mid, "result": {"ok": True}})
        if token == "sk-acct-1":
            send({"jsonrpc": "2.0", "method": "provider/stream_end", "params": {
                "stream_id": sid,
                "error": {
                    "kind": "http_status",
                    "status": 429,
                    "message": "rate limited sk-acct-1-raw-secret",
                    "retry_after_ms": 30000
                }
            }})
        else:
            t_part = "00000000-0000-4000-8000-000000000010"
            reply = f"OK:{token}@{base_url}|{hdr}"
            send({"jsonrpc": "2.0", "method": "provider/stream_event", "params": {"stream_id": sid, "events": [
                {"type": "text_start", "session": sess, "message": msg_id, "part": t_part},
                {"type": "text_delta", "session": sess, "message": msg_id, "part": t_part, "delta": reply},
                {"type": "text_end", "session": sess, "message": msg_id, "part": t_part},
                {"type": "message_finished", "session": sess, "message": msg_id, "role": "assistant", "finish": "stop", "tokens": {"input": 12, "output": 4}}
            ]}})
            send({"jsonrpc": "2.0", "method": "provider/stream_end", "params": {"stream_id": sid, "error": None}})
"#;

    let prepared = prepare_package(BundleSource::new(
        "mock-pool-prov",
        vec![
            SourceFile::new(
                "bundle.yaml",
                r#"kind: Bundle
schema_version: 2
identity:
  id: test/provider-pool
  version: 0.1.0
  publisher: test
namespace: mock-pool-prov
runtime:
  kind: js
  mode: process
  command: [python3, '${BUNDLE_ROOT}/dist/main.py']
  capabilities: [providers]
assets:
  - { id: main, path: dist/main.py }
"#
                .as_bytes(),
            ),
            SourceFile::new("dist/main.py", POOL_MOCK_PY.as_bytes()),
        ],
    ))
    .unwrap();
    let active = ActiveBundles {
        unsatisfied: Vec::new(),
        prerequisite_failures: Default::default(),
        installed: vec![prepared],
        profile_overrides: Default::default(),
        unreadable: Vec::new(),
        preloaded: None,
    };
    let kinds = load_from_active(&active).await.unwrap();
    let pk = kinds.process_provider("mock-pool-anthropic").unwrap();

    let candidates = vec![
        ProviderAccountCandidate {
            account_id: "1".into(),
            label: Some("acct-1".into()),
            auth_kind: "api_key".into(),
            email: None,
            base_url_host: Some("https://relay-a.example.com".into()),
            active: true,
            signed_in: true,
            expired: false,
        },
        ProviderAccountCandidate {
            account_id: "2".into(),
            label: Some("acct-2".into()),
            auth_kind: "api_key".into(),
            email: None,
            base_url_host: Some("https://relay-b.example.com".into()),
            active: false,
            signed_in: true,
            expired: false,
        },
    ];
    let cand_lister = candidates.clone();
    let resolved_selectors = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let sel_log = resolved_selectors.clone();
    let proc_provider = ProcessProvider::new(
        "anthropic",
        Arc::clone(pk),
        Some("mock-pool-anthropic"),
        "https://default.example.com/v1",
        None,
        ["claude-sonnet".to_owned()],
    )
    .with_retry(RetryConfig {
        max_attempts: 3,
        backoff_base: Duration::from_millis(5),
        backoff_max: Duration::from_millis(20),
    })
    .with_account_lister(Arc::new(move || cand_lister.clone()))
    .with_account_resolver(Arc::new(move |sel| {
        let sel_log = sel_log.clone();
        Box::pin(async move {
            sel_log.lock().unwrap().push(sel.clone());
            match sel.as_deref().unwrap_or("1") {
                "1" => Ok(ResolvedAccount {
                    account_key: "1".into(),
                    credential: Some(RouteCredential::new("sk-acct-1", None)),
                    session_headers: false,
                    base_url_override: Some("https://relay-a.example.com/v1".into()),
                    extra_headers: BTreeMap::from([("X-Relay-Slot".into(), "slot-a".into())]),
                }),
                "2" => Ok(ResolvedAccount {
                    account_key: "2".into(),
                    credential: Some(RouteCredential::new("sk-acct-2", None)),
                    session_headers: false,
                    base_url_override: Some("https://relay-b.example.com/v1".into()),
                    extra_headers: BTreeMap::from([("X-Relay-Slot".into(), "slot-b".into())]),
                }),
                other => Err(ProviderError::Http(format!("unknown {other}"))),
            }
        })
    }));

    // Verify ProcessProvider exposes its account candidates directly.
    assert_eq!(proc_provider.account_candidates().len(), 2);

    struct PoolHook {
        script: Mutex<VecDeque<NativeProviderAccountSelectOutcome>>,
        selects: Arc<Mutex<Vec<NativeProviderAccountSelectInput>>>,
        attempts: Arc<Mutex<Vec<NativeProviderAttemptObservation>>>,
    }
    impl NativeHook for PoolHook {
        fn id(&self) -> &str {
            "proc-pool-hook"
        }
        fn hook_points(&self) -> &[HookPoint] {
            &[HookPoint::ProviderSelectAccount, HookPoint::ProviderAttempt]
        }
        fn provider_select_account(
            &self,
            input: NativeProviderAccountSelectInput,
        ) -> BoxFuture<'_, Result<Option<NativeProviderAccountSelectOutcome>, HostError>> {
            self.selects.lock().unwrap().push(input);
            let next = self.script.lock().unwrap().pop_front();
            Box::pin(async move { Ok(next) })
        }
        fn provider_attempt(
            &self,
            obs: NativeProviderAttemptObservation,
        ) -> BoxFuture<'_, Result<(), HostError>> {
            self.attempts.lock().unwrap().push(obs);
            Box::pin(async { Ok(()) })
        }
    }

    let selects = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let hook = Arc::new(PoolHook {
        script: Mutex::new(VecDeque::from([
            NativeProviderAccountSelectOutcome {
                select_account: Some("1".into()),
                skip_same_account_retry: true,
                pool_exhausted: false,
            },
            NativeProviderAccountSelectOutcome {
                select_account: Some("2".into()),
                skip_same_account_retry: true,
                pool_exhausted: false,
            },
        ])),
        selects: selects.clone(),
        attempts: attempts.clone(),
    });

    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_string_lossy().into_owned();
    let store = SessionStore::connect_memory().await.unwrap();
    let project = store
        .create_project("proc-pool", std::slice::from_ref(&dir_str))
        .await
        .unwrap();
    let router = Arc::new(ProviderRouter::new().with(Arc::new(proc_provider)));
    let runtime = Arc::new(RuntimeRegistry::new(
        crate::core_kernel::kernel::tools::standard_registry(),
        Arc::new(crate::engine::AgentCatalog::new(Arc::default()).unwrap()),
    ));
    let engine = Arc::new(
        SessionEngine::new(
            store,
            router,
            runtime,
            PermissionPlane::new(PermissionPolicy::default()).0,
            EventBus::default(),
        )
        .with_hooks(hook),
    );
    let session = engine
        .create(crate::engine::CreateSession {
            parent: None,
            project: Some(project.id),
            kind: SessionKind::default(),
            agent: AgentName::new("build"),
            model: ModelRef::new("anthropic/claude-sonnet"),
            workdir: dir_str,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap();
    engine
        .admit_user_prompt(session, "hello".into())
        .await
        .unwrap();
    let agent = AgentSpec {
        name: AgentName::new("build"),
        model: ModelRef::new("anthropic/claude-sonnet"),
        workdir: dir.path().to_path_buf(),
        system_prompt: String::new(),
        reasoning: None,
    };
    assert_eq!(
        engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );

    // Account 1 failed with 429 once (skip_same_account_retry honored -> no 3x backoff!),
    // then account 2 succeeded using its own bound base_url and X-Relay-Slot header!
    assert_eq!(
        *resolved_selectors.lock().unwrap(),
        vec![Some("1".into()), Some("2".into())]
    );
    let proj = engine.read_projection(session).await.unwrap();
    let text: String = proj
        .session
        .messages
        .iter()
        .filter(|m| m.role == hya_native_v3_wire::domain::Role::Assistant)
        .flat_map(|m| m.parts.iter())
        .filter_map(|p| match p {
            hya_native_v3_wire::domain::PartProjection::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "OK:sk-acct-2@https://relay-b.example.com/v1|slot-b");

    let sels = selects.lock().unwrap();
    let obs = attempts.lock().unwrap();
    assert_eq!(sels.len(), 2);
    assert_eq!(obs.len(), 2);
    let last_err = sels[1].last_error.as_ref().unwrap();
    assert_eq!(last_err.http_status, Some(429));
    assert_eq!(last_err.retry_after_secs, Some(30));
    assert!(!last_err.message.contains("sk-acct-1-raw-secret"));
    assert_eq!(obs[0].account_id, "1");
    assert_eq!(obs[0].outcome, "error");
    assert_eq!(obs[0].attempt_id, last_err.attempt_id);
    assert_eq!(obs[1].account_id, "2");
    assert_eq!(obs[1].outcome, "ok");
    assert_ne!(obs[0].attempt_id, obs[1].attempt_id);
}

#[tokio::test]
async fn process_provider_discover_prefers_transport_error_over_auth_required() {
    use crate::provider::CatalogFailure;

    const ERROR_MOCK_PY: &str = r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocol_version": 1,
            "plugin": {"id": "mock-err-prov", "version": "0.1.0", "kind": "bun"},
            "tools": [],
            "hooks": [],
            "providers": [{
                "kind": "mock-err-proc",
                "aliases": [],
                "description": "Mock error classification provider",
                "prompt_cache": False,
                "tool_images": False,
                "min_output_tokens": 1,
                "reasoning_replay": "none",
                "reasoning_variant_labels": [],
                "supports_subscription_auth": True
            }]
        }})
    elif method == "shutdown":
        send({"jsonrpc": "2.0", "id": mid, "result": {}})
        break
    elif method == "provider/models":
        mode = (params.get("headers") or {}).get("x-test-mode", "")
        if mode == "auth_required_transport":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "transport", "message": "claude executable not found"}
            }})
        elif mode == "auth_required_timeout":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "timeout", "message": "sdk timed out"}
            }})
        elif mode == "auth_required_invalid_url":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "invalid_url", "message": "bad url"}
            }})
        elif mode == "auth_required_decode":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "decode", "message": "invalid json"}
            }})
        elif mode == "auth_required_schema":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "schema", "message": "unexpected schema"}
            }})
        elif mode == "auth_required_http_500":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "http_status", "status": 500, "message": "server error"}
            }})
        elif mode == "auth_required_http_401":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "http_status", "status": 401, "message": "unauthorized"}
            }})
        elif mode == "auth_rejected_http_403":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_rejected",
                "models": [],
                "error": {"kind": "http_status", "status": 403, "message": "forbidden"}
            }})
        else:
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": []
            }})
"#;

    let prepared = prepare_package(BundleSource::new(
        "mock-err-prov",
        vec![
            SourceFile::new(
                "bundle.yaml",
                r#"kind: Bundle
schema_version: 2
identity:
  id: test/provider-err
  version: 0.1.0
  publisher: test
namespace: mock-err-prov
runtime:
  kind: js
  mode: process
  command: [python3, '${BUNDLE_ROOT}/dist/main.py']
  capabilities: [providers]
assets:
  - { id: main, path: dist/main.py }
"#
                .as_bytes(),
            ),
            SourceFile::new("dist/main.py", ERROR_MOCK_PY.as_bytes()),
        ],
    ))
    .unwrap();
    let active = ActiveBundles {
        unsatisfied: Vec::new(),
        prerequisite_failures: Default::default(),
        installed: vec![prepared],
        profile_overrides: Default::default(),
        unreadable: Vec::new(),
        preloaded: None,
    };
    let kinds = load_from_active(&active).await.unwrap();
    let pk = kinds.process_provider("mock-err-proc").unwrap();

    let run = |mode: &str| {
        let hdrs = BTreeMap::from([("x-test-mode".into(), mode.into())]);
        async move {
            pk.discover(
                "anthropic",
                Some("mock-err-proc"),
                "https://api.anthropic.com/v1",
                Some(RouteCredential::new("sk-ant-test", None)),
                &hdrs,
                None,
            )
            .await
        }
    };

    assert!(matches!(
        run("auth_required_transport").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::Transport
        }
    ));
    assert!(matches!(
        run("auth_required_timeout").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::Timeout
        }
    ));
    assert!(matches!(
        run("auth_required_invalid_url").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::InvalidUrl
        }
    ));
    assert!(matches!(
        run("auth_required_decode").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::Decode
        }
    ));
    assert!(matches!(
        run("auth_required_schema").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::Schema
        }
    ));
    assert!(matches!(
        run("auth_required_http_500").await,
        ProviderDiscoveryOutcome::Failed {
            error: CatalogFailure::HttpStatus { status: 500 }
        }
    ));
    assert!(matches!(
        run("auth_required_http_401").await,
        ProviderDiscoveryOutcome::AuthRequired
    ));
    assert!(matches!(
        run("auth_rejected_http_403").await,
        ProviderDiscoveryOutcome::AuthRejected
    ));
    assert!(matches!(
        run("auth_required_only").await,
        ProviderDiscoveryOutcome::AuthRequired
    ));
}
