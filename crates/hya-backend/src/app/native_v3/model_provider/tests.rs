#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::{collections::BTreeMap, sync::OnceLock, time::Duration};

use crate::bundle::{BundleSource, PreparedCatalog, SourceFile};
use crate::provider::{
    OAuthCredential, OAuthError, OAuthHttpClient, OAuthLoginRequest, RetryConfig, RouteCredential,
    http::HttpProvider, oauth::OAuthHttpResponse,
};
use async_trait::async_trait;
use axum::{Router, body::Body, extract::Request, http::Response, routing::post};
use futures::StreamExt;
use hya_native_v3_wire::domain::{FinishReason, Message, ModelRef, Part, PartId};
use serde_json::{Value, json};

use super::super::tests::native_library;
use super::*;
use crate::app::provider_kinds::ProviderKinds;

fn catalog() -> &'static PreparedCatalog {
    static CATALOG: OnceLock<PreparedCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let path = std::env::current_exe()
            .unwrap()
            .ancestors()
            .map(|p| {
                p.join(format!(
                    "examples/{}test_v3_provider_peer{}",
                    std::env::consts::DLL_PREFIX,
                    std::env::consts::DLL_SUFFIX
                ))
            })
            .find(|p| p.is_file())
            .expect("Cargo must build the test peer example");
        let manifest = r#"kind: Bundle
schema_version: 2
identity: { id: test/provider-peer, version: 1.0.0, publisher: test }
runtime:
  kind: native
  abi_version: 3
  required_interfaces:
    - { interface_id: 2, min_revision: 1 }
    - { interface_id: 203, min_revision: 2 }
  optional_interfaces:
    - { interface_id: 12, min_revision: 2 }
  library: native/libprovider-peer.so
  capabilities: [providers, rewriters, tools, services]
"#;
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join(path.file_name().unwrap());
        let stripped = native_library::strip(&path, &out).is_ok();
        let lib_bytes = std::fs::read(if stripped { &out } else { &path }).unwrap();
        crate::bundle::prepare::prepare_package(BundleSource::new(
            "test-provider-peer",
            vec![
                SourceFile::new("bundle.yaml", manifest.as_bytes().to_vec()),
                SourceFile::new("native/libprovider-peer.so", lib_bytes),
            ],
        ))
        .unwrap()
    })
}

fn kinds() -> ProviderKinds {
    let bundle = &catalog().bundles()[0];
    ProviderKinds::from_bundles(BTreeMap::from([(
        bundle.identity().id.clone(),
        Arc::new(crate::app::provider_kinds::BundleKinds::load(bundle, false).unwrap()),
    )]))
    .unwrap()
}

#[tokio::test]
async fn http_route_flushes_pre_error_events_and_eof_reasoning() {
    let kinds = kinds();
    assert_eq!(
        kinds.protocol("fixture-alias").unwrap().min_output_tokens(),
        9
    );
    assert_eq!(
        kinds.protocol("fixture").unwrap().reasoning_replay_policy(),
        ReasoningReplayPolicy::SignedCurrentTurn
    );
    let app = Router::new().route(
        "/chat",
        post(|req: Request| async {
            assert_eq!(req.headers()["authorization"], "Bearer fixture-token");
            let input: Value =
                serde_json::from_slice(&axum::body::to_bytes(req.into_body(), 1024 * 1024).await.unwrap()).unwrap();
            let prefix = concat!(
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"a\"}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"b\"}\n\n",
            );
            let suffix = if input["model"] == "error" {
                "data: {\"error\":{\"message\":\"oops\"}}\n\ndata: ignored\n\n"
            } else {
                "data: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"type\":\"message\"},{\"type\":\"reasoning\",\"encrypted_content\":\"ciphertext\"}]}}\n\n"
            };
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from([prefix, suffix].concat()))
                .unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let route = HttpProvider::new(
        "fixture",
        kinds.protocol("fixture").unwrap().clone(),
        &base,
        Some(RouteCredential::new(
            "fixture-token",
            Some("fixture-account".into()),
        )),
        ["error".into(), "eof".into()],
    )
    .unwrap()
    .with_host_codec(kinds.host_codec("fixture").unwrap().clone())
    .with_session_headers(false)
    .with_retry(RetryConfig {
        max_attempts: 1,
        ..Default::default()
    });

    for model in ["error", "eof"] {
        let req = CompletionRequest {
            model: ModelRef::new(model),
            system: Some("be concise".into()),
            messages: vec![Message::User {
                id: MessageId::new(),
                parts: vec![Part::Text {
                    id: PartId::new(),
                    text: "hello".into(),
                }],
            }],
            tools: Vec::new(),
            temperature: Some(0.2),
            max_output_tokens: Some(64),
            reasoning: None,
            headers: Default::default(),
            account_selector: None,
            skip_transient_retry: false,
        };
        let mut stream = route
            .stream_batches(req, SessionId::new(), MessageId::new())
            .await
            .unwrap();
        let events = stream.next().await.unwrap().unwrap();
        let [
            Event::TextStart { part: text, .. },
            Event::TextDelta { part, delta, .. },
        ] = events.as_slice()
        else {
            panic!("unexpected text events {events:?}");
        };
        assert_eq!((text, delta.as_str()), (part, "ab"));
        let next = stream.next().await.unwrap();
        if model == "error" {
            assert!(next.unwrap_err().to_string().contains("oops"));
        } else {
            let events = next.unwrap();
            let [
                Event::TextEnd { part, .. },
                Event::ReasoningStart { part: reason, .. },
                Event::ReasoningEnd {
                    part: end,
                    provider_data: Some(value),
                    ..
                },
                Event::MessageFinished {
                    finish: FinishReason::Stop,
                    ..
                },
            ] = events.as_slice()
            else {
                panic!("unexpected EOF events {events:?}");
            };
            assert_eq!((text, reason), (part, end));
            assert_eq!(
                value,
                &json!({"type":"reasoning", "encrypted_content":"ciphertext"})
            );
        }
        assert!(stream.next().await.is_none());
    }
    server.abort();
    let _ = server.await;
}

const ACCESS_JWT: &str = "e30.eyJzdWIiOiJhY2Nlc3MifQ.sig";
const ID_JWT: &str = "e30.eyJzdWIiOiJmaXh0dXJlIiwiZW1haWwiOiJmaXh0dXJlQGV4YW1wbGUuaW52YWxpZCJ9.sig";

struct OAuthHttp {
    host_id: std::path::PathBuf,
}

#[async_trait]
impl OAuthHttpClient for OAuthHttp {
    async fn post_form(
        &self,
        url: &str,
        form: &[(String, String)],
    ) -> Result<OAuthHttpResponse, OAuthError> {
        use tokio::io::AsyncWriteExt as _;
        let body = match url {
            "https://example.invalid/probe" => {
                let host_id = std::fs::read_to_string(&self.host_id).unwrap();
                assert_eq!(
                    form,
                    &[
                        ("client_id".into(), "previous-client".into()),
                        ("host_id".into(), host_id),
                    ]
                );
                let mut cb = tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, 1455))
                    .await
                    .unwrap();
                cb.write_all(b"GET /auth/callback?state=fixture-state&code=fixture-code&client_id=issued-client&scope=openid+email HTTP/1.1\r\n\r\n")
                    .await
                    .unwrap();
                json!({})
            }
            "https://example.invalid/token" if form == [("code".into(), "fixture-code".into())] => {
                json!({"access_token": ACCESS_JWT, "refresh_token": "refresh", "id_token": ID_JWT})
            }
            "https://example.invalid/token" => {
                assert_eq!(
                    form,
                    &[
                        ("client_id".into(), "issued-client".into()),
                        ("refresh_token".into(), "refresh".into()),
                    ]
                );
                json!({"access_token": ACCESS_JWT})
            }
            _ => panic!("unexpected OAuth request to {url}"),
        };
        Ok(OAuthHttpResponse {
            status: 200,
            body: body.to_string(),
        })
    }
    async fn post_json(&self, _: &str, _: &Value) -> Result<OAuthHttpResponse, OAuthError> {
        panic!("fixture OAuth uses form requests")
    }
}

#[tokio::test]
async fn oauth_control_resolves_scoped_tokens_and_returns_host_credential() {
    let root = tempfile::tempdir().unwrap();
    let mut env = crate::app::test_env::EnvGuard::new();
    env.set("HYA_HOME", root.path());
    let kinds = kinds();
    let flow = kinds.auth_flow("fixture-oauth").unwrap();
    assert!(flow.supports_loopback());
    assert!(flow.requires_loopback());
    let host_id = root.path().join("data/oauth-host-id");
    let http = Arc::new(OAuthHttp {
        host_id: host_id.clone(),
    });
    let req = OAuthLoginRequest {
        client_id: Some("previous-client".into()),
        login_hint: None,
        id_token_hint: None,
        loopback: false,
        browser: Some(false),
        timeout: Duration::from_secs(5),
        interaction: std::sync::Arc::new(crate::provider::login::TerminalLoginInteraction),
    };
    let cred: OAuthCredential = flow.login(req, http.clone()).await.unwrap();
    assert_eq!(cred.access_token, ACCESS_JWT);
    assert_eq!(cred.refresh_token, "refresh");
    assert_eq!(cred.client_id.as_deref(), Some("issued-client"));
    std::fs::remove_file(&host_id).unwrap();
    assert_eq!(flow.refresh(&cred, http).await.unwrap(), cred);
    assert!(!host_id.exists());
}

fn test_authority(purpose: Purpose) -> Authority<'static> {
    Authority {
        purpose,
        has_bearer: true,
        account_id: Some("fixture-account"),
        gateway_partition: false,
    }
}

fn concat_slices(slices: &[Bytes]) -> Vec<u8> {
    let mut out = Vec::with_capacity(slices.iter().map(Bytes::len).sum());
    for s in slices {
        out.extend_from_slice(s);
    }
    out
}

#[tokio::test]
async fn long_multi_turn_and_640_short_messages_encode_and_compact_beyond_64k_envelope() {
    use hya_native_v3_wire::domain::{TokenUsage, ToolCallId, ToolPartState};
    use prost::Message as _;

    let kinds = kinds();
    let codec = kinds.host_codec("fixture").unwrap().clone();
    let mut encoder = codec.encoder();
    let compat = ModelCompat::default();
    let system = "s".repeat(3000);

    // 1. 60 turns = 120 messages, each with ~940 B sub-1-KiB text/reasoning parts plus tool calls
    // (total inline text > 150 KiB before per-packet spilling).
    let turns = 60usize;
    let mut messages = Vec::with_capacity(turns * 2);
    let mut expected_text_bytes = 0usize;
    for t in 0..turns {
        let user_text = format!("user-turn-{t:03}-{}", "u".repeat(925));
        assert!(user_text.len() <= 1024);
        expected_text_bytes += user_text.len();
        messages.push(Message::User {
            id: MessageId::new(),
            parts: vec![Part::Text {
                id: PartId::new(),
                text: user_text,
            }],
        });

        let reasoning_text = format!("reason-turn-{t:03}-{}", "r".repeat(920));
        let assistant_text = format!("asst-turn-{t:03}-{}", "a".repeat(925));
        assert!(reasoning_text.len() <= 1024 && assistant_text.len() <= 1024);
        expected_text_bytes += reasoning_text.len() + assistant_text.len();
        messages.push(Message::Assistant {
            id: MessageId::new(),
            agent: "build".into(),
            model: ModelRef::new("fixture/model"),
            parts: vec![
                Part::Reasoning {
                    id: PartId::new(),
                    text: reasoning_text,
                    provider_data: None,
                },
                Part::Tool {
                    id: PartId::new(),
                    call_id: ToolCallId::new(),
                    name: "read".into(),
                    state: ToolPartState::Completed {
                        input: json!({ "path": format!("src/file_{t}.rs") }),
                        output: json!({ "ok": true, "turn": t }),
                        time_ms: 4,
                    },
                    provider_data: None,
                },
                Part::Text {
                    id: PartId::new(),
                    text: assistant_text,
                },
            ],
            last_step_start: Some(0),
            last_round: None,
            finish: Some(FinishReason::Stop),
            tokens: Some(TokenUsage {
                input: 100,
                output: 50,
                ..Default::default()
            }),
        });
    }

    let encoded = encoder
        .encode(EncodeInput {
            model: &ModelRef::new("fixture-model"),
            base_url: "http://127.0.0.1:9999",
            authority: test_authority(Purpose::Completion),
            compat: &compat,
            system: Some(&system),
            messages: &messages,
            unchanged_messages: 0,
            tools: &[],
            tool_revision: None,
            output_limit: Some(4096),
            max_output_tokens: Some(256),
            temperature: None,
            reasoning: None,
            images: false,
            prompt_cache: true,
            session: Some(SessionId::new()),
        })
        .await
        .expect("60-turn history must encode without hitting RPC envelope limit");
    let body: Value = serde_json::from_slice(&concat_slices(&encoded.slices)).unwrap();
    let wire_msgs = body["messages"].as_array().unwrap();
    assert!(
        wire_msgs.len() > messages.len(),
        "expected system + 120 history messages + tool results, got {}",
        wire_msgs.len()
    );
    assert_eq!(wire_msgs[0]["content"].as_str(), Some(system.as_str()));
    assert!(
        wire_msgs.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .starts_with("asst-turn-059-")
    );

    let compact = codec
        .compact_request(EncodeInput {
            model: &ModelRef::new("fixture-model"),
            base_url: "http://127.0.0.1:9999",
            authority: test_authority(Purpose::Compaction),
            compat: &compat,
            system: Some(&system),
            messages: &messages,
            unchanged_messages: 0,
            tools: &[],
            tool_revision: None,
            output_limit: Some(4096),
            max_output_tokens: None,
            temperature: None,
            reasoning: None,
            images: false,
            prompt_cache: false,
            session: Some(SessionId::new()),
        })
        .await
        .expect("60-turn compact_request must succeed without hitting RPC envelope limit")
        .expect("fixture supports compact_request");
    let compact_body: Value = serde_json::from_slice(&concat_slices(&compact.slices)).unwrap();
    assert_eq!(
        compact_body["messages"].as_u64(),
        Some(messages.len() as u64)
    );
    assert_eq!(
        compact_body["system_len"].as_u64(),
        Some(system.len() as u64)
    );
    assert_eq!(
        compact_body["text_bytes"].as_u64(),
        Some(expected_text_bytes as u64)
    );

    // 2. 640 short messages so per-message protobuf metadata alone exceeds HOST_MESSAGE_BYTES (64 KiB).
    let total_messages = 640usize;
    let mut short_messages = Vec::with_capacity(total_messages);
    let mut short_text_bytes = 0usize;
    for i in 0..total_messages {
        let text = format!("m{i:03}");
        short_text_bytes += text.len();
        if i % 2 == 0 {
            short_messages.push(Message::User {
                id: MessageId::new(),
                parts: vec![Part::Text {
                    id: PartId::new(),
                    text,
                }],
            });
        } else {
            short_messages.push(Message::Assistant {
                id: MessageId::new(),
                agent: "build".into(),
                model: ModelRef::new("fixture/model"),
                parts: vec![Part::Text {
                    id: PartId::new(),
                    text,
                }],
                last_step_start: Some(0),
                last_round: None,
                finish: Some(FinishReason::Stop),
                tokens: Some(TokenUsage {
                    input: 10,
                    output: 5,
                    cache_read: 2,
                    cache_write: 1,
                    reasoning: 0,
                    reasoning_unknown: false,
                }),
            });
        }
    }

    let mut probe = Packet::new(p::EncodeRequest::default());
    let mut probe_compact = Packet::new(p::CompactEncodeRequest::default());
    let mut zero_budget = 0usize;
    for (idx, m) in short_messages.iter().enumerate() {
        let wm = encode_v3_message_with_budget(&mut probe, m, &mut zero_budget).unwrap();
        probe.message.segments.push(p::EncodeSegment {
            kind: p::SegmentKind::History as i32,
            revision: idx as u64,
            content: Some(p::encode_segment::Content::Messages(p::MessageSegment {
                messages: vec![wm],
            })),
        });
        let cm = encode_v3_message_with_budget(&mut probe_compact, m, &mut zero_budget).unwrap();
        probe_compact.message.messages.push(cm);
    }
    assert!(
        probe.message.encoded_len() > crate::tool_loader::HOST_MESSAGE_BYTES,
        "expected metadata-only EncodeRequest to exceed 64 KiB, got {} bytes",
        probe.message.encoded_len()
    );
    assert!(
        probe_compact.message.encoded_len() > crate::tool_loader::HOST_MESSAGE_BYTES,
        "expected metadata-only CompactEncodeRequest to exceed 64 KiB, got {} bytes",
        probe_compact.message.encoded_len()
    );

    let encoded = encoder
        .encode(EncodeInput {
            model: &ModelRef::new("fixture-model"),
            base_url: "http://127.0.0.1:9999",
            authority: test_authority(Purpose::Completion),
            compat: &compat,
            system: None,
            messages: &short_messages,
            unchanged_messages: 0,
            tools: &[],
            tool_revision: None,
            output_limit: Some(4096),
            max_output_tokens: Some(64),
            temperature: None,
            reasoning: None,
            images: false,
            prompt_cache: false,
            session: Some(SessionId::new()),
        })
        .await
        .expect("640-message history exceeding 64 KiB metadata must encode cleanly");
    let body: Value = serde_json::from_slice(&concat_slices(&encoded.slices)).unwrap();
    assert_eq!(body["messages"].as_array().unwrap().len(), total_messages);

    let compact = codec
        .compact_request(EncodeInput {
            model: &ModelRef::new("fixture-model"),
            base_url: "http://127.0.0.1:9999",
            authority: test_authority(Purpose::Compaction),
            compat: &compat,
            system: None,
            messages: &short_messages,
            unchanged_messages: 0,
            tools: &[],
            tool_revision: None,
            output_limit: Some(4096),
            max_output_tokens: None,
            temperature: None,
            reasoning: None,
            images: false,
            prompt_cache: false,
            session: Some(SessionId::new()),
        })
        .await
        .expect("640-message compact_request exceeding 64 KiB metadata must succeed")
        .expect("fixture supports compact_request");
    let compact_body: Value = serde_json::from_slice(&concat_slices(&compact.slices)).unwrap();
    assert_eq!(
        compact_body["messages"].as_u64(),
        Some(total_messages as u64)
    );
    assert_eq!(
        compact_body["text_bytes"].as_u64(),
        Some(short_text_bytes as u64)
    );
}

#[tokio::test]
async fn oversized_rpc_envelope_reports_explicit_non_leaking_diagnostics() {
    use crate::tool_loader::{HOST_MESSAGE_BYTES, Reply};
    use hya_native_v3_wire::domain::ToolSchema;
    use hya_native_v3_wire::ffi::{ENCODING_PROTOBUF, STATUS_OK, STATUS_RESOURCE_EXHAUSTED};

    let kinds = kinds();
    let codec = kinds.host_codec("fixture").unwrap().clone();
    let mut encoder = codec.encoder();
    let compat = ModelCompat::default();
    let secret = "SECRET_SENTINEL_DO_NOT_LEAK_178";

    // Build tool schemas whose inline protobuf descriptions exceed PROVIDER_PROTOCOL_MESSAGE_BYTES (4 MiB).
    let desc_chunk = format!("{secret}:{}", "x".repeat(256 * 1024));
    let tools: Vec<ToolSchema> = (0..18)
        .map(|i| ToolSchema {
            name: format!("tool_{i}").into(),
            description: desc_chunk.clone(),
            input_schema: json!({"type": "object"}),
            output_schema: None,
        })
        .collect();
    let messages = vec![Message::User {
        id: MessageId::new(),
        parts: vec![Part::Text {
            id: PartId::new(),
            text: format!("prompt containing {secret}"),
        }],
    }];
    let err = encoder
        .encode(EncodeInput {
            model: &ModelRef::new("fixture-model"),
            base_url: "http://127.0.0.1:9999",
            authority: test_authority(Purpose::Completion),
            compat: &compat,
            system: Some(secret),
            messages: &messages,
            unchanged_messages: 0,
            tools: &tools,
            tool_revision: None,
            output_limit: Some(4096),
            max_output_tokens: Some(64),
            temperature: None,
            reasoning: None,
            images: false,
            prompt_cache: false,
            session: Some(SessionId::new()),
        })
        .await
        .err()
        .expect("request exceeding PROVIDER_PROTOCOL_MESSAGE_BYTES must fail");

    assert!(
        matches!(err, ProviderError::Encode(_)),
        "encode-path overflow must not be mislabeled as ProviderError::Decode: {err:?}"
    );
    let rendered = err.to_string();
    assert!(
        rendered.starts_with("encode: "),
        "unexpected prefix: {rendered}"
    );
    assert!(rendered.contains("request"), "missing phase: {rendered}");
    assert!(
        rendered.contains("hya.native.v3.provider.Protocol.encode"),
        "missing method name: {rendered}"
    );
    assert!(
        rendered.contains("interface 201, method 1"),
        "missing interface/method IDs: {rendered}"
    );
    assert!(
        rendered.contains(&format!("{} bytes", PROVIDER_PROTOCOL_MESSAGE_BYTES)),
        "missing byte limit: {rendered}"
    );
    assert!(
        !rendered.contains(secret),
        "error message leaked prompt/tool content: {rendered}"
    );

    // Reply-side overflow diagnostic on a normal 64 KiB RPC must report reply phase, method,
    // measured byte size, and limit without leaking payload bytes.
    let mut oversized_reply = vec![b'z'; HOST_MESSAGE_BYTES + 128];
    oversized_reply[..secret.len()].copy_from_slice(secret.as_bytes());
    let measured = oversized_reply.len();
    let reply_err = Peer::decode_reply_raw(
        ENCODING_PROTOBUF,
        protocol::DECODE_READ,
        Reply::new(STATUS_OK, oversized_reply),
    )
    .expect_err("reply exceeding HOST_MESSAGE_BYTES must fail");
    assert_eq!(reply_err.code, STATUS_RESOURCE_EXHAUSTED);
    let reply_rendered = reply_err.to_string();
    assert!(
        reply_rendered.contains("reply"),
        "missing reply phase: {reply_rendered}"
    );
    assert!(
        reply_rendered.contains("hya.native.v3.provider.Protocol.decode_read"),
        "missing method name: {reply_rendered}"
    );
    assert!(
        reply_rendered.contains("interface 201, method 3"),
        "missing interface/method IDs: {reply_rendered}"
    );
    assert!(
        reply_rendered.contains(&format!("{measured} bytes > {HOST_MESSAGE_BYTES} bytes")),
        "missing measured size and limit: {reply_rendered}"
    );
    assert!(
        !reply_rendered.contains(secret),
        "reply error leaked payload content: {reply_rendered}"
    );

    // Peer-returned STATUS_RESOURCE_EXHAUSTED error replies must discard untrusted peer
    // message/detail text so prompt or tool excerpts cannot leak, while naming the RPC target
    // and phase and distinguishing peer rejection from locally measured overflow (no byte counts).
    let peer_overflow_reply = Reply::from(Err(hya_native_v3_wire::rpc::CallError {
        code: STATUS_RESOURCE_EXHAUSTED,
        message: format!("peer tool schema excerpt: {secret}"),
        detail: format!("raw detail {secret}").into_bytes(),
    }));
    let peer_err = Peer::decode_reply_raw(ENCODING_PROTOBUF, protocol::ENCODE, peer_overflow_reply)
        .expect_err("peer-returned STATUS_RESOURCE_EXHAUSTED must fail");
    assert_eq!(peer_err.code, STATUS_RESOURCE_EXHAUSTED);
    assert!(
        peer_err.detail.is_empty(),
        "peer status 8 detail must be discarded"
    );
    let peer_rendered = encode_err(rpc_error(peer_err)).to_string();
    assert!(
        peer_rendered.contains("reply"),
        "missing reply phase: {peer_rendered}"
    );
    assert!(
        peer_rendered.contains("hya.native.v3.provider.Protocol.encode"),
        "missing method name: {peer_rendered}"
    );
    assert!(
        peer_rendered.contains("interface 201, method 1"),
        "missing interface/method IDs: {peer_rendered}"
    );
    assert!(
        peer_rendered.contains("rejected by peer") && peer_rendered.contains("resource exhausted"),
        "must distinguish peer rejection from locally measured overflow: {peer_rendered}"
    );
    assert!(
        !peer_rendered.contains("bytes"),
        "peer rejection must not fabricate locally measured byte counts: {peer_rendered}"
    );
    assert!(
        !peer_rendered.contains(secret),
        "peer status 8 error leaked untrusted message/detail: {peer_rendered}"
    );

    // Bare STATUS_RESOURCE_EXHAUSTED without a message should still render cleanly.
    let bare = rpc_error(STATUS_RESOURCE_EXHAUSTED.into()).to_string();
    assert!(
        bare.contains("resource exhausted") && !bare.ends_with(": "),
        "unexpected bare status formatting: {bare}"
    );
}

// The deadline passes while the bundle formats; its successful reply still counts.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn post_write_normalizer_reply_after_the_deadline_is_kept() {
    use crate::tool::post_write::PostWriteNormalizer;
    let loaded = Arc::new(
        crate::app::native_v3::load_raw(
            &catalog().bundles()[0],
            false,
            &Arc::new(Flows::default()),
            &Arc::new(OnceLock::new()),
        )
        .unwrap(),
    );
    let normalizer = crate::app::native_v3::rewrite::Normalizer {
        peer: Peer::new(&loaded),
        handle: 4,
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("late.txt");
    std::fs::write(&file, "raw").unwrap();
    let _deadline = crate::tool::deadline::install_scoped(Duration::from_millis(200));
    let out = normalizer.normalize(dir.path(), &file).await;
    loaded.shutdown().await;
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "normalized");
    assert!(out.modified);
    assert_eq!(
        out.warnings,
        [
            "late formatter",
            "post-write normalizer exceeded its deadline"
        ]
    );
}
