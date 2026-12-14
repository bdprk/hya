//! Domain value contracts, context/token accounting, bundle API templates, handles, panic, and codec.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll, Waker};

use hya_native_v3_wire::domain::bundle::{
    ApiMethod, ApiPathTemplate, ApiScope, split_request_path,
};
use hya_native_v3_wire::domain::context::{
    COMPACT_CONTEXT_MARKER, GOOGLE_TEXT_SIGNATURE_TYPE, GOOGLE_THOUGHT_TYPE, ReasoningReplayPolicy,
    bare_model_id, current_turn_start, is_harness_transient_notice_text, marker_criteria,
    same_model_id, without_marker_criteria,
};
use hya_native_v3_wire::domain::context_tokens::{
    TokenAccounting, TokenAccountingMode, TokenSource,
};
use hya_native_v3_wire::domain::title::is_default_or_fallback_title;
use hya_native_v3_wire::domain::{
    Action, CompactionStrategy, Event, FinishCause, FinishReason, Message, MessageId, ModelRef,
    Part, PartId, PermissionError, Resource, Role, SessionId, TodoItem, TodoStatus, TokenUsage,
    ToolCallId, ToolPartState,
};
use hya_native_v3_wire::handles::HandleTable;
use hya_native_v3_wire::panic::contain_future;
use serde_json::json;

#[test]
fn context_replay_policies_and_marker_criteria() {
    assert_eq!(bare_model_id(&ModelRef::new("openai/gpt-5#high")), "gpt-5");
    assert!(same_model_id(
        &ModelRef::new("anthropic/claude-4#max"),
        &ModelRef::new("claude-4")
    ));

    let user = |text: &str| Message::User {
        id: MessageId::new(),
        parts: vec![Part::Text {
            id: PartId::new(),
            text: text.into(),
        }],
    };
    let msgs = vec![
        user("real prompt"),
        user("[hya] Goal checkpoint: keep going"),
        user("HEADLESS RUN — TIME: 5m left"),
    ];
    assert!(is_harness_transient_notice_text("[hya] Goal checkpoint: x"));
    assert_eq!(current_turn_start(&msgs), Some(0));

    let google_thought = Part::Reasoning {
        id: PartId::new(),
        text: "t".into(),
        provider_data: Some(json!({"type": GOOGLE_THOUGHT_TYPE})),
    };
    let google_sig = Part::Reasoning {
        id: PartId::new(),
        text: String::new(),
        provider_data: Some(
            json!({"type": GOOGLE_TEXT_SIGNATURE_TYPE, "thought_signature": "abc"}),
        ),
    };
    let google_empty = Part::Reasoning {
        id: PartId::new(),
        text: String::new(),
        provider_data: Some(json!({"type": GOOGLE_TEXT_SIGNATURE_TYPE, "thought_signature": ""})),
    };
    assert!(ReasoningReplayPolicy::GoogleThought.replays(Some(0), 1, &google_thought));
    assert!(ReasoningReplayPolicy::GoogleThought.replays(Some(0), 1, &google_sig));
    assert!(!ReasoningReplayPolicy::GoogleThought.replays(Some(0), 1, &google_empty));
    assert!(!ReasoningReplayPolicy::GoogleThought.expands_next_prompt());
    assert!(ReasoningReplayPolicy::ProviderData.expands_next_prompt());

    let todos = vec![TodoItem {
        id: "1".into(),
        content: "done".into(),
        status: TodoStatus::Completed,
    }];
    let body = format!("Summary text\n\n{}", marker_criteria(&todos));
    assert_eq!(without_marker_criteria(&body), "Summary text");
    let empty_body = format!("Summary text\n\n{}", marker_criteria(&[]));
    assert_eq!(without_marker_criteria(&empty_body), "Summary text");
}

#[test]
fn provider_anchor_ignores_usage_before_the_latest_compaction() {
    let id = uuid::Uuid::from_u128;
    let marker = |n| Message::System {
        id: MessageId::from_uuid(id(n)),
        content: format!("{COMPACT_CONTEXT_MARKER}summary"),
    };
    let text = |n| Part::Text {
        id: PartId::from_uuid(id(n)),
        text: "kept answer".into(),
    };
    let mut msgs = [
        marker(1),
        marker(4),
        Message::Assistant {
            id: MessageId::from_uuid(id(2)),
            agent: "a".into(),
            model: "m".into(),
            parts: vec![text(3)],
            finish: None,
            tokens: Some(TokenUsage {
                input: 8_500,
                ..TokenUsage::default()
            }),
            last_round: None,
            last_step_start: None,
        },
    ];
    let acc = TokenAccounting::new(TokenAccountingMode::Provider);
    assert_eq!(acc.tokens_in_use(&msgs[2..], true).tokens, 8_500);
    let count = acc.tokens_in_use(&msgs, true);
    assert_eq!(count.source, TokenSource::Estimate);
    assert_eq!(count.tokens, acc.estimate(&msgs));

    if let Message::Assistant {
        parts, last_round, ..
    } = &mut msgs[2]
    {
        parts.push(text(5));
        assert!(last_round.is_none());
    }
    assert_eq!(acc.tokens_in_use(&msgs, true).source, TokenSource::Estimate);

    if let Message::Assistant { last_round, .. } = &mut msgs[2] {
        *last_round = Some(TokenUsage {
            input: 5_000,
            ..TokenUsage::default()
        });
    }
    let count = acc.tokens_in_use(&msgs, true);
    assert_eq!(count.source, TokenSource::Provider);
    assert_eq!(count.tokens, 5_000);
}

#[test]
fn encrypted_reasoning_counts_the_measured_total_once_and_keeps_metadata() {
    use TokenAccountingMode::{Auto, Estimate};
    let estimate = |mode, usage, size, summary| {
        let item = || Part::Reasoning {
            id: PartId::new(),
            text: String::new(),
            provider_data: Some(json!({
                "type": "reasoning",
                "encrypted_content": "Ab42".repeat(size),
                "summary": summary,
            })),
        };
        let msg = Message::Assistant {
            id: MessageId::new(),
            agent: "a".into(),
            model: "m".into(),
            parts: vec![item(), item()],
            tokens: usage,
            last_round: None,
            last_step_start: Some(1),
            finish: None,
        };
        TokenAccounting::new(mode)
            .estimate_with_reasoning_policy(&[msg], ReasoningReplayPolicy::ProviderData)
    };
    let usage = |reasoning, reasoning_unknown| {
        Some(TokenUsage {
            output: 700,
            reasoning,
            reasoning_unknown,
            ..TokenUsage::default()
        })
    };
    let known = usage(500, false);
    let measured = estimate(Auto, known, 1_000, "");
    assert_eq!(measured, estimate(Auto, known, 2_000, ""));
    assert_eq!(measured + 100, estimate(Auto, usage(600, false), 1_000, ""));
    assert!(estimate(Auto, known, 1_000, "visible summary") > measured);

    let raw = estimate(Estimate, known, 1_000, "");
    assert!(raw > measured);
    for missing in [None, usage(0, false), usage(500, true)] {
        assert_eq!(raw, estimate(Auto, missing, 1_000, ""));
    }
}

#[test]
fn context_tokens_images_and_usage_estimation() {
    let acc = TokenAccounting::default();
    let img_output = json!({"output": "read ok", "attachments": [{"mime": "image/png", "url": "data:image/png;base64,AAAA"}]});
    let pdf_output = json!({"output": "read ok", "attachments": [{"mime": "application/pdf", "url": "data:application/pdf;base64,AAAA"}]});
    let tool_part = |output| Part::Tool {
        id: PartId::new(),
        call_id: ToolCallId::new(),
        name: "read".into(),
        state: ToolPartState::Completed {
            input: json!({}),
            output,
            time_ms: 1,
        },
        provider_data: None,
    };
    let asst = |parts, last_step_start| Message::Assistant {
        id: MessageId::new(),
        agent: "a".into(),
        model: "m".into(),
        parts,
        finish: None,
        tokens: None,
        last_round: None,
        last_step_start: Some(last_step_start),
    };

    let with_img = acc.estimate(&[asst(vec![tool_part(img_output.clone())], 0)]);
    let with_pdf = acc.estimate(&[asst(vec![tool_part(pdf_output)], 0)]);
    assert!(
        with_img >= 5_000 && with_pdf < 500,
        "img={with_img} pdf={with_pdf}"
    );

    // Image only counts in the latest step, not earlier steps.
    let older_step = acc.estimate(&[asst(
        vec![
            tool_part(img_output),
            Part::Text {
                id: PartId::new(),
                text: "next".into(),
            },
        ],
        1,
    )]);
    assert!(older_step < 500, "older_step={older_step}");
}

#[test]
fn event_decode_contracts_and_round_trips() {
    let session = SessionId::new();
    let msg = MessageId::new();
    for s in [
        CompactionStrategy::Native,
        CompactionStrategy::LocalSummarizer,
        CompactionStrategy::SnapCompact,
        CompactionStrategy::Handoff,
        CompactionStrategy::Rewrite,
    ] {
        let j = serde_json::to_string(&s).unwrap();
        assert_eq!(serde_json::from_str::<CompactionStrategy>(&j).unwrap(), s);
    }
    let finished = Event::MessageFinished {
        session,
        message: msg,
        role: Role::Assistant,
        finish: FinishReason::Cancelled,
        tokens: None,
        cause: Some(FinishCause::UserCancel),
    };
    let v = serde_json::to_value(&finished).unwrap();
    assert_eq!(v["cause"], "user_cancel");
    assert_eq!(serde_json::from_value::<Event>(v).unwrap(), finished);
    let plain_fin = Event::MessageFinished {
        session,
        message: msg,
        role: Role::Assistant,
        finish: FinishReason::Stop,
        tokens: None,
        cause: None,
    };
    assert!(
        serde_json::to_value(&plain_fin)
            .unwrap()
            .get("cause")
            .is_none()
    );

    // Legacy TokenUsage defaults reasoning_unknown = false; unknown/retired event tags fail decode.
    let leg_usage: TokenUsage =
        serde_json::from_value(json!({"prompt": 10, "completion": 5})).unwrap();
    assert_eq!(
        (
            leg_usage.input,
            leg_usage.output,
            leg_usage.reasoning_unknown
        ),
        (10, 5, false)
    );
    assert!(
        serde_json::from_value::<Event>(
            json!({"type": "unknown_future_event", "session": session})
        )
        .is_err()
    );

    let ext = Event::Extension {
        session,
        bundle: "acme/b".into(),
        kind: "k".into(),
        payload: json!({"x": 1}),
    };
    let ext_val = serde_json::to_value(&ext).unwrap();
    assert_eq!(ext_val["type"], "extension");
    assert_eq!(ext.session(), Some(session));
}

#[test]
fn bundle_api_templates_overlap_and_request_paths() {
    for m in ApiMethod::ALL {
        assert_eq!(ApiMethod::parse(m.as_str()), Some(m));
    }
    for s in [ApiScope::Session, ApiScope::Global] {
        assert_eq!(ApiScope::parse(s.as_str()), Some(s));
    }

    let t1 = ApiPathTemplate::parse("/items/{id}/sub").unwrap();
    let t2 = ApiPathTemplate::parse("/items/{other}/sub").unwrap();
    let t3 = ApiPathTemplate::parse("/items/fixed/other").unwrap();
    assert!(t1.overlaps(&t2));
    assert!(!t1.overlaps(&t3));
    let segs = split_request_path("/items/a%2Fb/sub").unwrap();
    assert_eq!(
        t1.match_segments(&segs)
            .unwrap()
            .get("id")
            .map(String::as_str),
        Some("a/b")
    );

    for bad in [
        "",
        "no-slash",
        "/",
        "/a//b",
        "/a/",
        "/../x",
        "/a{b}",
        "/{id}/{id}",
        "/{1bad}",
    ] {
        assert!(ApiPathTemplate::parse(bad).is_err(), "{bad}");
    }
    for bad in ["no-slash", "/a?q=1", "/a#f", "/%ZZ", "/%FF"] {
        assert!(split_request_path(bad).is_err(), "{bad}");
    }
}

#[test]
fn tool_error_custom_action_and_default_title() {
    for name in ["lsp", "subagent"] {
        let a = Action::custom(name);
        assert_eq!(serde_json::to_value(&a).unwrap(), json!(name));
        assert_eq!(serde_json::from_value::<Action>(json!(name)).unwrap(), a);
        assert_eq!(a.as_str(), name);
    }
    assert_eq!(Action::custom("READ"), Action::Read);
    assert!(serde_json::from_value::<Action>(json!("")).is_err());
    let denied = PermissionError::Denied {
        action: Action::custom("lsp"),
        resource: Resource::Path("a.rs".into()),
        reason: None,
        feedback: Some("no".into()),
    };
    assert_eq!(
        denied.to_string(),
        "permission denied: Custom(\"lsp\") on Path(\"a.rs\") — user says: no"
    );
    let denied = PermissionError::Denied {
        action: Action::Bash,
        resource: Resource::Command("rm -rf build".into()),
        reason: Some("blocked by deny rule Bash(rm -rf *)".into()),
        feedback: None,
    };
    assert_eq!(
        denied.to_string(),
        r#"permission denied: Bash on Command("rm -rf build") — blocked by deny rule Bash(rm -rf *)"#
    );
    assert!(is_default_or_fallback_title(
        "Untitled Session_2023-11-14-22-13"
    ));
    assert!(!is_default_or_fallback_title("Custom title"));
}

#[test]
fn handles_and_panic_containment() {
    let table = HandleTable::new(17);
    let value = Arc::new(42);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut last = 0;
                for _ in 0..250 {
                    let ids: Vec<_> = (0..16)
                        .map(|_| {
                            let id = table.insert(Arc::clone(&value)).unwrap();
                            assert_eq!(id.bundle_generation, 17);
                            assert!(id.handle_id > last);
                            last = id.handle_id;
                            last
                        })
                        .collect();
                    let borrowed = table.get(last).unwrap();
                    assert_eq!(table.release(&ids), ids.len());
                    assert_eq!(table.release(&ids), 0);
                    assert_eq!(*borrowed, 42);
                }
            });
        }
    });
    assert_eq!((table.reclaim(), Arc::strong_count(&value)), (0, 1));

    struct BadDrop;
    impl Future for BadDrop {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }
    impl Drop for BadDrop {
        fn drop(&mut self) {
            panic!("future destructor");
        }
    }
    let mut call = std::pin::pin!(contain_future("acme/test", BadDrop));
    let mut cx = TaskContext::from_waker(Waker::noop());
    assert_eq!(
        call.as_mut().poll(&mut cx),
        Poll::Ready(Err("panic in bundle acme/test: future destructor".into()))
    );
}

#[cfg(feature = "bundle-runtime")]
#[test]
fn codec_event_and_message_round_trips() {
    use hya_native_v3_wire::bundle_runtime::AttachmentData;
    use hya_native_v3_wire::conversion::{
        decode_envelope, decode_message, encode_envelope, encode_message,
    };
    use hya_native_v3_wire::domain::{Envelope, EventSeq, FileChange, FileState};
    use hya_native_v3_wire::rpc::Packet;

    let (session, msg, part, call) = (
        SessionId::new(),
        MessageId::new(),
        PartId::new(),
        ToolCallId::new(),
    );
    for event in [
        Event::SessionCreated {
            session,
            parent: None,
            agent: "build".into(),
            model: "openai/gpt-5".into(),
            workdir: "/w".into(),
            project: None,
            kind: hya_native_v3_wire::domain::SessionKind::Temporary,
        },
        Event::SessionArchived {
            session,
            archived: serde_json::Number::from(12345_i64),
        },
        Event::ToolCallRequested {
            session,
            message: msg,
            part,
            call,
            name: "read".into(),
            input: json!({"p": "x"}),
            provider_data: Some(json!({"k": "v"})),
        },
        Event::FilesChanged {
            session,
            message: msg,
            call: Some(call),
            files: vec![FileChange {
                path: "/w/f".into(),
                before: FileState::Stored {
                    hash: "abc".into(),
                    size: 3,
                },
                observed: true,
                pinned: true,
            }],
        },
        Event::PermissionGrantBudgetChanged {
            session,
            id: "g1".into(),
            budget: 2,
        },
    ] {
        let env = Envelope {
            seq: EventSeq(7),
            ts_millis: 99,
            event,
        };
        let mut pkt: Packet<(), AttachmentData> = Packet::new(());
        let wire = encode_envelope(&mut pkt, &env).unwrap();
        let back = decode_envelope(&pkt, wire).unwrap();
        assert_eq!(back, env);
    }

    let big_msg = Message::Assistant {
        id: msg,
        agent: "build".into(),
        model: "openai/gpt-5".into(),
        parts: vec![
            Part::Text {
                id: part,
                text: "x".repeat(2048),
            },
            Part::Tool {
                id: PartId::new(),
                call_id: call,
                name: "bash".into(),
                state: ToolPartState::Completed {
                    input: json!({"cmd": "ls"}),
                    output: json!({"ok": true}),
                    time_ms: 9,
                },
                provider_data: None,
            },
        ],
        last_step_start: Some(0),
        last_round: None,
        finish: Some(FinishReason::Stop),
        tokens: Some(TokenUsage {
            input: 5,
            output: 3,
            ..Default::default()
        }),
    };
    let mut pkt: Packet<(), AttachmentData> = Packet::new(());
    let wmsg = encode_message(&mut pkt, &big_msg).unwrap();
    assert!(!pkt.attachments.is_empty());
    assert_eq!(decode_message(&pkt, &wmsg).unwrap(), big_msg);
}

#[cfg(feature = "bundle-runtime")]
#[test]
fn codec_packet_inline_budget_spills_short_parts_and_round_trips() {
    use hya_native_v3_wire::bundle_runtime::AttachmentData;
    use hya_native_v3_wire::conversion::{
        PACKET_INLINE_TEXT_BUDGET, decode_message, encode_message, encode_message_with_budget,
    };
    use hya_native_v3_wire::ffi::ENCODING_PROTOBUF;
    use hya_native_v3_wire::rpc::Packet;
    use hya_native_v3_wire::wire::provider::MessageSegment;

    let mut messages = Vec::new();
    for i in 0..80 {
        let payload = format!("turn-{i:03}-{}", "a".repeat(930));
        assert!(payload.len() <= 1024);
        if i % 2 == 0 {
            messages.push(Message::User {
                id: MessageId::new(),
                parts: vec![Part::Text {
                    id: PartId::new(),
                    text: payload,
                }],
            });
        } else {
            messages.push(Message::Assistant {
                id: MessageId::new(),
                agent: "build".into(),
                model: "openai/gpt-5".into(),
                parts: vec![
                    Part::Reasoning {
                        id: PartId::new(),
                        text: format!("think-{i:03}-{}", "r".repeat(920)),
                        provider_data: None,
                    },
                    Part::Text {
                        id: PartId::new(),
                        text: payload,
                    },
                ],
                last_step_start: Some(0),
                last_round: None,
                finish: Some(FinishReason::Stop),
                tokens: None,
            });
        }
    }

    let mut pkt: Packet<MessageSegment, AttachmentData> = Packet::new(MessageSegment::default());
    let mut inline_budget = PACKET_INLINE_TEXT_BUDGET;
    for msg in &messages {
        let wire = encode_message_with_budget(&mut pkt, msg, &mut inline_budget).unwrap();
        pkt.message.messages.push(wire);
    }

    // Sub-1-KiB parts beyond PACKET_INLINE_TEXT_BUDGET must spill to attachments so the
    // protobuf control message stays compact.
    assert!(
        pkt.attachments.len() >= 100,
        "expected excess sub-1-KiB parts to spill to attachments, got {}",
        pkt.attachments.len()
    );
    for (orig, wire) in messages.iter().zip(&pkt.message.messages) {
        assert_eq!(&decode_message(&pkt, wire).unwrap(), orig);
    }
    let encoded = pkt.encode(ENCODING_PROTOBUF).unwrap();
    assert!(
        encoded.message.len() < 48 * 1024,
        "expected spilled protobuf envelope well under 64 KiB, got {} bytes",
        encoded.message.len()
    );

    // Single message with many sub-1-KiB parts also respects the default budget.
    let multi_part = Message::User {
        id: MessageId::new(),
        parts: (0..30)
            .map(|i| Part::Text {
                id: PartId::new(),
                text: format!("part-{i:02}-{}", "b".repeat(930)),
            })
            .collect(),
    };
    let mut single_pkt: Packet<(), AttachmentData> = Packet::new(());
    let wire_single = encode_message(&mut single_pkt, &multi_part).unwrap();
    assert!(single_pkt.attachments.len() >= 10);
    assert_eq!(
        decode_message(&single_pkt, &wire_single).unwrap(),
        multi_part
    );
}
