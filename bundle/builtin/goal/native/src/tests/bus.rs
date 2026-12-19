use super::*;
use hya_bundle_goal_evaluation as contract;
use hya_bundle_goal_evaluation::binary::MAX_PAYLOAD as BINARY_MAX_PAYLOAD;
use hya_bus::bus::{MAX_PAYLOAD, Spec};
use hya_bus::dispatch::host::capability_directory as dir;
use hya_bus::status::{
    STATUS_DATA_LOSS, STATUS_FAILED_PRECONDITION, STATUS_NOT_FOUND, STATUS_PERMISSION_DENIED,
    STATUS_RESOURCE_EXHAUSTED,
};

fn target(provider: &str) -> h::CapabilityMatch {
    h::CapabilityMatch {
        provider: provider.into(),
        spec: Some(Spec {
            namespace: contract::NAMESPACE.into(),
            operation: contract::OPERATION.into(),
            major: contract::MAJOR,
            revision: contract::REVISION,
            schema_sha256: contract::SCHEMA_SHA256.to_vec(),
        }),
    }
}

fn discover(host: &TestHost, providers: &[&str]) -> Result<(), CallError> {
    host.script(
        dir::DISCOVER,
        Ok(Packet::new(h::DiscoverCapabilitiesResponse {
            matches: providers.iter().map(|provider| target(provider)).collect(),
            selected_index: (providers.len() == 1).then_some(0),
        })),
    )
}

fn respond(host: &TestHost, provider: &str, payload: &[u8]) -> Result<(), CallError> {
    host.script(
        dir::INVOKE,
        Ok(Packet::new(h::InvokeCapabilityResponse {
            served_by: Some(target(provider)),
            payload: payload.to_vec(),
        })),
    )
}

#[test]
fn announces_only_an_optional_directory() {
    let desc = Goal::new().describe();
    let requirement = hya_bus::bus::requirement();
    assert!(!desc.requires.contains(&requirement));
    assert_eq!(desc.optional, [requirement]);
}

#[tokio::test]
async fn prepared_session_discovers_evaluator_without_a_hook_or_model() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    let session = SessionId::new();
    worker_round(&host, session, "evidence")?;
    discover(&host, &["test/a"])?;
    respond(&host, "test/a", br#"{"met":true,"reason":"verified by A"}"#)?;
    let request = GoalRunRequest {
        session,
        goal: "test".into(),
        max_iterations: 1,
        max_wall_clock_secs: 0,
        agent: None,
        model: None,
        config: json!({}),
    };
    let ctx = host.context();
    let driver = prepare_goal(&ctx, request, CancellationToken::new()).await?;
    assert_eq!(
        driver.await?,
        DriverRunOutcome::Achieved {
            iterations: 1,
            reason: "verified by A".into(),
        }
    );
    Ok(())
}

#[tokio::test]
async fn each_round_rediscovers_and_only_absence_permits_legacy_routing() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met": true, "reason": "legacy"}));
    let mut old_host = host.clone();
    old_host.remove_interface(dir::ID);
    let session = Some(SessionId::new());
    let cancel = CancellationToken::new();
    let ctx = host.context();
    let old = old_host.context();
    let evaluator = PluginGoalEvaluator::new(&ctx, session);

    // The two ineligible calls must leave the first directory result untouched.
    discover(&host, &["test/a"])?;
    respond(&host, "test/a", br#"{"met":false,"reason":"A"}"#)?;
    for legacy in [
        PluginGoalEvaluator::new(&old, session),
        PluginGoalEvaluator::new(&ctx, None),
    ] {
        assert_eq!(legacy.evaluate("goal", "", &cancel).await?.reason, "legacy");
    }
    assert_eq!(
        evaluator.evaluate("goal", "", &cancel).await?,
        Verdict {
            met: false,
            reason: "A".into()
        },
    );

    host.script(dir::DISCOVER, Err(STATUS_NOT_FOUND.into()))?;
    let large = "x".repeat(MAX_PAYLOAD + 1);
    assert_eq!(
        evaluator.evaluate("goal", &large, &cancel).await?.reason,
        "legacy"
    );

    discover(&host, &["test/b"])?;
    respond(&host, "test/b", br#"{"met":true,"reason":"B"}"#)?;
    assert_eq!(evaluator.evaluate("goal", "", &cancel).await?.reason, "B");
    Ok(())
}

// A retired caller generation is refused at discovery before any route is
// selected, so the hook path still judges the round.
#[tokio::test]
async fn unavailable_discovery_keeps_the_legacy_path() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met": true, "reason": "legacy"}));
    let ctx = host.context();
    let evaluator = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()));
    host.script(dir::DISCOVER, Err(STATUS_UNAVAILABLE.into()))?;
    let verdict = evaluator
        .evaluate("goal", "", &CancellationToken::new())
        .await?;
    assert_eq!(verdict.reason, "legacy");
    Ok(())
}

#[tokio::test]
async fn unavailable_discovery_lets_the_run_use_the_hook() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met": true, "reason": "legacy"}));
    let session = SessionId::new();
    worker_round(&host, session, "evidence")?;
    host.script(dir::DISCOVER, Err(STATUS_UNAVAILABLE.into()))?;
    let request = GoalRunRequest {
        session,
        goal: "test".into(),
        max_iterations: 1,
        max_wall_clock_secs: 0,
        agent: None,
        model: None,
        config: json!({}),
    };
    let ctx = host.context();
    let driver = prepare_goal(&ctx, request, CancellationToken::new()).await?;
    assert_eq!(
        driver.await?,
        DriverRunOutcome::Achieved {
            iterations: 1,
            reason: "legacy".into(),
        }
    );
    Ok(())
}

#[tokio::test]
async fn discovery_and_invocation_errors_never_retry_via_hook_or_model() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met":true}));
    model_reply(&host, r#"{"met":true}"#)?;
    let ctx = host.context();
    let evaluator = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()))
        .with_fallback(Arc::new(ModelGoalEvaluator::new(&ctx, None)));
    let cancel = CancellationToken::new();
    let evaluate = || evaluator.evaluate("goal", "evidence", &cancel);
    host.script(dir::DISCOVER, Err(STATUS_PERMISSION_DENIED.into()))?;
    assert_eq!(evaluate().await.unwrap_err().code, STATUS_PERMISSION_DENIED);
    discover(&host, &["test/a", "test/b"])?;
    assert_eq!(
        evaluate().await.unwrap_err().code,
        STATUS_FAILED_PRECONDITION
    );

    for status in [STATUS_NOT_FOUND, STATUS_UNAVAILABLE, STATUS_CANCELLED] {
        discover(&host, &["test/a"])?;
        host.script(dir::INVOKE, Err(status.into()))?;
        assert_eq!(evaluate().await.unwrap_err().code, status);
    }
    for (provider, reply) in [
        ("test/a", r#"{"met":"yes"}"#),
        ("test/a", r#"[true, "unexpected array"]"#),
        ("test/b", r#"{"met":true}"#),
    ] {
        discover(&host, &["test/a"])?;
        respond(&host, provider, reply.as_bytes())?;
        assert_eq!(evaluate().await.unwrap_err().code, STATUS_DATA_LOSS);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_and_oversize_leave_invocation_unconsumed() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    let ctx = host.context();
    let evaluator = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()));
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let live = CancellationToken::new();
    respond(&host, "test/a", br#"{"met":true}"#)?;
    discover(&host, &["test/a"])?;
    assert_eq!(
        evaluator
            .evaluate("goal", "", &cancelled)
            .await
            .unwrap_err()
            .code,
        STATUS_CANCELLED
    );
    for text in ["x".repeat(MAX_PAYLOAD + 1), "\n".repeat(MAX_PAYLOAD / 2)] {
        assert_eq!(
            evaluator
                .evaluate("goal", &text, &live)
                .await
                .unwrap_err()
                .code,
            STATUS_RESOURCE_EXHAUSTED
        );
        discover(&host, &["test/a"])?;
    }
    let result = evaluator.evaluate("goal", "", &live).await?;
    assert_eq!(
        result,
        Verdict {
            met: true,
            reason: String::new()
        }
    );
    Ok(())
}

fn binary_target(provider: &str) -> h::CapabilityMatch {
    let mut matched = target(provider);
    let spec = matched.spec.as_mut().unwrap();
    spec.revision = contract::binary::REVISION;
    spec.schema_sha256 = contract::binary::SCHEMA_SHA256.to_vec();
    matched
}

fn discover_both(host: &TestHost) -> Result<(), CallError> {
    host.script(
        dir::DISCOVER,
        Ok(Packet::new(h::DiscoverCapabilitiesResponse {
            matches: vec![target("test/json"), binary_target("test/binary")],
            selected_index: Some(1),
        })),
    )
}

fn binary_response(host: &TestHost, payload: &[u8]) -> Result<(), CallError> {
    host.script(
        dir::INVOKE,
        Ok(Packet::new(h::InvokeCapabilityResponse {
            served_by: Some(binary_target("test/binary")),
            payload: payload.to_vec(),
        })),
    )
}

#[tokio::test]
async fn highest_revision_encodes_the_whole_transcript_and_can_change_next_round()
-> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    let ctx = host.context();
    let judge = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()));
    let cancel = CancellationToken::new();
    let full = "\n".repeat(BINARY_MAX_PAYLOAD - 4 - "goal".len());
    binary_response(&host, b"\0not yet\0")?;
    discover_both(&host)?;
    assert_eq!(
        judge
            .evaluate("goal", &format!("{full}x"), &cancel)
            .await
            .unwrap_err()
            .code,
        STATUS_RESOURCE_EXHAUSTED
    );
    // Exactly 24 KiB encoded. JSON escaping would exceed the cap.
    discover_both(&host)?;
    assert_eq!(
        judge.evaluate("goal", &full, &cancel).await?,
        Verdict {
            met: false,
            reason: "not yet\0".into()
        }
    );
    discover(&host, &["test/json"])?;
    respond(&host, "test/json", br#"{"met":true,"reason":"old"}"#)?;
    assert_eq!(judge.evaluate("goal", "next", &cancel).await?.reason, "old");
    Ok(())
}

#[tokio::test]
async fn binary_requires_unique_authorized_revision_and_never_reinterprets_errors()
-> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met":true}));
    model_reply(&host, r#"{"met":true}"#)?;
    let ctx = host.context();
    let judge = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()))
        .with_fallback(Arc::new(ModelGoalEvaluator::new(&ctx, None)));
    let cancel = CancellationToken::new();
    let call = || judge.evaluate("goal", "evidence", &cancel);
    host.script(
        dir::DISCOVER,
        Ok(Packet::new(h::DiscoverCapabilitiesResponse {
            matches: vec![
                target("test/json"),
                binary_target("test/a"),
                binary_target("test/b"),
            ],
            selected_index: None,
        })),
    )?;
    assert_eq!(call().await.unwrap_err().code, STATUS_FAILED_PRECONDITION);

    for bad in [b"".as_slice(), b"\x02", b"\x01\xff", br#"{"met":true}"#] {
        discover_both(&host)?;
        binary_response(&host, bad)?;
        assert_eq!(call().await.unwrap_err().code, STATUS_DATA_LOSS);
    }
    discover_both(&host)?;
    respond(&host, "test/binary", br#"{"met":true}"#)?;
    assert_eq!(call().await.unwrap_err().code, STATUS_DATA_LOSS);
    for status in [STATUS_NOT_FOUND, STATUS_CANCELLED, STATUS_UNAVAILABLE] {
        discover_both(&host)?;
        host.script(dir::INVOKE, Err(status.into()))?;
        assert_eq!(call().await.unwrap_err().code, status);
    }
    Ok(())
}

#[test]
fn utf8_payload_lengths_are_bytes_and_the_24_kib_limit_is_exact()
-> Result<(), contract::binary::Error> {
    assert_eq!(BINARY_MAX_PAYLOAD, 24 * 1024);
    let condition = "goal";
    let overhead = 4 + condition.len();
    let transcript_len = BINARY_MAX_PAYLOAD - overhead;
    let mut transcript = "初".repeat(transcript_len / 3);
    transcript.push_str(&"x".repeat(transcript_len - transcript.len()));
    assert_eq!(transcript.len(), transcript_len);
    assert!(transcript.chars().count() < BINARY_MAX_PAYLOAD);
    let request = contract::binary::Request {
        condition,
        transcript: &transcript,
    };
    let encoded = request.encode()?;
    assert_eq!(encoded.len(), BINARY_MAX_PAYLOAD);
    let decoded = contract::binary::Request::decode(&encoded)?;
    assert_eq!(decoded.condition, condition);
    assert_eq!(
        decoded.transcript, transcript,
        "transcript must not be truncated"
    );
    let one_byte_more = format!("{transcript}x");
    assert_eq!(
        contract::binary::Request {
            condition,
            transcript: &one_byte_more,
        }
        .encode(),
        Err(contract::binary::Error::TooLarge)
    );
    Ok(())
}

#[tokio::test]
async fn authorized_utf8_oversize_fails_without_truncation_or_fallback() -> Result<(), CallError> {
    let host = TestHost::new(BUNDLE_ID);
    host.hook(EVALUATE_HOOK, json!({"met": true, "reason": "legacy"}));
    model_reply(&host, r#"{"met":true,"reason":"model"}"#)?;
    let ctx = host.context();
    let judge = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()))
        .with_fallback(Arc::new(ModelGoalEvaluator::new(&ctx, None)));
    let cancel = CancellationToken::new();
    let condition = "goal";

    // Revision 2 counts UTF-8 bytes. One byte over fails before invocation;
    // the exact boundary is delivered in full and never truncated.
    let transcript_len = BINARY_MAX_PAYLOAD - 4 - condition.len();
    let mut transcript = "初".repeat(transcript_len / 3);
    transcript.push_str(&"x".repeat(transcript_len - transcript.len()));
    assert_eq!(transcript.len(), transcript_len);
    let over = format!("{transcript}初");
    assert!(over.chars().count() < BINARY_MAX_PAYLOAD);
    discover_both(&host)?;
    binary_response(&host, b"\x01ok")?;
    assert_eq!(
        judge
            .evaluate(condition, &over, &cancel)
            .await
            .unwrap_err()
            .code,
        STATUS_RESOURCE_EXHAUSTED
    );
    discover_both(&host)?;
    assert_eq!(
        judge.evaluate(condition, &transcript, &cancel).await?,
        Verdict {
            met: true,
            reason: "ok".into()
        }
    );

    // Revision 1 rejects a transcript over the bus limit in UTF-8 bytes whose
    // character count is below it, without retrying via another revision or model.
    discover(&host, &["test/json"])?;
    respond(&host, "test/json", br#"{"met":true,"reason":"old"}"#)?;
    let over_json = "初".repeat((MAX_PAYLOAD - condition.len()) / 3 + 1);
    assert!(over_json.chars().count() < MAX_PAYLOAD);
    assert!(condition.len() + over_json.len() > MAX_PAYLOAD);
    assert_eq!(
        judge
            .evaluate(condition, &over_json, &cancel)
            .await
            .unwrap_err()
            .code,
        STATUS_RESOURCE_EXHAUSTED
    );
    discover(&host, &["test/json"])?;
    assert_eq!(
        judge.evaluate(condition, "small", &cancel).await?.reason,
        "old"
    );
    Ok(())
}

#[tokio::test]
async fn empty_or_truncated_authorized_verdicts_are_data_loss_not_achieved() -> Result<(), CallError>
{
    let host = TestHost::new(BUNDLE_ID);
    let ctx = host.context();
    let judge = PluginGoalEvaluator::new(&ctx, Some(SessionId::new()));
    let cancel = CancellationToken::new();
    for payload in [
        b"".as_slice(),
        b"{".as_slice(),
        br#"{"met":true"#.as_slice(),
    ] {
        discover(&host, &["test/json"])?;
        respond(&host, "test/json", payload)?;
        assert_eq!(
            judge
                .evaluate("goal", "evidence", &cancel)
                .await
                .unwrap_err()
                .code,
            STATUS_DATA_LOSS
        );
    }
    for payload in [b"".as_slice(), b"\x01\xe5".as_slice(), b"\x02".as_slice()] {
        discover_both(&host)?;
        binary_response(&host, payload)?;
        assert_eq!(
            judge
                .evaluate("goal", "evidence", &cancel)
                .await
                .unwrap_err()
                .code,
            STATUS_DATA_LOSS
        );
    }
    Ok(())
}
