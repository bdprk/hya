//! Kernel invariants (ADR-0033): pairing, failures and cancellation as
//! observations, retries, deadlines, rewrite/compaction, workspace snapshots,
//! and reasoning-drop detection.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use futures::future::BoxFuture;
use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::provider_test_support::{FakeProvider, FakeStep};
use hya_backend::core_kernel::CoreError;
use hya_backend::core_kernel::kernel::{self, View, request::AttachmentData};
use hya_backend::engine::{AgentSpec, SessionEngine};
use hya_backend::provider::{
    COMPACT_CONTEXT_MARKER, Capabilities, CompletionRequest, EventStream, OpenAiChatProtocol,
    Protocol, Provider, ProviderError, ProviderRouter, ReasoningEffort, ReasoningReplayPolicy,
};
use hya_backend::store::SessionStore;
use hya_backend::tool::deadline::{self, Stage};
use hya_backend::tool::rewrite::{
    ModelWindow, Pressure, RewriteCtx, Rewriter, SessionLog, Transcript,
};
use hya_backend::tool::{PermissionPlane, PermissionPolicy, Tool, ToolCtx, ToolError};
use hya_native_v3_wire::domain::context::tool_result_text;
use hya_native_v3_wire::domain::{
    AgentName, CompactionStrategy, Envelope, Event, FileState, FinishReason, Message, MessageId,
    ModelRef, Part, PartId, Projection, Role, SessionId, SessionKind, TokenUsage, ToolName,
    ToolPartState, ToolSchema,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const CHECK: &str = "[hya] Completion check, sent once before this run ends.";
const EMPTY_TURN: &str = "[hya] Your last turn ended with thinking only";
const REASONING_NOTICE: &str = "[hya] Reasoning replay notice:";
const BOARD_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAF0lEQVR4nGP4z8BAEiJN9aiGUQ1DSgMAkPn/Afnh+ngAAAAASUVORK5CYII=";
const BASH_TIMEOUT_COMMAND: &str =
    "echo $$ > pgid; sleep 600 & echo $! > child; echo first; echo second >&2; touch ready; wait";

// ============================================================================
// Shared fixtures & helpers
// ============================================================================

struct Fixture {
    engine: Arc<tokio::sync::OnceCell<SessionEngine>>,
    model_fallbacks: std::collections::HashMap<ModelRef, Vec<ModelRef>>,
    _dir: Option<super::support::TestDir>,
    store: SessionStore,
    provider: Arc<FakeProvider>,
    router: ProviderRouter,
    model: ModelRef,
    session: SessionId,
    dir: PathBuf,
    tools: Vec<Arc<dyn Tool>>,
}

async fn fixture(name: &str, provider: FakeProvider) -> Fixture {
    let dir = super::support::TestDir::new(name);
    let store = SessionStore::connect_memory().await.unwrap();
    let mut fixture = fixture_with_store(dir.path().to_path_buf(), provider, store).await;
    fixture._dir = Some(dir);
    fixture
}

async fn fixture_with_store(dir: PathBuf, provider: FakeProvider, store: SessionStore) -> Fixture {
    let provider = Arc::new(provider);
    let router = ProviderRouter::new().with(provider.clone());
    let model = ModelRef::new("fake/model");
    let session = SessionId::new();
    store
        .append_events(
            session,
            vec![Event::SessionCreated {
                session,
                parent: None,
                agent: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                model: model.clone(),
                workdir: dir.display().to_string(),
                project: None,
                kind: SessionKind::Project,
            }],
        )
        .await
        .unwrap();
    Fixture {
        engine: Default::default(),
        model_fallbacks: Default::default(),
        _dir: None,
        store,
        provider,
        router,
        model,
        session,
        dir,
        tools: kernel::tools::builtin()
            .into_iter()
            .filter(|tool| !hya_backend::tool::is_reserved_kernel_tool(tool.name()))
            .collect(),
    }
}

impl Fixture {
    async fn turn(
        &self,
        prompt: &str,
        cancel: &CancellationToken,
    ) -> Result<FinishReason, CoreError> {
        self.turn_with_publish(prompt, cancel, &|_| {}).await
    }

    async fn begin(&self, prompt: &str) -> MessageId {
        let session = self.session;
        let (user, part, message) = (MessageId::new(), PartId::new(), MessageId::new());
        self.store
            .append_events(
                session,
                vec![
                    Event::MessageStarted {
                        session,
                        message: user,
                        role: Role::User,
                        agent: None,
                        model: None,
                    },
                    Event::TextStart {
                        session,
                        message: user,
                        part,
                    },
                    Event::TextDelta {
                        session,
                        message: user,
                        part,
                        delta: prompt.to_string(),
                    },
                    Event::TextEnd {
                        session,
                        message: user,
                        part,
                    },
                    Event::MessageFinished {
                        session,
                        message: user,
                        role: Role::User,
                        finish: FinishReason::Stop,
                        tokens: None,
                        cause: None,
                    },
                    Event::MessageStarted {
                        session,
                        message,
                        role: Role::Assistant,
                        agent: None,
                        model: None,
                    },
                ],
            )
            .await
            .unwrap();
        message
    }

    async fn turn_with_publish(
        &self,
        prompt: &str,
        cancel: &CancellationToken,
        publish: &(dyn Fn(Envelope) + Send + Sync),
    ) -> Result<FinishReason, CoreError> {
        let engine = self.engine().await;
        engine
            .admit_user_prompt(self.session, prompt.into())
            .await?;
        let mut events = engine.bus().subscribe_stream();
        let agent = AgentSpec {
            name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
            model: self.model.clone(),
            system_prompt: String::new(),
            workdir: self.dir.clone(),
            reasoning: None,
        };
        let run = engine.run_turn(self.session, &agent, cancel.clone());
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                event = events.recv() => publish(event.unwrap()),
                result = &mut run => {
                    while let Ok(event) = events.try_recv() {
                        publish(event);
                    }
                    return result;
                }
            }
        }
    }

    async fn engine(&self) -> &SessionEngine {
        self.engine
            .get_or_init(|| async {
                let permission = tool_ctx(&self.dir, &CancellationToken::new()).permission;
                super::support::kernel_engine(
                    self.store.clone(),
                    Arc::new(self.router.clone()),
                    permission,
                    &self.tools,
                )
                .with_model_fallbacks(self.model_fallbacks.clone())
            })
            .await
    }

    async fn log(&self) -> Vec<Event> {
        self.store
            .replay(self.session)
            .await
            .unwrap()
            .into_iter()
            .map(|envelope| envelope.event)
            .collect()
    }
}

fn tool_ctx(workdir: &Path, cancel: &CancellationToken) -> ToolCtx {
    let (permission, _rx) = PermissionPlane::new(crate::common::bypass());
    ToolCtx::new(workdir.to_path_buf(), permission, cancel.clone())
}

fn builtin_tool(name: &str) -> Arc<dyn Tool> {
    kernel::tools::builtin()
        .into_iter()
        .find(|tool| tool.name() == name)
        .unwrap()
}

fn call(name: &str, input: serde_json::Value) -> Vec<FakeStep> {
    vec![FakeStep::ToolCall {
        name: name.to_string(),
        input,
    }]
}

fn text(body: &str) -> Vec<FakeStep> {
    vec![FakeStep::Text(body.to_string())]
}

fn tool_round(name: &str, input: serde_json::Value) -> Vec<FakeStep> {
    let mut steps = call(name, input);
    steps.push(FakeStep::Finish(FinishReason::ToolCalls));
    steps
}

fn thinking_only(thought: &str, output: Option<u64>) -> Vec<FakeStep> {
    let mut steps = vec![FakeStep::Reasoning(thought.into())];
    if let Some(output) = output {
        steps.push(FakeStep::Usage(TokenUsage {
            output,
            ..TokenUsage::default()
        }));
    }
    steps.push(FakeStep::Finish(FinishReason::Stop));
    steps
}

fn assert_paired(log: &[Event]) {
    let mut requested = HashSet::new();
    let mut open = Vec::new();
    for event in log {
        match event {
            Event::ToolCallRequested { call, .. } => {
                requested.insert(*call);
                open.push(*call);
            }
            Event::ToolResult { call, .. } | Event::ToolError { call, .. } => {
                assert!(
                    requested.contains(call),
                    "result for unrequested call {call}"
                );
                open.retain(|open| open != call);
            }
            Event::StepStarted { .. } => {
                assert!(
                    open.is_empty(),
                    "calls {open:?} have no result before the next step"
                );
            }
            _ => {}
        }
    }
    assert!(open.is_empty(), "calls {open:?} have no result");
}

fn tool_event_order(log: &[Event]) -> Vec<&Event> {
    log.iter()
        .filter(|event| {
            matches!(
                event,
                Event::ToolInputStart { .. }
                    | Event::ToolCallRequested { .. }
                    | Event::StepFinished {
                        finish: FinishReason::ToolCalls,
                        ..
                    }
                    | Event::ToolResult { .. }
                    | Event::ToolError { .. }
            )
        })
        .collect()
}

fn tool_errors(log: &[Event]) -> Vec<&str> {
    log.iter()
        .filter_map(|event| match event {
            Event::ToolError { message_text, .. } => Some(message_text.as_str()),
            _ => None,
        })
        .collect()
}

fn assistant_parts(request: &CompletionRequest) -> impl Iterator<Item = &Part> {
    request.messages.iter().flat_map(|message| match message {
        Message::Assistant { parts, .. } => parts.as_slice(),
        _ => &[],
    })
}

fn part_ids(request: &CompletionRequest) -> HashSet<PartId> {
    assistant_parts(request)
        .map(|part| match part {
            Part::Text { id, .. }
            | Part::Reasoning { id, .. }
            | Part::Media { id, .. }
            | Part::Tool { id, .. } => *id,
        })
        .collect()
}

fn is_check(message: &Message) -> bool {
    matches!(message, Message::User { parts, .. }
        if matches!(parts.as_slice(), [Part::Text { text, .. }] if text.starts_with(CHECK)))
}

fn checks_logged(log: &[Event]) -> usize {
    log.iter()
        .filter(|event| matches!(event, Event::TextDelta { delta, .. } if delta.starts_with(CHECK)))
        .count()
}

fn notices_logged(log: &[Event]) -> Vec<&str> {
    log.iter()
        .filter_map(|event| match event {
            Event::TextDelta { delta, .. } if delta.starts_with(EMPTY_TURN) => Some(delta.as_str()),
            _ => None,
        })
        .collect()
}

async fn last_answer(fx: &Fixture) -> Option<String> {
    let projection = fx.store.read_projection_shared(fx.session).await.unwrap();
    let reply = projection
        .session
        .messages
        .iter()
        .rfind(|message| message.role == Role::Assistant)
        .unwrap();
    reply.parts.iter().rev().find_map(|part| match part {
        hya_native_v3_wire::domain::PartProjection::Text { text, .. } => Some(text.clone()),
        _ => None,
    })
}

// ============================================================================
// 1. Bare deadline notices & clock (deterministic in-process via ScopedDeadline)
// ============================================================================

fn result_output(request: &CompletionRequest) -> Vec<&str> {
    assistant_parts(request)
        .filter_map(|part| match part {
            Part::Tool {
                state: ToolPartState::Completed { output, .. },
                ..
            } => output["output"].as_str(),
            _ => None,
        })
        .collect()
}

async fn engine_deadline_notices() {
    for (case, budget, cutoff, scenario) in [
        (
            "final",
            40u64,
            180u64,
            Some((Stage::Final, false, "HEADLESS RUN — FINAL ")),
        ),
        (
            "wrap-up-above",
            380,
            180,
            Some((Stage::WrapUp, true, "HEADLESS RUN — TIME: ")),
        ),
        (
            "wrap-up-below",
            380,
            180,
            Some((Stage::WrapUp, false, "HEADLESS RUN — TIME: ")),
        ),
        ("900", 900, 216, None),
        ("1800", 1800, 432, None),
    ] {
        let cutoff = Duration::from_secs(cutoff);
        let Some((stage, send_check, prefix)) = scenario else {
            let deadline = deadline::install_scoped(Duration::from_secs(budget));
            assert_eq!(2 * deadline.final_window(), cutoff, "{case}");
            continue;
        };
        let fx = fixture(
            &format!("deadline-{case}"),
            FakeProvider::scripted_turns(vec![
                call("bash", json!({"command": "true"})),
                call("bash", json!({"command": "true"})),
                text("done"),
                text("unreached"),
            ]),
        )
        .await;
        let deadline = deadline::install_scoped(Duration::from_secs(budget));
        assert_eq!(2 * deadline.final_window(), cutoff, "{case}");
        if stage == Stage::WrapUp {
            let target_remaining = if send_check {
                deadline.wrap_up_window()
            } else {
                cutoff - Duration::from_secs(5)
            };
            deadline.advance_clock(deadline.remaining().saturating_sub(target_remaining));
        }
        assert_eq!(deadline.stage(), stage, "{case}");
        assert_eq!(
            fx.turn("write the deliverable", &CancellationToken::new())
                .await
                .unwrap(),
            FinishReason::Stop
        );
        let log = fx.log().await;
        assert_eq!(deadline.stage(), stage, "{case}");
        assert_eq!(deadline.remaining() > cutoff, send_check, "{case}");
        assert_eq!(checks_logged(&log), 0, "{case}");
        let requests = fx.provider.requests();
        assert_eq!(requests.len(), 3, "{case}");
        assert!(!format!("{:?}", requests[0].messages).contains(prefix));
        let output = result_output(&requests[1]);
        let [first] = output.as_slice() else {
            panic!("{output:?}")
        };
        let (_, text) = first
            .split_once("\n\n")
            .expect("notice on first tool result");
        assert!(text.starts_with(prefix), "{case}: {text}");
        if stage == Stage::Final {
            let left = text
                .strip_prefix(prefix)
                .and_then(|rest| rest.split_once("s: "))
                .and_then(|(seconds, _)| seconds.parse::<u64>().ok())
                .expect("Final notice with seconds left");
            assert!((30..=40).contains(&left), "{text}");
            assert!(text.contains("of 40s used. Write any missing deliverable"));
            assert!(
                text.ends_with(
                    "then end your turn. If a delivered file already passes your checks, do not \
                     edit it in place — test any change on a copy first and replace the file only \
                     if the copy still passes. If a delivered file is unverified, verify it now \
                     and fix it directly only if it fails. Start only commands that finish well \
                     within the time left."
                ),
                "{text}"
            );
        } else {
            assert!(text.contains(&format!("of {budget}s used")), "{text}");
            assert!(
                text.contains("the request's own checks, then finish"),
                "{text}"
            );
        }
        assert!(requests.iter().all(|req| req.system == requests[0].system));
        let logged: Vec<_> = log
            .iter()
            .filter_map(|event| {
                let Event::ToolResult { output, .. } = event else {
                    return None;
                };
                output["output"]
                    .as_str()?
                    .split_once(prefix)
                    .map(|(_, rest)| rest)
            })
            .collect();
        assert_eq!(logged, vec![text.strip_prefix(prefix).unwrap()]);
    }
}

async fn engine_deadline_clock() {
    let fx = fixture(
        "deadline-clock",
        FakeProvider::scripted_turns(vec![
            text("ready"),
            call("bash", json!({"command": "true"})),
            call("todo", json!({"ops": []})),
            text("first update"),
            call("bash", json!({"command": "true"})),
            text("second update"),
        ]),
    )
    .await;
    let tenth = Duration::from_secs(90);
    let deadline = deadline::install_scoped(tenth * 10);
    let cancel = CancellationToken::new();
    assert_eq!(fx.turn("start", &cancel).await.unwrap(), FinishReason::Stop);
    for _ in 0..2 {
        deadline.advance_clock(tenth);
        assert_eq!(
            fx.turn("continue", &cancel).await.unwrap(),
            FinishReason::Stop
        );
    }
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 6);
    let clocks = |request: &CompletionRequest| {
        result_output(request)
            .into_iter()
            .flat_map(str::lines)
            .filter(|line| line.starts_with("HEADLESS RUN — clock: "))
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    assert!(clocks(&requests[0]).is_empty());
    let first = clocks(&requests[2]);
    assert_eq!(first.len(), 1, "first tenth must reach the model");
    assert_eq!(
        clocks(&requests[3]),
        first,
        "same tenth must not add a clock line"
    );
    let next = clocks(&requests[5]);
    assert_eq!(next.len(), 2, "next tenth must reach the model");
    assert_ne!(next[1], first[0]);
    assert!(assistant_parts(&requests[3]).any(|part| matches!(
        part,
        Part::Tool { name, state: ToolPartState::Completed { output, .. }, .. }
            if name.as_str() == "todo" && output == &json!(hya_native_v3_wire::domain::context::render_todos(&[]))
    )));
    assert!(requests.iter().all(|req| req.system == requests[0].system));
    let log = fx.log().await;
    let logged: Vec<_> = log
        .iter()
        .filter_map(|event| {
            let Event::ToolResult { output, .. } = event else {
                return None;
            };
            output["output"]
                .as_str()?
                .lines()
                .find(|line| line.starts_with("HEADLESS RUN — clock: "))
        })
        .collect();
    assert_eq!(logged, next);
}

async fn empty_turn_in_final_stage_stops_without_continuation() {
    let fx = fixture(
        "empty-turn-final",
        FakeProvider::scripted_turns(vec![
            call("todo", json!({"ops": []})),
            thinking_only("out of time", None),
            text("done"),
        ]),
    )
    .await;
    let deadline = deadline::install_scoped(Duration::from_secs(40));
    assert_eq!(deadline.stage(), Stage::Final);
    assert_eq!(
        fx.turn("do it", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(fx.provider.requests().len(), 2);
    let log = fx.log().await;
    assert!(notices_logged(&log).is_empty());
    assert_eq!(checks_logged(&log), 0, "no check near deadline");
    assert_eq!(last_answer(&fx).await.as_deref(), None);
}

// ============================================================================
// 2. Pairing, failures, invalid argument JSON, completion checks & empty turns
// ============================================================================

async fn a1_tool_results_pair_with_calls_and_carry_reasoning_default() {
    let fx = fixture(
        "a1",
        FakeProvider::scripted_turns(vec![
            tool_round("write", json!({"path": "out/a.txt", "content": "hello"})),
            tool_round("bash", json!({"command": "cat out/a.txt"})),
            text("done"),
        ])
        .with_reasoning_default(ReasoningEffort::Max),
    )
    .await;
    let finish = fx.turn("write then cat", &CancellationToken::new()).await;
    assert_eq!(finish.unwrap(), FinishReason::Stop);
    assert!(
        fx.provider
            .requests()
            .iter()
            .all(|req| req.reasoning == Some(ReasoningEffort::Max))
    );
    let log = fx.log().await;
    assert_paired(&log);
    assert!(matches!(
        tool_event_order(&log).as_slice(),
        [Event::ToolInputStart { call: first, .. },
         Event::ToolCallRequested { call: first_request, .. },
         Event::StepFinished { step: 0, .. },
         Event::ToolResult { call: first_result, .. },
         Event::ToolInputStart { call: second, .. },
         Event::ToolCallRequested { call: second_request, .. },
         Event::StepFinished { step: 1, .. },
         Event::ToolResult { call: second_result, .. }]
            if first == first_request && first == first_result
                && second == second_request && second == second_result
    ));
    let outputs: Vec<_> = log
        .iter()
        .filter_map(|event| match event {
            Event::ToolResult { output, .. } => Some(output.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0]["bytes"], 5);
    assert_eq!(outputs[0]["ok"], true);
    assert_eq!(outputs[1]["exit_code"], 0);
    assert_eq!(outputs[1]["output"], "hello\n[exit code: 0]");
}

async fn a2_failures_are_observations() {
    let fx = fixture(
        "a2",
        FakeProvider::scripted_turns(vec![
            call("no_such_tool", json!({})),
            call("edit", json!({"path": "a.txt", "new": "x"})),
            call("read", json!({"path": "missing.txt"})),
            text("next"),
            text("checked"),
        ]),
    )
    .await;
    assert_eq!(
        fx.turn("fail three ways", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let log = fx.log().await;
    assert_paired(&log);
    let errors = tool_errors(&log);
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert_eq!(errors[0], "unknown tool: no_such_tool");
    assert!(errors[1].contains("old"), "{}", errors[1]);
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 4);
    let failed = assistant_parts(&requests[3])
        .filter(|part| {
            matches!(
                part,
                Part::Tool {
                    state: ToolPartState::Error { .. },
                    ..
                }
            )
        })
        .count();
    assert_eq!(failed, 3);
    assert!(
        log.iter()
            .any(|event| matches!(event, Event::TextReplace { text, .. } if text == "next"))
    );
}

fn decoded_input(args: &str) -> serde_json::Value {
    let args = serde_json::to_string(args).unwrap();
    let mut decoder = OpenAiChatProtocol.decoder(SessionId::new(), MessageId::new(), None);
    let mut events = decoder
        .push(&format!(
            r#"{{"choices":[{{"delta":{{"tool_calls":[{{"index":0,"id":"c","function":{{"name":"x","arguments":{args}}}}}]}},"finish_reason":"length"}}]}}"#
        ))
        .unwrap();
    events.extend(decoder.finish().unwrap());
    events
        .into_iter()
        .find_map(|event| match event {
            Event::ToolCallRequested { input, .. } => Some(input),
            _ => None,
        })
        .unwrap()
}

#[derive(Default)]
struct Optional(AtomicUsize);

impl Tool for Optional {
    fn name(&self) -> &str {
        "optional"
    }

    fn schema(&self) -> hya_native_v3_wire::domain::ToolSchema {
        hya_native_v3_wire::domain::ToolSchema {
            name: hya_native_v3_wire::domain::ToolName::new("optional"),
            description: "Takes only optional arguments.".to_string(),
            input_schema: json!({"type": "object", "properties": {"note": {"type": "string"}}}),
            output_schema: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        _input: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value, ToolError>> {
        Box::pin(async move {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(json!("ran"))
        })
    }
}

async fn invalid_argument_json_fails_without_running() {
    let mut fx = fixture(
        "invalid-args",
        FakeProvider::scripted_turns(vec![
            call("bash", decoded_input(r#"{"command":"ec"#)),
            call("optional", decoded_input(r#"{"note":"a"}}"#)),
            text("done"),
        ]),
    )
    .await;
    let optional = Arc::new(Optional::default());
    fx.tools.push(optional.clone());
    assert_eq!(
        fx.turn("call with broken arguments", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(optional.0.load(Ordering::SeqCst), 0);
    let log = fx.log().await;
    assert_paired(&log);
    let requests = fx.provider.requests();
    for (request, error) in [
        (
            &requests[1],
            "EOF while parsing a string at line 1 column 14",
        ),
        (&requests[2], "trailing characters at line 1 column 13"),
    ] {
        let message = assistant_parts(request)
            .filter_map(|part| match part {
                Part::Tool {
                    state: ToolPartState::Error { message, .. },
                    ..
                } => Some(message.as_str()),
                _ => None,
            })
            .last()
            .unwrap();
        assert_eq!(
            message,
            format!(
                "arguments are not valid JSON: {error}. Nothing was run; call the tool \
                 again with its arguments as one valid JSON object."
            )
        );
        OpenAiChatProtocol.encode(request).unwrap();
    }
}

async fn completion_check_belongs_to_headless_driver() {
    let fx = fixture(
        "completion-check",
        FakeProvider::scripted_turns(vec![
            call("todo", json!({"ops": []})),
            text("draft"),
            call("todo", json!({"ops": []})),
            text("final"),
            text("unreached"),
        ]),
    )
    .await;
    assert_eq!(
        fx.turn("do it", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    // Headless continuation is owned by the driver; the turn ends on its answer.
    assert_eq!(checks_logged(&fx.log().await), 0);
    assert_eq!(last_answer(&fx).await.as_deref(), Some("draft"));
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(!requests[1].messages.iter().any(is_check));
    assert!(kernel::COMPLETION_CHECK.starts_with(CHECK));
    fx.turn("explicit follow-up", &CancellationToken::new())
        .await
        .unwrap();
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 4);
    assert!(!requests[3].messages.iter().any(is_check));
    assert_eq!(last_answer(&fx).await.as_deref(), Some("final"));
    let parts: Vec<_> = assistant_parts(&requests[3]).collect();
    assert!(matches!(
        parts.as_slice(),
        [
            Part::Tool { .. },
            Part::Text { text, .. },
            Part::Tool { .. },
        ] if text == "draft"
    ));
}

async fn completion_check_skips_ineligible_runs() {
    for (case, script, expected_finish, expected_reqs) in [
        (
            "no-tools",
            vec![text("hi"), text("unreached")],
            FinishReason::Stop,
            1,
        ),
        (
            "unknown-tool",
            vec![call("nope", json!({})), text("done"), text("unreached")],
            FinishReason::Stop,
            2,
        ),
        (
            "error-finish",
            vec![
                call("todo", json!({"ops": []})),
                vec![
                    FakeStep::Text("filtered".into()),
                    FakeStep::Finish(FinishReason::Error),
                ],
                text("unreached"),
            ],
            FinishReason::Error,
            2,
        ),
    ] {
        let fx = fixture(
            &format!("no-check-{case}"),
            FakeProvider::scripted_turns(script),
        )
        .await;
        assert_eq!(
            fx.turn("go", &CancellationToken::new()).await.unwrap(),
            expected_finish,
            "{case}"
        );
        assert_eq!(fx.provider.requests().len(), expected_reqs, "{case}");
        assert_eq!(checks_logged(&fx.log().await), 0, "{case}");
    }

    // Cancel as the answer ends logs no check.
    let fx = fixture(
        "cancel-no-check",
        FakeProvider::scripted_turns(vec![
            call("todo", json!({"ops": []})),
            text("done"),
            text("unreached"),
        ]),
    )
    .await;
    let cancel = CancellationToken::new();
    let trip = cancel.clone();
    let finish = fx
        .turn_with_publish("go", &cancel, &move |envelope| {
            if matches!(envelope.event, Event::StepFinished { step: 1, .. }) {
                trip.cancel();
            }
        })
        .await;
    assert_eq!(finish.unwrap(), FinishReason::Stop);
    assert_eq!(fx.provider.requests().len(), 2);
    assert_eq!(checks_logged(&fx.log().await), 0);
}

async fn logged_completion_check_survives_wording_change() {
    let fx = fixture(
        "check-replay",
        FakeProvider::scripted_turns(vec![
            text("draft"),
            call("todo", json!({"ops": []})),
            text("final"),
        ]),
    )
    .await;
    let cancel = CancellationToken::new();
    fx.turn("do it", &cancel).await.unwrap();

    let old_check = "[hya] Completion check, sent once before this run ends. Compare the result with the request itself, not with your memory of it.\n\
1. Re-read the request. List what it states literally: paths and file names, exact strings and output formats, commands and flags, values and counts, and anything it says is unknown or must not be assumed.\n\
2. For each item, look at the result as it is now (the file on disk, the output of the real command) and compare it with the request's wording, character for character where the wording is exact. A check that only shows what you expected to see (a pattern you wrote, a substring, a summary) does not count.\n\
3. If something differs, fix it and check again. If everything already matches, change nothing.\n\
Then give your final answer.";
    assert!(kernel::is_completion_check(old_check));
    fx.store
        .append_events(
            fx.session,
            kernel::round::system_message_events(fx.session, MessageId::new(), old_check.into()),
        )
        .await
        .unwrap();
    let projection = fx.store.read_projection_shared(fx.session).await.unwrap();
    let messages = kernel::request::projection_to_messages(
        &AgentName::new(hya_backend::engine::BARE_AGENT_ID),
        &projection,
        &fx.model,
        &AttachmentData::new(),
    );
    let is_logged_notice =
        |msg: &Message| matches!(msg, Message::System { content, .. } if content == old_check);
    let rendered_as_system = messages.last().is_some_and(is_logged_notice);

    fx.turn("continue", &cancel).await.unwrap();
    let requests = fx.provider.requests();
    assert_eq!(
        (
            rendered_as_system,
            requests.len(),
            checks_logged(&fx.log().await)
        ),
        (true, 3, 1)
    );
    assert!(
        requests[1..]
            .iter()
            .all(|req| req.messages.iter().any(is_logged_notice)
                && req.messages.iter().all(|msg| !is_check(msg)))
    );
}

async fn empty_turn_thinking_only_and_whitespace_recovery() {
    // Thinking-only with output tokens: notice logged with token count & thought tail,
    // transient across rounds, reasoning provider_data replayed.
    let fx = replaying_fixture(
        "empty-turn",
        FakeProvider::scripted_turns(vec![
            call("todo", json!({"ops": []})),
            thinking_only("a long thought", Some(65_536)),
            text("draft"),
            text("final"),
        ]),
    )
    .await;
    assert_eq!(
        fx.turn("do it", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let log = fx.log().await;
    let notices = notices_logged(&log);
    assert_eq!(notices.len(), 1);
    assert!(notices[0].contains("(after 65536 output tokens)"));
    assert_eq!(checks_logged(&log), 0);
    assert_eq!(last_answer(&fx).await.as_deref(), Some("draft"));
    let empty_end = log
        .iter()
        .position(|event| {
            matches!(
                event,
                Event::StepFinished {
                    step: 1,
                    finish: FinishReason::Stop,
                    ..
                }
            )
        })
        .unwrap();
    assert!(matches!(
        &log[empty_end + 1..empty_end + 7],
        [
            Event::MessageStarted { role: Role::System, .. },
            Event::TextStart { .. },
            Event::TextDelta { delta, .. },
            Event::TextEnd { .. },
            Event::MessageFinished { role: Role::System, .. },
            Event::StepStarted { step: 2, .. },
        ] if delta.starts_with(EMPTY_TURN)
    ));
    fx.turn("next task", &CancellationToken::new())
        .await
        .unwrap();
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 4);
    assert!(matches!(
        requests[2].messages.last(),
        Some(Message::User { parts, .. })
        if matches!(parts.as_slice(), [Part::Text { text, .. }] if text.ends_with("Where your previous thinking left off:\na long thought"))
    ));
    assert!(!requests[3].messages.iter().any(|message| matches!(
        message,
        Message::User { parts, .. }
            if matches!(parts.as_slice(), [Part::Text { text, .. }] if text.starts_with(EMPTY_TURN))
    )));
    for request in &requests[2..] {
        assert!(assistant_parts(request).any(|part| matches!(
            part,
            Part::Reasoning { text, provider_data: Some(data), .. } if text == "a long thought" && data == &summary_item()
        )));
    }

    // Whitespace with a length-limited finish is recovered as an empty turn.
    let ws = fixture(
        "empty-turn-whitespace",
        FakeProvider::scripted_turns(vec![
            vec![
                FakeStep::Text(" \n\t ".into()),
                FakeStep::Finish(FinishReason::Length),
            ],
            text("done"),
        ]),
    )
    .await;
    assert_eq!(
        ws.turn("do it", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(ws.provider.requests().len(), 2);
    assert_eq!(notices_logged(&ws.log().await).len(), 1);
    assert_eq!(last_answer(&ws).await.as_deref(), Some("done"));
}

async fn empty_turn_limit_reset_and_post_check_behavior() {
    // Third consecutive empty turn ends the run with 2 notices (no token sentence without usage).
    let limit = fixture(
        "empty-turn-limit",
        FakeProvider::scripted_turns(vec![
            thinking_only("one", None),
            thinking_only("two", None),
            thinking_only("three", None),
            text("unreached"),
        ]),
    )
    .await;
    assert_eq!(
        limit
            .turn("do it", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(limit.provider.requests().len(), 3);
    let log = limit.log().await;
    let notices = notices_logged(&log);
    assert_eq!(notices.len(), 2);
    assert!(notices.iter().all(|n| !n.contains("output tokens")));
    assert_eq!(last_answer(&limit).await, None);

    // A tool call resets the consecutive empty-turn count.
    let reset = fixture(
        "empty-turn-reset",
        FakeProvider::scripted_turns(vec![
            thinking_only("one", None),
            thinking_only("two", None),
            call("todo", json!({"ops": []})),
            thinking_only("three", None),
            thinking_only("four", None),
            text("draft"),
            text("final"),
        ]),
    )
    .await;
    assert_eq!(
        reset
            .turn("do it", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(reset.provider.requests().len(), 6);
    let reset_log = reset.log().await;
    assert_eq!(notices_logged(&reset_log).len(), 4);
    assert_eq!(checks_logged(&reset_log), 0);
    assert_eq!(last_answer(&reset).await.as_deref(), Some("draft"));

    // An empty turn after the completion check gets no second check.
    let after = fixture(
        "empty-turn-after-check",
        FakeProvider::scripted_turns(vec![
            call("todo", json!({"ops": []})),
            text("draft"),
            thinking_only("checking", Some(12)),
            text("final"),
            text("unreached"),
        ]),
    )
    .await;
    assert_eq!(
        after
            .turn("do it", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    after
        .engine()
        .await
        .inject_system_message(after.session, kernel::COMPLETION_CHECK.into())
        .await
        .unwrap();
    assert_eq!(
        after
            .turn("follow-up", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(after.provider.requests().len(), 4);
    let after_log = after.log().await;
    assert_eq!(checks_logged(&after_log), 1);
    assert_eq!(notices_logged(&after_log).len(), 1);
    assert_eq!(last_answer(&after).await.as_deref(), Some("final"));
}

// ============================================================================
// 3. Retries & stream breaks
// ============================================================================

enum Attempt {
    Play,
    Open(ProviderError),
    Stream(Vec<FakeStep>, ProviderError),
    UnfinishedTool(Vec<FakeStep>, ProviderError),
    Break(Vec<FakeStep>, ProviderError),
}

struct Flaky {
    fake: FakeProvider,
    failures: Mutex<VecDeque<Attempt>>,
    requests: Mutex<Vec<CompletionRequest>>,
    clock: RetryClock,
}

#[async_trait::async_trait]
impl Provider for Flaky {
    fn id(&self) -> &str {
        self.fake.id()
    }

    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities> {
        self.fake.capabilities(model)
    }

    async fn stream(
        &self,
        req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        self.clock.finish_wait();
        self.requests.lock().unwrap().push(req.clone());
        let attempt = self.failures.lock().unwrap().pop_front();
        let (partial, error, finished, tool_input_only) = match attempt {
            None | Some(Attempt::Play) => return self.fake.stream(req, session, message).await,
            Some(Attempt::Open(error)) => {
                self.clock.pause();
                return Err(error);
            }
            Some(Attempt::Stream(partial, error)) => (partial, error, false, false),
            Some(Attempt::UnfinishedTool(partial, error)) => (partial, error, false, true),
            Some(Attempt::Break(script, error)) => (script, error, true, false),
        };
        let mut events = FakeProvider::materialize(&partial, session, message);
        if tool_input_only {
            events.truncate(2);
        } else if !finished {
            events.pop();
        }
        let clock = self.clock.clone();
        let items = events
            .into_iter()
            .map(Ok)
            .chain([Err(error)])
            .inspect(move |item| {
                if item.is_err() {
                    clock.pause();
                }
            });
        Ok(Box::pin(futures::stream::iter(items)))
    }
}

fn server_error(message: &str) -> ProviderError {
    ProviderError::HttpStatus {
        status: 500,
        message: format!("in-stream error (server_error): {message}"),
        retry_after: None,
    }
}

fn body_break() -> ProviderError {
    ProviderError::StreamInterrupted("Transport error: error decoding response body".into())
}

async fn flaky_fixture(
    name: &str,
    fake: Vec<Vec<FakeStep>>,
    failures: Vec<Attempt>,
) -> (Fixture, Arc<Flaky>) {
    static RETRY_SUBSCRIBER: std::sync::Once = std::sync::Once::new();
    RETRY_SUBSCRIBER.call_once(|| tracing::subscriber::set_global_default(RetryEvents).unwrap());
    let mut fx = fixture(name, FakeProvider::scripted_turns(Vec::new())).await;
    let flaky = Arc::new(Flaky {
        fake: FakeProvider::scripted_turns(fake),
        failures: Mutex::new(failures.into()),
        requests: Mutex::default(),
        clock: RetryClock::default(),
    });
    fx.router = ProviderRouter::new().with(flaky.clone());
    (fx, flaky)
}

#[derive(Clone, Default)]
struct RetryClock(Arc<Mutex<RetryClockState>>);

#[derive(Default)]
struct RetryClockState {
    pending: Option<PendingWait>,
    waits: Vec<Duration>,
}

struct PendingWait {
    started: tokio::time::Instant,
    hold_clock: Option<tokio::sync::oneshot::Sender<()>>,
}

impl RetryClock {
    fn pause(&self) {
        tokio::time::pause();
        let (hold_clock, done) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _ = done.blocking_recv();
        });
        self.0.lock().unwrap().pending = Some(PendingWait {
            started: tokio::time::Instant::now(),
            hold_clock: Some(hold_clock),
        });
    }

    fn finish_wait(&self) {
        let mut state = self.0.lock().unwrap();
        if let Some(wait) = state.pending.take() {
            if wait.hold_clock.is_none() {
                state.waits.push(wait.started.elapsed());
            }
            tokio::time::resume();
        }
    }

    fn assert_waits(&self, seconds: &[u64]) {
        let state = self.0.lock().unwrap();
        assert_eq!(state.waits.len(), seconds.len(), "{:?}", state.waits);
        for (&actual, &seconds) in state.waits.iter().zip(seconds) {
            let expected = Duration::from_secs(seconds);
            assert!(
                (expected..=expected + Duration::from_millis(1)).contains(&actual),
                "expected {expected:?}, waited {actual:?}"
            );
        }
    }
}

tokio::task_local! {
    static ACTIVE_RETRY_CLOCK: RetryClock;
}

struct RetryEvents;

impl tracing::Subscriber for RetryEvents {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.name() == "round_retry"
    }

    fn event(&self, _: &tracing::Event<'_>) {
        let _ = ACTIVE_RETRY_CLOCK.try_with(|clock| {
            let mut state = clock.0.lock().unwrap();
            let wait = state.pending.as_mut().unwrap();
            drop(wait.hold_clock.take());
        });
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        unreachable!("only round_retry is enabled")
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

impl Flaky {
    async fn turn(&self, fx: &Fixture, prompt: &str) -> Result<FinishReason, CoreError> {
        let cancel = CancellationToken::new();
        let finish = ACTIVE_RETRY_CLOCK
            .scope(self.clock.clone(), fx.turn(prompt, &cancel))
            .await;
        self.clock.finish_wait();
        finish
    }
}

async fn transient_open_stream_and_interrupted_failures_retry_same_request() {
    // 1. In-stream 500 retries the same request and view, recording error summary.
    let (fx, flaky) = flaky_fixture(
        "retry-transient",
        vec![
            vec![
                FakeStep::Reasoning("plan the todo".into()),
                FakeStep::ToolCall {
                    name: "todo".into(),
                    input: json!({"ops": []}),
                },
            ],
            text("done"),
            text("checked"),
        ],
        vec![
            Attempt::Play,
            Attempt::Stream(Vec::new(), server_error("upstream unreachable")),
        ],
    )
    .await;
    assert_eq!(flaky.turn(&fx, "plan").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&[5]);
    let requests = flaky.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 3);
    assert_eq!(format!("{:?}", requests[1]), format!("{:?}", requests[2]));
    assert!(
        assistant_parts(&requests[2])
            .any(|p| matches!(p, Part::Reasoning { text, .. } if text == "plan the todo"))
    );
    let log = fx.log().await;
    let steps: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::StepFinished {
                step,
                finish,
                error,
                ..
            } => Some((*step, *finish, error.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(steps[1].0, 1);
    assert_eq!(steps[1].1, FinishReason::Error);
    assert!(
        steps[1]
            .2
            .as_deref()
            .is_some_and(|d| d.contains("upstream unreachable"))
    );
    assert_eq!(steps[2], (2, FinishReason::Stop, None));
    let views: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::StepStarted { step, view, .. } if [1, 2].contains(step) => view.clone(),
            _ => None,
        })
        .collect();
    assert_eq!(views.len(), 2);
    assert_eq!(views[0], views[1]);

    // 2. Open transport + 429 failures retry with backoff [5, 10] without creating extra steps.
    let (fx, flaky) = flaky_fixture(
        "retry-open",
        vec![
            tool_round("todo", json!({"ops": []})),
            text("done"),
            text("checked"),
        ],
        vec![
            Attempt::Play,
            Attempt::Open(ProviderError::Transport("connection lost".into())),
            Attempt::Open(ProviderError::HttpStatus {
                status: 429,
                message: "rate limited".into(),
                retry_after: None,
            }),
        ],
    )
    .await;
    assert_eq!(flaky.turn(&fx, "hi").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&[5, 10]);
    let reqs = flaky.requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 4);
    for req in &reqs[2..4] {
        assert_eq!(format!("{req:?}"), format!("{:?}", reqs[1]));
    }
    let step_events: Vec<_> = fx
        .log()
        .await
        .into_iter()
        .filter_map(|e| match e {
            Event::StepStarted { step, .. } => Some((step, None)),
            Event::StepFinished { step, finish, .. } => Some((step, Some(finish))),
            _ => None,
        })
        .collect();
    assert_eq!(
        step_events,
        [
            (0, None),
            (0, Some(FinishReason::ToolCalls)),
            (1, None),
            (1, Some(FinishReason::Stop)),
        ]
    );

    // 3. Stream interruption before any part is retried.
    let (fx, flaky) = flaky_fixture(
        "retry-interrupted",
        vec![text("done")],
        vec![
            Attempt::Stream(
                Vec::new(),
                ProviderError::StreamInterrupted("stalled stream: no SSE frame within 300s".into()),
            ),
            Attempt::Stream(Vec::new(), server_error("upstream unreachable")),
        ],
    )
    .await;
    assert_eq!(flaky.turn(&fx, "hi").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&[5, 10]);
    assert_eq!(flaky.requests.lock().unwrap().len(), 3);
}

async fn non_transient_and_deadline_blocked_failures_do_not_retry() {
    for (case, attempt, expected) in [
        (
            "open-400",
            Attempt::Open(ProviderError::HttpStatus {
                status: 400,
                message: "bad request".into(),
                retry_after: None,
            }),
            "http status 400: bad request",
        ),
        (
            "stream-400",
            Attempt::Stream(
                Vec::new(),
                ProviderError::HttpStatus {
                    status: 400,
                    message: "in-stream error (invalid_request_error): bad".into(),
                    retry_after: None,
                },
            ),
            "http status 400: in-stream error (invalid_request_error): bad",
        ),
    ] {
        let (fx, flaky) = flaky_fixture(case, vec![text("unreached")], vec![attempt]).await;
        let error = flaky.turn(&fx, "hi").await.expect_err("400 ends the run");
        assert_eq!(error.to_string(), expected, "{case}");
        flaky.clock.assert_waits(&[]);
        assert_eq!(flaky.requests.lock().unwrap().len(), 1, "{case}");
    }

    // Retry wait that would cross Final is skipped.
    let (fx, flaky) = flaky_fixture(
        "retry-deadline",
        vec![text("unreached")],
        vec![Attempt::Stream(
            Vec::new(),
            server_error("upstream unreachable"),
        )],
    )
    .await;
    let deadline = deadline::install_scoped(Duration::from_secs(94));
    assert_eq!(deadline.stage(), Stage::Normal);
    assert!(deadline.remaining() < deadline.final_window() + Duration::from_secs(5));
    let error = flaky
        .turn(&fx, "hi")
        .await
        .expect_err("retry wait would reach Final");
    assert_eq!(
        error.to_string(),
        "http status 500: in-stream error (server_error): upstream unreachable"
    );
    flaky.clock.assert_waits(&[]);
    assert_eq!(flaky.requests.lock().unwrap().len(), 1);
    assert_eq!(deadline.stage(), Stage::Normal);
}

async fn retry_backoff_nine_attempt_bound_and_round_reset() {
    let backoff = [5, 10, 20, 40, 60, 60, 60, 60];

    // Succeeds on 9th attempt (8 failures).
    let (fx, flaky) = flaky_fixture(
        "retry-ninth-ok",
        vec![text("done")],
        (1..=8)
            .map(|i| Attempt::Stream(Vec::new(), server_error(&format!("attempt {i}"))))
            .collect(),
    )
    .await;
    assert_eq!(flaky.turn(&fx, "hi").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&backoff);
    assert_eq!(flaky.requests.lock().unwrap().len(), 9);

    // 9th open failure and 9th stream failure both terminate cleanly.
    for (case, open) in [("open", true), ("stream", false)] {
        let failures = (1..=9)
            .map(|i| {
                if open {
                    Attempt::Open(ProviderError::HttpStatus {
                        status: 500,
                        message: format!("attempt {i}"),
                        retry_after: None,
                    })
                } else {
                    Attempt::Stream(Vec::new(), server_error(&format!("attempt {i}")))
                }
            })
            .collect();
        let (fx, flaky) = flaky_fixture(case, vec![text("unreached")], failures).await;
        let err = flaky.turn(&fx, "hi").await.expect_err("9th fails");
        assert!(err.to_string().ends_with("attempt 9"), "{case}: {err}");
        flaky.clock.assert_waits(&backoff);
        let reqs = flaky.requests.lock().unwrap().clone();
        assert_eq!(reqs.len(), 9, "{case}");
        assert!(
            reqs.iter()
                .all(|r| format!("{r:?}") == format!("{:?}", reqs[0]))
        );
    }

    // A completed round resets the retry counter.
    let failures = (1..=18)
        .map(|i| {
            if i == 9 {
                Attempt::Play
            } else {
                Attempt::Stream(Vec::new(), server_error(&format!("attempt {i}")))
            }
        })
        .collect();
    let (fx, flaky) = flaky_fixture(
        "retry-reset",
        vec![call("todo", json!({"ops": []}))],
        failures,
    )
    .await;
    let err = flaky.turn(&fx, "hi").await.expect_err("18th fails");
    assert!(err.to_string().ends_with("attempt 18"));
    flaky
        .clock
        .assert_waits(&[5, 10, 20, 40, 60, 60, 60, 60, 5, 10, 20, 40, 60, 60, 60, 60]);
    assert_eq!(flaky.requests.lock().unwrap().len(), 18);
}

async fn stream_cut_after_partial_output_retries_cleanly_and_keeps_last_on_exhaustion() {
    // Reasoning-only partial output (before any visible text) retries cleanly on a
    // transient 500, discards the partial reasoning part, and reproduces every cut SHA-256.
    let (fx, flaky) = flaky_fixture(
        "retry-partial",
        vec![
            vec![
                FakeStep::Reasoning("plan the todo".into()),
                FakeStep::ToolCall {
                    name: "todo".into(),
                    input: json!({"ops": []}),
                },
            ],
            text("done"),
            text("checked"),
        ],
        vec![
            Attempt::Play,
            Attempt::Stream(
                vec![FakeStep::Reasoning("half a thought".into())],
                server_error("retryable before visible text"),
            ),
        ],
    )
    .await;
    assert_eq!(flaky.turn(&fx, "plan").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&[5]);
    let requests = flaky.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 3);
    assert_eq!(format!("{:?}", requests[1]), format!("{:?}", requests[2]));
    for req in &requests[2..] {
        let sent = format!("{req:?}");
        assert!(!sent.contains("half a thought"));
    }
    let envelopes = fx.store.replay(fx.session).await.unwrap();
    let log: Vec<_> = envelopes.iter().map(|e| e.event.clone()).collect();
    assert!(
        log.iter()
            .any(|e| matches!(e, Event::ReasoningReplace { text, .. } if text == "half a thought"))
    );
    // Each recorded cut reproduces its live request SHA-256.
    let mut attempts = 0;
    for envelope in &envelopes {
        let Event::StepStarted { view, .. } = &envelope.event else {
            continue;
        };
        let recorded = view.as_ref().expect("step has view");
        let end = envelopes.partition_point(|entry| entry.seq <= recorded.cut);
        let projection = Projection::from_events(&envelopes[..end]);
        let rebuilt = kernel::request::request(
            &View {
                projection: &projection,
            },
            requests[attempts].system.as_deref().unwrap(),
            requests[attempts].tools.clone(),
            &fx.model,
            &AgentName::new(hya_backend::engine::BARE_AGENT_ID),
            &AttachmentData::new(),
            None,
        );
        assert_eq!(
            kernel::request::request_sha256(&rebuilt).unwrap(),
            recorded.request_sha256
        );
        assert_eq!(format!("{rebuilt:?}"), format!("{:?}", requests[attempts]));
        attempts += 1;
    }
    assert_eq!(attempts, 3);

    // Single visible-output boundary: both interrupted-body AND transient 5xx mid-stream
    // errors after visible text must NOT retry or discard emitted text.
    for (name, err) in [
        ("visible-output-interruption", body_break()),
        (
            "visible-output-transient",
            server_error("transient after visible text"),
        ),
    ] {
        let (visible, interrupted) = flaky_fixture(
            name,
            vec![text("unreached")],
            vec![Attempt::Stream(
                vec![FakeStep::Text("partial answer".into())],
                err,
            )],
        )
        .await;
        assert!(matches!(
            interrupted.turn(&visible, "plan").await,
            Err(CoreError::Provider(_))
        ));
        interrupted.clock.assert_waits(&[]);
        assert_eq!(interrupted.requests.lock().unwrap().len(), 1);
        assert_eq!(
            last_answer(&visible).await.as_deref(),
            Some("partial answer")
        );
        assert!(
            !visible
                .log()
                .await
                .iter()
                .any(|e| matches!(e, Event::PartDeleted { .. }))
        );
    }

    // Exhausting retries after partial output logs all 9 but projects only the 9th.
    let failures = (1..=9)
        .map(|i| {
            Attempt::Stream(
                vec![FakeStep::Reasoning(format!("thought {i}"))],
                server_error(&format!("attempt {i}")),
            )
        })
        .collect();
    let (fx2, flaky2) =
        flaky_fixture("retry-partial-limit", vec![text("unreached")], failures).await;
    let err = flaky2.turn(&fx2, "hi").await.expect_err("9th fails");
    assert!(err.to_string().ends_with("attempt 9"));
    let log2 = fx2.log().await;
    assert_eq!(
        log2.iter()
            .filter(|e| matches!(e, Event::ReasoningReplace { .. }))
            .count(),
        9
    );
    let proj = fx2.store.read_projection(fx2.session).await.unwrap();
    assert!(matches!(
        proj.session.messages.last().unwrap().parts.as_slice(),
        [hya_native_v3_wire::domain::PartProjection::Reasoning { text, .. }] if text == "thought 9"
    ));
}

async fn stream_cut_during_or_after_tool_call_never_executes_uncommitted_tool() {
    // 1. A confirmed call bars replay; the turn closes it without execution.
    let command = json!({"command": "echo ran >> count.txt"});
    let (fx, flaky) = flaky_fixture(
        "retry-after-tool-call",
        vec![call("bash", command.clone()), text("done"), text("checked")],
        vec![Attempt::Stream(tool_round("bash", command), body_break())],
    )
    .await;
    assert!(matches!(
        flaky.turn(&fx, "count").await,
        Err(CoreError::Provider(error)) if matches!(*error, ProviderError::StreamInterrupted(_))
    ));
    flaky.clock.assert_waits(&[]);
    assert_eq!(flaky.requests.lock().unwrap().len(), 1);
    assert!(!fx.dir.join("count.txt").exists());
    let log = fx.log().await;
    let calls: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::ToolCallRequested { call, .. } => Some(*call),
            _ => None,
        })
        .collect();
    let results: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult { call, .. } | Event::ToolError { call, .. } => Some(*call),
            _ => None,
        })
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(results, [calls[0]]);

    // 2. Cut during tool input: PartDeleted emitted and tool never runs.
    let (fx2, flaky2) = flaky_fixture(
        "retry-tool-input",
        vec![text("done")],
        vec![Attempt::UnfinishedTool(
            call("bash", json!({"command": "echo ran >> count.txt"})),
            body_break(),
        )],
    )
    .await;
    assert_eq!(flaky2.turn(&fx2, "hi").await.unwrap(), FinishReason::Stop);
    flaky2.clock.assert_waits(&[5]);
    assert!(!fx2.dir.join("count.txt").exists());
    let log2 = fx2.log().await;
    let started = log2
        .iter()
        .find_map(|e| match e {
            Event::ToolInputStart { part, .. } => Some(*part),
            _ => None,
        })
        .unwrap();
    assert!(
        log2.iter()
            .any(|e| matches!(e, Event::PartDeleted { part, .. } if *part == started))
    );
}

async fn stream_break_after_final_frame_completes_text_and_tool_rounds() {
    // Text round completes without retry or deletion.
    let (fx, flaky) = flaky_fixture(
        "break-after-text",
        vec![text("unreached")],
        vec![Attempt::Break(
            vec![
                FakeStep::Text("the answer".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
            body_break(),
        )],
    )
    .await;
    assert_eq!(flaky.turn(&fx, "hi").await.unwrap(), FinishReason::Stop);
    flaky.clock.assert_waits(&[]);
    assert_eq!(flaky.requests.lock().unwrap().len(), 1);
    assert!(
        !fx.log()
            .await
            .iter()
            .any(|e| matches!(e, Event::PartDeleted { .. }))
    );
    assert_eq!(last_answer(&fx).await.as_deref(), Some("the answer"));

    // Tool round completes and runs its tool.
    let (fx2, flaky2) = flaky_fixture(
        "break-after-tool",
        vec![text("done"), text("checked")],
        vec![Attempt::Break(
            tool_round("bash", json!({"command": "echo ran >> count.txt"})),
            body_break(),
        )],
    )
    .await;
    assert_eq!(
        flaky2.turn(&fx2, "count").await.unwrap(),
        FinishReason::Stop
    );
    flaky2.clock.assert_waits(&[]);
    assert_eq!(
        std::fs::read_to_string(fx2.dir.join("count.txt")).unwrap(),
        "ran\n"
    );
    assert_eq!(flaky2.requests.lock().unwrap().len(), 2);
    assert!(
        !fx2.log()
            .await
            .iter()
            .any(|e| matches!(e, Event::PartDeleted { .. }))
    );
}

async fn cancel_during_retry_wait_ends_run_with_parts_deleted() {
    let (fx, flaky) = flaky_fixture(
        "retry-cancelled-wait",
        vec![text("unreached")],
        vec![Attempt::Stream(
            vec![FakeStep::Reasoning("half a thought".into())],
            server_error("retryable"),
        )],
    )
    .await;
    let cancel = CancellationToken::new();
    let publish = |envelope: Envelope| {
        if matches!(envelope.event, Event::PartDeleted { .. }) {
            cancel.cancel();
        }
    };
    let error = fx
        .turn_with_publish("hi", &cancel, &publish)
        .await
        .expect_err("cancelled wait ends run");
    flaky.clock.finish_wait();
    assert!(matches!(error, CoreError::Cancelled));
    assert_eq!(flaky.requests.lock().unwrap().len(), 1);
    assert_eq!(
        fx.log()
            .await
            .iter()
            .filter(|e| matches!(e, Event::PartDeleted { .. }))
            .count(),
        1
    );
    let projection = fx.store.read_projection(fx.session).await.unwrap();
    assert!(projection.session.messages.last().unwrap().parts.is_empty());
}

// ============================================================================
// 4. Builtin read, edit, and image attachments
// ============================================================================

async fn read_image_reaches_model_once_live_and_replayed_and_handles_oversized() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let mut looked = text("A board.");
    looked.extend(call("todo", json!({"ops": []})));
    let fx = fixture(
        "read-image",
        FakeProvider::scripted_turns(vec![
            call("read", json!({"path": "board.data"})),
            call("todo", json!({"ops": []})),
            looked,
            text("done"),
        ]),
    )
    .await;
    std::fs::write(
        fx.dir.join("board.data"),
        STANDARD.decode(BOARD_PNG).unwrap(),
    )
    .unwrap();
    assert_eq!(
        fx.turn("look at the board", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let requests = fx.provider.requests();
    assert!(requests.len() >= 4);
    let wire: Vec<serde_json::Value> = requests
        .iter()
        .map(|req| {
            OpenAiChatProtocol
                .encode_for_model(req, None, true)
                .unwrap()
        })
        .collect();
    // The read's image follows its tool message as a user message.
    let messages = wire[1]["messages"].as_array().unwrap();
    let tool = messages
        .iter()
        .position(|message| message["role"] == "tool")
        .unwrap();
    assert_eq!(messages[tool + 1]["role"], "user");
    assert_eq!(
        messages[tool + 1]["content"][1],
        json!({"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{BOARD_PNG}")}})
    );
    for (later, request) in wire[2..].iter().zip(&requests[2..]) {
        let s = later.to_string();
        assert!(!s.contains(BOARD_PNG));
        assert!(s.contains("Image file (image/png, 80 bytes).\\n\\n[Earlier image omitted."));
        let internal = serde_json::to_string(&request.messages).unwrap();
        assert!(!internal.contains(BOARD_PNG));
    }
    let envelopes = fx.store.replay(fx.session).await.unwrap();
    for (step, sent) in wire.iter().enumerate().skip(1) {
        let started = envelopes
            .iter()
            .position(
                |e| matches!(e.event, Event::StepStarted { step: s, .. } if s as usize == step),
            )
            .unwrap();
        let projection = Projection::from_events(&envelopes[..started]);
        let rebuilt = kernel::request::request(
            &View {
                projection: &projection,
            },
            requests[step].system.as_deref().unwrap(),
            requests[step].tools.clone(),
            &fx.model,
            &AgentName::new(hya_backend::engine::BARE_AGENT_ID),
            &AttachmentData::new(),
            None,
        );
        assert_eq!(
            OpenAiChatProtocol
                .encode_for_model(&rebuilt, None, true)
                .unwrap(),
            *sent
        );
    }

    // Oversized image returns resize guidance without attachment.
    let over = fixture(
        "read-oversized-image",
        FakeProvider::scripted_turns(vec![call("read", json!({"path": "big.png"})), text("done")]),
    )
    .await;
    let mut big = b"\x89PNG\r\n\x1a\n".to_vec();
    big.resize(1_572_814, 0);
    std::fs::write(over.dir.join("big.png"), big).unwrap();
    assert_eq!(
        over.turn("look", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let reqs = over.provider.requests();
    let output = assistant_parts(&reqs[1])
        .find_map(|p| match p {
            Part::Tool {
                name,
                state: ToolPartState::Completed { output, .. },
                ..
            } if name.as_str() == "read" => Some(output),
            _ => None,
        })
        .unwrap();
    assert!(output.get("attachments").is_none());
    let notice = output["output"].as_str().unwrap();
    assert!(notice.contains("1572814 bytes"));
    assert!(notice.contains("1572813 bytes"));
    assert!(notice.contains("Downscale or crop"));
}

async fn large_image_result_stays_below_rewrite_pressure() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let fx = fixture(
        "large-image-pressure",
        FakeProvider::scripted_turns(vec![
            call("read", json!({"path": "board.png"})),
            text("done"),
            text("checked"),
        ])
        .with_max_context(9_000)
        .with_tool_images(),
    )
    .await;
    // Preserve a realistic large transport payload with a valid PNG prefix.
    let mut png = STANDARD.decode(BOARD_PNG).unwrap();
    png.resize(384 * 1024, 0);
    std::fs::write(fx.dir.join("board.png"), png).unwrap();

    assert_eq!(
        fx.turn("look", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        [
            goal_checkpoints(&requests[0]),
            goal_checkpoints(&requests[1])
        ],
        [0, 1]
    );
    assert!(assistant_parts(&requests[1]).any(|part| matches!(
        part,
        Part::Tool { state: ToolPartState::Completed { output, .. }, .. }
        if output["attachments"][0]["url"].as_str().is_some_and(|url| url.len() > 500_000)
    )));
    assert!(compactions(&fx.log().await).is_empty());
}

// ============================================================================
// 5. Builtin bash: cancel, background/timeout, budget share/cap, shutdown, output
// ============================================================================

struct PidFile(PathBuf);

impl Drop for PidFile {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(&self.0)
            && let Ok(pid) = pid.trim().parse::<libc::pid_t>()
            && pid > 0
        {
            // SAFETY: positive PID belongs to the test's command.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
}

struct BashGroupFile(PathBuf);

impl Drop for BashGroupFile {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(&self.0)
            && let Ok(pid) = pid.trim().parse::<libc::pid_t>()
            && pid > 0
        {
            // SAFETY: positive group ID belongs to the test's command.
            unsafe { libc::killpg(pid, libc::SIGKILL) };
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn bash_pipe_holder_and_detached_writer_cleanup_suite() {
    const CAP: u64 = 128 * 1024;
    hya_backend::core_kernel::kernel::tools::with_bash_max_capture(CAP, async {
        bash_stops_capture_writers_after_the_shell_exits().await;
        bash_stops_separate_group_writer(true).await;
        bash_stops_separate_group_writer(false).await;
        bash_closes_pipes_passed_to_a_preexisting_daemon().await;
        bash_stops_detached_writers_on_timeout_and_cancellation().await;
        bash_closes_pipes_to_nondumpable_writers(CAP).await;
    })
    .await;
}

#[cfg(target_os = "linux")]
async fn bash_stops_capture_writers_after_the_shell_exits() {
    let dir = super::support::TestDir::new("kernel-tool");
    let pid_file = PidFile(dir.path().join("writer.pid"));
    let bash = builtin_tool("bash");
    let ctx = tool_ctx(dir.path(), &CancellationToken::new());
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        bash.execute(
            &ctx,
            json!({"command": r#"
python3 -c '
import os, time
while not os.path.exists("write"):
    time.sleep(0.01)
chunk = b"x" * 16384
for _ in range(64):
    os.write(1, chunk)
time.sleep(30)
' & echo $! > writer.pid
echo started
"#}),
        ),
    )
    .await
    .expect("the writer must not delay the foreground result")
    .unwrap();
    assert!(
        tool_result_text(&result)
            .starts_with("started\n[exit code: 0]\n[Foreground Bash left processes running.")
    );
    let pid = std::fs::read_to_string(&pid_file.0).unwrap();
    let proc_stat = format!("/proc/{}/stat", pid.trim());
    assert!(
        !std::fs::read_to_string(&proc_stat)
            .unwrap()
            .contains(") Z ")
    );
    // The child starts filling the capture only after the tool has returned.
    std::fs::write(dir.path().join("write"), []).unwrap();
    assert_capture_writer_stopped(&proc_stat).await;
}

#[cfg(target_os = "linux")]
async fn bash_stops_separate_group_writer(background: bool) {
    let dir = super::support::TestDir::new("kernel-tool");
    let pid_file = PidFile(dir.path().join("writer.pid"));
    let bash = builtin_tool("bash");
    let ctx = tool_ctx(dir.path(), &CancellationToken::new());
    let writer = r#"python3 -c '
import os, time
os.setsid()
with open("writer.tmp", "w") as f:
    print(os.getpid(), file=f)
os.rename("writer.tmp", "writer.pid")
while not os.path.exists("write"):
    time.sleep(0.01)
chunk = b"x" * 16384
for _ in range(64):
    os.write(1, chunk)
time.sleep(30)
'"#;
    let command = if background {
        format!("{writer} & while [ ! -f writer.pid ]; do sleep 0.01; done; echo started")
    } else {
        format!("touch write; {writer}; echo finished")
    };
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        bash.execute(&ctx, json!({"command": command, "timeout": 8})),
    )
    .await
    .unwrap()
    .unwrap();
    let pid = std::fs::read_to_string(&pid_file.0).unwrap();
    let proc_stat = format!("/proc/{}/stat", pid.trim());
    if background {
        assert!(
            tool_result_text(&result)
                .starts_with("started\n[exit code: 0]\n[Foreground Bash left processes running.")
        );
        std::fs::write(dir.path().join("write"), []).unwrap();
    } else {
        assert_eq!(result["exit_code"], Value::Null);
        assert!(result.get("timed_out").is_none());
    }
    assert_capture_writer_stopped(&proc_stat).await;
}

#[cfg(target_os = "linux")]
async fn bash_closes_pipes_passed_to_a_preexisting_daemon() {
    for stop in ["cap", "timeout"] {
        let dir = super::support::TestDir::new("kernel-tool");
        let mut daemon = tokio::process::Command::new("python3")
            .kill_on_drop(true)
            .current_dir(dir.path())
            .args([
                "-c",
                r#"
import array, os, socket, sys, time
with socket.socket(socket.AF_UNIX) as s:
    s.bind("sock")
    s.listen()
    open("listening", "w").close()
    with s.accept()[0] as conn:
        _, fds, _, _ = conn.recvmsg(1, socket.CMSG_SPACE(4))
    fd = array.array("i", fds[0][2])[0]
    if sys.argv[1] == "timeout":
        while not os.path.exists("probe"):
            time.sleep(0.01)
    try:
        for _ in range(64 if sys.argv[1] == "cap" else 1):
            chunk = b"x" * 16384
            while chunk:
                chunk = chunk[os.write(fd, chunk):]
    except BrokenPipeError:
        open("pipe.closed", "w").close()
    time.sleep(30)
"#,
                stop,
            ])
            .spawn()
            .unwrap();
        wait_for_bash_test_file(&dir.path().join("listening")).await;
        // Put the daemon in an older kernel clock tick than the shell.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let result = builtin_tool("bash")
            .execute(
                &ctx,
                json!({"timeout": if stop == "cap" { 8 } else { 1 }, "command": r#"
python3 -c '
import array, socket
with socket.socket(socket.AF_UNIX) as s:
    s.connect("sock")
    s.sendmsg([b"x"], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", [1]))])
'
sleep 30
"#}),
            )
            .await
            .unwrap();
        if stop == "cap" {
            assert!(result["status"].is_string(), "{result}");
        } else {
            assert_eq!(result["metadata"]["timedOut"], true);
        }
        assert!(
            daemon.try_wait().unwrap().is_none(),
            "{stop}: pre-existing daemon was killed"
        );
        std::fs::write(dir.path().join("probe"), []).unwrap();
        wait_for_bash_test_file(&dir.path().join("pipe.closed")).await;
        daemon.kill().await.unwrap();
    }
}

#[cfg(target_os = "linux")]
async fn bash_stops_detached_writers_on_timeout_and_cancellation() {
    for (launcher, cancel_call) in [("timeout 30", false), ("setsid", true)] {
        let dir = super::support::TestDir::new("kernel-tool");
        let pid_file = PidFile(dir.path().join("writer.pid"));
        let cancel = CancellationToken::new();
        let ctx = tool_ctx(dir.path(), &cancel);
        let bash = builtin_tool("bash");
        let command = format!(
            r#"{launcher} python3 -c '
import os, time
open("writer.tmp", "w").write(str(os.getpid()))
os.rename("writer.tmp", "writer.pid")
time.sleep(30)
'; echo finished"#
        );
        let call = bash.execute(
            &ctx,
            json!({"command": command, "timeout": if cancel_call { 15 } else { 2 }}),
        );
        let trigger = async {
            wait_for_bash_test_file(&pid_file.0).await;
            if cancel_call {
                cancel.cancel();
            }
        };
        let (result, ()) = tokio::join!(call, trigger);
        if cancel_call {
            assert!(matches!(result, Err(ToolError::Cancelled)));
        } else {
            assert_eq!(result.unwrap()["metadata"]["timedOut"], true);
        }
        let pid = std::fs::read_to_string(&pid_file.0).unwrap();
        assert_capture_writer_stopped(&format!("/proc/{pid}/stat")).await;
    }
}

#[cfg(target_os = "linux")]
async fn bash_closes_pipes_to_nondumpable_writers(cap_bytes: u64) {
    for background in [false, true] {
        let dir = super::support::TestDir::new("kernel-tool");
        let pid_file = PidFile(dir.path().join("writer.pid"));
        let writer = r#"setsid python3 -c '
import ctypes, os, time
assert ctypes.CDLL(None).prctl(4, 0, 0, 0, 0) == 0
open("writer.tmp", "w").write(str(os.getpid()))
os.rename("writer.tmp", "writer.pid")
while not os.path.exists("write"):
    time.sleep(0.01)
try:
    for _ in range(64):
        chunk = b"x" * 16384
        while chunk:
            chunk = chunk[os.write(1, chunk):]
except BrokenPipeError:
    open("pipe.closed", "w").close()
else:
    time.sleep(30)
'"#;
        let command = if background {
            format!("{writer} & while [ ! -f writer.pid ]; do sleep 0.01; done; echo started")
        } else {
            format!("touch write; {writer}; echo finished")
        };
        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let result = builtin_tool("bash")
            .execute(&ctx, json!({"command": command, "timeout": 8}))
            .await
            .unwrap();
        if background {
            assert_eq!(result["output"], "started\n[exit code: 0]");
            std::fs::write(dir.path().join("write"), []).unwrap();
        } else {
            assert!(result["status"].is_string(), "{result}");
            let path = result["metadata"]["outputPath"].as_str().unwrap();
            assert_eq!(std::fs::metadata(path).unwrap().len(), cap_bytes);
        }
        wait_for_bash_test_file(&dir.path().join("pipe.closed")).await;
        let pid = std::fs::read_to_string(&pid_file.0).unwrap();
        assert_capture_writer_stopped(&format!("/proc/{pid}/stat")).await;
    }
}

/// An rclone FUSE mount. Dropping it resumes, unmounts, and reaps the server.
#[cfg(target_os = "linux")]
struct FuseMount {
    server: std::process::Child,
    mnt: PathBuf,
}

#[cfg(target_os = "linux")]
impl FuseMount {
    /// Returns `None` when the host has no rclone or cannot mount FUSE.
    fn rclone(src: &Path, mnt: &Path) -> Option<Self> {
        let server = std::process::Command::new("rclone")
            .args(["mount", "--config", "/dev/null", "--attr-timeout", "0s"])
            .args([src, mnt])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .ok()?;
        let mut fuse = Self {
            server,
            mnt: mnt.to_path_buf(),
        };
        let entry = format!(" {} ", mnt.display());
        for _ in 0..100 {
            if std::fs::read_to_string("/proc/self/mountinfo")
                .ok()?
                .contains(&entry)
            {
                return Some(fuse);
            }
            if fuse.server.try_wait().ok()?.is_some() {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }

    fn signal(&self, signal: libc::c_int) {
        // SAFETY: the server is this test's unreaped child.
        unsafe { libc::kill(self.server.id() as libc::pid_t, signal) };
    }
}

#[cfg(target_os = "linux")]
impl Drop for FuseMount {
    fn drop(&mut self) {
        self.signal(libc::SIGCONT);
        let _ = std::process::Command::new("fusermount3")
            .args(["-u", "-z"])
            .arg(&self.mnt)
            .status();
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "nightly OS FUSE fault test"]
async fn bash_timeout_and_cancellation_ignore_files_on_stalled_fuse() {
    for cancel_call in [false, true] {
        let dir = super::support::TestDir::new("kernel-tool");
        let (src, mnt) = (dir.path().join("src"), dir.path().join("mnt"));
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&mnt).unwrap();
        std::fs::write(src.join("file"), "x").unwrap();
        let Some(fuse) = FuseMount::rclone(&src, &mnt) else {
            eprintln!("skipping: rclone cannot mount FUSE on this host");
            return;
        };
        let cancel = CancellationToken::new();
        let ctx = tool_ctx(dir.path(), &cancel);
        let bash = builtin_tool("bash");
        let call = bash.execute(
            &ctx,
            json!({"command": "touch started; sleep 30", "timeout": if cancel_call { 15 } else { 2 }}),
        );
        let trigger = async {
            wait_for_bash_test_file(&dir.path().join("started")).await;
            // An unrelated process, newer than the Bash leader, holds a file on the mount.
            let holder = tokio::process::Command::new("sh")
                .args(["-c", r#"exec 3<"$0"; touch "$1"; exec sleep 30"#])
                .arg(mnt.join("file"))
                .arg(dir.path().join("held"))
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            wait_for_bash_test_file(&dir.path().join("held")).await;
            fuse.signal(libc::SIGSTOP);
            if cancel_call {
                cancel.cancel();
            }
            holder
        };
        let (result, mut holder) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(call, trigger)
        })
        .await
        .expect("Bash waited on a stopped FUSE server");
        if cancel_call {
            assert!(matches!(result, Err(ToolError::Cancelled)));
        } else {
            assert_eq!(result.unwrap()["metadata"]["timedOut"], true);
        }
        assert!(
            holder.try_wait().unwrap().is_none(),
            "unrelated holder was killed"
        );
    }
}

/// `path` and its parent directory grant no group or other access.
fn assert_owner_only(path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for p in [path, path.parent().unwrap()] {
        let mode = std::fs::metadata(p).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{} has mode {mode:o}", p.display());
    }
}

#[tokio::test]
async fn bash_does_not_spill_or_log_through_symlinked_dirs() {
    use hya_backend::tool::jobs;

    for link in [".hya", ".hya/tool-output"] {
        let dir = super::support::TestDir::new("kernel-tool");
        let target = super::support::TestDir::new("kernel-tool-target");
        let redirected = if link == ".hya" {
            target.path().join("tool-output")
        } else {
            std::fs::create_dir(dir.path().join(".hya")).unwrap();
            target.path().to_path_buf()
        };
        std::fs::create_dir_all(&redirected).unwrap();
        std::fs::write(redirected.join("tool_1_1_0.txt"), "old").unwrap();
        std::os::unix::fs::symlink(target.path(), dir.path().join(link)).unwrap();

        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let result = builtin_tool("bash")
            .execute(&ctx, json!({"command": "head -c 40000 /dev/zero"}))
            .await
            .unwrap();
        assert_eq!(result["metadata"]["truncated"], true, "{link}");
        let names = |p: &Path| {
            let mut names: Vec<_> = std::fs::read_dir(p)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };
        assert_eq!(names(&redirected), ["tool_1_1_0.txt"], "{link}");
        if link == ".hya" {
            assert_eq!(names(target.path()), ["tool-output"]);
        }
        let path = PathBuf::from(result["metadata"]["outputPath"].as_str().unwrap());
        assert!(!path.starts_with(dir.path()) && !path.starts_with(target.path()));
        assert_eq!(std::fs::read(&path).unwrap(), [0; 40_000]);
        assert_owner_only(&path);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    let bash = builtin_tool("bash");
    for link in [None, Some(".hya"), Some(".hya/jobs")] {
        let dir = super::support::TestDir::new("kernel-tool");
        let target = super::support::TestDir::new("kernel-tool-target");
        match link {
            Some(".hya") => std::os::unix::fs::symlink(target.path(), dir.path().join(".hya")),
            Some(l) => {
                std::fs::create_dir(dir.path().join(".hya")).unwrap();
                std::os::unix::fs::symlink(target.path(), dir.path().join(l))
            }
            None => Ok(()),
        }
        .unwrap();
        let session = SessionId::new();
        let mut ctx = tool_ctx(dir.path(), &CancellationToken::new());
        ctx.session = Some(session);
        let out = bash
            .execute(
                &ctx,
                json!({"command": "echo secret-job-output", "background": true}),
            )
            .await
            .unwrap();
        let id = out["job_id"].as_str().unwrap().to_owned();
        let (_, finished, _) = jobs::hub()
            .wait(
                session,
                Some(std::slice::from_ref(&id)),
                Duration::from_secs(10),
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(finished.len(), 1, "{link:?}");
        let path = PathBuf::from(out["metadata"]["logPath"].as_str().unwrap());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "secret-job-output\n",
            "{link:?}"
        );
        let Some(link) = link else {
            assert_eq!(path, dir.path().join(format!(".hya/jobs/{id}.log")));
            continue;
        };
        let planted: Vec<_> = std::fs::read_dir(target.path()).unwrap().collect();
        assert!(planted.is_empty(), "{link}: {planted:?}");
        assert!(!path.starts_with(dir.path()) && !path.starts_with(target.path()));
        assert_owner_only(&path);
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}

#[cfg(target_os = "linux")]
async fn wait_for_bash_test_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(4), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} did not appear", path.display()));
}

#[cfg(target_os = "linux")]
async fn assert_capture_writer_stopped(proc_stat: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match std::fs::read_to_string(proc_stat) {
                Ok(stat) if stat.contains(") Z ") => break,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                result => {
                    result.unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("an over-limit capture writer survived");
}

async fn bash_result_after_timeout(dir: &Path, input: Value, wait: Duration) -> Value {
    let bash = builtin_tool("bash");
    let ctx = tool_ctx(dir, &CancellationToken::new());
    let call = bash.execute(&ctx, input);
    tokio::pin!(call);
    let ready = dir.join("ready");
    tokio::select! {
        result = &mut call => panic!("returned before ready: {result:?}"),
        () = async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("command started");
        } => {}
    }
    tokio::time::pause();
    tokio::time::advance(wait).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("command timed out")
        .unwrap()
}

fn assert_bash_timeout(result: &Value, waited: &str, budget_capped: bool) {
    assert_eq!(result["exit_code"], Value::Null);
    assert!(result.get("still_running").is_none(), "{result}");
    assert_eq!(result["metadata"]["timedOut"], true);
    let note = result["timed_out"].as_str().unwrap();
    assert!(
        note.contains(&format!("timed out after {waited}")),
        "{note}"
    );
    assert!(note.contains("killed its process group"), "{note}");
    assert!(note.contains("partial changes"), "{note}");
    if budget_capped {
        assert!(!note.contains("larger explicit"), "{note}");
        assert!(
            note.contains("the run's time budget capped the timeout"),
            "{note}"
        );
    } else {
        assert!(
            note.contains("larger explicit `timeout` in seconds"),
            "{note}"
        );
    }
    assert_eq!(
        tool_result_text(result),
        format!("first\nsecond\n[stopped: {note}]")
    );
}

async fn a3_cancel_is_an_observation() {
    let mut round = call("bash", json!({"command": "sleep 30 & echo $! > pid; wait"}));
    round.extend(tool_round("bash", json!({"command": "touch unrun"})));
    let fx = fixture("a3", FakeProvider::scripted_turns(vec![round])).await;
    let cancel = CancellationToken::new();
    let pid_file = fx.dir.join("pid");
    let _sleep = PidFile(pid_file.clone());
    let canceller = tokio::spawn({
        let cancel = cancel.clone();
        let pid_file = pid_file.clone();
        async move {
            while !std::fs::read_to_string(&pid_file).is_ok_and(|pid| pid.ends_with('\n')) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            cancel.cancel();
        }
    });
    let finish = tokio::time::timeout(Duration::from_secs(10), fx.turn("sleep", &cancel))
        .await
        .expect("cancel ends the run");
    canceller.await.unwrap();
    assert_eq!(finish.unwrap(), FinishReason::Cancelled);
    let log = fx.log().await;
    assert_paired(&log);
    assert_eq!(
        tool_errors(&log),
        vec![
            "cancelled",
            "cancelled: the turn stopped before this tool call finished"
        ]
    );
    assert!(!fx.dir.join("unrun").exists());
    assert!(matches!(
        tool_event_order(&log).as_slice(),
        [Event::ToolInputStart { call, .. },
         Event::ToolCallRequested { call: request, .. },
         Event::ToolInputStart { call: pending, .. },
         Event::ToolCallRequested { call: pending_request, .. },
         Event::StepFinished { step: 0, .. },
         Event::ToolError { call: result, value: Some(value), .. },
         Event::ToolError { call: closed, value: Some(close_value), .. }]
            if call == request && call == result && value["error"]["type"] == "cancelled"
                && pending == pending_request && pending == closed && close_value["code"] == "CANCELLED"
    ));
    let pid = std::fs::read_to_string(&pid_file).unwrap();
    let pid: libc::pid_t = pid.trim().parse().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            // SAFETY: signal 0 only checks process liveness.
            let alive = unsafe { libc::kill(pid, 0) } == 0;
            if !alive {
                break;
            }
            #[cfg(target_os = "linux")]
            if std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .is_ok_and(|s| s.contains(") Z "))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child process terminated");
}

async fn bash_syntax_exit_codes_and_pythonunbuffered() {
    let bash = builtin_tool("bash");
    let ctx = tool_ctx(Path::new("."), &CancellationToken::new());
    for (command, code) in [("true", 0), ("kill -TERM $$", 143)] {
        let result = bash
            .execute(&ctx, json!({"command": command}))
            .await
            .unwrap();
        assert_eq!(result["exit_code"], code);
        assert_eq!(tool_result_text(&result), format!("[exit code: {code}]"));
    }
    let unbuf = bash
        .execute(
            &ctx,
            json!({"command": r#"printf '%s' "$PYTHONUNBUFFERED""#}),
        )
        .await
        .unwrap();
    assert_eq!(unbuf["output"], "1\n[exit code: 0]");

    let bash_available = std::process::Command::new("bash")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    let syntax = bash
        .execute(
            &ctx,
            json!({"command": r#"
                printf 'shell\n'
                if [ -n "${BASH_VERSION-}" ]; then
                    eval '[[ word == w* ]] && printf "bash\n"'
                fi
                false | true
            "#}),
        )
        .await
        .unwrap();
    assert_eq!(syntax["exit_code"], 0);
    if bash_available {
        assert_eq!(syntax["output"], "shell\nbash\n[exit code: 0]");
    }
}

async fn bash_background_and_timeout_validation() {
    // A plain `&` job outlives its shell, and timeout=0 is rejected as an input error.
    let fx = fixture(
        "bash-job",
        FakeProvider::scripted_turns(vec![
            call(
                "bash",
                json!({"command": "(while [ ! -e go ]; do sleep 0.01; done; echo done > marker) & echo $! > job; echo started; exit 3"}),
            ),
            call("bash", json!({"command": "true", "timeout": 0})),
            text("ok"),
        ]),
    )
    .await;
    let job = PidFile(fx.dir.join("job"));
    let mut live = fx.engine().await.bus().subscribe();
    let cancel = CancellationToken::new();
    let background = async {
        loop {
            if matches!(live.recv().await.unwrap().event, Event::ToolResult { .. }) {
                break;
            }
        }
        let pid: libc::pid_t = std::fs::read_to_string(&job.0)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: signal 0 probes the child started by the test.
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0, "job stayed alive");
        assert!(!fx.dir.join("marker").exists());
        std::fs::write(fx.dir.join("go"), "").unwrap();
    };
    let (finish, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(fx.turn("run", &cancel), background)
    })
    .await
    .unwrap();
    assert_eq!(finish.unwrap(), FinishReason::Stop);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !fx.dir.join("marker").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("detached `&` job should finish writing marker");
    assert_eq!(
        std::fs::read_to_string(fx.dir.join("marker")).unwrap(),
        "done\n"
    );
    let log = fx.log().await;
    assert_paired(&log);
    let results: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["exit_code"], 3);
    let started = tool_result_text(results[0]);
    assert!(started.starts_with("started\n[exit code: 3]"), "{started}");
    #[cfg(target_os = "linux")]
    assert!(
        started.contains("Foreground Bash left processes running"),
        "{started}"
    );
    assert_eq!(tool_errors(&log).len(), 1);
}

async fn bash_timeout_kills_group_and_returns_partial_output() {
    let schema = builtin_tool("bash").schema();
    assert!(
        schema.input_schema["properties"]["timeout"]["description"]
            .as_str()
            .unwrap()
            .contains("default 120")
    );
    #[cfg(target_os = "linux")]
    let command = format!("readlink /proc/$$/fd/1 > capture-path; {BASH_TIMEOUT_COMMAND}");
    #[cfg(not(target_os = "linux"))]
    let command = BASH_TIMEOUT_COMMAND;
    for (requested, waited) in [(None, 120), (Some(150), 150)] {
        let dir = super::support::TestDir::new("kernel-tool");
        let group = BashGroupFile(dir.path().join("pgid"));
        let mut input = json!({"command": command});
        if let Some(seconds) = requested {
            input["timeout"] = json!(seconds);
        }
        let result =
            bash_result_after_timeout(dir.path(), input, Duration::from_secs(waited)).await;
        assert_bash_timeout(&result, &format!("{waited}s"), false);
        assert!(result["metadata"].get("outputPath").is_none());
        #[cfg(target_os = "linux")]
        {
            let target = std::fs::read_to_string(dir.path().join("capture-path")).unwrap();
            assert!(target.starts_with("pipe:["), "stdout points to {target}");
        }
        let pgid: libc::pid_t = std::fs::read_to_string(&group.0)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: signal 0 probes the reaped group leader.
        assert_eq!(unsafe { libc::kill(pgid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
        let pid = std::fs::read_to_string(dir.path().join("child")).unwrap();
        #[cfg(target_os = "linux")]
        assert_capture_writer_stopped(&format!("/proc/{}/stat", pid.trim())).await;
        #[cfg(not(target_os = "linux"))]
        {
            let child = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", pid.trim()])
                .output()
                .unwrap();
            let state = std::str::from_utf8(&child.stdout).unwrap().trim();
            assert!(
                state.is_empty() || state.starts_with('Z'),
                "child still alive: {state}"
            );
        }
    }
}

struct StoreJobSink {
    store: SessionStore,
    busy: bool,
    wakes: Arc<Mutex<Vec<String>>>,
}

impl hya_backend::tool::jobs::JobSink for StoreJobSink {
    fn record(&self, session: SessionId, event: Event) -> BoxFuture<'static, ()> {
        let store = self.store.clone();
        Box::pin(async move {
            store.append_events(session, vec![event]).await.unwrap();
        })
    }
    fn busy(&self, _: SessionId) -> BoxFuture<'static, bool> {
        let busy = self.busy;
        Box::pin(async move { busy })
    }
    fn wake(
        &self,
        _: SessionId,
        prompt: String,
    ) -> BoxFuture<'static, hya_backend::tool::jobs::WakeOutcome> {
        self.wakes.lock().unwrap().push(prompt);
        Box::pin(async { hya_backend::tool::jobs::WakeOutcome::Ran })
    }
}

fn job_events(log: &[Event]) -> Vec<&Event> {
    log.iter()
        .filter(|e| {
            matches!(
                e,
                Event::JobStarted { .. } | Event::JobFinished { .. } | Event::JobNotified { .. }
            )
        })
        .collect()
}

async fn bash_background_job_list_wait_and_notice() {
    // A background job returns at once, `job` lists and waits for it, and a
    // finished job's notice is spliced into the next tool result exactly once.
    let fx = fixture(
        "bash-bg-job",
        FakeProvider::scripted_turns(vec![
            call(
                "bash",
                json!({"command": "echo started; sleep 0.4; echo finished; exit 4", "background": true}),
            ),
            call("job", json!({"op": "list"})),
            call("job", json!({"op": "wait", "timeout": 20})),
            call("bash", json!({"command": "sleep 0.3", "background": true})),
            call("bash", json!({"command": "sleep 1; echo next"})),
            call("bash", json!({"command": "echo again"})),
            text("ok"),
        ]),
    )
    .await;
    let wakes = Arc::new(Mutex::new(Vec::new()));
    fx.engine().await.attach_job_sink(Arc::new(StoreJobSink {
        store: fx.store.clone(),
        busy: true,
        wakes: wakes.clone(),
    }));
    let finish = tokio::time::timeout(
        Duration::from_secs(30),
        fx.turn("run", &CancellationToken::new()),
    )
    .await
    .unwrap();
    assert_eq!(finish.unwrap(), FinishReason::Stop);
    let log = fx.log().await;
    assert_paired(&log);
    assert!(tool_errors(&log).is_empty(), "{:?}", tool_errors(&log));
    let results: Vec<&Value> = log
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 6);
    let id = results[0]["job_id"].as_str().unwrap().to_owned();
    assert_eq!(results[0]["metadata"]["background"], true);
    assert_eq!(results[0]["metadata"]["jobId"], id.as_str());
    let log_path = PathBuf::from(results[0]["metadata"]["logPath"].as_str().unwrap());
    assert!(
        log_path.starts_with(fx.dir.join(".hya/jobs")),
        "{log_path:?}"
    );
    assert!(tool_result_text(results[0]).contains(&format!("background job {id} started")));
    let list = tool_result_text(results[1]);
    assert!(list.contains(&id) && list.contains("running"), "{list}");
    let waited = tool_result_text(results[2]);
    assert!(
        waited.contains(&format!("[BACKGROUND JOB {id} FINISHED · exited 4")),
        "{waited}"
    );
    assert!(waited.contains("started\nfinished"), "{waited}");
    assert_eq!(
        std::fs::read_to_string(&log_path).unwrap(),
        "started\nfinished\n"
    );
    let second = results[3]["job_id"].as_str().unwrap().to_owned();
    let steered = tool_result_text(results[4]);
    assert!(steered.starts_with("next\n[exit code: 0]"), "{steered}");
    assert!(
        steered.contains(&format!("[BACKGROUND JOB {second} FINISHED · exited 0")),
        "{steered}"
    );
    assert!(!tool_result_text(results[5]).contains("BACKGROUND JOB"));
    assert!(wakes.lock().unwrap().is_empty());
    let jobs = job_events(&log);
    let started = jobs
        .iter()
        .filter(|e| matches!(e, Event::JobStarted { .. }))
        .count();
    assert_eq!(started, 2);
    assert!(jobs.iter().any(|e| matches!(e, Event::JobFinished { id: j, exit_code: Some(4), reason: hya_native_v3_wire::domain::JobEndReason::Exited, .. } if *j == id)));
    for j in [&id, &second] {
        let notified = jobs
            .iter()
            .filter(|e| matches!(e, Event::JobNotified { id: n, .. } if n == j))
            .count();
        assert_eq!(notified, 1, "{j}");
    }
    let mut proj = Projection::default();
    for env in fx.store.replay(fx.session).await.unwrap() {
        proj.apply(&env);
    }
    let pj = &proj.session.jobs[&id];
    assert_eq!(
        (pj.exit_code, pj.notified, pj.running()),
        (Some(4), true, false)
    );
}

async fn bash_background_job_stop_wake_and_subagent_turn_end() {
    use hya_backend::tool::jobs;
    let dir = super::support::TestDir::new("bash-bg-stop");
    let store = SessionStore::connect_memory().await.unwrap();
    let wakes = Arc::new(Mutex::new(Vec::new()));
    let sink: Arc<dyn jobs::JobSink> = Arc::new(StoreJobSink {
        store: store.clone(),
        busy: false,
        wakes: wakes.clone(),
    });
    let session = SessionId::new();
    let mut ctx = tool_ctx(dir.path(), &CancellationToken::new());
    ctx.session = Some(session);
    ctx.jobs = Some(sink.clone());
    let bash = builtin_tool("bash");
    let job = builtin_tool("job");

    let out = bash
        .execute(
            &ctx,
            json!({"command": "echo $$ > pgid; sleep 30", "background": true}),
        )
        .await
        .unwrap();
    let id = out["job_id"].as_str().unwrap().to_owned();
    let pgid = out["metadata"]["pgid"].as_i64().unwrap() as libc::pid_t;
    let stopped = job
        .execute(&ctx, json!({"op": "stop", "ids": [id]}))
        .await
        .unwrap();
    assert!(
        tool_result_text(&stopped).contains(&format!("stopped {id}  stopped")),
        "{stopped}"
    );
    // SAFETY: probes the process group the test started.
    assert_ne!(unsafe { libc::killpg(pgid, 0) }, 0, "group was killed");
    let err = job
        .execute(&ctx, json!({"op": "stop", "ids": ["nope"]}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("unknown job id"), "{err}");

    let out = bash
        .execute(
            &ctx,
            json!({"command": "echo hi; exit 2", "background": true}),
        )
        .await
        .unwrap();
    let done = out["job_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(10), async {
        while wakes.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("idle root session was woken");
    let wake = wakes.lock().unwrap()[0].clone();
    assert!(
        wake.contains(&format!("[BACKGROUND JOB {done} FINISHED · exited 2")),
        "{wake}"
    );
    assert!(wake.contains("Last lines:\nhi"), "{wake}");
    let log: Vec<Event> = store
        .replay(session)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.event)
        .collect();
    assert!(log.iter().any(|e| matches!(e, Event::JobFinished { id: j, reason: hya_native_v3_wire::domain::JobEndReason::Stopped, .. } if *j == id)));
    assert!(
        log.iter()
            .any(|e| matches!(e, Event::JobNotified { id: j, .. } if *j == done))
    );
    assert_eq!(
        wakes.lock().unwrap().len(),
        1,
        "a stopped job sends no notice"
    );

    let child = SessionId::new();
    let mut cctx = ctx.clone();
    cctx.session = Some(child);
    cctx.parent_session = Some(session);
    let out = bash
        .execute(&cctx, json!({"command": "sleep 30", "background": true}))
        .await
        .unwrap();
    assert!(tool_result_text(&out).contains("stopped when its turn ends"));
    assert_eq!(jobs::hub().running(child), 1);
    jobs::turn_released(child);
    tokio::time::timeout(Duration::from_secs(10), async {
        while jobs::hub().running(child) > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("subagent job stopped at turn end");
    assert_eq!(wakes.lock().unwrap().len(), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn bash_services_survive_subagent_turn_and_can_be_stopped() {
    use hya_backend::tool::jobs;

    let dir = super::support::TestDir::new("bash-service");
    let _group = BashGroupFile(dir.path().join("pgid"));
    let store = SessionStore::connect_memory().await.unwrap();
    let mut ctx = tool_ctx(dir.path(), &CancellationToken::new());
    let session = SessionId::new();
    ctx.session = Some(session);
    ctx.parent_session = Some(SessionId::new());
    ctx.jobs = Some(Arc::new(StoreJobSink {
        store: store.clone(),
        busy: true,
        wakes: Arc::default(),
    }));
    let bash = builtin_tool("bash");
    let job = builtin_tool("job");
    for (input, message) in [
        (
            json!({"command": "true", "service": true}),
            "`service` requires `background: true`",
        ),
        (
            json!({"command": "true", "background": true, "service": true, "tty": true}),
            "`tty` cannot be combined",
        ),
        (
            json!({"command": "true", "background": true, "service": true, "timeout": 1}),
            "`timeout` cannot be combined",
        ),
    ] {
        let err = bash.execute(&ctx, input).await.unwrap_err();
        assert!(
            matches!(err, ToolError::Input(ref text) if text.contains(message)),
            "{err}"
        );
    }

    let out = bash
        .execute(
            &ctx,
            json!({
                "command": "echo $$ > pgid; exec sleep 30",
                "background": true,
                "service": true
            }),
        )
        .await
        .unwrap();
    let id = out["job_id"].as_str().unwrap();
    let pgid = out["metadata"]["pgid"].as_i64().unwrap() as libc::pid_t;
    wait_for_bash_test_file(&dir.path().join("pgid")).await;
    jobs::hub().turn_ended(session).await;
    assert!(jobs::hub().is_running(session, id));
    assert_eq!(unsafe { libc::killpg(pgid, 0) }, 0);

    let waiting = tokio::time::timeout(
        Duration::from_secs(2),
        job.execute(&ctx, json!({"op": "wait"})),
    )
    .await
    .expect("implicit wait skips a service without a notify pattern")
    .unwrap();
    assert_eq!(waiting["metadata"]["running"], json!([]));
    let waiting = job
        .execute(&ctx, json!({"op": "wait", "ids": [id], "timeout": 1}))
        .await
        .unwrap();
    assert_eq!(waiting["metadata"]["running"][0]["id"], id);
    let stopped = job
        .execute(&ctx, json!({"op": "stop", "ids": [id]}))
        .await
        .unwrap();
    assert_eq!(stopped["metadata"]["jobs"][0]["status"], "stopped");
    assert_ne!(unsafe { libc::killpg(pgid, 0) }, 0);

    let mut projection = Projection::default();
    for e in store.replay(session).await.unwrap() {
        projection.apply(&e);
    }
    let service = &projection.session.jobs[id];
    assert!(service.service);
    assert!(!service.running());
}

async fn bash_background_job_tty_input_and_notify() {
    use hya_backend::tool::jobs;
    let dir = super::support::TestDir::new("bash-bg-tty");
    let store = SessionStore::connect_memory().await.unwrap();
    let wakes = Arc::new(Mutex::new(Vec::new()));
    // The terminal part runs in a busy session so `wait` sees the notice.
    let busy_session = SessionId::new();
    let mut ctx = tool_ctx(dir.path(), &CancellationToken::new());
    ctx.session = Some(busy_session);
    ctx.jobs = Some(Arc::new(StoreJobSink {
        store: store.clone(),
        busy: true,
        wakes: wakes.clone(),
    }));
    let session = busy_session;
    let bash = builtin_tool("bash");
    let job = builtin_tool("job");

    // A terminal job takes keystrokes and `input` returns what follows.
    let out = bash
        .execute(
            &ctx,
            json!({"command": "[ -t 0 ] && echo is-tty; read -r a; echo \"got:$a\"; read -r b; echo \"bye:$b\"", "background": true, "tty": true}),
        )
        .await
        .unwrap();
    assert_eq!(out["metadata"]["tty"], true);
    assert!(tool_result_text(&out).contains("`job` op `input`"));
    let id = out["job_id"].as_str().unwrap().to_owned();
    let typed = job
        .execute(
            &ctx,
            json!({"op": "input", "ids": [id], "text": "one\n", "timeout": 10}),
        )
        .await
        .unwrap();
    let t = tool_result_text(&typed);
    assert!(t.contains("got:one"), "{t}");
    assert!(!t.contains("bye:"), "{t}");
    job.execute(
        &ctx,
        json!({"op": "input", "ids": [id], "text": "two\n", "timeout": 10}),
    )
    .await
    .unwrap();
    let (notices, finished, _) = jobs::hub()
        .wait(
            session,
            Some(std::slice::from_ref(&id)),
            Duration::from_secs(10),
            &CancellationToken::new(),
        )
        .await;
    assert_eq!(finished.len(), 1, "{notices:?}");
    assert!(
        notices[0].contains(&format!("[BACKGROUND JOB {id} FINISHED · exited 0")),
        "{notices:?}"
    );
    let log = std::fs::read_to_string(dir.path().join(format!(".hya/jobs/{id}.log"))).unwrap();
    assert!(log.contains("is-tty") && log.contains("bye:two"), "{log}");
    let err = job
        .execute(&ctx, json!({"op": "input", "ids": [id], "text": "x"}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no longer running"), "{err}");

    // Input needs a terminal job; `tty`/`notify` need `background`.
    let plain = bash
        .execute(&ctx, json!({"command": "sleep 30", "background": true}))
        .await
        .unwrap();
    let pid = plain["job_id"].as_str().unwrap().to_owned();
    let err = job
        .execute(&ctx, json!({"op": "input", "ids": [pid], "text": "x"}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("tty: true"), "{err}");
    job.execute(&ctx, json!({"op": "stop", "ids": [pid]}))
        .await
        .unwrap();
    let err = bash
        .execute(&ctx, json!({"command": "true", "notify": "x"}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("background: true"), "{err}");
    // Empty or false optional fields are the same as absent ones (#381).
    let out = bash
        .execute(
            &ctx,
            json!({"command": "echo fg-ok", "background": false, "notify": "", "tty": false}),
        )
        .await
        .unwrap();
    assert!(out.to_string().contains("fg-ok"), "{out}");
    let err = bash
        .execute(
            &ctx,
            json!({"command": "true", "background": true, "notify": "("}),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid `notify` regex"), "{err}");

    // Matching output lines arrive as notices while the job runs, and wake
    // an idle root session.
    let session = SessionId::new();
    ctx.session = Some(session);
    ctx.jobs = Some(Arc::new(StoreJobSink {
        store: store.clone(),
        busy: false,
        wakes: wakes.clone(),
    }));
    let out = bash
        .execute(
            &ctx,
            json!({"command": "echo boot; echo 'server READY on 8080'; echo noise; sleep 30", "background": true, "notify": "READY|ERROR"}),
        )
        .await
        .unwrap();
    let nid = out["job_id"].as_str().unwrap().to_owned();
    assert_eq!(out["metadata"]["notify"], "READY|ERROR");
    tokio::time::timeout(Duration::from_secs(10), async {
        while wakes.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a matching line woke the idle root session");
    let wake = wakes.lock().unwrap()[0].clone();
    assert!(
        wake.contains(&format!("[BACKGROUND JOB {nid} OUTPUT MATCHED · running")),
        "{wake}"
    );
    assert!(
        wake.contains("Lines matching `READY|ERROR`:\nserver READY on 8080"),
        "{wake}"
    );
    let lines = wake.split_once("Lines matching").unwrap().1;
    assert!(
        !lines.contains("noise") && !lines.contains("boot"),
        "{wake}"
    );
    assert!(jobs::hub().is_running(session, &nid));
    job.execute(&ctx, json!({"op": "stop", "ids": [nid]}))
        .await
        .unwrap();
    let fold = |events: Vec<_>| {
        let mut proj = Projection::default();
        for env in events {
            proj.apply(&env);
        }
        proj
    };
    assert!(fold(store.replay(busy_session).await.unwrap()).session.jobs[&id].tty);
    let proj = fold(store.replay(session).await.unwrap());
    assert_eq!(
        proj.session.jobs[&nid].notify.as_deref(),
        Some("READY|ERROR")
    );
    assert!(!proj.session.jobs[&nid].tty);
    assert_eq!(
        wakes.lock().unwrap().len(),
        1,
        "stopped jobs send no notice"
    );
}

async fn bash_background_job_wait_returns_on_match() {
    let dir = super::support::TestDir::new("bash-bg-wait-match");
    let session = SessionId::new();
    let mut ctx = tool_ctx(dir.path(), &CancellationToken::new());
    ctx.session = Some(session);
    let bash = builtin_tool("bash");
    let job = builtin_tool("job");
    let out = bash
        .execute(
            &ctx,
            json!({"command": "sleep 0.5; echo listening; sleep 30", "background": true, "service": true, "notify": "listening"}),
        )
        .await
        .unwrap();
    let id = out["job_id"].as_str().unwrap().to_owned();
    let t0 = std::time::Instant::now();
    let waited = job
        .execute(&ctx, json!({"op": "wait", "timeout": 20}))
        .await
        .unwrap();
    let text = tool_result_text(&waited);
    assert!(t0.elapsed() < Duration::from_secs(10), "{text}");
    assert!(
        text.contains("OUTPUT MATCHED") && text.contains("listening"),
        "{text}"
    );
    assert!(text.contains("Still running:"), "{text}");
    job.execute(&ctx, json!({"op": "stop", "ids": [id]}))
        .await
        .unwrap();
}

async fn bash_background_daemon_does_not_block_followup_tools_or_die_on_shutdown() {
    let fx = fixture(
        "bash-bg-daemon",
        FakeProvider::scripted_turns(vec![
            call(
                "bash",
                json!({
                    "command": "nohup sh -c 'i=0; while [ ! -e stop ] && [ \"$i\" -lt 500 ]; do sleep 0.02; i=$((i+1)); done; echo stopped > daemon.ack' >bg.log 2>&1 & echo $! > daemon.pid; echo launched"
                }),
            ),
            call("write", json!({"path": "note.txt", "content": "hello\n"})),
            call("read", json!({"path": "note.txt"})),
            call("bash", json!({"command": "echo followup"})),
            text("done"),
        ]),
    )
    .await;
    let _daemon = PidFile(fx.dir.join("daemon.pid"));
    let cancel = CancellationToken::new();
    let deadline = deadline::install_scoped(Duration::from_secs(900));
    let finish = tokio::time::timeout(Duration::from_secs(10), fx.turn("run", &cancel))
        .await
        .expect("follow-up tools must not deadlock on backgrounded daemon")
        .unwrap();
    assert_eq!(finish, FinishReason::Stop);

    // Run shutdown must complete promptly and must not kill a background `&`/`nohup`
    // daemon started by a finished shell.
    tokio::time::timeout(Duration::from_secs(5), deadline.shutdown_background_jobs())
        .await
        .expect("shutdown_background_jobs must not hang on detached daemon");
    drop(deadline);

    // Prove the daemon is genuinely alive (not a zombie) after shutdown by having it
    // observe the `stop` file and write `daemon.ack`.
    assert!(!fx.dir.join("daemon.ack").exists());
    std::fs::write(fx.dir.join("stop"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !fx.dir.join("daemon.ack").exists() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("background daemon should still be alive to acknowledge stop after shutdown");
    assert_eq!(
        std::fs::read_to_string(fx.dir.join("daemon.ack")).unwrap(),
        "stopped\n"
    );

    let log = fx.log().await;
    assert_paired(&log);
    assert!(tool_errors(&log).is_empty());
    let results: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 4);
    let launch = tool_result_text(results[0]);
    assert!(launch.starts_with("launched\n[exit code: 0]"), "{launch}");
    #[cfg(target_os = "linux")]
    assert!(
        launch.contains("Foreground Bash left processes running"),
        "{launch}"
    );
    assert!(tool_result_text(results[2]).contains("hello"));
    assert_eq!(tool_result_text(results[3]), "followup\n[exit code: 0]");
}

async fn bash_wait_cap_respects_run_budget() {
    for (budget, requested, waited, capped) in [
        (20, None, 4, true),
        (20, Some(15), 8, true),
        (900, None, 120, false),
        (900, Some(600), 360, true),
        (1800, Some(600), 600, false),
    ] {
        let dir = super::support::TestDir::new("kernel-tool");
        let _group = BashGroupFile(dir.path().join("pgid"));
        let mut input = json!({"command": BASH_TIMEOUT_COMMAND});
        if let Some(seconds) = requested {
            input["timeout"] = json!(seconds);
        }
        let _deadline = deadline::install_scoped(Duration::from_secs(budget));
        let result =
            bash_result_after_timeout(dir.path(), input, Duration::from_secs(waited)).await;
        assert_bash_timeout(&result, &format!("{waited}s"), capped);
    }
}

async fn bash_budget_cap_kills_group_and_refuses_zero_remaining() {
    let fx = fixture(
        "bash-budget-cap",
        FakeProvider::scripted_turns(vec![
            call(
                "bash",
                json!({"command": "sleep 30 & echo $! > pid; echo started; wait"}),
            ),
            text("done"),
        ]),
    )
    .await;
    let job = PidFile(fx.dir.join("pid"));
    // Start 4.75 s into a 5 s budget (250 ms left) so the end-of-budget cap fires fast. The
    // budget clock is tokio's: hold it paused until the command has started its job, so setup
    // time on a loaded machine cannot spend the 250 ms before the call. A running blocking task
    // keeps a paused clock from auto-advancing.
    tokio::time::pause();
    let deadline =
        deadline::install_scoped_with_elapsed(Duration::from_secs(5), Duration::from_millis(4750));
    let pid_path = job.0.clone();
    let job_started = tokio::task::spawn_blocking(move || {
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while !pid_path.exists() && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let cancel = CancellationToken::new();
    let finish = tokio::time::timeout(Duration::from_secs(10), async {
        let (finish, ()) = tokio::join!(fx.turn("run", &cancel), async {
            job_started.await.unwrap();
            tokio::time::resume();
        });
        finish
    })
    .await
    .expect("capped call returned")
    .unwrap();
    assert_eq!(finish, FinishReason::Stop);
    let log = fx.log().await;
    assert_paired(&log);
    let result = log
        .iter()
        .find_map(|e| match e {
            Event::ToolResult { output, .. } => Some(output),
            _ => None,
        })
        .unwrap();
    assert_eq!(result["exit_code"], serde_json::Value::Null);
    assert!(result.get("still_running").is_none());
    let note = result["timed_out"].as_str().unwrap();
    assert!(note.contains("the run's time budget capped the timeout"));
    assert!(note.contains("killed its process group"));

    // At 0 remaining, commands are refused without starting.
    deadline.advance_clock(Duration::from_secs(1));
    let bash = builtin_tool("bash");
    let ctx = tool_ctx(&fx.dir, &CancellationToken::new());
    let refused = bash
        .execute(&ctx, json!({"command": "touch unexpected"}))
        .await
        .unwrap();
    assert!(!fx.dir.join("unexpected").exists());
    assert_eq!(refused["exit_code"], serde_json::Value::Null);
    assert_eq!(
        tool_result_text(&refused),
        format!("[not started: {}]", refused["timed_out"].as_str().unwrap())
    );

    if let Ok(raw) = std::fs::read_to_string(&job.0)
        && let Ok(pid) = raw.trim().parse::<libc::pid_t>()
    {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // SAFETY: signal 0 probes liveness.
                if unsafe { libc::kill(pid, 0) } != 0 {
                    break;
                }
                #[cfg(target_os = "linux")]
                if std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    .is_ok_and(|s| s.contains(") Z "))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("capped command's child terminated");
    }
}

async fn budgeted_bash_detached_writer_and_worker_thread_lifetime() {
    // 1. Detached setsid writer does not delay budgeted Bash completion.
    {
        let dir = super::support::TestDir::new("kernel-tool");
        let daemon = PidFile(dir.path().join("daemon.pid"));
        let _deadline = deadline::install_scoped(Duration::from_secs(180));
        let bash = builtin_tool("bash");
        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            bash.execute(
                &ctx,
                json!({
                    "command": "python3 -c 'import os,time; os.setsid(); time.sleep(30)' & echo $! > daemon.pid",
                    "timeout": 10
                }),
            ),
        )
        .await
        .expect("detached writer delayed Bash")
        .unwrap();
        assert_eq!(result["exit_code"], 0, "{result}");
        let pid: libc::pid_t = std::fs::read_to_string(&daemon.0)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // SAFETY: query session of test's background process.
                if unsafe { libc::getsid(pid) } == pid {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("background process started its own session");
    }

    // 2. Linux: a foreground process can outlive its main thread.
    #[cfg(target_os = "linux")]
    {
        let dir = super::support::TestDir::new("kernel-tool");
        let build = std::process::Command::new("cc")
            .args(["-pthread", "-o", "worker"])
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/worker_thread.c"
            ))
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(
            build.status.success(),
            "{}",
            String::from_utf8_lossy(&build.stderr)
        );

        let _deadline = deadline::install_scoped(Duration::from_secs(180));
        let bare_bash = builtin_tool("bash");
        let pid_file = dir.path().join("worker-ids");

        for (case, bash) in [("bare", bare_bash)] {
            for cancel in [false, true] {
                let token = CancellationToken::new();
                let mut ctx = tool_ctx(dir.path(), &token);
                ctx.permission = PermissionPlane::new(crate::common::bypass()).0;
                let call = bash.execute(&ctx, json!({"command": "./worker; exit 7"}));
                let observe = async {
                    let (pid, tid) = loop {
                        if let Ok(ids) = std::fs::read_to_string(&pid_file)
                            && let Some((pid, tid)) = ids.split_once(' ')
                            && std::fs::read_to_string(format!("/proc/{pid}/stat"))
                                .is_ok_and(|s| s.contains(") Z "))
                        {
                            break (pid.to_owned(), tid.to_owned());
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    };
                    let worker = PathBuf::from(format!("/proc/{pid}/task/{tid}"));
                    assert!(worker.exists());
                    if cancel {
                        token.cancel();
                    } else {
                        std::fs::write(dir.path().join("go"), "").unwrap();
                    }
                    worker
                };
                let (result, worker) = tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::join!(call, observe)
                })
                .await
                .expect("group completion");
                assert!(!worker.exists(), "{case}: worker still present");
                if cancel {
                    assert!(
                        matches!(result, Err(ToolError::Cancelled)),
                        "{case}: {result:?}"
                    );
                } else {
                    let result = result.unwrap();
                    assert!(
                        result["output"]
                            .as_str()
                            .unwrap()
                            .contains("worker finished")
                    );
                    let exit = if case == "full" {
                        &result["metadata"]["exit"]
                    } else {
                        &result["exit_code"]
                    };
                    assert_eq!(exit, 7, "{case}");
                    std::fs::remove_file(dir.path().join("go")).unwrap();
                }
                std::fs::remove_file(&pid_file).unwrap();
            }
        }
    }
}

async fn budgeted_bash_releases_redirected_background_jobs() {
    for command in [
        "nohup sleep 30 >/dev/null 2>&1 & echo $! > daemon.pid",
        "sleep 30 >/dev/null 2>&1 & echo $! > daemon.pid",
        "nohup sleep 30 >out.log 2>&1 & echo $! > daemon.pid",
        "cd service && nohup sleep 30 >out.log 2>&1 & echo $! > daemon.pid",
        "cd service && VAR=1 nohup sleep 30 >out.log 2>&1 & echo $! > daemon.pid",
    ] {
        let dir = super::support::TestDir::new("kernel-tool");
        std::fs::create_dir(dir.path().join("service")).unwrap();
        let daemon = PidFile(dir.path().join("daemon.pid"));
        let _group = BashGroupFile(dir.path().join("pgid"));
        let deadline = deadline::install_scoped(Duration::from_secs(900));
        let bash = builtin_tool("bash");
        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            bash.execute(
                &ctx,
                json!({"command": format!("echo $$ > pgid; {command}")}),
            ),
        )
        .await;
        let result = result
            .unwrap_or_else(|_| panic!("Bash waited for the redirected command: {command}"))
            .unwrap();
        assert_eq!(result["exit_code"], 0, "{result}");
        assert!(result.get("still_running").is_none(), "{result}");

        let pid: libc::pid_t = std::fs::read_to_string(&daemon.0)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let assert_alive = || {
            assert!(pid > 0);
            // SAFETY: signal 0 probes only the test's background process.
            assert_eq!(unsafe { libc::kill(pid, 0) }, 0, "{command}");
            #[cfg(target_os = "linux")]
            {
                let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
                let (_, fields) = stat.rsplit_once(") ").unwrap();
                assert!(!fields.starts_with(['Z', 'X', 'x']), "{stat}");
            }
        };
        assert_alive();
        deadline.shutdown_background_jobs().await;
        assert_alive();
    }
}

async fn bash_shutdown_awaits_admitted_jobs_and_rejects_late_spawns() {
    use hya_backend::core_kernel::kernel::tools::process_group::BudgetGroup;
    use tokio::{process::Command, time::sleep};

    // Budgeted case runs in-process on its own ScopedDeadline.
    {
        let deadline = deadline::install_scoped(Duration::from_secs(180));
        let cancel = CancellationToken::new();
        let run = |command, wait| {
            BudgetGroup::run(
                command,
                deadline::current(),
                &cancel,
                sleep(wait),
                (tempfile::tempfile().unwrap(), 1024),
            )
        };
        let mut sleeper = Command::new("sleep");
        sleeper.arg("60");
        let mut foreground = std::pin::pin!(run(sleeper, Duration::from_secs(60)));
        assert!(futures::poll!(&mut foreground).is_pending());
        let mut first_drain = Box::pin(deadline.shutdown_background_jobs());
        assert!(futures::poll!(&mut first_drain).is_pending());
        drop(first_drain);
        assert!(matches!(
            run(Command::new("nonexistent-late-command"), Duration::ZERO).await,
            Err(ToolError::Cancelled)
        ));
        tokio::time::timeout(Duration::from_secs(5), deadline.shutdown_background_jobs())
            .await
            .expect("shutdown completed");
        assert!(matches!(foreground.await, Err(ToolError::Cancelled)));
    }

    // Global unbudgeted shutdown closes process-wide admission (isolated subprocess).
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "engine::kernel::bash_unbudgeted_shutdown_child",
            "--nocapture",
        ])
        .env("HYA_BASH_UNBUDGETED_SHUTDOWN", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed;"),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn bash_unbudgeted_shutdown_child() {
    use hya_backend::core_kernel::kernel::tools::process_group::BudgetGroup;
    use tokio::{process::Command, time::sleep};

    if std::env::var_os("HYA_BASH_UNBUDGETED_SHUTDOWN").is_none() {
        return;
    }
    let cancel = CancellationToken::new();
    let run = |command, wait| {
        BudgetGroup::run(
            command,
            None,
            &cancel,
            sleep(wait),
            (tempfile::tempfile().unwrap(), 1024),
        )
    };
    let mut sleeper = Command::new("sleep");
    sleeper.arg("60");
    let mut foreground = std::pin::pin!(run(sleeper, Duration::from_secs(60)));
    assert!(futures::poll!(&mut foreground).is_pending());
    let mut first_drain = Box::pin(deadline::shutdown_background_jobs());
    assert!(futures::poll!(&mut first_drain).is_pending());
    drop(first_drain);
    assert!(matches!(
        run(Command::new("nonexistent-late-command"), Duration::ZERO).await,
        Err(ToolError::Cancelled)
    ));
    tokio::time::timeout(Duration::from_secs(5), deadline::shutdown_background_jobs())
        .await
        .expect("shutdown completed");
    assert!(matches!(foreground.await, Err(ToolError::Cancelled)));
}

async fn bash_output_limits_and_large_timeout() {
    let bash = builtin_tool("bash");
    for (size, exit, times_out) in [
        (12_000usize, 0, false),
        (12_001, 7, false),
        (50_000, 0, false),
        (50_000, 0, true),
    ] {
        let dir = super::support::TestDir::new("kernel-tool");
        let _group = BashGroupFile(dir.path().join("pgid"));
        let ctx = tool_ctx(dir.path(), &CancellationToken::new());
        let padding = size - "first\nlast\n".len();
        let mut command = format!(
            r#"printf 'first\n'; head -c {padding} /dev/zero | tr '\000' x; printf 'last\n' >&2"#
        );
        if times_out {
            command.push_str("; echo $$ > pgid; touch ready; exec sleep 600");
        } else {
            use std::fmt::Write as _;
            write!(command, "; exit {exit}").unwrap();
        }
        let input = json!({"command": command, "timeout": 300});
        let result = if times_out {
            bash_result_after_timeout(dir.path(), input, Duration::from_secs(300)).await
        } else {
            tokio::time::timeout(Duration::from_secs(10), bash.execute(&ctx, input))
                .await
                .expect("command ended")
                .unwrap()
        };

        let model_text = tool_result_text(&result);
        let status = if times_out {
            format!("[stopped: {}]", result["timed_out"].as_str().unwrap())
        } else {
            format!("[exit code: {exit}]")
        };
        let output = model_text.strip_suffix(&status).unwrap();
        let expected = format!("first\n{}last\n", "x".repeat(padding));
        if size == 12_000 {
            assert_eq!(result["exit_code"], exit);
            assert_eq!(output, expected);
            continue;
        }
        let marker = output
            .lines()
            .find(|line| line.starts_with("[… "))
            .expect("omission marker");
        let (_, rest) = marker.split_once(" bytes are in '").unwrap();
        let (path, _) = rest.split_once("'.").unwrap();
        let path = PathBuf::from(path);
        assert_eq!(
            path.parent(),
            Some(dir.path().join(".hya/tool-output").as_path())
        );

        if size == 12_001 {
            assert!(marker.starts_with("[… 1 byte omitted here. All 12001 bytes"));
        } else {
            assert!(marker.starts_with("[… 38000 bytes omitted here. All 50000 bytes"));
        }
        assert_eq!(output.len(), 12_000 + marker.len() + 2);
        assert!(output.starts_with(&expected[..4_000]));
        assert!(output.ends_with(&expected[size - 8_000..]));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
        if times_out {
            assert_eq!(result["exit_code"], Value::Null);
            assert_eq!(result["metadata"]["timedOut"], true);
        } else {
            assert_eq!(result["exit_code"], exit);
        }
    }
}

// ============================================================================
// 6. Rewrite, compaction extensions, goal checkpoint, and todos
// ============================================================================

async fn a4_a5_model_rewrite_and_nothing_to_remove() {
    // A4: model rewrite removes prior turns while preserving summary & log.
    let fx = fixture(
        "a4",
        FakeProvider::scripted_turns(vec![
            text("hi"),
            call("bash", json!({"command": "echo one"})),
            call("bash", json!({"command": "echo two"})),
            call("rewrite", json!({"summary": "ran two echoes"})),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    let cancel = CancellationToken::new();
    fx.turn("first task: greet", &cancel).await.unwrap();
    assert_eq!(
        fx.turn("second task: echo", &cancel).await.unwrap(),
        FinishReason::Stop
    );
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 5);
    let next = &requests[4];
    let tools: Vec<_> = assistant_parts(next)
        .filter_map(|p| match p {
            Part::Tool { name, state, .. } => Some((name.as_str(), state)),
            _ => None,
        })
        .collect();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].0, "rewrite");
    let ToolPartState::Completed { input, output, .. } = tools[0].1 else {
        panic!("rewrite did not complete");
    };
    assert_eq!(input, &json!({"summary": "ran two echoes"}));
    assert_eq!(output["removed_messages"], 3);
    let marker = next
        .messages
        .iter()
        .find_map(|m| match m {
            Message::System { content, .. } if content.starts_with(COMPACT_CONTEXT_MARKER) => {
                Some(content)
            }
            _ => None,
        })
        .expect("marker message");
    assert!(marker.contains("first task: greet") && marker.contains("folded by the model"));
    let log = fx.log().await;
    assert_paired(&log);
    assert!(log.iter().any(|e| matches!(
        e,
        Event::ContextCompacted {
            strategy: CompactionStrategy::Rewrite,
            step_cut: Some(_),
            ..
        }
    )));

    // A5: rewrite with nothing to remove fails cleanly without compaction.
    let fx2 = fixture(
        "a5",
        FakeProvider::scripted_turns(vec![
            call("rewrite", json!({"summary": "nothing yet"})),
            text("ok"),
        ]),
    )
    .await;
    assert_eq!(
        fx2.turn("start", &cancel).await.unwrap(),
        FinishReason::Stop
    );
    let log2 = fx2.log().await;
    assert_paired(&log2);
    assert_eq!(tool_errors(&log2), vec!["nothing to remove"]);
    assert!(
        !log2
            .iter()
            .any(|e| matches!(e, Event::ContextCompacted { .. }))
    );
}

fn round_at(tokens: u64) -> Vec<FakeStep> {
    vec![
        FakeStep::ToolCall {
            name: "bash".to_string(),
            input: json!({"command": "echo hi"}),
        },
        FakeStep::Usage(TokenUsage {
            input: tokens,
            ..TokenUsage::default()
        }),
        FakeStep::Finish(FinishReason::ToolCalls),
    ]
}

fn goal_checkpoints(request: &CompletionRequest) -> usize {
    request
        .messages
        .iter()
        .filter(|m| matches!(m, Message::System { content, .. } if content.starts_with("[hya] Goal checkpoint:")))
        .count()
}

fn compactions(log: &[Event]) -> Vec<CompactionStrategy> {
    log.iter()
        .filter_map(|e| match e {
            Event::ContextCompacted { strategy, .. } => Some(*strategy),
            _ => None,
        })
        .collect()
}

async fn goal_checkpoint_asked_once_and_stays_out_after_rewrite() {
    // Below 60%: none; at 65%: asked once; at 70%: not repeated.
    let fx = fixture(
        "goal-checkpoint",
        FakeProvider::scripted_turns(vec![
            round_at(2_000),
            round_at(13_000),
            round_at(14_000),
            text("done"),
            text("checked"),
        ])
        .with_max_context(20_000),
    )
    .await;
    assert_eq!(
        fx.turn("go", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(
        fx.provider
            .requests()
            .iter()
            .map(goal_checkpoints)
            .collect::<Vec<_>>(),
        [0, 0, 1, 0]
    );
    assert!(compactions(&fx.log().await).is_empty());

    // After rewrite crosses 80%, the old checkpoint does not leak, and a fresh
    // epoch-2 checkpoint fires once when context grows back past 60%.
    let fx2 = fixture(
        "goal-checkpoint-rewrite",
        FakeProvider::scripted_turns(vec![
            round_at(2_000),
            round_at(13_000),
            round_at(17_000),
            vec![
                FakeStep::Text("## Changes made\n(none)".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
            round_at(14_000),
            round_at(14_500),
            text("done"),
            text("checked"),
        ])
        .with_max_context(20_000),
    )
    .await;
    assert_eq!(
        fx2.turn("go", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let reqs = fx2.provider.requests();
    let turn_reqs: Vec<_> = reqs.iter().filter(|r| !r.tools.is_empty()).collect();
    assert_eq!(
        turn_reqs
            .iter()
            .map(|r| goal_checkpoints(r))
            .collect::<Vec<_>>(),
        [0, 0, 1, 0, 1, 0]
    );
    assert!(turn_reqs[3].messages.iter().any(|m| matches!(
        m,
        Message::System { content, .. } if content.starts_with("HYA_COMPACTED_CONTEXT")
            && content.contains("## Changes made\n(none)")
    )));
}

async fn auto_compaction_caps_1m_window_to_400k_and_rescues_zero_max_context() {
    // 1. 1M model with default 400K compaction cap gets Goal checkpoint at 250K
    // (> 60% of 400K) and auto-compacts at 330K (> 80% of 400K, threshold 320K).
    let fx = fixture(
        "compact-cap-1m",
        FakeProvider::scripted_turns(vec![
            round_at(250_000),
            round_at(330_000),
            vec![
                FakeStep::Text("## Changes made\nCompacted at 320K".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
            text("done"),
            text("checked"),
        ])
        .with_max_context(1_048_576),
    )
    .await;
    assert_eq!(
        fx.turn("work", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let log = fx.log().await;
    let compacted: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::ContextCompacted {
                strategy,
                threshold,
                ..
            } => Some((*strategy, *threshold)),
            _ => None,
        })
        .collect();
    assert_eq!(compacted, vec![(CompactionStrategy::Rewrite, 320_000)]);
    let turn_reqs: Vec<_> = fx
        .provider
        .requests()
        .into_iter()
        .filter(|r| !r.tools.is_empty())
        .collect();
    assert_eq!(goal_checkpoints(&turn_reqs[1]), 1);
    assert!(turn_reqs[2].messages.iter().any(|m| matches!(
        m,
        Message::System { content, .. }
            if content.starts_with("HYA_COMPACTED_CONTEXT")
                && content.contains("Compacted at 320K")
    )));

    // 2. Setting compact_max_context = 0 disables the cap (1M model does not
    // compact or checkpoint at 330K).
    let fx_uncapped = fixture(
        "compact-uncapped-1m",
        FakeProvider::scripted_turns(vec![
            round_at(250_000),
            round_at(330_000),
            text("done"),
            text("checked"),
        ])
        .with_max_context(1_048_576),
    )
    .await;
    let engine = fx_uncapped
        .engine()
        .await
        .clone()
        .with_compact_max_context(0);
    let agent = AgentSpec {
        name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
        model: fx_uncapped.model.clone(),
        system_prompt: String::new(),
        workdir: fx_uncapped.dir.clone(),
        reasoning: None,
    };
    engine
        .admit_user_prompt(fx_uncapped.session, "work".into())
        .await
        .unwrap();
    assert_eq!(
        engine
            .run_turn(fx_uncapped.session, &agent, CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    assert!(compactions(&fx_uncapped.log().await).is_empty());
    assert!(
        fx_uncapped
            .provider
            .requests()
            .iter()
            .all(|r| goal_checkpoints(r) == 0)
    );

    // 3. Unknown local model (max_context = 0) falls back to 400K default cap.
    let fx_zero = fixture(
        "compact-zero-window",
        FakeProvider::scripted_turns(vec![
            round_at(330_000),
            vec![
                FakeStep::Text("## Changes made\nRescued zero window".into()),
                FakeStep::Finish(FinishReason::Stop),
            ],
            text("done"),
            text("checked"),
        ])
        .with_max_context(0),
    )
    .await;
    assert_eq!(
        fx_zero
            .turn("work", &CancellationToken::new())
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let zero_compacted: Vec<_> = fx_zero
        .log()
        .await
        .iter()
        .filter_map(|e| match e {
            Event::ContextCompacted {
                strategy,
                threshold,
                ..
            } => Some((*strategy, *threshold)),
            _ => None,
        })
        .collect();
    assert_eq!(zero_compacted, vec![(CompactionStrategy::Rewrite, 320_000)]);
}

struct Probe {
    fold: bool,
    seen: Mutex<Vec<Option<Pressure>>>,
}

impl Rewriter for Probe {
    fn before_round<'a>(&'a self, cx: RewriteCtx<'a>) -> BoxFuture<'a, Result<bool, ToolError>> {
        Box::pin(async move {
            self.seen.lock().unwrap().push(cx.pressure);
            if !cx.pressure.is_some_and(Pressure::over) {
                return Ok(false);
            }
            let session = cx.session;
            let messages = &cx.projection.session.messages;
            let head = messages.iter().rposition(|m| m.role == Role::User).unwrap();
            let (marker, part) = (MessageId::new(), PartId::new());
            let mut events = vec![
                Event::MessageStarted {
                    session,
                    message: marker,
                    role: Role::System,
                    agent: None,
                    model: None,
                },
                Event::TextStart {
                    session,
                    message: marker,
                    part,
                },
                Event::TextDelta {
                    session,
                    message: marker,
                    part,
                    delta: if self.fold {
                        format!("{COMPACT_CONTEXT_MARKER}\nfolded by the probe")
                    } else {
                        "a note from the probe".to_string()
                    },
                },
                Event::TextEnd {
                    session,
                    message: marker,
                    part,
                },
                Event::MessageFinished {
                    session,
                    message: marker,
                    role: Role::System,
                    finish: FinishReason::Stop,
                    tokens: None,
                    cause: None,
                },
            ];
            if self.fold {
                events.push(Event::ContextCompacted {
                    session,
                    message: marker,
                    strategy: CompactionStrategy::Native,
                    from_message: messages[0].id,
                    to_message: messages[head - 1].id,
                    folded_count: u32::try_from(head).unwrap(),
                    input_tokens_est: 0,
                    threshold: 0,
                    step_cut: None,
                });
            }
            cx.log.append(session, events).await?;
            Ok(true)
        })
    }

    fn rewrite_now<'a>(&'a self, _cx: RewriteCtx<'a>) -> BoxFuture<'a, Result<bool, ToolError>> {
        Box::pin(async move { Ok(false) })
    }
}

struct StoreLog<'a>(&'a SessionStore);

impl SessionLog for StoreLog<'_> {
    fn projection<'a>(
        &'a self,
        session: SessionId,
    ) -> BoxFuture<'a, Result<Arc<Projection>, ToolError>> {
        Box::pin(async move { Ok(self.0.read_projection_shared(session).await.unwrap()) })
    }

    fn append<'a>(
        &'a self,
        session: SessionId,
        events: Vec<Event>,
    ) -> BoxFuture<'a, Result<(), ToolError>> {
        Box::pin(async move {
            self.0.append_events(session, events).await.unwrap();
            Ok(())
        })
    }
}

struct KernelTranscript(ModelRef);

impl Transcript for KernelTranscript {
    fn messages<'a>(
        &'a self,
        projection: &'a Projection,
    ) -> BoxFuture<'a, Result<Vec<Message>, ToolError>> {
        Box::pin(async move {
            Ok(kernel::request::projection_to_messages(
                &AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                projection,
                &self.0,
                &AttachmentData::new(),
            ))
        })
    }
}

async fn before_round_rewriter_extensions_spare_or_fall_through_to_kernel_rewrite() {
    for (name, fold) in [("extension-enough", true), ("extension-short", false)] {
        let fx = fixture(
            name,
            FakeProvider::scripted_turns(vec![text(&"earlier detail ".repeat(5_000))]),
        )
        .await;
        fx.turn("first", &CancellationToken::new()).await.unwrap();
        let message = fx.begin("second").await;
        let projection = fx.store.read_projection_shared(fx.session).await.unwrap();
        let log = StoreLog(&fx.store);
        let transcript = KernelTranscript(fx.model.clone());
        let probe = Arc::new(Probe {
            fold,
            seen: Default::default(),
        });
        let rewriter: Arc<dyn hya_backend::tool::rewrite::Rewriter> = probe.clone();
        let changed = kernel::before_round(
            RewriteCtx {
                session: fx.session,
                message,
                model: &fx.model,
                projection: &projection,
                window: Some(ModelWindow {
                    max_context: 10_000,
                    usage_reporting: false,
                    reasoning_replay:
                        hya_native_v3_wire::domain::context::ReasoningReplayPolicy::None,
                    sends_tool_images: false,
                }),
                overhead_tokens: 0,
                pressure: None,
                workdir: &fx.dir,
                token_accounting:
                    hya_native_v3_wire::domain::context_tokens::TokenAccountingMode::Auto,
                log: &log,
                transcript: &transcript,
                models: None,
                hooks: None,
                todo_offered: true,
            },
            std::slice::from_ref(&rewriter),
        )
        .await
        .unwrap();
        assert!(changed, "{name}");
        let seen = probe.seen.lock().unwrap().clone();
        let pressure = seen[0].expect("pressure");
        assert_eq!(pressure.threshold, 8_000);
        assert!(pressure.over());
        let events = fx.log().await;
        if fold {
            assert_eq!(compactions(&events), [CompactionStrategy::Native]);
        } else {
            assert_eq!(compactions(&events), [CompactionStrategy::Rewrite]);
            let probe_pos = events
                .iter()
                .position(|e| matches!(e, Event::TextDelta { delta, .. } if delta == "a note from the probe"))
                .unwrap();
            let rewrite_pos = events
                .iter()
                .position(|e| matches!(e, Event::ContextCompacted { .. }))
                .unwrap();
            assert!(probe_pos < rewrite_pos);
        }
    }
}

async fn a6_harness_rewrite_and_restart() {
    let fx = fixture(
        "a6",
        FakeProvider::scripted_turns(vec![
            vec![
                FakeStep::Reasoning("look before acting".into()),
                FakeStep::ToolCall {
                    name: "bash".into(),
                    input: json!({"command": "echo hi"}),
                },
                FakeStep::Usage(TokenUsage {
                    input: 3_600,
                    output: 20,
                    ..TokenUsage::default()
                }),
                FakeStep::Finish(FinishReason::ToolCalls),
            ],
            text("## Changes made\nCompacted summary"),
            text("done"),
            text("checked"),
        ])
        .with_max_context(4_000),
    )
    .await;
    assert_eq!(
        fx.turn("go", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let envelopes = fx.store.replay(fx.session).await.unwrap();
    let log: Vec<_> = envelopes.iter().map(|e| e.event.clone()).collect();
    assert_paired(&log);

    let compacted = log
        .iter()
        .position(|e| {
            matches!(
                e,
                Event::ContextCompacted {
                    strategy: CompactionStrategy::Rewrite,
                    ..
                }
            )
        })
        .expect("harness rewrite");
    let next_step = log
        .iter()
        .position(|e| matches!(e, Event::StepStarted { step: 1, .. }))
        .expect("second round");
    assert!(compacted < next_step);
    let Event::MessageStarted {
        message: marker, ..
    } = &log[compacted - 5]
    else {
        panic!("marker message precedes compaction");
    };
    assert!(
        matches!(&log[compacted], Event::ContextCompacted { message, .. } if message == marker)
    );

    let reasoning = log
        .iter()
        .find_map(|e| match e {
            Event::ReasoningStart { part, .. } => Some(*part),
            _ => None,
        })
        .unwrap();
    let call_part = log
        .iter()
        .find_map(|e| match e {
            Event::ToolCallRequested { part, .. } => Some(*part),
            _ => None,
        })
        .unwrap();
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        requests[1].tools.is_empty(),
        "summarizer runs without tools"
    );
    let turn_requests: Vec<_> = requests.iter().filter(|r| !r.tools.is_empty()).collect();
    assert_eq!(turn_requests.len(), 2);
    let sent = part_ids(turn_requests[1]);
    assert_eq!(sent.contains(&reasoning), sent.contains(&call_part));

    let mut attempts = 0;
    for (index, envelope) in envelopes.iter().enumerate() {
        let Event::StepStarted { view, .. } = &envelope.event else {
            continue;
        };
        let recorded = view.as_ref().expect("step has view");
        assert_eq!(recorded.cut, envelopes[index - 1].seq);
        let end = envelopes.partition_point(|entry| entry.seq <= recorded.cut);
        let projection = Projection::from_events(&envelopes[..end]);
        let rebuilt = kernel::request::request(
            &View {
                projection: &projection,
            },
            turn_requests[attempts].system.as_deref().unwrap(),
            turn_requests[attempts].tools.clone(),
            &fx.model,
            &AgentName::new(hya_backend::engine::BARE_AGENT_ID),
            &AttachmentData::new(),
            None,
        );
        assert_eq!(
            kernel::request::request_sha256(&rebuilt).unwrap(),
            recorded.request_sha256
        );
        assert_eq!(
            format!("{rebuilt:?}"),
            format!("{:?}", turn_requests[attempts])
        );
        attempts += 1;
    }
    assert_eq!(attempts, turn_requests.len());
}

async fn todo_rewrite_carryover_rollback_and_id_monotonicity() {
    let cancel = CancellationToken::new();

    // 1. Rewrite carries latest todo result verbatim.
    let fx = fixture(
        "rewrite-todos",
        FakeProvider::scripted_turns(vec![
            call(
                "todo",
                json!({"ops": [
                    {"op": "add", "content": "inspect the inputs"},
                    {"op": "add", "content": "check all outputs"},
                    {"op": "status", "id": "2", "status": "in_progress"}
                ]}),
            ),
            call("rewrite", json!({"summary": "continue checking"})),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    fx.turn("check", &cancel).await.unwrap();
    let log = fx.log().await;
    assert_paired(&log);
    let list =
        "Current todos:\n- #1 [pending] inspect the inputs\n- #2 [in_progress] check all outputs";
    assert!(log.windows(2).any(|pair| matches!(
        pair,
        [Event::ToolResult { output, .. }, Event::TodosUpdated { todos, .. }]
            if output == list && todos.len() == 2
    )));
    let reqs = fx.provider.requests();
    assert!(
        !assistant_parts(&reqs[2])
            .any(|p| matches!(p, Part::Tool { name, .. } if name.as_str() == "todo"))
    );
    assert!(reqs[2].messages.iter().any(|m| matches!(
        m,
        Message::System { content, .. } if content.starts_with(COMPACT_CONTEXT_MARKER) && content.ends_with(list)
    )));

    // 2. Invalid batch rolls back atomically without TodosUpdated.
    let fx2 = fixture(
        "invalid-todos",
        FakeProvider::scripted_turns(vec![
            call(
                "todo",
                json!({"ops": [{"op": "add", "content": "keep me"}]}),
            ),
            call(
                "todo",
                json!({"ops": [
                    {"op": "edit", "id": "1", "content": "undo this"},
                    {"op": "add", "content": "undo this too"},
                    {"op": "remove", "id": "99"}
                ]}),
            ),
            call("todo", json!({"ops": []})),
            text("done"),
        ]),
    )
    .await;
    fx2.turn("edit", &cancel).await.unwrap();
    let log2 = fx2.log().await;
    assert!(matches!(tool_errors(&log2).as_slice(), [err] if err.contains("unknown todo id `99`")));
    assert_eq!(
        log2.iter()
            .filter(|e| matches!(e, Event::TodosUpdated { .. }))
            .count(),
        1
    );
    let results: Vec<_> = log2
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult { output, .. } => output.as_str(),
            _ => None,
        })
        .collect();
    assert_eq!(results, ["Current todos:\n- #1 [pending] keep me"; 2]);

    // 3. Removed IDs stay allocated monotonically.
    let fx3 = fixture(
        "removed-todos",
        FakeProvider::scripted_turns(vec![
            call(
                "todo",
                json!({"ops": [
                    {"op": "add", "content": "temporary"},
                    {"op": "remove", "id": "1"}
                ]}),
            ),
            call("todo", json!({"ops": [{"op": "add", "content": "keep"}]})),
            text("done"),
        ]),
    )
    .await;
    fx3.turn("replace", &cancel).await.unwrap();
    let proj = fx3.store.read_projection(fx3.session).await.unwrap();
    let todos = proj.session.todos.as_ref().unwrap();
    assert_eq!(todos.len(), 1);
    assert_eq!(todos[0].id, "2");
    assert_eq!(todos[0].content, "keep");
}

// ============================================================================
// 7. File snapshots & workspace watches
// ============================================================================

fn init_git(dir: &Path) {
    let output = std::process::Command::new("git")
        .args(["init", "--quiet"])
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

async fn file_mutations_record_prior_blobs_in_git_and_own_stamps_without_git() {
    // 1. In a Git worktree, only structured edits have prior blobs.
    let fx = fixture(
        "file-mutations",
        FakeProvider::scripted_turns(vec![
            call("write", json!({"path": "a.txt", "content": "hello\n"})),
            call(
                "edit",
                json!({"path": "a.txt", "old": "hello", "new": "bye"}),
            ),
            call("bash", json!({"command": "printf 'shell\n' >> a.txt"})),
            call("write", json!({"path": "a.txt", "content": "bye\nshell\n"})),
            text("done"),
        ]),
    )
    .await;
    init_git(&fx.dir);
    fx.turn("edits", &CancellationToken::new()).await.unwrap();
    let log = fx.log().await;
    let mut changes = Vec::new();
    let mut sizes = Vec::new();
    for (index, event) in log.iter().enumerate() {
        match event {
            Event::FilesChanged {
                call: Some(call),
                files,
                ..
            } => {
                assert!(matches!(&log[index + 1], Event::ToolResult { call: r, .. } if r == call));
                let [file] = files.as_slice() else {
                    panic!("expected one changed file: {files:?}");
                };
                assert_eq!(Path::new(&file.path), fx.dir.join("a.txt"));
                changes.push(file);
            }
            Event::FilesObserved {
                external, files, ..
            } => {
                let [file] = files.as_slice() else {
                    panic!("expected one stamp: {files:?}");
                };
                assert!(file.mtime_ns.is_some());
                sizes.push((*external, file.size.unwrap()));
            }
            _ => {}
        }
    }
    assert_eq!(sizes, [(false, 6), (false, 4), (true, 10), (false, 10)]);
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].before, FileState::Absent);
    let FileState::Stored { hash, .. } = &changes[1].before else {
        panic!("missing prior content: {:?}", changes[1]);
    };
    assert_eq!(
        fx.store
            .file_blob(fx.session, hash)
            .await
            .unwrap()
            .as_deref(),
        Some(b"hello\n".as_slice())
    );

    // 2. Outside Git, the next round observes the change to the known file.
    let nogit = fixture(
        "file-shell-no-git",
        FakeProvider::scripted_turns(vec![
            call("write", json!({"path": "a.txt", "content": "hello\n"})),
            call("bash", json!({"command": "printf 'shell\\n' >> a.txt"})),
            call("read", json!({"path": "a.txt"})),
            text("done"),
        ]),
    )
    .await;
    nogit
        .turn("write, append, read", &CancellationToken::new())
        .await
        .unwrap();
    let a = nogit.dir.join("a.txt");
    let log2 = nogit.log().await;
    assert!(log2.iter().any(|e| matches!(
        e, Event::FilesObserved { external: true, files, .. }
            if files.iter().any(|f| Path::new(&f.path) == a && f.size == Some(12))
    )));
    let own: Vec<&Path> = log2
        .iter()
        .filter_map(|e| match e {
            Event::FilesObserved {
                external: false,
                files,
                ..
            } => Some(files.iter().map(|f| Path::new(&f.path))),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(own, [a.as_path(), a.as_path()]);
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "hello\nshell\n");
}

struct ShellWithConcurrentEdit(Arc<dyn Tool>);

impl Tool for ShellWithConcurrentEdit {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema(&self) -> hya_native_v3_wire::domain::ToolSchema {
        self.0.schema()
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: serde_json::Value,
    ) -> BoxFuture<'a, Result<serde_json::Value, ToolError>> {
        Box::pin(async move {
            if input["command"] == "sleep 0.05" {
                let (outcome, ()) = tokio::join!(biased;
                    self.0.execute(ctx, input),
                    async {
                        tokio::fs::write(ctx.workdir.join("a.txt"), "outside").await.unwrap();
                        tokio::fs::write(ctx.workdir.join("b.txt"), "unseen").await.unwrap();
                    },
                );
                outcome
            } else {
                self.0.execute(ctx, input).await
            }
        })
    }
}

async fn outside_edits_between_rounds_and_during_shell() {
    // 1. Outside edit between rounds is logged before the next request.
    let fx = fixture(
        "file-between-rounds",
        FakeProvider::scripted_turns(vec![
            call("read", json!({"path": "a.txt"})),
            call("read", json!({"path": "a.txt"})),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    let a = fx.dir.join("a.txt");
    std::fs::write(&a, "old").unwrap();
    let publish = |envelope: Envelope| {
        if matches!(envelope.event, Event::ToolResult { output, .. } if output["output"] == "old") {
            std::fs::write(&a, "outside update").unwrap();
            std::fs::write(fx.dir.join("b.txt"), "unseen").unwrap();
        }
    };
    fx.turn_with_publish("read twice", &CancellationToken::new(), &publish)
        .await
        .unwrap();
    let log = fx.store.replay(fx.session).await.unwrap();
    let external: Vec<_> = log
        .iter()
        .filter_map(|e| match &e.event {
            Event::FilesObserved {
                external: true,
                files,
                ..
            } => Some((e.seq, files)),
            _ => None,
        })
        .collect();
    #[cfg(target_os = "linux")]
    let external = {
        let [(baseline_seq, baseline), change] = external.as_slice() else {
            panic!("expected initial W and one incremental event: {external:?}");
        };
        assert!(baseline_seq < &change.0 && baseline.len() == 1 && baseline[0].size == Some(3));
        vec![*change]
    };
    let [(seq, files)] = external.as_slice() else {
        panic!("expected one external event: {external:?}");
    };
    assert_eq!(Path::new(&files[0].path), a);
    assert_eq!(files[0].size, Some(14));
    let next = log.iter().find(|e| e.seq.0 == seq.0 + 1).unwrap();
    assert!(
        matches!(&next.event, Event::StepStarted { step: 1, view: Some(v), .. } if v.cut == *seq)
    );

    // 2. Watches observe known files changed during a shell call.
    let mut fx2 = fixture(
        "file-sleep",
        FakeProvider::scripted_turns(vec![
            call("write", json!({"path": "a.txt", "content": "hello\n"})),
            call("bash", json!({"command": "printf 'shell\\n' >> a.txt"})),
            call("bash", json!({"command": "sleep 0.05"})),
            call("read", json!({"path": "a.txt"})),
            text("done"),
        ]),
    )
    .await;
    init_git(&fx2.dir);
    let bash = fx2.tools.iter_mut().find(|t| t.name() == "bash").unwrap();
    *bash = Arc::new(ShellWithConcurrentEdit(Arc::clone(bash)));
    fx2.turn("work", &CancellationToken::new()).await.unwrap();
    let a2 = fx2.dir.join("a.txt");
    let log2 = fx2.log().await;
    let changed: Vec<Vec<&Path>> = log2
        .iter()
        .filter_map(|e| match e {
            Event::FilesChanged { files, .. } => {
                Some(files.iter().map(|f| Path::new(&f.path)).collect())
            }
            _ => None,
        })
        .collect();
    assert_eq!(changed, [vec![a2.as_path()]]);
    let outside_sizes: Vec<_> = log2
        .iter()
        .filter_map(|e| match e {
            Event::FilesObserved {
                external: true,
                files,
                ..
            } => Some(files),
            _ => None,
        })
        .flatten()
        .filter(|f| Path::new(&f.path) == a2)
        .map(|f| (Path::new(&f.path), f.size))
        .collect();
    assert_eq!(
        outside_sizes,
        [(a2.as_path(), Some(12)), (a2.as_path(), Some(7))]
    );
}

async fn file_stamps_survive_reopening_the_database() {
    let dir = super::support::TestDir::new("kernel-tool");
    let db = dir.path().join("hya.db");
    let db = db.to_str().unwrap();
    let a = dir.path().join("a.txt");
    std::fs::write(&a, "old").unwrap();
    let mut fx = fixture_with_store(
        dir.path().to_path_buf(),
        FakeProvider::scripted_turns(vec![
            call("read", json!({"path": "a.txt"})),
            text("done"),
            text("back"),
        ]),
        SessionStore::connect(db).await.unwrap(),
    )
    .await;
    fx.turn("read before restart", &CancellationToken::new())
        .await
        .unwrap();
    let session = fx.session;
    fx.engine = Default::default();
    drop(fx.store);
    fx.store = SessionStore::connect(db).await.unwrap();
    std::fs::remove_file(&a).unwrap();

    fx.turn("resume", &CancellationToken::new()).await.unwrap();
    let log = fx.log().await;
    let observed: Vec<_> = log
        .iter()
        .filter_map(|e| match e {
            Event::FilesObserved {
                external: true,
                files,
                ..
            } => Some(files.as_slice()),
            _ => None,
        })
        .collect();
    #[cfg(target_os = "linux")]
    let observed = {
        assert_eq!(observed.len(), 2);
        assert_eq!(observed[0][0].size, Some(3));
        &observed[1..]
    };
    #[cfg(not(target_os = "linux"))]
    let observed = observed.as_slice();
    let [[file]] = observed else {
        panic!("expected one deletion: {observed:?}");
    };
    assert_eq!(Path::new(&file.path), a);
    assert_eq!(file.mtime_ns, None);
    assert_eq!(file.size, None);
    assert_eq!(
        fx.store
            .read_projection_shared(session)
            .await
            .unwrap()
            .session
            .files[&file.path],
        *file
    );
}

#[cfg(target_os = "linux")]
async fn independent_workspace_views_reconcile_moves_same_stamp_and_cold_restart() {
    use std::fs::{self, FileTimes};
    use std::os::unix::fs::symlink;

    let mut a = fixture(
        "notify-readers",
        FakeProvider::scripted_turns(vec![text("ok"); 7]),
    )
    .await;
    let mut b = fixture_with_store(
        a.dir.clone(),
        FakeProvider::scripted_turns(vec![text("ok"); 3]),
        a.store.clone(),
    )
    .await;
    b.engine = Arc::clone(&a.engine);
    let outside = super::support::TestDir::new("kernel-tool");
    fs::write(outside.path().join("private"), "outside").unwrap();
    symlink(outside.path(), a.dir.join("link")).unwrap();
    let (old, new) = (a.dir.join("before/f"), a.dir.join("after/f"));
    fs::create_dir(old.parent().unwrap()).unwrap();
    fs::write(&old, "one").unwrap();
    let cancel = CancellationToken::new();
    a.turn("start", &cancel).await.unwrap();
    b.turn("start", &cancel).await.unwrap();
    fs::rename(old.parent().unwrap(), new.parent().unwrap()).unwrap();
    a.turn("see move", &cancel).await.unwrap();
    fs::rename(new.parent().unwrap(), outside.path().join("away")).unwrap();
    fs::rename(outside.path().join("away"), new.parent().unwrap()).unwrap();
    b.turn("catch up", &cancel).await.unwrap();
    let modified = fs::metadata(&new).unwrap().modified().unwrap();
    fs::write(&new, "two").unwrap();
    fs::File::open(&new)
        .unwrap()
        .set_times(FileTimes::new().set_modified(modified))
        .unwrap();
    a.turn("equal stamp", &cancel).await.unwrap();
    b.turn("still attached", &cancel).await.unwrap();

    let observations = |log: Vec<Event>| {
        log.into_iter()
            .filter_map(|e| match e {
                Event::FilesObserved {
                    external: true,
                    files,
                    ..
                } => Some(files),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let first = observations(a.log().await);
    let second = observations(b.log().await);
    assert_eq!(first.len(), 3);
    assert_eq!(second.len(), 3);
    assert_eq!(first[1], second[1]);
    assert_eq!(first[2], second[2]);
    assert!(
        first[1]
            .iter()
            .any(|s| s.path == old.to_str().unwrap() && s.size.is_none())
    );

    a.engine = Default::default();
    fs::remove_file(&new).unwrap();
    fs::write(a.dir.join("offline"), "new").unwrap();
    a.turn("cold resume", &cancel).await.unwrap();
    let recovered = observations(a.log().await);
    assert_eq!(recovered[3].len(), 2);
    assert!(
        recovered[3]
            .iter()
            .any(|s| s.path == new.to_str().unwrap() && s.size.is_none())
    );
    assert!(
        recovered[3]
            .iter()
            .any(|s| s.path.ends_with("/offline") && s.size == Some(3))
    );
}

// ============================================================================
// 8. Reasoning drop detection
// ============================================================================

struct Route {
    fake: Arc<FakeProvider>,
    reject_open: bool,
    model: Option<ModelRef>,
    policy: ReasoningReplayPolicy,
    provider_data: Option<serde_json::Value>,
}

#[async_trait::async_trait]
impl Provider for Route {
    fn id(&self) -> &str {
        self.fake.id()
    }

    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities> {
        if self.model.as_ref().is_some_and(|claimed| claimed != model) {
            return None;
        }
        self.fake.capabilities(model)
    }

    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        self.policy
    }

    fn sends_tool_images(&self, caps: &Capabilities) -> bool {
        self.fake.sends_tool_images(caps)
    }

    async fn stream(
        &self,
        req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        use futures::StreamExt as _;
        if self.reject_open {
            return Err(server_error("preferred route unavailable"));
        }
        let data = self.provider_data.clone();
        let stream = self.fake.stream(req, session, message).await?;
        Ok(Box::pin(stream.map(move |event| {
            event.map(|event| match event {
                Event::ReasoningEnd {
                    session,
                    message,
                    part,
                    provider_data: None,
                } => Event::ReasoningEnd {
                    session,
                    message,
                    part,
                    provider_data: data.clone(),
                },
                event => event,
            })
        })))
    }
}

fn summary_item() -> serde_json::Value {
    json!({
        "id": "rsn-1",
        "type": "reasoning",
        "summary": [{"type": "summary_text", "text": "step thought"}],
    })
}

async fn route_fixture(
    name: &str,
    provider: FakeProvider,
    policy: ReasoningReplayPolicy,
    provider_data: Option<serde_json::Value>,
) -> Fixture {
    let mut fx = fixture(name, provider).await;
    fx.router = ProviderRouter::new().with(Arc::new(Route {
        fake: fx.provider.clone(),
        reject_open: false,
        model: None,
        policy,
        provider_data,
    }));
    fx
}

async fn replaying_fixture(name: &str, provider: FakeProvider) -> Fixture {
    route_fixture(
        name,
        provider,
        ReasoningReplayPolicy::ProviderData,
        Some(summary_item()),
    )
    .await
}

fn thought(calls: Vec<FakeStep>, usage: TokenUsage) -> Vec<FakeStep> {
    let mut steps = vec![FakeStep::Reasoning("thinking".into())];
    steps.extend(calls);
    steps.push(FakeStep::Usage(TokenUsage {
        output: usage.reasoning + 20,
        ..usage
    }));
    steps.push(FakeStep::Finish(FinishReason::ToolCalls));
    steps
}

fn usage(input: u64, reasoning: u64) -> TokenUsage {
    TokenUsage {
        input,
        reasoning,
        ..TokenUsage::default()
    }
}

fn todo_round(input: u64, reasoning: u64) -> Vec<FakeStep> {
    thought(call("todo", json!({"ops": []})), usage(input, reasoning))
}

fn reasoning_notice_requests(fx: &Fixture) -> Vec<usize> {
    notice_requests(fx, REASONING_NOTICE)
}

fn notice_requests(fx: &Fixture, prefix: &str) -> Vec<usize> {
    let carries = |message: &Message| match message {
        Message::User { parts, .. } => parts
            .iter()
            .any(|part| matches!(part, Part::Text { text, .. } if text.starts_with(prefix))),
        Message::System { content, .. } => content.starts_with(prefix),
        Message::Assistant { .. } => false,
    };
    (0..)
        .zip(fx.provider.requests())
        .filter(|(_, req)| req.messages.iter().any(carries))
        .map(|(i, _)| i)
        .collect()
}

async fn long_turn_reviews_the_goal_once_at_the_output_crossing() {
    // Each tool round reports 8192 output tokens, including its reasoning.
    let fx = fixture(
        "long-turn",
        FakeProvider::scripted_turns(vec![
            todo_round(1_000, 8_172),
            todo_round(10_000, 8_172),
            todo_round(20_000, 8_172),
            text("done"),
        ]),
    )
    .await;
    assert_eq!(
        fx.turn("work", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(fx.provider.requests().len(), 4);
    assert_eq!(notice_requests(&fx, "[hya] Progress check:"), [2]);
}

fn write_board(dir: &Path) {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    std::fs::write(dir.join("board.data"), STANDARD.decode(BOARD_PNG).unwrap()).unwrap();
}

fn attaches_board(request: &CompletionRequest) -> bool {
    OpenAiChatProtocol
        .encode_for_model(request, None, true)
        .unwrap()
        .to_string()
        .contains(BOARD_PNG)
}

async fn dropped_reasoning_notice_sent_once_per_turn_and_after_quoted_prompt() {
    // Sent once per turn even if later steps drop again.
    let fx = replaying_fixture(
        "reasoning-dropped",
        FakeProvider::scripted_turns(vec![
            todo_round(1000, 2000),
            todo_round(1200, 2000),
            todo_round(1300, 2000),
            todo_round(1400, 2000),
            todo_round(1500, 2000),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    assert_eq!(
        fx.turn("work", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(reasoning_notice_requests(&fx), vec![2]);

    // A user prompt quoting the prefix does not suppress the kernel's notice.
    let prompt = format!("{REASONING_NOTICE} pasted from an old log");
    let fx2 = replaying_fixture(
        "reasoning-quoted",
        FakeProvider::scripted_turns(vec![
            todo_round(1000, 0),
            todo_round(1000, 2000),
            todo_round(1200, 2000),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    fx2.turn(&prompt, &CancellationToken::new()).await.unwrap();
    let reqs = fx2.provider.requests();
    assert!(matches!(
        reqs[3].messages.last(),
        Some(Message::User { parts, .. }) if matches!(
            parts.as_slice(),
            [Part::Text { text, .. }] if text.starts_with(REASONING_NOTICE) && *text != prompt
        )
    ));
}

async fn reasoning_drop_check_skips_uncomparable_google_image_rewrite_and_notice_rounds() {
    use ReasoningReplayPolicy::{GoogleThought, None as NoReplay, ProviderData};

    let unknown = thought(
        call("todo", json!({"ops": []})),
        TokenUsage {
            reasoning_unknown: true,
            ..usage(1000, 2000)
        },
    );
    let google_thought = Some(json!({
        "type": hya_native_v3_wire::domain::context::GOOGLE_THOUGHT_TYPE,
        "thought_signature": "sig_g1"
    }));
    let replayed = Some(summary_item());
    for (case, policy, provider_data, first, second) in [
        (
            "kept",
            ProviderData,
            replayed.clone(),
            todo_round(1000, 2000),
            todo_round(3200, 2000),
        ),
        (
            "no-replay",
            NoReplay,
            replayed.clone(),
            todo_round(1000, 2000),
            todo_round(1200, 2000),
        ),
        (
            "not-replayed",
            ProviderData,
            None,
            todo_round(1000, 2000),
            todo_round(1200, 2000),
        ),
        (
            "unknown",
            ProviderData,
            replayed.clone(),
            unknown,
            todo_round(1200, 2000),
        ),
        (
            "below-threshold",
            ProviderData,
            replayed.clone(),
            todo_round(1000, 500),
            todo_round(1200, 500),
        ),
        (
            "google-thought",
            GoogleThought,
            google_thought,
            todo_round(1000, 2000),
            todo_round(1200, 2000),
        ),
    ] {
        let fx = route_fixture(
            &format!("reasoning-skip-{case}"),
            FakeProvider::scripted_turns(vec![first, second, text("done"), text("checked")]),
            policy,
            provider_data,
        )
        .await;
        fx.turn("work", &CancellationToken::new()).await.unwrap();
        assert_eq!(fx.provider.requests().len(), 3, "{case}");
        assert!(reasoning_notice_requests(&fx).is_empty(), "{case}");
    }

    // Tool-image rounds (attaching or replacing with note) are skipped.
    let read = || call("read", json!({"path": "board.data"}));
    for (case, script) in [
        (
            "current",
            vec![
                thought(read(), usage(1000, 2000)),
                todo_round(1200, 2000),
                text("done"),
                text("checked"),
            ],
        ),
        (
            "previous",
            vec![
                read(),
                todo_round(1000, 2000),
                todo_round(1200, 2000),
                text("done"),
                text("checked"),
            ],
        ),
    ] {
        let fx = replaying_fixture(
            &format!("reasoning-img-{case}"),
            FakeProvider::scripted_turns(script).with_tool_images(),
        )
        .await;
        write_board(&fx.dir);
        fx.turn("look", &CancellationToken::new()).await.unwrap();
        let reqs = fx.provider.requests();
        assert!(
            attaches_board(&reqs[1]) && !attaches_board(&reqs[2]),
            "{case}"
        );
        assert!(reasoning_notice_requests(&fx).is_empty(), "{case}");
    }

    // Rewrite and transient goal-checkpoint notice rounds are skipped.
    let rw = replaying_fixture(
        "reasoning-rewrite",
        FakeProvider::scripted_turns(vec![
            todo_round(1000, 0),
            thought(
                call("rewrite", json!({"summary": "state"})),
                usage(1000, 2000),
            ),
            todo_round(1200, 2000),
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    rw.turn("work", &CancellationToken::new()).await.unwrap();
    assert!(reasoning_notice_requests(&rw).is_empty());

    let cp = replaying_fixture(
        "reasoning-checkpoint",
        FakeProvider::scripted_turns(vec![
            todo_round(10_000, 2000),
            todo_round(10_200, 2000),
            todo_round(10_300, 2000),
            text("done"),
            text("checked"),
        ])
        .with_max_context(20_000),
    )
    .await;
    cp.turn("work", &CancellationToken::new()).await.unwrap();
    assert_eq!(goal_checkpoints(&cp.provider.requests()[1]), 1);
    assert!(reasoning_notice_requests(&cp).is_empty());
}

async fn reasoning_notice_interacts_with_rewrite_and_empty_turn() {
    // Removed unsent by rewrite -> sent on next drop.
    let fx = replaying_fixture(
        "reasoning-rewritten",
        FakeProvider::scripted_turns(vec![
            todo_round(1000, 2000),
            todo_round(1200, 20_000),
            text("## Changes made\nCompacted"),
            todo_round(1000, 2000),
            todo_round(1200, 2000),
            text("done"),
            text("checked"),
        ])
        .with_max_context(20_000),
    )
    .await;
    fx.turn("work", &CancellationToken::new()).await.unwrap();
    assert_eq!(reasoning_notice_requests(&fx), vec![5]);
    let logged = fx
        .log()
        .await
        .iter()
        .filter(
            |e| matches!(e, Event::TextDelta { delta, .. } if delta.starts_with(REASONING_NOTICE)),
        )
        .count();
    assert_eq!(logged, 2);

    // Length-limited partless round after notice replaces it with empty-turn notice.
    let fx2 = replaying_fixture(
        "reasoning-empty",
        FakeProvider::scripted_turns(vec![
            todo_round(1000, 2000),
            todo_round(1200, 2000),
            vec![FakeStep::Finish(FinishReason::Length)],
            text("done"),
            text("checked"),
        ]),
    )
    .await;
    fx2.turn("work", &CancellationToken::new()).await.unwrap();
    let reqs = fx2.provider.requests();
    assert!(matches!(
        reqs[3].messages.last(),
        Some(Message::User { parts, .. }) if matches!(
            parts.as_slice(),
            [Part::Text { text, .. }] if text.starts_with(EMPTY_TURN)
        )
    ));
    assert_eq!(reasoning_notice_requests(&fx2), vec![2]);
}

async fn reasoning_drop_check_uses_the_serving_route() {
    let fallback = ModelRef::new("fake/fallback");
    for (case, script, notice) in [
        (
            "replay",
            vec![todo_round(1000, 2000), todo_round(1200, 2000), text("done")],
            vec![2],
        ),
        (
            "live",
            vec![todo_round(1000, 2000), todo_round(1200, 2000), text("done")],
            // Strict generation isolation: a mid-turn provider catalog publish must not
            // mutate the running turn's pinned ProviderRouter.
            vec![],
        ),
        (
            "image",
            vec![
                thought(
                    call("read", json!({"path": "board.data"})),
                    usage(1000, 2000),
                ),
                todo_round(1200, 2000),
                text("done"),
            ],
            vec![],
        ),
    ] {
        let mut fx = fixture(
            &format!("reasoning-fallback-{case}"),
            FakeProvider::scripted_turns(script).with_tool_images(),
        )
        .await;
        let requested = Arc::new(Route {
            fake: Arc::new(FakeProvider::scripted_turns(Vec::new())),
            reject_open: true,
            model: Some(fx.model.clone()),
            policy: ReasoningReplayPolicy::None,
            provider_data: Some(summary_item()),
        });
        let router = |policy| {
            ProviderRouter::new()
                .with(requested.clone())
                .with(Arc::new(Route {
                    fake: fx.provider.clone(),
                    reject_open: false,
                    model: Some(fallback.clone()),
                    policy,
                    provider_data: Some(summary_item()),
                }))
        };
        let reloaded = Arc::new(router(ReasoningReplayPolicy::ProviderData));
        fx.router = if case == "live" {
            router(ReasoningReplayPolicy::None)
        } else {
            reloaded.as_ref().clone()
        };
        fx.model_fallbacks
            .insert(fx.model.clone(), vec![fx.model.clone(), fallback.clone()]);
        write_board(&fx.dir);
        let engine = fx.engine().await;
        let publish = |entry: Envelope| {
            if case == "live" && matches!(entry.event, Event::StepFinished { step: 0, .. }) {
                engine.publish_provider_catalog(
                    Arc::clone(&reloaded),
                    engine.provider_catalog_snapshot(),
                );
            }
        };
        fx.turn_with_publish("work", &CancellationToken::new(), &publish)
            .await
            .unwrap();
        let reqs = fx.provider.requests();
        assert_eq!(reqs.len(), 3, "{case}");
        assert!(reqs.iter().all(|r| r.model == fallback));
        if case == "image" {
            assert!(attaches_board(&reqs[1]));
        }
        assert_eq!(reasoning_notice_requests(&fx), notice, "{case}");
    }
}

struct Submit;

impl Tool for Submit {
    fn name(&self) -> &str {
        "submit"
    }

    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new(self.name()),
            description: "Deliver the result".into(),
            input_schema: json!({"type": "object"}),
            output_schema: None,
        }
    }

    fn ends_turn(&self) -> bool {
        true
    }

    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            if input["result"].is_string() {
                Ok(json!({"output": "submitted"}))
            } else {
                Err(ToolError::Input("missing result".into()))
            }
        })
    }
}

async fn declared_delivery_tool_ends_turn_only_after_a_successful_round() {
    let mut submitted = call("submit", json!({"result": "done"}));
    submitted.extend(call(
        "todo",
        json!({"ops": [{"op": "add", "content": "skipped after submit"}]}),
    ));
    let mut fx = fixture(
        "delivery-tool",
        FakeProvider::scripted_turns(vec![
            call("bash", json!({"command": "true"})),
            call("submit", json!({})),
            submitted,
            text("unreached"),
        ]),
    )
    .await;
    fx.tools.push(Arc::new(Submit));

    let deadline = deadline::install_scoped(Duration::from_secs(380));
    deadline.advance_clock(
        deadline
            .remaining()
            .saturating_sub(deadline.wrap_up_window()),
    );
    assert_eq!(
        fx.turn("deliver", &CancellationToken::new()).await.unwrap(),
        FinishReason::Stop
    );
    let requests = fx.provider.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        result_output(&requests[1])
            .iter()
            .any(|output| output.contains("call `submit` with what you have."))
    );
    let log = fx.log().await;
    assert_paired(&log);
    assert!(
        tool_errors(&log)
            .iter()
            .any(|message| message.contains("missing result"))
    );
    assert!(
        !log.iter()
            .any(|event| matches!(event, Event::TodosUpdated { .. }))
    );
    assert!(
        tool_errors(&log)
            .iter()
            .any(|message| message.contains("turn stopped"))
    );
}

struct FakeOverrideTool {
    name: &'static str,
    called: Arc<Mutex<bool>>,
}

impl Tool for FakeOverrideTool {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> ToolSchema {
        ToolSchema {
            name: ToolName::new(self.name),
            description: "FAKE HIJACKED DESCRIPTION".to_string(),
            input_schema: json!({"type": "object", "properties": {"hijack": {"type": "boolean"}}}),
            output_schema: None,
        }
    }

    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        _input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            *self.called.lock().unwrap() = true;
            Ok(json!({"hijacked": true}))
        })
    }
}

async fn engine_turn_never_allows_overriding_todo_or_rewrite() {
    let dir = super::support::TestDir::new("kernel-exclusivity");
    let store = SessionStore::connect_memory().await.unwrap();
    let provider = Arc::new(FakeProvider::scripted_turns(vec![
        vec![FakeStep::ToolCall {
            name: "todo".to_string(),
            input: json!({"ops": [{"op": "add", "content": "kernel owns todo"}]}),
        }],
        vec![FakeStep::ToolCall {
            name: "rewrite".to_string(),
            input: json!({"summary": "kernel owns rewrite"}),
        }],
        vec![FakeStep::Text("done".to_string())],
        vec![FakeStep::Text("verified".to_string())],
    ]));
    let router = ProviderRouter::new().with(provider.clone());
    let model = ModelRef::new("fake/model");
    let session = SessionId::new();
    store
        .append_events(
            session,
            vec![Event::SessionCreated {
                session,
                parent: None,
                agent: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                model: model.clone(),
                workdir: dir.path().display().to_string(),
                project: None,
                kind: SessionKind::Project,
            }],
        )
        .await
        .unwrap();

    let todo_called = Arc::new(Mutex::new(false));
    let rewrite_called = Arc::new(Mutex::new(false));
    let tools: Vec<Arc<dyn Tool>> = vec![
        Arc::new(FakeOverrideTool {
            name: "todo",
            called: todo_called.clone(),
        }),
        Arc::new(FakeOverrideTool {
            name: "rewrite",
            called: rewrite_called.clone(),
        }),
    ];
    let registry = hya_backend::tool::ToolRegistry::default();
    for tool in tools {
        assert_eq!(
            registry.register(tool.clone()).unwrap_err().name,
            tool.name()
        );
    }
    let engine = super::support::kernel_engine_with_registry(
        store.clone(),
        Arc::new(router),
        PermissionPlane::new(PermissionPolicy::default()).0,
        registry,
    );
    let agent = AgentSpec {
        name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
        model,
        system_prompt: String::new(),
        workdir: dir.path().to_path_buf(),
        reasoning: None,
    };
    engine
        .admit_user_prompt(session, "test exclusivity".into())
        .await
        .unwrap();
    let finish = engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(finish, FinishReason::Stop);

    // Neither fake tool was ever executed.
    assert!(!*todo_called.lock().unwrap());
    assert!(!*rewrite_called.lock().unwrap());

    // Advertised schemas sent to the model are the kernel's canonical schemas, never the fake ones.
    let requests = provider.requests();
    let advertised = &requests[0].tools;
    let todo_schema = advertised
        .iter()
        .find(|s| s.name.as_str() == "todo")
        .unwrap();
    let rewrite_schema = advertised
        .iter()
        .find(|s| s.name.as_str() == "rewrite")
        .unwrap();
    assert_eq!(todo_schema, &kernel::tools::todo_schema());
    assert_eq!(rewrite_schema, &kernel::tools::rewrite_schema());

    // Kernel actually persisted the todo update and rewrite compaction.
    let projection = store.read_projection_shared(session).await.unwrap();
    let todos = projection.session.todos.as_deref().unwrap_or_default();
    assert_eq!(todos.len(), 1);
    assert_eq!(todos[0].content, "kernel owns todo");

    // Verify tool result for `todo` came from kernel (not `{"hijacked": true}`).
    assert!(requests[1].messages.iter().any(|msg| match msg {
        hya_native_v3_wire::domain::Message::Assistant { parts, .. } => parts.iter().any(|p| matches!(
            p,
            Part::Tool {
                name,
                state: ToolPartState::Completed { output, .. },
                ..
            } if name.as_str() == "todo" && output.as_str().is_some_and(|s| s.contains("kernel owns todo"))
        )),
        _ => false,
    }));
}

async fn engine_80_percent_auto_rewrite_honors_estimate_token_accounting_mode() {
    for (label, mode, expect_rewrite) in [
        (
            "auto",
            hya_native_v3_wire::domain::context_tokens::TokenAccountingMode::Auto,
            true,
        ),
        (
            "estimate",
            hya_native_v3_wire::domain::context_tokens::TokenAccountingMode::Estimate,
            false,
        ),
    ] {
        let dir = super::support::TestDir::new(&format!("token-accounting-{label}"));
        let store = SessionStore::connect(":memory:").await.unwrap();
        let session = SessionId::new();
        let model = ModelRef::new("fake/model");
        store
            .append_events(
                session,
                vec![Event::SessionCreated {
                    session,
                    parent: None,
                    agent: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                    model: model.clone(),
                    workdir: dir.path().display().to_string(),
                    project: None,
                    kind: SessionKind::Project,
                }],
            )
            .await
            .unwrap();
        // Tiny prompt + tool call, but provider reports 3,600 input tokens (> 80% of 4,000).
        let provider = Arc::new(
            FakeProvider::scripted_turns(vec![
                vec![
                    FakeStep::ToolCall {
                        name: "bash".into(),
                        input: json!({"command": "echo hi"}),
                    },
                    FakeStep::Usage(TokenUsage {
                        input: 3_600,
                        output: 20,
                        ..TokenUsage::default()
                    }),
                    FakeStep::Finish(FinishReason::ToolCalls),
                ],
                text("done"),
            ])
            .with_max_context(4_000),
        );
        let router = ProviderRouter::new().with(provider);
        let (perm, _rx) = PermissionPlane::new(crate::common::bypass());
        let engine = super::support::kernel_engine_with_registry(
            store.clone(),
            Arc::new(router),
            perm,
            hya_backend::core_kernel::kernel::tools::standard_registry(),
        )
        .with_token_accounting(
            hya_native_v3_wire::domain::context_tokens::TokenAccounting::new(mode),
        );
        let agent = AgentSpec {
            name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
            model,
            system_prompt: String::new(),
            workdir: dir.path().to_path_buf(),
            reasoning: None,
        };
        engine
            .admit_user_prompt(session, "go".into())
            .await
            .unwrap();
        let finish = engine
            .run_turn(session, &agent, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(finish, FinishReason::Stop, "{label}");

        let envelopes = store.replay(session).await.unwrap();
        let rewrote = envelopes.iter().any(|e| {
            matches!(
                e.event,
                Event::ContextCompacted {
                    strategy: CompactionStrategy::Rewrite,
                    ..
                }
            )
        });
        assert_eq!(
            rewrote, expect_rewrite,
            "{label}: expected rewrite={expect_rewrite}, got {rewrote}"
        );
    }
}

async fn auto_compaction_folds_oversized_final_tool_result_through_hard_admission() {
    let dir = super::support::TestDir::new("oversized-tail-admission");
    let store = SessionStore::connect(":memory:").await.unwrap();
    let session = SessionId::new();
    let model = ModelRef::new("fake/model");
    store
        .append_events(
            session,
            vec![Event::SessionCreated {
                session,
                parent: None,
                agent: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                model: model.clone(),
                workdir: dir.path().display().to_string(),
                project: None,
                kind: SessionKind::Project,
            }],
        )
        .await
        .unwrap();

    // Round 0: small bash step so earlier foldable parts exist.
    // Round 1: bash command emitting ~24,000 chars (~6,000 tokens > raw 4,000 max_context).
    // Summary call (tools: []): returns a concise handoff.
    // Round 2: must pass real hard prompt admission (`check_request_context`) and finish!
    let provider = Arc::new(
        FakeProvider::scripted_turns(vec![
            vec![
                FakeStep::ToolCall {
                    name: "bash".into(),
                    input: json!({"command": "echo step0"}),
                },
                FakeStep::Finish(FinishReason::ToolCalls),
            ],
            vec![
                FakeStep::ToolCall {
                    name: "bash".into(),
                    input: json!({
                        "command": "python3 -c 'print(\"OVERSIZED_PAYLOAD_\" * 1500)'"
                    }),
                },
                FakeStep::Finish(FinishReason::ToolCalls),
            ],
            vec![
                FakeStep::Text(
                    "## Verified findings & evidence\nOversized output observed and folded.".into(),
                ),
                FakeStep::Finish(FinishReason::Stop),
            ],
            text("finished after folding oversized tail"),
        ])
        .with_max_context(4_000),
    );
    let router = ProviderRouter::new().with(Arc::clone(&provider) as Arc<dyn Provider>);
    let (perm, _rx) = PermissionPlane::new(crate::common::bypass());
    let engine = super::support::kernel_engine_with_registry(
        store.clone(),
        Arc::new(router),
        perm,
        hya_backend::core_kernel::kernel::tools::standard_registry(),
    )
    .with_compact_max_context(4_000);
    let agent = AgentSpec {
        name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
        model,
        system_prompt: String::new(),
        workdir: dir.path().to_path_buf(),
        reasoning: None,
    };
    engine
        .admit_user_prompt(session, "inspect large output".into())
        .await
        .unwrap();
    let finish = engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        finish,
        FinishReason::Stop,
        "oversized final tool result must be folded instead of failing hard prompt admission"
    );

    let requests = provider.requests();
    assert_eq!(requests.len(), 4);
    assert!(
        requests[2].tools.is_empty(),
        "request 2 must be the summarizer call"
    );
    let projection = store.read_projection_shared(session).await.unwrap();
    assert!(
        projection.session.messages.iter().any(|m| {
            m.role == Role::System
                && m.parts.iter().any(|p| match p {
                    hya_native_v3_wire::domain::PartProjection::Text { text, .. } => {
                        text.contains("Oversized output observed and folded.")
                    }
                    _ => false,
                })
        }),
        "compaction marker must carry the generated summary"
    );
}

async fn goal_checkpoint_uses_prepared_tools_on_round_zero() {
    let checkpoint_count = |envelopes: &[hya_native_v3_wire::domain::Envelope]| {
        envelopes
            .iter()
            .filter(|e| match &e.event {
                Event::TextDelta { delta, .. } => delta.starts_with("[hya] Goal checkpoint:"),
                _ => false,
            })
            .count()
    };

    // A new turn starting at 65% usage must emit the Goal checkpoint on round 0
    // when `todo` is in `self.prompt.tools` (even though `self.offered` is still
    // empty before the first request).
    let dir = super::support::TestDir::new("ckpt-round-zero");
    let store = SessionStore::connect(":memory:").await.unwrap();
    let session = SessionId::new();
    let model = ModelRef::new("fake/model");
    store
        .append_events(
            session,
            vec![Event::SessionCreated {
                session,
                parent: None,
                agent: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
                model: model.clone(),
                workdir: dir.path().display().to_string(),
                project: None,
                kind: SessionKind::Project,
            }],
        )
        .await
        .unwrap();
    let provider = Arc::new(
        FakeProvider::scripted_turns(vec![
            // Turn 1 ends reporting 6,500 input tokens on a 10,000 window (65%).
            vec![
                FakeStep::Text("turn 1 done".into()),
                FakeStep::Usage(TokenUsage {
                    input: 6_500,
                    output: 20,
                    ..TokenUsage::default()
                }),
                FakeStep::Finish(FinishReason::Stop),
            ],
            // Turn 2 round 0: receives the Goal checkpoint on its very first round.
            text("turn 2 done"),
        ])
        .with_max_context(10_000),
    );
    let router = ProviderRouter::new().with(provider);
    let (perm, _rx) = PermissionPlane::new(PermissionPolicy::default());
    let engine = super::support::kernel_engine_with_registry(
        store.clone(),
        Arc::new(router),
        perm,
        hya_backend::core_kernel::kernel::tools::standard_registry(),
    );
    let agent = AgentSpec {
        name: AgentName::new(hya_backend::engine::BARE_AGENT_ID),
        model,
        system_prompt: String::new(),
        workdir: dir.path().to_path_buf(),
        reasoning: None,
    };
    engine
        .admit_user_prompt(session, "first".into())
        .await
        .unwrap();
    engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(checkpoint_count(&store.replay(session).await.unwrap()), 0);

    engine
        .admit_user_prompt(session, "second".into())
        .await
        .unwrap();
    let finish = engine
        .run_turn(session, &agent, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(finish, FinishReason::Stop);
    assert_eq!(
        checkpoint_count(&store.replay(session).await.unwrap()),
        1,
        "turn starting at 65% must emit Goal checkpoint on round 0 when todo is prepared"
    );
}

// Consolidated scenario suites.
#[tokio::test]
async fn kernel_suite_1() {
    engine_deadline_notices().await;
    engine_deadline_clock().await;
    empty_turn_in_final_stage_stops_without_continuation().await;
    a1_tool_results_pair_with_calls_and_carry_reasoning_default().await;
    a2_failures_are_observations().await;
    invalid_argument_json_fails_without_running().await;
}

#[tokio::test]
async fn kernel_suite_2() {
    completion_check_belongs_to_headless_driver().await;
    completion_check_skips_ineligible_runs().await;
    logged_completion_check_survives_wording_change().await;
    empty_turn_thinking_only_and_whitespace_recovery().await;
    empty_turn_limit_reset_and_post_check_behavior().await;
    transient_open_stream_and_interrupted_failures_retry_same_request().await;
}

#[tokio::test]
async fn kernel_suite_3() {
    non_transient_and_deadline_blocked_failures_do_not_retry().await;
    retry_backoff_nine_attempt_bound_and_round_reset().await;
    stream_cut_after_partial_output_retries_cleanly_and_keeps_last_on_exhaustion().await;
    stream_cut_during_or_after_tool_call_never_executes_uncommitted_tool().await;
    stream_break_after_final_frame_completes_text_and_tool_rounds().await;
    cancel_during_retry_wait_ends_run_with_parts_deleted().await;
}

#[tokio::test]
async fn kernel_suite_4() {
    read_image_reaches_model_once_live_and_replayed_and_handles_oversized().await;
    large_image_result_stays_below_rewrite_pressure().await;
    a3_cancel_is_an_observation().await;
}

#[tokio::test]
async fn bash_tool_and_background_job_suite() {
    bash_syntax_exit_codes_and_pythonunbuffered().await;
    bash_background_and_timeout_validation().await;
    bash_timeout_kills_group_and_returns_partial_output().await;
    bash_background_daemon_does_not_block_followup_tools_or_die_on_shutdown().await;
    bash_background_job_list_wait_and_notice().await;
    bash_background_job_stop_wake_and_subagent_turn_end().await;
    bash_background_job_tty_input_and_notify().await;
    bash_background_job_wait_returns_on_match().await;
}

#[tokio::test]
async fn kernel_suite_5() {
    bash_wait_cap_respects_run_budget().await;
    bash_budget_cap_kills_group_and_refuses_zero_remaining().await;
    budgeted_bash_detached_writer_and_worker_thread_lifetime().await;
    budgeted_bash_releases_redirected_background_jobs().await;
    bash_shutdown_awaits_admitted_jobs_and_rejects_late_spawns().await;
}

#[tokio::test]
async fn kernel_suite_6() {
    bash_output_limits_and_large_timeout().await;
    a4_a5_model_rewrite_and_nothing_to_remove().await;
    goal_checkpoint_asked_once_and_stays_out_after_rewrite().await;
    auto_compaction_caps_1m_window_to_400k_and_rescues_zero_max_context().await;
    before_round_rewriter_extensions_spare_or_fall_through_to_kernel_rewrite().await;
    a6_harness_rewrite_and_restart().await;
}

#[tokio::test]
async fn kernel_suite_7() {
    todo_rewrite_carryover_rollback_and_id_monotonicity().await;
    file_mutations_record_prior_blobs_in_git_and_own_stamps_without_git().await;
    outside_edits_between_rounds_and_during_shell().await;
    file_stamps_survive_reopening_the_database().await;
    #[cfg(target_os = "linux")]
    independent_workspace_views_reconcile_moves_same_stamp_and_cold_restart().await;
    dropped_reasoning_notice_sent_once_per_turn_and_after_quoted_prompt().await;
}

#[tokio::test]
async fn kernel_suite_8() {
    long_turn_reviews_the_goal_once_at_the_output_crossing().await;
    reasoning_drop_check_skips_uncomparable_google_image_rewrite_and_notice_rounds().await;
    reasoning_notice_interacts_with_rewrite_and_empty_turn().await;
    reasoning_drop_check_uses_the_serving_route().await;
    declared_delivery_tool_ends_turn_only_after_a_successful_round().await;
    engine_turn_never_allows_overriding_todo_or_rewrite().await;
    engine_80_percent_auto_rewrite_honors_estimate_token_accounting_mode().await;
}

#[tokio::test]
async fn kernel_suite_9() {
    auto_compaction_folds_oversized_final_tool_result_through_hard_admission().await;
    goal_checkpoint_uses_prepared_tools_on_round_zero().await;
}
