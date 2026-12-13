pub mod file_snapshot;
pub mod prompt;
pub mod request;
mod rewrite;
pub mod round;
pub mod tools;
mod workspace;

use crate::{
    core_kernel::error::CoreError,
    provider::{
        CompletionRequest, ProviderRouter, invalid_tool_arguments, router::BatchEventStream,
    },
    store::SessionStore,
    tool::{ToolError, rewrite::SessionLog},
};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{
    Event as E, EventSeq, FinishReason as FR, Message, MessageId, ModelRef, PartProjection,
    Projection, SessionId, TokenUsage, ToolCallId,
    context::{
        REASONING_DEADLINE_NOTICE_PREFIX, ReasoningReplayPolicy, ToolImageReplay,
        current_turn_start, render_todos,
    },
    event::ViewRef,
};
use rewrite::Initiator;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
pub use {
    rewrite::{before_round, before_round_cached, rewrite_now},
    round::{CompleteText, DeadlineCut, Failure, Round, ToolCall},
    workspace::{ToolFileCheckpoint, WorkspaceWatches},
};
pub const AGENT: &str = "kernel";
pub const EMPTY_TURN_NOTICES: usize = 2;
const PROGRESS_CHECK_OUTPUT: u64 = 16_384;
const PROGRESS_CHECK: &str = concat!(
    "[hya] Progress check: compare the current result and evidence with the user's requirements. ",
    "If all are verified, finish now. Otherwise focus the next action on a concrete gap. ",
    "Respect requested optimization goals and stopping conditions. Skip unrequested refinements. ",
    "No reply to this notice is needed.",
);
pub const COMPLETION_CHECK: &str = concat!(
    "[hya] Completion check, sent once before this run ends. Compare the result with the request itself, not with your memory of it.\n",
    "Use the existing tool results first. If they already verify the final state against the request, ",
    "give the requested answer now without repeating checks or narrating this review.\n",
    "Check only what is missing, uncertain, or changed since verification. Compare exact requirements ",
    "literally. For variable inputs, test a case beyond the example. Use evidence independent of your ",
    "implementation and its assumptions. Fix confirmed gaps and recheck affected results.\n",
    "Remove your temporary files and unintended edits. Leave unrelated work alone. ",
    "Never repeat or reverse an external action. ",
    "Report any remaining uncertainty within the requested format.",
);
pub(crate) const EMPTY_TURN: &str = "[hya] Your last turn ended with thinking only: no answer or tool call was received (after {n} output tokens). Continue from any useful conclusion below with the next tool call or your final answer. Record results you need later in brief visible text or the todo list rather than holding them only in thought.";
const REASONING_DROPPED_NOTICE: &str = "[hya] Reasoning replay notice: earlier private reasoning may not be carried into later steps. Keep key conclusions, decisions, and evidence needed to resume in brief visible text alongside your tool calls or in the todo list.";
const fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}
const MIN: Duration = secs(60);
pub const ROUND_RETRY_WAITS: [Duration; 8] =
    [secs(5), secs(10), secs(20), secs(40), MIN, MIN, MIN, MIN];
type Res<'a, T = ()> = BoxFuture<'a, Result<T, CoreError>>;
pub struct View<'a> {
    pub projection: &'a Projection,
}
impl View<'_> {
    #[must_use]
    pub fn cut(&self) -> EventSeq {
        EventSeq(self.projection.last_seq)
    }
}
pub fn is_completion_check(text: &str) -> bool {
    text.lines().next() == COMPLETION_CHECK.lines().next()
}
pub fn is_empty_turn_notice(text: &str) -> bool {
    text.split(':').next() == EMPTY_TURN.split(':').next()
}
pub(crate) fn empty_turn_notice(tokens: Option<u64>) -> String {
    match tokens {
        Some(n) => EMPTY_TURN.replace("{n}", &n.to_string()),
        None => EMPTY_TURN.replace(" (after {n} output tokens)", ""),
    }
}
pub(super) fn trunc_window(s: &str, head: usize, tail: usize) -> String {
    let (max, n) = (head + tail, s.chars().count());
    if n <= max {
        return s.to_owned();
    }
    format!(
        "{}\n… [{} chars omitted] …\n{}",
        s.chars().take(head).collect::<String>(),
        n - max,
        s.chars().skip(n - tail).collect::<String>()
    )
}
pub(crate) fn format_reasoning_excerpt(s: &str) -> String {
    trunc_window(s, 2_400, 4_000)
}
pub fn empty_turn_events(
    session: SessionId,
    parts: &[PartProjection],
    tokens: Option<u64>,
) -> Vec<E> {
    let thoughts: Vec<_> = parts
        .iter()
        .filter_map(|p| match p {
            PartProjection::Reasoning { text, .. } if !text.trim().is_empty() => Some(text.trim()),
            _ => None,
        })
        .collect();
    let mut notice = empty_turn_notice(tokens);
    if !thoughts.is_empty() {
        notice.push_str("\n\nWhere your previous thinking left off:\n");
        notice.push_str(&format_reasoning_excerpt(&thoughts.join("\n\n")));
    }
    round::system_message_events(session, MessageId::new(), notice)
}
fn deadline_cut_notice(cut: &DeadlineCut, stage: Option<String>) -> String {
    let mut n = format!(
        "{REASONING_DEADLINE_NOTICE_PREFIX} the run reached a deadline stage while your last step was still thinking, before any answer or tool call, so that step was stopped. Continue from the available evidence within the remaining time, with the next tool call or your final answer."
    );
    if let Some(s) = stage {
        n.push_str("\n\n");
        n.push_str(&s);
    }
    if !cut.reasoning.trim().is_empty() {
        n.push_str("\n\nWhere your thinking stopped:\n");
        n.push_str(&format_reasoning_excerpt(cut.reasoning.trim()));
    }
    n
}
struct PrevRound {
    model: ModelRef,
    marker: Option<MessageId>,
    evicted: usize,
    img: bool,
    transient: bool,
    usage: Option<TokenUsage>,
}
impl PrevRound {
    fn dropped(&self, next: &Self, replayed: bool) -> Option<(TokenUsage, TokenUsage)> {
        let (p, c) = (self.usage?, next.usage?);
        (replayed
            && self.model == next.model
            && self.marker == next.marker
            && self.evicted == next.evicted
            && !(self.img || next.img || self.transient || next.transient)
            && !p.reasoning_unknown
            && p.prompt() > 0
            && p.reasoning >= 1_000
            && c.prompt() > 0
            && c.prompt() < p.prompt().saturating_add(p.reasoning / 2))
        .then_some((p, c))
    }
}
pub trait Emit: Send + Sync {
    fn emit<'a>(&'a self, session: SessionId, events: Vec<E>) -> Res<'a>;
    /// Durably commit `events` before the round's tool calls run. `cancel` is
    /// the turn's token; a commit waiting out a transient storage stall stops
    /// when it fires.
    fn emit_before_tools<'a>(
        &'a self,
        session: SessionId,
        events: Vec<E>,
        cancel: &'a CancellationToken,
    ) -> Res<'a>;
    fn live(&self, event: E);
}
pub trait ToolGate: Send {
    fn begin_step(&mut self, _step: u32, _mixed_order: Option<Vec<ToolCallId>>) {}
    fn halt_step(&self) -> bool {
        false
    }
    fn end_step<'a>(&'a mut self) -> Res<'a> {
        Box::pin(async { Ok(()) })
    }
    fn execute_step<'a>(
        &'a mut self,
        calls: Vec<ToolCall>,
        before: Vec<E>,
        last_batch: bool,
    ) -> Res<'a>;
}
pub trait Harness: ToolGate {
    fn before_round<'a>(&'a mut self, projection: &'a Projection) -> Res<'a, bool>;
    fn request<'a, 'b>(&'a mut self, view: &'a View<'b>) -> Res<'a, CompletionRequest>;
    fn open<'a>(
        &'a mut self,
        request: &'a mut CompletionRequest,
    ) -> Res<'a, Option<(BatchEventStream, ModelRef)>>;
    fn request_sha256(&mut self, request: &CompletionRequest) -> Result<String, CoreError>;
    fn reclaim_request(&mut self, request: CompletionRequest);
    fn failed<'a>(&'a mut self, failure: &'a Failure) -> Res<'a, bool>;
    fn collected<'a>(&'a mut self, round: &'a Round) -> Res<'a>;
    fn before_end<'a>(&'a mut self) -> Res<'a, bool>;
    fn done(&self) -> bool;
    fn served_price(&mut self, _model: &ModelRef) -> Option<crate::provider::ModelCost> {
        None
    }
    fn served_route(&self, model: &ModelRef) -> Option<(ReasoningReplayPolicy, bool)>;
    fn deadline_delivery_tool(&self) -> Result<Option<&str>, CoreError>;
    fn compact_max_context(&self) -> u32;
}
pub struct Scope<'a> {
    pub watches: &'a WorkspaceWatches,
    pub store: &'a SessionStore,
    pub emit: &'a dyn Emit,
    pub complete: Option<&'a dyn CompleteText>,
    pub provider: &'a ProviderRouter,
    pub session: SessionId,
    pub message: MessageId,
}
fn tool_err(e: impl std::fmt::Display) -> ToolError {
    ToolError::Other(e.to_string())
}
impl SessionLog for Scope<'_> {
    fn projection<'a>(
        &'a self,
        session: SessionId,
    ) -> BoxFuture<'a, Result<Arc<Projection>, ToolError>> {
        Box::pin(async move {
            self.store
                .read_projection_shared(session)
                .await
                .map_err(tool_err)
        })
    }
    fn append<'a>(
        &'a self,
        session: SessionId,
        events: Vec<E>,
    ) -> BoxFuture<'a, Result<(), ToolError>> {
        Box::pin(async move { self.emit.emit(session, events).await.map_err(tool_err) })
    }
}
fn step_finished(s: SessionId, m: MessageId, step: u32, finish: FR, err: Option<String>) -> E {
    E::StepFinished {
        session: s,
        message: m,
        step,
        finish,
        error: err,
    }
}
async fn execute_calls(
    scope: &Scope<'_>,
    model: &ModelRef,
    gate: &mut dyn Harness,
    calls: Vec<ToolCall>,
    cancel: &CancellationToken,
    finish: E,
) -> Result<(), CoreError> {
    let (emit, session, compact_max) = (scope.emit, scope.session, gate.compact_max_context());
    let mut before = vec![finish];
    let del = |c: &ToolCall| {
        !matches!(c.name.as_str(), tools::REWRITE | tools::TODO)
            && invalid_tool_arguments(&c.input).is_none()
    };
    let mut rem = calls.iter().filter(|c| del(c)).count();
    let mixed = (rem != 0 && rem < calls.len()).then(|| calls.iter().map(|c| c.call).collect());
    if let Some(E::StepFinished { step, .. }) = before.first() {
        gate.begin_step(*step, mixed);
    }
    let mut it = calls.into_iter();
    while !cancel.is_cancelled() {
        let Some(mut call) = it.next() else { break };
        if del(&call) {
            let extra = it.as_slice().iter().take_while(|c| del(c)).count();
            rem -= extra + 1;
            let chunk = std::iter::once(call)
                .chain(it.by_ref().take(extra))
                .collect();
            gate.execute_step(chunk, std::mem::take(&mut before), rem == 0)
                .await?;
            if gate.halt_step() {
                break;
            }
            continue;
        }
        if !before.is_empty() {
            emit.emit(session, std::mem::take(&mut before)).await?;
        }
        let (started, mut events) = (Instant::now(), Vec::with_capacity(2));
        let outcome = if let Some(err) = invalid_tool_arguments(&call.input) {
            Err(format!(
                "arguments are not valid JSON: {err}. Nothing was run; call the tool again with its arguments as one valid JSON object."
            ))
        } else if call.name == tools::REWRITE {
            model_rewrite(scope, model, compact_max, &call).await?
        } else {
            let proj = scope.store.read_projection_shared(session).await?;
            let cur = proj.session.todos.as_deref().unwrap_or_default();
            let input = std::mem::take(&mut call.input);
            match tools::apply_todo(input, cur, proj.session.todo_last_id) {
                Ok(todos) => {
                    let out = Value::String(render_todos(&todos));
                    if todos != cur {
                        events.push(E::TodosUpdated { session, todos });
                    }
                    Ok(out)
                }
                Err(e) => Err(e.to_string()),
            }
        };
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let ev = match outcome {
            Ok(v) => call.result_event(session, scope.message, v, ms),
            Err(e) => call.error_event(session, scope.message, e, None),
        };
        events.insert(0, ev);
        emit.emit(session, events).await?;
    }
    if !before.is_empty() {
        emit.emit(session, before).await?;
    }
    Ok(())
}
async fn emit_sys(
    emit: &dyn Emit,
    session: SessionId,
    text: String,
) -> Result<MessageId, CoreError> {
    let id = MessageId::new();
    emit.emit(session, round::system_message_events(session, id, text))
        .await?;
    Ok(id)
}
pub async fn drive(
    scope: &Scope<'_>,
    harness: &mut dyn Harness,
    cancel: &CancellationToken,
) -> Result<FR, CoreError> {
    let &Scope {
        store,
        emit,
        complete,
        session,
        message,
        ..
    } = scope;
    let (mut step, mut prev, mut notice_sent) = (0u32, None::<PrevRound>, false);
    let (mut pending_notice, mut pending_cut) = (None::<MessageId>, None::<DeadlineCut>);
    loop {
        if cancel.is_cancelled() {
            return Ok(FR::Cancelled);
        }
        let mut proj = store.read_projection_shared(session).await?;
        if harness.before_round(&proj).await? {
            if cancel.is_cancelled() {
                return Ok(FR::Cancelled);
            }
            proj = store.read_projection_shared(session).await?;
        }
        if let Some(cut) = pending_cut.take() {
            let tool = harness.deadline_delivery_tool()?;
            let stage = crate::tool::deadline::current().map(|d| d.notice(cut.stage, tool));
            emit_sys(emit, session, deadline_cut_notice(&cut, stage)).await?;
            proj = store.read_projection_shared(session).await?;
        }
        let mut batch = scope
            .watches
            .changes(store, session, proj.clone(), Default::default(), true)
            .await;
        let files = std::mem::take(&mut batch.files);
        if let Some(ev) = file_snapshot::observation(session, true, files) {
            emit.emit(session, vec![ev]).await?;
            proj = store.read_projection_shared(session).await?;
        }
        batch.committed();
        let view = View { projection: &proj };
        let mut req = harness.request(&view).await?;
        let view_ref = ViewRef {
            cut: view.cut(),
            request_sha256: harness.request_sha256(&req)?,
        };
        let vis = request::compacted_messages(&proj);
        let marker = request::head_marker(vis).map(|r| r.id);
        let evicted = vis
            .iter()
            .flat_map(request::sent_parts)
            .filter(|p| {
                matches!(
                    p,
                    PartProjection::Tool {
                        eviction_notice: Some(_),
                        ..
                    }
                )
            })
            .count();
        let transient = request::ends_with_transient_notice(&req.messages);
        let carries_notice =
            pending_notice.is_some_and(|id| req.messages.iter().any(|m| m.id() == id));
        let previous_output = proj
            .session
            .messages
            .iter()
            .rev()
            .find(|m| m.id == message)
            .and_then(|m| m.usage.as_ref())
            .map_or(0, |u| u.tokens.output);
        drop(proj);
        let (round, served) = loop {
            let f = match harness.open(&mut req).await {
                Ok(None) => return Ok(FR::Cancelled),
                Err(error) => Failure {
                    error,
                    step_started: false,
                    saw_tool_call: false,
                    saw_text: false,
                },
                Ok(Some((stream, served))) => {
                    let ev = E::StepStarted {
                        session,
                        message,
                        step,
                        view: Some(view_ref.clone()),
                    };
                    emit.emit(session, vec![ev]).await?;
                    let price = harness.served_price(&served);
                    match round::collect_priced_batches(
                        emit, complete, session, message, step, &served, stream, cancel, price,
                    )
                    .await
                    {
                        Ok(r) => break (r, served),
                        Err(f) => f,
                    }
                }
            };
            if f.step_started {
                let err = Some(step_error_summary(&f.error));
                let ev = step_finished(session, message, step, FR::Error, err);
                emit.emit(session, vec![ev]).await?;
            }
            if !harness.failed(&f).await? {
                return Err(f.error);
            }
            if f.step_started {
                step += 1;
            }
        };
        harness.collected(&round).await?;
        notice_sent |= carries_notice;
        pending_notice = None;
        let (policy, sends_img) = harness.served_route(&served).unwrap_or_else(|| {
            (
                scope.provider.reasoning_replay_policy(&served),
                scope.provider.sends_tool_images(&served),
            )
        });
        let ts = current_turn_start(&req.messages);
        let replayed = policy.expands_next_prompt()
            && req.messages.iter().enumerate().any(|(i, row)| match row {
                Message::Assistant {
                    id,
                    parts,
                    last_step_start: Some(st),
                    ..
                } if *id == message => parts
                    .get(*st..)
                    .unwrap_or_default()
                    .iter()
                    .any(|p| policy.replays(ts, i, p)),
                _ => false,
            });
        let img = ToolImageReplay::new(&req.messages, sends_img).has_attached();
        let (model, usage) = (req.model.clone(), round.tokens);
        let this = PrevRound {
            img,
            model: served,
            marker,
            evicted,
            transient,
            usage,
        };
        harness.reclaim_request(req);
        let dropped = prev.as_ref().and_then(|p| p.dropped(&this, replayed));
        if let Some((pu, cu)) = dropped {
            tracing::warn!(name: "reasoning_replay_dropped", %session, step, prev_prompt = pu.prompt(), curr_prompt = cu.prompt(), prev_reasoning = pu.reasoning, "endpoint did not carry prior step's reasoning");
        }
        let had_calls = !round.tool_calls.is_empty();
        let finish_step = step_finished(session, message, step, round.finish, None);
        let notify = dropped.is_some() && !notice_sent && had_calls;
        let terminal = matches!(round.finish, FR::Cancelled | FR::Refusal);
        if !had_calls || terminal || round.deadline_cut.is_some() {
            emit.emit(session, vec![finish_step.clone()]).await?;
        }
        if terminal {
            return Ok(round.finish);
        }
        if let Some(cut) = round.deadline_cut {
            if let Some(dl) = crate::tool::deadline::current() {
                dl.mark_notified(session, cut.stage);
            }
            (pending_cut, prev) = (Some(cut), None);
            step += 1;
            continue;
        }
        if !had_calls
            && !(matches!(round.finish, FR::Stop | FR::Length)
                && !cancel.is_cancelled()
                && harness.before_end().await?)
        {
            return Ok(round.finish);
        }
        if had_calls {
            let fut = execute_calls(
                scope,
                &model,
                harness,
                round.tool_calls,
                cancel,
                finish_step,
            );
            let exec = fut.await;
            let cp = harness.end_step().await;
            exec?;
            cp?;
        }
        if cancel.is_cancelled() {
            return Ok(FR::Cancelled);
        }
        if harness.done() {
            return Ok(FR::Stop);
        }
        if notify {
            pending_notice = Some(emit_sys(emit, session, REASONING_DROPPED_NOTICE.into()).await?);
        } else if had_calls
            && previous_output < PROGRESS_CHECK_OUTPUT
            && usage.is_some_and(|u| u.output >= PROGRESS_CHECK_OUTPUT - previous_output)
            && crate::tool::deadline::current()
                .is_none_or(|d| d.stage() == crate::tool::deadline::Stage::Normal)
        {
            emit_sys(emit, session, PROGRESS_CHECK.into()).await?;
        }
        prev = had_calls.then_some(this);
        step += 1;
    }
}
async fn model_rewrite(
    scope: &Scope<'_>,
    model: &ModelRef,
    compact_max: u32,
    call: &ToolCall,
) -> Result<Result<Value, String>, CoreError> {
    if let Err(e) = tools::check_rewrite_input(&call.input) {
        return Ok(Err(e.to_string()));
    }
    let proj = scope.store.read_projection_shared(scope.session).await?;
    let cap = scope
        .provider
        .capabilities(model)
        .map(|c| crate::tool::rewrite::effective_compact_window(c.max_context, compact_max));
    let (pressure, s) = (rewrite::recorded_pressure(&proj, cap), scope.session);
    let evs = rewrite::rewrite_events(&proj, s, scope.message, Initiator::Model, pressure)?;
    let Some((events, removed)) = evs else {
        return Ok(Err("nothing to remove".into()));
    };
    scope.emit.emit(s, events).await?;
    let note = "The summary in this call is your own text, not an observation.";
    Ok(Ok(json!({ "removed_messages": removed, "note": note })))
}
fn step_error_summary(error: &CoreError) -> String {
    let s = error
        .to_string()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if s.chars().count() <= 512 {
        s
    } else {
        format!("{}…", s.chars().take(511).collect::<String>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::ProviderError;

    #[test]
    fn notices_and_step_error_summary_preserve_contracts() {
        let short = CoreError::Provider(Arc::new(ProviderError::StreamInterrupted(
            "a\n  b\tc".into(),
        )));
        assert_eq!(step_error_summary(&short), "http: a b c");
        let mb = CoreError::Provider(Arc::new(ProviderError::StreamInterrupted("中".repeat(600))));
        let s = step_error_summary(&mb);
        assert!(s.ends_with('…') && s.chars().count() == 512);
        assert!(is_completion_check(COMPLETION_CHECK));
        assert!(is_empty_turn_notice(&empty_turn_notice(Some(42))));
        assert!(!empty_turn_notice(None).contains("output tokens"));
        let cut = DeadlineCut {
            stage: crate::tool::deadline::Stage::WrapUp,
            reasoning: "thought".into(),
        };
        assert!(
            deadline_cut_notice(&cut, None)
                .starts_with(hya_native_v3_wire::domain::context::REASONING_DEADLINE_NOTICE_PREFIX)
        );
    }
}
