//! Conversions between `hya_domain` and `hya.v2` wire types, plus event replay and SSE/gRPC streaming.

use std::cell::Cell;
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io::Write as _;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::response::Response;
use futures::Stream;
use hya_api::protobuf::{
    ListValue, Struct as PbStruct, Timestamp, Value as PbValue, value::Kind as PbKind,
};
use hya_api::v2::{self as pb, stream_event::Payload as P, stream_frame::Frame as SF};
use hya_native_v3_wire::domain::projection::{MessageProjection, PartProjection, Projection};
use hya_native_v3_wire::domain::{
    CostTotal, Envelope, Event, FileRestore, FileState, FinishCause, FinishReason, MessageId,
    PartId, Role, SessionId, SessionKind, TokenUsage, ToolPartState,
};
use serde_json::Value as J;
use tokio::sync::broadcast::{
    Receiver,
    error::{RecvError, TryRecvError},
};

use super::{QMap, V2Error, enum_i32, ep, parse_session, query_request};
use crate::engine::bus::{BusEvent, BusFrame};
use crate::engine::{SessionGrantChange, SessionGrantChangeKind as GK, attachments};
use crate::server::pending::PendingEvent;
use crate::server::runtime::{SessionListNotice, WatchGuard, is_temp_chat};
use crate::server::{ServerState, rlock, wlock};

pub(crate) fn finish_reason(f: FinishReason) -> i32 {
    use pb::FinishReason as R;
    enum_i32!(f; FinishReason::Stop => R::Stop, FinishReason::ToolCalls => R::ToolCalls, FinishReason::Length => R::Length, FinishReason::Cancelled => R::Cancelled, FinishReason::Error => R::Error, FinishReason::Refusal => R::Refusal)
}
pub(crate) fn finish_cause(c: Option<FinishCause>) -> i32 {
    use {FinishCause as F, pb::FinishCause as C};
    enum_i32!(c; None => C::Unspecified, Some(F::UserCancel) => C::UserCancel, Some(F::Shutdown) => C::Shutdown, Some(F::LeaderFailed) => C::LeaderFailed, Some(F::Interrupted) => C::Interrupted, Some(F::ProviderError) => C::ProviderError, Some(F::Archived) => C::Archived, Some(F::Other) => C::Other)
}
pub(crate) fn wire_role(r: Role) -> i32 {
    use pb::Role as R;
    enum_i32!(r; Role::User => R::User, Role::Assistant => R::Assistant, Role::System => R::System)
}

fn opt_str<T: ToString>(v: Option<&T>) -> String {
    v.map(ToString::to_string).unwrap_or_default()
}
fn json_text(v: &J) -> String {
    if v.is_null() {
        String::new()
    } else {
        v.to_string()
    }
}
fn tool_err_code(v: Option<&J>) -> String {
    v.and_then(|v| v.pointer("/error/type"))
        .and_then(J::as_str)
        .unwrap_or("unknown")
        .to_owned()
}

fn tool_call_part(st: &ToolPartState) -> pb::ToolCallPart {
    use {ToolPartState as S, pb::ToolExecutionState as E};
    let state = enum_i32!(st; S::Pending {..} => E::Pending, S::Running {..} => E::Running, S::Completed {..} => E::Ok, S::Error {..} => E::Error);
    let mut p = pb::ToolCallPart {
        state,
        ..Default::default()
    };
    match st {
        S::Pending { input } | S::Running { input } => p.input_json = json_text(input),
        S::Completed {
            input,
            output,
            time_ms,
        } => {
            (p.input_json, p.output_json, p.duration_ms) =
                (json_text(input), output.to_string(), *time_ms);
        }
        S::Error {
            input,
            message,
            value,
        } => {
            (p.input_json, p.error_code, p.error_message) = (
                json_text(input),
                tool_err_code(value.as_ref()),
                message.clone(),
            );
        }
    }
    p
}

pub(crate) fn session_cost(cost: CostTotal) -> Option<pb::SessionCost> {
    cost.amount.map(|amount| pb::SessionCost {
        amount,
        partial: cost.partial,
    })
}

pub(crate) fn session_info(proj: &Projection, started_ms: i64, updated_ms: i64) -> pb::SessionInfo {
    let s = &proj.session;
    let exts = (!proj.extensions.is_empty()).then(|| {
        to_struct(J::Object(
            proj.extensions
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ))
    });
    let usage = (!s.usage.is_empty()).then(|| {
        let t = s.usage.total();
        pb::TokenUsage {
            input: t.input,
            output: t.output,
            reasoning: t.reasoning,
            cache_read: t.cache_read,
            cache_write: t.cache_write,
            reasoning_unknown: t.reasoning_unknown_output > 0,
        }
    });
    let forked_from = s.forked_from.map(|src| pb::ForkSource {
        session: src.to_string(),
        message_id: opt_str(s.forked_before.as_ref()),
    });
    let revert = s.revert.as_ref().map(|r| pb::SessionRevert {
        message_id: r.message.to_string(),
        text: r
            .hidden
            .first()
            .map(|m| message_text(&m.parts))
            .unwrap_or_default(),
        hidden_messages: u32::try_from(r.hidden.len()).unwrap_or(u32::MAX),
        files: r.files.iter().map(|f| reverted_file(f, false)).collect(),
    });
    pb::SessionInfo {
        id: opt_str(s.id.as_ref()),
        parent: opt_str(s.parent.as_ref()),
        title: s.title.clone().unwrap_or_default(),
        agent: opt_str(s.agent.as_ref()),
        model: s
            .model
            .as_ref()
            .and_then(|m| super::catalog::model_ref(&m.to_string())),
        workdir: s.workdir.clone().unwrap_or_default(),
        time_created: timestamp(started_ms),
        time_updated: timestamp(updated_ms),
        last_seq: proj.last_seq,
        extensions: exts,
        usage,
        own_cost: session_cost(s.cost),
        forked_from,
        revert,
        archived: s.is_archived(),
        archived_at: s.archived_at_millis().and_then(timestamp),
        ephemeral: s.ephemeral,
        temp_chat: is_temp_chat(s.metadata.as_ref()),
        project_id: opt_str(s.project.as_ref()),
        kind: enum_i32!(s.kind; SessionKind::Project => pb::SessionKind::Project, SessionKind::Temporary => pb::SessionKind::Temporary),
        effort_source: pb::EffortSource::None as i32,
        jobs: background_jobs(s),
        additional_roots: s.additional_roots.clone(),
        instructions: s.instructions.clone(),
        ..Default::default()
    }
}

pub(crate) fn background_jobs(
    s: &hya_native_v3_wire::domain::SessionProjection,
) -> Vec<pb::BackgroundJob> {
    let mut jobs: Vec<pb::BackgroundJob> = s
        .jobs
        .values()
        .map(|j| pb::BackgroundJob {
            id: j.id.clone(),
            command: j.command.clone(),
            cwd: j.cwd.clone(),
            pgid: j.pgid,
            output_path: j.output_path.clone(),
            status: j.reason.map_or("running", |r| r.as_str()).into(),
            exit_code: j.exit_code,
            started_at: timestamp(j.started_ms),
            finished_at: j.finished_ms.and_then(timestamp),
            notified: j.notified,
            tty: j.tty,
            service: j.service,
            notify: j.notify.clone(),
        })
        .collect();
    jobs.sort_by_key(|j| j.started_at.map(|t| (t.seconds, t.nanos)));
    jobs
}

pub(crate) fn message_text(parts: &[PartProjection]) -> String {
    parts
        .iter()
        .filter_map(|p| match p {
            PartProjection::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}
pub(crate) fn reverted_file(f: &FileRestore, redo: bool) -> pb::RevertedFile {
    let (action, reason) = match (&f.error, &f.restored) {
        (Some(e), _) => ("failed", e.clone()),
        // A successful redo with no local blob was completed by the workspace driver.
        (None, FileState::Omitted { .. }) if redo && f.saved.restorable() => {
            ("restored", String::new())
        }
        (None, FileState::Omitted { reason, .. }) => ("skipped", reason.clone()),
        (None, r) if *r == f.saved => ("unchanged", String::new()),
        (None, FileState::Absent) => ("deleted", String::new()),
        (None, FileState::Stored { .. }) => ("restored", String::new()),
    };
    pb::RevertedFile {
        path: f.path.clone(),
        action: action.into(),
        reason,
    }
}
pub(crate) fn timestamp(ms: i64) -> Option<Timestamp> {
    Some(Timestamp {
        seconds: ms.div_euclid(1000),
        nanos: (ms.rem_euclid(1000) * 1_000_000) as i32,
    })
}
pub(crate) fn to_struct(v: J) -> PbStruct {
    let map = match v {
        J::Object(m) => m,
        _ => Default::default(),
    };
    PbStruct {
        fields: map.into_iter().map(|(k, v)| (k, to_pb_value(v))).collect(),
    }
}
pub(crate) fn to_pb_value(v: J) -> PbValue {
    let kind = match v {
        J::Null => PbKind::NullValue(0),
        J::Bool(b) => PbKind::BoolValue(b),
        J::Number(n) => PbKind::NumberValue(n.as_f64().unwrap_or(0.0)),
        J::String(s) => PbKind::StringValue(s),
        J::Array(a) => PbKind::ListValue(ListValue {
            values: a.into_iter().map(to_pb_value).collect(),
        }),
        J::Object(m) => PbKind::StructValue(to_struct(J::Object(m))),
    };
    PbValue { kind: Some(kind) }
}
pub(crate) fn from_struct(v: &PbStruct) -> J {
    serde_json::to_value(v).unwrap_or_else(|_| J::Object(Default::default()))
}
pub(crate) fn token_usage(t: &TokenUsage) -> pb::TokenUsage {
    pb::TokenUsage {
        input: t.input,
        output: t.output,
        reasoning: t.reasoning,
        cache_read: t.cache_read,
        cache_write: t.cache_write,
        reasoning_unknown: t.reasoning_unknown,
    }
}
fn attachment_parts(files: &[J]) -> Vec<pb::PartInfo> {
    attachments::recorded_attachments(files)
        .into_iter()
        .map(|a| {
            let att = pb::AttachmentPart {
                name: a.name,
                mime: a.mime,
                data: Vec::new(),
                path: a.path.unwrap_or_default(),
                size: a.size,
            };
            pb::PartInfo {
                id: a.part,
                kind: Some(pb::part_info::Kind::Attachment(att)),
            }
        })
        .collect()
}
pub(crate) fn message(m: &MessageProjection) -> pb::MessageInfo {
    use pb::part_info::Kind as K;
    let map_part = |p: &PartProjection| {
        let (id, kind) = match p {
            PartProjection::Text { id, text } => {
                (id.to_string(), K::Text(pb::TextPart { text: text.clone() }))
            }
            PartProjection::Reasoning {
                id, text, reason, ..
            } => (
                id.to_string(),
                K::Reasoning(pb::ReasoningPart {
                    text: text.clone(),
                    variant: reason.clone().unwrap_or_default(),
                }),
            ),
            PartProjection::Tool {
                id,
                call,
                name,
                state,
                ..
            } => {
                let mut t = tool_call_part(state);
                (t.call_id, t.tool) = (call.to_string(), name.to_string());
                (id.to_string(), K::ToolCall(t))
            }
        };
        pb::PartInfo {
            id,
            kind: Some(kind),
        }
    };
    let parts = m
        .parts
        .iter()
        .map(map_part)
        .chain(attachment_parts(&m.files))
        .collect();
    let error = m.error.as_ref().map(|e| pb::MessageError {
        code: e.code.clone(),
        message: e.message.clone(),
    });
    pb::MessageInfo {
        id: m.id.to_string(),
        session: String::new(),
        role: wire_role(m.role),
        agent: opt_str(m.agent.as_ref()),
        model: opt_str(m.served_model()),
        finish: m.finish.map(finish_reason).unwrap_or(0),
        parts,
        time_created: m.time_created.and_then(timestamp),
        time_updated: m.time_updated.and_then(timestamp),
        finish_cause: finish_cause(m.cause),
        error,
        usage: m
            .usage
            .as_ref()
            .map(|u| u.tokens)
            .or(m.tokens)
            .as_ref()
            .map(token_usage),
        round_usage: m.usage.as_ref().map(|u| token_usage(&u.last_round)),
    }
}

fn tool_state_ev(
    m: &MessageId,
    p: &PartId,
    call: String,
    state: pb::ToolExecutionState,
) -> pb::ToolStateChanged {
    pb::ToolStateChanged {
        message: m.to_string(),
        part: p.to_string(),
        call_id: call,
        state: state as i32,
        ..Default::default()
    }
}

pub(crate) fn stream_event(env: &Envelope) -> Option<pb::StreamEvent> {
    use pb::ToolExecutionState as E;
    macro_rules! supd {
        ($f:ident: $v:expr) => {
            P::SessionUpdated(pb::SessionUpdated {
                $f: Some($v),
                ..Default::default()
            })
        };
    }
    let ps = |m: &MessageId, p: &PartId, k: &str| pb::PartStarted {
        message: m.to_string(),
        part: p.to_string(),
        kind: k.into(),
        ..Default::default()
    };
    let payload = match &env.event {
        Event::SessionCreated {
            agent,
            model,
            workdir,
            parent,
            ..
        } => P::SessionStarted(pb::SessionStarted {
            agent: agent.to_string(),
            model: model.to_string(),
            workdir: workdir.clone(),
            parent: opt_str(parent.as_ref()),
        }),
        Event::SessionTitled { title, .. } => supd!(title: title.clone()),
        Event::AgentSwitched { agent, .. } => supd!(agent: agent.to_string()),
        Event::ModelSwitched { model, .. } => supd!(model: model.to_string()),
        Event::SessionPermissionModeSet { mode, .. } => supd!(permission_mode: mode.clone()),
        Event::SessionArchived { .. } | Event::SessionUnarchived { .. } => {
            supd!(archived: matches!(env.event, Event::SessionArchived { .. }))
        }
        Event::MessageStarted {
            message,
            role,
            agent,
            model,
            ..
        } => P::MessageStarted(pb::MessageStarted {
            message: message.to_string(),
            role: wire_role(*role),
            agent: opt_str(agent.as_ref()),
            model: opt_str(model.as_ref()),
        }),
        Event::MessageFinished {
            message,
            finish,
            cause,
            ..
        } => P::MessageFinished(pb::MessageFinished {
            message: message.to_string(),
            finish: finish_reason(*finish),
            usage: None,
            cause: finish_cause(*cause),
        }),
        Event::TextStart { message, part, .. } => P::PartStarted(ps(message, part, "text")),
        Event::ReasoningStart { message, part, .. } => {
            P::PartStarted(ps(message, part, "reasoning"))
        }
        Event::ToolInputStart {
            message,
            part,
            call,
            name,
            ..
        } => P::PartStarted(pb::PartStarted {
            tool: name.to_string(),
            call_id: call.to_string(),
            ..ps(message, part, "tool_call")
        }),
        Event::TextDelta {
            message,
            part,
            delta,
            ..
        }
        | Event::ReasoningDelta {
            message,
            part,
            delta,
            ..
        }
        | Event::ToolInputDelta {
            message,
            part,
            delta,
            ..
        } => P::PartAppended(pb::PartAppended {
            message: message.to_string(),
            part: part.to_string(),
            text_delta: delta.clone(),
        }),
        Event::TextReplace {
            message,
            part,
            text,
            ..
        }
        | Event::ReasoningReplace {
            message,
            part,
            text,
            ..
        } => P::PartReplaced(pb::PartReplaced {
            message: message.to_string(),
            part: part.to_string(),
            text: text.clone(),
        }),
        Event::TextEnd { message, part, .. } | Event::ReasoningEnd { message, part, .. } => {
            P::PartCompleted(pb::PartCompleted {
                message: message.to_string(),
                part: part.to_string(),
            })
        }
        Event::ToolCallRequested {
            message,
            part,
            call,
            name,
            input,
            ..
        } => {
            let mut t = tool_state_ev(message, part, call.to_string(), E::Running);
            (t.input_json, t.tool) = (input.to_string(), name.to_string());
            P::ToolStateChanged(t)
        }
        Event::ToolPartUpdated {
            message,
            part,
            state,
            ..
        } => {
            let f = tool_call_part(state);
            P::ToolStateChanged(pb::ToolStateChanged {
                message: message.to_string(),
                part: part.to_string(),
                state: f.state,
                error_code: f.error_code,
                error_message: f.error_message,
                input_json: f.input_json,
                output_json: f.output_json,
                duration_ms: f.duration_ms,
                ..Default::default()
            })
        }
        Event::ToolResult {
            message,
            part,
            call,
            output,
            time_ms,
            ..
        } => {
            let mut t = tool_state_ev(message, part, call.to_string(), E::Ok);
            (t.output_json, t.duration_ms) = (output.to_string(), *time_ms);
            P::ToolStateChanged(t)
        }
        Event::ToolError {
            message,
            part,
            call,
            message_text,
            value,
            ..
        } => {
            let mut t = tool_state_ev(message, part, call.to_string(), E::Error);
            (t.error_code, t.error_message) = (tool_err_code(value.as_ref()), message_text.clone());
            P::ToolStateChanged(t)
        }
        Event::Error {
            code,
            message: text,
            failed_message,
            ..
        } => P::ErrorReported(pb::ErrorReported {
            message: opt_str(failed_message.as_ref()),
            code: code.clone(),
            error_message: text.clone(),
        }),
        Event::ContextCompacted {
            strategy,
            message,
            folded_count,
            threshold,
            ..
        } => P::CompactionApplied(pb::CompactionApplied {
            until_seq: env.seq.0,
            strategy: strategy.as_str().into(),
            message: message.to_string(),
            folded_count: *folded_count,
            manual: *threshold == 0,
        }),
        Event::UsageRecorded {
            message,
            model,
            tokens,
            cost,
            ..
        } => P::TokensRecorded(pb::TokensRecorded {
            message: opt_str(message.as_ref()),
            usage: Some(token_usage(tokens)),
            model: model.to_string(),
            cost: *cost,
        }),
        Event::TodosUpdated { todos, .. } => P::TodoUpdated(pb::TodoUpdated {
            items: super::extra::todo_list(todos).items,
        }),
        Event::SessionReverted { message, files, .. } => P::SessionReverted(pb::SessionReverted {
            message_id: message.to_string(),
            undone: false,
            files: files.iter().map(|f| reverted_file(f, false)).collect(),
        }),
        Event::SessionUnreverted { files, .. } => P::SessionReverted(pb::SessionReverted {
            message_id: String::new(),
            undone: true,
            files: files.iter().map(|f| reverted_file(f, true)).collect(),
        }),
        Event::PartDeleted { message, part, .. } => P::PartDeleted(pb::PartDeleted {
            message: message.to_string(),
            part: part.to_string(),
        }),
        Event::UserPromptContextRecorded { message, files, .. } => {
            let parts = attachment_parts(files);
            if parts.is_empty() {
                return None;
            }
            P::PartsAdded(pb::PartsAdded {
                message: message.to_string(),
                parts,
            })
        }
        Event::Extension {
            session,
            bundle,
            kind,
            payload,
        } => P::ExtensionEvent(pb::ExtensionEvent {
            session_id: session.to_string(),
            bundle: bundle.clone(),
            kind: kind.clone(),
            payload: Some(to_pb_value(payload.clone())),
        }),
        Event::JobStarted {
            id,
            command,
            cwd,
            pgid,
            output_path,
            tty,
            service,
            notify,
            ..
        } => P::JobUpdated(pb::JobUpdated {
            job: Some(pb::BackgroundJob {
                id: id.clone(),
                command: command.clone(),
                cwd: cwd.clone(),
                pgid: *pgid,
                output_path: output_path.clone(),
                tty: *tty,
                service: *service,
                notify: notify.clone(),
                status: "running".into(),
                started_at: timestamp(env.ts_millis),
                ..Default::default()
            }),
        }),
        Event::JobFinished {
            id,
            exit_code,
            reason,
            ..
        } => P::JobUpdated(pb::JobUpdated {
            job: Some(pb::BackgroundJob {
                id: id.clone(),
                status: reason.as_str().into(),
                exit_code: *exit_code,
                finished_at: timestamp(env.ts_millis),
                ..Default::default()
            }),
        }),
        Event::JobNotified { id, .. } => P::JobUpdated(pb::JobUpdated {
            job: Some(pb::BackgroundJob {
                id: id.clone(),
                notified: true,
                ..Default::default()
            }),
        }),
        _ => return None,
    };
    Some(pb::StreamEvent {
        seq: env.seq.0,
        session: opt_str(env.event.session().as_ref()),
        time_recorded: timestamp(env.ts_millis),
        payload: Some(payload),
    })
}

// --- Event Hub, Replay, SSE & gRPC Stream ---

#[derive(Clone, Default)]
pub(crate) struct FrameHub {
    parents: Arc<RwLock<HashMap<SessionId, Option<SessionId>>>>,
}
impl FrameHub {
    pub(crate) fn record_parent(&self, s: SessionId, p: Option<SessionId>) {
        if rlock(&self.parents).contains_key(&s) {
            return;
        }
        wlock(&self.parents).entry(s).or_insert(p);
    }
    pub(crate) fn forget_session(&self, s: SessionId) {
        wlock(&self.parents).remove(&s);
    }
    pub(crate) fn forget_sessions(&self, sessions: &[SessionId]) {
        let mut p = wlock(&self.parents);
        for s in sessions {
            p.remove(s);
        }
    }
    pub(crate) fn fast_parent(
        &self,
        st: &ServerState,
        session: SessionId,
    ) -> Option<Option<SessionId>> {
        if let Some(&p) = rlock(&self.parents).get(&session) {
            return Some(p);
        }
        st.store().cached_parent_fast(session)
    }
    pub(crate) fn fast_root(&self, st: &ServerState, session: SessionId) -> Option<SessionId> {
        let mut cur = session;
        for _ in 0..32 {
            match self.fast_parent(st, cur)? {
                Some(parent) => cur = parent,
                None => return Some(cur),
            }
        }
        None
    }
    pub(crate) async fn resolve_parent(
        &self,
        st: &ServerState,
        session: SessionId,
    ) -> Option<Option<SessionId>> {
        if let Some(p) = self.fast_parent(st, session) {
            return Some(p);
        }
        let proj = st.store().read_projection_core(session).await.ok()?;
        proj.session.id?;
        let p = proj.session.parent;
        wlock(&self.parents).entry(session).or_insert(p);
        Some(p)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum StreamScope {
    Global {
        interactions_only: bool,
    },
    Session {
        session: SessionId,
        descendants: bool,
    },
}

pub(crate) async fn list_events_resp(
    st: &ServerState,
    req: pb::ListEventsRequest,
) -> Result<pb::ListEventsResponse, V2Error> {
    let session = parse_session(&req.session)?;
    st.require_session(session).await?;
    let envs = st
        .store()
        .replay_page(session, req.since_seq, req.limit)
        .await?;
    let (mut events, mut raw_envelopes, mut next_seq) = (Vec::new(), Vec::new(), req.since_seq);
    for env in envs {
        next_seq = next_seq.max(env.seq.0);
        if let Some(ev) = stream_event(&env) {
            events.push(ev);
        }
        if req.include_raw
            && let Ok(line) = serde_json::to_string(&env)
        {
            raw_envelopes.push(line);
        }
    }
    Ok(pb::ListEventsResponse {
        session: session.to_string(),
        events,
        next_seq,
        raw_envelopes,
    })
}

ep!(path_q list_events(st, id, "session" => req: pb::ListEventsRequest) -> pb::ListEventsResponse {
    list_events_resp(&st, req).await?
});

pub(super) async fn stream_session(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<QMap>,
) -> Result<Response, V2Error> {
    let req: pb::StreamSessionEventsRequest = query_request(&[("session", &id)], &q)?;
    let session = parse_session(&req.session)?;
    let w = st
        .watchers
        .try_watch(session)
        .ok_or_else(|| V2Error::session_not_found(&req.session))?;
    st.require_session(session).await?;
    Ok(sse(
        st,
        StreamScope::Session {
            session,
            descendants: req.include_descendants,
        },
        req.since_seq,
        Some(w),
    ))
}

pub(super) async fn stream_global(
    State(st): State<ServerState>,
    Query(q): Query<QMap>,
) -> Result<Response, V2Error> {
    let req: pb::StreamGlobalEventsRequest = query_request(&[], &q)?;
    Ok(sse(
        st,
        StreamScope::Global {
            interactions_only: req.interactions_only,
        },
        req.since_seq,
        None,
    ))
}

const SSE_MAX_BATCH_FRAMES: usize = 128;
const SSE_MAX_BATCH_BYTES: usize = 128 * 1024;
const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

thread_local! {
    static RFC3339_SEC_CACHE: Cell<(i64, [u8; 19], bool)> =
        const { Cell::new((0, *b"1970-01-01T00:00:00", true)) };
}

fn write_rfc3339_ms(buf: &mut Vec<u8>, ms: i64) -> bool {
    let seconds = ms.div_euclid(1000);
    let rem_ms = ms.rem_euclid(1000) as u32;
    let prefix = RFC3339_SEC_CACHE.with(|cache| {
        let (cached_sec, bytes, valid) = cache.get();
        if valid && cached_sec == seconds {
            return Some(bytes);
        }
        let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0)?;
        let mut tmp = [0u8; 19];
        let mut cur = std::io::Cursor::new(&mut tmp[..]);
        write!(cur, "{}", dt.format("%Y-%m-%dT%H:%M:%S")).ok()?;
        if cur.position() != 19 {
            return None;
        }
        cache.set((seconds, tmp, true));
        Some(tmp)
    });
    let Some(prefix) = prefix else {
        return false;
    };
    buf.extend_from_slice(&prefix);
    if rem_ms == 0 {
        buf.extend_from_slice(b"+00:00");
    } else {
        buf.extend_from_slice(&[
            b'.',
            b'0' + (rem_ms / 100) as u8,
            b'0' + ((rem_ms / 10) % 10) as u8,
            b'0' + (rem_ms % 10) as u8,
            b'+',
            b'0',
            b'0',
            b':',
            b'0',
            b'0',
        ]);
    }
    true
}

fn write_sse_frame(buf: &mut Vec<u8>, frame: &pb::StreamFrame) {
    let start = buf.len();
    buf.extend_from_slice(b"data: ");
    if let Err(err) = serde_json::to_writer(&mut *buf, frame) {
        buf.truncate(start);
        buf.extend_from_slice(b"event: error\ndata: ");
        buf.extend_from_slice(err.to_string().as_bytes());
    }
    buf.extend_from_slice(b"\n\n");
}

fn encode_envelope_sse_fallback(env: &Envelope) -> Option<Bytes> {
    let ev = stream_event(env)?;
    let frame = pb::StreamFrame {
        frame: Some(SF::Event(ev)),
    };
    let mut buf = Vec::with_capacity(256);
    write_sse_frame(&mut buf, &frame);
    Some(Bytes::from(buf))
}

fn encode_envelope_sse(env: &Envelope) -> Option<Bytes> {
    match &env.event {
        Event::TextDelta {
            session,
            message,
            part,
            delta,
        }
        | Event::ReasoningDelta {
            session,
            message,
            part,
            delta,
        }
        | Event::ToolInputDelta {
            session,
            message,
            part,
            delta,
            ..
        } => {
            let mut buf = Vec::with_capacity(192 + delta.len());
            buf.extend_from_slice(b"data: {\"event\":{");
            if env.seq.0 != 0 {
                let _ = write!(&mut buf, "\"seq\":\"{}\",", env.seq.0);
            }
            let _ = write!(&mut buf, "\"session\":\"{session}\",\"timeRecorded\":\"");
            if !write_rfc3339_ms(&mut buf, env.ts_millis) {
                return encode_envelope_sse_fallback(env);
            }
            let _ = write!(
                &mut buf,
                "\",\"partAppended\":{{\"message\":\"{message}\",\"part\":\"{part}\""
            );
            if !delta.is_empty() {
                buf.extend_from_slice(b",\"textDelta\":");
                if serde_json::to_writer(&mut buf, delta).is_err() {
                    return encode_envelope_sse_fallback(env);
                }
            }
            buf.extend_from_slice(b"}}}\n\n");
            Some(Bytes::from(buf))
        }
        _ => encode_envelope_sse_fallback(env),
    }
}

fn bus_event_allowed_sync(
    st: &ServerState,
    scope: StreamScope,
    since_seq: u64,
    env: &Envelope,
) -> Option<bool> {
    if env.seq.0 > 0 && env.seq.0 <= since_seq {
        return Some(false);
    }
    match scope {
        StreamScope::Session { session, .. } => Some(env.event.session() == Some(session)),
        StreamScope::Global {
            interactions_only: false,
        } => Some(true),
        StreamScope::Global {
            interactions_only: true,
        } => {
            if env.seq.0 == 0 {
                return Some(false);
            }
            match &env.event {
                Event::SessionCreated { parent, .. } => Some(parent.is_none()),
                Event::Extension { session, .. }
                | Event::SessionTitled { session, .. }
                | Event::AgentSwitched { session, .. }
                | Event::ModelSwitched { session, .. }
                | Event::SessionPermissionModeSet { session, .. }
                | Event::SessionArchived { session, .. }
                | Event::SessionUnarchived { session, .. } => {
                    st.frames.fast_parent(st, *session).map(|p| p.is_none())
                }
                _ => Some(false),
            }
        }
    }
}

struct SseSubState {
    sub: SubState,
    keepalive: tokio::time::Interval,
}

fn sse(
    st: ServerState,
    scope: StreamScope,
    since_seq: u64,
    watching: Option<WatchGuard>,
) -> Response {
    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + SSE_KEEPALIVE_INTERVAL,
        SSE_KEEPALIVE_INTERVAL,
    );
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let init = SseSubState {
        sub: SubState::new(st, scope, since_seq, watching),
        keepalive,
    };
    enum SseAction {
        Stop,
        KeepAlive,
        End,
        Bus,
        Other,
    }
    let stream = futures::stream::unfold(init, |mut state| async move {
        if state.sub.done {
            return None;
        }
        let mut buf: Vec<u8> = Vec::new();
        let mut count = 0usize;
        loop {
            let action = {
                let s = &mut state.sub;
                let keepalive = &mut state.keepalive;
                tokio::select! {
                    biased;
                    () = &mut s.closed => SseAction::Stop,
                    res = s.catalogs.recv(), if s.open[4] => {
                        match res {
                            Ok(v) => { write_sse_frame(&mut buf, &catalog_frame(&v)); count += 1; }
                            Err(RecvError::Lagged(_)) => { write_sse_frame(&mut buf, &catalog_frame(&J::Null)); count += 1; }
                            Err(RecvError::Closed) => { s.open[4] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.projects.recv(), if s.open[5] => {
                        match res {
                            Ok(()) | Err(RecvError::Lagged(_)) => {
                                write_sse_frame(&mut buf, &notice_frame("", P::ProjectsUpdated(pb::ProjectsUpdated {})));
                                count += 1;
                            }
                            Err(RecvError::Closed) => { s.open[5] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.sessions.recv(), if s.open[6] => {
                        match res {
                            Ok(n) => { write_sse_frame(&mut buf, &session_list_frame(n)); count += 1; }
                            Err(RecvError::Lagged(_)) => { write_sse_frame(&mut buf, &resync_frame(s.since_seq)); count += 1; }
                            Err(RecvError::Closed) => { s.open[6] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.server_gen.recv(), if s.open[7] => {
                        match res {
                            Ok(ev) => {
                                write_sse_frame(&mut buf, &notice_frame("", P::ServerGenerationAvailable(ev)));
                                count += 1;
                            }
                            Err(RecvError::Lagged(_)) => { write_sse_frame(&mut buf, &resync_frame(s.since_seq)); count += 1; }
                            Err(RecvError::Closed) => { s.open[7] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.update_progress.recv(), if s.open[10] => {
                        match res {
                            Ok(ev) => {
                                write_sse_frame(&mut buf, &notice_frame("", P::UpdateProgress(ev)));
                                count += 1;
                            }
                            Err(RecvError::Lagged(_)) => { write_sse_frame(&mut buf, &resync_frame(s.since_seq)); count += 1; }
                            Err(RecvError::Closed) => { s.open[10] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.session_gen.recv(), if s.open[8] => {
                        match res {
                            Ok((sid, ev)) => {
                                let allowed = match s.scope {
                                    StreamScope::Global { .. } => true,
                                    StreamScope::Session { session, descendants } => {
                                        sid == session || (descendants && is_same_or_descendant(&s.st, sid, session).await)
                                    }
                                };
                                if allowed {
                                    write_sse_frame(&mut buf, &notice_frame(&sid.to_string(), P::SessionGenerationChanged(ev)));
                                    count += 1;
                                }
                            }
                            Err(RecvError::Lagged(_)) => { write_sse_frame(&mut buf, &resync_frame(s.since_seq)); count += 1; }
                            Err(RecvError::Closed) => { s.open[8] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.session_handoffs.recv(), if s.open[9] => {
                        match res {
                            Ok(sid) => {
                                let matches_session = match s.scope {
                                    StreamScope::Global { .. } => false,
                                    StreamScope::Session { session, descendants } => {
                                        sid == session || (descendants && is_same_or_descendant(&s.st, sid, session).await)
                                    }
                                };
                                if matches_session {
                                    s.done = true;
                                    write_sse_frame(
                                        &mut buf,
                                        &notice_frame(
                                            "",
                                            P::ServerStopping(pb::ServerStopping {
                                                reason: crate::server::ShutdownReason::Handoff.as_str().into(),
                                            }),
                                        ),
                                    );
                                    count += 1;
                                }
                            }
                            Err(RecvError::Lagged(_)) => {}
                            Err(RecvError::Closed) => { s.open[9] = false; }
                        }
                        SseAction::Other
                    }
                    res = s.perms.recv(), if s.open[1] => {
                        if let Some(f) = handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[1], res).await {
                            write_sse_frame(&mut buf, &f);
                            count += 1;
                        }
                        SseAction::Other
                    }
                    res = s.quests.recv(), if s.open[2] => {
                        if let Some(f) = handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[2], res).await {
                            write_sse_frame(&mut buf, &f);
                            count += 1;
                        }
                        SseAction::Other
                    }
                    res = s.grants.recv(), if s.open[3] => {
                        if let Some(f) = handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[3], res.map(PendingEvent::SessionGrantChanged)).await {
                            write_sse_frame(&mut buf, &f);
                            count += 1;
                        }
                        SseAction::Other
                    }
                    res = async {
                        match s.descendant_usage.as_mut() {
                            Some((target, rx)) => (*target, rx.recv().await),
                            None => std::future::pending().await,
                        }
                    }, if s.descendant_usage.is_some() => {
                        let frame = match res {
                            (target, Ok(env)) => match env.event.session() {
                                Some(session) if is_descendant(&s.st, session, target).await => {
                                    Some(notice_frame(&target.to_string(), P::SessionCostChanged(pb::SessionCostChanged {})))
                                }
                                _ => None,
                            },
                            (target, Err(RecvError::Lagged(_))) => Some(notice_frame(&target.to_string(), P::SessionCostChanged(pb::SessionCostChanged {}))),
                            (_, Err(RecvError::Closed)) => { s.descendant_usage = None; None }
                        };
                        if let Some(f) = frame {
                            write_sse_frame(&mut buf, &f);
                            count += 1;
                        }
                        SseAction::Other
                    }
                    res = s.bus.recv(), if s.open[0] => {
                        match res {
                            Ok(ev) => {
                                let allowed = bus_frame_allowed(&s.st, s.scope, s.since_seq, &ev.frame).await;
                                if allowed && let Some(bytes) = ev.sse_bytes(encode_bus_frame_sse) {
                                    buf.extend_from_slice(bytes);
                                    count += 1;
                                }
                            }
                            Err(RecvError::Lagged(_)) => {
                                write_sse_frame(&mut buf, &resync_frame(s.since_seq));
                                count += 1;
                            }
                            Err(RecvError::Closed) => { s.open[0] = false; }
                        }
                        SseAction::Bus
                    }
                    _ = keepalive.tick() => SseAction::KeepAlive,
                    else => SseAction::End,
                }
            };
            match action {
                SseAction::Stop => {
                    state.sub.done = true;
                    let reason = state.sub.st.streams.reason();
                    return reason.map(|r| {
                        let frame = notice_frame(
                            "",
                            P::ServerStopping(pb::ServerStopping {
                                reason: r.as_str().into(),
                            }),
                        );
                        let mut b = Vec::with_capacity(128);
                        write_sse_frame(&mut b, &frame);
                        (Ok::<Bytes, Infallible>(Bytes::from(b)), state)
                    });
                }
                SseAction::KeepAlive => {
                    return Some((Ok::<Bytes, Infallible>(Bytes::from_static(b":\n\n")), state));
                }
                SseAction::End => return None,
                SseAction::Bus | SseAction::Other => {}
            }
            if count == 0 {
                continue;
            }
            // Non-blockingly drain any immediately queued bus events into the same HTTP chunk.
            if matches!(action, SseAction::Bus) {
                let s = &mut state.sub;
                while count < SSE_MAX_BATCH_FRAMES
                    && buf.len() < SSE_MAX_BATCH_BYTES
                    && s.open[0]
                    && !s.st.streams.is_closing()
                {
                    match s.bus.try_recv() {
                        Ok(ev) => {
                            let allowed =
                                bus_frame_allowed(&s.st, s.scope, s.since_seq, &ev.frame).await;
                            if allowed && let Some(bytes) = ev.sse_bytes(encode_bus_frame_sse) {
                                buf.extend_from_slice(bytes);
                                count += 1;
                            }
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Lagged(_)) => {
                            write_sse_frame(&mut buf, &resync_frame(s.since_seq));
                            break;
                        }
                        Err(TryRecvError::Closed) => {
                            s.open[0] = false;
                            break;
                        }
                    }
                }
            }
            return Some((Ok::<Bytes, Infallible>(Bytes::from(buf)), state));
        }
    });
    let mut resp = Response::new(Body::from_stream(stream));
    let h = resp.headers_mut();
    h.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/event-stream"),
    );
    h.insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-cache"),
    );
    resp
}

struct SubState {
    st: ServerState,
    scope: StreamScope,
    since_seq: u64,
    _watching: Option<WatchGuard>,
    _interaction_client: Option<super::super::pending::InteractionClient>,
    closed: Pin<Box<dyn Future<Output = ()> + Send>>,
    bus: Receiver<Arc<BusEvent>>,
    descendant_usage: Option<(SessionId, Receiver<Envelope>)>,
    perms: Receiver<PendingEvent>,
    quests: Receiver<PendingEvent>,
    grants: Receiver<SessionGrantChange>,
    catalogs: Receiver<J>,
    projects: Receiver<()>,
    sessions: Receiver<SessionListNotice>,
    server_gen: Receiver<pb::ServerGenerationAvailable>,
    session_gen: Receiver<(SessionId, pb::SessionGenerationChanged)>,
    session_handoffs: Receiver<SessionId>,
    update_progress: Receiver<pb::UpdateProgress>,
    open: [bool; 11],
    done: bool,
}

impl SubState {
    fn new(
        st: ServerState,
        scope: StreamScope,
        since_seq: u64,
        watching: Option<WatchGuard>,
    ) -> Self {
        let g = matches!(scope, StreamScope::Global { .. });
        let bus = match scope {
            StreamScope::Session {
                session,
                descendants: true,
            } => st
                .engine
                .bus()
                .subscribe_session_with_compaction_arc(session),
            StreamScope::Session { session, .. } => st.engine.bus().subscribe_session_arc(session),
            StreamScope::Global {
                interactions_only: true,
            } => st.engine.bus().subscribe_root_list_arc(),
            StreamScope::Global {
                interactions_only: false,
            } => st.engine.bus().subscribe_stream_arc(),
        };
        let descendant_usage = match scope {
            StreamScope::Session {
                session,
                descendants: true,
            } => {
                let rx = st.engine.bus().subscribe_filtered(Arc::new(move |env| {
                    matches!(&env.event, Event::UsageRecorded { session: source, .. } if *source != session)
                }));
                Some((session, rx))
            }
            _ => None,
        };
        let interaction_client = match scope {
            StreamScope::Global { .. } => None,
            StreamScope::Session {
                session,
                descendants,
            } => Some(st.permission_requests.attach_client(session, descendants)),
        };
        Self {
            _interaction_client: interaction_client,
            closed: Box::pin(st.streams.closed()),
            bus,
            descendant_usage,
            perms: st.permission_requests.subscribe(),
            quests: st.question_requests.subscribe(),
            grants: st.engine.subscribe_session_grants(),
            catalogs: st.catalog_updates.subscribe(),
            projects: st.projects_updates.subscribe(),
            sessions: st.session_list.subscribe(),
            server_gen: st.server_gen_updates.subscribe(),
            session_gen: st.session_gen_updates.subscribe(),
            session_handoffs: st.session_handoffs.subscribe(),
            update_progress: st.update_progress.subscribe(),
            open: [true, true, true, true, true, g, g, true, true, !g, g],
            done: false,
            st,
            scope,
            since_seq,
            _watching: watching,
        }
    }
}

async fn handle_pending(
    st: &ServerState,
    scope: StreamScope,
    since: u64,
    open: &mut bool,
    res: Result<PendingEvent, RecvError>,
) -> Option<pb::StreamFrame> {
    match res {
        Ok(ev) => matches_interaction(st, scope, &ev)
            .await
            .then(|| interaction_frame(ev)),
        Err(RecvError::Lagged(_)) => Some(resync_frame(since)),
        Err(RecvError::Closed) => {
            *open = false;
            None
        }
    }
}

pub(crate) fn frame_stream(
    st: ServerState,
    scope: StreamScope,
    since_seq: u64,
    watching: Option<WatchGuard>,
) -> impl Stream<Item = pb::StreamFrame> {
    let sub = SubState::new(st, scope, since_seq, watching);
    futures::stream::unfold(sub, |mut s| async move {
        if s.done {
            return None;
        }
        loop {
            let out: Option<pb::StreamFrame> = tokio::select! {
                biased;
                () = &mut s.closed => {
                    s.done = true;
                    return s.st.streams.reason().map(|r| (notice_frame("", P::ServerStopping(pb::ServerStopping { reason: r.as_str().into() })), s));
                }
                res = s.catalogs.recv(), if s.open[4] => match res {
                    Ok(v) => Some(catalog_frame(&v)),
                    Err(RecvError::Lagged(_)) => Some(catalog_frame(&J::Null)),
                    Err(RecvError::Closed) => { s.open[4] = false; None }
                },
                res = s.projects.recv(), if s.open[5] => match res {
                    Ok(()) | Err(RecvError::Lagged(_)) => Some(notice_frame("", P::ProjectsUpdated(pb::ProjectsUpdated {}))),
                    Err(RecvError::Closed) => { s.open[5] = false; None }
                },
                res = s.sessions.recv(), if s.open[6] => match res {
                    Ok(n) => Some(session_list_frame(n)),
                    Err(RecvError::Lagged(_)) => Some(resync_frame(s.since_seq)),
                    Err(RecvError::Closed) => { s.open[6] = false; None }
                },
                res = s.server_gen.recv(), if s.open[7] => match res {
                    Ok(ev) => Some(notice_frame("", P::ServerGenerationAvailable(ev))),
                    Err(RecvError::Lagged(_)) => Some(resync_frame(s.since_seq)),
                    Err(RecvError::Closed) => { s.open[7] = false; None }
                },
                res = s.update_progress.recv(), if s.open[10] => match res {
                    Ok(ev) => Some(notice_frame("", P::UpdateProgress(ev))),
                    Err(RecvError::Lagged(_)) => Some(resync_frame(s.since_seq)),
                    Err(RecvError::Closed) => { s.open[10] = false; None }
                },
                res = s.session_gen.recv(), if s.open[8] => match res {
                    Ok((sid, ev)) => {
                        let allowed = match s.scope {
                            StreamScope::Global { .. } => true,
                            StreamScope::Session { session, descendants } => {
                                sid == session || (descendants && is_same_or_descendant(&s.st, sid, session).await)
                            }
                        };
                        allowed.then(|| notice_frame(&sid.to_string(), P::SessionGenerationChanged(ev)))
                    }
                    Err(RecvError::Lagged(_)) => Some(resync_frame(s.since_seq)),
                    Err(RecvError::Closed) => { s.open[8] = false; None }
                },
                res = s.session_handoffs.recv(), if s.open[9] => match res {
                    Ok(sid) => {
                        let matches_session = match s.scope {
                            StreamScope::Global { .. } => false,
                            StreamScope::Session { session, descendants } => {
                                sid == session || (descendants && is_same_or_descendant(&s.st, sid, session).await)
                            }
                        };
                        if matches_session {
                            s.done = true;
                            Some(notice_frame(
                                "",
                                P::ServerStopping(pb::ServerStopping {
                                    reason: crate::server::ShutdownReason::Handoff.as_str().into(),
                                }),
                            ))
                        } else {
                            None
                        }
                    }
                    Err(RecvError::Lagged(_)) => None,
                    Err(RecvError::Closed) => { s.open[9] = false; None }
                },
                res = s.perms.recv(), if s.open[1] => handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[1], res).await,
                res = s.quests.recv(), if s.open[2] => handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[2], res).await,
                res = s.grants.recv(), if s.open[3] => handle_pending(&s.st, s.scope, s.since_seq, &mut s.open[3], res.map(PendingEvent::SessionGrantChanged)).await,
                res = async {
                    match s.descendant_usage.as_mut() {
                        Some((target, rx)) => (*target, rx.recv().await),
                        None => std::future::pending().await,
                    }
                }, if s.descendant_usage.is_some() => match res {
                    (target, Ok(env)) => {
                        let Some(session) = env.event.session() else { continue; };
                        is_descendant(&s.st, session, target).await
                            .then(|| notice_frame(&target.to_string(), P::SessionCostChanged(pb::SessionCostChanged {})))
                    }
                    (target, Err(RecvError::Lagged(_))) => Some(notice_frame(&target.to_string(), P::SessionCostChanged(pb::SessionCostChanged {}))),
                    (_, Err(RecvError::Closed)) => { s.descendant_usage = None; None }
                },
                res = s.bus.recv(), if s.open[0] => match res {
                    Ok(ev) => {
                        if bus_frame_allowed(&s.st, s.scope, s.since_seq, &ev.frame).await { bus_stream_frame(&ev.frame) } else { None }
                    }
                    Err(RecvError::Lagged(_)) => Some(resync_frame(s.since_seq)),
                    Err(RecvError::Closed) => { s.open[0] = false; None }
                },
                else => return None,
            };
            if let Some(frame) = out {
                return Some((frame, s));
            }
        }
    })
}

async fn is_descendant(st: &ServerState, mut session: SessionId, ancestor: SessionId) -> bool {
    let mut seen = std::collections::HashSet::new();
    while seen.insert(session) {
        let Some(Some(parent)) = st.frames.resolve_parent(st, session).await else {
            break;
        };
        if parent == ancestor {
            return true;
        }
        session = parent;
    }
    false
}

async fn bus_frame_allowed(
    st: &ServerState,
    scope: StreamScope,
    since_seq: u64,
    frame: &BusFrame,
) -> bool {
    match frame {
        BusFrame::Event(env) => {
            if let Event::SessionCreated {
                session, parent, ..
            } = &env.event
            {
                st.frames.record_parent(*session, *parent);
            }
            match bus_event_allowed_sync(st, scope, since_seq, env) {
                Some(ok) => ok,
                None => is_root_list_event(st, &env.event).await,
            }
        }
        BusFrame::Compaction(p) => match scope {
            StreamScope::Session {
                session,
                descendants,
            } => {
                p.session == session
                    || (descendants && is_same_or_descendant(st, p.session, session).await)
            }
            StreamScope::Global { interactions_only } => !interactions_only,
        },
    }
}

fn bus_stream_frame(frame: &BusFrame) -> Option<pb::StreamFrame> {
    match frame {
        BusFrame::Event(env) => stream_event(env).map(|ev| pb::StreamFrame {
            frame: Some(SF::Event(ev)),
        }),
        BusFrame::Compaction(p) => Some(notice_frame(
            &p.session.to_string(),
            P::CompactionProgress(pb::CompactionProgress {
                active: p.active,
                manual: p.manual,
            }),
        )),
    }
}

fn encode_bus_frame_sse(frame: &BusFrame) -> Option<Bytes> {
    match frame {
        BusFrame::Event(env) => encode_envelope_sse(env),
        BusFrame::Compaction(_) => {
            let mut buf = Vec::with_capacity(128);
            write_sse_frame(&mut buf, &bus_stream_frame(frame)?);
            Some(Bytes::from(buf))
        }
    }
}

async fn is_root_list_event(st: &ServerState, ev: &Event) -> bool {
    match ev {
        Event::SessionCreated { parent, .. } => parent.is_none(),
        Event::Extension { session, .. }
        | Event::SessionTitled { session, .. }
        | Event::AgentSwitched { session, .. }
        | Event::ModelSwitched { session, .. }
        | Event::SessionPermissionModeSet { session, .. }
        | Event::SessionArchived { session, .. }
        | Event::SessionUnarchived { session, .. } => {
            st.frames.resolve_parent(st, *session).await == Some(None)
        }
        _ => false,
    }
}
async fn matches_interaction(st: &ServerState, scope: StreamScope, ev: &PendingEvent) -> bool {
    let StreamScope::Session {
        session: target,
        descendants,
    } = scope
    else {
        return true;
    };
    let ev_s = match ev {
        PendingEvent::PermissionRequested(v) => v.session,
        PendingEvent::QuestionRequested(v) => Some(v.session),
        PendingEvent::Resolved { session, .. } => *session,
        PendingEvent::SessionGrantChanged(c) => Some(c.session),
    };
    let Some(source) = ev_s else { return true };
    source == target || (descendants && is_same_or_descendant(st, source, target).await)
}

async fn is_same_or_descendant(st: &ServerState, mut cur: SessionId, target: SessionId) -> bool {
    if cur == target {
        return true;
    }
    for _ in 0..32 {
        let Some(Some(parent)) = st.frames.resolve_parent(st, cur).await else {
            return false;
        };
        if parent == target {
            return true;
        }
        cur = parent;
    }
    false
}
fn notice_frame(session: &str, payload: P) -> pb::StreamFrame {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0);
    let ev = pb::StreamEvent {
        seq: 0,
        session: session.to_owned(),
        time_recorded: timestamp(ms),
        payload: Some(payload),
    };
    pb::StreamFrame {
        frame: Some(SF::Event(ev)),
    }
}
fn resync_frame(last_seq: u64) -> pb::StreamFrame {
    pb::StreamFrame {
        frame: Some(SF::Resync(pb::ResyncFrame { last_seq })),
    }
}
fn catalog_frame(v: &J) -> pb::StreamFrame {
    let project_id = v["properties"]["projectId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let generation = v["properties"]["generation"].as_u64().unwrap_or(0);
    let bundles_changed = v["properties"]["bundlesChanged"].as_bool().unwrap_or(false);
    notice_frame(
        "",
        P::CatalogUpdated(pb::CatalogUpdated {
            project_id,
            generation,
            bundles_changed,
        }),
    )
}
fn session_list_frame(n: SessionListNotice) -> pb::StreamFrame {
    match n {
        SessionListNotice::Busy { session, busy } => notice_frame(
            &session.to_string(),
            P::SessionUpdated(pb::SessionUpdated {
                busy: Some(busy),
                ..Default::default()
            }),
        ),
        SessionListNotice::Deleted { session } => notice_frame(
            &session.to_string(),
            P::SessionDeleted(pb::SessionDeleted {}),
        ),
    }
}
fn interaction_frame(ev: PendingEvent) -> pb::StreamFrame {
    let (session, payload) = match ev {
        PendingEvent::PermissionRequested(v) => {
            let i = pb::Interaction::from(v);
            (
                i.session.clone(),
                P::PermissionRequested(pb::PermissionRequested {
                    request: i.id.clone(),
                    interaction: Some(i),
                }),
            )
        }
        PendingEvent::QuestionRequested(v) => {
            let i = pb::Interaction::from(v);
            (
                i.session.clone(),
                P::QuestionRequested(pb::QuestionRequested {
                    request: i.id.clone(),
                    interaction: Some(i),
                }),
            )
        }
        PendingEvent::SessionGrantChanged(e) => {
            use pb::SessionGrantChange as G;
            let change = enum_i32!(e.kind; GK::Created => G::Created, GK::Revoked => G::Revoked, GK::Exhausted => G::Exhausted, GK::Updated => G::Updated);
            let grant = Some(super::extra::session_grant(e.session, e.id, e.grant));
            (
                e.session.to_string(),
                P::SessionGrantChanged(pb::SessionGrantChanged { grant, change }),
            )
        }
        PendingEvent::Resolved { session, id, .. } => (
            opt_str(session.as_ref()),
            P::InteractionResolved(pb::InteractionResolved { request: id }),
        ),
    };
    notice_frame(&session, payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hya_native_v3_wire::domain::EventSeq;

    #[test]
    fn redo_reports_a_file_restored_by_the_workspace_driver() -> anyhow::Result<()> {
        let file = FileRestore {
            path: "/large.txt".into(),
            restored: FileState::Omitted {
                size: 2_097_153,
                reason: "too_large".into(),
            },
            saved: FileState::Stored {
                hash: "small".into(),
                size: 5,
            },
            observed: false,
            pinned: false,
            error: None,
        };
        let frame = stream_event(&Envelope {
            seq: EventSeq(1),
            ts_millis: 1,
            event: Event::SessionUnreverted {
                session: SessionId::new(),
                files: vec![file],
            },
        });
        let Some(P::SessionReverted(result)) = frame.and_then(|frame| frame.payload) else {
            anyhow::bail!("missing redo event");
        };
        assert_eq!(result.files[0].action, "restored");
        Ok(())
    }

    #[test]
    fn compaction_progress_sse_is_live_only() -> anyhow::Result<()> {
        let session = SessionId::new();
        for active in [true, false] {
            let frame = BusFrame::Compaction(crate::engine::bus::CompactionProgress {
                session,
                active,
                manual: true,
            });
            let bytes = encode_bus_frame_sse(&frame)
                .ok_or_else(|| anyhow::anyhow!("missing progress SSE"))?;
            let json = bytes
                .strip_prefix(b"data: ")
                .ok_or_else(|| anyhow::anyhow!("missing SSE prefix"))?;
            let body: J = serde_json::from_slice(json)?;
            assert_eq!(body["event"]["session"], session.to_string());
            assert!(body["event"].get("seq").is_none());
            assert!(body["event"].get("compactionProgress").is_some());
            let decoded: pb::StreamFrame = serde_json::from_slice(json)?;
            let Some(SF::Event(event)) = decoded.frame else {
                anyhow::bail!("expected event");
            };
            assert_eq!(event.seq, 0);
            assert_eq!(
                event.payload,
                Some(P::CompactionProgress(pb::CompactionProgress {
                    active,
                    manual: true
                }))
            );
        }
        Ok(())
    }

    #[test]
    fn fast_part_appended_sse_matches_protojson_fallback() {
        let (session, message, part) = (SessionId::new(), MessageId::new(), PartId::new());
        for (seq, ts_millis, delta) in [
            (0, 0, "hello"),
            (0, 1_700_000_000_001, "tok \"quoted\"\nline2"),
            (0, 1_700_000_000_010, ""),
            (42, 1_700_000_000_100, "abc"),
            (99, 1_700_000_000_123, "xyz\\slash"),
            (100, 1_700_000_000_999, "end"),
        ] {
            let env = Envelope {
                seq: EventSeq(seq),
                ts_millis,
                event: Event::TextDelta {
                    session,
                    message,
                    part,
                    delta: delta.into(),
                },
            };
            assert_eq!(
                encode_envelope_sse(&env),
                encode_envelope_sse_fallback(&env),
                "seq={seq} ts={ts_millis} delta={delta:?}"
            );
        }
    }
}
