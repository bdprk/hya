//! Reverse RPCs over the host-owned runtime, scoped to one bundle generation.
use std::collections::{HashMap, HashSet, VecDeque};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::tool::host_runtime as abi;
use crate::tool::{
    Action, NestedAgentRunRequest, ProjectScope, QuestionAnswer, QuestionInfo, QuestionKind,
    QuestionOption, QuestionPrompt, Resource, SkillCatalogOrigin, ToolError,
};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain;
use hya_native_v3_wire::domain::{
    self as p, ActorClaim, ActorEpoch, MessageId, SESSION_FENCE_CLAIMS, SessionId, TurnId,
};
use hya_native_v3_wire::{
    dispatch::{
        bundle::{admission, commit_observer},
        host::*,
    },
    ffi::*,
    rpc::{CallError, Encoded, FrameBatch, Packet, WireMessage},
    wire::{self as w, bundle, host as h, stream},
};
use prost::Message as _;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::broadcast::{Receiver, error::RecvError};
use tokio_util::sync::CancellationToken;

use super::exports::{Reservation, ToolScope};
use super::{Attachment, CallOptions, HostRpc, Incoming, Reply, Slab};

#[expect(
    dead_code,
    unused_imports,
    reason = "host never decodes bundle-only projections"
)]
#[path = "../../../../hya-native-v3-wire/src/codec.rs"]
mod shared;
pub use shared::cause as wire_finish_cause;
use shared::*;
pub use shared::{
    PACKET_INLINE_TEXT_BUDGET, decode_message as decode_v3_message,
    encode_message as encode_v3_message,
    encode_message_with_budget as encode_v3_message_with_budget, model as wire_model_ref,
};
pub(super) use shared::{attachment, body};

/// Maximum encoded control message or counted frame, excluding attachments.
pub const HOST_MESSAGE_BYTES: usize = 64 * 1024;
const BATCH_MESSAGE_BYTES: usize = 1024 * 1024;
const INLINE_TEXT_BYTES: usize = 1024;
const PAGE_ITEMS: usize = 32;
const MAX_BATCH_WRITES: usize = 2048;
const FENCE_NAMESPACE: &str = "hya.session.turn_fence";

type Request<T> = Packet<T, Attachment>;
type Result<T> = std::result::Result<T, CallError>;
type Response<T> = Result<Request<T>>;

/// A trusted peer reply containing explicit prepared extension events.
pub type PreparedApiReply = (abi::BundleApiResult, Vec<p::Event>);

/// Host adapter for scope-aware dispatch to a bundle API peer.
pub trait PreparedApi: Send + Sync {
    /// Invoke the endpoint and return any events explicitly offered by the peer.
    fn invoke<'a>(
        &'a self,
        call: abi::BundleApiInvocation,
    ) -> BoxFuture<'a, std::result::Result<PreparedApiReply, abi::HostError>>;
}

pub(super) type EventSource = dyn Fn(Arc<EventInterest>) -> std::result::Result<Receiver<p::Envelope>, abi::HostError>
    + Send
    + Sync;
pub(super) type EventInterest = dyn Fn(&p::Envelope) -> bool + Send + Sync;

impl CodecAttachment for Attachment {
    fn owned(media: u32, bytes: Vec<u8>) -> Self {
        Self::Slab(Slab::new(media, bytes.into_boxed_slice()))
    }
    fn borrowed(media: u32, data: Vec<u8>) -> Self {
        Self::Bytes { media, data }
    }
    fn media(&self) -> u32 {
        match self {
            Self::Bytes { media, .. } => *media,
            Self::Slab(s) => s.media(),
        }
    }
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Bytes { data, .. } => data,
            Self::Slab(s) => s.bytes(),
        }
    }
}

/// Decode a native event appended by a bundle in the supplied session scope.
pub fn decode_v3_event<M>(
    packet: &Request<M>,
    session: SessionId,
    value: w::Event,
) -> Result<p::Event> {
    use w::event::Payload as E;
    match value.payload {
        Some(E::AttachedEvent(_)) => {
            return Err(invalid(
                "this event cannot be appended through the host interface",
            ));
        }
        // Kernel-owned session state. Job events have no typed wire form and
        // travel only as AttachedEvent, which is rejected above.
        Some(
            E::SessionPermissionModeSet(_)
            | E::SessionArchived(_)
            | E::SessionUnarchived(_)
            | E::TurnBindingRecorded(_)
            | E::AgentSwitched(_),
        ) => {
            return Err(err(
                STATUS_PERMISSION_DENIED,
                "kernel-owned events cannot be appended by a bundle",
            ));
        }
        _ => {}
    }
    let event = shared::decode_event(packet, session, value)?;
    if let p::Event::SessionMetadataSet { metadata, .. } = &event {
        check_session_metadata(Some(metadata))?;
    }
    Ok(event)
}

fn check_session_metadata(metadata: Option<&Value>) -> Result<()> {
    use p::projection::{INTERACTION_METADATA_KEY, INTERACTION_STARTERS_KEY};
    if metadata.is_some_and(|m| {
        m.get(INTERACTION_STARTERS_KEY).is_some() || m.get(INTERACTION_METADATA_KEY).is_some()
    }) {
        return Err(err(
            STATUS_PERMISSION_DENIED,
            "interaction starter metadata is host-managed",
        ));
    }
    Ok(())
}

struct Services {
    bundle: String,
    host: Arc<dyn abi::HostRuntime>,
    prepared_api: Option<Arc<dyn PreparedApi>>,
    prepared_commit: std::sync::Mutex<()>,
    events: Option<Arc<EventSource>>,
}
struct Prepared(p::Event);

macro_rules! runtime_interfaces {
    ($m:ident) => {
        $m! {
            SessionStore => session_store, BundleStorage => bundle_storage, TurnRunner => turn_runner,
            ModelCaller => model_caller, EventBus => event_bus, CatalogReader => catalog_reader,
            ExtensionRegistry => extension_registry, ToolHost => tool_host, BusyLeases => busy_leases,
            ProviderAccounts => provider_accounts, Interactions => interactions,
        }
    };
}

/// The runtime reverse interfaces offered before a session host is attached.
pub const RUNTIME_HOST_INTERFACES: &[(&str, u32, u32)] = {
    macro_rules! d { ($($n:ident => $m:ident),+ $(,)?) => { &[$((concat!("hya.native.v3.host.", stringify!($n)), $m::ID, $m::REVISION)),+] }; }
    runtime_interfaces!(d)
};

/// Offer the runtime and tool interfaces to a bundle.
pub fn runtime_host_rpc(
    bundle: &str,
    host: Arc<dyn abi::HostRuntime>,
    prepared_api: Option<Arc<dyn PreparedApi>>,
) -> HostRpc {
    runtime_host_rpc_with_events(bundle, host, prepared_api, None)
}

/// Build the runtime dispatcher with pre-buffer event selection.
pub fn runtime_host_rpc_with_events(
    bundle: &str,
    host: Arc<dyn abi::HostRuntime>,
    prepared_api: Option<Arc<dyn PreparedApi>>,
    events: Option<Arc<EventSource>>,
) -> HostRpc {
    let svc = Arc::new(Services {
        bundle: bundle.to_owned(),
        host,
        prepared_api,
        prepared_commit: std::sync::Mutex::new(()),
        events,
    });
    macro_rules! route {
        ($($n:ident => $m:ident),+ $(,)?) => {
            HostRpc {
                interfaces: RUNTIME_HOST_INTERFACES.to_vec(),
                dispatch: Some(Arc::new(move |call, pkt| {
                    let svc = Arc::clone(&svc);
                    Box::pin(async move {
                        let o = call.options;
                        let max_msg = if (o.interface_id == session_store::ID
                            && o.method_id == session_store::APPEND_BATCH.id.method)
                            || (o.interface_id == extension_registry::ID
                                && o.method_id == extension_registry::INVOKE_BUNDLE_API.id.method)
                        {
                            BATCH_MESSAGE_BYTES
                        } else {
                            HOST_MESSAGE_BYTES
                        };
                        let r = if pkt.message.len() > max_msg {
                            Err(STATUS_RESOURCE_EXHAUSTED.into())
                        } else {
                            match o.interface_id {
                                $($m::ID => $m::dispatch(&*svc, &call, $m::REVISION, o.method_id, o.encoding, pkt).await,)+
                                _ => Err(STATUS_UNIMPLEMENTED.into()),
                            }.and_then(|p| bounded_with(p, max_msg))
                        };
                        Reply::from(r)
                    })
                })),
            }
        };
    }
    runtime_interfaces!(route)
}

trait HostRes<T> {
    fn he(self) -> Result<T>;
}
impl<T> HostRes<T> for std::result::Result<T, abi::HostError> {
    fn he(self) -> Result<T> {
        self.map_err(host_error)
    }
}

macro_rules! helpers {
    ($($fn:ident ($($a:ident : $t:ty),*) -> $ret:ty => $body:expr);* $(;)?) => {
        $(fn $fn($($a: $t),*) -> $ret { $body })*
    };
}
helpers! {
    bounded(p: Encoded<Attachment>) -> Result<Encoded<Attachment>> => bounded_with(p, HOST_MESSAGE_BYTES);
    bounded_with(p: Encoded<Attachment>, max: usize) -> Result<Encoded<Attachment>> => if p.message.len() > max { Err(STATUS_RESOURCE_EXHAUSTED.into()) } else { Ok(p) };
    error(code: StatusCode, msg: String) -> CallError => CallError { code, message: msg, detail: vec![] };
    path(b: Vec<u8>) -> PathBuf => std::ffi::OsString::from_vec(b).into();
    path_bytes(p: &Path) -> Vec<u8> => p.as_os_str().as_bytes().to_vec();
    claim_ns(b: &str) -> &str => if b == FENCE_NAMESPACE { SESSION_FENCE_CLAIMS } else { b };
    limit(v: u32) -> usize => if v == 0 { PAGE_ITEMS } else { (v as usize).min(PAGE_ITEMS) };
    check_writes(n: usize) -> Result<()> => if n > MAX_BATCH_WRITES { Err(err(STATUS_RESOURCE_EXHAUSTED, "too many append operations")) } else { Ok(()) };
    next_cursor(key: [u8; 32], next: usize, end: usize) -> Vec<u8> => if next >= end { vec![] } else { [key.as_slice(), &(next as u64).to_be_bytes()].concat() };
    decode_owner(v: &str) -> Result<p::OwnerRunId> => serde_json::from_value(Value::String(v.to_owned())).map_err(|e| invalid(e.to_string()));
    host_error(e: abi::HostError) -> CallError => {
        use abi::HostError::*;
        let c = match e { NotFound(_) => STATUS_NOT_FOUND, Conflict(_) => STATUS_ABORTED, StaleClaim(_) => STATUS_FAILED_PRECONDITION, InvalidInput(_) => STATUS_INVALID_ARGUMENT, PermissionDenied(_) => STATUS_PERMISSION_DENIED, Unavailable(_) => STATUS_UNAVAILABLE, Cancelled => STATUS_CANCELLED, Storage(_) | Internal(_) => STATUS_INTERNAL };
        error(c, e.to_string())
    };
    perm_err(e: crate::tool::PermissionError) -> CallError => match e { crate::tool::PermissionError::Denied { .. } => error(STATUS_PERMISSION_DENIED, e.to_string()), crate::tool::PermissionError::Unavailable => error(STATUS_UNAVAILABLE, e.to_string()) };
    decode_perm_res(r: Option<w::PermissionResource>) -> Result<Resource> => {
        let r = required(r, "permission resource")?;
        let id = || required(r.identifier, "resource identifier");
        Ok(match r.kind.as_str() {
            "tool" => Resource::Tool(id()?), "glob" => Resource::Glob(id()?), "command" => Resource::Command(id()?),
            "agent" => Resource::Agent(id()?), "url" => Resource::Url(id()?), "web_search" => Resource::WebSearch(id()?),
            "skill" => Resource::Skill(id()?), "any" => Resource::Any,
            "path" => Resource::Path(match r.path { Some(b) => String::from_utf8(b).map_err(|e| invalid(e.to_string()))?, None => id()? }),
            _ => return Err(invalid("unknown permission resource kind")),
        })
    };
    encode_route(r: abi::ResolvedModelRoute) -> h::ResolvedModelRoute => h::ResolvedModelRoute {
        selected_index: r.selected_index as u64,
        candidates: r.candidates.into_iter().map(|e| h::ModelRouteEntry { model: Some(model(&e.model)), reasoning: Some(e.reasoning) }).collect(),
    };
    decode_route(r: &h::ResolvedModelRoute) -> Result<abi::ResolvedModelRoute> => {
        let idx = usize::try_from(r.selected_index).map_err(|_| invalid("invalid route index"))?;
        if idx >= r.candidates.len() { return Err(invalid("invalid route index")); }
        Ok(abi::ResolvedModelRoute {
            selected_index: idx,
            candidates: r.candidates.iter().map(|e| Ok(abi::ResolvedModelRouteCandidate { model: model_ref(required(e.model.as_ref(), "model")?), reasoning: required(e.reasoning.clone(), "resolved reasoning")? })).collect::<Result<_>>()?,
        })
    };
    select_json(val: Value, mask: Option<&w::FieldMask>) -> Result<Value> => {
        let Some(mask) = mask.filter(|m| !m.paths.is_empty()) else { return Ok(val); };
        let mut out = Value::Object(Default::default());
        let paths: HashSet<_> = mask.paths.iter().map(String::as_str).collect();
        for p in &paths {
            let keys: Vec<_> = p.split('.').collect();
            if keys.iter().any(|k| k.is_empty()) { return Err(invalid("invalid field mask path")); }
            if p.match_indices('.').any(|(b, _)| paths.contains(&p[..b])) { continue; }
            if let Some(f) = keys.iter().try_fold(&val, |n, k| n.get(*k)) {
                let mut t = &mut out;
                for k in keys { t = &mut t[k]; }
                *t = f.clone();
            }
        }
        Ok(out)
    };
    turn_outcome(v: abi::TurnOutcome) -> Response<h::TurnOutcome> => {
        use {abi::TurnRouteFailureClass as F, h::RouteFailureClass as W};
        ok_with(|r| {
            let (output_text, output_body) = text(r, &v.output_text)?;
            r.message = h::TurnOutcome {
                session: v.session.to_string(), turn_id: v.turn_id.map(|id| id.to_string()), message_id: v.message_id.map(|i| i.to_string()),
                finish_reason: v.finish_reason.map_or(0, finish), output_text, output_body, error: v.error,
                route_outcomes: v.route_outcomes.into_iter().map(|o| h::RouteOutcome {
                    step: o.step, candidate_index: o.candidate_index, model: Some(model(&o.model)), reasoning: o.reasoning,
                    failure_class: match o.failure_class {
                        F::None => W::None, F::Transport => W::Transport, F::RateLimited => W::RateLimited, F::Server => W::Server,
                        F::UnknownModel => W::UnknownModel, F::Auth => W::Auth, F::Incompatible => W::Incompatible, F::Http => W::Http,
                        F::Decode => W::Decode, F::Internal => W::Internal, F::Aborted => W::Aborted, F::Cancelled => W::Cancelled,
                    } as i32,
                }).collect(),
            };
            Ok(())
        })
    };
    agent_desc(v: &p::bundle::PreparedAgent, fields: &HashSet<&str>) -> h::AgentDescriptor => {
        let inc = |f| fields.is_empty() || fields.contains(f);
        h::AgentDescriptor {
            name: v.id.0.clone(),
            description: inc("description").then(|| v.description.clone()).flatten(),
            model_policy: inc("model_policy").then(|| h::AgentModelPolicy { model: v.model_policy.model.clone(), category: v.model_policy.category.clone(), reasoning: v.model_policy.reasoning.clone() }),
            system: inc("system").then(|| v.prompt.clone()).flatten(),
            resources: inc("resources").then(|| h::ResourceView { allow: v.resource_view.allow.clone(), deny: v.resource_view.deny.clone(), aliases: v.resource_view.aliases.clone().into_iter().collect(), namespace: v.resource_view.namespace.clone() }),
            role: if inc("role") { (match v.role { p::bundle::AgentRole::Main => h::AgentRole::Main, p::bundle::AgentRole::Child => h::AgentRole::Child }) as i32 } else { 0 },
            color: inc("color").then(|| v.color.clone()).flatten(),
            prompt_source: inc("prompt_source").then(|| v.prompt_source.clone().map(String::into_bytes)).flatten(),
            prompt_digest: inc("prompt_digest").then(|| v.prompt_digest.clone()).flatten(),
            workdir: inc("workdir").then(|| v.workdir.clone().map(String::into_bytes)).flatten(),
            can_spawn: if inc("can_spawn") { v.can_spawn.iter().map(|a| a.0.clone()).collect() } else { vec![] },
            private: inc("private") && v.private,
            advertise: if inc("advertise") { v.advertise.clone() } else { vec![] },
            handoff: if inc("handoff") { (match v.handoff { p::bundle::HandoffPolicy::Model => h::HandoffPolicy::Model, p::bundle::HandoffPolicy::Deterministic => h::HandoffPolicy::Deterministic }) as i32 } else { 0 },
            hook_refs: if inc("hook_refs") { v.hook_refs.clone() } else { vec![] },
        }
    };
    model_call(req: &Request<h::ModelCall>) -> Result<abi::ModelCallRequest> => {
        let c = &req.message;
        Ok(abi::ModelCallRequest {
            model: c.model.as_ref().map(model_ref), system: c.system.clone(),
            messages: c.messages.iter().map(|m| decode_message(req, m)).collect::<Result<_>>()?,
            tools: c.tools.iter().map(|t| Ok(p::ToolSchema { name: t.name.clone().into(), description: t.description.clone(), input_schema: body(req, &t.input_schema)?, output_schema: decode_body(req, &t.output_schema)? })).collect::<Result<_>>()?,
            temperature: c.temperature, max_tokens: c.max_tokens,
            reasoning_effort: c.reasoning_effort.clone().or_else(|| c.model.as_ref()?.reasoning.clone()),
            json_schema: decode_body(req, &c.json_schema)?,
            purpose: (c.purpose != 0).then(|| decode_purpose(c.purpose)).transpose()?,
        })
    };
}

fn err(code: StatusCode, msg: &str) -> CallError {
    error(code, msg.into())
}
fn ok<T>(msg: T) -> Response<T> {
    Ok(Packet::new(msg))
}
fn ok_with<T: Default>(f: impl FnOnce(&mut Request<T>) -> Result<()>) -> Response<T> {
    let mut r = Packet::default();
    f(&mut r)?;
    Ok(r)
}
fn text<M>(pkt: &mut Request<M>, v: &str) -> Result<(String, Option<w::AttachmentRef>)> {
    if v.len() <= INLINE_TEXT_BYTES {
        return Ok((v.to_owned(), None));
    }
    Ok((
        String::new(),
        Some(pkt.attach(Attachment::Slab(Slab::new(MEDIA_TEXT, v.as_bytes().into())))?),
    ))
}
fn text_att<M>(pkt: &mut Request<M>, v: String) -> Result<w::AttachmentRef> {
    pkt.attach(Attachment::Slab(Slab::new(
        MEDIA_TEXT,
        v.into_bytes().into_boxed_slice(),
    )))
}
fn mask<'a>(
    m: Option<&'a w::FieldMask>,
    allowed: &[&str],
    defaults: &[&'a str],
) -> Result<HashSet<&'a str>> {
    let Some(m) = m.filter(|m| !m.paths.is_empty()) else {
        return Ok(defaults.iter().copied().collect());
    };
    if m.paths.iter().any(|p| !allowed.contains(&p.as_str())) {
        return Err(invalid("unknown field mask path"));
    }
    Ok(m.paths.iter().map(String::as_str).collect())
}
fn cursor(page: Option<&w::Page>, query: &impl Serialize) -> Result<(usize, usize, [u8; 32])> {
    use sha2::{Digest as _, Sha256};
    let key: [u8; 32] = Sha256::digest(
        serde_json::to_vec(query).map_err(|e| error(STATUS_INTERNAL, e.to_string()))?,
    )
    .into();
    let Some(p) = page else {
        return Ok((0, PAGE_ITEMS, key));
    };
    let off = match p.cursor.as_slice() {
        [] => 0,
        [tag @ .., a, b, c, d, e, f, g, h] if tag == key => {
            usize::try_from(u64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h]))
                .map_err(|_| invalid("invalid page cursor"))?
        }
        _ => {
            return Err(invalid(
                "page cursor belongs to a different query or revision",
            ));
        }
    };
    Ok((off, limit(p.limit), key))
}
fn fits_with<M: Serialize>(enc: u32, msg: &M, pb_len: usize, max: usize) -> Result<bool> {
    if enc == ENCODING_PROTOBUF {
        return Ok(pb_len <= max);
    }
    Ok(serde_json::to_vec(msg)
        .map_err(|e| error(STATUS_INTERNAL, e.to_string()))?
        .len()
        <= max)
}
fn fits<M: Serialize>(enc: u32, msg: &M, pb_len: usize) -> Result<bool> {
    fits_with(enc, msg, pb_len, HOST_MESSAGE_BYTES)
}
async fn frame<M: WireMessage>(call: &Incoming, pkt: Request<M>) -> Result<()> {
    let b = FrameBatch {
        items: std::num::NonZeroU64::MIN,
        packet: pkt,
    }
    .encode(call.options.encoding)?;
    call.send_frame(b.items.get(), bounded(b.packet)?)
        .await
        .map_err(Into::into)
}
async fn cancellable<T>(
    call: &Incoming,
    run: impl AsyncFnOnce(CancellationToken) -> std::result::Result<T, abi::HostError>,
) -> Result<T> {
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let fut = run(cancel.clone());
    tokio::pin!(fut);
    tokio::select! {
        res = &mut fut => res.he(),
        _ = call.cancelled() => { cancel.cancel(); let _ = fut.await; Err(STATUS_CANCELLED.into()) }
    }
}

pub fn event_kind(event: &p::Event) -> &'static str {
    macro_rules! ek { ($($v:ident => $s:literal),+ $(,)?) => { match event { $(p::Event::$v { .. } => $s,)+ } }; }
    ek! {
        SessionCreated => "session_created", InitialContextRecorded => "initial_context_recorded",
        InitialContextInvalidated => "initial_context_invalidated", SessionAgentModelOverrideSet => "session_agent_model_override_set",
        SessionPermissionModeSet => "session_permission_mode_set", SessionTitled => "session_titled",
        SessionMetadataSet => "session_metadata_set", SessionInstructionsSet => "session_instructions_set",
        InteractionStarterRecorded => "interaction_starter_recorded", SessionArchived => "session_archived",
        SessionUnarchived => "session_unarchived", SessionEphemeralSet => "session_ephemeral_set",
        SessionRootsSet => "session_roots_set",
        AgentSwitched => "agent_switched", ModelSwitched => "model_switched", CommandExecuted => "command_executed",
        MessageStarted => "message_started", TurnBindingRecorded => "turn_binding_recorded",
        UserPromptContextRecorded => "user_prompt_context_recorded", MessageFinished => "message_finished",
        PartDeleted => "part_deleted", StepStarted => "step_started", StepFinished => "step_finished",
        PermissionBatchDecided => "permission_batch_decided", PermissionGrantIssued => "permission_grant_issued",
        PermissionGrantBudgetChanged => "permission_grant_budget_changed", PermissionGrantRevoked => "permission_grant_revoked",
        TextStart => "text_start", TextDelta => "text_delta", TextReplace => "text_replace", TextEnd => "text_end",
        ReasoningStart => "reasoning_start", ReasoningDelta => "reasoning_delta", ReasoningEnd => "reasoning_end",
        ReasoningReplace => "reasoning_replace", ToolInputStart => "tool_input_start", ToolInputDelta => "tool_input_delta",
        ToolCallRequested => "tool_call_requested", ToolResult => "tool_result", ToolError => "tool_error",
        ToolPartUpdated => "tool_part_updated", ContextCompacted => "context_compacted", SessionForked => "session_forked",
        UsageRecorded => "usage_recorded", TodosUpdated => "todos_updated", FilesChanged => "files_changed",
        FilesObserved => "files_observed", JobStarted => "job_started", JobFinished => "job_finished", JobNotified => "job_notified", SessionReverted => "session_reverted", SessionUnreverted => "session_unreverted",
        Error => "error", Extension => "extension",
    }
}

/// Encode an envelope using worst-case `seq` and `ts_millis` lengths while
/// making the inline-vs-attachment decision using minimum `seq=0, ts=0` size.
/// This guarantees the resulting dry-run envelope is at least as large as the
/// actual post-commit `bounded_envelope` in both protobuf and protojson.
fn worst_case_bounded_envelope<M>(
    pkt: &mut Request<M>,
    event: &p::Event,
    encoding: u32,
) -> Result<w::Envelope> {
    let min_item = p::Envelope {
        seq: p::EventSeq(0),
        ts_millis: 0,
        event: event.clone(),
    };
    let cp = pkt.attachments.len();
    let min_res = encode_envelope(pkt, &min_item)?;
    let always_attaches = if encoding == ENCODING_PROTOBUF {
        min_res.encoded_len() > INLINE_TEXT_BYTES
    } else {
        min_res.encoded_len() > INLINE_TEXT_BYTES
            || serde_json::to_vec(&min_res)
                .map_err(|e| error(STATUS_INTERNAL, e.to_string()))?
                .len()
                > INLINE_TEXT_BYTES
    };
    pkt.attachments.truncate(cp);
    let max_item = p::Envelope {
        seq: p::EventSeq(u64::MAX),
        ts_millis: i64::MIN,
        event: event.clone(),
    };
    let mut res = encode_envelope(pkt, &max_item)?;
    if always_attaches {
        pkt.attachments.truncate(cp);
        res.event = Some(attached_event(pkt, event_kind(event), event)?);
    }
    Ok(res)
}

fn precheck_append_events_response(events: &[p::Event], encoding: u32) -> Result<()> {
    let mut dry = Packet::<h::AppendEventsResponse, Attachment>::default();
    for event in events {
        let w = worst_case_bounded_envelope(&mut dry, event, encoding)?;
        dry.message.envelopes.push(w);
    }
    if !fits_with(
        encoding,
        &dry.message,
        dry.message.encoded_len(),
        HOST_MESSAGE_BYTES,
    )? {
        return Err(err(
            STATUS_RESOURCE_EXHAUSTED,
            "append_events response would exceed channel limit",
        ));
    }
    Ok(())
}

fn precheck_append_batch_response(
    events: &[(SessionId, p::Event)],
    acquire: &[abi::BundleClaimRequest],
    encoding: u32,
) -> Result<()> {
    let mut dry = Packet::<h::AppendBatchResponse, Attachment>::default();
    for (_, event) in events {
        let w = worst_case_bounded_envelope(&mut dry, event, encoding)?;
        dry.message.envelopes.push(w);
    }
    for cl in acquire {
        let dummy = abi::BundleClaimLease {
            bundle: cl.bundle.clone(),
            resource_key: cl.resource_key.clone(),
            owner_id: cl.owner_id.clone(),
            epoch: u64::MAX,
            expires_at_millis: i64::MIN,
            metadata: cl.metadata.clone(),
        };
        let w = encode_lease(&mut dry, dummy)?;
        dry.message.acquired.push(w);
    }
    if !fits_with(
        encoding,
        &dry.message,
        dry.message.encoded_len(),
        BATCH_MESSAGE_BYTES,
    )? {
        return Err(err(
            STATUS_RESOURCE_EXHAUSTED,
            "append_batch response would exceed channel limit",
        ));
    }
    Ok(())
}

pub(in crate::tool_loader::v3) fn bounded_envelope<M>(
    pkt: &mut Request<M>,
    item: &p::Envelope,
    encoding: u32,
) -> Result<w::Envelope> {
    let cp = pkt.attachments.len();
    let mut res = encode_envelope(pkt, item)?;
    let over = if encoding == ENCODING_PROTOBUF {
        res.encoded_len() > INLINE_TEXT_BYTES
    } else {
        res.encoded_len() > INLINE_TEXT_BYTES
            || serde_json::to_vec(&res)
                .map_err(|e| error(STATUS_INTERNAL, e.to_string()))?
                .len()
                > INLINE_TEXT_BYTES
    };
    if over {
        pkt.attachments.truncate(cp);
        res.event = Some(attached_event(pkt, event_kind(&item.event), &item.event)?);
    }
    Ok(res)
}

macro_rules! wire_conv {
    ($($fn:ident<$M:ident>($($a:ident : $t:ty),*) -> $ret:ty => $body:expr);* $(;)?) => {
        $(fn $fn<$M>($($a: $t),*) -> $ret { $body })*
    };
}
const BUNDLE_FIELDS: &[&str] = &[
    "id",
    "version",
    "enabled",
    "publisher",
    "digest",
    "agents",
    "manifest",
];
const BUNDLE_DEFAULT: &[&str] = &["id", "version", "enabled", "publisher", "digest"];

wire_conv! {
    summary<M>(pkt: &mut Request<M>, v: abi::SessionSummaryMeta) -> Result<h::SessionSummary> => Ok(h::SessionSummary {
        session: v.session.to_string(), parent: v.parent.map(|i| i.to_string()), agent: v.agent.map(|a| a.0),
        model: v.model.as_ref().map(model), workdir: v.workdir.map(String::into_bytes), title: v.title,
        project: v.project.map(|i| i.to_string()), archived: v.archived, metadata: Some(json(pkt, &v.metadata)?), event_count: v.event_count,
    });
    decode_claim<M>(req: &Request<M>, c: &h::ClaimRequest) -> Result<abi::BundleClaimRequest> => Ok(abi::BundleClaimRequest {
        bundle: claim_ns(&c.bundle).into(), resource_key: c.resource_key.clone(), owner_id: c.owner_id.clone(), ttl_millis: c.ttl_millis, metadata: body(req, &c.metadata)?,
    });
    decode_lease<M>(req: &Request<M>, l: &h::ClaimLease) -> Result<abi::BundleClaimLease> => Ok(abi::BundleClaimLease {
        bundle: claim_ns(&l.bundle).into(), resource_key: l.resource_key.clone(), owner_id: l.owner_id.clone(), epoch: l.epoch, expires_at_millis: l.expires_at_millis, metadata: body(req, &l.metadata)?,
    });
    encode_lease<M>(out: &mut Request<M>, l: abi::BundleClaimLease) -> Result<h::ClaimLease> => Ok(h::ClaimLease {
        bundle: if l.bundle == SESSION_FENCE_CLAIMS { FENCE_NAMESPACE.into() } else { l.bundle },
        resource_key: l.resource_key, owner_id: l.owner_id, epoch: l.epoch, expires_at_millis: l.expires_at_millis, metadata: Some(json(out, &l.metadata)?),
    });
    encode_entry<M>(out: &mut Request<M>, e: abi::BundleStateEntry) -> Result<h::StateEntry> => Ok(h::StateEntry {
        key: Some(h::StateKey { bundle: e.bundle, scope: e.scope, key: e.key }), value: Some(json(out, &e.value)?), version: e.version, updated_at_millis: e.updated_at_millis,
    });
    tool_inv<M>(p: &mut Request<M>, t: abi::ModelToolCall) -> Result<w::ToolInvocation> => Ok(w::ToolInvocation {
        call_id: t.id.to_string(), tool: t.name.0, arguments: Some(json(p, &t.arguments)?),
    });
    bundle_desc<M>(r: &mut Request<M>, v: &p::bundle::Bundle, f: &HashSet<&str>) -> Result<h::BundleDescriptor> => {
        let id = v.identity();
        Ok(h::BundleDescriptor {
            id: id.id.clone(),
            version: if f.contains("version") { id.version.clone() } else { String::new() },
            publisher: if f.contains("publisher") { id.publisher.clone() } else { String::new() },
            digest: if f.contains("digest") { v.digest().into() } else { String::new() },
            enabled: f.contains("enabled"),
            manifest: f.contains("manifest").then(|| json(r, v)).transpose()?,
            agents: if f.contains("agents") { v.agents().iter().map(|a| agent_desc(a, &HashSet::new())).collect() } else { vec![] },
            ..Default::default()
        })
    };
    projected_msg<M>(pkt: &mut Request<M>, row: &p::MessageProjection, sel: &HashSet<&str>) -> Result<h::ProjectedMessage> => {
        use {p::PartProjection::*, w::message_part::Content as C};
        let mut parts = Vec::new();
        for part in &row.parts {
            let content = match part {
                Text { text: v, .. } if sel.contains("messages") || sel.contains("messages.text") => { let (i, b) = text(pkt, v)?; b.map_or(C::Text(i), C::TextBody) }
                Reasoning { text: v, reason, provider_data, .. } if sel.contains("messages.reasoning") => { let (text, text_body) = text(pkt, v)?; C::Reasoning(w::ReasoningPart { text, text_body, reason: reason.clone(), provider_data: provider_data.as_ref().map(|v| json(pkt, v)).transpose()? }) }
                Tool { call, name, state, .. } if sel.contains("messages") || sel.contains("messages.tools") || sel.contains("messages.tool_bodies") => C::Tool(w::ToolPart { call_id: call.to_string(), name: name.0.clone(), state: Some(tool_state(pkt, state, sel.contains("messages.tool_bodies"))?), ..Default::default() }),
                _ => continue,
            };
            parts.push(w::MessagePart { part_id: part.id().to_string(), content: Some(content) });
        }
        Ok(h::ProjectedMessage {
            message: Some(w::Message { message_id: row.id.to_string(), role: role(row.role), parts, agent: row.agent.as_ref().map(|a| a.0.clone()), model: row.model.as_ref().map(model), last_step_start: row.last_step_start.map(|o| o as u64), finish: row.finish.map_or(0, finish), tokens: row.tokens.map(usage), ..Default::default() }),
            created_millis: row.time_created, updated_millis: row.time_updated, config_generation: row.config_generation.map(|g| g.get()),
            finish_cause: row.cause.map_or(0, cause), folded_parts: row.folded_parts as u64,
            cost: (!row.cost.is_empty()).then_some(h::RecordedCost { amount: row.cost.amount, partial: row.cost.partial }), ..Default::default()
        })
    };
}

impl Services {
    async fn check_session_creation(
        &self,
        event: &p::Event,
        created: &mut HashSet<SessionId>,
    ) -> Result<()> {
        if let p::Event::SessionCreated { session, .. } = event
            && (!created.insert(*session) || self.host.session_exists(*session).await.he()?)
        {
            return Err(error(
                STATUS_PERMISSION_DENIED,
                format!("duplicate SessionCreated for session {session}"),
            ));
        }
        Ok(())
    }

    fn own(&self, bundle: &str, op: &str) -> Result<()> {
        if bundle == self.bundle {
            return Ok(());
        }
        Err(host_error(abi::HostError::PermissionDenied(format!(
            "bundle `{}` cannot perform `{op}` in namespace `{bundle}`",
            self.bundle
        ))))
    }
    fn check_claim_ns(&self, bundle: &str, meta: &Value) -> Result<()> {
        let ok = if bundle == SESSION_FENCE_CLAIMS {
            meta.get("holder").and_then(Value::as_str) == Some(&self.bundle)
        } else {
            bundle == self.bundle
        };
        if !ok {
            return Err(error(
                STATUS_PERMISSION_DENIED,
                format!("bundle {} cannot mutate claims in {bundle}", self.bundle),
            ));
        }
        Ok(())
    }
    fn check_claim_req(&self, r: &abi::BundleClaimRequest) -> Result<()> {
        self.check_claim_ns(&r.bundle, &r.metadata)?;
        if r.bundle == SESSION_FENCE_CLAIMS {
            let _: SessionId = parse(&r.resource_key)?;
            let _: p::OwnerRunId = decode_owner(&r.owner_id)?;
        }
        Ok(())
    }
    async fn stored_holder(&self, key: &str) -> Result<abi::BundleClaimLease> {
        let lease = self
            .host
            .read_claim(SESSION_FENCE_CLAIMS, key)
            .await
            .he()?
            .ok_or_else(|| {
                err(
                    STATUS_FAILED_PRECONDITION,
                    "session fence is no longer active",
                )
            })?;
        self.check_claim_ns(&lease.bundle, &lease.metadata)?;
        Ok(lease)
    }
    async fn check_claim_lease(&self, l: &abi::BundleClaimLease) -> Result<()> {
        self.check_claim_ns(&l.bundle, &l.metadata)?;
        if l.bundle == SESSION_FENCE_CLAIMS {
            self.stored_holder(&l.resource_key).await?;
        }
        Ok(())
    }
    async fn fence(&self, fence: Option<&w::SessionFence>) -> Result<Option<ActorClaim>> {
        let Some(f) = fence else {
            return Ok(None);
        };
        if f.holder_bundle != self.bundle {
            return Err(err(
                STATUS_PERMISSION_DENIED,
                "session fence holder does not match the caller",
            ));
        }
        let actor_id: SessionId = parse(if f.actor.is_empty() {
            &f.session
        } else {
            &f.actor
        })?;
        if !f.session.is_empty() && parse::<SessionId>(&f.session)? != actor_id {
            return Err(invalid("fence session and actor differ"));
        }
        let live = self.stored_holder(&actor_id.to_string()).await?;
        let owner_run_id = decode_owner(&f.owner_run_id)?;
        if live.epoch != f.epoch || live.owner_id != owner_run_id.as_uuid().to_string() {
            return Err(err(STATUS_FAILED_PRECONDITION, "stale session fence"));
        }
        Ok(Some(ActorClaim {
            actor_id,
            epoch: ActorEpoch::from_storage(f.epoch),
            owner_run_id,
        }))
    }
    fn consume_prepared(&self, call: &Incoming, grants: &[(u64, p::Event)]) -> Result<()> {
        if grants.is_empty() {
            return Ok(());
        }
        let _lock = super::rpc::lock(&self.prepared_commit);
        let mut used = HashSet::new();
        for (id, ev) in grants {
            let valid = used.insert(*id)
                && call
                    .host_handle(*id)
                    .and_then(|o| o.downcast::<Prepared>().ok())
                    .is_some_and(|p| p.0 == *ev);
            if !valid {
                return Err(err(
                    STATUS_PERMISSION_DENIED,
                    "invalid, spent or mismatched prepared event capability",
                ));
            }
        }
        for id in used {
            call.remove_host_handle(id);
        }
        Ok(())
    }
    async fn turn_req(
        &self,
        i: &h::TurnStartInput,
        metadata: Option<Value>,
    ) -> Result<abi::TurnStartRequest> {
        let session = parse(&i.session)?;
        let actor_claim = self.fence(i.actor_claim.as_ref()).await?;
        if actor_claim.is_some_and(|c| c.actor_id != session) {
            return Err(invalid("fence belongs to a different turn session"));
        }
        let start = match h::TurnStart::try_from(i.start) {
            Ok(h::TurnStart::Always | h::TurnStart::Unspecified) => abi::TurnStart::Always,
            Ok(h::TurnStart::IfIdle) => abi::TurnStart::IfIdle,
            _ => return Err(invalid("invalid turn start mode")),
        };
        Ok(abi::TurnStartRequest {
            session,
            actor_claim,
            prompt: i.prompt.clone(),
            agent: i.agent.clone().map(Into::into),
            model: i.model.as_ref().map(model_ref),
            system_override: i.system_override.clone(),
            metadata,
            guidance: i.guidance.clone(),
            route: i.route.as_ref().map(decode_route).transpose()?,
            start,
        })
    }
}

struct Admission {
    call: Incoming,
    request: bundle::AdmitRequest,
    session: SessionId,
}
impl abi::TurnAdmission for Admission {
    fn admit(
        &self,
        turn_id: Option<TurnId>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, std::result::Result<Option<MessageId>, abi::HostError>> {
        Box::pin(async move {
            let res: Result<_> = async {
                if cancel.is_cancelled() {
                    return Err(STATUS_CANCELLED.into());
                }
                let peer = self.call.peer(admission::ID, self.request.handle)?;
                let request = bundle::AdmitRequest {
                    turn_id: turn_id.map(|id| id.to_string()),
                    ..self.request.clone()
                };
                let (out, run) = peer.invoke(admission::ADMIT, self.call.options, Packet::new(request), Some(self.session))?;
                let id = run.id();
                let rep = tokio::select! { r = run.wait() => r, _ = cancel.cancelled() => { out.cancel(id); return Err(STATUS_CANCELLED.into()); } };
                bounded(Result::<Encoded<Attachment>>::from(rep)?)?.decode::<bundle::AdmitResponse>(self.call.options.encoding)?.message.message_id.as_deref().map(parse).transpose()
            }.await;
            res.map_err(|e| match e.code {
                STATUS_CANCELLED => abi::HostError::Cancelled,
                STATUS_INVALID_ARGUMENT => abi::HostError::InvalidInput(e.to_string()),
                STATUS_ABORTED => abi::HostError::Conflict(e.to_string()),
                STATUS_PERMISSION_DENIED => abi::HostError::PermissionDenied(e.to_string()),
                _ => abi::HostError::Unavailable(e.to_string()),
            })
        })
    }
}

impl Incoming {
    fn commit_receipt(
        &self,
        receipt_id: u64,
        staging_token: u64,
    ) -> Result<Box<dyn FnOnce() + Send>> {
        let peer = self.peer(commit_observer::ID, receipt_id)?.clone();
        let opts = CallOptions {
            context_token: 0,
            ..self.options
        };
        Ok(Box::new(move || {
            let req = Packet::new(bundle::CommitNotice {
                receipt_id,
                staging_token,
            });
            match peer.invoke(commit_observer::COMMITTED, opts, req, None) {
                Ok((_, run)) => {
                    peer.runtime.spawn(async move {
                        let r = run.wait().await;
                        if r.code != STATUS_OK {
                            tracing::warn!(receipt_id, status = r.code, "commit observer failed");
                        }
                    });
                }
                Err(err) => tracing::warn!(receipt_id, %err, "commit observer unavailable"),
            }
        }))
    }
}

struct Filter {
    sessions: HashSet<SessionId>,
    kinds: HashSet<String>,
    owners: HashSet<String>,
}
impl Filter {
    fn matches(&self, e: &p::Envelope) -> bool {
        (self.sessions.is_empty()
            || e.event
                .session()
                .is_some_and(|i| self.sessions.contains(&i)))
            && (self.kinds.is_empty() || self.kinds.contains(event_kind(&e.event)))
            && (self.owners.is_empty()
                || matches!(&e.event, p::Event::Extension { bundle, .. } if self.owners.contains(bundle)))
    }
}
struct Observations {
    receiver: Receiver<p::Envelope>,
    filter: Arc<Filter>,
    replay: Option<(SessionId, u64)>,
    catching_up: bool,
    delivery: u32,
    host: Arc<dyn abi::HostRuntime>,
}
impl Observations {
    async fn next(&mut self) -> Result<Vec<p::Envelope>> {
        let mut out = Vec::new();
        if self.catching_up
            && let Some((sess, mut cur)) = self.replay
        {
            loop {
                let entries = self
                    .host
                    .read_events(sess, Some(p::EventSeq(cur)), Some(PAGE_ITEMS))
                    .await
                    .he()?;
                self.catching_up = entries.len() == PAGE_ITEMS;
                if let Some(last) = entries.last() {
                    cur = last.seq.0;
                    self.replay = Some((sess, cur));
                }
                out.extend(entries.into_iter().filter(|e| self.filter.matches(e)));
                if !out.is_empty() {
                    return Ok(out);
                }
                if !self.catching_up {
                    break;
                }
            }
        }
        loop {
            let ev = if out.is_empty() {
                self.receiver.recv().await
            } else {
                match self.receiver.try_recv() {
                    Ok(e) => Ok(e),
                    Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => {
                        Err(RecvError::Lagged(n))
                    }
                    Err(_) => break,
                }
            };
            match ev {
                Ok(e) if self.filter.matches(&e) => {
                    if let Some((sess, cur)) = self.replay.as_mut()
                        && e.seq.0 != 0
                        && e.event.session() == Some(*sess)
                    {
                        if e.seq.0 <= *cur {
                            continue;
                        }
                        *cur = e.seq.0;
                    }
                    out.push(e);
                    if out.len() == PAGE_ITEMS {
                        break;
                    }
                }
                Ok(_) => {}
                Err(RecvError::Closed) => break,
                Err(RecvError::Lagged(_)) if self.delivery == DELIVERY_DROPPABLE => {}
                Err(RecvError::Lagged(_)) => {
                    return Err(err(
                        STATUS_DATA_LOSS,
                        "event stream lagged; resume from the last durable sequence",
                    ));
                }
            }
        }
        Ok(out)
    }
    async fn pump(&mut self, conduit: &super::Conduit, enc: u32) -> Result<()> {
        let (mut sessions, mut keys, mut batch) = (HashMap::new(), HashMap::new(), VecDeque::new());
        loop {
            let evs = self.next().await?;
            if evs.is_empty() {
                return Ok(());
            }
            for ev in evs {
                let (ns, nk) = (sessions.len() as u64 + 1, keys.len() as u64 + 1);
                let session_id = *sessions.entry(ev.event.session()).or_insert(ns);
                let conflation_key = *keys.entry(event_kind(&ev.event)).or_insert(nk);
                let Packet {
                    message,
                    attachments,
                } = ok_with(|r: &mut Request<stream::ObserverEvent>| {
                    r.message.envelope = Some(bounded_envelope(r, &ev, enc)?);
                    Ok(())
                })?;
                let atts = attachments
                    .into_iter()
                    .map(|a| {
                        let (media, data) = match a {
                            Attachment::Bytes { media, data } => (media, data),
                            Attachment::Slab(s) => (s.media(), s.bytes().to_vec()),
                        };
                        stream::ObserverAttachment { media, data }
                    })
                    .collect();
                let rec = Packet::<_, ()>::new(stream::ObserverRecord {
                    event: Some(message),
                    attachments: atts,
                })
                .encode(enc)?
                .message;
                if rec.len() + size_of::<ConduitRecordHeader>()
                    > conduit.config().session_byte_cap as usize
                {
                    if self.delivery == DELIVERY_DROPPABLE {
                        continue;
                    }
                    return Err(err(
                        STATUS_RESOURCE_EXHAUSTED,
                        "event exceeds conduit record capacity",
                    ));
                }
                let header = ConduitRecordHeader {
                    kind: CONDUIT_RECORD_DATA,
                    session_id,
                    seq: ev.seq.0,
                    conflation_key,
                    header_size: size_of::<ConduitRecordHeader>() as u32,
                    flags: 0,
                    stream_id: 0,
                    slab_id: 0,
                    slab_offset: 0,
                    payload_len: rec.len(),
                };
                batch.push_back(super::ConduitItem {
                    header,
                    payload: Some(Slab::new(MEDIA_OPAQUE, rec.into_boxed_slice())),
                });
            }
            while let Some(item) = batch.front() {
                if self.delivery != DELIVERY_DROPPABLE {
                    conduit.wait_writable(item).await?;
                }
                let (st, _) = conduit.push_batch(&mut batch);
                if st != STATUS_OK && st != STATUS_TRY_AGAIN {
                    return Err(st.into());
                }
            }
        }
    }
}

impl ToolScope {
    pub(in crate::tool_loader::v3) fn active(
        &self,
    ) -> Result<tokio_util::task::task_tracker::TaskTrackerToken> {
        let tok = self.reverse_calls.token();
        self.check_active()?;
        Ok(tok)
    }
    fn check_active(&self) -> Result<()> {
        if self.expired.is_cancelled() || self.ctx.cancel.is_cancelled() {
            Err(STATUS_CANCELLED.into())
        } else {
            Ok(())
        }
    }
    async fn interruptible<T>(&self, call: &Incoming, fut: impl Future<Output = T>) -> Result<T> {
        tokio::select! {
            biased;
            () = self.expired.cancelled() => Err(STATUS_CANCELLED.into()),
            () = self.ctx.cancel.cancelled() => Err(STATUS_CANCELLED.into()),
            () = call.cancelled() => Err(STATUS_CANCELLED.into()),
            res = fut => Ok(res),
        }
    }
    async fn perm(&self, call: &Incoming, act: Action, res: Resource) -> Result<()> {
        self.interruptible(call, self.ctx.permission.assert(act, res))
            .await?
            .map_err(perm_err)
    }
    async fn authorize_path(&self, call: &Incoming, p: &Path, action: Action) -> Result<()> {
        let ws = ProjectScope::for_ctx(&self.ctx);
        self.interruptible(
            call,
            ws.authorize(&self.ctx.permission, p, |w| w.outside_dir_pattern(p)),
        )
        .await?
        .map_err(perm_err)?;
        self.perm(
            call,
            action,
            Resource::Path(p.to_string_lossy().into_owned()),
        )
        .await
    }
    async fn extend_targets(
        &self,
        call: &Incoming,
        targets: Vec<String>,
        write: bool,
    ) -> Result<()> {
        let ext = self.extend.as_ref().ok_or(STATUS_FAILED_PRECONDITION)?;
        self.interruptible(call, ext(targets, write))
            .await?
            .map_err(|e| match e {
                ToolError::Cancelled => STATUS_CANCELLED.into(),
                _ => error(STATUS_FAILED_PRECONDITION, e.to_string()),
            })
    }
    async fn maybe_extend(&self, call: &Incoming, target: String, write: bool) -> Result<()> {
        if self.extend.is_some() {
            self.extend_targets(call, vec![target], write).await?;
        }
        Ok(())
    }
    async fn nested<M, O>(
        &self,
        call: &Incoming,
        req: &mut Request<M>,
        input: w::ToolInvocation,
        reply: &mut Request<O>,
    ) -> Result<w::ToolResult> {
        if !self
            .ctx
            .nested
            .list()
            .iter()
            .any(|s| s.name.as_str() == input.tool)
        {
            return Err(err(
                STATUS_PERMISSION_DENIED,
                "nested tool is outside the calling view",
            ));
        }
        super::rpc::lock(&self.permit).take();
        let args = body(req, &input.arguments)?;
        let out = self
            .interruptible(call, self.ctx.nested.call(&input.tool, args))
            .await?;
        Ok(w::ToolResult {
            outcome: Some(match out {
                Ok(v) => w::tool_result::Outcome::Output(json(reply, &v)?),
                Err(e) => {
                    let code = match e {
                        ToolError::Cancelled => STATUS_CANCELLED,
                        ToolError::Input(_) => STATUS_INVALID_ARGUMENT,
                        ToolError::Permission(_) => STATUS_PERMISSION_DENIED,
                        ToolError::Overloaded(_) => STATUS_RESOURCE_EXHAUSTED,
                        _ => STATUS_INTERNAL,
                    };
                    w::tool_result::Outcome::Error(w::OperationError {
                        code,
                        message: e.to_string(),
                        detail: None,
                    })
                }
            }),
            ..Default::default()
        })
    }
}

macro_rules! effect_arms {
    ($call:ident, $scope:ident, $req:ident, $reply:ident, $ctx:ident, $eff:expr; $($pat:pat => $arm:expr),* $(,)?) => {{
        use h::{effect_completion::Outcome as O, tool_effect::Effect as E};
        Ok(match required($eff, "tool effect")? { $($pat => $arm),* })
    }};
}

async fn apply_effect(
    call: &Incoming,
    scope: &ToolScope,
    req: &mut Request<h::ApplyEffectsRequest>,
    reply: &mut Request<h::ApplyEffectsResponse>,
    effect: Option<h::tool_effect::Effect>,
) -> Result<h::effect_completion::Outcome> {
    let ctx = &scope.ctx;
    effect_arms! { call, scope, req, reply, ctx, effect;
        E::Permission(i) => {
            let (act, res) = (Action::custom(required(i.action, "permission action")?.name), decode_perm_res(i.resource)?);
            let out = if i.interactive { scope.interruptible(call, ctx.permission.assert(act, res)).await? } else { ctx.permission.check_non_interactive(act, &res, None).await };
            let (dec, feedback) = match out {
                Ok(()) => (w::PermissionDecision::AllowOnce, None),
                Err(crate::tool::PermissionError::Denied { feedback, .. }) => (w::PermissionDecision::Reject, feedback),
                Err(e) => return Err(perm_err(e)),
            };
            O::Permission(w::PermissionOutcome { decision: dec as i32, feedback, expires_after: None })
        },
        E::ReserveTargets(i) => {
            if scope.extend.is_none() { return Err(STATUS_FAILED_PRECONDITION.into()); }
            if i.targets.is_empty() { return Err(invalid("reservation requires targets")); }
            let act = if i.write { Action::Edit } else { Action::Read };
            let mut canon = Vec::with_capacity(i.targets.len());
            for t in i.targets {
                let t = if t.contains("://") {
                    scope.perm(call, act.clone(), Resource::Path(t.clone())).await?;
                    t
                } else {
                    let f = crate::tool::project_scope::resolve_path(&crate::tool::path::resolve_file(&ctx.workdir, &t)).map_err(|e| invalid(format!("{e:?}")))?;
                    scope.authorize_path(call, &f, act.clone()).await?;
                    f.into_os_string().into_string().map_err(|_| invalid("target path must be UTF-8"))?
                };
                canon.push(t);
            }
            scope.extend_targets(call, canon.clone(), i.write).await?;
            O::TargetsReserved(h::ReservedTargets { targets: canon })
        },
        E::ReserveFiles(i) => {
            let reserve = scope.reserve.as_ref().ok_or(STATUS_FAILED_PRECONDITION)?;
            if i.paths.is_empty() { return Err(invalid("reservation requires paths")); }
            let (mut res, mut sec) = (Reservation { paths: vec![], guards: vec![] }, vec![]);
            for raw in i.paths {
                let p = ctx.workdir.join(path(raw));
                let canon = crate::tool::project_scope::resolve_path(&p).map_err(|_| invalid(format!("unresolvable reservation path {}", p.display())))?;
                let guard = reserve(&canon);
                if guard.is_none() && scope.extend.is_none() { return Err(err(STATUS_PERMISSION_DENIED, "path is outside the tool's write reservation")); }
                scope.authorize_path(call, &canon, Action::Edit).await?;
                if let Some(g) = guard { res.guards.push(g); } else { sec.push(canon.to_str().ok_or_else(|| invalid("target path must be UTF-8"))?.to_owned()); }
                res.paths.push(canon);
            }
            if !sec.is_empty() { scope.extend_targets(call, sec, true).await?; }
            let mut held = scope.effects.lock().await;
            scope.check_active()?;
            held.next += 1;
            let (tok, paths) = (held.next, res.paths.iter().map(|p| path_bytes(p)).collect());
            held.held.insert(tok, res);
            O::Reservation(h::FileReservation { token: tok, paths })
        },
        E::ReleaseReservation(tok) => {
            let mut held = scope.effects.lock().await;
            scope.check_active()?;
            held.held.remove(&tok).ok_or(STATUS_NOT_FOUND)?;
            O::Released(w::Empty {})
        },
        E::PostWrite(i) => {
            let canon = tokio::fs::canonicalize(ctx.workdir.join(path(i.path))).await.map_err(|e| error(STATUS_NOT_FOUND, e.to_string()))?;
            let held = scope.effects.lock().await;
            scope.check_active()?;
            if !held.held.get(&i.reservation_token).ok_or(STATUS_FAILED_PRECONDITION)?.paths.contains(&canon) { return Err(err(STATUS_PERMISSION_DENIED, "path is outside this reservation")); }
            if !tokio::fs::metadata(&canon).await.is_ok_and(|m| m.is_file()) { return Err(invalid("post-write requires a regular file")); }
            let plane = ctx.post_write.as_ref().ok_or(STATUS_UNAVAILABLE)?;
            let out = crate::tool::tool_host::with_post_write_cancel(&ctx.cancel, plane.normalize(&ctx.workdir, &canon)).await;
            O::PostWrite(h::PostWriteOutcome { modified: out.modified, warnings: out.warnings })
        },
        E::CallNested(i) => O::Nested(scope.nested(call, req, i, reply).await?),
        E::Ask(i) => {
            let qs = i.questions.into_iter().map(|q| {
                let kind = if q.options.is_empty() { QuestionKind::FreeText { default: q.default_text } }
                else { QuestionKind::Select { options: q.options.iter().map(|o| o.label.clone()).collect(), allow_custom: q.allow_custom.unwrap_or(false) } };
                QuestionPrompt::new(QuestionInfo { question: q.question, header: q.header, multiple: q.multiple, custom: q.allow_custom, options: q.options.into_iter().map(|o| QuestionOption { label: o.label, description: o.description }).collect() }, kind)
            }).collect();
            let ans = scope.interruptible(call, ctx.interaction.ask_many(qs)).await?.map_err(|e| error(STATUS_UNAVAILABLE, e.to_string()))?;
            use h::question_answer::Answer as A;
            O::Answers(h::Answers { answers: ans.into_iter().map(|a| h::QuestionAnswer { answer: Some(match a {
                QuestionAnswer::Selected(i) => A::Selected(h::SelectedOptions { indices: vec![i as u32] }),
                QuestionAnswer::SelectedMany(v) => A::Selected(h::SelectedOptions { indices: v.into_iter().map(|i| i as u32).collect() }),
                QuestionAnswer::FreeText(t) => A::FreeText(t), QuestionAnswer::Cancelled => A::Cancelled(w::Empty {}),
            }) }).collect() })
        },
        E::ReadUri(uri) => {
            scope.perm(call, Action::Read, Resource::Path(uri.clone())).await?;
            scope.maybe_extend(call, uri.clone(), false).await?;
            let c = scope.interruptible(call, ctx.handles().resolve_uri(ctx.session, &uri)).await?.map_err(|e| error(STATUS_NOT_FOUND, e.to_string()))?;
            O::UriContent(h::UriContent { body: Some(text_att(reply, c.body)?), media_type: c.media_type, metadata: c.metadata.as_ref().map(|v| json(reply, v)).transpose()? })
        },
        E::WriteUri(i) => {
            let (media, data) = attachment(req, &required(i.content, "URI content")?)?;
            if media != MEDIA_TEXT { return Err(invalid("expected a UTF-8 text attachment")); }
            let content = std::str::from_utf8(data).map_err(|e| invalid(e.to_string()))?.to_owned();
            scope.perm(call, Action::Edit, Resource::Path(i.uri.clone())).await?;
            scope.maybe_extend(call, i.uri.clone(), true).await?;
            let val = match scope.interruptible(call, ctx.handles().write_uri(ctx.session, &i.uri, &content)).await?.map_err(|e| error(STATUS_FAILED_PRECONDITION, e.to_string()))? {
                crate::tool::handle::WriteHandleOutcome::Handled(v) => v,
                crate::tool::handle::WriteHandleOutcome::LocalPath(p) => {
                    scope.authorize_path(call, &p, Action::Edit).await?;
                    scope.maybe_extend(call, p.to_str().ok_or_else(|| invalid("target path must be UTF-8"))?.to_owned(), true).await?;
                    let parent = p.parent().ok_or_else(|| invalid("missing parent directory for local URI"))?;
                    tokio::fs::create_dir_all(parent).await.map_err(|e| error(STATUS_INTERNAL, e.to_string()))?;
                    tokio::fs::write(p, &content).await.map_err(|e| error(STATUS_INTERNAL, e.to_string()))?;
                    serde_json::json!({"ok": true, "bytes": content.len()})
                }
            };
            O::UriResult(json(reply, &val)?)
        },
    }
}

macro_rules! rpc_impl {
    (tool { $($m:ident ($c:ident, $scope:ident, $r:ident: $in:ty) -> $out:ty => $body:expr),* $(,)? }) => {
        impl tool_host::Handler<Incoming, Attachment> for Services {
            $(async fn $m(&self, $c: &Incoming, mut $r: Request<$in>) -> Response<$out> {
                let _ = &mut $r;
                let $scope = $c.tool_scope()?;
                let _active = $scope.active()?;
                #[allow(dead_code)]
                fn ok_with(f: impl FnOnce(&mut Request<$out>) -> Result<()>) -> Response<$out> {
                    let mut out = Packet::<$out, _>::default();
                    f(&mut out)?;
                    Ok(out)
                }
                $body
            })*
        }
    };
    ($svc:ident { $($m:ident ($s:ident, $c:ident, $r:ident: $in:ty) -> $out:ty => $body:expr),* $(,)? }) => {
        impl $svc::Handler<Incoming, Attachment> for Services {
            $(async fn $m(&$s, $c: &Incoming, mut $r: Request<$in>) -> Response<$out> {
                let _ = &mut $r;
                #[allow(dead_code)]
                fn ok_with(f: impl FnOnce(&mut Request<$out>) -> Result<()>) -> Response<$out> {
                    let mut out = Packet::<$out, _>::default();
                    f(&mut out)?;
                    Ok(out)
                }
                $body
            })*
        }
    };
}

impl busy_leases::Handler<Incoming, Attachment> for Services {}

rpc_impl! { session_store {
    session_exists(self, _c, r: w::SessionRef) -> h::SessionExistsResponse => ok(h::SessionExistsResponse { exists: self.host.session_exists(parse(&r.message.session)?).await.he()? }),
    read_events(self, c, r: h::ReadEventsRequest) -> h::ReadEventsResponse => {
        let (sess, rng) = (parse(&r.message.session)?, r.message.range.unwrap_or_default());
        let (max, after, through) = (limit(rng.limit), rng.after.unwrap_or_default(), rng.through.unwrap_or(u64::MAX));
        let mut resp = Packet::<h::ReadEventsResponse, _>::default();
        if after >= through { return Ok(resp); }
        let entries = self.host.read_events(sess, Some(p::EventSeq(after)), Some(max + 1)).await.he()?;
        for item in entries.iter().take_while(|e| e.seq.0 <= through) {
            if resp.message.envelopes.len() == max { resp.message.next_after = resp.message.envelopes.last().map(|e| e.seq); break; }
            let cp = resp.attachments.len();
            let wire = bounded_envelope(&mut resp, item, c.options.encoding)?;
            resp.message.envelopes.push(wire);
            resp.message.next_after = Some(item.seq.0);
            if !fits(c.options.encoding, &resp.message, resp.message.encoded_len())? {
                resp.attachments.truncate(cp); resp.message.envelopes.pop();
                resp.message.next_after = resp.message.envelopes.last().map(|e| e.seq);
                return Ok(resp);
            }
            resp.message.next_after = None;
        }
        Ok(resp)
    },
    append_events(self, c, r: h::AppendEventsRequest) -> h::AppendEventsResponse => {
        let (sess, fence) = (parse(&r.message.session)?, self.fence(r.message.fence.as_ref()).await?);
        check_writes(r.message.events.len())?;
        let evs: Vec<_> = r.message.events.iter().cloned().map(|e| decode_v3_event(&r, sess, e)).collect::<Result<_>>()?;
        let mut created = HashSet::new();
        for e in &evs {
            if let p::Event::Extension { bundle, .. } = e { self.own(bundle, "append_events")?; }
            self.check_session_creation(e, &mut created).await?;
        }
        precheck_append_events_response(&evs, c.options.encoding)?;
        let res = self.host.append_events(sess, fence, evs).await.he()?;
        ok_with(|out| { for e in &res { let w = bounded_envelope(out, e, c.options.encoding)?; out.message.envelopes.push(w); } Ok(()) })
    },
    append_extension_event(self, c, r: h::AppendExtensionEventRequest) -> h::AppendExtensionEventResponse => {
        let m = &r.message;
        self.own(&m.bundle, "append_extension_event")?;
        let (sess, payload) = (parse(&m.session)?, body(&r, &m.payload)?);
        // A tool can echo the calling turn's fence even when another bundle owns the
        // session lease. Storage still checks the actor claim atomically on append.
        let (fence, _active) = if m.fence.is_some() && let Ok(scope) = c.tool_scope()
            && scope.ctx.session == Some(sess) && scope.metadata.fence == m.fence
        {
            (scope.ctx.operation.actor_claim(), Some(scope.active()?))
        } else {
            (self.fence(m.fence.as_ref()).await?, None)
        };
        let entry = self.host.append_extension_event(sess, &m.bundle, &m.kind, payload, fence).await.he()?;
        ok_with(|out| { out.message.envelope = Some(bounded_envelope(out, &entry, c.options.encoding)?); Ok(()) })
    },
    read_projection(self, c, r: h::ReadProjectionRequest) -> h::ReadProjectionResponse => {
        let h::ReadProjectionRequest { session, field_mask, range, page, observe_bundles } = r.message;
        let sel = mask(field_mask.as_ref(), &["session","last_seq","through_seq","revision","extensions","messages","messages.text","messages.tools","messages.tool_bodies","messages.reasoning"], &["session","last_seq"])?;
        let proj = self.host.read_projection(parse(&session)?).await.he()?;
        let v = &proj.session;
        let mut reply = Packet::<h::ReadProjectionResponse, _>::default();
        let mut out = h::ProjectionView { revision: proj.last_seq, through_seq: proj.last_seq, ..Default::default() };
        if sel.contains("session") {
            out.cost = (!v.cost.is_empty()).then_some(h::RecordedCost { amount: v.cost.amount, partial: v.cost.partial });
            out.session = v.id.map(|id| summary(&mut reply, abi::SessionSummaryMeta { session: id, parent: v.parent, agent: v.agent.clone(), model: v.model.clone(), workdir: v.workdir.clone(), title: v.title.clone(), project: v.project, archived: v.is_archived(), metadata: v.metadata.clone().unwrap_or(Value::Null), event_count: proj.last_seq })).transpose()?;
            (out.session_kind, out.ephemeral, out.permission_mode) = (session_kind(v.kind), v.ephemeral, v.permission_mode.as_deref().map(|m| crate::engine::permission_mode::SessionPermissionMode::from_recorded(m).as_wire()));
        }
        if sel.contains("extensions") {
            let mut obs: HashSet<_> = observe_bundles.iter().map(String::as_str).collect();
            obs.insert(&self.bundle);
            if obs.len() > PAGE_ITEMS { return Err(invalid("too many observed bundle namespaces")); }
            for (b, val) in &proj.extensions { if obs.contains(b.as_str()) { out.extensions.push(h::ExtensionState { bundle: b.clone(), value: Some(json(&mut reply, val)?) }); } }
        }
        if sel.iter().any(|p| *p == "messages" || p.starts_with("messages.")) {
            let (rng, rows) = (range.unwrap_or_default(), &v.messages);
            let idx = |id: &str| { let id = parse(id)?; rows.iter().position(|r| r.id == id).ok_or_else(|| invalid("message range endpoint not found")) };
            let mut start = rng.after_message_id.as_deref().map(idx).transpose()?.map_or(0, |i| i + 1);
            let end = rng.before_message_id.as_deref().map(idx).transpose()?.unwrap_or(rows.len());
            if start > end { return Err(invalid("reversed message range")); }
            if rng.tail != 0 {
                if rng.limit != 0 || rng.before_message_id.is_some() || rng.after_message_id.is_some() || page.as_ref().is_some_and(|p| p.limit != 0) {
                    return Err(invalid("tail requires an otherwise unbounded range"));
                }
                start = end.saturating_sub(rng.tail as usize);
            }
            let (off, max, key) = cursor(page.as_ref(), &(&self.bundle, &session, proj.last_seq, &field_mask, &rng, &observe_bundles))?;
            let mut next = start.saturating_add(off);
            if next > end { return Err(invalid("cursor past message range")); }
            let stop = end.min(next.saturating_add(max.min(limit(rng.limit))));
            while next < stop {
                let cp = reply.attachments.len();
                let mut pm = projected_msg(&mut reply, &rows[next], &sel)?;
                if pm.message.as_ref().is_some_and(|m| m.encoded_len() > HOST_MESSAGE_BYTES / 8) && let Some(msg) = pm.message.take() {
                    let enc = Packet::<_, Attachment>::new(msg).encode(c.options.encoding)?.message;
                    let media = if c.options.encoding == ENCODING_PROTOJSON { MEDIA_JSON } else { MEDIA_OPAQUE };
                    pm.message_body = Some(reply.attach(Attachment::Slab(Slab::new(media, enc.into_boxed_slice())))?);
                }
                out.messages.push(pm);
                out.next_cursor = next_cursor(key, next + 1 - start, end - start);
                reply.message.projection = Some(out);
                let ok_fit = fits(c.options.encoding, &reply.message, reply.message.encoded_len())?;
                out = reply.message.projection.take().unwrap_or_else(|| unreachable!("assembled projection"));
                if !ok_fit {
                    out.messages.pop(); reply.attachments.truncate(cp);
                    if out.messages.is_empty() { return Err(err(STATUS_RESOURCE_EXHAUSTED, "transcript message contains too many parts")); }
                    break;
                }
                next += 1;
            }
            out.next_cursor = next_cursor(key, next - start, end - start);
        }
        reply.message.projection = Some(out);
        Ok(reply)
    },
    read_extension_state(self, _c, r: h::ReadExtensionStateRequest) -> h::ReadExtensionStateResponse => {
        let proj = self.host.read_projection(parse(&r.message.session)?).await.he()?;
        let b = if r.message.bundle.is_empty() { &self.bundle } else { &r.message.bundle };
        ok_with(|out| {
            out.message.revision = proj.last_seq;
            if let Some(v) = proj.extensions.get(b) { out.message.value = Some(json(out, &select_json(v.clone(), r.message.field_mask.as_ref())?)?); }
            Ok(())
        })
    },
    session_metadata(self, _c, r: w::SessionRef) -> h::SessionMetadataResponse => {
        let m = self.host.session_metadata(parse(&r.message.session)?).await.he()?;
        ok_with(|out| { out.message.metadata = m.map(|v| summary(out, v)).transpose()?; Ok(()) })
    },
    runtime_owner_id(self, _c, _r: w::Empty) -> h::RuntimeOwnerIdResponse => ok(h::RuntimeOwnerIdResponse { owner_run_id: self.host.runtime_owner_id().map(|i| i.as_uuid().to_string()) }),
    find_sessions_with_extension(self, _c, r: h::FindSessionsWithExtensionRequest) -> h::FindSessionsWithExtensionResponse => {
        let h::FindSessionsWithExtensionRequest { bundle, kind, page } = r.message;
        let mut ss = self.host.find_sessions_with_extension(&bundle, &kind).await.he()?;
        ss.sort_unstable();
        let (off, max, key) = cursor(page.as_ref(), &(&self.bundle, &bundle, &kind))?;
        let total = ss.len();
        ok(h::FindSessionsWithExtensionResponse { sessions: ss.into_iter().skip(off).take(max).map(|i| i.to_string()).collect(), next_cursor: next_cursor(key, off.saturating_add(max), total) })
    },
    stage_extension_event(self, c, r: h::StageExtensionEventRequest) -> w::Empty => {
        let m = &r.message;
        let (stage, _active) = c.event_stager(m.staging_token)?;
        if m.bundle != self.bundle { return Err(err(STATUS_PERMISSION_DENIED, "cannot stage a foreign extension event")); }
        let on_commit = m.receipt_id.map(|id| c.commit_receipt(id, m.staging_token)).transpose()?;
        stage(p::Event::Extension { session: parse(&m.target_session)?, bundle: m.bundle.clone(), kind: m.kind.clone(), payload: body(&r, &m.payload)? }, on_commit).he()?;
        Ok(Packet::default())
    },
    append_batch(self, c, r: h::AppendBatchRequest) -> h::AppendBatchResponse => {
        let m = &r.message;
        check_writes(m.expect.len().saturating_add(m.events.len()).saturating_add(m.acquire.len()).saturating_add(m.release.len()))?;
        let (mut grants, mut events, mut acquire, mut release) = (vec![], vec![], vec![], vec![]);
        let mut created = HashSet::new();
        for w in &m.events {
            let sess = parse(&w.session)?;
            let ev = decode_v3_event(&r, sess, required(w.event.clone(), "event")?)?;
            match (&ev, &w.capability) {
                (p::Event::Extension { bundle, .. }, Some(tok)) if bundle != &self.bundle => grants.push((tok.token, ev.clone())),
                (p::Event::Extension { bundle, .. }, None) if bundle != &self.bundle => return Err(err(STATUS_PERMISSION_DENIED, "foreign event requires a prepared capability")),
                (_, Some(_)) => return Err(invalid("unexpected prepared capability")),
                _ => {}
            }
            self.check_session_creation(&ev, &mut created).await?;
            events.push((sess, ev));
        }
        for e in &m.acquire { let cl = decode_claim(&r, e)?; self.check_claim_req(&cl)?; acquire.push(cl); }
        for e in &m.release { let l = decode_lease(&r, e)?; self.check_claim_lease(&l).await?; release.push(l); }
        precheck_append_batch_response(&events, &acquire, c.options.encoding)?;
        let batch = abi::AppendBatch { fence: self.fence(m.fence.as_ref()).await?, expect: m.expect.iter().map(|e| Ok((parse(&e.session)?, p::EventSeq(e.seq)))).collect::<Result<_>>()?, events, acquire, release };
        self.consume_prepared(c, &grants)?;
        let res = self.host.append_batch(batch).await.he()?;
        ok_with(|out| {
            for e in &res.envelopes { let w = bounded_envelope(out, e, c.options.encoding)?; out.message.envelopes.push(w); }
            for l in res.acquired { let w = encode_lease(out, l)?; out.message.acquired.push(w); }
            Ok(())
        })
    },
    project_changes(self, c, r: h::ProjectChangesRequest) -> h::ProjectChangesResponse => {
        let h::ProjectChangesRequest { project, since_millis, limit: req_lim, exclude_session, page } = r.message;
        let lim = if req_lim == 0 { 200 } else { req_lim.min(200) };
        let ch = self.host.project_changes(parse(&project)?, since_millis, lim as usize, exclude_session.as_deref().map(parse).transpose()?).await.he()?;
        let (off, max, key) = cursor(page.as_ref(), &(&self.bundle, project, since_millis, lim, exclude_session))?;
        let total = ch.sessions.len().max(ch.files.len());
        let (mut ss, mut fs, mut reply) = (ch.sessions.into_iter().skip(off), ch.files.into_iter().skip(off), h::ProjectChangesResponse::default());
        for next in off..total.min(off.saturating_add(max)) {
            let (os, of) = (reply.sessions.len(), reply.files.len());
            if let Some(e) = ss.next() { reply.sessions.push(h::ProjectSessionChange { session: e.session.to_string(), updated_millis: e.updated_ms }); }
            if let Some(e) = fs.next() { reply.files.push(h::ProjectFileChange { path: e.path.into_bytes(), session: e.session.to_string(), changed_millis: e.changed_ms, created: e.created }); }
            reply.next_cursor = next_cursor(key, next + 1, total);
            if !fits(c.options.encoding, &reply, reply.encoded_len())? {
                if next == off { return Err(err(STATUS_RESOURCE_EXHAUSTED, "project change exceeds the message bound")); }
                reply.sessions.truncate(os); reply.files.truncate(of); reply.next_cursor = next_cursor(key, next, total);
                break;
            }
        }
        ok(reply)
    },
    allowed_workspace_roots(self, _c, _r: w::Empty) -> h::AllowedWorkspaceRootsResponse => ok(h::AllowedWorkspaceRootsResponse { roots: self.host.allowed_workspace_roots().await.he()?.iter().map(|p| path_bytes(p)).collect() }),
}}

rpc_impl! { bundle_storage {
    get_transient_state(self, _c, r: h::TransientStateKey) -> h::GetTransientStateResponse => {
        let v = self.host.get_transient_state(&r.message.bundle, parse(&r.message.session)?, &r.message.key).he()?;
        ok_with(|out| { out.message.value = v.as_ref().map(|v| json(out, v)).transpose()?; Ok(()) })
    },
    set_transient_state(self, _c, r: h::SetTransientStateRequest) -> w::Empty => {
        let k = required(r.message.key.as_ref(), "transient state key")?;
        let (sess, val) = (parse(&k.session)?, decode_body(&r, &r.message.value)?);
        self.own(&k.bundle, "set_transient_state")?;
        self.host.set_transient_state(&k.bundle, sess, &k.key, val).he()?;
        Ok(Packet::default())
    },
    subscribe_transient_state(self, c, r: h::TransientStateKey) -> h::SubscribeTransientStateResponse => {
        c.require_counted()?;
        let h::TransientStateKey { bundle, session, key } = r.message;
        let mut rx = self.host.subscribe_transient_state(&bundle, parse(&session)?, &key).he()?;
        for rev in 0u64.. {
            c.wait_for_frame_credit().await?;
            let val = rx.borrow_and_update().clone();
            let mut pkt = Packet::new(stream::TransientState { bundle: bundle.clone(), session: session.clone(), key: key.clone(), value: None, revision: rev });
            pkt.message.value = val.as_ref().map(|v| json(&mut pkt, v)).transpose()?;
            frame(c, pkt).await?;
            tokio::select! { _ = c.cancelled() => return Err(STATUS_CANCELLED.into()), ch = rx.changed() => if ch.is_err() { return Ok(Packet::default()); } }
        }
        Ok(Packet::default())
    },
    get_state(self, _c, r: h::StateKey) -> h::GetStateResponse => {
        let e = self.host.get_state(&r.message.bundle, &r.message.scope, &r.message.key).await.he()?;
        ok_with(|out| { out.message.entry = e.map(|e| encode_entry(out, e)).transpose()?; Ok(()) })
    },
    put_state(self, _c, r: h::PutStateRequest) -> h::PutStateResponse => {
        let k = required(r.message.key.as_ref(), "state key")?;
        let val = body(&r, &r.message.value)?;
        self.own(&k.bundle, "put_state")?;
        let e = self.host.put_state(&k.bundle, &k.scope, &k.key, val, r.message.expected_version).await.he()?;
        ok_with(|out| { out.message.entry = Some(encode_entry(out, e)?); Ok(()) })
    },
    acquire_claim(self, _c, r: h::ClaimRequest) -> h::ClaimLease => {
        let cl = decode_claim(&r, &r.message)?; self.check_claim_req(&cl)?;
        let l = self.host.acquire_claim(cl).await.he()?;
        ok_with(|out| { out.message = encode_lease(out, l)?; Ok(()) })
    },
    renew_claim(self, _c, r: h::RenewClaimRequest) -> h::ClaimLease => {
        let l = decode_lease(&r, required(r.message.lease.as_ref(), "lease")?)?; self.check_claim_lease(&l).await?;
        let res = self.host.renew_claim(&l, r.message.ttl_millis).await.he()?;
        ok_with(|out| { out.message = encode_lease(out, res)?; Ok(()) })
    },
    release_claim(self, _c, r: h::ClaimLease) -> w::Empty => {
        let l = decode_lease(&r, &r.message)?; self.check_claim_lease(&l).await?;
        self.host.release_claim(&l).await.he()?;
        Ok(Packet::default())
    },
    read_claim(self, _c, r: h::ReadClaimRequest) -> h::ReadClaimResponse => {
        let l = self.host.read_claim(claim_ns(&r.message.bundle), &r.message.resource_key).await.he()?;
        ok_with(|out| { out.message.lease = l.map(|l| encode_lease(out, l)).transpose()?; Ok(()) })
    },
    list_claims(self, _c, r: h::ListClaimsRequest) -> h::ListClaimsResponse => {
        let b = claim_ns(&r.message.bundle);
        let mut ls = self.host.list_claims(b).await.he()?;
        ls.sort_unstable_by(|a, b| a.resource_key.cmp(&b.resource_key));
        let (off, max, key) = cursor(r.message.page.as_ref(), &(&self.bundle, b))?;
        ok_with(|out| {
            out.message.next_cursor = next_cursor(key, off.saturating_add(max), ls.len());
            for l in ls.into_iter().skip(off).take(max) { let w = encode_lease(out, l)?; out.message.leases.push(w); }
            Ok(())
        })
    },
}}

async fn turn_started(call: &Incoming) -> Result<Option<abi::TurnStarted>> {
    if call.require_counted().is_err() {
        return Ok(None);
    }
    // Wait for credit before acquiring a turn lease.
    call.wait_for_frame_credit().await?;
    let call = call.clone();
    Ok(Some(Box::new(move |session, turn_id| {
        Box::pin(async move {
            frame(
                &call,
                Packet::new(stream::TurnStarted {
                    session: session.to_string(),
                    turn_id: turn_id.to_string(),
                }),
            )
            .await
            .map_err(|e| match e.code {
                STATUS_CANCELLED => abi::HostError::Cancelled,
                _ => abi::HostError::Internal(e.to_string()),
            })
        })
    })))
}

rpc_impl! { turn_runner {
    run_turn(self, c, r: h::TurnStartInput) -> h::TurnOutcome => {
        let req = self.turn_req(&r.message, decode_body(&r, &r.message.metadata)?).await?;
        let started = turn_started(c).await?;
        turn_outcome(cancellable(c, |cx| self.host.run_bundle_turn(&self.bundle, req, None, started, cx)).await?)
    },
    run_turn_with_admission(self, c, r: h::RunTurnWithAdmissionRequest) -> h::TurnOutcome => {
        let handle = r.message.admission_handle; c.peer(admission::ID, handle)?;
        let inp = required(r.message.turn.as_ref(), "turn")?;
        let req = self.turn_req(inp, decode_body(&r, &inp.metadata)?).await?;
        let adm = Arc::new(Admission { call: c.clone(), session: req.session, request: bundle::AdmitRequest { handle, session: inp.session.clone(), fence: inp.actor_claim.clone(), turn_id: None } });
        let started = turn_started(c).await?;
        turn_outcome(cancellable(c, |cx| self.host.run_bundle_turn(&self.bundle, req, Some(adm), started, cx)).await?)
    },
    stop_fenced_sidecar(self, _c, r: w::SessionFence) -> w::Empty => {
        let cl = required(self.fence(Some(&r.message)).await?, "session fence")?;
        self.host.stop_fenced_sidecar(cl).await.he()?;
        Ok(Packet::default())
    },
    spawn_session_and_run(self, c, r: h::SpawnSessionAndRunRequest) -> h::TurnOutcome => {
        let i = &r.message;
        let metadata = decode_body(&r, &i.metadata)?;
        check_session_metadata(metadata.as_ref())?;
        let req = abi::TurnSpawnRequest { parent: i.parent.as_deref().map(parse).transpose()?, agent: i.agent.clone().into(), model: i.model.as_ref().map(model_ref), workdir: i.workdir.clone().map(path), title: i.title.clone(), prompt: i.prompt.clone(), metadata };
        let started = turn_started(c).await?;
        turn_outcome(cancellable(c, |cx| self.host.spawn_bundle_session_and_run(&self.bundle, req, started, cx)).await?)
    },
    cancel_turn(self, _c, r: h::CancelTurnRequest) -> h::CancelTurnResponse => ok(h::CancelTurnResponse { signalled: self.host.cancel_turn(parse(&r.message.session)?, r.message.reason, r.message.turn_id).await.he()? }),
    turn_status(self, _c, r: w::SessionRef) -> h::TurnStatusResponse => {
        let (st, diagnostic, turn_id) = match self.host.turn_status(parse(&r.message.session)?).await.he()? {
            abi::TurnStatus::Idle => (h::TurnState::Idle, None, None),
            abi::TurnStatus::Running(id) => (h::TurnState::Running, None, Some(id.to_string())),
            abi::TurnStatus::Completed => (h::TurnState::Completed, None, None),
            abi::TurnStatus::Cancelled => (h::TurnState::Cancelled, None, None),
            abi::TurnStatus::Failed(e) => (h::TurnState::Failed, Some(e), None),
        };
        ok(h::TurnStatusResponse { state: st as i32, diagnostic, turn_id })
    },
    user_text(self, _c, r: h::UserTextRequest) -> h::UserTextResponse => {
        let v = self.host.user_text(parse(&r.message.session)?, r.message.text).await.he()?;
        ok_with(|out| { (out.message.text, out.message.text_body) = text(out, &v)?; Ok(()) })
    },
    drain_cause(self, _c, _r: w::Empty) -> h::DrainCauseResponse => ok(h::DrainCauseResponse { cause: self.host.drain_cause().map(cause) }),
}}

rpc_impl! { model_caller {
    complete(self, c, r: h::ModelCall) -> h::CompleteResponse => {
        let req = model_call(&r)?;
        let resp = cancellable(c, |cx| self.host.complete(req, cx)).await?;
        ok_with(|out| {
            let (text_v, text_body) = text(out, &resp.text)?;
            let (reasoning, reasoning_body) = match resp.reasoning { Some(rs) => { let (i, b) = text(out, &rs)?; (b.is_none().then_some(i), b) } None => (None, None) };
            out.message = h::CompleteResponse { model: Some(model(&resp.model)), text: text_v, text_body, reasoning, reasoning_body, tool_calls: resp.tool_calls.into_iter().map(|t| tool_inv(out, t)).collect::<Result<_>>()?, finish_reason: finish(resp.finish_reason), usage: resp.usage.map(usage) };
            Ok(())
        })
    },
    stream(self, c, r: h::ModelCall) -> h::StreamResponse => {
        use {abi::ModelStreamChunk::*, stream::model_chunk::Update as U};
        c.require_counted()?;
        let (req, cancel) = (model_call(&r)?, CancellationToken::new());
        let _guard = cancel.clone().drop_guard();
        let mut rx = tokio::select! { _ = c.cancelled() => return Err(STATUS_CANCELLED.into()), res = self.host.stream(req, cancel.clone()) => res.he()? };
        loop {
            c.wait_for_frame_credit().await?;
            let Some(item) = (tokio::select! { _ = c.cancelled() => return Err(STATUS_CANCELLED.into()), i = rx.recv() => i }) else { break };
            let item = item.he()?;
            let done = matches!(item, Finished(_));
            let pkt = self::ok_with(|out: &mut Request<stream::ModelChunk>| {
                out.message.update = Some(match item {
                    TextDelta(v) => { let (i, b) = text(out, &v)?; b.map_or(U::TextDelta(i), U::TextBody) }
                    ReasoningDelta(v) => { let (i, b) = text(out, &v)?; b.map_or(U::ReasoningDelta(i), U::ReasoningBody) }
                    ToolCall(t) => U::ToolCall(tool_inv(out, t)?), Usage(u) => U::Usage(usage(u)), Finished(f) => U::Finished(finish(f)),
                });
                Ok(())
            })?;
            frame(c, pkt).await?;
            if done { break; }
        }
        Ok(Packet::default())
    },
    compact_window(self, _c, r: h::CompactWindowRequest) -> h::CompactWindowResponse => {
        let m = model_ref(required(r.message.model.as_ref(), "model")?);
        let msgs: Vec<_> = r.message.messages.iter().map(|row| decode_message(&r, row)).collect::<Result<_>>()?;
        let marker = self.host.compact_window(&m, &msgs).await.he()?;
        ok_with(|out| { if let Some(mk) = marker { let (i, b) = text(out, &mk)?; out.message.marker = b.is_none().then_some(i); out.message.marker_body = b; } Ok(()) })
    },
    resolve_model_route(self, _c, r: h::ResolveModelRouteRequest) -> h::ResolvedModelRoute => {
        let entries: Vec<_> = r.message.candidates.into_iter().map(|row| Ok(abi::ModelRouteEntry { model: model_ref(&required(row.model, "model")?), reasoning: row.reasoning })).collect::<Result<_>>()?;
        ok(encode_route(self.host.resolve_model_route(&entries).await.he()?))
    },
    model_catalog(self, _c, r: h::ModelCatalogRequest) -> h::ModelCatalogResponse => {
        let fields = ["default_model", "providers", "models", "categories"];
        let sel = mask(r.message.field_mask.as_ref(), &fields, &fields)?;
        let cat = self.host.model_catalog().await.he()?;
        let (off, max, key) = cursor(r.message.page.as_ref(), &(&self.bundle, "models", &r.message.field_mask))?;
        let total = [sel.contains("models").then_some(cat.models.len()), sel.contains("categories").then_some(cat.categories.len()), sel.contains("providers").then_some(cat.providers.len())].into_iter().flatten().max().unwrap_or(0);
        ok(h::ModelCatalogResponse {
            default_model: sel.contains("default_model").then(|| model(&cat.default_model)),
            providers: if sel.contains("providers") { cat.providers.into_iter().skip(off).take(max).collect() } else { vec![] },
            models: if sel.contains("models") { cat.models.into_iter().skip(off).take(max).map(|row| h::ModelCatalogEntry { model: Some(w::ModelRef { provider: row.provider_id, model: row.model_id, reasoning: None }), servable: row.servable, reasoning_variants: row.reasoning_variants }).collect() } else { vec![] },
            categories: if sel.contains("categories") { cat.categories.into_iter().skip(off).take(max).map(|(c, ms)| h::CategoryRoute { category: c, candidates: ms.iter().map(model).collect() }).collect() } else { vec![] },
            next_cursor: next_cursor(key, off.saturating_add(max), total),
        })
    },
}}

rpc_impl! { event_bus {
    subscribe(self, c, r: h::SubscribeRequest) -> h::SubscribeResponse => {
        let s = r.message.filter.unwrap_or_default();
        let filter = Arc::new(Filter { sessions: s.sessions.iter().map(|x| parse(x)).collect::<Result<_>>()?, kinds: s.event_kinds.into_iter().collect(), owners: s.owner_bundles.into_iter().collect() });
        let replay = r.message.after_seq.map(|after| { let mut it = filter.sessions.iter().copied(); it.next().filter(|_| it.next().is_none()).map(|s| (s, after)).ok_or_else(|| invalid("event replay requires exactly one session")) }).transpose()?;
        let delivery = match w::DeliveryClass::try_from(r.message.delivery_class) {
            Ok(w::DeliveryClass::LosslessOrdered) => DELIVERY_LOSSLESS_ORDERED, Ok(w::DeliveryClass::Conflatable) => DELIVERY_CONFLATABLE,
            Ok(w::DeliveryClass::Droppable) => DELIVERY_DROPPABLE, _ => return Err(invalid("a delivery class is required")),
        };
        let receiver = match &self.events { Some(src) => { let f = Arc::clone(&filter); src(Arc::new(move |e| f.matches(e))).he()? } None => self.host.subscribe().he()? };
        let mut obs = Observations { receiver, filter, replay, catching_up: replay.is_some(), delivery, host: Arc::clone(&self.host) };
        if c.require_counted().is_ok() {
            loop {
                let items = tokio::select! { _ = c.cancelled() => return Err(STATUS_CANCELLED.into()), res = obs.next() => res? };
                if items.is_empty() { return Ok(Packet::default()); }
                for e in items { frame(c, self::ok_with(|out: &mut Request<stream::ObserverEvent>| { out.message.envelope = Some(bounded_envelope(out, &e, c.options.encoding)?); Ok(()) })?).await?; }
            }
        }
        let cap = match r.message.session_byte_cap { 0 => 1024 * 1024, cap if (4096..=16 * 1024 * 1024).contains(&cap) => cap, _ => return Err(invalid("event conduit session_byte_cap must be 4096..=16777216")) };
        let enc = c.options.encoding;
        let id = c.start_event_conduit(
            ConduitConfig { struct_size: size_of::<ConduitConfig>() as u32, direction: HOST_TO_BUNDLE, delivery_class: delivery, record_kind: CONDUIT_RECORD_DATA, session_byte_cap: cap, global_byte_cap: cap * 4, session_record_cap: 256, global_record_cap: 1024 },
            move |conduit| async move { if let Err(error) = tokio::select! { _ = conduit.wait_closed() => Ok(()), r = obs.pump(&conduit, enc) => r } { tracing::debug!(%error, "native event conduit closed"); } },
        )?;
        ok(h::SubscribeResponse { conduit: Some(w::ConduitRef { id, conduit_cap: cap, max_record_bytes: cap - size_of::<ConduitRecordHeader>() as u64 }) })
    },
    publish_extension(self, _c, r: h::PublishExtensionRequest) -> w::Empty => {
        let (sess, payload) = (parse(&r.message.session)?, body(&r, &r.message.payload)?);
        self.own(&r.message.bundle, "publish_extension")?;
        self.host.publish_extension(sess, &r.message.bundle, &r.message.kind, payload).await.he()?;
        Ok(Packet::default())
    },
}}

rpc_impl! { catalog_reader {
    get_agent(self, _c, r: h::GetAgentRequest) -> h::GetAgentResponse => {
        let fields = ["name","description","system","model_policy","resources","role","color","prompt_source","prompt_digest","workdir","can_spawn","private","advertise","handoff","hook_refs"];
        let sel = mask(r.message.field_mask.as_ref(), &fields, &fields)?;
        let res = self.host.get_agent(&r.message.name.into(), r.message.session.as_deref().map(parse).transpose()?).await.he()?;
        ok(h::GetAgentResponse { agent: res.as_ref().map(|v| agent_desc(v, &sel)) })
    },
    get_bundle(self, _c, r: h::GetBundleRequest) -> h::GetBundleResponse => {
        let fields = mask(r.message.field_mask.as_ref(), BUNDLE_FIELDS, BUNDLE_DEFAULT)?;
        let res = self.host.get_bundle(&r.message.id).await.he()?;
        ok_with(|out| { out.message.bundle = res.as_ref().map(|v| bundle_desc(out, v, &fields)).transpose()?; Ok(()) })
    },
    bundle_config(self, _c, r: h::BundleConfigRequest) -> h::BundleConfigResponse => {
        let target = if r.message.bundle.is_empty() { &self.bundle } else { &r.message.bundle };
        if target != &self.bundle { return Err(err(STATUS_PERMISSION_DENIED, "bundle configuration is private to its owner")); }
        let val = self.host.bundle_config(target).await.he()?;
        ok_with(|out| { out.message.config = Some(json(out, &select_json(val, r.message.field_mask.as_ref())?)?); Ok(()) })
    },
    global_config(self, _c, r: h::GlobalConfigRequest) -> h::GlobalConfigResponse => {
        let val = self.host.global_config().await.he()?;
        ok_with(|out| { out.message.config = Some(json(out, &select_json(val, r.message.field_mask.as_ref())?)?); Ok(()) })
    },
    get_runtime_context(self, _c, _r: w::Empty) -> w::RuntimeContext => {
        let Some(context) = self.host.runtime_context().await.he()? else {
            return ok(w::RuntimeContext::default());
        };
        let process_kind = match context.process_kind {
            abi::HostProcessKind::Server => w::HostProcessKind::Server,
            abi::HostProcessKind::Cli => w::HostProcessKind::Cli,
        };
        ok(w::RuntimeContext {
            profile: context.profile,
            config_file: path_bytes(&context.config_file),
            config_dir: path_bytes(&context.config_dir),
            state_dir: path_bytes(&context.state_dir),
            profile_state_dir: path_bytes(&context.profile_state_dir),
            process_kind: process_kind as i32,
        })
    },
    resolve_scope_catalog(self, _c, r: h::ResolveScopeCatalogRequest) -> h::ResolveScopeCatalogResponse => {
        let h::ResolveScopeCatalogRequest { session, directory, page, field_mask } = r.message;
        let fields = ["workdir", "project_roots", "bundles", "runtime_fingerprint", "diagnostics"];
        let sel = mask(field_mask.as_ref(), &fields, &fields)?;
        let snap = self.host.resolve_scope_catalog(session.as_deref().map(parse).transpose()?, directory.clone().map(path).as_deref()).await.he()?;
        let (off, max, key) = cursor(page.as_ref(), &(&self.bundle, session, directory, &field_mask, &snap.runtime_fingerprint))?;
        ok_with(|out| {
            out.message = h::ResolveScopeCatalogResponse {
                workdir: if sel.contains("workdir") { path_bytes(&snap.workdir) } else { vec![] },
                project_roots: if sel.contains("project_roots") { snap.project_roots.iter().map(|p| path_bytes(p)).collect() } else { vec![] },
                runtime_fingerprint: if sel.contains("runtime_fingerprint") { snap.runtime_fingerprint } else { String::new() },
                diagnostics: if sel.contains("diagnostics") { snap.diagnostics } else { vec![] },
                bundles: vec![], next_cursor: vec![],
            };
            if sel.contains("bundles") {
                let df = BUNDLE_DEFAULT.iter().copied().collect();
                out.message.next_cursor = next_cursor(key, off.saturating_add(max), snap.bundles.len());
                out.message.bundles = snap.bundles.iter().skip(off).take(max).map(|v| bundle_desc(out, v, &df)).collect::<Result<_>>()?;
            }
            Ok(())
        })
    },
    agent_call_options(self, _c, r: h::AgentCallOptionsRequest) -> h::AgentCallOptionsResponse => {
        let res = self.host.agent_call_options(parse(&r.message.session)?, &r.message.agent.into()).await.he()?;
        ok(res.map_or_else(Default::default, |v| h::AgentCallOptionsResponse { system: v.system, model: v.model.as_ref().map(model), reasoning: v.reasoning }))
    },
    authorize_agent_run(self, _c, r: h::AuthorizeAgentRunRequest) -> w::Empty => {
        self.host.authorize_agent_run(parse(&r.message.session)?, &r.message.caller.into(), &r.message.agent.into()).await.he()?;
        Ok(Packet::default())
    },
    authorize_permission(self, _c, r: h::AuthorizePermissionRequest) -> w::Empty => {
        let act = required(r.message.action, "permission action")?;
        if act.name.trim().is_empty() { return Err(invalid("empty permission action")); }
        self.host.authorize_permission(Action::custom(act.name), decode_perm_res(r.message.resource)?, r.message.tool.as_deref(), r.message.read_only).await.he()?;
        Ok(Packet::default())
    },
}}

rpc_impl! { extension_registry {
    has_bundle(self, _c, r: h::HasBundleRequest) -> h::HasBundleResponse => ok(h::HasBundleResponse { present: self.host.has_bundle(&r.message.bundle).await.he()? }),
    invoke_bundle_api(self, c, r: w::BundleApiCall) -> h::InvokeBundleApiResponse => {
        use {p::bundle::ApiMethod as D, w::HttpMethod as W};
        let target = &r.message.bundle;
        let method = match W::try_from(r.message.method) { Ok(W::Get) => D::Get, Ok(W::Post) => D::Post, Ok(W::Put) => D::Put, Ok(W::Patch) => D::Patch, Ok(W::Delete) => D::Delete, _ => return Err(invalid("unsupported HTTP method")) };
        let inv = abi::BundleApiInvocation { bundle: target.clone(), method, session: r.message.session.as_deref().map(parse).transpose()?, path: r.message.path.clone(), query: r.message.query.clone().into_iter().collect(), body: body(&r, &r.message.body)? };
        let (res, offered) = match &self.prepared_api { Some(api) => api.invoke(inv).await.he()?, None => (self.host.invoke_bundle_api(inv).await.he()?, vec![]) };
        ok_with(|out| {
            out.message.result = Some(w::BundleApiResult { status: res.status.into(), body: Some(json(out, &res.body)?), prepared_event_offers: vec![] });
            if !(200..300).contains(&res.status) { return Ok(()); }
            if offered.len() > MAX_BATCH_WRITES { return Err(err(STATUS_RESOURCE_EXHAUSTED, "too many prepared events")); }
            for ev in offered {
                let p::Event::Extension { bundle, session, .. } = &ev else { return Err(invalid("only extension events may be offered")); };
                if bundle != target { return Err(err(STATUS_PERMISSION_DENIED, "peer offered an event outside its namespace")); }
                let (enc, ts) = (encode_event(out, &ev)?, session.to_string());
                let tok = c.export_handle(Arc::new(Prepared(ev))).ok_or(STATUS_RESOURCE_EXHAUSTED)?;
                out.message.prepared_events.push(h::PreparedEvent { event: Some(enc), capability: Some(w::PreparedEventCapability { token: tok.handle_id }), session: ts });
            }
            Ok(())
        })
    },
    has_hook(self, _c, r: h::HasHookRequest) -> h::HasHookResponse => ok(h::HasHookResponse { present: self.host.has_hook(r.message.session.as_deref().map(parse).transpose()?, &r.message.point).await.he()? }),
    invoke_hook(self, _c, r: h::InvokeHookRequest) -> h::InvokeHookResponse => {
        let out_v = self.host.invoke_hook(r.message.session.as_deref().map(parse).transpose()?, &r.message.point, body(&r, &r.message.input)?).await.he()?;
        ok_with(|out| { out.message.output = out_v.as_ref().map(|v| json(out, v)).transpose()?; Ok(()) })
    },
}}

fn wire_account_candidate(c: abi::ProviderAccountCandidate) -> bundle::AccountCandidate {
    bundle::AccountCandidate {
        account_id: c.account_id,
        label: c.label,
        auth_kind: c.auth_kind,
        email: c.email,
        base_url_host: c.base_url_host,
        active: c.active,
        signed_in: c.signed_in,
        expired: c.expired,
    }
}

rpc_impl! { provider_accounts {
    list_accounts(self, _c, r: h::ListAccountsRequest) -> h::ListAccountsResponse => {
        let groups = self
            .host
            .list_provider_accounts(r.message.provider.as_deref())
            .await
            .he()?;
        ok(h::ListAccountsResponse {
            providers: groups
                .into_iter()
                .map(|(provider, accounts)| h::ProviderAccountsGroup {
                    provider,
                    accounts: accounts.into_iter().map(wire_account_candidate).collect(),
                })
                .collect(),
        })
    },
    set_active_account(self, _c, r: h::SetActiveAccountRequest) -> h::SetActiveAccountResponse => {
        let updated = self
            .host
            .set_active_provider_account(&r.message.provider, &r.message.account_ref)
            .await
            .he()?;
        ok(h::SetActiveAccountResponse {
            account: Some(wire_account_candidate(updated)),
        })
    },
    probe_account(self, _c, r: h::ProbeAccountRequest) -> h::ProbeAccountResponse => {
        let res = self
            .host
            .probe_provider_account(&r.message.provider, &r.message.account_ref)
            .await
            .he()?;
        ok(h::ProbeAccountResponse {
            ok: res.ok,
            http_status: res.http_status,
            latency_ms: res.latency_ms,
            error: res.error,
        })
    },
}}

rpc_impl! { tool {
    apply_effects(c, scope, r: h::ApplyEffectsRequest) -> h::ApplyEffectsResponse => {
        let mut reply = Request::<h::ApplyEffectsResponse>::default();
        for eff in std::mem::take(&mut r.message.effects) {
            scope.check_active()?;
            let outcome = apply_effect(c, &scope, &mut r, &mut reply, eff.effect).await.unwrap_or_else(|e| h::effect_completion::Outcome::Error(w::OperationError { code: e.code, message: e.message, detail: None }));
            reply.message.completions.push(h::EffectCompletion { effect_id: eff.effect_id, outcome: Some(outcome) });
        }
        Ok(reply)
    },
    list_nested(c, scope, r: h::ListNestedRequest) -> h::ListNestedResponse => {
        let schemas = scope.ctx.nested.list();
        let (off, max, key) = cursor(r.message.page.as_ref(), &c.options.context_token)?;
        ok_with(|out| {
            for s in schemas.iter().skip(off).take(max) {
                let (i, o) = (json(out, &s.input_schema)?, s.output_schema.as_ref().map(|v| json(out, v)).transpose()?);
                out.message.tools.push(w::ToolSchema { name: s.name.to_string(), description: s.description.clone(), input_schema: Some(i), output_schema: o });
            }
            out.message.next_cursor = next_cursor(key, off.saturating_add(out.message.tools.len()), schemas.len());
            Ok(())
        })
    },
    call_nested(c, scope, r: w::ToolInvocation) -> w::ToolResult => {
        let inp = std::mem::take(&mut r.message);
        let mut out = Packet::default();
        out.message = scope.nested(c, &mut r, inp, &mut out).await?;
        Ok(out)
    },
    workspace_state(_c, scope, _r: w::Empty) -> h::WorkspaceStateResponse => ok(h::WorkspaceStateResponse { revision: scope.ctx.nested.workspace_state().await.map_err(|e| error(STATUS_FAILED_PRECONDITION, e.to_string()))? }),
    run_agent(c, scope, r: h::RunAgentRequest) -> h::RunAgentResponse => {
        super::rpc::lock(&scope.permit).take();
        let i = r.message;
        let res = scope.interruptible(c, scope.ctx.nested.run_agent(NestedAgentRunRequest {
            agent: i.agent, prompt: i.prompt, description: i.description,
            model: i.model.as_ref().map(|m| model_ref(m).to_string()), effort: i.model.and_then(|m| m.reasoning), timeout_secs: i.timeout_secs,
        })).await?.map_err(|e| error(STATUS_FAILED_PRECONDITION, e.to_string()))?;
        let status = match res.status.as_str() { "done" => h::AgentRunState::Done, "failed" => h::AgentRunState::Failed, "cancelled" => h::AgentRunState::Cancelled, "timeout" => h::AgentRunState::Timeout, _ => return Err(err(STATUS_INTERNAL, "unknown nested run outcome")) };
        ok(h::RunAgentResponse { handle: res.handle, session: res.session, status: status as i32, report: res.report })
    },
    read_skill(c, scope, r: h::ReadSkillRequest) -> h::ReadSkillResponse => {
        let name = r.message.name;
        scope.perm(c, Action::Skill, Resource::Skill(name.clone())).await?;
        let sk = scope.ctx.skills.require(&scope.ctx.workdir, &name).map_err(|e| error(STATUS_NOT_FOUND, e.to_string()))?;
        ok_with(|out| {
            let markdown = Some(text_att(out, sk.content)?);
            let origin = match sk.origin { SkillCatalogOrigin::Filesystem => h::SkillOrigin::Filesystem, SkillCatalogOrigin::Embedded => h::SkillOrigin::Embedded, SkillCatalogOrigin::Virtual => h::SkillOrigin::Virtual } as i32;
            out.message.skill = Some(h::Skill { name: sk.name, markdown, directory: sk.dir.as_deref().map(path_bytes), origin, ..Default::default() });
            Ok(())
        })
    },
    read_context(_c, scope, _r: w::Empty) -> bundle::ToolCallContext => ok(scope.metadata.clone()),
    store_artifact(_c, scope, r: h::StoreArtifactRequest) -> h::StoreArtifactResponse => {
        let (media, data) = attachment(&r, &required(r.message.body, "artifact body")?)?;
        if !matches!(media, MEDIA_TEXT | MEDIA_JSON) || std::str::from_utf8(data).is_err() { return Err(invalid("expected a UTF-8 artifact attachment")); }
        if r.message.media_type.is_empty() { return Err(invalid("missing artifact media type")); }
        let (data, store, name, mt) = (data.to_vec(), scope.ctx.artifacts.store(&scope.ctx.workdir), scope.name.clone(), r.message.media_type);
        let meta = tokio::task::spawn_blocking(move || store.store(&name, &mt, &data)).await.map_err(|e| error(STATUS_INTERNAL, e.to_string()))?.map_err(|e| error(STATUS_INTERNAL, e.to_string()))?;
        ok(h::StoreArtifactResponse { uri: meta.handle() })
    },
}}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingHost {
        appended: Arc<AtomicUsize>,
    }

    impl abi::HostRuntime for CountingHost {
        fn append_extension_event<'a>(
            &'a self,
            session: SessionId,
            bundle: &'a str,
            kind: &'a str,
            payload: Value,
            claim: Option<ActorClaim>,
        ) -> BoxFuture<'a, std::result::Result<p::Envelope, abi::HostError>> {
            assert_eq!(claim.unwrap().actor_id, session);
            let event = p::Event::Extension {
                session,
                bundle: bundle.into(),
                kind: kind.into(),
                payload,
            };
            Box::pin(async move {
                Ok(self
                    .append_events(session, claim, vec![event])
                    .await?
                    .remove(0))
            })
        }

        fn append_events<'a>(
            &'a self,
            _session: SessionId,
            _claim: Option<p::ActorClaim>,
            events: Vec<p::Event>,
        ) -> BoxFuture<'a, std::result::Result<Vec<p::Envelope>, abi::HostError>> {
            let appended = Arc::clone(&self.appended);
            Box::pin(async move {
                let start = appended.fetch_add(events.len(), Ordering::SeqCst) as u64;
                Ok(events
                    .into_iter()
                    .enumerate()
                    .map(|(idx, event)| p::Envelope {
                        seq: p::EventSeq(start + idx as u64 + 1),
                        ts_millis: 1_700_000_000_000,
                        event,
                    })
                    .collect())
            })
        }
    }

    #[tokio::test]
    async fn failed_uri_effect_keeps_only_the_earlier_local_write() {
        use crate::tool::{PermissionModel, PermissionPlane, PermissionPolicy, ToolCtx};

        let dir = tempfile::tempdir().unwrap();
        let wd = dir.path().canonicalize().unwrap();
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let scope = ToolScope {
            ctx: ToolCtx::new(
                wd.clone(),
                PermissionPlane::new(PermissionPolicy::with_mode(PermissionModel::Bypass)).0,
                CancellationToken::new(),
            ),
            name: "test".into(),
            metadata: Default::default(),
            expired: CancellationToken::new(),
            reserve: None,
            extend: Some(Arc::new({
                let captured = captured.clone();
                move |targets, write| {
                    assert!(write);
                    for target in targets {
                        let path = PathBuf::from(target);
                        if path.is_absolute() {
                            assert!(!path.exists());
                            captured.lock().unwrap().push(path);
                        }
                    }
                    Box::pin(async { Ok(()) })
                }
            })),
            effects: Default::default(),
            reverse_calls: Default::default(),
            permit: Default::default(),
        };
        let call = Incoming::for_test(CallOptions::default());
        let mut req = Request::default();
        let mut reply = Request::default();
        let first = text_att(&mut req, "partial".into()).unwrap();
        let second = json(&mut req, &serde_json::json!({})).unwrap();
        for (uri, content) in [("local://first", first), ("local://second", second)] {
            let effect = h::tool_effect::Effect::WriteUri(h::UriWriteEffect {
                uri: uri.into(),
                content: Some(content),
            });
            let result = apply_effect(&call, &scope, &mut req, &mut reply, Some(effect)).await;
            if uri == "local://first" {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().code, STATUS_INVALID_ARGUMENT);
            }
        }
        let first = wd.join(".hya/local/first");
        assert_eq!(std::fs::read_to_string(&first).unwrap(), "partial");
        assert_eq!(*captured.lock().unwrap(), [first]);
    }

    #[tokio::test]
    async fn tool_can_append_its_own_extension_only_with_its_calling_turns_fence() {
        use crate::tool::{PermissionPlane, PermissionPolicy, ToolCtx};

        let id = "third-party/tool";
        let session = SessionId::new();
        let claim = ActorClaim {
            actor_id: session,
            epoch: ActorEpoch::from_storage(3),
            owner_run_id: p::OwnerRunId::new(),
        };
        let fence = super::super::exports::wire_actor_claim(claim, id);
        let mut ctx = ToolCtx::new(
            std::env::temp_dir(),
            PermissionPlane::new(PermissionPolicy::default()).0,
            CancellationToken::new(),
        );
        ctx.session = Some(session);
        ctx.operation = ctx.operation.with_actor_claim(Some(claim));
        let tool = Arc::new(ToolScope {
            ctx,
            name: "test".into(),
            metadata: bundle::ToolCallContext {
                session: session.to_string(),
                fence: Some(fence.clone()),
                ..Default::default()
            },
            expired: CancellationToken::new(),
            reserve: None,
            extend: None,
            effects: Default::default(),
            reverse_calls: Default::default(),
            permit: Default::default(),
        });
        let appended = Arc::new(AtomicUsize::new(0));
        let host = Arc::new(CountingHost {
            appended: appended.clone(),
        });
        let dispatch = runtime_host_rpc(id, host, None).dispatch.unwrap();
        let append = |target: SessionId, bundle: &str, fence: w::SessionFence| {
            let call = Incoming::for_test(CallOptions {
                interface_id: session_store::ID,
                method_id: session_store::APPEND_EXTENSION_EVENT.id.method,
                encoding: ENCODING_PROTOBUF,
                context_token: 1,
                budget_ns: 0,
                deadline_mono_ns: 0,
            });
            call.set_test_scope(super::super::control::Scope {
                tool: Some(tool.clone()),
                ..Default::default()
            });
            let mut pkt = Packet::<_, Attachment>::new(h::AppendExtensionEventRequest {
                session: target.to_string(),
                bundle: bundle.into(),
                kind: "note".into(),
                fence: Some(fence),
                payload: None,
            });
            pkt.message.payload = Some(json(&mut pkt, &serde_json::json!({})).unwrap());
            dispatch(call, pkt.encode(ENCODING_PROTOBUF).unwrap())
        };
        assert_eq!(append(session, id, fence.clone()).await.code, STATUS_OK);
        assert_ne!(
            append(SessionId::new(), id, fence.clone()).await.code,
            STATUS_OK
        );
        assert_eq!(
            append(session, "other/tool", fence.clone()).await.code,
            STATUS_PERMISSION_DENIED
        );
        let mut stale = fence.clone();
        stale.epoch -= 1;
        assert_ne!(append(session, id, stale).await.code, STATUS_OK);
        tool.expired.cancel();
        assert_eq!(append(session, id, fence).await.code, STATUS_CANCELLED);
        assert_eq!(appended.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn append_events_denies_kernel_owned_events_and_accepts_extensions() {
        use w::event::Payload;

        let appended = Arc::new(AtomicUsize::new(0));
        let host: Arc<dyn abi::HostRuntime> = Arc::new(CountingHost {
            appended: Arc::clone(&appended),
        });
        let rpc = runtime_host_rpc("third-party/bundle", host, None);
        let dispatch = rpc.dispatch.expect("dispatch installed");
        let sess = SessionId::new();
        let append = |payload: Option<Payload>| {
            let mut pkt = Packet::<_, Attachment>::new(h::AppendEventsRequest {
                session: sess.to_string(),
                fence: None,
                events: vec![],
            });
            let payload = payload.unwrap_or_else(|| {
                Payload::Extension(w::EventExtension {
                    bundle: "third-party/bundle".into(),
                    kind: "note".into(),
                    payload: Some(
                        pkt.attach(Attachment::Bytes {
                            media: MEDIA_JSON,
                            data: b"{}".to_vec(),
                        })
                        .unwrap(),
                    ),
                })
            });
            pkt.message.events.push(w::Event {
                payload: Some(payload),
            });
            let call = Incoming::for_test(CallOptions {
                interface_id: session_store::ID,
                method_id: session_store::APPEND_EVENTS.id.method,
                encoding: ENCODING_PROTOBUF,
                context_token: 0,
                budget_ns: 0,
                deadline_mono_ns: 0,
            });
            dispatch(call, pkt.encode(ENCODING_PROTOBUF).unwrap())
        };
        for payload in [
            Payload::SessionPermissionModeSet(w::SessionPermissionModeSet {
                mode: "yolo".into(),
            }),
            Payload::SessionArchived(w::SessionArchived::default()),
            Payload::SessionUnarchived(w::Empty {}),
            Payload::TurnBindingRecorded(w::TurnBindingRecorded::default()),
        ] {
            let denied = append(Some(payload)).await;
            assert_eq!(denied.code, STATUS_PERMISSION_DENIED, "{}", denied.message);
            assert_eq!(appended.load(Ordering::SeqCst), 0);
        }
        assert_eq!(append(None).await.code, STATUS_OK);
        assert_eq!(appended.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn append_events_rejects_oversized_response_before_persisting() {
        let appended = Arc::new(AtomicUsize::new(0));
        let host: Arc<dyn abi::HostRuntime> = Arc::new(CountingHost {
            appended: Arc::clone(&appended),
        });
        let rpc = runtime_host_rpc("test/bundle", host, None);
        let dispatch = rpc.dispatch.expect("dispatch installed");
        let sess = SessionId::new();

        for encoding in [ENCODING_PROTOBUF, ENCODING_PROTOJSON] {
            // Many tiny `SessionTitled` events fit inside the 64 KiB request
            // channel limit, yet their encoded `AppendEventsResponse` envelopes
            // (adding seq + ts_millis + wrapper per event) exceed 64 KiB.
            let count = if encoding == ENCODING_PROTOBUF {
                1_800
            } else {
                900
            };
            let req = h::AppendEventsRequest {
                session: sess.to_string(),
                fence: None,
                events: (0..count)
                    .map(|_| w::Event {
                        payload: Some(w::event::Payload::SessionTitled(w::SessionTitled {
                            title: "t".into(),
                        })),
                    })
                    .collect(),
            };
            let pkt = Packet::<_, Attachment>::new(req).encode(encoding).unwrap();
            assert!(
                pkt.message.len() <= HOST_MESSAGE_BYTES,
                "request ({}) must fit inside 64 KiB limit for encoding {encoding}",
                pkt.message.len()
            );

            let call = Incoming::for_test(CallOptions {
                interface_id: session_store::ID,
                method_id: session_store::APPEND_EVENTS.id.method,
                encoding,
                context_token: 0,
                budget_ns: 0,
                deadline_mono_ns: 0,
            });
            let reply = dispatch(call, pkt).await;
            assert_eq!(
                reply.code, STATUS_RESOURCE_EXHAUSTED,
                "oversized append_events response must fail with RESOURCE_EXHAUSTED (encoding={encoding})"
            );
            assert_eq!(
                appended.load(Ordering::SeqCst),
                0,
                "append_events must not persist any event when response would exceed 64 KiB (encoding={encoding})"
            );
        }

        // A smaller batch that fits within the 64 KiB response budget succeeds.
        let small_req = h::AppendEventsRequest {
            session: sess.to_string(),
            fence: None,
            events: (0..5)
                .map(|i| w::Event {
                    payload: Some(w::event::Payload::SessionTitled(w::SessionTitled {
                        title: format!("ok-{i}"),
                    })),
                })
                .collect(),
        };
        let pkt = Packet::<_, Attachment>::new(small_req)
            .encode(ENCODING_PROTOBUF)
            .unwrap();
        let call = Incoming::for_test(CallOptions {
            interface_id: session_store::ID,
            method_id: session_store::APPEND_EVENTS.id.method,
            encoding: ENCODING_PROTOBUF,
            context_token: 0,
            budget_ns: 0,
            deadline_mono_ns: 0,
        });
        let reply = dispatch(call, pkt).await;
        assert_eq!(reply.code, STATUS_OK);
        assert_eq!(appended.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn bundle_event_subscription_never_sees_compaction_progress() {
        use crate::tool::rewrite::CompactionHooks;

        let engine = crate::engine::engine::read_in_code_tests::engine().await;
        let session = SessionId::new();
        // `event_bus.subscribe` without `event_kinds`, fed as the backend feeds it.
        let filter = Arc::new(Filter {
            sessions: HashSet::from([session]),
            kinds: HashSet::new(),
            owners: HashSet::new(),
        });
        let interest = Arc::clone(&filter);
        let receiver = engine
            .bus()
            .subscribe_filtered(Arc::new(move |e| interest.matches(e)));
        let mut obs = Observations {
            receiver,
            filter,
            replay: None,
            catching_up: false,
            delivery: DELIVERY_LOSSLESS_ORDERED,
            host: Arc::new(CountingHost {
                appended: Arc::new(AtomicUsize::new(0)),
            }),
        };
        let mut stream = engine.bus().subscribe_session_arc(session);

        // One compaction: its start frame, then its end frame.
        drop(CompactionHooks::before(&engine, session, 0, false).await);
        engine.publish_envelope(p::Envelope {
            seq: p::EventSeq(1),
            ts_millis: 0,
            event: p::Event::SessionTitled {
                session,
                title: "after compaction".into(),
            },
        });

        let mut frames = 0;
        while stream.try_recv().is_ok() {
            frames += 1;
        }
        assert_eq!(frames, 3, "host stream: start, end, and the event");
        let items = obs.next().await.unwrap();
        assert_eq!(items.len(), 1, "bundle feed: only the event");
        assert!(matches!(items[0].event, p::Event::SessionTitled { .. }));
        self::ok_with(|out: &mut Request<stream::ObserverEvent>| {
            out.message.envelope = Some(bounded_envelope(out, &items[0], ENCODING_PROTOBUF)?);
            Ok(())
        })
        .expect("the subscription can encode everything it receives");
    }
}

rpc_impl! { interactions {
    list_interactions(self, _c, r: h::ListInteractionsRequest) -> h::ListInteractionsResponse => {
        ok(h::ListInteractionsResponse { interactions: self.host.list_interactions(&self.bundle, r.message.session.as_deref().map(parse).transpose()?).await.he()? })
    },
    respond_interaction(self, _c, r: h::RespondInteractionRequest) -> w::Empty => {
        self.host.respond_interaction(&self.bundle, r.message).await.he()?;
        Ok(Packet::default())
    },
}}
