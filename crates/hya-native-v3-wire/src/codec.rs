//! Conversions between the domain model and the generated v3 transport.

use super::{Attachment, domain as p};
use hya_native_v3_wire::ffi::{
    MEDIA_JSON, MEDIA_OPAQUE, MEDIA_TEXT, STATUS_INTERNAL, STATUS_INVALID_ARGUMENT,
    STATUS_RESOURCE_EXHAUSTED,
};
use hya_native_v3_wire::rpc::{CallError, Packet};
use hya_native_v3_wire::wire::{self as w, host as h};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

type Request<M> = Packet<M, Attachment>;
type Result<T> = std::result::Result<T, CallError>;
const INLINE_TEXT_BYTES: usize = 1024;
/// Default cumulative inline text budget across a single encoded packet.
pub const PACKET_INLINE_TEXT_BUDGET: usize = 16 * 1024;

/// Attachment storage the codec reads and fills.
pub trait CodecAttachment: Sized {
    /// Wrap bytes the receiver may keep beyond the call.
    fn owned(media: u32, bytes: Vec<u8>) -> Self;
    /// Wrap bytes the receiver only reads during the call.
    fn borrowed(media: u32, bytes: Vec<u8>) -> Self {
        Self::owned(media, bytes)
    }
    /// Wire media tag.
    fn media(&self) -> u32;
    /// Attached bytes.
    fn bytes(&self) -> &[u8];
}

fn err(code: u32, msg: impl Into<String>) -> CallError {
    CallError {
        code,
        message: msg.into(),
        detail: Vec::new(),
    }
}
/// An `INVALID_ARGUMENT` error.
pub fn invalid(msg: impl Into<String>) -> CallError {
    err(STATUS_INVALID_ARGUMENT, msg)
}
/// Require a present field.
pub fn required<T>(v: Option<T>, field: &str) -> Result<T> {
    v.ok_or_else(|| invalid(format!("missing {field}")))
}
/// Parse a string field such as an id.
pub fn parse<T: std::str::FromStr>(v: &str) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    v.parse().map_err(|e: T::Err| invalid(e.to_string()))
}
fn push_att(atts: &mut Vec<Attachment>, a: Attachment) -> Result<w::AttachmentRef> {
    let index = u32::try_from(atts.len()).map_err(|_| STATUS_RESOURCE_EXHAUSTED)?;
    atts.push(a);
    Ok(w::AttachmentRef { index })
}
fn get_att<'a>(atts: &'a [Attachment], r: &w::AttachmentRef) -> Result<(u32, &'a [u8])> {
    let d = atts
        .get(r.index as usize)
        .ok_or_else(|| CallError::from(STATUS_INVALID_ARGUMENT))?;
    Ok((d.media(), d.bytes()))
}
/// Resolve a reference to its media tag and bytes.
pub fn attachment<'a, M>(pkt: &'a Request<M>, r: &w::AttachmentRef) -> Result<(u32, &'a [u8])> {
    get_att(&pkt.attachments, r)
}
fn attach_json_bytes(
    atts: &mut Vec<Attachment>,
    b: Vec<u8>,
    borrowed: bool,
) -> Result<w::AttachmentRef> {
    push_att(
        atts,
        if borrowed {
            Attachment::borrowed(MEDIA_JSON, b)
        } else {
            Attachment::owned(MEDIA_JSON, b)
        },
    )
}
fn attach_json(
    atts: &mut Vec<Attachment>,
    v: &impl Serialize,
    borrowed: bool,
) -> Result<w::AttachmentRef> {
    let b = serde_json::to_vec(v).map_err(|e| err(STATUS_INTERNAL, e.to_string()))?;
    attach_json_bytes(atts, b, borrowed)
}
fn opt_json(
    atts: &mut Vec<Attachment>,
    v: &Option<impl Serialize>,
    borrowed: bool,
) -> Result<Option<w::AttachmentRef>> {
    v.as_ref()
        .map(|x| attach_json(atts, x, borrowed))
        .transpose()
}
fn json_atts(atts: &mut Vec<Attachment>, v: &impl Serialize) -> Result<w::AttachmentRef> {
    attach_json(atts, v, false)
}
/// Attach a serializable value as an exact JSON payload.
pub fn json<M>(pkt: &mut Request<M>, v: &impl Serialize) -> Result<w::AttachmentRef> {
    json_atts(&mut pkt.attachments, v)
}
fn decode_body_atts<T: DeserializeOwned>(
    atts: &[Attachment],
    r: &Option<w::AttachmentRef>,
) -> Result<Option<T>> {
    r.as_ref()
        .map(|r| {
            let (media, bytes) = get_att(atts, r)?;
            if media != MEDIA_JSON {
                return Err(invalid("expected a JSON attachment"));
            }
            serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))
        })
        .transpose()
}
/// Read a JSON attachment, checking its media tag and reference.
pub fn decode_body<M, T: DeserializeOwned>(
    pkt: &Request<M>,
    r: &Option<w::AttachmentRef>,
) -> Result<Option<T>> {
    decode_body_atts(&pkt.attachments, r)
}
fn body_atts(atts: &[Attachment], r: &Option<w::AttachmentRef>) -> Result<Value> {
    Ok(decode_body_atts(atts, r)?.unwrap_or(Value::Null))
}
/// Read an optional JSON attachment, `null` when absent.
pub fn body<M>(pkt: &Request<M>, r: &Option<w::AttachmentRef>) -> Result<Value> {
    body_atts(&pkt.attachments, r)
}
fn decode_envelope_atts(atts: &[Attachment], v: w::Envelope) -> Result<p::Envelope> {
    Ok(p::Envelope {
        seq: p::EventSeq(v.seq),
        ts_millis: v.timestamp_millis,
        event: decode_event_atts(atts, parse(&v.session)?, required(v.event, "event")?)?,
    })
}
/// Decode an event-log envelope in the enclosing packet's attachment scope.
pub fn decode_envelope<M>(pkt: &Request<M>, v: w::Envelope) -> Result<p::Envelope> {
    decode_envelope_atts(&pkt.attachments, v)
}
fn encode_envelope_atts(atts: &mut Vec<Attachment>, v: &p::Envelope) -> Result<w::Envelope> {
    Ok(w::Envelope {
        session: v
            .event
            .session()
            .map(|id| id.to_string())
            .unwrap_or_default(),
        seq: v.seq.0,
        timestamp_millis: v.ts_millis,
        event: Some(encode_event_atts(atts, &v.event)?),
    })
}
/// Encode a log envelope and append any referenced attachments.
pub fn encode_envelope<M>(pkt: &mut Request<M>, v: &p::Envelope) -> Result<w::Envelope> {
    encode_envelope_atts(&mut pkt.attachments, v)
}
/// Read the complete prepared asset model.
pub fn decode_bundle<M>(pkt: &Request<M>, b: &h::BundleDescriptor) -> Result<p::bundle::Bundle> {
    required(
        decode_body_atts(&pkt.attachments, &b.manifest)?,
        "prepared bundle manifest",
    )
}
/// Convert a domain model reference to the native wire shape.
pub fn model(v: &p::ModelRef) -> w::ModelRef {
    let (provider, model) = v.as_str().split_once('/').unwrap_or(("", v.as_str()));
    w::ModelRef {
        provider: provider.into(),
        model: model.into(),
        reasoning: None,
    }
}
/// Convert a v3 provider/model pair to a domain model reference.
pub fn model_ref(v: &w::ModelRef) -> p::ModelRef {
    if v.provider.is_empty() {
        v.model.clone().into()
    } else {
        format!("{}/{}", v.provider, v.model).into()
    }
}
fn attached_event_atts(atts: &mut Vec<Attachment>, kind: &str, v: &p::Event) -> Result<w::Event> {
    Ok(w::Event {
        payload: Some(w::event::Payload::AttachedEvent(w::AttachedEvent {
            kind: kind.to_owned(),
            json: Some(json_atts(atts, v)?),
        })),
    })
}
/// Encode an event as its JSON body tagged with the event kind.
pub fn attached_event<M>(pkt: &mut Request<M>, kind: &str, v: &p::Event) -> Result<w::Event> {
    attached_event_atts(&mut pkt.attachments, kind, v)
}

macro_rules! enum_codec {
    ($($vis:vis $enc:ident, $dec:ident, $wire:path, $dom:path => [$($v:ident),+]);* $(;)?) => {$(
        #[doc = concat!("Encode ", stringify!($dom), ".")]
        $vis fn $enc(value: $dom) -> i32 { use {$dom as D, $wire as W}; match value { $(D::$v => W::$v as i32),+ } }
        #[doc = concat!("Decode ", stringify!($wire), ".")]
        $vis fn $dec(value: i32) -> Result<$dom> {
            use {$dom as D, $wire as W};
            match W::try_from(value).ok() { $(Some(W::$v) => Ok(D::$v),)+ _ => Err(invalid(concat!("invalid ", stringify!($wire)))) }
        }
        impl WireField<i32> for $dom {
            fn to_wire(&self, _: &mut Vec<Attachment>) -> Result<i32> { Ok($enc(*self)) }
            fn from_wire(_: &[Attachment], w: i32) -> Result<Self> { $dec(w) }
        }
    )*};
}
enum_codec! {
    pub role, decode_role, w::MessageRole, p::Role => [System, User, Assistant];
    pub finish, decode_finish, w::FinishReason, p::FinishReason => [Stop, Length, ToolCalls, Cancelled, Error, Refusal];
    pub cause, decode_cause, w::FinishCause, p::FinishCause => [UserCancel, Shutdown, LeaderFailed, Interrupted, ProviderError, Archived, Other];
    pub purpose, decode_purpose, w::UsagePurpose, p::UsagePurpose => [Turn, Title, Compaction, Other];
    pub session_kind, decode_session_kind, w::SessionKind, p::SessionKind => [Project, Temporary];
    pub todo_status, decode_todo_status, w::TodoStatus, p::TodoStatus => [Pending, InProgress, Blocked, Completed];
    pub compaction, decode_compaction, w::CompactionStrategy, p::event::CompactionStrategy => [Native, LocalSummarizer, SnapCompact, Handoff, Rewrite];
    agent_role, decode_agent_role, h::AgentRole, p::bundle::AgentRole => [Main, Child];
    handoff_policy, decode_handoff_policy, h::HandoffPolicy, p::bundle::HandoffPolicy => [Model, Deterministic];
}

macro_rules! bi_usage {
    ($($f:ident),+) => {
        /// Encode domain token counters.
        pub fn usage(v: p::TokenUsage) -> w::TokenUsage { w::TokenUsage { $($f: v.$f),+ } }
        /// Decode v3 token counters.
        pub fn decode_usage(v: w::TokenUsage) -> p::TokenUsage { p::TokenUsage { $($f: v.$f),+ } }
    };
}
bi_usage!(
    input,
    output,
    cache_read,
    cache_write,
    reasoning,
    reasoning_unknown
);

fn utf8(v: Vec<u8>) -> Result<String> {
    String::from_utf8(v).map_err(|e| invalid(e.to_string()))
}
fn nz<T>(raw: i32, f: fn(i32) -> Result<T>) -> Result<Option<T>> {
    (raw != 0).then(|| f(raw)).transpose()
}
fn decode_text(atts: &[Attachment], inline: &str, r: &Option<w::AttachmentRef>) -> Result<String> {
    let Some(r) = r else {
        return Ok(inline.to_owned());
    };
    let (media, data) = get_att(atts, r)?;
    if !inline.is_empty() || media != MEDIA_TEXT {
        return Err(invalid("expected a single text body"));
    }
    utf8(data.to_vec())
}
fn borrowed_text(
    atts: &mut Vec<Attachment>,
    v: &str,
    inline_budget: &mut usize,
) -> Result<(String, Option<w::AttachmentRef>)> {
    if v.len() <= INLINE_TEXT_BYTES && v.len() <= *inline_budget {
        *inline_budget -= v.len();
        Ok((v.to_owned(), None))
    } else {
        Ok((
            String::new(),
            Some(push_att(
                atts,
                Attachment::borrowed(MEDIA_TEXT, v.as_bytes().to_vec()),
            )?),
        ))
    }
}

/// Encode a projected tool state with optional bodies.
pub fn tool_state<M>(
    pkt: &mut Request<M>,
    s: &p::ToolPartState,
    bodies: bool,
) -> Result<w::ToolPartState> {
    encode_tool_state(&mut pkt.attachments, s, bodies, false)
}
fn encode_tool_state(
    atts: &mut Vec<Attachment>,
    state: &p::ToolPartState,
    bodies: bool,
    borrowed: bool,
) -> Result<w::ToolPartState> {
    use {p::ToolPartState as S, w::ToolPartPhase as P};
    let (phase, input) = match state {
        S::Pending { input } => (P::Pending, input),
        S::Running { input } => (P::Running, input),
        S::Completed { input, .. } => (P::Completed, input),
        S::Error { input, .. } => (P::Error, input),
    };
    let mut wire = w::ToolPartState {
        phase: phase as i32,
        ..Default::default()
    };
    if bodies {
        wire.input = Some(attach_json(atts, input, borrowed)?);
        match state {
            S::Completed {
                output, time_ms, ..
            } => {
                wire.output = Some(attach_json(atts, output, borrowed)?);
                wire.time_millis = Some(*time_ms);
            }
            S::Error { message, value, .. } => {
                wire.error_message = Some(message.clone());
                wire.error_value = opt_json(atts, value, borrowed)?;
            }
            _ => {}
        }
    }
    Ok(wire)
}
fn decode_tool_state(
    atts: &[Attachment],
    state: &w::ToolPartState,
    empty_err: bool,
) -> Result<p::ToolPartState> {
    use {p::ToolPartState as S, w::ToolPartPhase as P};
    let input = body_atts(atts, &state.input)?;
    Ok(match P::try_from(state.phase).ok() {
        Some(P::Pending) => S::Pending { input },
        Some(P::Running) => S::Running { input },
        Some(P::Completed) => S::Completed {
            input,
            output: body_atts(atts, &state.output)?,
            time_ms: state.time_millis.unwrap_or_default(),
        },
        Some(P::Error) => S::Error {
            input,
            message: if empty_err {
                state.error_message.clone().unwrap_or_default()
            } else {
                required(state.error_message.clone(), "tool error message")?
            },
            value: decode_body_atts(atts, &state.error_value)?,
        },
        _ => return Err(invalid("invalid tool state")),
    })
}

enum WirePart {
    Text(p::PartId, String),
    Reasoning(p::PartId, String, Option<String>, Option<Value>),
    Tool(
        p::PartId,
        p::ToolCallId,
        p::ToolName,
        p::ToolPartState,
        Option<String>,
        Option<Value>,
    ),
    Media(p::PartId, String, String, Option<String>),
}
fn decode_part(atts: &[Attachment], part: &w::MessagePart, empty_err: bool) -> Result<WirePart> {
    use w::message_part::Content;
    let id = parse(&part.part_id)?;
    Ok(match required(part.content.as_ref(), "message part")? {
        Content::Text(t) => WirePart::Text(id, t.clone()),
        Content::TextBody(r) => WirePart::Text(id, decode_text(atts, "", &Some(*r))?),
        Content::Reasoning(r) => WirePart::Reasoning(
            id,
            decode_text(atts, &r.text, &r.text_body)?,
            r.reason.clone(),
            decode_body_atts(atts, &r.provider_data)?,
        ),
        Content::Tool(t) => WirePart::Tool(
            id,
            parse(&t.call_id)?,
            t.name.clone().into(),
            decode_tool_state(atts, required(t.state.as_ref(), "tool state")?, empty_err)?,
            t.eviction_notice.clone(),
            decode_body_atts(atts, &t.provider_data)?,
        ),
        Content::Media(m) => {
            let data = match &m.data {
                Some(r) => utf8(get_att(atts, r)?.1.to_vec())?,
                None => required(m.uri.clone(), "media data or URI")?,
            };
            WirePart::Media(id, m.media_type.clone(), data, m.filename.clone())
        }
    })
}

fn encode_part(
    atts: &mut Vec<Attachment>,
    part: &p::Part,
    inline_budget: &mut usize,
) -> Result<w::MessagePart> {
    use w::message_part::Content;
    let (id, content) = match part {
        p::Part::Text { id, text } => {
            let (i, a) = borrowed_text(atts, text, inline_budget)?;
            (id, a.map_or(Content::Text(i), Content::TextBody))
        }
        p::Part::Reasoning {
            id,
            text,
            provider_data,
        } => {
            let (text, text_body) = borrowed_text(atts, text, inline_budget)?;
            (
                id,
                Content::Reasoning(w::ReasoningPart {
                    text,
                    text_body,
                    reason: None,
                    provider_data: opt_json(atts, provider_data, true)?,
                }),
            )
        }
        p::Part::Media {
            id,
            media_type,
            data,
            filename,
        } => (
            id,
            Content::Media(w::MediaPart {
                media_type: media_type.clone(),
                filename: filename.clone(),
                data: Some(push_att(
                    atts,
                    Attachment::borrowed(MEDIA_TEXT, data.as_bytes().to_vec()),
                )?),
                ..Default::default()
            }),
        ),
        p::Part::Tool {
            id,
            call_id,
            name,
            state,
            provider_data,
        } => (
            id,
            Content::Tool(w::ToolPart {
                call_id: call_id.to_string(),
                name: name.to_string(),
                state: Some(encode_tool_state(atts, state, true, true)?),
                provider_data: opt_json(atts, provider_data, true)?,
                eviction_notice: None,
            }),
        ),
    };
    Ok(w::MessagePart {
        part_id: id.to_string(),
        content: Some(content),
    })
}

struct MsgHead {
    id: p::MessageId,
    role: p::Role,
    agent: Option<p::AgentName>,
    model: Option<p::ModelRef>,
    last_step_start: Option<usize>,
    finish: Option<p::FinishReason>,
    tokens: Option<p::TokenUsage>,
}
fn decode_head(v: &w::Message) -> Result<MsgHead> {
    Ok(MsgHead {
        id: parse(&v.message_id)?,
        role: decode_role(v.role)?,
        agent: v.agent.clone().map(Into::into),
        model: v.model.as_ref().map(model_ref),
        last_step_start: v.last_step_start.map(|x| x as usize),
        finish: nz(v.finish, decode_finish)?,
        tokens: v.tokens.map(decode_usage),
    })
}

fn encode_message_atts(
    atts: &mut Vec<Attachment>,
    value: &p::Message,
    inline_budget: &mut usize,
) -> Result<w::Message> {
    let mut wire = w::Message {
        message_id: value.id().to_string(),
        ..Default::default()
    };
    let parts = match value {
        p::Message::System { content, .. } => {
            wire.role = w::MessageRole::System as i32;
            let (inline, att) = borrowed_text(atts, content, inline_budget)?;
            (wire.system_content, wire.system_body) = (att.is_none().then_some(inline), att);
            return Ok(wire);
        }
        p::Message::User { parts, .. } => {
            wire.role = w::MessageRole::User as i32;
            parts
        }
        p::Message::Assistant {
            parts,
            agent,
            model: m,
            last_step_start,
            last_round,
            finish: f,
            tokens,
            ..
        } => {
            wire.role = w::MessageRole::Assistant as i32;
            (
                wire.agent,
                wire.model,
                wire.last_step_start,
                wire.last_round,
                wire.finish,
                wire.tokens,
            ) = (
                Some(agent.to_string()),
                Some(model(m)),
                last_step_start.map(|o| o as u64),
                last_round.map(usage),
                f.map_or(0, finish),
                tokens.map(usage),
            );
            parts
        }
    };
    wire.parts = parts
        .iter()
        .map(|pt| encode_part(atts, pt, inline_budget))
        .collect::<Result<_>>()?;
    Ok(wire)
}

/// Encode a normalized message, spilling bodies beyond the per-part limit or
/// remaining packet inline text budget into call attachments.
pub fn encode_message_with_budget<M>(
    pkt: &mut Request<M>,
    value: &p::Message,
    inline_budget: &mut usize,
) -> Result<w::Message> {
    encode_message_atts(&mut pkt.attachments, value, inline_budget)
}

/// Encode a normalized message, putting large bodies in call attachments.
pub fn encode_message<M>(pkt: &mut Request<M>, value: &p::Message) -> Result<w::Message> {
    let mut inline_budget = PACKET_INLINE_TEXT_BUDGET;
    encode_message_atts(&mut pkt.attachments, value, &mut inline_budget)
}

fn decode_message_atts(atts: &[Attachment], v: &w::Message) -> Result<p::Message> {
    let h = decode_head(v)?;
    let parts = v
        .parts
        .iter()
        .map(|pt| {
            Ok(match decode_part(atts, pt, false)? {
                WirePart::Text(id, text) => p::Part::Text { id, text },
                WirePart::Reasoning(id, text, _, provider_data) => p::Part::Reasoning {
                    id,
                    text,
                    provider_data,
                },
                WirePart::Tool(id, call_id, name, state, _, provider_data) => p::Part::Tool {
                    id,
                    call_id,
                    name,
                    state,
                    provider_data,
                },
                WirePart::Media(id, media_type, data, filename) => p::Part::Media {
                    id,
                    media_type,
                    data,
                    filename,
                },
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(match h.role {
        p::Role::User => p::Message::User { id: h.id, parts },
        p::Role::System => p::Message::System {
            id: h.id,
            content: if v.system_body.is_some() {
                decode_text(
                    atts,
                    v.system_content.as_deref().unwrap_or(""),
                    &v.system_body,
                )?
            } else {
                required(v.system_content.clone(), "system content")?
            },
        },
        p::Role::Assistant => p::Message::Assistant {
            id: h.id,
            parts,
            agent: required(h.agent, "agent")?,
            model: required(h.model, "model")?,
            last_step_start: h.last_step_start,
            last_round: v.last_round.map(decode_usage),
            finish: h.finish,
            tokens: h.tokens,
        },
    })
}

/// Decode a native message with its local attachment table.
pub fn decode_message<M>(pkt: &Request<M>, v: &w::Message) -> Result<p::Message> {
    decode_message_atts(&pkt.attachments, v)
}

pub use views::{decode_agent, decode_projection};

mod views {
    use super::*;

    /// Decode a complete agent descriptor.
    pub fn decode_agent(a: h::AgentDescriptor) -> Result<p::bundle::PreparedAgent> {
        let (pol, res) = (
            required(a.model_policy, "agent model policy")?,
            required(a.resources, "agent resources")?,
        );
        Ok(p::bundle::PreparedAgent {
            id: a.name.into(),
            description: a.description,
            role: decode_agent_role(a.role)?,
            handoff: decode_handoff_policy(a.handoff)?,
            color: a.color,
            prompt: a.system,
            prompt_source: a.prompt_source.map(utf8).transpose()?,
            prompt_digest: a.prompt_digest,
            model_policy: p::bundle::ModelPolicy {
                model: pol.model,
                category: pol.category,
                reasoning: pol.reasoning,
            },
            workdir: a.workdir.map(utf8).transpose()?,
            resource_view: p::bundle::ResourceView {
                allow: res.allow,
                deny: res.deny,
                aliases: res.aliases.into_iter().collect(),
                namespace: res.namespace,
            },
            can_spawn: a.can_spawn.into_iter().map(Into::into).collect(),
            private: a.private,
            advertise: a.advertise,
            hook_refs: a.hook_refs,
        })
    }

    /// Decode a bounded projection view.
    pub fn decode_projection<M>(
        pkt: &Request<M>,
        view: h::ProjectionView,
        enc: w::Encoding,
    ) -> Result<p::Projection> {
        decode_projection_atts(&pkt.attachments, view, enc)
    }

    fn decode_projection_atts(
        atts: &[Attachment],
        view: h::ProjectionView,
        enc: w::Encoding,
    ) -> Result<p::Projection> {
        let mut s = p::SessionProjection {
            kind: nz(view.session_kind, decode_session_kind)?.unwrap_or_default(),
            permission_mode: view.permission_mode,
            initial_context: view.initial_context,
            ephemeral: view.ephemeral,
            forked_from: WireField::from_wire(atts, view.forked_from)?,
            forked_before: WireField::from_wire(atts, view.forked_before)?,
            file_revision: view.file_revision,
            agent_model_overrides: view
                .agent_model_overrides
                .into_iter()
                .map(|(k, v)| (k, model_ref(&v)))
                .collect(),
            ..Default::default()
        };
        if let Some(m) = view.session {
            s.id = Some(parse(&m.session)?);
            s.parent = WireField::from_wire(atts, m.parent)?;
            s.agent = m.agent.map(Into::into);
            s.model = m.model.as_ref().map(model_ref);
            s.workdir = m.workdir.map(utf8).transpose()?;
            s.project = WireField::from_wire(atts, m.project)?;
            (s.title, s.metadata, s.archived) = (
                m.title,
                decode_body_atts(atts, &m.metadata)?,
                m.archived.then(|| 0.into()),
            );
        }
        for f in Vec::<p::event::FileStamp>::from_wire(atts, view.files)? {
            s.files.insert(f.path.clone(), f);
        }
        if let Some(t) = view.todos {
            (s.todo_last_id, s.todos) = (t.last_id, Some(WireField::from_wire(atts, t.items)?));
        }
        for row in view.usage {
            let (m, purp, u) = (
                model_ref(&required(row.model, "serving model")?),
                decode_purpose(row.purpose)?,
                required(row.usage, "usage totals")?,
            );
            let t = p::UsageTotals {
                input: u.input,
                output: u.output,
                cache_read: u.cache_read,
                cache_write: u.cache_write,
                reasoning: u.reasoning,
                reasoning_unknown_output: u.reasoning_unknown_output,
                rounds: u.calls,
            };
            s.usage.by_model.entry(m).or_default().merge(&t);
            s.usage.by_purpose.entry(purp).or_default().merge(&t);
        }
        s.messages = view
            .messages
            .into_iter()
            .map(|r| projected_message(atts, r, enc))
            .collect::<Result<_>>()?;
        let extensions = view
            .extensions
            .into_iter()
            .map(|r| Ok((r.bundle, body_atts(atts, &r.value)?)))
            .collect::<Result<_>>()?;
        Ok(p::Projection {
            session: p::SessionProjection {
                cost: decode_recorded_cost(view.cost)?,
                ..s
            },
            extensions,
            last_seq: view.through_seq,
        })
    }

    fn decode_recorded_cost(cost: Option<h::RecordedCost>) -> Result<p::CostTotal> {
        cost.map_or(Ok(p::CostTotal::default()), |cost| {
            Ok(p::CostTotal {
                amount: WireField::from_wire(&[], cost.amount)?,
                partial: cost.partial,
            })
        })
    }

    fn projected_message(
        atts: &[Attachment],
        row: h::ProjectedMessage,
        enc: w::Encoding,
    ) -> Result<p::MessageProjection> {
        let msg = match (row.message, row.message_body) {
            (Some(m), None) => m,
            (None, Some(r)) => {
                let (media, bytes) = get_att(atts, &r)?;
                if media
                    != if enc == w::Encoding::Protojson {
                        MEDIA_JSON
                    } else {
                        MEDIA_OPAQUE
                    }
                {
                    return Err(invalid(
                        "projected message media does not match call encoding",
                    ));
                }
                hya_native_v3_wire::rpc::decode_message(bytes, enc as u32)?
            }
            _ => return Err(invalid("expected one projected message body")),
        };
        let h = decode_head(&msg)?;
        let mut parts = Vec::with_capacity(msg.parts.len());
        for pt in &msg.parts {
            match decode_part(atts, pt, true)? {
                WirePart::Text(id, text) => parts.push(p::PartProjection::Text { id, text }),
                WirePart::Reasoning(id, text, reason, provider_data) => {
                    parts.push(p::PartProjection::Reasoning {
                        id,
                        text,
                        reason,
                        provider_data,
                    })
                }
                WirePart::Tool(id, call, name, state, eviction_notice, provider_data) => parts
                    .push(p::PartProjection::Tool {
                        id,
                        call,
                        name,
                        state,
                        eviction_notice,
                        provider_data,
                    }),
                WirePart::Media(..) => {}
            }
        }
        Ok(p::MessageProjection {
            id: h.id,
            role: h.role,
            agent: h.agent,
            model: h.model,
            finish: h.finish,
            tokens: h.tokens,
            last_step_start: h.last_step_start,
            time_created: row.created_millis,
            time_updated: row.updated_millis,
            config_generation: row.config_generation.map(p::ConfigGeneration::from_raw),
            cause: nz(row.finish_cause, decode_cause)?,
            usage: None,
            cost: decode_recorded_cost(row.cost)?,
            context_seq: 0,
            files: WireField::from_wire(atts, row.files)?,
            agents: WireField::from_wire(atts, row.agents)?,
            parts,
            folded_parts: row.folded_parts as usize,
            file_changes: row
                .file_changes
                .into_iter()
                .map(|r| {
                    let f = required(r.file, "file change")?;
                    Ok(p::FileChangeRecord {
                        call: WireField::from_wire(atts, r.call_id)?,
                        path: utf8(f.path)?,
                        before: WireField::from_wire(atts, f.before)?,
                        observed: f.observed,
                        pinned: f.pinned,
                    })
                })
                .collect::<Result<_>>()?,
            error: row.error.map(|e| p::MessageError {
                code: e.detail.map_or_else(|| e.code.to_string(), |d| d.reason),
                message: e.message,
            }),
        })
    }
}

trait WireField<W>: Sized {
    fn to_wire(&self, atts: &mut Vec<Attachment>) -> Result<W>;
    fn from_wire(atts: &[Attachment], w: W) -> Result<Self>;
}
impl<T: WireField<W>, W> WireField<Vec<W>> for Vec<T> {
    fn to_wire(&self, a: &mut Vec<Attachment>) -> Result<Vec<W>> {
        self.iter().map(|x| x.to_wire(a)).collect()
    }
    fn from_wire(a: &[Attachment], w: Vec<W>) -> Result<Self> {
        w.into_iter().map(|x| T::from_wire(a, x)).collect()
    }
}
impl<T: WireField<W>, W> WireField<Option<W>> for Option<T> {
    fn to_wire(&self, a: &mut Vec<Attachment>) -> Result<Option<W>> {
        self.as_ref().map(|x| x.to_wire(a)).transpose()
    }
    fn from_wire(a: &[Attachment], w: Option<W>) -> Result<Self> {
        w.map(|x| T::from_wire(a, x)).transpose()
    }
}
impl<T: WireField<W>, W> WireField<W> for Box<T> {
    fn to_wire(&self, a: &mut Vec<Attachment>) -> Result<W> {
        (**self).to_wire(a)
    }
    fn from_wire(a: &[Attachment], w: W) -> Result<Self> {
        T::from_wire(a, w).map(Box::new)
    }
}

macro_rules! wire_fields {
    (clone: [$($t:ty),*]; id: [$($id:ty),*]; nt: [$($nt:ty),*]; structs: [$($ds:path => $ws:ident { $($f:ident),+ }),* $(,)?];) => {
        $(impl WireField<$t> for $t { fn to_wire(&self, _: &mut Vec<Attachment>) -> Result<$t> { Ok(self.clone()) } fn from_wire(_: &[Attachment], w: $t) -> Result<Self> { Ok(w) } })*
        $(impl WireField<String> for $id { fn to_wire(&self, _: &mut Vec<Attachment>) -> Result<String> { Ok(self.to_string()) } fn from_wire(_: &[Attachment], w: String) -> Result<Self> { parse(&w) } })*
        $(impl WireField<String> for $nt { fn to_wire(&self, _: &mut Vec<Attachment>) -> Result<String> { Ok(self.0.clone()) } fn from_wire(_: &[Attachment], w: String) -> Result<Self> { Ok(w.into()) } })*
        $(impl WireField<w::$ws> for $ds {
            fn to_wire(&self, a: &mut Vec<Attachment>) -> Result<w::$ws> { Ok(w::$ws { $($f: self.$f.to_wire(a)?),+ }) }
            fn from_wire(a: &[Attachment], w: w::$ws) -> Result<Self> { Ok(Self { $($f: WireField::from_wire(a, w.$f)?),+ }) }
        })*
    };
}
wire_fields! {
    clone: [bool, u32, u64, i64, String];
    id: [p::SessionId, p::ProjectId, p::MessageId, p::PartId, p::ToolCallId, serde_json::Number];
    nt: [p::AgentName, p::ToolName];
    structs: [
        p::event::ViewRef => ViewRef { cut, request_sha256 },
        p::event::StepCut => StepCut { through_part, kept_head },
        p::TodoItem => TodoItem { id, content, status },
        p::revert::FileChange => FileChange { path, before, observed, pinned },
        p::event::FileStamp => FileStamp { path, mtime_ns, size },
        p::revert::FileRestore => FileRestore { path, restored, saved, observed, error, pinned },
    ];
}

macro_rules! wire_impl {
    ($($dom:ty => $wire:ty { |$s:ident, $ep:ident| $enc:expr; |$dp:ident, $w:ident| $dec:expr })*) => {$(
        impl WireField<$wire> for $dom {
            fn to_wire(&self, $ep: &mut Vec<Attachment>) -> Result<$wire> { let $s = self; $enc }
            fn from_wire($dp: &[Attachment], $w: $wire) -> Result<Self> { $dec }
        }
    )*};
}
wire_impl! {
    f64 => f64 { |s, _a| Ok(*s); |_a, w| if w.is_finite() && w >= 0.0 { Ok(w) } else { Err(invalid("invalid recorded cost")) } }
    String => Vec<u8> { |s, _a| Ok(s.as_bytes().to_vec()); |_a, w| utf8(w) }
    p::EventSeq => u64 { |s, _a| Ok(s.0); |_a, w| Ok(p::EventSeq(w)) }
    p::ModelRef => w::ModelRef { |s, _a| Ok(model(s)); |_a, w| Ok(model_ref(&w)) }
    p::ModelRef => Option<w::ModelRef> { |s, _a| Ok(Some(model(s))); |_a, w| Ok(model_ref(required(w.as_ref(), "model")?)) }
    Value => w::AttachmentRef { |s, a| json_atts(a, s); |a, w| body_atts(a, &Some(w)) }
    Value => Option<w::AttachmentRef> { |s, a| Ok(Some(json_atts(a, s)?)); |a, w| body_atts(a, &w) }
    p::permission::ToolAuthorization => w::AttachmentRef { |s, a| json_atts(a, s); |a, w| required(decode_body_atts(a, &Some(w))?, "tool authorization") }
    p::ConfigGeneration => u64 { |s, _a| Ok(s.get()); |_a, w| serde_json::from_value(Value::from(w)).map_err(|e| invalid(e.to_string())) }
    p::TokenUsage => w::TokenUsage { |s, _a| Ok(usage(*s)); |_a, w| Ok(decode_usage(w)) }
    p::TokenUsage => Option<w::TokenUsage> { |s, _a| Ok(Some(usage(*s))); |_a, w| Ok(decode_usage(required(w, "tokens")?)) }
    p::ToolPartState => Option<w::ToolPartState> { |s, a| Ok(Some(encode_tool_state(a, s, true, false)?)); |a, w| decode_tool_state(a, required(w.as_ref(), "tool state")?, false) }
    p::revert::FileState => Option<w::FileState> {
        |s, _a| Ok(Some(match s {
            p::revert::FileState::Absent => w::FileState { kind: w::FileStateKind::Absent as i32, ..Default::default() },
            p::revert::FileState::Stored { hash, size } => w::FileState { kind: w::FileStateKind::Stored as i32, hash: Some(hash.clone()), size: Some(*size), reason: None },
            p::revert::FileState::Omitted { size, reason } => w::FileState { kind: w::FileStateKind::Omitted as i32, hash: None, size: Some(*size), reason: Some(reason.clone()) },
        }));
        |_a, w| {
            let v = required(w, "file state")?;
            match w::FileStateKind::try_from(v.kind) {
                Ok(w::FileStateKind::Absent) => Ok(p::revert::FileState::Absent),
                Ok(w::FileStateKind::Stored) => Ok(p::revert::FileState::Stored { hash: required(v.hash, "file hash")?, size: required(v.size, "file size")? }),
                Ok(w::FileStateKind::Omitted) => Ok(p::revert::FileState::Omitted { size: v.size.unwrap_or_default(), reason: required(v.reason, "file omission reason")? }),
                _ => Err(invalid("invalid file state kind")),
            }
        }
    }
}

macro_rules! event_codec {
    (@mk $atts:ident, $wt:ident; $($f:ident),*) => { w::$wt { $($f: $f.to_wire($atts)?,)* } };
    (@mk $atts:ident, $_dv:ident $wt:ident; $($f:ident),*) => { w::$wt { $($f: $f.to_wire($atts)?,)* } };
    (empty: [$($ev:ident),*]; attached: [$($av:ident => $ak:literal),*]; structs: [$($dv:ident $(($wt:ident))?: [$($f:ident),*]),* $(,)?];) => {
        fn encode_event_atts(atts: &mut Vec<Attachment>, value: &p::Event) -> Result<w::Event> {
            use w::event::Payload;
            let payload = match value {
                $(p::Event::$ev { .. } => Payload::$ev(w::Empty {}),)*
                $(p::Event::$av { .. } => return attached_event_atts(atts, $ak, value),)*
                $(p::Event::$dv { $($f,)* .. } => Payload::$dv(event_codec!(@mk atts, $dv $($wt)?; $($f),*)),)*
                p::Event::SessionArchived { archived, .. } => Payload::SessionArchived(w::SessionArchived { archived_number: archived.to_string() }),
                p::Event::Error { code, message, failed_message, .. } => Payload::Error(w::EventError { code: code.clone(), message: message.clone(), failed_message: failed_message.to_wire(atts)? }),
            };
            Ok(w::Event { payload: Some(payload) })
        }
        /// Encode an event and append any referenced attachments.
        pub fn encode_event<M>(pkt: &mut Request<M>, value: &p::Event) -> Result<w::Event> {
            encode_event_atts(&mut pkt.attachments, value)
        }
        fn decode_event_atts(atts: &[Attachment], session: p::SessionId, value: w::Event) -> Result<p::Event> {
            use w::event::Payload;
            Ok(match required(value.payload, "event payload")? {
                $(Payload::$ev(_) => p::Event::$ev { session },)*
                $(Payload::$dv(i) => p::Event::$dv { session, $($f: WireField::from_wire(atts, i.$f)?,)* },)*
                Payload::SessionArchived(i) => p::Event::SessionArchived { session, archived: parse(&i.archived_number)? },
                Payload::Error(i) => p::Event::Error { session: Some(session), code: i.code, message: i.message, failed_message: WireField::from_wire(atts, i.failed_message)? },
                Payload::AttachedEvent(i) => {
                    let event: p::Event = required(decode_body_atts(atts, &i.json)?, "attached event body")?;
                    let enc = serde_json::to_value(&event).map_err(|e| invalid(e.to_string()))?;
                    if enc.get("type").and_then(Value::as_str) != Some(i.kind.as_str()) || event.session() != Some(session) {
                        return Err(invalid("attached event does not match its envelope"));
                    }
                    event
                }
            })
        }
        /// Decode a native event in the supplied session scope.
        pub fn decode_event<M>(pkt: &Request<M>, session: p::SessionId, value: w::Event) -> Result<p::Event> {
            decode_event_atts(&pkt.attachments, session, value)
        }
    };
}
event_codec! {
    empty: [InitialContextInvalidated, SessionUnarchived];
    attached: [SessionInstructionsSet => "session_instructions_set", InteractionStarterRecorded => "interaction_starter_recorded", PermissionBatchDecided => "permission_batch_decided", PermissionGrantIssued => "permission_grant_issued", PermissionGrantBudgetChanged => "permission_grant_budget_changed", PermissionGrantRevoked => "permission_grant_revoked", JobStarted => "job_started", JobFinished => "job_finished", JobNotified => "job_notified"];
    structs: [
        SessionCreated: [parent, agent, model, workdir, project, kind],
        InitialContextRecorded: [text],
        SessionAgentModelOverrideSet: [agent, model],
        SessionPermissionModeSet: [mode],
        SessionRootsSet: [roots],
        SessionTitled: [title],
        SessionMetadataSet: [metadata],
        SessionEphemeralSet: [ephemeral],
        AgentSwitched: [agent],
        ModelSwitched: [model],
        CommandExecuted: [command, arguments, message],
        MessageStarted: [message, role, agent, model],
        TurnBindingRecorded: [message, generation, system_sha256, tools_sha256],
        UserPromptContextRecorded: [message, files, agents],
        MessageFinished: [message, role, finish, tokens, cause],
        PartDeleted: [message, part],
        StepStarted: [message, step, view],
        StepFinished: [message, step, finish, error],
        TextStart: [message, part],
        TextDelta: [message, part, delta],
        TextReplace: [message, part, text],
        TextEnd: [message, part],
        ReasoningStart: [message, part, reason],
        ReasoningDelta: [message, part, delta],
        ReasoningEnd: [message, part, provider_data],
        ReasoningReplace: [message, part, text],
        ToolInputStart: [message, part, call, name],
        ToolInputDelta: [message, part, call, name, delta],
        ToolCallRequested: [message, part, call, name, input, provider_data],
        ToolResult(EventToolResult): [message, part, call, output, time_ms, authorization],
        ToolError(EventToolError): [message, part, call, message_text, value, authorization],
        ToolPartUpdated: [message, part, state],
        SessionForked: [source, before_message],
        UsageRecorded: [message, step, model, purpose, tokens, cost],
        Extension(EventExtension): [bundle, kind, payload],
        ContextCompacted: [message, strategy, from_message, to_message, folded_count, input_tokens_est, threshold, step_cut],
        TodosUpdated: [todos],
        FilesChanged: [message, call, files],
        FilesObserved: [external, files],
        SessionReverted: [message, files],
        SessionUnreverted: [files],
    ];
}
