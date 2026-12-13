use super::{View, rewrite::CRITERIA_CHECKPOINT};
use crate::{
    core_kernel::CoreError,
    provider::{COMPACT_CONTEXT_MARKER, CompletionRequest, ReasoningEffort},
    store::TranscriptChange,
    tool::rewrite::ModelWindow,
};
use hya_native_v3_wire::domain::{
    AgentName, FinishReason, Message, MessageId, MessageProjection, ModelRef, Part as P, PartId,
    PartProjection as PP, Projection, Role, ToolPartState as TS, ToolSchema,
    context::{REASONING_DEADLINE_NOTICE_PREFIX, ReasoningReplayPolicy},
    context_tokens::TokenAccounting,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

pub type AttachmentData = HashMap<String, String>;
pub fn request(
    v: &View<'_>,
    sys: &str,
    tools: Vec<ToolSchema>,
    model: &ModelRef,
    agent: &AgentName,
    att: &AttachmentData,
    reasoning: Option<ReasoningEffort>,
) -> CompletionRequest {
    let msgs = projection_to_messages(agent, v.projection, model, att);
    request_with_messages(sys, tools, model, msgs, reasoning)
}
pub fn request_with_messages(
    sys: &str,
    tools: Vec<ToolSchema>,
    model: &ModelRef,
    messages: Vec<Message>,
    reasoning: Option<ReasoningEffort>,
) -> CompletionRequest {
    CompletionRequest {
        tools,
        model: model.clone(),
        system: Some(sys.into()),
        messages,
        temperature: None,
        max_output_tokens: None,
        reasoning,
        headers: Default::default(),
        account_selector: None,
        skip_transient_retry: false,
    }
}
pub fn request_sha256(req: &CompletionRequest) -> Result<String, CoreError> {
    let invalid = |e| CoreError::Invalid(format!("request content: {e}"));
    let mut v = serde_json::to_value((&req.system, &req.tools, &req.messages)).map_err(invalid)?;
    v.sort_all_objects();
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &v).map_err(invalid)?;
    Ok(format!("{:x}", digest.finalize()))
}
pub fn projection_to_messages(
    agent: &AgentName,
    proj: &Projection,
    model: &ModelRef,
    att: &AttachmentData,
) -> Vec<Message> {
    let msgs = compacted_messages(proj);
    let is_a = |r: &&MessageProjection| r.role == Role::Assistant;
    let latest_a = proj.session.messages.iter().rfind(is_a);
    let vis_a = msgs.iter().rfind(is_a).map(|r| r.id);
    let marker = head_marker(msgs);
    let bare =
        agent.as_str() == super::AGENT && latest_a.is_some_and(|r| r.config_generation.is_none());
    let a_floor = latest_a.map(|a| {
        sent_parts(a)
            .iter()
            .fold(a.id.as_uuid(), |u, p| u.max(p.id().as_uuid()))
    });
    let mut last_sup = None;
    for l in msgs.iter().filter(|l| l.role == Role::System) {
        let t = collect_text(&l.parts);
        if super::is_empty_turn_notice(&t) || super::is_completion_check(&t) {
            last_sup = Some(last_sup.map_or(l.id, |m| l.id.max(m)));
        }
    }
    let refused = refused_turns(proj);
    let mut out = Vec::with_capacity(msgs.len());
    for r in msgs.iter().filter(|r| !refused.contains(&r.id)) {
        let msg = match r.role {
            Role::User => Message::User {
                id: r.id,
                parts: user_parts(r, att),
            },
            Role::Assistant => {
                let sp = sent_parts(r);
                if sp.is_empty() {
                    continue;
                }
                let last_step_start = r
                    .last_step_start
                    .filter(|_| vis_a == Some(r.id))
                    .map(|s| s.saturating_sub(r.folded_parts));
                let current_usage = usage_in_current_context(r, marker);
                let usage = r.usage.as_ref().filter(|_| current_usage);
                let parts = map_step_parts(sp, last_step_start.unwrap_or(sp.len()));
                Message::Assistant {
                    id: r.id,
                    agent: agent.clone(),
                    model: r.served_model().unwrap_or(model).clone(),
                    parts,
                    finish: r.finish,
                    // A turn can span many requests before MessageFinished. A partial
                    // fold keeps the last round but invalidates the whole-turn total.
                    tokens: r
                        .tokens
                        .or_else(|| usage.map(|u| u.tokens))
                        .filter(|_| current_usage && r.folded_parts == 0),
                    last_round: usage.map(|u| u.last_round),
                    last_step_start,
                }
            }
            Role::System => {
                let text = collect_text(&r.parts);
                let (dl, kn) = (bare && is_bare_transient(&text), is_kernel_notice(&text));
                let transient = text.starts_with(CRITERIA_CHECKPOINT) || dl || kn;
                let after_a = marker.is_none_or(|m| m.id < r.id)
                    && a_floor.is_some_and(|u| u < r.id.as_uuid());
                if (kn && last_sup.is_some_and(|id| id > r.id)) || (transient && !after_a) {
                    continue;
                }
                if dl || kn {
                    Message::User {
                        id: r.id,
                        parts: map_parts(&r.parts),
                    }
                } else {
                    Message::System {
                        id: r.id,
                        content: text,
                    }
                }
            }
        };
        out.push(msg);
    }
    out
}

fn read_image(part: &PP) -> Option<(&str, &Value)> {
    let PP::Tool {
        name,
        state: TS::Completed { output, .. },
        eviction_notice: None,
        ..
    } = part
    else {
        return None;
    };
    if name.as_str() != "read" {
        return None;
    }
    let [file] = output.get("attachments")?.as_array()?.as_slice() else {
        return None;
    };
    Some((
        file.get("url")?.as_str()?.strip_prefix("data:image/")?,
        output,
    ))
}

fn is_bare_transient(t: &str) -> bool {
    let headless = t.strip_prefix("HEADLESS RUN — ").is_some_and(|r| {
        ["TIME: ", "FINAL ", "clock: "]
            .iter()
            .any(|k| r.starts_with(k))
    });
    headless || super::is_completion_check(t)
}
fn is_kernel_notice(t: &str) -> bool {
    super::is_empty_turn_notice(t)
        || t == super::PROGRESS_CHECK
        || t.starts_with("[hya] Reasoning replay notice:")
        || t.starts_with(REASONING_DEADLINE_NOTICE_PREFIX)
}
pub(super) fn ends_with_transient_notice(messages: &[Message]) -> bool {
    match messages.last() {
        Some(Message::System { content, .. }) => content.starts_with(CRITERIA_CHECKPOINT),
        Some(Message::User { parts, .. }) => {
            let mut t = String::new();
            for p in parts {
                if let P::Text { text, .. } = p {
                    t.push_str(text);
                }
            }
            is_bare_transient(&t) || is_kernel_notice(&t)
        }
        _ => false,
    }
}
/// Messages of the turns the model refused: each refused assistant message and
/// the user prompts it answered. They stay in the transcript and leave model
/// context, which is what ACP `stopReason: refusal` tells the client.
pub(super) fn refused_turns(proj: &Projection) -> HashSet<MessageId> {
    let (msgs, mut out) = (&proj.session.messages, HashSet::new());
    for (i, m) in msgs.iter().enumerate() {
        if m.role == Role::Assistant && m.finish == Some(FinishReason::Refusal) {
            out.insert(m.id);
            let prompts = msgs[..i]
                .iter()
                .rev()
                .take_while(|p| p.role != Role::Assistant)
                .filter(|p| p.role == Role::User);
            out.extend(prompts.map(|p| p.id));
        }
    }
    out
}
pub(super) fn sent_parts(m: &MessageProjection) -> &[PP] {
    &m.parts[m.folded_parts..]
}
pub fn compacted_messages(p: &Projection) -> &[MessageProjection] {
    let i = p.session.messages.iter().rposition(is_marker).unwrap_or(0);
    &p.session.messages[i..]
}
pub(crate) fn is_marker(m: &MessageProjection) -> bool {
    m.role == Role::System && collect_text(&m.parts).starts_with(COMPACT_CONTEXT_MARKER)
}
pub(super) fn head_marker(msgs: &[MessageProjection]) -> Option<&MessageProjection> {
    msgs.first().filter(|r| is_marker(r))
}
pub(crate) fn usage_in_current_context(
    message: &MessageProjection,
    marker: Option<&MessageProjection>,
) -> bool {
    marker.is_none_or(|marker| message.context_seq > marker.context_seq)
}
pub(super) fn collect_text(parts: &[PP]) -> String {
    let mut out = String::new();
    for p in parts {
        if let PP::Text { text, .. } = p {
            out.push_str(text);
        }
    }
    out
}
fn str_k<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str)
}
fn user_parts(m: &MessageProjection, att: &AttachmentData) -> Vec<P> {
    let mut parts = map_parts(&m.parts);
    for f in &m.files {
        let (id, media_type, data, filename) = if let Some(a) = RecordedAttachment::from_entry(f) {
            let Some(d) = att.get(&a.blob) else {
                tracing::warn!(blob = %a.blob, name = %a.name, "prompt image blob missing");
                continue;
            };
            (
                a.part.parse().unwrap_or_else(|_| PartId::new()),
                a.mime,
                d.clone(),
                Some(a.name),
            )
        } else {
            let data = str_k(f, "uri").or_else(|| str_k(f, "url"));
            let (Some(mime), Some(d)) = (str_k(f, "mime"), data) else {
                continue;
            };
            if mime.starts_with("text/")
                || mime == "application/x-directory"
                || f.pointer("/source/type").and_then(Value::as_str) == Some("resource")
            {
                continue;
            }
            let name = str_k(f, "name")
                .or_else(|| str_k(f, "filename"))
                .map(str::to_string);
            (PartId::new(), mime.into(), d.into(), name)
        };
        parts.push(P::Media {
            id,
            media_type,
            data,
            filename,
        });
    }
    parts
}
pub fn map_parts(parts: &[PP]) -> Vec<P> {
    map_step_parts(parts, 0)
}

fn map_step_parts(parts: &[PP], start: usize) -> Vec<P> {
    let mut guided = false;
    let mut read_output = |index: usize| {
        let (data, output) = read_image(&parts[index])?;
        let fields = output.as_object()?;
        let text = fields.get("output")?.as_str()?;
        let note = if index < start {
            "Earlier image omitted. Use your observations or inspect the file with code."
        } else if !guided
            && parts[..start]
                .iter()
                .rev()
                .filter_map(read_image)
                .filter(|&(url, _)| url == data)
                .nth(1)
                .is_some()
        {
            guided = true;
            "These image bytes have been returned several times. To compare images, read small ones together in one step or measure them with code. Record key details before the next step."
        } else {
            return None;
        };
        // Omit expired attachments before cloning. A long turn can hold many MiB.
        let mut kept: serde_json::Map<_, _> = fields
            .iter()
            .filter(|(k, _)| index >= start || k.as_str() != "attachments")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        kept.insert(
            "output".into(),
            Value::String(format!("{text}\n\n[{note}]")),
        );
        Some(Value::Object(kept))
    };
    parts
        .iter()
        .enumerate()
        .map(|(index, p)| match p {
            PP::Text { id, text } => P::Text {
                id: *id,
                text: text.clone(),
            },
            PP::Reasoning {
                id,
                text,
                provider_data,
                ..
            } => P::Reasoning {
                id: *id,
                text: text.clone(),
                provider_data: provider_data.clone(),
            },
            PP::Tool {
                id,
                call,
                name,
                state,
                eviction_notice,
                provider_data,
            } => {
                let state = match state {
                    TS::Completed {
                        input,
                        output,
                        time_ms,
                    } => TS::Completed {
                        input: input.clone(),
                        output: match eviction_notice {
                            Some(n) => Value::String(n.clone()),
                            None => read_output(index).unwrap_or_else(|| output.clone()),
                        },
                        time_ms: *time_ms,
                    },
                    _ => state.clone(),
                };
                P::Tool {
                    id: *id,
                    call_id: *call,
                    name: name.clone(),
                    state,
                    provider_data: provider_data.clone(),
                }
            }
        })
        .collect()
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedAttachment {
    pub part: String,
    pub name: String,
    pub mime: String,
    pub size: u64,
    pub blob: String,
    pub path: Option<String>,
}
impl RecordedAttachment {
    #[must_use]
    pub fn from_entry(e: &Value) -> Option<Self> {
        (str_k(e, "type") == Some("image_attachment")).then(|| {
            Some(Self {
                part: str_k(e, "part")?.into(),
                name: str_k(e, "name")?.into(),
                mime: str_k(e, "mime")?.into(),
                size: e.get("size").and_then(Value::as_u64).unwrap_or(0),
                blob: str_k(e, "blob")?.into(),
                path: str_k(e, "path").map(str::to_string),
            })
        })?
    }
}
#[derive(Default)]
pub struct RenderedTranscriptCache {
    messages: Vec<Message>,
    seq: Option<u64>,
    unchanged_prefix: usize,
}
impl RenderedTranscriptCache {
    pub fn seq(&self) -> Option<u64> {
        self.seq
    }
    pub fn unchanged_prefix(&self) -> usize {
        self.unchanged_prefix
    }
    pub(crate) fn messages(&self) -> &[Message] {
        &self.messages
    }
    pub fn take_messages(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.messages)
    }
    pub fn reclaim_messages(&mut self, messages: Vec<Message>) {
        self.messages = messages;
    }
    pub fn request_sha256(
        &mut self,
        req: &CompletionRequest,
        _: Option<u64>,
        _: usize,
    ) -> Result<String, CoreError> {
        request_sha256(req)
    }
    pub fn update(
        &mut self,
        a: &AgentName,
        p: &Projection,
        m: &ModelRef,
        att: &AttachmentData,
        ch: Option<&[TranscriptChange]>,
    ) -> &[Message] {
        let next = projection_to_messages(a, p, m, att);
        self.unchanged_prefix = ch.map_or(0, |_| {
            self.messages
                .iter()
                .zip(&next)
                .take_while(|(x, y)| x == y)
                .count()
        });
        self.messages = next;
        self.seq = Some(p.last_seq);
        &self.messages
    }
    pub fn request_tokens(
        &self,
        req: &CompletionRequest,
        _: Option<usize>,
        overhead: Option<usize>,
    ) -> RequestTokenEstimate {
        let o = overhead.unwrap_or_else(|| {
            TokenAccounting::default().estimate_request(
                &[],
                req.system.as_deref(),
                &req.tools,
                ReasoningReplayPolicy::None,
            )
        });
        RequestTokenEstimate {
            overhead: Some(o),
            cached: Vec::new(),
        }
    }
}
#[derive(Default)]
pub struct RequestTokenEstimate {
    overhead: Option<usize>,
    cached: Vec<(ReasoningReplayPolicy, bool, usize)>,
}
impl RequestTokenEstimate {
    pub fn estimate(&mut self, req: &CompletionRequest, w: ModelWindow) -> usize {
        let (p, img) = (w.reasoning_replay, w.sends_tool_images);
        if let Some(&(_, _, c)) = self.cached.iter().find(|(r, i, _)| *r == p && *i == img) {
            return c;
        }
        let a = TokenAccounting::default().with_tool_images(img);
        let c = match self.overhead {
            Some(o) => o + a.estimate_with_reasoning_policy(&req.messages, p),
            None => a.estimate_request(&req.messages, req.system.as_deref(), &req.tools, p),
        };
        self.cached.push((p, img, c));
        c
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use hya_native_v3_wire::domain::{
        AgentName, CompactionStrategy, Envelope, Event, EventSeq, FinishReason, MessageId, Part,
        SessionId, TokenUsage, ToolCallId, ToolName, ToolSchema,
    };
    use serde_json::json;

    fn apply_ev(proj: &mut Projection, event: Event) {
        let seq = EventSeq(proj.last_seq + 1);
        proj.apply(&Envelope {
            seq,
            ts_millis: 1,
            event,
        });
    }

    #[test]
    fn request_sha256_sorts_object_keys_recursively_and_ignores_non_digest_fields() {
        let mut req = request_with_messages(
            "sys",
            vec![ToolSchema {
                name: "t".into(),
                description: "d".into(),
                input_schema: json!({"z": 1, "a": {"y": 2, "b": [3, 1]}}),
                output_schema: None,
            }],
            &ModelRef::new("p/m1"),
            vec![Message::User {
                id: MessageId::from_uuid(uuid::Uuid::nil()),
                parts: vec![Part::Text {
                    id: PartId::from_uuid(uuid::Uuid::nil()),
                    text: "hi \"\\\n\u{0001} 🦀".into(),
                }],
            }],
            Some(ReasoningEffort::High),
        );
        let d1 = request_sha256(&req).unwrap();
        // Preserve the digest recorded in step views before streaming the JSON.
        assert_eq!(
            d1,
            "365b0f20842770c78a18deb7bab78cd09f88df8c0e7c0d75cbdc516baa2926d4"
        );
        req.model = ModelRef::new("p/m2");
        req.temperature = Some(0.5);
        assert_eq!(d1, request_sha256(&req).unwrap());
        req.tools[0].input_schema = json!({"a": {"b": [3, 1], "y": 2}, "z": 1});
        assert_eq!(d1, request_sha256(&req).unwrap());
    }

    #[test]
    fn image_comparison_hint_follows_only_a_repeated_result() {
        let (session, message) = (SessionId::new(), MessageId::new());
        let mut proj = Projection::default();
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message,
                role: Role::Assistant,
                agent: None,
                model: None,
            },
        );
        // Two looks at each version of one file, then a third look and a change.
        for (step, data) in ["AA==", "AQ==", "AA==", "AQ==", "AA==", "Ag=="]
            .iter()
            .enumerate()
        {
            let (part, call) = (PartId::new(), ToolCallId::new());
            let url = format!("data:image/png;base64,{data}");
            for event in [
                Event::StepStarted {
                    session,
                    message,
                    step: step as u32,
                    view: None,
                },
                Event::ToolCallRequested {
                    session,
                    message,
                    part,
                    call,
                    name: ToolName::new("read"),
                    input: json!({"path": "chart.png"}),
                    provider_data: None,
                },
                Event::ToolResult {
                    session,
                    message,
                    part,
                    call,
                    output: json!({"output": "Image file.", "attachments": [{"mime": "image/png", "url": url}]}),
                    time_ms: 1,
                    authorization: None,
                },
            ] {
                apply_ev(&mut proj, event);
            }
            let messages = projection_to_messages(
                &AgentName::new(super::super::AGENT),
                &proj,
                &ModelRef::new("p/m"),
                &AttachmentData::new(),
            );
            let wire = serde_json::to_string(&messages).unwrap();
            assert_eq!(
                wire.matches("compare images").count(),
                usize::from(step == 4)
            );
            assert!(wire.contains(&url));
            assert_eq!(wire.matches("data:image/").count(), 1);
            assert_eq!(wire.matches("Image file.").count(), step + 1);
            let stored = serde_json::to_string(&proj.session.messages).unwrap();
            assert_eq!(stored.matches("data:image/").count(), step + 1);
        }

        // The first look has been evicted. The fifth read is now only the second
        // visible occurrence of the original image.
        let mut parts = proj.session.messages[0].parts[..5].to_vec();
        let PP::Tool {
            eviction_notice, ..
        } = &mut parts[0]
        else {
            unreachable!()
        };
        *eviction_notice = Some("result evicted".into());
        let wire = serde_json::to_string(&map_step_parts(&parts, 4)).unwrap();
        assert!(wire.contains("result evicted"));
        assert!(!wire.contains("compare images"));
        assert_eq!(wire.matches("data:image/").count(), 1);
    }

    #[test]
    fn projection_to_messages_handles_compaction_transient_notices_and_attachments() {
        let session = SessionId::new();
        let mut proj = Projection::default();
        let (u1, p_att) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: u1,
                role: Role::User,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::UserPromptContextRecorded {
                session,
                message: u1,
                agents: vec![],
                files: vec![
                    json!({"type": "image_attachment", "part": p_att.to_string(), "name": "a.png", "mime": "image/png", "size": 4, "blob": "h1"}),
                    json!({"mime": "text/plain", "uri": "file:///a.txt"}),
                ],
            },
        );
        apply_ev(
            &mut proj,
            Event::TextStart {
                session,
                message: u1,
                part: PartId::new(),
            },
        );
        let (m1, mp) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: m1,
                role: Role::System,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextStart {
                session,
                message: m1,
                part: mp,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextDelta {
                session,
                message: m1,
                part: mp,
                delta: format!("{COMPACT_CONTEXT_MARKER}summary"),
            },
        );
        apply_ev(
            &mut proj,
            Event::ContextCompacted {
                session,
                message: m1,
                strategy: CompactionStrategy::Rewrite,
                from_message: u1,
                to_message: u1,
                folded_count: 1,
                input_tokens_est: 0,
                threshold: 0,
                step_cut: None,
            },
        );
        let (a1, ap) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: a1,
                role: Role::Assistant,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::ToolCallRequested {
                session,
                message: a1,
                part: ap,
                call: ToolCallId::new(),
                name: ToolName::new("read"),
                input: json!({}),
                provider_data: None,
            },
        );
        let (notice, np) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: notice,
                role: Role::System,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextStart {
                session,
                message: notice,
                part: np,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextDelta {
                session,
                message: notice,
                part: np,
                delta: super::super::COMPLETION_CHECK.into(),
            },
        );

        let msgs = projection_to_messages(
            &AgentName::new(super::super::AGENT),
            &proj,
            &ModelRef::new("p/m"),
            &AttachmentData::new(),
        );
        assert_eq!(msgs.len(), 3);
        assert!(matches!(msgs[0], Message::System { id, .. } if id == m1));
        assert!(matches!(msgs[2], Message::User { id, .. } if id == notice));
        assert!(ends_with_transient_notice(&msgs));
        let att = RecordedAttachment::from_entry(&proj.session.messages[0].files[0]).unwrap();
        assert_eq!(att.blob, "h1");
        assert!(RecordedAttachment::from_entry(&proj.session.messages[0].files[1]).is_none());
    }

    #[test]
    fn transcript_cache_tracks_unchanged_prefix_and_estimates_tokens() {
        let session = SessionId::new();
        let mut proj = Projection::default();
        let (u1, up) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: u1,
                role: Role::User,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextStart {
                session,
                message: u1,
                part: up,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextDelta {
                session,
                message: u1,
                part: up,
                delta: "hello world".into(),
            },
        );
        let (agent, model, att) = (
            AgentName::new("build"),
            ModelRef::new("p/m"),
            AttachmentData::new(),
        );
        let mut cache = RenderedTranscriptCache::default();
        assert_eq!(cache.update(&agent, &proj, &model, &att, None).len(), 1);
        assert_eq!(cache.unchanged_prefix(), 0);
        assert_eq!(cache.seq(), Some(proj.last_seq));

        let (a1, ap) = (MessageId::new(), PartId::new());
        apply_ev(
            &mut proj,
            Event::MessageStarted {
                session,
                message: a1,
                role: Role::Assistant,
                agent: None,
                model: None,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextStart {
                session,
                message: a1,
                part: ap,
            },
        );
        apply_ev(
            &mut proj,
            Event::TextDelta {
                session,
                message: a1,
                part: ap,
                delta: "reply".into(),
            },
        );
        apply_ev(
            &mut proj,
            Event::MessageFinished {
                session,
                message: a1,
                role: Role::Assistant,
                finish: FinishReason::Stop,
                tokens: Some(TokenUsage {
                    input: 10,
                    output: 5,
                    ..Default::default()
                }),
                cause: None,
            },
        );
        assert_eq!(
            cache.update(&agent, &proj, &model, &att, Some(&[])).len(),
            2
        );
        assert_eq!(cache.unchanged_prefix(), 1);

        let msgs = cache.take_messages();
        let req = request_with_messages("sys", vec![], &model, msgs, None);
        let mut est = cache.request_tokens(&req, Some(1), None);
        let w = ModelWindow {
            max_context: 1000,
            usage_reporting: false,
            reasoning_replay: ReasoningReplayPolicy::None,
            sends_tool_images: false,
        };
        assert!(est.estimate(&req, w) > 0);
        assert_eq!(
            cache.request_sha256(&req, Some(1), 1).unwrap(),
            request_sha256(&req).unwrap()
        );
        cache.reclaim_messages(req.messages);
        assert_eq!(cache.messages().len(), 2);
    }
}
