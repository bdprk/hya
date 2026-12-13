//! Native ABI v3 model provider protocol codec and OAuth host bridge.

use std::sync::Arc;

use crate::bundle::Bundle;
use crate::provider::{
    CatalogFailure, CompletionRequest, Decoder as LegacyDecoder, DiscoveredModel, ModelCompat,
    ModelCost, Protocol, ProviderError, ProviderKindEntry, ReasoningEffort, ReasoningReplayPolicy,
    http::host_codec::{
        Authority, EncodeInput, Encoded, HostDecoder, HostEncoder, HostProtocol, Purpose, SseRead,
    },
};
use crate::tool_loader::{
    Attachment, Conduit, PACKET_INLINE_TEXT_BUDGET, decode_v3_event, encode_v3_message_with_budget,
};
use bytes::Bytes;
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{Event, MessageId, SessionId};
use hya_native_v3_wire::{
    dispatch::provider::protocol,
    ffi::{
        BUNDLE_TO_HOST, CONDUIT_RECORD_DATA, DELIVERY_LOSSLESS_ORDERED, MEDIA_JSON, MEDIA_OPAQUE,
        MEDIA_TEXT,
    },
    rpc::Packet,
    wire::{self as w, provider as p},
};

use super::{LazyLoaded, PROVIDER_PROTOCOL_MESSAGE_BYTES, Peer, box_async, rpc_error, scope_token};
use crate::app::provider_kinds::NativeKind;

pub(super) use oauth::Flows;

pub(super) fn registrations(
    bundle: &Bundle,
    loaded: &Arc<LazyLoaded>,
    oauth_flows: &Arc<Flows>,
) -> anyhow::Result<Vec<NativeKind>> {
    use w::handshake::registration::Descriptor;
    let peer = Peer::new(loaded);
    let mut flows = std::collections::HashMap::new();
    for reg in &loaded.description.registrations {
        if let Some(Descriptor::Oauth(facts)) = &reg.descriptor {
            anyhow::ensure!(
                loaded
                    .description
                    .registrations
                    .iter()
                    .any(|e| e.handle == facts.protocol_handle
                        && matches!(e.descriptor, Some(Descriptor::Protocol(_)))),
                "{} OAuth type {} targets an unknown protocol",
                bundle.identity().id,
                facts.oauth_type
            );
            let flow = oauth::Flow::register(
                loaded.clone(),
                reg.handle,
                facts.clone(),
                oauth_flows.clone(),
            )?;
            anyhow::ensure!(
                flows.insert(facts.protocol_handle, flow).is_none(),
                "{} registered multiple OAuth flows for one protocol",
                bundle.identity().id
            );
        }
    }
    let mut kinds = Vec::new();
    for reg in &loaded.description.registrations {
        let Some(Descriptor::Protocol(facts)) = &reg.descriptor else {
            continue;
        };
        anyhow::ensure!(
            !facts.kind.trim().is_empty() && facts.aliases.iter().all(|l| !l.trim().is_empty()),
            "{} has an empty provider kind or alias",
            bundle.identity().id
        );
        let codec = Arc::new(Codec {
            _gen: loaded.clone(),
            peer: peer.clone(),
            handle: reg.handle,
            facts: facts.clone(),
            replay: replay_policy(facts.reasoning_replay)?,
        });
        kinds.push(NativeKind {
            entry: ProviderKindEntry {
                protocol: Arc::new(Facts(codec.clone())),
                auth_flow: flows.remove(&reg.handle),
            },
            codec,
            aliases: facts.aliases.clone(),
        });
    }
    Ok(kinds)
}

pub(super) fn replay_policy(code: i32) -> anyhow::Result<ReasoningReplayPolicy> {
    use w::ReasoningReplay as R;
    Ok(match R::try_from(code)? {
        R::Unspecified | R::None => ReasoningReplayPolicy::None,
        R::ProviderData => ReasoningReplayPolicy::ProviderData,
        R::SignedCurrentTurn => ReasoningReplayPolicy::SignedCurrentTurn,
        R::ReasoningContent => ReasoningReplayPolicy::ReasoningContent,
        R::GoogleThought => ReasoningReplayPolicy::GoogleThought,
    })
}

const SYSTEM_INLINE_TEXT_BYTES: usize = 4096;

fn wire_err(e: impl std::fmt::Display) -> ProviderError {
    ProviderError::Decode(e.to_string())
}

fn encode_err(e: impl std::fmt::Display) -> ProviderError {
    ProviderError::Encode(e.to_string())
}

struct Codec {
    _gen: Arc<LazyLoaded>,
    peer: Peer,
    handle: u64,
    facts: p::ProtocolRegistration,
    replay: ReasoningReplayPolicy,
}
struct Facts(Arc<Codec>);
struct FactsOnlyDecoder;

impl Protocol for Facts {
    fn kind(&self) -> &str {
        &self.0.facts.kind
    }
    fn description(&self) -> &str {
        &self.0.facts.description
    }
    fn min_output_tokens(&self) -> u32 {
        self.0.facts.min_output_tokens.max(1)
    }
    fn supports_prompt_cache(&self) -> bool {
        self.0.facts.prompt_cache
    }
    fn supports_tool_images(&self) -> bool {
        self.0.facts.tool_images
    }
    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        self.0.replay
    }
    fn models_url(&self, _: &str) -> Result<String, CatalogFailure> {
        Err(CatalogFailure::Schema)
    }
    fn encode(&self, _: &CompletionRequest) -> Result<serde_json::Value, ProviderError> {
        Err(encode_err("native v3 provider requires the host codec"))
    }
    fn decoder(
        &self,
        _: SessionId,
        _: MessageId,
        _: Option<ReasoningEffort>,
    ) -> Box<dyn LegacyDecoder> {
        Box::new(FactsOnlyDecoder)
    }
}
impl LegacyDecoder for FactsOnlyDecoder {
    fn push(&mut self, _: &str) -> Result<Vec<Event>, ProviderError> {
        Err(wire_err("native v3 provider requires the host decoder"))
    }
    fn finish(&mut self) -> Result<Vec<Event>, ProviderError> {
        Err(wire_err("native v3 provider requires the host decoder"))
    }
}

fn authority(i: Authority<'_>) -> p::RequestAuthority {
    let purpose = match i.purpose {
        Purpose::Completion => p::RequestPurpose::Completion,
        Purpose::Compaction => p::RequestPurpose::Compaction,
        Purpose::Catalog => p::RequestPurpose::Catalog,
    };
    p::RequestAuthority {
        token: scope_token(),
        purpose: purpose as i32,
        bearer_token: i.has_bearer.then(scope_token),
        account_id: i.account_id.map(str::to_owned),
        gateway_partition: i.gateway_partition,
    }
}

fn wire_input(handle: u64, i: &EncodeInput<'_>, auth: p::RequestAuthority) -> p::EncodeInput {
    p::EncodeInput {
        handle,
        model: i.model.to_string(),
        base_url: i.base_url.into(),
        authority: Some(auth),
        output_limit: i.output_limit,
        max_output_tokens: i.max_output_tokens,
        temperature: i.temperature,
        reasoning_effort: i.reasoning.map(|e| e.as_str().to_owned()),
        images: i.images,
        prompt_cache: i.prompt_cache,
        session: i.session.map(|s| s.to_string()),
        ..Default::default()
    }
}

fn attach_bytes_with<M>(
    pkt: &mut Packet<M, Attachment>,
    media: u32,
    data: Vec<u8>,
    map_err: fn(hya_native_v3_wire::rpc::CallError) -> ProviderError,
) -> Result<w::AttachmentRef, ProviderError> {
    pkt.attach(Attachment::Bytes { media, data })
        .map_err(map_err)
}
fn attach_bytes<M>(
    pkt: &mut Packet<M, Attachment>,
    media: u32,
    data: Vec<u8>,
) -> Result<w::AttachmentRef, ProviderError> {
    attach_bytes_with(pkt, media, data, wire_err)
}
fn attach_serde<M>(
    pkt: &mut Packet<M, Attachment>,
    body: &impl serde::Serialize,
) -> Result<w::AttachmentRef, ProviderError> {
    attach_bytes_with(pkt, MEDIA_JSON, serde_json::to_vec(body)?, encode_err)
}
fn text_or_att<M>(
    pkt: &mut Packet<M, Attachment>,
    v: Option<&str>,
    inline_budget: &mut usize,
) -> Result<(Option<String>, Option<w::AttachmentRef>), ProviderError> {
    match v {
        Some(s) if s.len() > SYSTEM_INLINE_TEXT_BYTES || s.len() > *inline_budget => Ok((
            None,
            Some(attach_bytes_with(
                pkt,
                MEDIA_TEXT,
                s.as_bytes().to_vec(),
                encode_err,
            )?),
        )),
        Some(s) => {
            *inline_budget -= s.len();
            Ok((Some(s.to_owned()), None))
        }
        None => Ok((None, None)),
    }
}

fn encoded<M>(
    reply: Packet<M, Attachment>,
    req: Option<p::EncodedRequest>,
    bearer: Option<u64>,
    prev: &[Bytes],
) -> Result<Encoded, ProviderError> {
    use p::body_slice::Source;
    let req = req.ok_or_else(|| encode_err("native codec omitted the encoded request"))?;
    let data: Vec<_> = reply
        .attachments
        .into_iter()
        .map(|a| match a {
            Attachment::Bytes { media, data } => (media, Bytes::from(data)),
            Attachment::Slab(s) => (s.media(), Bytes::from_owner(s)),
        })
        .collect();
    let body = |r: w::AttachmentRef| {
        let (media, bytes) = data
            .get(r.index as usize)
            .ok_or_else(|| encode_err("unknown encoded body attachment"))?;
        if *media != MEDIA_JSON {
            return Err(encode_err("encoded body must use JSON media"));
        }
        Ok::<_, ProviderError>(bytes.clone())
    };
    let slices = match (req.json_body, req.body_slices.is_empty()) {
        (Some(r), true) => vec![body(r)?],
        (Some(_), false) => return Err(encode_err("multiple encoded body representations")),
        (None, _) => req
            .body_slices
            .into_iter()
            .map(|s| match s.source {
                Some(Source::Bytes(r)) => body(r),
                Some(Source::PreviousIndex(i)) => prev
                    .get(i as usize)
                    .cloned()
                    .ok_or_else(|| encode_err("unknown previous body slice")),
                None => Err(encode_err("missing body slice source")),
            })
            .collect::<Result<_, _>>()?,
    };
    let bindings = req
        .auth_headers
        .into_iter()
        .map(|h| {
            if Some(h.auth_token) != bearer {
                return Err(encode_err("codec returned an out-of-scope auth token"));
            }
            Ok((h.name, h.prefix))
        })
        .collect::<Result<_, _>>()?;
    Ok(Encoded {
        url: req.url,
        slices,
        headers: req.headers.into_iter().map(|h| (h.name, h.value)).collect(),
        bindings,
    })
}

#[derive(Default)]
struct EncoderCache {
    handle: u64,
    route: Option<(String, ModelCompat, bool)>,
    system: Option<String>,
    tools: Option<u64>,
    messages: usize,
    body: Vec<Bytes>,
}

struct Encoder {
    _gen: Arc<LazyLoaded>,
    peer: Peer,
    protocol: u64,
    cache: EncoderCache,
}
impl Encoder {
    fn release(&mut self) {
        if self.cache.handle != 0 {
            let _ = self.peer.start_if_loaded(
                protocol::RELEASE_ENCODER,
                Packet::new(p::ReleaseEncoderRequest {
                    encoder: self.cache.handle,
                }),
                None,
                0,
            );
            self.cache = EncoderCache::default();
        }
    }
}
impl Drop for Encoder {
    fn drop(&mut self) {
        self.release();
    }
}

impl HostEncoder for Encoder {
    box_async! { mut self;
        encode(i: EncodeInput<'a>) -> Result<Encoded, ProviderError> {
            let route = (i.model.to_string(), i.compat.clone(), i.images);
            if self.cache.route.as_ref() != Some(&route) { self.release(); }
            let auth = authority(i.authority);
            let bearer = auth.bearer_token;
            let mut pkt = Packet::new(p::EncodeRequest {
                input: Some(wire_input(self.protocol, &i, auth)),
                encoder: (self.cache.handle != 0).then_some(self.cache.handle), ..Default::default()
            });
            let mut inline_budget = PACKET_INLINE_TEXT_BUDGET;
            let compat = attach_serde(&mut pkt, i.compat)?;
            if let Some(w) = pkt.message.input.as_mut() { w.compatibility = Some(compat); }
            if self.cache.handle == 0 || self.cache.system.as_deref() != i.system {
                let (instructions, body) = text_or_att(&mut pkt, i.system, &mut inline_budget)?;
                pkt.message.segments.push(p::EncodeSegment { kind: p::SegmentKind::System as i32, revision: 0, content: Some(p::encode_segment::Content::System(p::SystemSegment { instructions, body })) });
            }
            if self.cache.handle == 0 || i.tool_revision.is_none() || self.cache.tools != i.tool_revision {
                let mut tools = Vec::with_capacity(i.tools.len());
                for t in i.tools {
                    tools.push(w::ToolSchema {
                        name: t.name.to_string(), description: t.description.clone(),
                        input_schema: Some(attach_serde(&mut pkt, &t.input_schema)?),
                        output_schema: t.output_schema.as_ref().map(|s| attach_serde(&mut pkt, s)).transpose()?,
                    });
                }
                pkt.message.segments.push(p::EncodeSegment { kind: p::SegmentKind::Tools as i32, revision: 0, content: Some(p::encode_segment::Content::Tools(p::ToolsSegment { tools })) });
            }
            let unchanged = i.unchanged_messages.min(self.cache.messages).min(i.messages.len());
            if unchanged < self.cache.messages {
                pkt.message.invalidate.push(p::SegmentInvalidation { kind: p::SegmentKind::History as i32, from_revision: unchanged as u64 });
            }
            for (off, msg) in i.messages[unchanged..].iter().enumerate() {
                let m = encode_v3_message_with_budget(&mut pkt, msg, &mut inline_budget).map_err(encode_err)?;
                pkt.message.segments.push(p::EncodeSegment { kind: p::SegmentKind::History as i32, revision: (unchanged + off) as u64, content: Some(p::encode_segment::Content::Messages(p::MessageSegment { messages: vec![m] })) });
            }
            let mut reply = match self.peer.call_bounded(protocol::ENCODE, pkt, i.session, None, PROVIDER_PROTOCOL_MESSAGE_BYTES).await { Ok(r) => r, Err(e) => { self.release(); return Err(encode_err(e)); } };
            if reply.message.encoder == 0 || (self.cache.handle != 0 && self.cache.handle != reply.message.encoder) {
                self.release(); return Err(encode_err("native codec returned an invalid encoder handle"));
            }
            self.cache.handle = reply.message.encoder;
            let req = reply.message.request.take();
            let enc = match encoded(reply, req, bearer, &self.cache.body) { Ok(e) => e, Err(e) => { self.release(); return Err(e); } };
            self.cache.route = Some(route);
            if self.cache.system.as_deref() != i.system { self.cache.system = i.system.map(str::to_owned); }
            self.cache.tools = i.tool_revision;
            self.cache.messages = i.messages.len();
            self.cache.body.clone_from(&enc.slices);
            Ok(enc)
        }
    }
}

impl HostProtocol for Codec {
    fn encoder(&self) -> Box<dyn HostEncoder> {
        Box::new(Encoder {
            _gen: self._gen.clone(),
            peer: self.peer.clone(),
            protocol: self.handle,
            cache: EncoderCache::default(),
        })
    }
    fn reasoning_variant_labels(&self) -> &[String] {
        &self.facts.reasoning_variant_labels
    }

    box_async! { self;
        decoder(session: SessionId, message: MessageId, reasoning: Option<ReasoningEffort>) -> Result<Box<dyn HostDecoder>, ProviderError> {
            let req = Packet::new(p::OpenDecoderRequest {
                handle: self.handle, session: session.to_string(), message_id: message.to_string(),
                reasoning_effort: reasoning.map(|e| e.as_str().into()),
            });
            let reply = self.peer.call(protocol::OPEN_DECODER, req, Some(session), None).await.map_err(wire_err)?;
            let handle = reply.message.decoder;
            if handle == 0 { return Err(wire_err("native codec returned a zero decoder handle")); }
            let (client, encoding) = self.peer.resolve(true).await.map_err(wire_err)?;
            let mut dec = Decoder {
                _gen: self._gen.clone(), peer: self.peer.clone(), client: client.clone(), encoding,
                session, message, handle, conduit: None, pending: None, runtime: tokio::runtime::Handle::current(),
            };
            let conduit = client.take_conduit(reply.message.durable_conduit).map_err(|c| wire_err(rpc_error(c.into())))?;
            let cfg = conduit.config();
            if cfg.direction != BUNDLE_TO_HOST || cfg.delivery_class != DELIVERY_LOSSLESS_ORDERED {
                return Err(wire_err("decoder requires a lossless bundle-to-host conduit"));
            }
            dec.conduit = Some(conduit);
            Ok(Box::new(dec) as Box<dyn HostDecoder>)
        }
        compact_request(i: EncodeInput<'a>) -> Result<Option<Encoded>, ProviderError> {
            if !self.facts.compact { return Ok(None); }
            let auth = authority(i.authority);
            let bearer = auth.bearer_token;
            let mut pkt = Packet::new(p::CompactEncodeRequest { input: Some(wire_input(self.handle, &i, auth)), ..Default::default() });
            let mut inline_budget = PACKET_INLINE_TEXT_BUDGET;
            (pkt.message.system, pkt.message.system_body) = text_or_att(&mut pkt, i.system, &mut inline_budget)?;
            for m in i.messages { let em = encode_v3_message_with_budget(&mut pkt, m, &mut inline_budget).map_err(encode_err)?; pkt.message.messages.push(em); }
            let mut reply = self.peer.call_bounded(protocol::COMPACT_REQUEST, pkt, i.session, None, PROVIDER_PROTOCOL_MESSAGE_BYTES).await.map_err(encode_err)?;
            let req = reply.message.request.take();
            encoded(reply, req, bearer, &[]).map(Some)
        }
        compact_reply(body: Vec<u8>) -> Result<Vec<serde_json::Value>, ProviderError> {
            let mut pkt = Packet::new(p::CompactReplyRequest { handle: self.handle, payload: None });
            pkt.message.payload = Some(attach_bytes(&mut pkt, MEDIA_JSON, body)?);
            let reply = self.peer.call(protocol::COMPACT_REPLY, pkt, None, None).await.map_err(wire_err)?;
            match super::decode_json(&reply, reply.message.marker.as_ref()).map_err(wire_err)? {
                Some(serde_json::Value::Array(items)) => Ok(items),
                _ => Err(wire_err("compaction marker must carry self-contained input items")),
            }
        }
        catalog_request(base_url: &'a str, endpoint: Option<&'a str>, cursor: Option<&'a str>, input: Authority<'a>) -> Result<Encoded, ProviderError> {
            let auth = authority(input);
            let bearer = auth.bearer_token;
            let pkt = Packet::new(p::CatalogPageRequest {
                handle: self.handle, base_url: base_url.into(),
                endpoint: endpoint.map(str::to_owned), cursor: cursor.map(str::to_owned), authority: Some(auth),
            });
            let mut reply = self.peer.call(protocol::CATALOG_REQUEST, pkt, None, None).await.map_err(encode_err)?;
            let req = reply.message.request.take();
            encoded(reply, req, bearer, &[])
        }
        catalog_parse(payload: Vec<u8>) -> Result<(Vec<DiscoveredModel>, Option<String>), ProviderError> {
            let mut pkt = Packet::new(p::CatalogParseRequest { handle: self.handle, payload: None });
            pkt.message.payload = Some(attach_bytes(&mut pkt, MEDIA_JSON, payload)?);
            let reply = self.peer.call(protocol::CATALOG_PARSE, pkt, None, None).await.map_err(wire_err)?;
            let models = reply.message.models.into_iter().map(|r| {
                let caps = r.capabilities.unwrap_or_default();
                DiscoveredModel {
                    id: r.model, reasoning_default: r.reasoning_default, reasoning_variants: r.reasoning_variants,
                    display_name: r.display_name, context_limit: (caps.max_context != 0).then_some(caps.max_context),
                    output_limit: (caps.max_output != 0).then_some(caps.max_output), tools: r.tools, image_input: caps.image_input,
                    cost: caps.cost.and_then(|c| ModelCost::checked(c.input, c.output, c.cache_read, c.cache_write)),
                }
            }).collect();
            Ok((models, reply.message.next_cursor))
        }
    }
}

struct Decoder {
    _gen: Arc<LazyLoaded>,
    peer: Peer,
    client: crate::tool_loader::V3Client,
    encoding: u32,
    session: SessionId,
    message: MessageId,
    handle: u64,
    conduit: Option<Conduit>,
    pending: Option<crate::tool_loader::Call>,
    runtime: tokio::runtime::Handle,
}

fn release_decoder(peer: &Peer, decoder: u64, session: SessionId) {
    let _ = peer.start_if_loaded(
        protocol::RELEASE_DECODER,
        Packet::new(p::ReleaseDecoderRequest { decoder }),
        Some(session),
        0,
    );
}

impl Drop for Decoder {
    fn drop(&mut self) {
        if let Some(call) = self.pending.take() {
            self.client.cancel(call.id());
            drop(self.conduit.take());
            let (peer, gen_, handle, session) = (
                self.peer.clone(),
                self._gen.clone(),
                self.handle,
                self.session,
            );
            self.runtime.spawn(async move {
                let _g = gen_;
                call.wait().await;
                release_decoder(&peer, handle, session);
            });
        } else {
            release_decoder(&self.peer, self.handle, self.session);
        }
    }
}

impl HostDecoder for Decoder {
    box_async! { mut self;
        read(read: SseRead, eof: bool, events: &'a mut Vec<Event>) -> Result<(), ProviderError> {
            let conduit = self.conduit.as_ref().ok_or_else(|| wire_err("decoder conduit is closed"))?;
            let mut pkt = Packet::new(p::DecodeReadRequest { decoder: self.handle, eof, durable_conduit: conduit.id(), ..Default::default() });
            if !read.frames.is_empty() {
                let mut offsets = Vec::with_capacity(read.frames.len() * 4);
                for f in read.frames { offsets.extend_from_slice(&u32::try_from(f.end).map_err(wire_err)?.to_le_bytes()); }
                pkt.message.data = Some(attach_bytes(&mut pkt, MEDIA_TEXT, read.data)?);
                pkt.message.frame_offsets = Some(attach_bytes(&mut pkt, MEDIA_OPAQUE, offsets)?);
            }
            let (running, _, _) = self.peer.start_async(protocol::DECODE_READ, pkt, Some(self.session), 0).await.map_err(wire_err)?;
            let running = self.pending.insert(running);
            let (enc, sess, msg_id) = (self.encoding, self.session, self.message);
            let sess_str = sess.to_string();
            let (mut consumed, prev_len) = (0usize, events.len() as u64);
            let drain = |events: &mut Vec<Event>, consumed: &mut usize| -> Result<(), ProviderError> {
                loop {
                    let recs = conduit.drain_batch(0, 256).map_err(|c| wire_err(rpc_error(c.into())))?;
                    if recs.is_empty() { return Ok(()); }
                    for item in recs {
                        let slab = item.payload.filter(|_| item.header.kind == CONDUIT_RECORD_DATA).ok_or_else(|| wire_err("invalid durable decoder record"))?;
                        *consumed += slab.bytes().len();
                        if *consumed > 4 * 1024 * 1024 { return Err(wire_err("decoded events exceed the per-read byte limit")); }
                        let mut rec: p::DecodeRecord = hya_native_v3_wire::rpc::decode_message(slab.bytes(), enc).map_err(wire_err)?;
                        let env = rec.event.take().and_then(|e| e.envelope).filter(|e| e.session == sess_str)
                            .ok_or_else(|| wire_err("decoder event was outside the bound session"))?;
                        let ev = env.event.ok_or_else(|| wire_err("missing decoded event"))?;
                        let p = Packet { message: (), attachments: rec.attachments.into_iter().map(|b| Attachment::Bytes { media: b.media, data: b.data }).collect() };
                        let ev = decode_v3_event(&p, sess, ev).map_err(wire_err)?;
                        let m = match &ev {
                            Event::TextStart { message, .. } | Event::TextDelta { message, .. } | Event::TextReplace { message, .. }
                            | Event::TextEnd { message, .. } | Event::ReasoningStart { message, .. } | Event::ReasoningDelta { message, .. }
                            | Event::ReasoningReplace { message, .. } | Event::ReasoningEnd { message, .. } | Event::ToolInputStart { message, .. }
                            | Event::ToolInputDelta { message, .. } | Event::ToolCallRequested { message, .. } | Event::MessageFinished { message, .. } => Some(*message),
                            Event::UsageRecorded { message, .. } => *message,
                            _ => None,
                        };
                        if m != Some(msg_id) { return Err(wire_err("decoder emitted an event outside the bound model message")); }
                        events.push(ev);
                    }
                }
            };
            loop {
                tokio::select! {
                    biased;
                    reply = running.wait_ref() => {
                        self.pending = None;
                        drain(events, &mut consumed)?;
                        let expected = Peer::decode_reply_raw(enc, protocol::DECODE_READ, reply).map_err(|e| wire_err(rpc_error(e)))?.message.records_emitted;
                        if expected != events.len() as u64 - prev_len { return Err(wire_err("decoder reported a mismatched record count")); }
                        return Ok(());
                    }
                    r = conduit.wait_readable(0) => { r.map_err(|c| wire_err(rpc_error(c.into())))?; drain(events, &mut consumed)?; }
                }
            }
        }
    }
}

// --- OAuth host + flow bridge ---

mod oauth {
    use std::{
        collections::{BTreeMap, HashMap, HashSet},
        fs,
        io::{self, Write as _},
        path::Path,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use crate::provider::{
        OAuthCredential, OAuthError, OAuthHttpClient, OAuthLoginRequest,
        login::{LoginPrompt, LoginWait},
        oauth::ProviderAuthFlow,
    };
    use crate::tool_loader::{Attachment, HostRpc, Incoming, Reply};
    use futures::future::BoxFuture;
    use hya_native_v3_wire::{
        dispatch::provider::{oauth, oauth_host},
        ffi::*,
        rpc::{CallError, Packet},
        wire::provider as p,
    };
    use secrecy::{ExposeSecret, SecretString};
    use serde_json::Value;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt as _, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    use super::super::{
        LazyLoaded, Peer, attach_json, box_async, decode_json, lock, offer_host_rpc, rpc_handler,
        scope_token,
    };
    use crate::app::oauth::decode_jwt_payload;

    #[derive(Default)]
    pub(in crate::app::native_v3) struct Flows(Mutex<HashMap<u64, Arc<Operation>>>);

    impl Flows {
        pub(in crate::app::native_v3) fn offer(self: &Arc<Self>) -> HostRpc {
            let flows = Arc::clone(self);
            let iface = Some((
                "hya.native.v3.provider.OAuthHost",
                oauth_host::ID,
                oauth_host::REVISION,
            ));
            offer_host_rpc(
                HostRpc::default(),
                iface,
                oauth_host::ID,
                true,
                move |call, pkt| {
                    let op = lock(&flows.0).get(&call.options.context_token).cloned();
                    async move {
                        let Some(op) = op else {
                            return Reply::new(STATUS_PERMISSION_DENIED, Vec::new());
                        };
                        let o = call.options;
                        tokio::select! {
                            () = call.cancelled() => Reply::new(STATUS_CANCELLED, Vec::new()),
                            r = oauth_host::dispatch(op.as_ref(), &call, oauth_host::REVISION, o.method_id, o.encoding, pkt) => Reply::from(r),
                        }
                    }
                },
            )
        }
    }

    struct Operation {
        http: Arc<dyn OAuthHttpClient>,
        origins: Arc<HashSet<String>>,
        oauth_type: String,
        revoking: bool,
        data: Mutex<OpData>,
    }
    #[derive(Default)]
    struct OpData {
        flow: Option<u64>,
        tokens: HashMap<u64, SecretString>,
        credential: Option<(u64, OAuthCredential)>,
    }

    impl OpData {
        fn token(&self, t: u64) -> Result<String, CallError> {
            self.tokens
                .get(&t)
                .map(|s| s.expose_secret().clone())
                .ok_or_else(|| STATUS_PERMISSION_DENIED.into())
        }
        fn insert(&mut self, s: String) -> u64 {
            let t = scope_token();
            self.tokens.insert(t, SecretString::new(s));
            t
        }
        fn check_flow(&self, h: u64) -> Result<(), CallError> {
            if self.flow.is_some_and(|f| f != h) {
                Err(STATUS_PERMISSION_DENIED.into())
            } else {
                Ok(())
            }
        }
    }

    impl oauth_host::Handler<Incoming, Attachment> for Operation {
        rpc_handler! { self;
            post(input: p::PostRequest) -> p::PostResponse {
                let req = &input.message;
                let url = reqwest::Url::parse(&req.url).map_err(|_| STATUS_INVALID_ARGUMENT)?;
                if !self.origins.contains(&url.origin().ascii_serialization()) || !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
                    return Err(STATUS_PERMISSION_DENIED.into());
                }
                let form = {
                    let data = lock(&self.data);
                    data.check_flow(req.flow)?;
                    if data.credential.is_some() { return Err(STATUS_FAILED_PRECONDITION.into()); }
                    req.form.iter().map(|f| match &f.value {
                        Some(p::form_field::Value::Text(t)) => Ok((f.name.clone(), t.clone())),
                        Some(p::form_field::Value::SecretToken(t)) => Ok((f.name.clone(), data.token(*t)?)),
                        None => Err(STATUS_INVALID_ARGUMENT.into()),
                    }).collect::<Result<Vec<_>, CallError>>()?
                };
                let res = if let Some(r) = &req.json {
                    if !form.is_empty() { return Err(STATUS_INVALID_ARGUMENT.into()); }
                    let json = decode_json(&input, Some(r)).map_err(|_| STATUS_INVALID_ARGUMENT)?.ok_or(STATUS_INVALID_ARGUMENT)?;
                    self.http.post_json(url.as_str(), &json).await
                } else {
                    self.http.post_form(url.as_str(), &form).await
                }.map_err(|_| STATUS_UNAVAILABLE)?;
                let mut pkt = Packet::new(p::PostResponse { status: u32::from(res.status), ..Default::default() });
                if self.revoking { return Ok(pkt); }
                let mut body: Value = serde_json::from_slice(res.body.as_bytes()).map_err(|_| STATUS_DATA_LOSS)?;
                if let Some(obj) = body.as_object_mut() {
                    let (mut acct, mut exp) = (None, None);
                    for f in ["id_token", "access_token"] {
                        if let Some(claims) = obj.get(f).and_then(Value::as_str).and_then(decode_jwt_payload) {
                            acct = acct.or_else(|| jwt_acct(&claims));
                            exp = exp.or_else(|| jwt_exp(&claims));
                            if f == "id_token" && claims.is_object() { obj.insert("id_token_claims".into(), claims); }
                        }
                    }
                    let mut data = lock(&self.data);
                    for f in ["access_token", "refresh_token", "id_token"].into_iter().chain(req.secret_response_fields.iter().map(String::as_str)) {
                        if let Some(v) = obj.remove(f) {
                            let tok = v.as_str().ok_or(STATUS_DATA_LOSS)?;
                            if !tok.is_empty() { pkt.message.secret_tokens.insert(f.into(), data.insert(tok.into())); }
                        }
                    }
                    if !obj.get("account_id").and_then(Value::as_str).is_some_and(|id| !id.is_empty()) && let Some(id) = acct {
                        obj.insert("account_id".into(), Value::String(id));
                    }
                    if !obj.get("expires_in").and_then(Value::as_i64).is_some_and(|s| s > 0) && let Some(e) = exp {
                        let rem = e.saturating_sub(chrono::Utc::now().timestamp());
                        if rem > 0 { obj.insert("expires_in".into(), Value::from(rem)); }
                    }
                }
                pkt.message.public_body = attach_json(&mut pkt, &body).map_err(|_| STATUS_INTERNAL)?;
                Ok(pkt)
            }
            save_credential(input: p::SaveCredentialRequest) -> p::OAuthCredentialReceipt {
                if self.revoking { return Err(STATUS_FAILED_PRECONDITION.into()); }
                let req = input.message;
                let mut data = lock(&self.data);
                data.check_flow(req.flow)?;
                if data.credential.is_some() { return Err(STATUS_FAILED_PRECONDITION.into()); }
                let handle = scope_token();
                let access = data.token(req.access_token)?;
                let id_tok = req.id_token.map(|t| data.token(t)).transpose()?;
                let exp = req.expires_at_millis
                    .or_else(|| tok_exp_ms(id_tok.as_deref()).or_else(|| tok_exp_ms(Some(&access))))
                    .ok_or(STATUS_INVALID_ARGUMENT)?;
                let account_id = req.account_id.filter(|id| !id.is_empty())
                    .or_else(|| tok_acct(id_tok.as_deref()).or_else(|| tok_acct(Some(&access))));
                let expires_at = chrono::DateTime::from_timestamp_millis(exp)
                    .ok_or(STATUS_INVALID_ARGUMENT)?
                    .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
                let cred = OAuthCredential {
                    oauth_type: self.oauth_type.clone(), client_id: req.client_id.filter(|id| !id.is_empty()),
                    access_token: access, refresh_token: req.refresh_token.map(|t| data.token(t)).transpose()?.unwrap_or_default(),
                    id_token: id_tok, expires_at, account_id: account_id.clone(),
                };
                data.credential = Some((handle, cred));
                Ok(Packet::new(p::OAuthCredentialReceipt { credential_handle: handle, expires_at_millis: Some(exp), account_id }))
            }
        }
    }

    pub(super) struct Flow {
        _gen: Arc<LazyLoaded>,
        peer: Peer,
        handle: u64,
        revision: u32,
        facts: p::OAuthRegistration,
        origins: Arc<HashSet<String>>,
        flows: Arc<Flows>,
    }

    impl Flow {
        pub(super) fn register(
            gen_: Arc<LazyLoaded>,
            handle: u64,
            facts: p::OAuthRegistration,
            flows: Arc<Flows>,
        ) -> anyhow::Result<Arc<dyn ProviderAuthFlow>> {
            anyhow::ensure!(
                !facts.oauth_type.is_empty() && !facts.http_origins.is_empty(),
                "native OAuth registration requires a type and HTTP origins"
            );
            anyhow::ensure!(
                !facts.loopback_only || facts.supports_loopback,
                "native OAuth loopback_only requires supports_loopback"
            );
            let origins = facts
                .http_origins
                .iter()
                .map(|v| {
                    let u = reqwest::Url::parse(v)?;
                    let local = u.scheme() == "http"
                        && u.host_str()
                            .is_some_and(|h| matches!(h, "localhost" | "127.0.0.1" | "[::1]"));
                    anyhow::ensure!(
                        u.path() == "/"
                            && u.query().is_none()
                            && u.fragment().is_none()
                            && u.username().is_empty()
                            && u.password().is_none()
                            && (u.scheme() == "https" || local),
                        "native OAuth origin must be HTTPS or local HTTP"
                    );
                    Ok(u.origin().ascii_serialization())
                })
                .collect::<anyhow::Result<_>>()?;
            let revision = gen_
                .description
                .exports
                .iter()
                .find(|e| {
                    e.handle == handle
                        && (e.interface_id == oauth::ID
                            || (e.interface_id == 0
                                && e.interface == "hya.native.v3.provider.OAuth"))
                })
                .map_or(1, |e| e.revision);
            Ok(Arc::new(Self {
                revision,
                peer: Peer::new(&gen_),
                _gen: gen_,
                handle,
                facts,
                origins: Arc::new(origins),
                flows,
            }))
        }

        fn op(
            &self,
            http: Arc<dyn OAuthHttpClient>,
            data: OpData,
            revoking: bool,
        ) -> (Arc<Operation>, FlowGuard<'_>) {
            let ctx = scope_token();
            let op = Arc::new(Operation {
                http,
                oauth_type: self.facts.oauth_type.clone(),
                origins: self.origins.clone(),
                revoking,
                data: Mutex::new(data),
            });
            lock(&self.flows.0).insert(ctx, op.clone());
            (
                op,
                FlowGuard {
                    flow: self,
                    ctx,
                    handle: None,
                },
            )
        }

        async fn run(
            &self,
            login: Option<OAuthLoginRequest>,
            cred: Option<&OAuthCredential>,
            http: Arc<dyn OAuthHttpClient>,
        ) -> Result<OAuthCredential, OAuthError> {
            use p::o_auth_step_response::Outcome;
            let loopback = login
                .as_ref()
                .is_some_and(|l| l.loopback || self.facts.loopback_only);
            let host_id = match login {
                Some(_) => Some(load_host_id(
                    &crate::version::paths::data_dir().ok_or_else(|| {
                        OAuthError::Config(crate::app::auth::MISSING_DATA_DIR.into())
                    })?,
                )?),
                None => None,
            };
            let mut listener = if loopback {
                Some(TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 1455)).await?)
            } else {
                None
            };
            let mut data = OpData::default();
            let credential_token = cred.map(|c| data.insert(c.refresh_token.clone()));
            let client_id = cred
                .and_then(|c| c.client_id.as_deref())
                .or_else(|| login.as_ref().and_then(|l| l.client_id.as_deref()));
            let hints = login.as_ref().filter(|_| self.revision >= 3);
            let id_token_hint = hints.and_then(|l| l.id_token_hint.as_ref());
            let hint_token = id_token_hint.map(|_| scope_token());
            let (op, mut guard) = self.op(http, data, false);
            let req = p::StartRequest {
                handle: self.handle,
                operation: if cred.is_some() {
                    p::OAuthOperation::OauthOperationRefresh
                } else {
                    p::OAuthOperation::OauthOperationLogin
                } as i32,
                loopback,
                credential_token,
                redirect_uri: loopback.then(|| {
                    if self.revision >= 3 {
                        "http://127.0.0.1:1455/auth/callback"
                    } else {
                        "http://localhost:1455/auth/callback"
                    }
                    .into()
                }),
                client_id: client_id.map(str::to_owned),
                host_id,
                login_hint: hints.and_then(|l| l.login_hint.clone()),
                id_token_hint: hint_token,
            };
            let mut reply = guard.call(oauth::START, req, &op).await?;
            let flow = reply.flow;
            loop {
                let mut adv = p::AdvanceRequest {
                    flow,
                    ..Default::default()
                };
                match reply
                    .outcome
                    .ok_or_else(|| proto_err("missing native OAuth outcome"))?
                {
                    Outcome::Credential(r) => {
                        return lock(&op.data)
                            .credential
                            .take()
                            .filter(|(h, _)| *h == r.credential_handle)
                            .map(|(_, c)| c)
                            .ok_or_else(|| proto_err("invalid OAuth credential receipt"));
                    }
                    Outcome::Revoked(_) => {
                        return Err(proto_err("unexpected OAuth revocation outcome"));
                    }
                    Outcome::PollAfterMillis(d) => {
                        tokio::time::sleep(Duration::from_millis(d.max(1))).await
                    }
                    Outcome::Prompt(pr) => {
                        let login = login
                            .as_ref()
                            .ok_or_else(|| proto_err("refresh tried to prompt for login"))?;
                        let url = reqwest::Url::parse(&pr.url)
                            .map_err(|_| proto_err("invalid OAuth browser URL"))?;
                        if url.scheme() != "https"
                            || !self.origins.contains(&url.origin().ascii_serialization())
                            || !url.username().is_empty()
                            || url.password().is_some()
                            || url.query_pairs().any(|(n, _)| n == "id_token_hint")
                        {
                            return Err(proto_err("unsafe OAuth browser URL"));
                        }
                        validate_hint_query(&url, &pr.secret_query, hint_token, client_id)?;
                        // The secret hint goes only into the URL the browser
                        // opens on this machine, never into the one shown.
                        let browser_url = id_token_hint
                            .filter(|_| !pr.secret_query.is_empty())
                            .map(|h| {
                                let mut burl = url.clone();
                                burl.query_pairs_mut()
                                    .append_pair("id_token_hint", h.expose_secret());
                                SecretString::new(burl.as_str().to_owned())
                            });
                        login
                            .interaction
                            .prompt(
                                LoginPrompt {
                                    url: url.as_str().to_owned(),
                                    browser_url,
                                    verification_code: pr.verification_code.clone(),
                                    wait: if pr.loopback {
                                        LoginWait::Callback
                                    } else {
                                        LoginWait::Poll
                                    },
                                    open_browser: login.browser.unwrap_or(pr.loopback),
                                },
                                std::time::Instant::now() + login.timeout,
                            )
                            .await?;
                        if pr.loopback {
                            let l = listener
                                .take()
                                .ok_or_else(|| proto_err("unexpected OAuth callback"))?;
                            let st = pr
                                .callback_state
                                .filter(|s| !s.is_empty())
                                .ok_or_else(|| proto_err("missing OAuth callback state"))?;
                            let (code, params) = callback(l, &st).await?;
                            adv.redirect_params = params;
                            adv.redirect_token = Some(lock(&op.data).insert(code));
                        }
                    }
                }
                reply = guard.call(oauth::ADVANCE, adv, &op).await?;
            }
        }

        async fn revoke_session(
            &self,
            cred: &OAuthCredential,
            http: Arc<dyn OAuthHttpClient>,
        ) -> Result<(), OAuthError> {
            use p::o_auth_step_response::Outcome;
            let mut data = OpData::default();
            let credential_token = data.insert(cred.refresh_token.clone());
            let (op, mut guard) = self.op(http, data, true);
            let req = p::RevokeRequest {
                handle: self.handle,
                credential_token,
                client_id: cred.client_id.clone(),
            };
            let mut reply = guard.call(oauth::REVOKE, req, &op).await?;
            loop {
                match reply.outcome {
                    Some(Outcome::Revoked(_)) => return Ok(()),
                    Some(Outcome::PollAfterMillis(d)) => {
                        tokio::time::sleep(Duration::from_millis(d.max(1))).await;
                        let adv = p::AdvanceRequest {
                            flow: reply.flow,
                            ..Default::default()
                        };
                        reply = guard.call(oauth::ADVANCE, adv, &op).await?;
                    }
                    _ => return Err(proto_err("unexpected OAuth revoke outcome")),
                }
            }
        }
    }

    struct FlowGuard<'a> {
        flow: &'a Flow,
        ctx: u64,
        handle: Option<u64>,
    }
    impl FlowGuard<'_> {
        async fn call<I: hya_native_v3_wire::rpc::WireMessage>(
            &mut self,
            method: hya_native_v3_wire::rpc::Method<I, p::OAuthStepResponse>,
            req: I,
            op: &Operation,
        ) -> Result<p::OAuthStepResponse, OAuthError> {
            let reply = self
                .flow
                .peer
                .call_ctx(method, req, self.ctx)
                .await
                .map_err(proto_err)?
                .message;
            if let Some(h) = self.handle {
                if reply.flow != h {
                    return Err(proto_err("native OAuth changed its flow handle"));
                }
            } else {
                if reply.flow == 0 {
                    return Err(proto_err("native OAuth returned a zero flow handle"));
                }
                self.handle = Some(reply.flow);
                lock(&op.data).flow = self.handle;
            }
            Ok(reply)
        }
    }
    impl Drop for FlowGuard<'_> {
        fn drop(&mut self) {
            lock(&self.flow.flows.0).remove(&self.ctx);
            if let Some(flow) = self.handle {
                let _ = self.flow.peer.start_if_loaded(
                    oauth::RELEASE,
                    Packet::new(p::ReleaseRequest { flow }),
                    None,
                    0,
                );
            }
        }
    }

    impl ProviderAuthFlow for Flow {
        fn oauth_type(&self) -> &str {
            &self.facts.oauth_type
        }
        fn default_base_url(&self) -> &str {
            &self.facts.default_base_url
        }
        fn default_model(&self) -> &str {
            &self.facts.default_model
        }
        fn supports_loopback(&self) -> bool {
            self.facts.supports_loopback
        }
        fn requires_loopback(&self) -> bool {
            self.facts.loopback_only
        }
        fn supports_revoke(&self) -> bool {
            self.revision >= 3 && self.facts.supports_revoke
        }
        box_async! { self;
            revoke(cred: &'a OAuthCredential, http: Arc<dyn OAuthHttpClient>) -> Result<(), OAuthError> {
                if !self.supports_revoke() || cred.oauth_type != self.facts.oauth_type {
                    return Err(proto_err("revocation is unsupported for this OAuth credential"));
                }
                tokio::time::timeout(Duration::from_secs(60), self.revoke_session(cred, http)).await
                    .map_err(|_| OAuthError::Timeout("native OAuth revocation".into()))?
            }
            login(req: OAuthLoginRequest, http: Arc<dyn OAuthHttpClient>) -> Result<OAuthCredential, OAuthError> {
                tokio::time::timeout(req.timeout, self.run(Some(req), None, http)).await
                    .map_err(|_| OAuthError::Timeout("native OAuth login".into()))?
            }
            refresh(cred: &'a OAuthCredential, http: Arc<dyn OAuthHttpClient>) -> Result<OAuthCredential, OAuthError> {
                if cred.oauth_type != self.facts.oauth_type { return Err(proto_err("OAuth credential type does not match the flow")); }
                let mut r = tokio::time::timeout(Duration::from_secs(60), self.run(None, Some(cred), http)).await
                    .map_err(|_| OAuthError::Timeout("native OAuth refresh".into()))??;
                if r.refresh_token.is_empty() { r.refresh_token.clone_from(&cred.refresh_token); }
                if r.account_id.is_none() { r.account_id.clone_from(&cred.account_id); }
                if r.client_id.is_none() { r.client_id.clone_from(&cred.client_id); }
                if r.id_token.is_none() { r.id_token.clone_from(&cred.id_token); }
                Ok(r)
            }
        }
    }

    fn proto_err(e: impl std::fmt::Display) -> OAuthError {
        OAuthError::Protocol(e.to_string())
    }

    fn validate_hint_query(
        url: &reqwest::Url,
        q: &BTreeMap<String, u64>,
        hint: Option<u64>,
        cid: Option<&str>,
    ) -> Result<(), OAuthError> {
        if q.is_empty() {
            return Ok(());
        }
        if q.len() != 1 || !hint.is_some_and(|t| q.get("id_token_hint") == Some(&t)) {
            return Err(proto_err("invalid OAuth browser query token"));
        }
        let has = |k, v| {
            url.query_pairs()
                .filter(|(n, _)| n == k)
                .map(|(_, val)| val)
                .eq([v])
        };
        if !cid
            .filter(|id| !id.is_empty())
            .is_some_and(|id| has("client_id", id))
            || !has("response_type", "code")
        {
            return Err(proto_err(
                "OAuth ID-token hint requires a code authorization request for the selected client",
            ));
        }
        Ok(())
    }

    fn load_host_id(dir: &Path) -> Result<String, OAuthError> {
        let path = dir.join("oauth-host-id");
        let io_err = |e: io::Error| io::Error::new(e.kind(), format!("{}: {e}", path.display()));
        let value = match fs::read_to_string(&path) {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(dir).map_err(io_err)?;
                let mut f = tempfile::NamedTempFile::new_in(dir).map_err(io_err)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    f.as_file()
                        .set_permissions(fs::Permissions::from_mode(0o600))
                        .map_err(io_err)?;
                }
                let v = uuid::Uuid::new_v4().urn().to_string();
                f.write_all(v.as_bytes()).map_err(io_err)?;
                match f.persist_noclobber(&path) {
                    Ok(_) => return Ok(v),
                    Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                        fs::read_to_string(&path).map_err(io_err)?
                    }
                    Err(e) => return Err(io_err(e.error).into()),
                }
            }
            Err(e) => return Err(io_err(e).into()),
        };
        if !uuid::Uuid::parse_str(&value).is_ok_and(|id| {
            id.get_version() == Some(uuid::Version::Random)
                && id.get_variant() == uuid::Variant::RFC4122
                && id.urn().to_string() == value
        }) {
            return Err(io_err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid OAuth host id",
            ))
            .into());
        }
        Ok(value)
    }

    async fn callback(
        listener: TcpListener,
        state: &str,
    ) -> Result<(String, BTreeMap<String, String>), OAuthError> {
        loop {
            let (mut stream, _) = listener.accept().await?;
            let mut bytes = Vec::new();
            let read = tokio::time::timeout(
                Duration::from_secs(5),
                BufReader::new(&mut stream)
                    .take(8192)
                    .read_until(b'\n', &mut bytes),
            )
            .await;
            let line = std::str::from_utf8(&bytes)
                .ok()
                .filter(|_| matches!(read, Ok(Ok(_))) && bytes.ends_with(b"\n"));
            let target = line
                .and_then(|l| l.strip_prefix("GET "))
                .and_then(|l| l.split_once(' '))
                .map(|(t, _)| t);
            let url = target
                .filter(|t| t.starts_with("/auth/callback?"))
                .and_then(|t| reqwest::Url::parse(&format!("http://localhost{t}")).ok());
            let mut params: BTreeMap<_, _> = url
                .as_ref()
                .map(|u| u.query_pairs().into_owned().collect())
                .unwrap_or_default();
            let valid = params.remove("state").is_some_and(|r| r == state);
            let (status, body) = if valid {
                ("200 OK", "OAuth callback received. Return to Hya.")
            } else {
                ("400 Bad Request", "Invalid OAuth callback.")
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            if valid {
                let code = params
                    .remove("code")
                    .filter(|c| !c.is_empty())
                    .ok_or_else(|| match params.get("error") {
                        Some(e) => {
                            proto_err(format!("OAuth callback did not grant authorization: {e}"))
                        }
                        None => proto_err("OAuth callback did not grant authorization"),
                    })?;
                return Ok((code, params));
            }
        }
    }

    fn jwt_acct(c: &Value) -> Option<String> {
        c.get("https://api.openai.com/auth")
            .and_then(|a| a.get("chatgpt_account_id"))
            .or_else(|| c.get("chatgpt_account_id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
    }
    fn jwt_exp(c: &Value) -> Option<i64> {
        c.get("exp").and_then(Value::as_i64).filter(|&v| v > 0)
    }
    fn tok_acct(t: Option<&str>) -> Option<String> {
        decode_jwt_payload(t?).and_then(|c| jwt_acct(&c))
    }
    fn tok_exp_ms(t: Option<&str>) -> Option<i64> {
        decode_jwt_payload(t?)
            .and_then(|c| jwt_exp(&c))
            .and_then(|s| s.checked_mul(1_000))
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used)]
    mod tests {
        use super::*;
        use base64::Engine as _;

        #[tokio::test]
        async fn oauth_hints_host_id_callback_and_jwt_helpers() {
            let url = |q: &str| {
                reqwest::Url::parse(&format!("https://example.invalid/authorize?{q}")).unwrap()
            };
            let valid = url("response_type=code&client_id=client%2B1");
            let hint = BTreeMap::from([("id_token_hint".into(), 42)]);
            assert!(validate_hint_query(&valid, &hint, Some(42), Some("client+1")).is_ok());
            assert!(
                validate_hint_query(
                    &valid,
                    &BTreeMap::from([("id_token_hint".into(), 43)]),
                    Some(42),
                    Some("client+1"),
                )
                .is_err()
            );
            assert!(
                validate_hint_query(
                    &url("response_type=code&client_id=other"),
                    &hint,
                    Some(42),
                    Some("client+1"),
                )
                .is_err()
            );
            assert!(validate_hint_query(&valid, &hint, Some(42), None).is_err());

            let dir = tempfile::tempdir().unwrap();
            let id = load_host_id(dir.path()).unwrap();
            assert_eq!(load_host_id(dir.path()).unwrap(), id);
            let path = dir.path().join("oauth-host-id");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                assert_eq!(
                    fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
            fs::write(&path, "invalid-id").unwrap();
            assert!(
                load_host_id(dir.path())
                    .unwrap_err()
                    .to_string()
                    .contains(&path.display().to_string())
            );

            let l = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let mut c = tokio::net::TcpStream::connect(l.local_addr().unwrap())
                .await
                .unwrap();
            c.write_all(b"GET /auth/callback?state=known&error=access_denied HTTP/1.1\r\n\r\n")
                .await
                .unwrap();
            assert!(
                callback(l, "known")
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("access_denied")
            );

            let b64 = |b: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b);
            let tok = format!(
                "{}.{}.sig",
                b64(br#"{"alg":"RS256"}"#),
                b64(br#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct_123"},"exp":1900000000}"#)
            );
            assert_eq!(tok_acct(Some(&tok)).as_deref(), Some("acct_123"));
            assert_eq!(tok_exp_ms(Some(&tok)), Some(1_900_000_000_000));
            assert_eq!(tok_acct(Some("opaque")), None);
            assert_eq!(tok_exp_ms(Some("opaque")), None);
        }
    }
}

#[cfg(test)]
mod tests;
