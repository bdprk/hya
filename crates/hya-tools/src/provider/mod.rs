pub mod http;
pub mod login;
pub mod process;
pub mod proxy;

use std::{collections::BTreeMap, time::Duration};

use async_trait::async_trait;
use futures::stream::BoxStream;
use hya_native_v3_wire::domain::{Event, Message, MessageId, ModelRef, SessionId, ToolSchema};
use thiserror::Error;

pub use {
    catalog::{
        CatalogNotice, ModelCatalogSource, ProviderAuthState, ProviderCatalogResult,
        ProviderCatalogSnapshot, ProviderCatalogSource, ProviderCatalogState,
    },
    catalog_discovery::{
        AuthPresence, CatalogDiscoveryRequest, CatalogFailure, DiscoveredModel,
        ProviderDiscoveryOutcome, discover_models, parse_catalog_payload,
    },
    compact::{
        COMPACT_CONTEXT_MARKER, RESPONSES_COMPACT_ITEMS_MARKER, format_responses_compact_system,
        parse_responses_compact_items,
    },
    compat::{MaxTokensField, ModelCompat, ModelCost, ReasoningField},
    dev::DevProvider,
    http::{
        AccountLister, AccountRefresher, AccountResolver, AuthRefresher, BearerResolver,
        CredentialResolver, HttpProvider, ModelLimitOverride, ModelMetadata, ResolvedAccount,
        RetryConfig,
    },
    hya_native_v3_wire::domain::context::{ReasoningReplayPolicy, current_turn_start},
    kinds::{KindConflict, OAuthKind, ProviderKindEntry, ProviderKinds},
    oauth::{
        OAuthCredential, OAuthError, OAuthHttpClient, OAuthHttpResponse, OAuthLoginRequest,
        ProviderAuthFlow, ReqwestOAuthHttpClient,
    },
    openai::{OpenAiChatDecoder, OpenAiChatProtocol},
    process::{ProcessProvider, ProcessProviderKind},
    proxy::{apply_proxy, redact_proxy_url, validate_proxy_url},
    router::ProviderRouter,
    secrecy::{ExposeSecret, SecretString},
    wire::invalid_tool_arguments,
};

pub type EventStream = BoxStream<'static, Result<Event, ProviderError>>;

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("http: {0}")]
    Http(String),
    #[error("http: {0}")]
    StreamInterrupted(String),
    #[error("transport: {0}")]
    Transport(String),
    #[error("http status {status}: {message}")]
    HttpStatus {
        status: u16,
        message: String,
        retry_after: Option<Duration>,
    },
    #[error("unknown provider for model: {0}")]
    UnknownModel(String),
    #[error("incompatible route: {0}")]
    Incompatible(String),
    #[error("encode: {0}")]
    Encode(String),
    #[error("decode: {0}")]
    Decode(String),
    #[error("auth expired for provider '{provider}': {hint}")]
    AuthExpired { provider: String, hint: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReasoningEffort {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProviderRetryClass {
    Transient,
    InterruptedBody,
    TruncatedBody,
    Terminal,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestPurpose {
    Completion,
    Catalog,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Capabilities {
    pub streaming_tool_calls: bool,
    pub usage_reporting: bool,
    pub reasoning_request: bool,
    pub max_context: u32,
    pub max_output: u32,
    pub image_input: Option<bool>,
    pub prompt_caching: bool,
    pub cost: Option<ModelCost>,
    pub modalities_input: Option<Vec<String>>,
    pub modalities_output: Option<Vec<String>>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderModel {
    pub provider_id: String,
    pub model_id: String,
    pub capabilities: Capabilities,
    pub reasoning_variants: Vec<String>,
    pub reasoning_default: Option<ReasoningEffort>,
    pub reasoning: Option<bool>,
    pub display_name: Option<String>,
    pub source: ModelCatalogSource,
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProviderAccountCandidate {
    pub account_id: String,
    pub label: Option<String>,
    pub auth_kind: String,
    pub email: Option<String>,
    pub base_url_host: Option<String>,
    pub active: bool,
    pub signed_in: bool,
    pub expired: bool,
}
#[derive(Clone, Debug)]
pub struct CompletionRequest {
    pub model: ModelRef,
    pub system: Option<String>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolSchema>,
    pub temperature: Option<f32>,
    pub max_output_tokens: Option<u32>,
    pub reasoning: Option<ReasoningEffort>,
    pub headers: BTreeMap<String, String>,
    pub account_selector: Option<String>,
    pub skip_transient_retry: bool,
}
#[derive(Clone, Debug)]
pub struct CompactedWindow {
    pub items: Vec<serde_json::Value>,
}
#[derive(Clone)]
pub struct RouteCredential {
    pub token: SecretString,
    pub account_id: Option<String>,
    pub oauth_type: Option<String>,
}
#[derive(Clone, PartialEq, Eq)]
pub struct RequestHeader {
    pub name: String,
    pub value: String,
    pub sensitive: bool,
}

pub trait CompactWire: Send + Sync {
    fn endpoint(&self, base: &str) -> String;
    fn encode(
        &self,
        messages: &[Message],
        system: Option<&str>,
        model_id: &str,
        images: bool,
    ) -> Result<serde_json::Value, ProviderError>;
    fn parse(&self, payload: &serde_json::Value) -> Result<Vec<serde_json::Value>, ProviderError>;
}

pub trait Decoder: Send {
    fn push(&mut self, data: &str) -> Result<Vec<Event>, ProviderError>;
    fn finish(&mut self) -> Result<Vec<Event>, ProviderError>;
}

#[must_use]
pub fn valid_provider_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn preflight(caps: &Capabilities, req: &CompletionRequest) -> Result<(), ProviderError> {
    if !req.tools.is_empty() && !caps.streaming_tool_calls {
        return Err(ProviderError::Incompatible(
            "route does not support streaming tool calls".into(),
        ));
    }
    Ok(())
}

#[must_use]
pub fn bearer_header(c: Option<&RouteCredential>) -> Option<RequestHeader> {
    c.map(|c| RequestHeader::new("authorization", format!("Bearer {}", c.token()), true))
}

impl ProviderError {
    #[must_use]
    pub fn is_retryable_before_stream(&self) -> bool {
        self.retry_class() == ProviderRetryClass::Transient
    }

    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::HttpStatus { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    #[must_use]
    pub fn retry_class(&self) -> ProviderRetryClass {
        match self {
            Self::Transport(_) => ProviderRetryClass::Transient,
            Self::HttpStatus { status, .. } if *status == 429 || (500..=599).contains(status) => {
                ProviderRetryClass::Transient
            }
            Self::StreamInterrupted(_) => ProviderRetryClass::InterruptedBody,
            Self::Decode(m)
                if {
                    let l = m.to_ascii_lowercase();
                    l == "error decoding response body"
                        || l.contains("unexpected eof")
                        || l.contains("unexpected end of file")
                } =>
            {
                ProviderRetryClass::TruncatedBody
            }
            _ => ProviderRetryClass::Terminal,
        }
    }
}

impl ProviderModel {
    #[must_use]
    pub fn model_ref(&self) -> ModelRef {
        ModelRef::new(format!("{}/{}", self.provider_id, self.model_id))
    }
}

impl RouteCredential {
    #[must_use]
    pub fn new(token: impl Into<String>, account_id: Option<String>) -> Self {
        Self {
            token: SecretString::new(token.into()),
            account_id,
            oauth_type: None,
        }
    }

    #[must_use]
    pub fn with_oauth_type(mut self, oauth_type: Option<String>) -> Self {
        self.oauth_type = oauth_type;
        self
    }

    #[must_use]
    pub fn token(&self) -> &str {
        self.token.expose_secret()
    }
}

impl RequestHeader {
    pub fn new(name: impl Into<String>, value: impl Into<String>, sensitive: bool) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            sensitive,
        }
    }
}

impl ReasoningEffort {
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "off" | "none" => Self::Off,
            "minimal" => Self::Minimal,
            "low" => Self::Low,
            "medium" | "med" => Self::Medium,
            "high" => Self::High,
            "xhigh" => Self::XHigh,
            "max" => Self::Max,
            _ => return None,
        })
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }

    #[must_use]
    pub fn openai_label(self, _: &str) -> Option<&'static str> {
        match self {
            Self::Off => None,
            Self::XHigh | Self::Max => Some("xhigh"),
            o => Some(o.as_str()),
        }
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    fn id(&self) -> &str;
    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities>;
    fn reasoning_default(&self, _: &ModelRef) -> Option<ReasoningEffort> {
        None
    }
    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        ReasoningReplayPolicy::None
    }
    fn sends_tool_images(&self, _: &Capabilities) -> bool {
        false
    }
    fn catalog(&self) -> Vec<ProviderModel> {
        Vec::new()
    }
    fn account_candidates(&self) -> Vec<ProviderAccountCandidate> {
        Vec::new()
    }
    fn supports_reasoning_effort(&self, m: &ModelRef, e: ReasoningEffort) -> Option<bool> {
        self.capabilities(m)
            .map(|c| e == ReasoningEffort::Off || c.reasoning_request)
    }
    async fn stream(
        &self,
        req: CompletionRequest,
        s: SessionId,
        m: MessageId,
    ) -> Result<EventStream, ProviderError>;
    async fn compact_responses(
        &self,
        _: &ModelRef,
        _: &[Message],
        _: Option<&str>,
    ) -> Result<Option<CompactedWindow>, ProviderError> {
        Ok(None)
    }
}

pub trait Protocol: Send + Sync {
    fn kind(&self) -> &str;
    fn description(&self) -> &str;
    fn encode(&self, req: &CompletionRequest) -> Result<serde_json::Value, ProviderError>;
    fn decoder(
        &self,
        session: SessionId,
        message: MessageId,
        reasoning: Option<ReasoningEffort>,
    ) -> Box<dyn Decoder>;
    fn aliases(&self) -> &[&str] {
        &[]
    }
    fn endpoint_url(&self, base: &str, _: &str) -> String {
        base.to_owned()
    }
    fn auth_headers(
        &self,
        c: Option<&RouteCredential>,
        _: RequestPurpose,
        _: Option<&str>,
    ) -> Vec<RequestHeader> {
        bearer_header(c).into_iter().collect()
    }
    fn gateway_auth_headers(
        &self,
        c: Option<&RouteCredential>,
        p: RequestPurpose,
        m: Option<&str>,
    ) -> Vec<RequestHeader> {
        self.auth_headers(c, p, m)
    }
    fn compaction(&self) -> Option<&dyn CompactWire> {
        None
    }
    fn min_output_tokens(&self) -> u32 {
        1
    }
    fn models_url(&self, base: &str) -> Result<String, CatalogFailure> {
        catalog_discovery::models_resource_url(base, None).map(String::from)
    }
    fn models_page_url(&self, ep: &str, cur: Option<&str>) -> Result<String, CatalogFailure> {
        cur.map_or_else(
            || Ok(ep.to_owned()),
            |c| catalog_discovery::append_query(ep, "after_id", c),
        )
    }
    fn models_next_cursor(&self, _: &serde_json::Value) -> Result<Option<String>, CatalogFailure> {
        Ok(None)
    }
    fn parse_models(&self, p: &serde_json::Value) -> Result<Vec<DiscoveredModel>, CatalogFailure> {
        catalog_discovery::parse_rows(p, &catalog_discovery::RowShape::DATA)
    }
    fn supports_prompt_cache(&self) -> bool {
        false
    }
    fn supports_tool_images(&self) -> bool {
        true
    }
    fn encode_with_compat(
        &self,
        r: &CompletionRequest,
        l: Option<u32>,
        img: bool,
        _: &ModelCompat,
    ) -> Result<serde_json::Value, ProviderError> {
        self.encode_for_model(r, l, img)
    }
    fn post_encode(&self, _: &mut serde_json::Value, _: &mut BTreeMap<String, String>, _: bool) {}
    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        ReasoningReplayPolicy::None
    }
    fn reasoning_variant_labels(&self) -> &'static [&'static str] {
        &[]
    }
    fn encode_for_model(
        &self,
        r: &CompletionRequest,
        _: Option<u32>,
        _: bool,
    ) -> Result<serde_json::Value, ProviderError> {
        self.encode(r)
    }
}

pub mod compat {
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
    #[serde(deny_unknown_fields)]
    pub struct ModelCost {
        pub input: f64,
        pub output: f64,
        pub cache_read: Option<f64>,
        pub cache_write: Option<f64>,
    }

    impl ModelCost {
        /// Cost of normalized token usage in USD. Output already includes reasoning.
        #[must_use]
        #[allow(clippy::cast_precision_loss)]
        pub fn usd_for(self, tokens: hya_native_v3_wire::domain::TokenUsage) -> Option<f64> {
            let cost = (tokens.input as f64 / 1e6) * self.input
                + (tokens.output as f64 / 1e6) * self.output
                + (tokens.cache_read as f64 / 1e6) * self.cache_read.unwrap_or(self.input)
                + (tokens.cache_write as f64 / 1e6) * self.cache_write.unwrap_or(self.input);
            (cost.is_finite() && cost >= 0.0).then_some(cost)
        }

        /// Cost from untrusted prices: only finite, non-negative prices are kept,
        /// and there is no cost without valid input and output prices.
        pub fn checked(
            input: f64,
            output: f64,
            cache_read: Option<f64>,
            cache_write: Option<f64>,
        ) -> Option<Self> {
            let ok = |v: &f64| v.is_finite() && *v >= 0.0;
            (ok(&input) && ok(&output)).then(|| Self {
                input,
                output,
                cache_read: cache_read.filter(ok),
                cache_write: cache_write.filter(ok),
            })
        }
    }

    #[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ReasoningField {
        ReasoningContent,
        Reasoning,
        None,
    }

    #[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum MaxTokensField {
        MaxTokens,
        MaxCompletionTokens,
    }

    #[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
    #[serde(default, deny_unknown_fields)]
    pub struct ModelCompat {
        pub reasoning_field: Option<ReasoningField>,
        pub require_reasoning_replay: Option<bool>,
        pub max_tokens_field: Option<MaxTokensField>,
        pub supports_stream_options: Option<bool>,
        pub supports_developer_role: Option<bool>,
        pub headers: BTreeMap<String, String>,
    }

    impl ModelCompat {
        pub fn overlay(&mut self, h: &Self) {
            self.reasoning_field = h.reasoning_field.or(self.reasoning_field);
            self.require_reasoning_replay =
                h.require_reasoning_replay.or(self.require_reasoning_replay);
            self.max_tokens_field = h.max_tokens_field.or(self.max_tokens_field);
            self.supports_stream_options =
                h.supports_stream_options.or(self.supports_stream_options);
            self.supports_developer_role =
                h.supports_developer_role.or(self.supports_developer_role);
            self.headers.extend(h.headers.clone());
        }
    }
}

pub mod compact {
    use crate::provider::ProviderError;
    use hya_native_v3_wire::domain::context::TODO_LIST_HEADER;
    pub use hya_native_v3_wire::domain::context::{
        COMPACT_CONTEXT_MARKER, RESPONSES_COMPACT_ITEMS_MARKER,
    };
    use serde_json::{Value, json};

    #[must_use]
    pub fn format_responses_compact_system(items: &[Value]) -> String {
        format!(
            "{COMPACT_CONTEXT_MARKER}\n{RESPONSES_COMPACT_ITEMS_MARKER}\n{}",
            Value::Array(items.to_vec())
        )
    }

    pub fn parse_responses_compact_items(
        content: &str,
    ) -> Result<Option<Vec<Value>>, ProviderError> {
        let Some(rest) = content
            .strip_prefix(COMPACT_CONTEXT_MARKER)
            .and_then(|s| s.trim_start().strip_prefix(RESPONSES_COMPACT_ITEMS_MARKER))
            .map(str::trim_start)
        else {
            return Ok(None);
        };
        let (json_text, todos) = match rest.split_once("\n\n") {
            Some((j, t)) if t.starts_with(TODO_LIST_HEADER) => (j, Some(t)),
            _ => (rest, None),
        };
        match serde_json::from_slice::<Value>(json_text.as_bytes()).map_err(|e| {
            ProviderError::Decode(format!("invalid responses compact window payload: {e}"))
        })? {
            Value::Array(mut items) => {
                if let Some(t) = todos {
                    items.push(json!({"role": "system", "content": t}));
                }
                Ok(Some(items))
            }
            o => {
                let kind = match o {
                    Value::Null => "null",
                    Value::Bool(_) => "bool",
                    Value::Number(_) => "number",
                    Value::String(_) => "string",
                    Value::Array(_) => "array",
                    Value::Object(_) => "object",
                };
                Err(ProviderError::Decode(format!(
                    "responses compact window must be a JSON array, got {kind}"
                )))
            }
        }
    }
}

pub mod dev {
    use super::*;
    use futures::stream;
    use hya_native_v3_wire::domain::{FinishReason, Part, PartId, Role};

    #[derive(Default)]
    pub struct DevProvider;
    impl DevProvider {
        #[must_use]
        pub fn new() -> Self {
            Self
        }
    }

    #[async_trait]
    impl Provider for DevProvider {
        fn id(&self) -> &str {
            "hya"
        }

        fn capabilities(&self, m: &ModelRef) -> Option<Capabilities> {
            (m.as_str() == "hya/offline").then(|| Capabilities {
                streaming_tool_calls: true,
                ..Capabilities::default()
            })
        }

        fn catalog(&self) -> Vec<ProviderModel> {
            vec![ProviderModel {
                provider_id: "hya".into(),
                model_id: "offline".into(),
                capabilities: Capabilities {
                    streaming_tool_calls: true,
                    ..Capabilities::default()
                },
                reasoning_variants: Vec::new(),
                reasoning_default: None,
                reasoning: Some(false),
                display_name: None,
                source: ModelCatalogSource::Offline,
            }]
        }

        async fn stream(
            &self,
            req: CompletionRequest,
            session: SessionId,
            message: MessageId,
        ) -> Result<EventStream, ProviderError> {
            let notice = "No live provider is available. Configure a provider to continue.";
            let user: String = req
                .messages
                .iter()
                .rev()
                .find_map(|m| match m {
                    Message::User { parts, .. } => Some(
                        parts
                            .iter()
                            .filter_map(|p| match p {
                                Part::Text { text, .. } => Some(text.as_str()),
                                _ => None,
                            })
                            .collect::<String>(),
                    ),
                    _ => None,
                })
                .unwrap_or_default();
            let delta = if user.trim().is_empty() {
                notice.into()
            } else {
                format!("{user}\n\n{notice}")
            };
            let part = PartId::new();
            Ok(Box::pin(stream::iter(
                [
                    Event::TextStart {
                        session,
                        message,
                        part,
                    },
                    Event::TextDelta {
                        session,
                        message,
                        part,
                        delta,
                    },
                    Event::TextEnd {
                        session,
                        message,
                        part,
                    },
                    Event::MessageFinished {
                        session,
                        message,
                        role: Role::Assistant,
                        finish: FinishReason::Stop,
                        tokens: None,
                        cause: None,
                    },
                ]
                .into_iter()
                .map(Ok),
            )))
        }
    }
}

pub mod media {
    use crate::provider::ProviderError;
    use base64::Engine as _;
    use std::borrow::Cow;

    pub const IMAGE_MIMES: &[&str] = &["image/png", "image/jpeg", "image/gif", "image/webp"];

    pub enum ImageData<'a> {
        Url(&'a str),
        Base64 {
            mime: &'static str,
            payload: &'a str,
        },
    }

    pub fn image_url<'a>(media_type: &str, data: &'a str) -> Result<Cow<'a, str>, ProviderError> {
        match image_data(media_type, data)? {
            ImageData::Url(u) => Ok(Cow::Borrowed(u)),
            ImageData::Base64 { .. } if data.starts_with("data:") => Ok(Cow::Borrowed(data)),
            ImageData::Base64 { mime, payload } => {
                Ok(Cow::Owned(format!("data:{mime};base64,{payload}")))
            }
        }
    }

    #[must_use]
    pub fn base64_decoded_size(data: &str) -> Option<usize> {
        let (mut chunks, mut scratch, mut size) =
            (data.as_bytes().chunks(1_024).peekable(), [0_u8; 768], 0);
        while let Some(c) = chunks.next() {
            let n = base64::engine::general_purpose::STANDARD
                .decode_slice(c, &mut scratch)
                .ok()?;
            if chunks.peek().is_some() && n != 768 {
                return None;
            }
            size += n;
        }
        Some(size)
    }

    pub fn image_data<'a>(media_type: &str, data: &'a str) -> Result<ImageData<'a>, ProviderError> {
        let err = ProviderError::Incompatible;
        let mime = IMAGE_MIMES
            .iter()
            .copied()
            .find(|m| m.eq_ignore_ascii_case(media_type))
            .ok_or_else(|| err(format!("provider does not support media type {media_type}")))?;
        let payload = if let Some(rest) = data.strip_prefix("data:") {
            let (hdr, p) = rest
                .split_once(',')
                .ok_or_else(|| err("image data URL must contain a payload".into()))?;
            let mut it = hdr.split(';');
            if !it.next().unwrap_or_default().eq_ignore_ascii_case(mime)
                || !it.any(|x| x.eq_ignore_ascii_case("base64"))
            {
                return Err(err(format!(
                    "image data URL type does not match media type {media_type}"
                )));
            }
            p
        } else if data.starts_with("https://") || data.starts_with("http://") {
            return Ok(ImageData::Url(data));
        } else if data.contains("://") {
            return Err(err(
                "image media must be a data URL, HTTP URL, or base64 payload".into(),
            ));
        } else {
            data
        };
        base64_decoded_size(payload)
            .ok_or_else(|| err("image media must contain valid base64".into()))?;
        Ok(ImageData::Base64 { mime, payload })
    }
}

pub mod stream_error {
    use crate::provider::ProviderError;
    use serde_json::Value;
    use std::time::Duration;

    #[must_use]
    pub fn classify_error_frame(error: &Value, frame: &Value, fallback: &str) -> ProviderError {
        let msg = error
            .get("message")
            .and_then(Value::as_str)
            .or_else(|| error.as_str())
            .or_else(|| frame.get("message").and_then(Value::as_str))
            .unwrap_or(fallback);
        let status_of = |l: &str| {
            Some(match l.to_ascii_lowercase().as_str() {
                "rate_limit_error"
                | "rate_limit_exceeded"
                | "rate_limited"
                | "too_many_requests"
                | "resource_exhausted" => 429,
                "overloaded_error" | "overloaded" => 529,
                "service_unavailable" | "unavailable" => 503,
                "api_error"
                | "server_error"
                | "internal_error"
                | "internal_server_error"
                | "internal" => 500,
                "timeout_error" | "timeout" | "deadline_exceeded" | "gateway_timeout" => 504,
                "invalid_request_error"
                | "invalid_request"
                | "invalid_argument"
                | "bad_request"
                | "failed_precondition" => 400,
                "authentication_error" | "unauthenticated" | "invalid_api_key" => 401,
                "permission_error" | "permission_denied" => 403,
                "not_found_error" | "not_found" | "model_not_found" => 404,
                "request_too_large" => 413,
                _ => return None,
            })
        };
        let found = ["type", "code", "status"]
            .into_iter()
            .filter_map(|k| error.get(k).and_then(Value::as_str))
            .find_map(|l| status_of(l).map(|s| (Some(l), s)))
            .or_else(|| {
                ["code", "status"]
                    .into_iter()
                    .filter_map(|k| {
                        error
                            .get(k)
                            .and_then(Value::as_u64)
                            .and_then(|c| u16::try_from(c).ok())
                    })
                    .find(|c| (400..=599).contains(c))
                    .map(|s| (None, s))
            });
        let Some((label, status)) = found else {
            return ProviderError::Http(msg.into());
        };
        let ra = |v: &Value| {
            let h = v.get("retry_after")?;
            let s = h.as_f64().or_else(|| h.as_str()?.trim().parse().ok())?;
            (s.is_finite() && s >= 0.0).then(|| Duration::from_secs_f64(s.min(30.0)))
        };
        let full = match label {
            Some(l) => format!("in-stream error ({l}): {msg}"),
            None => format!("in-stream error: {msg}"),
        };
        ProviderError::HttpStatus {
            status,
            message: full.chars().take(500).collect(),
            retry_after: ra(error).or_else(|| ra(frame)),
        }
    }
}

pub mod kinds {
    use crate::provider::{OpenAiChatProtocol, Protocol, oauth::ProviderAuthFlow};
    use std::{collections::BTreeMap, sync::Arc};
    use thiserror::Error;

    #[derive(Clone)]
    pub struct ProviderKindEntry {
        pub protocol: Arc<dyn Protocol>,
        pub auth_flow: Option<Arc<dyn ProviderAuthFlow>>,
    }

    #[derive(Debug, Error, PartialEq, Eq)]
    #[error("provider {what} `{name}` from {bundle} is already registered by {existing}")]
    pub struct KindConflict {
        pub what: &'static str,
        pub name: String,
        pub bundle: String,
        pub existing: String,
    }

    #[derive(Clone)]
    pub struct OAuthKind {
        pub protocol: Arc<dyn Protocol>,
        pub flow: Arc<dyn ProviderAuthFlow>,
    }

    #[derive(Clone)]
    pub struct ProviderKinds {
        kinds: BTreeMap<String, (String, ProviderKindEntry)>,
        flows: BTreeMap<String, (String, OAuthKind)>,
        unavailable: Vec<(String, String)>,
    }

    impl ProviderKinds {
        #[must_use]
        pub fn core() -> Self {
            let mut s = Self {
                kinds: BTreeMap::new(),
                flows: BTreeMap::new(),
                unavailable: Vec::new(),
            };
            s.insert(
                "core",
                ProviderKindEntry {
                    protocol: Arc::new(OpenAiChatProtocol),
                    auth_flow: None,
                },
            );
            s
        }
        #[must_use]
        pub fn protocol(&self, l: &str) -> Option<&Arc<dyn Protocol>> {
            self.kinds.get(l).map(|(_, e)| &e.protocol)
        }
        #[must_use]
        pub fn auth_flow(&self, t: &str) -> Option<&Arc<dyn ProviderAuthFlow>> {
            self.oauth_kind(t).map(|k| &k.flow)
        }
        #[must_use]
        pub fn oauth_kind(&self, t: &str) -> Option<&OAuthKind> {
            self.flows.get(t).map(|(_, k)| k)
        }
        #[must_use]
        pub fn supports_oauth(&self, l: &str) -> bool {
            self.kinds
                .get(l)
                .is_some_and(|(_, e)| e.auth_flow.is_some())
        }
        pub fn labels(&self) -> impl Iterator<Item = &str> {
            self.kinds.keys().map(String::as_str)
        }
        /// Returns who registered a kind: a bundle id, or `core` for hya's
        /// built-in OpenAI-compatible protocol.
        #[must_use]
        pub fn source(&self, l: &str) -> Option<&str> {
            self.kinds.get(l).map(|(src, _)| src.as_str())
        }
        /// Returns who registered a sign-in flow: a bundle id.
        #[must_use]
        pub fn flow_source(&self, t: &str) -> Option<&str> {
            self.flows.get(t).map(|(src, _)| src.as_str())
        }
        pub fn oauth_types(&self) -> impl Iterator<Item = &str> {
            self.flows.keys().map(String::as_str)
        }
        pub fn mark_unavailable(&mut self, s: &str, r: impl Into<String>) {
            self.unavailable.push((s.into(), r.into()));
        }
        pub fn unavailable(&self) -> impl Iterator<Item = (&str, &str)> {
            self.unavailable
                .iter()
                .map(|(s, r)| (s.as_str(), r.as_str()))
        }

        pub fn register(
            &mut self,
            src: &str,
            entry: ProviderKindEntry,
        ) -> Result<(), KindConflict> {
            let err = |what, name: &str, existing: &str| KindConflict {
                what,
                name: name.into(),
                bundle: src.into(),
                existing: existing.into(),
            };
            for l in labels_of(entry.protocol.as_ref()) {
                if let Some((e, _)) = self.kinds.get(l) {
                    return Err(err("kind", l, e));
                }
            }
            if let Some(f) = &entry.auth_flow
                && let Some((e, _)) = self.flows.get(f.oauth_type())
            {
                return Err(err("OAuth type", f.oauth_type(), e));
            }
            self.insert(src, entry);
            Ok(())
        }

        fn insert(&mut self, src: &str, entry: ProviderKindEntry) {
            for l in labels_of(entry.protocol.as_ref()) {
                self.kinds.insert(l.into(), (src.into(), entry.clone()));
            }
            if let Some(f) = &entry.auth_flow {
                self.flows.insert(
                    f.oauth_type().into(),
                    (
                        src.into(),
                        OAuthKind {
                            protocol: Arc::clone(&entry.protocol),
                            flow: Arc::clone(f),
                        },
                    ),
                );
            }
        }
    }

    fn labels_of(p: &dyn Protocol) -> impl Iterator<Item = &str> {
        std::iter::once(p.kind()).chain(p.aliases().iter().copied())
    }
}

pub mod catalog {
    use crate::provider::{Capabilities, ProviderModel};
    use hya_native_v3_wire::domain::ModelRef;
    use std::{collections::HashSet, sync::Arc};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ModelCatalogSource {
        Configured,
        Discovered,
        Overridden,
        Offline,
    }
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ProviderCatalogSource {
        Configured,
        Discovered,
        None,
        Offline,
    }
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ProviderAuthState {
        Credentialed,
        Unauthenticated,
        AuthRequired,
        AuthRejected,
        NotApplicable,
    }
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum ProviderCatalogResult {
        Models,
        Empty,
        Unavailable,
        Invalid,
        Unsupported,
        Offline,
    }

    impl ModelCatalogSource {
        #[must_use]
        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Configured => "config",
                Self::Discovered => "remote",
                Self::Overridden => "override",
                Self::Offline => "offline",
            }
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct ProviderCatalogState {
        pub provider_id: String,
        pub kind: String,
        pub supports_oauth: bool,
        pub min_output_tokens: u32,
        pub source: ProviderCatalogSource,
        pub auth: ProviderAuthState,
        pub result: ProviderCatalogResult,
    }
    #[derive(Clone, Debug, PartialEq)]
    pub struct ProviderCatalogSnapshot {
        models: Arc<[ProviderModel]>,
        providers: Arc<[ProviderCatalogState]>,
        default_model: ModelRef,
        notice: Option<CatalogNotice>,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum CatalogNotice {
        ConfigureProvider { message: String },
    }
    impl CatalogNotice {
        #[must_use]
        pub fn configure_provider() -> Self {
            Self::ConfigureProvider {
                message: "No live provider is available. Configure a provider to continue.".into(),
            }
        }
        #[must_use]
        pub fn message(&self) -> &str {
            match self {
                Self::ConfigureProvider { message } => message,
            }
        }
    }

    impl ProviderCatalogSnapshot {
        #[must_use]
        pub fn models(&self) -> &[ProviderModel] {
            &self.models
        }
        #[must_use]
        pub fn providers(&self) -> &[ProviderCatalogState] {
            &self.providers
        }
        #[must_use]
        pub fn default_model(&self) -> &ModelRef {
            &self.default_model
        }
        #[must_use]
        pub fn notice(&self) -> Option<&CatalogNotice> {
            self.notice.as_ref()
        }

        #[must_use]
        pub fn build(
            models: impl IntoIterator<Item = ProviderModel>,
            providers: impl IntoIterator<Item = ProviderCatalogState>,
            requested_default: Option<ModelRef>,
        ) -> Self {
            let mut seen = HashSet::new();
            let mut models: Vec<_> = models
                .into_iter()
                .filter(|m| {
                    m.provider_id != "hya"
                        || m.model_id != "offline"
                        || m.source == ModelCatalogSource::Offline
                })
                .filter(|m| seen.insert((m.provider_id.clone(), m.model_id.clone())))
                .collect();
            let live = models
                .iter()
                .any(|m| m.source != ModelCatalogSource::Offline);
            let notice = if live {
                models.retain(|m| m.source != ModelCatalogSource::Offline);
                None
            } else {
                models = vec![ProviderModel {
                    provider_id: "hya".into(),
                    model_id: "offline".into(),
                    capabilities: Capabilities::default(),
                    reasoning_variants: Vec::new(),
                    reasoning_default: None,
                    reasoning: Some(false),
                    display_name: None,
                    source: ModelCatalogSource::Offline,
                }];
                Some(CatalogNotice::configure_provider())
            };
            models.sort_by(|a, b| {
                a.provider_id
                    .cmp(&b.provider_id)
                    .then(a.model_id.cmp(&b.model_id))
            });
            let mut providers: Vec<_> = providers.into_iter().collect();
            let mk = |provider_id: String, source, auth, result| ProviderCatalogState {
                provider_id,
                kind: "openai".into(),
                supports_oauth: false,
                min_output_tokens: 1,
                source,
                auth,
                result,
            };
            if !live {
                providers.retain(|p| p.provider_id != "hya");
                providers.push(mk(
                    "hya".into(),
                    ProviderCatalogSource::Offline,
                    ProviderAuthState::NotApplicable,
                    ProviderCatalogResult::Offline,
                ));
            } else {
                providers.retain(|p| p.source != ProviderCatalogSource::Offline);
                let mut ids: HashSet<_> = providers.iter().map(|p| p.provider_id.clone()).collect();
                for m in &models {
                    if ids.insert(m.provider_id.clone()) {
                        let src = match m.source {
                            ModelCatalogSource::Configured => ProviderCatalogSource::Configured,
                            ModelCatalogSource::Discovered | ModelCatalogSource::Overridden => {
                                ProviderCatalogSource::Discovered
                            }
                            ModelCatalogSource::Offline => ProviderCatalogSource::Offline,
                        };
                        providers.push(mk(
                            m.provider_id.clone(),
                            src,
                            ProviderAuthState::Unauthenticated,
                            ProviderCatalogResult::Models,
                        ));
                    }
                }
            }
            providers.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
            providers.dedup_by(|a, b| a.provider_id == b.provider_id);
            let default_model = requested_default
                .and_then(|req| {
                    let s = req.as_str();
                    if let Some(m) = models.iter().find(|m| {
                        s.strip_prefix(m.provider_id.as_str())
                            .and_then(|r| r.strip_prefix('/'))
                            == Some(m.model_id.as_str())
                    }) {
                        return Some(m.model_ref());
                    }
                    let mut bare = models.iter().filter(|m| m.model_id == s);
                    let m = bare.next()?;
                    bare.next().is_none().then(|| m.model_ref())
                })
                .or_else(|| models.first().map(ProviderModel::model_ref))
                .unwrap_or_else(|| ModelRef::new("hya/offline"));
            Self {
                models: Arc::from(models),
                providers: Arc::from(providers),
                default_model,
                notice,
            }
        }
    }
}

pub mod catalog_discovery {
    use crate::provider::{ModelCost, Protocol, RequestHeader, RequestPurpose, RouteCredential};
    use futures::StreamExt as _;
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    use serde_json::{Map, Value};
    use std::{
        collections::{BTreeMap, HashSet},
        future::Future,
        sync::{Arc, OnceLock},
        time::Duration,
    };
    use thiserror::Error;

    pub(crate) const MAX_BODY_BYTES: usize = 1024 * 1024;
    pub const NAME_KEYS: &[&str] = &["display_name", "displayName", "name"];
    pub const LABEL_KEYS: &[&str] = &["display_name", "displayName"];
    pub type RowReasoning = fn(&Map<String, Value>) -> (Option<String>, Vec<String>);

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum AuthPresence {
        Credentialed,
        Unauthenticated,
    }

    pub struct CatalogDiscoveryRequest {
        pub provider_id: String,
        pub protocol: Arc<dyn Protocol>,
        pub base_url: String,
        pub credential: Option<RouteCredential>,
        headers: BTreeMap<String, String>,
        proxy: Option<String>,
    }
    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct DiscoveredModel {
        pub id: String,
        pub reasoning_default: Option<String>,
        pub reasoning_variants: Vec<String>,
        pub display_name: Option<String>,
        pub context_limit: Option<u32>,
        pub output_limit: Option<u32>,
        pub tools: Option<bool>,
        pub image_input: Option<bool>,
        pub cost: Option<ModelCost>,
    }
    pub struct RowShape {
        pub arrays: &'static [&'static str],
        pub ids: &'static [&'static str],
        pub names: &'static [&'static str],
        pub string_rows: bool,
        pub reasoning: RowReasoning,
    }

    impl CatalogDiscoveryRequest {
        #[must_use]
        pub fn new(
            provider_id: impl Into<String>,
            protocol: Arc<dyn Protocol>,
            base_url: impl Into<String>,
            credential: Option<RouteCredential>,
        ) -> Self {
            Self {
                provider_id: provider_id.into(),
                protocol,
                base_url: base_url.into(),
                credential: credential.filter(|c| !c.token().is_empty()),
                headers: BTreeMap::new(),
                proxy: None,
            }
        }
        #[must_use]
        pub fn with_headers(mut self, headers: BTreeMap<String, String>) -> Self {
            self.headers = headers;
            self
        }
        /// Sends the catalog request through this `http(s)://` proxy instead
        /// of the environment's.
        #[must_use]
        pub fn with_proxy(mut self, proxy: Option<String>) -> Self {
            self.proxy = proxy;
            self
        }
    }
    impl RowShape {
        pub const DATA: Self = Self {
            arrays: &["data"],
            ids: &["id"],
            names: NAME_KEYS,
            string_rows: false,
            reasoning: |_| (None, Vec::new()),
        };
    }

    #[derive(Clone, Debug, Eq, PartialEq, Error)]
    pub enum CatalogFailure {
        #[error("invalid provider URL")]
        InvalidUrl,
        #[error("unsafe provider URL")]
        UnsafeUrl,
        #[error("provider catalog redirected")]
        Redirect,
        #[error("provider catalog transport failed")]
        Transport,
        #[error("provider catalog timed out")]
        Timeout,
        #[error("provider catalog returned HTTP {status}")]
        HttpStatus { status: u16 },
        #[error("provider catalog response too large")]
        BodyTooLarge,
        #[error("provider catalog response was not valid JSON")]
        Decode,
        #[error("provider catalog response schema was incompatible")]
        Schema,
        #[error("provider catalog pagination exceeded bounds")]
        PaginationLimit,
    }

    pub enum ProviderDiscoveryOutcome {
        Discovered {
            models: Vec<DiscoveredModel>,
            auth: AuthPresence,
        },
        Empty {
            auth: AuthPresence,
        },
        AuthRequired,
        AuthRejected,
        Failed {
            error: CatalogFailure,
        },
        Unsupported {
            kind: String,
        },
    }

    fn first_limit(obj: &Map<String, Value>, keys: &[&str]) -> Option<u32> {
        keys.iter().find_map(|k| {
            match k.split_once('.') {
                Some((a, b)) => obj.get(a)?.get(b)?,
                None => obj.get(*k)?,
            }
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| *n > 0)
        })
    }

    #[must_use]
    pub fn row_metadata(
        obj: &Map<String, Value>,
        name_keys: &[&str],
    ) -> (Option<String>, Option<u32>, Option<u32>) {
        (
            name_keys.iter().find_map(|k| {
                obj.get(*k)?
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                    .map(str::to_string)
            }),
            first_limit(
                obj,
                &[
                    "context_length",
                    "context_window",
                    "max_context_length",
                    "inputTokenLimit",
                    "input_token_limit",
                ],
            ),
            first_limit(
                obj,
                &[
                    "max_output_tokens",
                    "max_completion_tokens",
                    "top_provider.max_completion_tokens",
                    "outputTokenLimit",
                    "output_token_limit",
                ],
            ),
        )
    }

    pub fn parse_rows(
        payload: &Value,
        shape: &RowShape,
    ) -> Result<Vec<DiscoveredModel>, CatalogFailure> {
        let arr = payload
            .as_object()
            .and_then(|o| shape.arrays.iter().find_map(|k| o.get(*k)))
            .and_then(Value::as_array)
            .ok_or(CatalogFailure::Schema)?;
        let mut models = Vec::new();
        for row in arr {
            if shape.string_rows
                && let Some(id) = row.as_str()
            {
                models.push(DiscoveredModel {
                    id: id.into(),
                    ..DiscoveredModel::default()
                });
                continue;
            }
            let obj = row.as_object().ok_or(CatalogFailure::Schema)?;
            let id = shape
                .ids
                .iter()
                .find_map(|k| obj.get(*k))
                .and_then(Value::as_str)
                .ok_or(CatalogFailure::Schema)?;
            let (reasoning_default, reasoning_variants) = (shape.reasoning)(obj);
            let (display_name, context_limit, output_limit) = row_metadata(obj, shape.names);
            let tools = obj
                .get("tools")
                .and_then(Value::as_bool)
                .or_else(|| obj.get("tool_call").and_then(Value::as_bool))
                .or_else(|| {
                    obj.get("supported_parameters")?
                        .as_array()
                        .map(|a| a.iter().any(|k| k.as_str() == Some("tools")))
                });
            let image_input = obj.get("image_input").and_then(Value::as_bool).or_else(|| {
                obj.get("architecture")?
                    .get("input_modalities")?
                    .as_array()
                    .map(|a| a.iter().any(|k| k.as_str() == Some("image")))
            });
            let cost = obj
                .get("cost")
                .and_then(|c| serde_json::from_value::<ModelCost>(c.clone()).ok())
                .map(|c| ModelCost::checked(c.input, c.output, c.cache_read, c.cache_write))
                .unwrap_or_else(|| {
                    let p = obj.get("pricing")?;
                    let pm = |k| {
                        p.get(k)?
                            .as_str()?
                            .parse::<f64>()
                            .ok()
                            .map(|v| v * 1_000_000.0)
                    };
                    ModelCost::checked(
                        pm("prompt")?,
                        pm("completion")?,
                        pm("input_cache_read"),
                        pm("input_cache_write"),
                    )
                });
            models.push(DiscoveredModel {
                id: id.into(),
                reasoning_default,
                reasoning_variants,
                display_name: display_name.filter(|n| n.trim() != id.trim()),
                context_limit,
                output_limit,
                tools,
                image_input,
                cost,
            });
        }
        Ok(models)
    }

    pub fn parse_catalog_payload(
        p: &dyn Protocol,
        payload: &Value,
    ) -> Result<Vec<DiscoveredModel>, CatalogFailure> {
        p.parse_models(payload).map(normalize_models)
    }

    pub(crate) fn normalize_models(models: Vec<DiscoveredModel>) -> Vec<DiscoveredModel> {
        let mut seen = HashSet::new();
        models
            .into_iter()
            .filter_map(|mut m| {
                let t = m.id.trim().to_string();
                (!t.is_empty() && !t.chars().any(char::is_control) && seen.insert(t.clone())).then(
                    || {
                        m.id = t;
                        m
                    },
                )
            })
            .collect()
    }

    /// The client for catalog requests to `url`: a shared one, or a fresh one
    /// when `proxy` routes the request through a provider's own proxy.
    ///
    /// * `url` - the endpoint, which picks the TLS roots.
    /// * `proxy` - the provider's `proxy` URL.
    pub(crate) fn discovery_client(
        url: &str,
        proxy: Option<&str>,
    ) -> Result<reqwest::Client, CatalogFailure> {
        static HTTP: OnceLock<Result<reqwest::Client, ()>> = OnceLock::new();
        static HTTPS: OnceLock<Result<reqwest::Client, ()>> = OnceLock::new();
        let build = |tls: rustls::ClientConfig, proxy: Option<&str>| {
            let b = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(8))
                .use_preconfigured_tls(tls);
            crate::provider::apply_proxy(b, proxy)
                .map_err(|_| ())?
                .build()
                .map_err(|_| ())
        };
        let plain_tls = || {
            let p = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
            rustls::ClientConfig::builder_with_provider(p)
                .with_protocol_versions(rustls::ALL_VERSIONS)
                .map_err(|_| ())
                .map(|b| {
                    b.with_root_certificates(rustls::RootCertStore::empty())
                        .with_no_client_auth()
                })
        };
        let plain = url.starts_with("http://");
        let tls = || crate::provider::http::shared_tls().cloned().map_err(|_| ());
        if proxy.is_some() {
            // The proxy itself may require TLS even for an HTTP endpoint.
            return tls()
                .and_then(|t| build(t, proxy))
                .map_err(|()| CatalogFailure::Transport);
        }
        let slot = if plain {
            HTTP.get_or_init(|| build(plain_tls()?, None))
        } else {
            HTTPS.get_or_init(|| build(tls()?, None))
        };
        slot.clone().map_err(|()| CatalogFailure::Transport)
    }

    pub fn models_resource_url(
        base: &str,
        strip_suffix: Option<&str>,
    ) -> Result<url::Url, CatalogFailure> {
        let mut url = url::Url::parse(base).map_err(|_| CatalogFailure::InvalidUrl)?;
        let mut path = url.path().trim_end_matches('/').to_string();
        if let Some(s) = strip_suffix
            && path.ends_with(s)
        {
            path.truncate(path.len() - s.len());
        }
        if !path.ends_with("/models") {
            url.set_path(&if path.is_empty() {
                "/models".into()
            } else {
                format!("{path}/models")
            });
        }
        url.set_query(None);
        url.set_fragment(None);
        Ok(url)
    }

    pub fn append_query(url: &str, key: &str, value: &str) -> Result<String, CatalogFailure> {
        let mut url = url::Url::parse(url).map_err(|_| CatalogFailure::InvalidUrl)?;
        url.query_pairs_mut().append_pair(key, value);
        Ok(url.into())
    }

    fn checked_url(url: &str) -> Result<url::Url, CatalogFailure> {
        let url = url::Url::parse(url).map_err(|_| CatalogFailure::InvalidUrl)?;
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(CatalogFailure::InvalidUrl);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(CatalogFailure::UnsafeUrl);
        }
        Ok(url)
    }

    pub(crate) async fn read_bounded<E>(
        resp: reqwest::Response,
        on_err: impl Fn(reqwest::Error) -> E,
        on_big: impl Fn() -> E,
    ) -> Result<Vec<u8>, E> {
        let (mut body, mut stream) = (Vec::new(), resp.bytes_stream());
        while let Some(c) = stream.next().await {
            let c = c.map_err(&on_err)?;
            if body.len().saturating_add(c.len()) > MAX_BODY_BYTES {
                return Err(on_big());
            }
            body.extend_from_slice(&c);
        }
        Ok(body)
    }

    pub(crate) async fn fetch_page(
        client: &reqwest::Client,
        url: url::Url,
        headers: &HeaderMap,
    ) -> Result<Vec<u8>, CatalogFailure> {
        let map_err = |e: reqwest::Error| {
            if e.is_timeout() {
                CatalogFailure::Timeout
            } else {
                CatalogFailure::Transport
            }
        };
        let resp = client
            .get(url)
            .headers(headers.clone())
            .send()
            .await
            .map_err(map_err)?;
        if resp.status().is_redirection() {
            return Err(CatalogFailure::Redirect);
        }
        if !resp.status().is_success() {
            return Err(CatalogFailure::HttpStatus {
                status: resp.status().as_u16(),
            });
        }
        if resp
            .content_length()
            .is_some_and(|n| n > MAX_BODY_BYTES as u64)
        {
            return Err(CatalogFailure::BodyTooLarge);
        }
        read_bounded(resp, map_err, || CatalogFailure::BodyTooLarge).await
    }

    pub(crate) async fn run_paginated<S, F, Fut>(
        auth: AuthPresence,
        mut state: S,
        mut step: F,
    ) -> ProviderDiscoveryOutcome
    where
        F: FnMut(S, Option<String>) -> Fut,
        Fut: Future<Output = Result<(S, Vec<DiscoveredModel>, Option<String>), CatalogFailure>>,
    {
        let res = async {
            let (mut models, mut cursor, mut cursors) = (Vec::new(), None, HashSet::new());
            for page in 0..8 {
                let (next_state, batch, next) = step(state, cursor.take()).await?;
                state = next_state;
                models.extend(batch);
                models = normalize_models(models);
                if models.len() > 2_000 {
                    return Err(CatalogFailure::PaginationLimit);
                }
                let Some(next) = next else { return Ok(models) };
                if page + 1 == 8 || !cursors.insert(next.clone()) {
                    return Err(CatalogFailure::PaginationLimit);
                }
                cursor = Some(next);
            }
            Err(CatalogFailure::PaginationLimit)
        }
        .await;
        match res {
            Ok(m) if m.is_empty() => ProviderDiscoveryOutcome::Empty { auth },
            Ok(models) => ProviderDiscoveryOutcome::Discovered { models, auth },
            Err(CatalogFailure::HttpStatus { status: 401 | 403 }) => {
                if auth == AuthPresence::Credentialed {
                    ProviderDiscoveryOutcome::AuthRejected
                } else {
                    ProviderDiscoveryOutcome::AuthRequired
                }
            }
            Err(error) => ProviderDiscoveryOutcome::Failed { error },
        }
    }

    pub async fn discover_models(req: CatalogDiscoveryRequest) -> ProviderDiscoveryOutcome {
        let auth = if req.credential.is_some() {
            AuthPresence::Credentialed
        } else {
            AuthPresence::Unauthenticated
        };
        let (p, mut headers) = (req.protocol.as_ref(), HeaderMap::new());
        let setup = (|| {
            let ep: String = p
                .models_url(&req.base_url)
                .and_then(|u| checked_url(&u).map(String::from))?;
            headers.insert(
                HeaderName::from_static("accept"),
                HeaderValue::from_static("application/json"),
            );
            let mut ah = p.auth_headers(req.credential.as_ref(), RequestPurpose::Catalog, None);
            ah.extend(
                req.headers
                    .into_iter()
                    .map(|(k, v)| RequestHeader::new(k, v, true)),
            );
            crate::provider::http::insert_headers(&mut headers, ah)
                .map_err(|_| CatalogFailure::UnsafeUrl)?;
            Ok((discovery_client(&ep, req.proxy.as_deref())?, ep))
        })();
        let (client, endpoint) = match setup {
            Ok(v) => v,
            Err(error) => return ProviderDiscoveryOutcome::Failed { error },
        };
        let client = &client;
        run_paginated(auth, (), |(), cursor| {
            let (ep, h) = (&endpoint, &headers);
            async move {
                let url = p
                    .models_page_url(ep, cursor.as_deref())
                    .and_then(|u| checked_url(&u))?;
                let payload: Value = serde_json::from_slice(&fetch_page(client, url, h).await?)
                    .map_err(|_| CatalogFailure::Decode)?;
                Ok((
                    (),
                    parse_catalog_payload(p, &payload)?,
                    p.models_next_cursor(&payload)?,
                ))
            }
        })
        .await
    }
}

pub mod oauth {
    use async_trait::async_trait;
    use futures::future::BoxFuture;
    use std::{fmt, sync::Arc, time::Duration};
    use thiserror::Error;

    #[derive(Clone, PartialEq, Eq)]
    pub struct OAuthCredential {
        pub oauth_type: String,
        pub client_id: Option<String>,
        pub access_token: String,
        pub refresh_token: String,
        pub expires_at: String,
        pub account_id: Option<String>,
        pub id_token: Option<String>,
    }
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct OAuthHttpResponse {
        pub status: u16,
        pub body: String,
    }
    #[derive(Clone, Debug)]
    pub struct OAuthLoginRequest {
        pub client_id: Option<String>,
        pub login_hint: Option<String>,
        pub id_token_hint: Option<secrecy::SecretString>,
        pub loopback: bool,
        pub browser: Option<bool>,
        pub timeout: Duration,
        /// Shows the flow's steps to the person and collects their answers.
        pub interaction: Arc<dyn crate::provider::login::LoginInteraction>,
    }

    impl fmt::Debug for OAuthCredential {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("OAuthCredential")
                .field("oauth_type", &self.oauth_type)
                .field("client_id", &self.client_id)
                .field("access_token", &"[REDACTED]")
                .field("refresh_token", &"[REDACTED]")
                .field("expires_at", &self.expires_at)
                .field("account_id", &self.account_id)
                .field("id_token", &self.id_token.as_ref().map(|_| "[REDACTED]"))
                .finish()
        }
    }

    #[derive(Debug, Error)]
    pub enum OAuthError {
        #[error(
            "OAuth credentials for provider '{provider}' require re-login ({reason}). Run: hya oauth login --provider {provider} --type {oauth_type}"
        )]
        NeedsLogin {
            provider: String,
            oauth_type: String,
            reason: String,
        },
        #[error(
            "OAuth credential type for provider '{provider}' changed from '{expected}' to '{actual}'; reload provider routes before refreshing"
        )]
        TypeMismatch {
            provider: String,
            expected: String,
            actual: String,
        },
        #[error(
            "provider '{provider}' OAuth grant is valid but not entitled for API access ({detail}). Re-login will not help; use an API key path or upgrade the subscription."
        )]
        Entitlement { provider: String, detail: String },
        #[error("OAuth network error: {0}")]
        Network(String),
        #[error("OAuth protocol error: {0}")]
        Protocol(String),
        #[error("OAuth timed out: {0}")]
        Timeout(String),
        #[error("I/O error: {0}")]
        Io(#[from] std::io::Error),
        #[error("config error: {0}")]
        Config(String),
    }

    impl OAuthError {
        pub fn needs_login(p: impl Into<String>, t: &str, r: impl Into<String>) -> Self {
            Self::NeedsLogin {
                provider: p.into(),
                oauth_type: t.into(),
                reason: r.into(),
            }
        }
    }

    #[async_trait]
    pub trait OAuthHttpClient: Send + Sync {
        /// The `http(s)://` proxy this client sends through, for flows that
        /// do their own HTTP (a bundle process) and must use the same one.
        fn proxy(&self) -> Option<&str> {
            None
        }
        async fn post_form(
            &self,
            url: &str,
            form: &[(String, String)],
        ) -> Result<OAuthHttpResponse, OAuthError>;
        async fn post_json(
            &self,
            url: &str,
            body: &serde_json::Value,
        ) -> Result<OAuthHttpResponse, OAuthError>;
    }

    pub struct ReqwestOAuthHttpClient {
        client: reqwest::Client,
        proxy: Option<String>,
    }
    impl ReqwestOAuthHttpClient {
        pub fn new() -> Result<Self, OAuthError> {
            Self::with_proxy(None)
        }

        /// A client that sends through `proxy` (`http://` or `https://`)
        /// instead of the environment's proxy; `None` is [`Self::new`].
        ///
        /// * `proxy` - the provider's configured proxy URL.
        pub fn with_proxy(proxy: Option<&str>) -> Result<Self, OAuthError> {
            let builder = reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .redirect(reqwest::redirect::Policy::none());
            Ok(Self {
                client: crate::provider::apply_proxy(builder, proxy)
                    .map_err(OAuthError::Config)?
                    .build()
                    .map_err(|e| OAuthError::Network(e.to_string()))?,
                proxy: proxy.map(|p| p.trim().to_owned()),
            })
        }

        // `form`/`json` set Content-Type; adding it again would append a
        // duplicate header, which OAuth servers reject as `invalid_request`.
        async fn send(
            &self,
            req: reqwest::RequestBuilder,
        ) -> Result<OAuthHttpResponse, OAuthError> {
            let resp = req
                .header("Accept", "application/json")
                .send()
                .await
                .map_err(|e| OAuthError::Network(e.to_string()))?;
            let status = resp.status().as_u16();
            let bytes = crate::provider::catalog_discovery::read_bounded(
                resp,
                |e| OAuthError::Network(e.to_string()),
                || {
                    OAuthError::Protocol(format!(
                        "OAuth upstream response exceeded {} bytes",
                        crate::provider::catalog_discovery::MAX_BODY_BYTES
                    ))
                },
            )
            .await?;
            Ok(OAuthHttpResponse {
                status,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            })
        }
    }

    #[async_trait]
    impl OAuthHttpClient for ReqwestOAuthHttpClient {
        fn proxy(&self) -> Option<&str> {
            self.proxy.as_deref()
        }
        async fn post_form(
            &self,
            u: &str,
            f: &[(String, String)],
        ) -> Result<OAuthHttpResponse, OAuthError> {
            self.send(self.client.post(u).form(f)).await
        }
        async fn post_json(
            &self,
            u: &str,
            b: &serde_json::Value,
        ) -> Result<OAuthHttpResponse, OAuthError> {
            self.send(self.client.post(u).json(b)).await
        }
    }

    pub trait ProviderAuthFlow: Send + Sync {
        fn oauth_type(&self) -> &str;
        fn default_base_url(&self) -> &str;
        fn default_model(&self) -> &str;
        fn supports_loopback(&self) -> bool {
            false
        }
        /// Whether sign-in requires a browser on the server's machine.
        fn requires_loopback(&self) -> bool {
            false
        }
        fn supports_revoke(&self) -> bool {
            false
        }
        fn revoke<'a>(
            &'a self,
            _: &'a OAuthCredential,
            _: Arc<dyn OAuthHttpClient>,
        ) -> BoxFuture<'a, Result<(), OAuthError>> {
            Box::pin(async {
                Err(OAuthError::Protocol(
                    "OAuth revocation is unsupported".into(),
                ))
            })
        }
        fn login<'a>(
            &'a self,
            request: OAuthLoginRequest,
            http: Arc<dyn OAuthHttpClient>,
        ) -> BoxFuture<'a, Result<OAuthCredential, OAuthError>>;
        fn refresh<'a>(
            &'a self,
            credential: &'a OAuthCredential,
            http: Arc<dyn OAuthHttpClient>,
        ) -> BoxFuture<'a, Result<OAuthCredential, OAuthError>>;
    }
}

pub mod registry {
    pub use crate::provider::compat::{MaxTokensField, ModelCompat, ModelCost, ReasoningField};
    use serde::{Deserialize, Serialize};
    use serde_json::value::RawValue;
    use std::{
        collections::{BTreeMap, BTreeSet, HashMap},
        sync::LazyLock,
    };

    #[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
    pub struct RegistryLimits {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub context: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub output: Option<u32>,
    }
    #[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
    pub struct RegistryModalities {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub input: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub output: Option<Vec<String>>,
    }
    #[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
    #[serde(default)]
    pub struct RegistryModel {
        #[serde(skip_serializing_if = "Option::is_none")]
        pub name: Option<String>,
        #[serde(skip_serializing_if = "is_default")]
        pub limit: RegistryLimits,
        #[serde(
            deserialize_with = "registry_cost",
            skip_serializing_if = "Option::is_none"
        )]
        pub cost: Option<ModelCost>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub reasoning: Option<bool>,
        #[serde(skip_serializing_if = "is_default")]
        pub modalities: RegistryModalities,
        #[serde(rename = "tool_call", skip_serializing_if = "Option::is_none")]
        pub tools: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub prompt_caching: Option<bool>,
        #[serde(skip_serializing_if = "is_default")]
        pub compat: ModelCompat,
    }
    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct Family {
        models: BTreeMap<String, RegistryModel>,
    }

    #[derive(Clone, Debug, Default, Deserialize, Serialize)]
    #[serde(transparent)]
    pub struct ModelRegistry(HashMap<String, Family>);

    fn is_default<T: Default + PartialEq>(v: &T) -> bool {
        *v == T::default()
    }

    fn registry_cost<'de, D: serde::Deserializer<'de>>(
        de: D,
    ) -> Result<Option<ModelCost>, D::Error> {
        #[derive(Deserialize)]
        struct R {
            input: f64,
            output: f64,
            cache_read: Option<f64>,
            cache_write: Option<f64>,
        }
        Ok(Option::<R>::deserialize(de)?
            .and_then(|r| ModelCost::checked(r.input, r.output, r.cache_read, r.cache_write)))
    }

    pub fn parse_models_dev_json(raw: &str) -> Result<ModelRegistry, serde_json::Error> {
        parse_registry(raw, None)
    }

    #[doc(hidden)]
    pub fn parse_models_dev_json_for_families(
        raw: &str,
        f: &BTreeSet<&str>,
    ) -> Result<ModelRegistry, serde_json::Error> {
        parse_registry(
            raw,
            Some(&f.iter().map(|k| canonical_family_key(k)).collect()),
        )
    }

    #[must_use]
    pub fn embedded_registry() -> &'static ModelRegistry {
        static REG: LazyLock<ModelRegistry> =
            LazyLock::new(
                || match parse_models_dev_json(include_str!("registry.json")) {
                    Ok(r) => r,
                    Err(e) => panic!("invalid embedded model registry: {e}"),
                },
            );
        &REG
    }

    #[doc(hidden)]
    #[must_use]
    pub fn canonical_family_key(f: &str) -> &str {
        match f {
            "grok" | "x-ai" | "grok-build" => "xai",
            "openai-compatible" | "openai-completion" => "openai",
            _ => f,
        }
    }

    fn parse_registry(
        raw: &str,
        families: Option<&BTreeSet<&str>>,
    ) -> Result<ModelRegistry, serde_json::Error> {
        #[derive(Deserialize)]
        struct RawFam<'a> {
            #[serde(borrow)]
            models: HashMap<String, &'a RawValue>,
        }
        fn obj<'a, T: Deserialize<'a>>(r: &'a RawValue) -> Option<T> {
            r.get()
                .starts_with('{')
                .then(|| serde_json::from_slice(r.get().as_bytes()).ok())
                .flatten()
        }
        let mut reg = HashMap::new();
        for (id, raw_fam) in serde_json::from_slice::<HashMap<String, &RawValue>>(raw.as_bytes())? {
            if families.is_some_and(|f| !f.contains(id.as_str())) {
                continue;
            }
            let Some(fam) = obj::<RawFam<'_>>(raw_fam) else {
                continue;
            };
            let models: BTreeMap<_, _> = fam
                .models
                .into_iter()
                .filter_map(|(mid, raw_m)| {
                    let mut m = obj::<RegistryModel>(raw_m)?;
                    m.compat.headers.clear();
                    m.name = m.name.and_then(|mut s| {
                        s.retain(|c| !c.is_control());
                        let t = s.trim().to_owned();
                        (!t.is_empty()).then_some(t)
                    });
                    Some((mid, m))
                })
                .collect();
            if !models.is_empty() {
                reg.insert(id, Family { models });
            }
        }
        Ok(ModelRegistry(reg))
    }

    impl ModelRegistry {
        pub fn models(&self, family: &str) -> impl Iterator<Item = (&str, &RegistryModel)> {
            self.0
                .get(canonical_family_key(family))
                .into_iter()
                .flat_map(|f| f.models.iter().map(|(id, m)| (id.as_str(), m)))
        }

        #[must_use]
        pub fn get(&self, family: &str, id: &str) -> Option<&RegistryModel> {
            let fk = canonical_family_key(family);
            if let Some(m) = self.0.get(fk).and_then(|f| f.models.get(id)) {
                return Some(m);
            }
            if let Some((v, b)) = id.split_once('/') {
                return self
                    .0
                    .get(canonical_family_key(v))
                    .and_then(|f| f.models.get(b))
                    .or_else(|| self.0.get(fk)?.models.get(b));
            }
            let mut bare = self
                .0
                .get(fk)?
                .models
                .iter()
                .filter(|(k, _)| k.split_once('/').is_some_and(|(_, b)| b == id));
            let first = bare.next()?.1;
            bare.next().is_none().then_some(first)
        }
    }
}

pub mod wire {
    use crate::provider::ProviderError;
    pub use crate::provider::media::image_url;
    pub use hya_native_v3_wire::domain::context::ToolImageReplay as ToolImages;
    use hya_native_v3_wire::domain::{
        Event, MessageId, Part, PartId, SessionId, ToolCallId, ToolName, ToolPartState,
        context::{tool_attachment_limit_notice, tool_result_text},
    };
    use serde_json::{Map, Value, json};
    use std::borrow::Cow;

    const INVALID_ARGUMENTS: &str = "invalid_json_arguments";

    pub struct ToolResult<'a> {
        pub text: String,
        pub is_error: bool,
        pub images: Vec<(&'a str, &'a str)>,
    }

    pub struct ToolAsm {
        pub part: PartId,
        pub call: ToolCallId,
        pub name: String,
        pub args: String,
        pub started: bool,
        pub requested: bool,
        pub provider_data: Option<Value>,
    }

    pub(crate) fn push_coalesced(out: &mut Vec<Event>, ev: Event) {
        match (out.last_mut(), &ev) {
            (
                Some(Event::TextDelta {
                    part: a, delta: d, ..
                }),
                Event::TextDelta {
                    part: b, delta: s, ..
                },
            )
            | (
                Some(Event::ReasoningDelta {
                    part: a, delta: d, ..
                }),
                Event::ReasoningDelta {
                    part: b, delta: s, ..
                },
            )
            | (
                Some(Event::ToolInputDelta {
                    part: a, delta: d, ..
                }),
                Event::ToolInputDelta {
                    part: b, delta: s, ..
                },
            ) if a == b => {
                d.push_str(s);
                return;
            }
            _ => {}
        }
        out.push(ev);
    }

    pub fn tool_input(state: &ToolPartState) -> &Value {
        match state {
            ToolPartState::Pending { input }
            | ToolPartState::Running { input }
            | ToolPartState::Completed { input, .. }
            | ToolPartState::Error { input, .. } => input,
        }
    }

    #[must_use]
    pub fn invalid_tool_arguments(input: &Value) -> Option<&str> {
        input.get(INVALID_ARGUMENTS)?.get("error")?.as_str()
    }

    #[must_use]
    pub fn wire_tool_call_id<'a>(
        call_id: &ToolCallId,
        pd: Option<&'a Value>,
        same: bool,
    ) -> Cow<'a, str> {
        if same
            && let Some(id) = pd
                .and_then(|d| d.get("call_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        {
            return Cow::Borrowed(id);
        }
        Cow::Owned(call_id.to_string())
    }

    pub fn tool_result<'a>(
        part: &PartId,
        state: &'a ToolPartState,
        images: &ToolImages<'_>,
    ) -> ToolResult<'a> {
        match state {
            ToolPartState::Completed { output, .. } => {
                let (mut text, mut sent) = (tool_result_text(output).into_owned(), Vec::new());
                for (m, d, n) in images.attachments(part, output, |m, d| image_url(m, d).is_ok()) {
                    if let Some(n) = n {
                        text.push_str(&n);
                    } else {
                        sent.push((m, d));
                    }
                }
                if let Some(n) = tool_attachment_limit_notice(output) {
                    text.push_str(n);
                }
                ToolResult {
                    text,
                    is_error: false,
                    images: sent,
                }
            }
            ToolPartState::Error { message, value, .. } => ToolResult {
                text: match value.as_ref() {
                    Some(Value::Array(_) | Value::Object(_)) => value
                        .as_ref()
                        .and_then(|v| serde_json::to_string(v).ok())
                        .unwrap_or_else(|| message.clone()),
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                    None => message.clone(),
                },
                is_error: true,
                images: Vec::new(),
            },
            ToolPartState::Running { .. } | ToolPartState::Pending { .. } => ToolResult {
                text: "(no result)".into(),
                is_error: true,
                images: Vec::new(),
            },
        }
    }

    pub fn user_content(
        parts: &[Part],
        tb: impl Fn(&str) -> Value,
        mb: impl Fn(&str, &str) -> Result<Value, ProviderError>,
    ) -> Result<(String, Vec<Value>, bool), ProviderError> {
        let (mut text, mut blocks, mut has_media) = (String::new(), Vec::new(), false);
        for p in parts {
            match p {
                Part::Text { text: v, .. } => {
                    text.push_str(v);
                    if !v.is_empty() {
                        blocks.push(tb(v));
                    }
                }
                Part::Media {
                    media_type, data, ..
                } => {
                    has_media = true;
                    blocks.push(mb(media_type, data)?);
                }
                _ => {}
            }
        }
        Ok((text, blocks, has_media))
    }

    #[must_use]
    pub fn assistant_clusters(parts: &[Part], rb: impl Fn(&Part) -> bool) -> Vec<&[Part]> {
        let (mut out, mut start, mut tools) = (Vec::new(), 0, false);
        for (i, p) in parts.iter().enumerate() {
            if tools
                && (matches!(p, Part::Text { .. })
                    || (matches!(p, Part::Reasoning { .. }) && rb(p)))
            {
                out.push(&parts[start..i]);
                (start, tools) = (i, false);
            } else if matches!(p, Part::Tool { .. }) {
                tools = true;
            }
        }
        out.push(&parts[start..]);
        out
    }

    impl ToolAsm {
        #[must_use]
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            Self {
                part: PartId::new(),
                call: ToolCallId::new(),
                name: String::new(),
                args: String::new(),
                started: false,
                requested: false,
                provider_data: None,
            }
        }

        pub fn set_provider_field(&mut self, key: &str, value: Value) {
            if let Some(o) = self
                .provider_data
                .get_or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
            {
                o.insert(key.into(), value);
            }
        }

        /// Empty arguments mean a parameterless call, unless the output was cut off.
        #[must_use]
        pub fn input(&self, truncated: bool) -> Value {
            match serde_json::from_slice(self.args.as_bytes()) {
                Ok(v) => v,
                Err(_) if self.args.is_empty() && !truncated => json!({}),
                Err(e) => json!({ INVALID_ARGUMENTS: {"text": self.args, "error": e.to_string()} }),
            }
        }

        pub fn delta(&mut self, session: SessionId, message: MessageId, delta: &str) -> Event {
            self.args.push_str(delta);
            Event::ToolInputDelta {
                session,
                message,
                part: self.part,
                call: self.call,
                name: ToolName::new(&self.name),
                delta: delta.into(),
            }
        }
    }
}

pub mod openai {
    use crate::provider::{
        CompletionRequest, Decoder, MaxTokensField, ModelCompat, Protocol, ProviderError,
        ReasoningEffort, ReasoningField, ReasoningReplayPolicy,
        media::image_url,
        wire::{
            ToolAsm, ToolImages, assistant_clusters, tool_input, tool_result, user_content,
            wire_tool_call_id,
        },
    };
    use hya_native_v3_wire::domain::{
        Event, FinishReason, Message, MessageId, Part, PartId, Role, SessionId, TokenUsage,
        ToolName, context::REASONING_CONTENT_TYPE,
    };
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    pub struct OpenAiChatProtocol;

    impl Protocol for OpenAiChatProtocol {
        fn kind(&self) -> &str {
            "openai"
        }
        fn aliases(&self) -> &[&str] {
            &["openai-compatible", "openai-completion"]
        }
        fn description(&self) -> &str {
            "OpenAI Chat Completions (<base>/chat/completions)"
        }
        fn endpoint_url(&self, base: &str, _: &str) -> String {
            format!("{base}/chat/completions")
        }
        fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
            ReasoningReplayPolicy::ReasoningContent
        }
        fn reasoning_variant_labels(&self) -> &'static [&'static str] {
            &["minimal", "low", "medium", "high", "xhigh"]
        }
        fn encode(&self, req: &CompletionRequest) -> Result<Value, ProviderError> {
            self.encode_for_model(req, None, false)
        }
        fn decoder(
            &self,
            s: SessionId,
            m: MessageId,
            _: Option<ReasoningEffort>,
        ) -> Box<dyn Decoder> {
            Box::new(OpenAiChatDecoder::new(s, m))
        }
        fn encode_for_model(
            &self,
            req: &CompletionRequest,
            limit: Option<u32>,
            images: bool,
        ) -> Result<Value, ProviderError> {
            static DEFAULT: std::sync::OnceLock<ModelCompat> = std::sync::OnceLock::new();
            let compat = crate::provider::registry::embedded_registry()
                .get("deepseek", req.model.as_str())
                .map_or_else(|| DEFAULT.get_or_init(ModelCompat::default), |m| &m.compat);
            self.encode_with_compat(req, limit, images, compat)
        }
        fn encode_with_compat(
            &self,
            req: &CompletionRequest,
            _: Option<u32>,
            images: bool,
            compat: &ModelCompat,
        ) -> Result<Value, ProviderError> {
            let images = ToolImages::new(&req.messages, images);
            let replays = |p: &Part| ReasoningReplayPolicy::ReasoningContent.replays(None, 0, p);
            let thinking = compat.require_reasoning_replay.unwrap_or(false)
                || req.messages.iter().any(
                    |m| matches!(m, Message::Assistant { parts, .. } if parts.iter().any(replays)),
                );
            let r_field = match compat
                .reasoning_field
                .unwrap_or(ReasoningField::ReasoningContent)
            {
                ReasoningField::ReasoningContent => thinking.then_some("reasoning_content"),
                ReasoningField::Reasoning => thinking.then_some("reasoning"),
                ReasoningField::None => None,
            };
            let sys_role = if compat.supports_developer_role == Some(true) {
                "developer"
            } else {
                "system"
            };
            let mut messages = Vec::new();
            if let Some(s) = &req.system {
                messages.push(json!({"role": sys_role, "content": s}));
            }
            for msg in &req.messages {
                match msg {
                    Message::System { content, .. } => {
                        messages.push(json!({"role": sys_role, "content": content}))
                    }
                    Message::User { parts, .. } => {
                        let (t, b, m) = user_content(
                            parts,
                            |t| json!({"type": "text", "text": t}),
                            |m, d| {
                                Ok(
                                    json!({"type": "image_url", "image_url": {"url": image_url(m, d)?}}),
                                )
                            },
                        )?;
                        messages.push(json!({"role": "user", "content": if m { Value::Array(b) } else { Value::String(t) }}));
                    }
                    Message::Assistant { model, parts, .. } => emit_assistant(
                        &mut messages,
                        parts,
                        r_field,
                        hya_native_v3_wire::domain::context::same_model_id(model, &req.model),
                        &images,
                        replays,
                    )?,
                }
            }
            let mut body =
                json!({"model": req.model.as_str(), "messages": messages, "stream": true});
            if compat.supports_stream_options != Some(false) {
                body["stream_options"] = json!({"include_usage": true});
            }
            if !req.tools.is_empty() {
                body["tools"] = Value::Array(
                    req.tools
                        .iter()
                        .map(|t| json!({"type": "function", "function": {"name": t.name.as_str(), "description": t.description, "parameters": t.input_schema}}))
                        .collect(),
                );
            }
            if let Some(t) = req.temperature {
                body["temperature"] = json!(t);
            }
            if let Some(m) = req.max_output_tokens {
                let k = match compat.max_tokens_field.unwrap_or(MaxTokensField::MaxTokens) {
                    MaxTokensField::MaxTokens => "max_tokens",
                    MaxTokensField::MaxCompletionTokens => "max_completion_tokens",
                };
                body[k] = json!(m);
            }
            if let Some(l) = req
                .reasoning
                .and_then(|e| e.openai_label(req.model.as_str()))
            {
                let eff = if l == "xhigh"
                    && req
                        .model
                        .as_str()
                        .rsplit('/')
                        .next()
                        .is_some_and(|n| n.eq_ignore_ascii_case("kimi-k3"))
                {
                    "max"
                } else {
                    l
                };
                body["reasoning_effort"] = json!(eff);
            }
            Ok(body)
        }
    }

    fn emit_assistant(
        out: &mut Vec<Value>,
        parts: &[Part],
        r_field: Option<&str>,
        same: bool,
        images: &ToolImages<'_>,
        replays: impl Fn(&Part) -> bool,
    ) -> Result<(), ProviderError> {
        for cluster in assistant_clusters(parts, &replays) {
            let (mut reasoning, mut text, mut tools) = (String::new(), String::new(), Vec::new());
            for p in cluster {
                match p {
                    Part::Text { text: t, .. } => text.push_str(t),
                    Part::Tool { .. } => tools.push(p),
                    Part::Reasoning { text: t, .. } if r_field.is_some() && replays(p) => {
                        if !reasoning.is_empty() && !t.is_empty() {
                            reasoning.push_str("\n\n");
                        }
                        reasoning.push_str(t);
                    }
                    Part::Reasoning { .. } => {}
                    Part::Media { media_type, .. } => {
                        return Err(ProviderError::Incompatible(format!(
                            "OpenAI chat does not support assistant media type {media_type}"
                        )));
                    }
                }
            }
            if tools.is_empty() && text.is_empty() && reasoning.is_empty() {
                continue;
            }
            let content = if text.is_empty() && r_field.is_none() {
                Value::Null
            } else {
                json!(text)
            };
            let mut msg = json!({"role": "assistant", "content": content});
            if let Some(f) = r_field {
                msg[f] = json!(reasoning);
            }
            if tools.is_empty() {
                out.push(msg);
                continue;
            }
            let (mut calls, mut tool_msgs, mut shown) = (
                Vec::with_capacity(tools.len()),
                Vec::with_capacity(tools.len()),
                Vec::new(),
            );
            for &p in &tools {
                let Part::Tool {
                    id,
                    call_id,
                    name,
                    state,
                    provider_data,
                    ..
                } = p
                else {
                    continue;
                };
                let (input, wire_id) = (
                    tool_input(state),
                    wire_tool_call_id(call_id, provider_data.as_ref(), same),
                );
                let args = if input.is_null() {
                    "{}".into()
                } else {
                    serde_json::to_string(input).unwrap_or_else(|_| "{}".into())
                };
                let mut tc = json!({"id": wire_id.as_ref(), "type": "function", "function": {"name": name.as_str(), "arguments": args}});
                if same
                    && let Some(sig) = provider_data
                        .as_ref()
                        .and_then(|d| d.get("google_thought_signature"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                {
                    tc["extra_content"] = json!({"google": {"thought_signature": sig}});
                }
                calls.push(tc);
                let res = tool_result(id, state, images);
                tool_msgs.push(
                    json!({"role": "tool", "tool_call_id": wire_id.as_ref(), "content": res.text}),
                );
                if !res.images.is_empty() {
                    shown.push(json!({"type": "text", "text": format!("Image from the result of tool call {wire_id}:")}));
                }
                for (m, d) in res.images {
                    shown
                        .push(json!({"type": "image_url", "image_url": {"url": image_url(m, d)?}}));
                }
            }
            msg["tool_calls"] = Value::Array(calls);
            out.push(msg);
            out.extend(tool_msgs);
            if !shown.is_empty() {
                out.push(json!({"role": "user", "content": shown}));
            }
        }
        Ok(())
    }

    pub struct OpenAiChatDecoder {
        session: SessionId,
        message: MessageId,
        reasoning_part: Option<PartId>,
        text_part: Option<PartId>,
        /// Calls in arrival order, paired with their original wire index.
        tools: Vec<(usize, ToolAsm)>,
        /// Wire `index` to the position of the call it currently names.
        tool_slots: BTreeMap<usize, usize>,
        tool_ids: BTreeMap<String, usize>,
        finish: Option<FinishReason>,
        usage: TokenUsage,
        finished: bool,
    }

    impl OpenAiChatDecoder {
        #[must_use]
        pub fn new(session: SessionId, message: MessageId) -> Self {
            Self {
                session,
                message,
                reasoning_part: None,
                text_part: None,
                tools: Vec::new(),
                tool_slots: BTreeMap::new(),
                tool_ids: BTreeMap::new(),
                finish: None,
                usage: TokenUsage::default(),
                finished: false,
            }
        }

        fn end_r(&mut self, out: &mut Vec<Event>) {
            if let Some(part) = self.reasoning_part.take() {
                out.push(Event::ReasoningEnd {
                    session: self.session,
                    message: self.message,
                    part,
                    provider_data: Some(json!({"type": REASONING_CONTENT_TYPE})),
                });
            }
        }

        fn end_t(&mut self, out: &mut Vec<Event>) {
            if let Some(part) = self.text_part.take() {
                out.push(Event::TextEnd {
                    session: self.session,
                    message: self.message,
                    part,
                });
            }
        }

        /// Explicit IDs survive index collisions. An index-only fragment follows
        /// the most recently seen call at that index.
        fn slot(&mut self, index: usize, id: Option<&str>) -> &mut ToolAsm {
            let known = id.and_then(|id| self.tool_ids.get(id).copied());
            let key = known
                .or_else(|| {
                    self.tool_slots.get(&index).copied().filter(|key| {
                        // A new ID can still name a call that began without one.
                        id.is_none()
                            || self.tools[*key]
                                .1
                                .provider_data
                                .as_ref()
                                .and_then(|data| data.get("call_id"))
                                .is_none()
                    })
                })
                .unwrap_or_else(|| {
                    let key = self.tools.len();
                    self.tools.push((index, ToolAsm::new()));
                    key
                });
            self.tool_slots.insert(index, key);
            let entry = &mut self.tools[key].1;
            if let Some(id) = id
                && known.is_none()
            {
                self.tool_ids.insert(id.into(), key);
                entry.set_provider_field("call_id", Value::String(id.into()));
            }
            entry
        }

        fn close(&mut self) -> Vec<Event> {
            if self.finished {
                return Vec::new();
            }
            self.finished = true;
            let (session, message, mut out) = (self.session, self.message, Vec::new());
            self.end_r(&mut out);
            self.end_t(&mut out);
            self.tool_slots.clear();
            self.tool_ids.clear();
            let finish = self.finish.unwrap_or(FinishReason::Stop);
            let truncated = matches!(
                finish,
                FinishReason::Length | FinishReason::Error | FinishReason::Refusal
            );
            let mut tools = std::mem::take(&mut self.tools);
            // Preserve arrival order for calls that share a wire index.
            tools.sort_by_key(|(index, _)| *index);
            for (_, e) in tools {
                let input = e.input(truncated);
                out.push(Event::ToolCallRequested {
                    session,
                    message,
                    part: e.part,
                    call: e.call,
                    name: ToolName::new(e.name),
                    input,
                    provider_data: e.provider_data,
                });
            }
            out.push(Event::MessageFinished {
                session,
                message,
                role: Role::Assistant,
                finish,
                tokens: (!self.usage.is_zero()).then_some(self.usage),
                cause: None,
            });
            out
        }
    }

    #[derive(Default)]
    enum PresentOptStr<'a> {
        #[default]
        Absent,
        Present(Option<std::borrow::Cow<'a, str>>),
    }

    impl<'de: 'a, 'a> serde::Deserialize<'de> for PresentOptStr<'a> {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            <Option<std::borrow::Cow<'a, str>> as serde::Deserialize>::deserialize(d)
                .map(Self::Present)
        }
    }

    struct MapOnly<T>(T);

    impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for MapOnly<T> {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Visitor<T>(std::marker::PhantomData<T>);
            impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for Visitor<T> {
                type Value = MapOnly<T>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a JSON object")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    map: A,
                ) -> Result<Self::Value, A::Error> {
                    T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(MapOnly)
                }
            }
            d.deserialize_map(Visitor(std::marker::PhantomData))
        }
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatStreamFrame<'a> {
        #[serde(default, rename = "id", borrow)]
        _id: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, rename = "object", borrow)]
        _object: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, rename = "created")]
        _created: Option<u64>,
        #[serde(default, rename = "model", borrow)]
        _model: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, rename = "system_fingerprint", borrow)]
        _system_fingerprint: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, rename = "service_tier", borrow)]
        _service_tier: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, rename = "obfuscation", borrow)]
        _obfuscation: Option<std::borrow::Cow<'a, str>>,
        #[serde(default)]
        usage: Option<MapOnly<ChatUsage>>,
        #[serde(default, borrow)]
        choices: FirstChoice<'a>,
    }

    #[derive(Default)]
    struct FirstChoice<'a>(Option<ChatChoice<'a>>);

    impl<'de: 'a, 'a> serde::Deserialize<'de> for FirstChoice<'a> {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Visitor<'a>(std::marker::PhantomData<&'a ()>);
            impl<'de: 'a, 'a> serde::de::Visitor<'de> for Visitor<'a> {
                type Value = FirstChoice<'a>;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("choices array or null")
                }
                fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                    Ok(FirstChoice(None))
                }
                fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                    Ok(FirstChoice(None))
                }
                fn visit_seq<A: serde::de::SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<Self::Value, A::Error> {
                    let first = seq.next_element::<MapOnly<ChatChoice<'a>>>()?.map(|m| m.0);
                    if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                        return Err(serde::de::Error::custom("multiple choices"));
                    }
                    Ok(FirstChoice(first))
                }
            }
            d.deserialize_any(Visitor(std::marker::PhantomData))
        }
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatUsage {
        #[serde(default)]
        prompt_tokens: Option<u64>,
        #[serde(default)]
        completion_tokens: Option<u64>,
        #[serde(default, rename = "total_tokens")]
        _total_tokens: Option<u64>,
        #[serde(default)]
        prompt_tokens_details: Option<MapOnly<ChatPromptTokensDetails>>,
        #[serde(default)]
        completion_tokens_details: Option<MapOnly<ChatCompletionTokensDetails>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatPromptTokensDetails {
        #[serde(default)]
        cached_tokens: Option<u64>,
        #[serde(default)]
        cache_creation_tokens: Option<u64>,
        #[serde(default, rename = "audio_tokens")]
        _audio_tokens: Option<u64>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatCompletionTokensDetails {
        #[serde(default)]
        reasoning_tokens: Option<u64>,
        #[serde(default, rename = "audio_tokens")]
        _audio_tokens: Option<u64>,
        #[serde(default, rename = "accepted_prediction_tokens")]
        _accepted_prediction_tokens: Option<u64>,
        #[serde(default, rename = "rejected_prediction_tokens")]
        _rejected_prediction_tokens: Option<u64>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatChoice<'a> {
        #[serde(default, rename = "index")]
        _index: Option<u64>,
        #[serde(default, rename = "logprobs")]
        _logprobs: Option<()>,
        #[serde(default, borrow)]
        delta: Option<MapOnly<ChatDelta<'a>>>,
        #[serde(default, borrow)]
        finish_reason: Option<std::borrow::Cow<'a, str>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatDelta<'a> {
        #[serde(default, rename = "role", borrow)]
        _role: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        refusal: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        reasoning_content: PresentOptStr<'a>,
        #[serde(default, borrow)]
        reasoning: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        content: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        tool_calls: Option<Vec<MapOnly<ChatToolCall<'a>>>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatToolCall<'a> {
        #[serde(default)]
        index: Option<u64>,
        #[serde(default, rename = "type", borrow)]
        _kind: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        id: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        extra_content: Option<MapOnly<ChatToolExtra<'a>>>,
        #[serde(default, borrow)]
        function: Option<MapOnly<ChatToolFunction<'a>>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatToolExtra<'a> {
        #[serde(default, borrow)]
        google: Option<MapOnly<ChatToolGoogle<'a>>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatToolGoogle<'a> {
        #[serde(default, borrow)]
        thought_signature: Option<std::borrow::Cow<'a, str>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ChatToolFunction<'a> {
        #[serde(default, borrow)]
        name: Option<std::borrow::Cow<'a, str>>,
        #[serde(default, borrow)]
        arguments: Option<std::borrow::Cow<'a, str>>,
    }

    impl OpenAiChatDecoder {
        fn push_value(&mut self, data: &str) -> Result<Vec<Event>, ProviderError> {
            let v: Value = serde_json::from_slice(data.as_bytes())?;
            if let Some(u) = v.get("usage").filter(|u| u.is_object()) {
                let u64_at =
                    |o: Option<&Value>, k: &str| o.and_then(|o| o.get(k)).and_then(Value::as_u64);
                let pd = u.get("prompt_tokens_details");
                let cr = u64_at(pd, "cached_tokens").unwrap_or(0);
                let cw = u64_at(pd, "cache_creation_tokens").unwrap_or(0);
                let r = u64_at(u.get("completion_tokens_details"), "reasoning_tokens");
                self.usage.merge(TokenUsage {
                    input: u64_at(Some(u), "prompt_tokens")
                        .unwrap_or(0)
                        .saturating_sub(cr)
                        .saturating_sub(cw),
                    output: u64_at(Some(u), "completion_tokens").unwrap_or(0),
                    reasoning: r.unwrap_or(0),
                    cache_read: cr,
                    cache_write: cw,
                    reasoning_unknown: r.is_none(),
                });
            }
            let Some(choice) = v
                .get("choices")
                .and_then(Value::as_array)
                .and_then(|a| a.first())
            else {
                return Ok(Vec::new());
            };
            let (session, message, mut out) = (self.session, self.message, Vec::new());
            if let Some(delta) = choice.get("delta") {
                if let Some(r) = delta
                    .get("reasoning_content")
                    .or_else(|| delta.get("reasoning"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    self.end_t(&mut out);
                    let part = *self.reasoning_part.get_or_insert_with(|| {
                        let p = PartId::new();
                        out.push(Event::ReasoningStart {
                            session,
                            message,
                            part: p,
                            reason: None,
                        });
                        p
                    });
                    out.push(Event::ReasoningDelta {
                        session,
                        message,
                        part,
                        delta: r.into(),
                    });
                }
                for c in ["content", "refusal"]
                    .into_iter()
                    .filter_map(|key| delta.get(key).and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
                {
                    self.end_r(&mut out);
                    let part = *self.text_part.get_or_insert_with(|| {
                        let p = PartId::new();
                        out.push(Event::TextStart {
                            session,
                            message,
                            part: p,
                        });
                        p
                    });
                    out.push(Event::TextDelta {
                        session,
                        message,
                        part,
                        delta: c.into(),
                    });
                }
                if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
                    for t in calls {
                        let idx = t
                            .get("index")
                            .and_then(Value::as_u64)
                            .and_then(|i| usize::try_from(i).ok())
                            .unwrap_or(0);
                        let id = t
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        let entry = self.slot(idx, id);
                        if let Some(sig) = t
                            .pointer("/extra_content/google/thought_signature")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            entry.set_provider_field(
                                "google_thought_signature",
                                Value::String(sig.into()),
                            );
                        }
                        let func = t.get("function");
                        let start = func
                            .and_then(|f| f.get("name"))
                            .and_then(Value::as_str)
                            .filter(|_| !entry.started)
                            .map(|n| {
                                entry.started = true;
                                entry.name = n.into();
                                Event::ToolInputStart {
                                    session,
                                    message,
                                    part: entry.part,
                                    call: entry.call,
                                    name: ToolName::new(n),
                                }
                            });
                        let arg_delta = func
                            .and_then(|f| f.get("arguments"))
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(|a| entry.delta(session, message, a));
                        if let Some(ev) = start {
                            self.end_r(&mut out);
                            self.end_t(&mut out);
                            out.push(ev);
                        }
                        if let Some(ev) = arg_delta {
                            out.push(ev);
                        }
                    }
                }
            }
            if let Some(f) = choice.get("finish_reason").and_then(Value::as_str) {
                self.finish = Some(match f {
                    "tool_calls" => FinishReason::ToolCalls,
                    "length" => FinishReason::Length,
                    "content_filter" => FinishReason::Refusal,
                    "error" => FinishReason::Error,
                    _ => FinishReason::Stop,
                });
            }
            Ok(out)
        }
    }

    impl Decoder for OpenAiChatDecoder {
        fn finish(&mut self) -> Result<Vec<Event>, ProviderError> {
            if !self.finished && self.finish.is_none() {
                return Err(ProviderError::StreamInterrupted(
                    "stream ended without finish_reason or [DONE]".into(),
                ));
            }
            Ok(self.close())
        }

        fn push(&mut self, data: &str) -> Result<Vec<Event>, ProviderError> {
            let data = data.trim();
            if data.is_empty() {
                return Ok(Vec::new());
            }
            if data == "[DONE]" {
                return Ok(self.close());
            }
            let Ok(MapOnly(frame)) = serde_json::from_str::<MapOnly<ChatStreamFrame<'_>>>(data)
            else {
                return self.push_value(data);
            };
            if let Some(MapOnly(u)) = frame.usage {
                let cr = u
                    .prompt_tokens_details
                    .as_ref()
                    .and_then(|d| d.0.cached_tokens)
                    .unwrap_or(0);
                let cw = u
                    .prompt_tokens_details
                    .as_ref()
                    .and_then(|d| d.0.cache_creation_tokens)
                    .unwrap_or(0);
                let r = u
                    .completion_tokens_details
                    .as_ref()
                    .and_then(|d| d.0.reasoning_tokens);
                self.usage.merge(TokenUsage {
                    input: u
                        .prompt_tokens
                        .unwrap_or(0)
                        .saturating_sub(cr)
                        .saturating_sub(cw),
                    output: u.completion_tokens.unwrap_or(0),
                    reasoning: r.unwrap_or(0),
                    cache_read: cr,
                    cache_write: cw,
                    reasoning_unknown: r.is_none(),
                });
            }
            let Some(choice) = frame.choices.0 else {
                return Ok(Vec::new());
            };
            let (session, message, mut out) = (self.session, self.message, Vec::new());
            if let Some(MapOnly(delta)) = choice.delta {
                let reasoning = match delta.reasoning_content {
                    PresentOptStr::Present(r) => r,
                    PresentOptStr::Absent => delta.reasoning,
                };
                if let Some(r) = reasoning.filter(|s| !s.is_empty()) {
                    self.end_t(&mut out);
                    let part = *self.reasoning_part.get_or_insert_with(|| {
                        let p = PartId::new();
                        out.push(Event::ReasoningStart {
                            session,
                            message,
                            part: p,
                            reason: None,
                        });
                        p
                    });
                    out.push(Event::ReasoningDelta {
                        session,
                        message,
                        part,
                        delta: r.into_owned(),
                    });
                }
                for c in [delta.content, delta.refusal]
                    .into_iter()
                    .flatten()
                    .filter(|s| !s.is_empty())
                {
                    self.end_r(&mut out);
                    let part = *self.text_part.get_or_insert_with(|| {
                        let p = PartId::new();
                        out.push(Event::TextStart {
                            session,
                            message,
                            part: p,
                        });
                        p
                    });
                    out.push(Event::TextDelta {
                        session,
                        message,
                        part,
                        delta: c.into_owned(),
                    });
                }
                if let Some(calls) = delta.tool_calls {
                    for MapOnly(t) in calls {
                        let idx = t.index.and_then(|i| usize::try_from(i).ok()).unwrap_or(0);
                        let id = t.id.filter(|s| !s.is_empty());
                        let entry = self.slot(idx, id.as_deref());
                        if let Some(sig) = t
                            .extra_content
                            .and_then(|e| e.0.google)
                            .and_then(|g| g.0.thought_signature)
                            .filter(|s| !s.is_empty())
                        {
                            entry.set_provider_field(
                                "google_thought_signature",
                                Value::String(sig.into_owned()),
                            );
                        }
                        let (name, arguments) = match t.function {
                            Some(MapOnly(f)) => (f.name, f.arguments),
                            None => (None, None),
                        };
                        let start = name.filter(|_| !entry.started).map(|n| {
                            entry.started = true;
                            let n = n.into_owned();
                            entry.name.clone_from(&n);
                            Event::ToolInputStart {
                                session,
                                message,
                                part: entry.part,
                                call: entry.call,
                                name: ToolName::new(n),
                            }
                        });
                        let arg_delta = arguments
                            .filter(|s| !s.is_empty())
                            .map(|a| entry.delta(session, message, &a));
                        if let Some(ev) = start {
                            self.end_r(&mut out);
                            self.end_t(&mut out);
                            out.push(ev);
                        }
                        if let Some(ev) = arg_delta {
                            out.push(ev);
                        }
                    }
                }
            }
            if let Some(f) = choice.finish_reason.as_deref() {
                self.finish = Some(match f {
                    "tool_calls" => FinishReason::ToolCalls,
                    "length" => FinishReason::Length,
                    "content_filter" => FinishReason::Refusal,
                    "error" => FinishReason::Error,
                    _ => FinishReason::Stop,
                });
            }
            Ok(out)
        }
    }
}

pub mod router {
    use crate::provider::{
        Capabilities, CompactedWindow, CompletionRequest, EventStream, Provider,
        ProviderCatalogSnapshot, ProviderError, ProviderModel, ReasoningEffort,
        ReasoningReplayPolicy,
        http::{HttpProvider, RequestBodyCache},
        preflight,
    };
    use futures::{
        StreamExt as _,
        future::Either,
        stream::{BoxStream, iter},
    };
    use hya_native_v3_wire::domain::{Event, Message, MessageId, ModelRef, SessionId};
    use std::{
        collections::HashMap,
        sync::{Arc, RwLock},
    };

    pub type BatchEventStream = BoxStream<'static, Result<Vec<Event>, ProviderError>>;
    type RouteIndex = HashMap<String, Option<Arc<ResolvedRoute>>>;

    pub(crate) fn flatten_batches(stream: BatchEventStream) -> EventStream {
        Box::pin(stream.flat_map(|i| match i {
            Ok(e) => Either::Left(iter(e.into_iter().map(Ok))),
            Err(e) => Either::Right(iter(std::iter::once(Err(e)))),
        }))
    }

    pub struct CompletionRequestView<'a> {
        request: &'a mut CompletionRequest,
        model: &'a ModelRef,
        reasoning: Option<ReasoningEffort>,
        body_cache: Option<&'a mut RequestBodyCache>,
        account_selector: Option<String>,
        skip_transient_retry: bool,
    }

    impl<'a> CompletionRequestView<'a> {
        pub fn new(
            request: &'a mut CompletionRequest,
            model: &'a ModelRef,
            reasoning: Option<ReasoningEffort>,
        ) -> Self {
            let account_selector = request.account_selector.clone();
            let skip_transient_retry = request.skip_transient_retry;
            Self {
                request,
                model,
                reasoning,
                body_cache: None,
                account_selector,
                skip_transient_retry,
            }
        }
        #[must_use]
        pub fn with_body_cache(mut self, c: &'a mut RequestBodyCache) -> Self {
            self.body_cache = Some(c);
            self
        }
        #[must_use]
        pub fn with_account_selector(mut self, selector: Option<String>) -> Self {
            self.account_selector = selector;
            self
        }
        #[must_use]
        pub fn with_skip_transient_retry(mut self, skip: bool) -> Self {
            self.skip_transient_retry = skip;
            self
        }
        pub fn model(&self) -> &ModelRef {
            self.model
        }
        pub fn request(&self) -> &CompletionRequest {
            self.request
        }
        pub fn account_selector(&self) -> Option<&str> {
            self.account_selector.as_deref()
        }
        pub fn skip_transient_retry(&self) -> bool {
            self.skip_transient_retry
        }
        pub(crate) fn into_host_parts(
            self,
        ) -> (
            &'a CompletionRequest,
            &'a ModelRef,
            Option<ReasoningEffort>,
            Option<&'a mut RequestBodyCache>,
            Option<String>,
            bool,
        ) {
            (
                self.request,
                self.model,
                self.reasoning,
                self.body_cache,
                self.account_selector,
                self.skip_transient_retry,
            )
        }
        pub(crate) fn encode<T>(
            self,
            f: impl FnOnce(&mut CompletionRequest, Option<&mut RequestBodyCache>) -> T,
        ) -> T {
            let req = self.request;
            let (m, r, mo, h) = (
                std::mem::replace(&mut req.model, self.model.clone()),
                std::mem::replace(&mut req.reasoning, self.reasoning),
                req.max_output_tokens,
                req.headers.clone(),
            );
            let res = f(req, self.body_cache);
            (req.model, req.reasoning, req.max_output_tokens, req.headers) = (m, r, mo, h);
            res
        }
    }

    #[derive(Default, Clone)]
    pub struct ProviderRouter {
        providers: Vec<Arc<dyn Provider>>,
        http: HashMap<usize, Arc<HttpProvider>>,
        catalog_snapshot: Option<Arc<ProviderCatalogSnapshot>>,
        routes: Arc<RwLock<RouteIndex>>,
    }

    pub struct ResolvedRoute {
        provider: Arc<dyn Provider>,
        http: Option<Arc<HttpProvider>>,
        caps: Capabilities,
        tool_images: bool,
        replay: ReasoningReplayPolicy,
        reasoning_default: Option<ReasoningEffort>,
    }

    impl ProviderRouter {
        #[must_use]
        pub fn new() -> Self {
            Self::default()
        }
        #[must_use]
        pub fn is_empty(&self) -> bool {
            self.providers.is_empty()
        }
        #[must_use]
        pub fn providers(&self) -> &[Arc<dyn Provider>] {
            &self.providers
        }
        #[must_use]
        pub fn with(mut self, p: Arc<dyn Provider>) -> Self {
            self.providers.push(p);
            self.routes = Arc::default();
            self
        }
        #[must_use]
        pub fn with_http(mut self, p: Arc<HttpProvider>) -> Self {
            self.http.insert(self.providers.len(), Arc::clone(&p));
            self.with(p)
        }
        #[must_use]
        pub fn with_catalog_snapshot(mut self, s: Arc<ProviderCatalogSnapshot>) -> Self {
            self.catalog_snapshot = Some(s);
            self
        }
        #[must_use]
        pub fn catalog_snapshot(&self) -> Option<&ProviderCatalogSnapshot> {
            self.catalog_snapshot.as_deref()
        }
        #[must_use]
        pub fn catalog_snapshot_arc(&self) -> Option<Arc<ProviderCatalogSnapshot>> {
            self.catalog_snapshot.clone()
        }
        #[must_use]
        pub fn resolve(&self, m: &ModelRef) -> Option<Arc<dyn Provider>> {
            self.route(m).map(|r| Arc::clone(&r.provider))
        }
        #[must_use]
        pub fn capabilities(&self, m: &ModelRef) -> Option<Capabilities> {
            self.route(m).map(|r| r.caps.clone())
        }
        #[must_use]
        pub fn sends_tool_images(&self, m: &ModelRef) -> bool {
            self.route(m).is_some_and(|r| r.tool_images)
        }
        #[must_use]
        pub fn reasoning_replay_policy(&self, m: &ModelRef) -> ReasoningReplayPolicy {
            self.route(m)
                .map_or(ReasoningReplayPolicy::None, |r| r.replay)
        }
        #[must_use]
        pub fn reasoning_default(&self, m: &ModelRef) -> Option<ReasoningEffort> {
            self.route(m).and_then(|r| r.reasoning_default)
        }
        #[must_use]
        pub fn supports_reasoning_effort(&self, m: &ModelRef, e: ReasoningEffort) -> Option<bool> {
            self.route(m)?.provider.supports_reasoning_effort(m, e)
        }
        fn require_route(&self, m: &ModelRef) -> Result<Arc<ResolvedRoute>, ProviderError> {
            self.route(m)
                .ok_or_else(|| ProviderError::UnknownModel(m.to_string()))
        }

        pub fn retain(&mut self, mut keep: impl FnMut(&dyn Provider) -> bool) {
            let mut http = std::mem::take(&mut self.http);
            for (i, p) in std::mem::take(&mut self.providers).into_iter().enumerate() {
                if keep(p.as_ref()) {
                    if let Some(r) = http.remove(&i) {
                        self.http.insert(self.providers.len(), r);
                    }
                    self.providers.push(p);
                }
            }
            (self.catalog_snapshot, self.routes) = (None, Arc::default());
        }

        #[must_use]
        pub fn route(&self, model: &ModelRef) -> Option<Arc<ResolvedRoute>> {
            if let Some(r) = self
                .routes
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(model.as_str())
            {
                return r.clone();
            }
            let found = self.providers.iter().enumerate().find_map(|(i, p)| {
                let caps = p.capabilities(model)?;
                Some(Arc::new(ResolvedRoute {
                    tool_images: p.sends_tool_images(&caps),
                    replay: p.reasoning_replay_policy(),
                    reasoning_default: p.reasoning_default(model),
                    provider: Arc::clone(p),
                    http: self.http.get(&i).cloned(),
                    caps,
                }))
            });
            self.routes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .entry(model.as_str().to_owned())
                .or_insert(found)
                .clone()
        }

        #[must_use]
        pub fn catalog(&self) -> Vec<ProviderModel> {
            let mut models: Vec<_> = self.providers.iter().flat_map(|p| p.catalog()).collect();
            models.sort_by(|a, b| {
                a.provider_id
                    .cmp(&b.provider_id)
                    .then(a.model_id.cmp(&b.model_id))
            });
            models.dedup_by(|a, b| a.provider_id == b.provider_id && a.model_id == b.model_id);
            models
        }

        pub async fn stream(
            &self,
            req: CompletionRequest,
            s: SessionId,
            m: MessageId,
        ) -> Result<EventStream, ProviderError> {
            self.require_route(&req.model)?.stream(req, s, m).await
        }
        pub async fn stream_batches(
            &self,
            req: CompletionRequest,
            s: SessionId,
            m: MessageId,
        ) -> Result<BatchEventStream, ProviderError> {
            self.require_route(&req.model)?
                .stream_batches(req, s, m)
                .await
        }
        pub async fn stream_view(
            &self,
            req: CompletionRequestView<'_>,
            s: SessionId,
            m: MessageId,
        ) -> Result<BatchEventStream, ProviderError> {
            self.require_route(req.model())?
                .stream_view(req, s, m)
                .await
        }
        pub async fn compact_if_supported(
            &self,
            model: &ModelRef,
            msgs: &[Message],
            sys: Option<&str>,
        ) -> Result<Option<CompactedWindow>, ProviderError> {
            self.require_route(model)?.compact(model, msgs, sys).await
        }
    }

    impl ResolvedRoute {
        pub fn provider_id(&self) -> &str {
            self.provider.id()
        }
        pub fn account_candidates(&self) -> Vec<crate::provider::ProviderAccountCandidate> {
            self.provider.account_candidates()
        }
        pub fn capabilities(&self) -> &Capabilities {
            &self.caps
        }
        pub fn sends_tool_images(&self) -> bool {
            self.tool_images
        }
        pub fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
            self.replay
        }
        pub fn reasoning_default(&self) -> Option<ReasoningEffort> {
            self.reasoning_default
        }

        fn prepare(&self, mut req: CompletionRequest) -> Result<CompletionRequest, ProviderError> {
            preflight(&self.caps, &req)?;
            if !self.caps.reasoning_request {
                req.reasoning = None;
            }
            Ok(req)
        }

        pub async fn stream(
            &self,
            req: CompletionRequest,
            s: SessionId,
            m: MessageId,
        ) -> Result<EventStream, ProviderError> {
            self.provider.stream(self.prepare(req)?, s, m).await
        }

        pub async fn stream_batches(
            &self,
            req: CompletionRequest,
            s: SessionId,
            m: MessageId,
        ) -> Result<BatchEventStream, ProviderError> {
            let req = self.prepare(req)?;
            if let Some(http) = &self.http {
                return http.stream_batches(req, s, m).await;
            }
            Ok(Box::pin(
                self.provider
                    .stream(req, s, m)
                    .await?
                    .map(|i| i.map(|e| vec![e])),
            ))
        }

        pub async fn stream_view(
            &self,
            mut view: CompletionRequestView<'_>,
            s: SessionId,
            m: MessageId,
        ) -> Result<BatchEventStream, ProviderError> {
            preflight(&self.caps, view.request)?;
            if !self.caps.reasoning_request {
                view.reasoning = None;
            }
            if let Some(http) = &self.http {
                return http.stream_view(view, s, m).await;
            }
            let mut req = view.request.clone();
            (
                req.model,
                req.reasoning,
                req.account_selector,
                req.skip_transient_retry,
            ) = (
                view.model.clone(),
                view.reasoning,
                view.account_selector,
                view.skip_transient_retry,
            );
            Ok(Box::pin(
                self.provider
                    .stream(req, s, m)
                    .await?
                    .map(|i| i.map(|e| vec![e])),
            ))
        }

        pub async fn compact(
            &self,
            model: &ModelRef,
            msgs: &[Message],
            sys: Option<&str>,
        ) -> Result<Option<CompactedWindow>, ProviderError> {
            self.provider.compact_responses(model, msgs, sys).await
        }
    }
}
