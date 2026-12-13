use std::{
    collections::{BTreeMap, HashMap},
    future::{Future, poll_fn},
    pin::{Pin, pin},
    sync::{Arc, Mutex, OnceLock},
    task::Poll,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{FutureExt as _, Stream, StreamExt as _};
use hya_native_v3_wire::domain::{Event, Message, MessageId, ModelRef, SessionId};
use reqwest::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER,
};
use secrecy::{ExposeSecret as _, SecretString};
use serde_json::Value;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit, mpsc},
    time::{Instant as TokioInstant, sleep, timeout},
};
use tokio_stream::wrappers::UnboundedReceiverStream;

pub use crate::provider::router::BatchEventStream;
use crate::provider::{
    router::CompletionRequestView, stream_error::classify_error_frame, wire::push_coalesced, *,
};
use host_codec::{Authority, EncodeInput, Encoded, HostDecoder, HostProtocol, Purpose, SseRead};

const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);
const MAX_PARSED_RETRY_AFTER: Duration = Duration::from_secs(86_400);
const CLIENT_SHARDS: usize = 16;
const STREAMS_PER_SHARD: usize = 80;
const ROUTE_REQUESTS: usize = CLIENT_SHARDS * STREAMS_PER_SHARD;
const MAX_STREAM_BYTES: u32 = 1024 * 1024;
const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";
/// Far above the compacted output of any context window.
const MAX_COMPACT_BYTES: usize = 64 * 1024 * 1024;
static UPSTREAM_REQUESTS: Semaphore = Semaphore::const_new(2048);

type BoxRes<T> = Pin<Box<dyn Future<Output = Result<T, ProviderError>> + Send>>;
pub type BearerResolver = Arc<dyn Fn() -> BoxRes<SecretString> + Send + Sync>;
pub type CredentialResolver =
    Arc<dyn Fn() -> BoxRes<(Option<RouteCredential>, bool)> + Send + Sync>;
pub type AuthRefresher = Arc<dyn Fn(SecretString) -> BoxRes<()> + Send + Sync>;

#[derive(Clone)]
pub struct ResolvedAccount {
    pub account_key: String,
    pub credential: Option<RouteCredential>,
    pub session_headers: bool,
    pub base_url_override: Option<String>,
    pub extra_headers: BTreeMap<String, String>,
}

pub type AccountResolver = Arc<dyn Fn(Option<String>) -> BoxRes<ResolvedAccount> + Send + Sync>;
pub type AccountRefresher = Arc<dyn Fn(Option<String>, SecretString) -> BoxRes<()> + Send + Sync>;
pub type AccountLister = Arc<dyn Fn() -> Vec<ProviderAccountCandidate> + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryConfig {
    pub max_attempts: usize,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ModelMetadata {
    pub cost: Option<ModelCost>,
    pub modalities_input: Option<Vec<String>>,
    pub modalities_output: Option<Vec<String>>,
    pub tools: Option<bool>,
    pub prompt_cache: Option<bool>,
    pub compat: ModelCompat,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ModelLimitOverride {
    pub context: u32,
    pub output: u32,
}
struct ClientShard {
    client: OnceLock<Result<reqwest::Client, String>>,
    slots: Arc<Semaphore>,
}
struct RequestSlot {
    _shard: OwnedSemaphorePermit,
    _route: OwnedSemaphorePermit,
    _process: SemaphorePermit<'static>,
}
#[derive(Default)]
struct RouteModel {
    served: bool,
    metadata: ModelMetadata,
    reasoning_variants: Option<Vec<String>>,
    reasoning_default: Option<ReasoningEffort>,
    limit: Option<ModelLimitOverride>,
    reasoning_declared: Option<bool>,
    image_input: Option<bool>,
    display_name: Option<String>,
    source: Option<ModelCatalogSource>,
}
struct HostEncoderCache {
    route: Arc<()>,
    account_key: String,
    base_url: String,
    encoder: Box<dyn host_codec::HostEncoder>,
    unchanged: usize,
    prepared: Option<HostPrepared>,
}
#[derive(Clone)]
struct PreparedRequest {
    model: ModelRef,
    reasoning: Option<ReasoningEffort>,
    headers: BTreeMap<String, String>,
    body: Bytes,
}
#[derive(Default)]
pub struct RequestBodyCache {
    prepared: Vec<(Arc<()>, BTreeMap<String, String>, PreparedRequest)>,
    tool_revision: Option<u64>,
    host_encoders: Vec<HostEncoderCache>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            backoff_base: Duration::from_secs(1),
            backoff_max: MAX_RETRY_AFTER,
        }
    }
}

impl RetryConfig {
    #[must_use]
    pub fn normalized(self) -> Self {
        Self {
            max_attempts: self.max_attempts.max(1),
            backoff_base: self.backoff_base,
            backoff_max: self.backoff_max.max(self.backoff_base),
        }
    }
}

impl Default for ClientShard {
    fn default() -> Self {
        Self {
            client: OnceLock::new(),
            slots: Arc::new(Semaphore::new(STREAMS_PER_SHARD)),
        }
    }
}

impl ClientShard {
    #[cfg(test)]
    fn builder() -> reqwest::ClientBuilder {
        Self::builder_with_connect_limit(1)
    }

    fn builder_for_url(url: &str) -> reqwest::ClientBuilder {
        let is_plain_http = url
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("http://"));
        Self::builder_with_connect_limit(if is_plain_http { 4 } else { 1 })
    }

    fn builder_with_connect_limit(connect_limit: usize) -> reqwest::ClientBuilder {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .connector_layer(tower::limit::ConcurrencyLimitLayer::new(connect_limit))
            .pool_max_idle_per_host(32)
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
    }
}

type HostPrepared = (
    ModelRef,
    Option<ReasoningEffort>,
    bool,
    Option<String>,
    bool,
    Arc<Encoded>,
);

#[derive(Clone, Copy)]
enum HttpBody<'a> {
    Bytes(&'a Bytes),
    Host {
        encoded: &'a Encoded,
        base_url: &'a str,
        authority: Authority<'a>,
    },
}

impl RequestBodyCache {
    pub fn invalidate_from(&mut self, n: usize) {
        for e in &mut self.host_encoders {
            e.unchanged = e.unchanged.min(n);
            e.prepared = None;
        }
    }

    pub fn begin_request(&mut self, n: usize, rev: Option<u64>) {
        self.prepared.clear();
        self.invalidate_from(n);
        self.tool_revision = rev;
    }
}

pub struct HttpProvider {
    host_codec: Option<Arc<dyn HostProtocol>>,
    identity: Arc<()>,
    prompt_caching: bool,
    id: String,
    protocol: Arc<dyn Protocol>,
    credential: Option<RouteCredential>,
    session_headers: bool,
    bearer_resolver: Option<BearerResolver>,
    credential_resolver: Option<CredentialResolver>,
    auth_refresher: Option<AuthRefresher>,
    account_resolver: Option<AccountResolver>,
    account_refresher: Option<AccountRefresher>,
    account_lister: Option<AccountLister>,
    response_header_timeout: Duration,
    retry: RetryConfig,
    proxy: Option<String>,
    clients: [ClientShard; CLIENT_SHARDS],
    route_slots: Arc<Semaphore>,
    assign_shard: Mutex<()>,
    base_url: String,
    models: HashMap<String, RouteModel>,
    has_reasoning_variants: bool,
    caps: Capabilities,
    catalog_source: ModelCatalogSource,
    stream_idle_timeout: Duration,
}

macro_rules! http_setters {
    (opt { $($fn:ident -> $field:ident : $ty:ty;)* } val { $($vfn:ident -> $vfield:ident : $vty:ty;)* } map { $($mfn:ident -> $mfield:ident : $mty:ty;)* }) => {
        $(#[must_use] pub fn $fn(mut self, v: $ty) -> Self { self.$field = Some(v); self })*
        $(#[must_use] pub fn $vfn(mut self, v: $vty) -> Self { self.$vfield = v; self })*
        $(#[must_use] pub fn $mfn(self, i: impl IntoIterator<Item = (String, $mty)>) -> Self { self.set_m(i, |r, v| r.$mfield = v) })*
    };
}

impl HttpProvider {
    pub fn new_openai_chat(
        id: impl Into<String>,
        base_url: &str,
        cred: Option<RouteCredential>,
        models: impl IntoIterator<Item = String>,
    ) -> Result<Self, ProviderError> {
        Self::new(id, Arc::new(OpenAiChatProtocol), base_url, cred, models)
    }

    pub fn new(
        id: impl Into<String>,
        protocol: Arc<dyn Protocol>,
        base_url: &str,
        credential: Option<RouteCredential>,
        models: impl IntoIterator<Item = String>,
    ) -> Result<Self, ProviderError> {
        let prompt_caching = protocol.supports_prompt_cache();
        Ok(Self {
            host_codec: None,
            identity: Arc::new(()),
            id: id.into(),
            protocol,
            credential: credential.filter(|c| !c.token().is_empty()),
            session_headers: true,
            bearer_resolver: None,
            credential_resolver: None,
            auth_refresher: None,
            account_resolver: None,
            account_refresher: None,
            account_lister: None,
            response_header_timeout: Duration::from_secs(60),
            retry: RetryConfig::default(),
            proxy: None,
            clients: std::array::from_fn(|_| ClientShard::default()),
            route_slots: Arc::new(Semaphore::new(ROUTE_REQUESTS)),
            assign_shard: Mutex::new(()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            models: models
                .into_iter()
                .map(|m| {
                    (
                        m,
                        RouteModel {
                            served: true,
                            ..RouteModel::default()
                        },
                    )
                })
                .collect(),
            catalog_source: ModelCatalogSource::Configured,
            has_reasoning_variants: false,
            prompt_caching,
            stream_idle_timeout: Duration::from_secs(300),
            caps: Capabilities {
                streaming_tool_calls: true,
                usage_reporting: true,
                reasoning_request: true,
                prompt_caching,
                max_context: 200_000,
                max_output: 0,
                ..Capabilities::default()
            },
        })
    }

    http_setters! {
        opt {
            with_host_codec -> host_codec: Arc<dyn HostProtocol>;
            with_bearer_resolver -> bearer_resolver: BearerResolver;
            with_credential_resolver -> credential_resolver: CredentialResolver;
            with_auth_refresher -> auth_refresher: AuthRefresher;
            with_account_resolver -> account_resolver: AccountResolver;
            with_account_refresher -> account_refresher: AccountRefresher;
            with_account_lister -> account_lister: AccountLister;
        }
        val {
            with_session_headers -> session_headers: bool;
            with_catalog_source -> catalog_source: ModelCatalogSource;
            with_response_header_timeout -> response_header_timeout: Duration;
            with_idle_timeout -> stream_idle_timeout: Duration;
        }
        map {
            with_model_reasoning_declared -> reasoning_declared: bool;
            with_model_limits -> limit: ModelLimitOverride;
            with_model_image_input -> image_input: bool;
            with_model_sources -> source: ModelCatalogSource;
        }
    }

    #[must_use]
    pub fn with_retry(mut self, v: RetryConfig) -> Self {
        self.retry = v.normalized();
        self
    }

    /// Sends every request of this route through an `http(s)://` proxy,
    /// ahead of `HTTPS_PROXY` / `HTTP_PROXY`. Takes effect when the route's
    /// clients are first built, so set it before the first request.
    #[must_use]
    pub fn with_proxy(mut self, proxy: Option<String>) -> Self {
        self.proxy = proxy;
        self
    }

    #[must_use]
    pub fn with_prompt_cache(mut self, e: bool) -> Self {
        self.prompt_caching = e && self.protocol.supports_prompt_cache();
        self.caps.prompt_caching = self.prompt_caching;
        self
    }

    #[must_use]
    pub fn with_model_metadata(
        mut self,
        entries: impl IntoIterator<Item = (String, ModelMetadata)>,
    ) -> Self {
        for (id, m) in entries {
            self.models.entry(id).or_default().metadata = m;
        }
        self
    }

    #[must_use]
    pub fn with_model_reasoning_variants(
        self,
        i: impl IntoIterator<Item = (String, Vec<String>)>,
    ) -> Self {
        let mut any = false;
        let mut me = self.set_m(i, |r, v| {
            any |= v.is_some();
            r.reasoning_variants = v;
        });
        me.has_reasoning_variants = any;
        me
    }

    #[must_use]
    pub fn with_model_reasoning_defaults(
        self,
        i: impl IntoIterator<Item = (String, Option<ReasoningEffort>)>,
    ) -> Self {
        self.set_m(
            i.into_iter().filter_map(|(k, v)| v.map(|v| (k, v))),
            |r, v| r.reasoning_default = v,
        )
    }

    #[must_use]
    pub fn with_model_display_names(self, i: impl IntoIterator<Item = (String, String)>) -> Self {
        self.set_m(
            i.into_iter().filter(|(_, v)| !v.trim().is_empty()),
            |r, v| r.display_name = v,
        )
    }

    fn set_m<T>(
        mut self,
        items: impl IntoIterator<Item = (String, T)>,
        mut f: impl FnMut(&mut RouteModel, Option<T>),
    ) -> Self {
        for r in self.models.values_mut() {
            f(r, None);
        }
        for (id, v) in items {
            f(self.models.entry(id).or_default(), Some(v));
        }
        self
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        self.protocol.kind()
    }

    pub fn encoded_body_bytes(
        &self,
        view: CompletionRequestView<'_>,
    ) -> Result<Bytes, ProviderError> {
        view.encode(|r, c| self.prepare_bytes(r, c)).map(|p| p.body)
    }

    pub fn encoded_body(&self, mut req: CompletionRequest) -> Result<Value, ProviderError> {
        self.encode_req(&mut req)
    }

    fn encode_req(&self, req: &mut CompletionRequest) -> Result<Value, ProviderError> {
        let (row, model, limit, max_out, images) =
            self.resolve_model(&req.model, req.max_output_tokens);
        (req.model, req.max_output_tokens) = (model, max_out);
        let mut body = match self
            .apply_compat(&req.model, &mut req.headers, row)
            .as_ref()
        {
            Some(c) => self.protocol.encode_with_compat(req, limit, images, c)?,
            None => self.protocol.encode_for_model(req, limit, images)?,
        };
        self.protocol.post_encode(
            &mut body,
            &mut req.headers,
            row.and_then(|r| r.metadata.prompt_cache)
                .unwrap_or(self.prompt_caching),
        );
        Ok(body)
    }

    fn prepare_bytes(
        &self,
        req: &mut CompletionRequest,
        cache: Option<&mut RequestBodyCache>,
    ) -> Result<PreparedRequest, ProviderError> {
        let served = self
            .served_model_name(&req.model)
            .map_or_else(|| req.model.clone(), ModelRef::new);
        if let Some((_, _, hit)) = cache.as_ref().and_then(|c| {
            c.prepared.iter().find(|(r, h, p)| {
                Arc::ptr_eq(r, &self.identity)
                    && p.model == served
                    && p.reasoning == req.reasoning
                    && *h == req.headers
            })
        }) {
            return Ok(hit.clone());
        }
        let extra = cache.as_ref().map(|_| req.headers.clone());
        let body = Bytes::from(
            serde_json::to_vec(&self.encode_req(req)?)
                .map_err(|e| ProviderError::Http(e.to_string()))?,
        );
        let prepared = PreparedRequest {
            model: req.model.clone(),
            reasoning: req.reasoning,
            headers: std::mem::take(&mut req.headers),
            body,
        };
        if let (Some(c), Some(h)) = (cache, extra) {
            c.prepared
                .push((Arc::clone(&self.identity), h, prepared.clone()));
        }
        Ok(prepared)
    }

    fn resolve_model(
        &self,
        model: &ModelRef,
        max_out: Option<u32>,
    ) -> (
        Option<&RouteModel>,
        ModelRef,
        Option<u32>,
        Option<u32>,
        bool,
    ) {
        let served = self.served_model_name(model);
        let row = served.and_then(|id| self.models.get(id));
        let caps = row.map(|r| self.caps_for_model(Some(r)));
        let limit = caps.as_ref().map(|c| c.max_output).filter(|n| *n > 0);
        let capped = limit.map_or(max_out, |l| Some(max_out.map_or(l, |m| m.min(l))));
        let images = caps.is_some_and(|c| self.sends_tool_images(&c));
        (
            row,
            served.map_or_else(|| model.clone(), ModelRef::new),
            limit,
            capped,
            images,
        )
    }

    fn apply_compat(
        &self,
        model: &ModelRef,
        headers: &mut BTreeMap<String, String>,
        row: Option<&RouteModel>,
    ) -> Option<ModelCompat> {
        let row = row?;
        let reg = crate::provider::registry::embedded_registry();
        let mut compat = reg
            .get(self.protocol.kind(), model.as_str())
            .or_else(|| reg.get("deepseek", model.as_str()))
            .map_or_else(ModelCompat::default, |m| m.compat.clone());
        compat.overlay(&row.metadata.compat);
        let orig = std::mem::take(headers);
        *headers = compat.headers.clone();
        headers.extend(orig);
        Some(compat)
    }

    fn caps_for_model(&self, row: Option<&RouteModel>) -> Capabilities {
        let mut c = self.caps.clone();
        if let Some(r) = row {
            if let Some(l) = &r.limit {
                if l.context > 0 {
                    c.max_context = l.context;
                }
                c.max_output = l.output;
            }
            c.cost = r.metadata.cost;
            c.modalities_input.clone_from(&r.metadata.modalities_input);
            c.modalities_output
                .clone_from(&r.metadata.modalities_output);
            if let Some(t) = r.metadata.tools {
                c.streaming_tool_calls = t;
            }
            if let Some(pc) = r.metadata.prompt_cache {
                c.prompt_caching = pc;
            }
            if let Some(img) = r.image_input {
                c.image_input = Some(img);
            }
        }
        if self.has_reasoning_variants || row.is_some_and(|r| r.reasoning_default.is_some()) {
            c.reasoning_request = true;
        }
        c
    }

    fn served_model_name<'a>(&'a self, model: &'a ModelRef) -> Option<&'a str> {
        let base = match model.as_str().rsplit_once('#') {
            Some((h, v)) if !v.is_empty() => h,
            _ => model.as_str(),
        };
        if self.models.get(base).is_some_and(|r| r.served) {
            return Some(base);
        }
        base.split_once('/').and_then(|(p, m)| {
            (p == self.id && self.models.get(m).is_some_and(|r| r.served)).then_some(m)
        })
    }

    pub async fn stream_batches(
        &self,
        mut req: CompletionRequest,
        s: SessionId,
        m: MessageId,
    ) -> Result<BatchEventStream, ProviderError> {
        if self.host_codec.is_some() {
            let (model, r) = (req.model.clone(), req.reasoning);
            return self
                .stream_view(CompletionRequestView::new(&mut req, &model, r), s, m)
                .await;
        }
        let account_selector = req.account_selector.clone();
        let skip_transient_retry = req.skip_transient_retry;
        let p = self.prepare_bytes(&mut req, None)?;
        self.open_encoded(p, account_selector.as_deref(), skip_transient_retry, s, m)
            .await
    }

    pub async fn stream_view(
        &self,
        view: CompletionRequestView<'_>,
        s: SessionId,
        m: MessageId,
    ) -> Result<BatchEventStream, ProviderError> {
        if let Some(codec) = &self.host_codec {
            let (req, model, r, cache, account_selector, skip_transient_retry) =
                view.into_host_parts();
            return self
                .open_host_encoded(
                    codec.as_ref(),
                    req,
                    model,
                    r,
                    cache,
                    account_selector.as_deref(),
                    skip_transient_retry,
                    s,
                    m,
                )
                .await;
        }
        let account_selector = view.account_selector().map(str::to_owned);
        let skip_transient_retry = view.skip_transient_retry();
        let p = view.encode(|r, c| self.prepare_bytes(r, c))?;
        self.open_encoded(p, account_selector.as_deref(), skip_transient_retry, s, m)
            .await
    }

    fn effective_base_url<'a>(&'a self, resolved: &'a ResolvedAccount) -> &'a str {
        resolved
            .base_url_override
            .as_deref()
            .unwrap_or(&self.base_url)
    }

    async fn open_encoded(
        &self,
        p: PreparedRequest,
        account_selector: Option<&str>,
        skip_transient_retry: bool,
        s: SessionId,
        m: MessageId,
    ) -> Result<BatchEventStream, ProviderError> {
        let resolved = self.resolve_account(account_selector).await?;
        let base_url = self.effective_base_url(&resolved).to_owned();
        let endpoint = self.protocol.endpoint_url(&base_url, p.model.as_str());
        let (resp, slot) = self
            .send_request(
                &endpoint,
                HttpBody::Bytes(&p.body),
                &p.headers,
                Some(p.model.as_str()),
                self.retry.max_attempts,
                skip_transient_retry,
                &resolved,
            )
            .await?;
        Ok(start_decoder(
            resp,
            slot,
            ReadDecoder::Legacy(self.protocol.decoder(s, m, p.reasoning)),
            self.stream_idle_timeout,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_host_encoded(
        &self,
        codec: &dyn HostProtocol,
        req: &CompletionRequest,
        model: &ModelRef,
        reasoning: Option<ReasoningEffort>,
        cache: Option<&mut RequestBodyCache>,
        account_selector: Option<&str>,
        skip_transient_retry: bool,
        s: SessionId,
        m: MessageId,
    ) -> Result<BatchEventStream, ProviderError> {
        let (row, served_model, output_limit, max_output_tokens, images) =
            self.resolve_model(model, req.max_output_tokens);
        let mut headers = req.headers.clone();
        let mut compat = self
            .apply_compat(&served_model, &mut headers, row)
            .unwrap_or_default();
        compat.headers.clear();
        let resolved = self.resolve_account(account_selector).await?;
        let base_url = self.effective_base_url(&resolved).to_owned();
        let authority = Authority::new(
            Purpose::Completion,
            resolved.credential.as_ref(),
            resolved.session_headers,
        );
        let (mut temp, tool_rev);
        let entry = if let Some(c) = cache {
            tool_rev = c.tool_revision;
            let idx = c
                .host_encoders
                .iter()
                .position(|e| {
                    Arc::ptr_eq(&e.route, &self.identity)
                        && e.account_key == resolved.account_key
                        && e.base_url == base_url
                })
                .unwrap_or_else(|| {
                    c.host_encoders.push(HostEncoderCache {
                        route: self.identity.clone(),
                        account_key: resolved.account_key.clone(),
                        base_url: base_url.clone(),
                        encoder: codec.encoder(),
                        unchanged: 0,
                        prepared: None,
                    });
                    c.host_encoders.len() - 1
                });
            &mut c.host_encoders[idx]
        } else {
            tool_rev = None;
            temp = HostEncoderCache {
                route: self.identity.clone(),
                account_key: resolved.account_key.clone(),
                base_url: base_url.clone(),
                encoder: codec.encoder(),
                unchanged: 0,
                prepared: None,
            };
            &mut temp
        };
        let encoded = if let Some((cm, cr, hb, acc, gp, enc)) = &entry.prepared
            && *cm == served_model
            && *cr == reasoning
            && *hb == authority.has_bearer
            && acc.as_deref() == authority.account_id
            && *gp == authority.gateway_partition
        {
            enc.clone()
        } else {
            let enc = Arc::new(
                entry
                    .encoder
                    .encode(EncodeInput {
                        base_url: &base_url,
                        model: &served_model,
                        session: Some(s),
                        authority,
                        messages: &req.messages,
                        system: req.system.as_deref(),
                        tools: &req.tools,
                        output_limit,
                        max_output_tokens,
                        temperature: req.temperature,
                        reasoning,
                        images,
                        prompt_cache: row
                            .and_then(|r| r.metadata.prompt_cache)
                            .unwrap_or(self.prompt_caching),
                        compat: &compat,
                        unchanged_messages: entry.unchanged,
                        tool_revision: tool_rev,
                    })
                    .await?,
            );
            entry.unchanged = req.messages.len();
            entry.prepared = Some((
                served_model.clone(),
                reasoning,
                authority.has_bearer,
                authority.account_id.map(str::to_owned),
                authority.gateway_partition,
                enc.clone(),
            ));
            enc
        };
        let (resp, slot) = self
            .send_request(
                &encoded.url,
                HttpBody::Host {
                    encoded: &encoded,
                    base_url: &base_url,
                    authority,
                },
                &headers,
                Some(served_model.as_str()),
                self.retry.max_attempts,
                skip_transient_retry,
                &resolved,
            )
            .await?;
        Ok(start_decoder(
            resp,
            slot,
            ReadDecoder::Host(codec.decoder(s, m, reasoning).await?),
            self.stream_idle_timeout,
        ))
    }

    async fn resolve_account(
        &self,
        selector: Option<&str>,
    ) -> Result<ResolvedAccount, ProviderError> {
        if let Some(r) = &self.account_resolver {
            return r(selector.map(str::to_owned)).await;
        }
        let (credential, session_headers) = self.active_credential().await?;
        Ok(ResolvedAccount {
            account_key: selector.unwrap_or("default").to_owned(),
            credential,
            session_headers,
            base_url_override: None,
            extra_headers: BTreeMap::new(),
        })
    }

    async fn active_credential(&self) -> Result<(Option<RouteCredential>, bool), ProviderError> {
        if let Some(r) = &self.credential_resolver {
            return r().await;
        }
        let cred = if let Some(r) = &self.bearer_resolver {
            let token = r().await?;
            (!token.expose_secret().is_empty()).then(|| RouteCredential {
                token,
                account_id: self.credential.as_ref().and_then(|c| c.account_id.clone()),
                oauth_type: self.credential.as_ref().and_then(|c| c.oauth_type.clone()),
            })
        } else {
            self.credential.clone()
        };
        Ok((cred, self.session_headers))
    }

    fn build_request_headers(
        &self,
        resolved: &ResolvedAccount,
        extra: &BTreeMap<String, String>,
        model: Option<&str>,
    ) -> Result<(HeaderMap, Option<SecretString>), ProviderError> {
        let mut headers = HeaderMap::new();
        let proto = if resolved.session_headers {
            self.protocol.auth_headers(
                resolved.credential.as_ref(),
                RequestPurpose::Completion,
                model,
            )
        } else {
            self.protocol.gateway_auth_headers(
                resolved.credential.as_ref(),
                RequestPurpose::Completion,
                model,
            )
        };
        insert_headers(&mut headers, proto)?;
        let mut refresh = resolved.credential.as_ref().map(|c| c.token.clone());
        for (k, v) in resolved.extra_headers.iter().chain(extra.iter()) {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|_| ProviderError::Http("invalid request header name".into()))?;
            if name == AUTHORIZATION {
                refresh = None;
            }
            headers.insert(name, header_value(v, true, "invalid request header value")?);
        }
        Ok((headers, refresh))
    }

    async fn request_slot(&self) -> Result<(&ClientShard, RequestSlot), ProviderError> {
        let (route, process) = timeout(self.response_header_timeout, async {
            (
                self.route_slots
                    .clone()
                    .acquire_owned()
                    .await
                    .unwrap_or_else(|_| unreachable!()),
                UPSTREAM_REQUESTS
                    .acquire()
                    .await
                    .unwrap_or_else(|_| unreachable!()),
            )
        })
        .await
        .map_err(|_| {
            ProviderError::Transport(format!(
                "upstream HTTP slot wait exceeded {:#?}",
                self.response_header_timeout
            ))
        })?;
        let _guard = self.assign_shard.lock().unwrap_or_else(|e| e.into_inner());
        let shard = self
            .clients
            .iter()
            .rev()
            .max_by_key(|s| s.slots.available_permits())
            .unwrap_or_else(|| unreachable!());
        Ok((
            shard,
            RequestSlot {
                _shard: shard
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .unwrap_or_else(|_| unreachable!()),
                _route: route,
                _process: process,
            },
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_request(
        &self,
        url: &str,
        body: HttpBody<'_>,
        extra: &BTreeMap<String, String>,
        model: Option<&str>,
        max_attempts: usize,
        skip_transient_retry: bool,
        pinned: &ResolvedAccount,
    ) -> Result<(reqwest::Response, RequestSlot), ProviderError> {
        let (shard, slot) = self.request_slot().await?;
        let client = shard
            .client
            .get_or_init(|| {
                crate::provider::apply_proxy(
                    ClientShard::builder_for_url(url),
                    self.proxy.as_deref(),
                )?
                .use_preconfigured_tls(shared_tls()?.clone())
                .build()
                .map_err(|e| e.to_string())
            })
            .as_ref()
            .map_err(|e| ProviderError::Http(e.clone()))?;
        let max_attempts = max_attempts.max(1);
        let max_transient = if skip_transient_retry {
            1
        } else {
            max_attempts
        };
        let pinned_base_url = self.effective_base_url(pinned).to_owned();
        let mut current = pinned.clone();
        let (started, mut auth_recovered) = (Instant::now(), false);
        let mut attempt = 0usize;
        loop {
            let (mut headers, attempted) = match body {
                HttpBody::Bytes(_) => self.build_request_headers(&current, extra, model)?,
                HttpBody::Host {
                    encoded,
                    base_url,
                    authority,
                } => {
                    let cred = current.credential.as_ref();
                    let mut merged_extra = current.extra_headers.clone();
                    merged_extra.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
                    let att = (!encoded.bindings.is_empty()
                        && !merged_extra
                            .keys()
                            .any(|k| k.eq_ignore_ascii_case("authorization")))
                    .then(|| cred.map(|c| c.token.clone()))
                    .flatten();
                    (
                        encoded.header_map(
                            base_url,
                            cred,
                            !authority.gateway_partition,
                            &merged_extra,
                        )?,
                        att,
                    )
                }
            };
            let req_body = match body {
                HttpBody::Bytes(b) => reqwest::Body::from(b.clone()),
                HttpBody::Host { encoded, .. } => {
                    headers.insert(CONTENT_LENGTH, HeaderValue::from(encoded.content_length()));
                    encoded.body()
                }
            };
            let error = match timeout(
                self.response_header_timeout,
                client
                    .post(url)
                    .header(CONTENT_TYPE, "application/json")
                    .headers(headers)
                    .body(req_body)
                    .send(),
            )
            .await
            {
                Ok(Ok(r)) if r.status().is_success() => return Ok((r, slot)),
                Ok(Ok(r)) => {
                    // Never re-resolve an absent selector against a changed active slot;
                    // refresh only the pinned account slot.
                    let can_refresh = if self.account_resolver.is_some() {
                        self.account_refresher.is_some() && pinned.account_key != "default"
                    } else {
                        self.account_refresher.is_some() || self.auth_refresher.is_some()
                    };
                    if !auth_recovered
                        && matches!(r.status().as_u16(), 401 | 403)
                        && (attempt + 1 < max_attempts || skip_transient_retry)
                        && can_refresh
                    {
                        let original = response_error(r).await;
                        if let Some(stale) = attempted {
                            let pinned_sel = self
                                .account_resolver
                                .is_some()
                                .then_some(pinned.account_key.as_str());
                            let refresh_res = if let Some(refresher) = &self.account_refresher {
                                refresher(pinned_sel.map(str::to_owned), stale.clone()).await
                            } else if let Some(refresher) = &self.auth_refresher {
                                refresher(stale.clone()).await
                            } else {
                                Ok(())
                            };
                            match refresh_res {
                                Ok(()) => {
                                    let refreshed = self.resolve_account(pinned_sel).await?;
                                    if refreshed.account_key != pinned.account_key
                                        || self.effective_base_url(&refreshed) != pinned_base_url
                                        || refreshed.extra_headers != pinned.extra_headers
                                        || refreshed.session_headers != pinned.session_headers
                                    {
                                        return Err(ProviderError::Http(
                                            "pinned account binding changed during auth refresh"
                                                .into(),
                                        ));
                                    }
                                    if let HttpBody::Host { authority, .. } = body
                                        && Authority::new(
                                            authority.purpose,
                                            refreshed.credential.as_ref(),
                                            refreshed.session_headers,
                                        ) != authority
                                    {
                                        return Err(ProviderError::Http(
                                            "route credential scope changed during retry".into(),
                                        ));
                                    }
                                    if refreshed.credential.as_ref().map(RouteCredential::token)
                                        != Some(stale.expose_secret().as_str())
                                    {
                                        current = refreshed;
                                        auth_recovered = true;
                                        continue;
                                    }
                                }
                                Err(e @ ProviderError::AuthExpired { .. }) => return Err(e),
                                Err(_) => {}
                            }
                        }
                        return Err(original);
                    }
                    response_error(r).await
                }
                Ok(Err(e)) => ProviderError::Transport(e.to_string()),
                Err(_) => ProviderError::Transport(format!(
                    "no response headers within {:#?}",
                    self.response_header_timeout
                )),
            };
            if attempt + 1 >= max_transient || !error.is_retryable_before_stream() {
                if attempt > 0 && error.is_retryable_before_stream() {
                    let d = format!(
                        "after {} attempts over {:.1}s",
                        attempt + 1,
                        started.elapsed().as_secs_f64()
                    );
                    return Err(match error {
                        ProviderError::HttpStatus {
                            status,
                            message,
                            retry_after,
                        } => ProviderError::HttpStatus {
                            status,
                            message: format!("{d}: {message}"),
                            retry_after,
                        },
                        ProviderError::Transport(m) => {
                            ProviderError::Transport(format!("{d}: {m}"))
                        }
                        other => other,
                    });
                }
                return Err(error);
            }
            sleep(retry_delay(&error, attempt, &self.retry)).await;
            attempt += 1;
        }
    }
}

pub(crate) fn shared_tls() -> Result<&'static rustls::ClientConfig, String> {
    static TLS: OnceLock<Result<rustls::ClientConfig, String>> = OnceLock::new();
    TLS.get_or_init(|| {
        let (native, mut roots) = (
            rustls_native_certs::load_native_certs(),
            rustls::RootCertStore::empty(),
        );
        let (valid, invalid) = roots.add_parsable_certificates(native.certs);
        if valid == 0 && invalid > 0 {
            return Err(format!(
                "zero valid certificates found in native root store: {:?}",
                native.errors
            ));
        }
        let p = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
        let mut tls = rustls::ClientConfig::builder_with_provider(p)
            .with_protocol_versions(rustls::ALL_VERSIONS)
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(tls)
    })
    .as_ref()
    .map_err(Clone::clone)
}

pub fn insert_headers(
    headers: &mut HeaderMap,
    extra: Vec<RequestHeader>,
) -> Result<(), ProviderError> {
    for h in extra {
        headers.insert(
            HeaderName::from_bytes(h.name.as_bytes())
                .map_err(|_| ProviderError::Http("invalid auth header name".into()))?,
            header_value(&h.value, h.sensitive, "invalid auth header value")?,
        );
    }
    Ok(())
}

fn header_value(value: &str, sensitive: bool, error: &str) -> Result<HeaderValue, ProviderError> {
    let mut h = HeaderValue::from_str(value).map_err(|_| ProviderError::Http(error.to_owned()))?;
    h.set_sensitive(sensitive);
    Ok(h)
}

pub(crate) fn retry_delay(error: &ProviderError, attempt: usize, retry: &RetryConfig) -> Duration {
    if let Some(d) = error.retry_after() {
        return d.min(MAX_RETRY_AFTER).min(retry.backoff_max);
    }
    let exp = u32::try_from(attempt).unwrap_or(u32::MAX).min(8);
    let base = retry
        .backoff_base
        .saturating_mul(2_u32.saturating_pow(exp))
        .min(retry.backoff_max);
    base.saturating_mul(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(100, |e| 75 + e.subsec_nanos() % 51),
    ) / 100
}

async fn response_error(resp: reqwest::Response) -> ProviderError {
    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.trim()
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    httpdate::parse_http_date(v)
                        .ok()
                        .map(|t| t.duration_since(SystemTime::now()).unwrap_or_default())
                })
                .map(|d| d.min(MAX_PARSED_RETRY_AFTER))
        });
    let text = timeout(Duration::from_secs(2), resp.text())
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    ProviderError::HttpStatus {
        status,
        message: text.chars().take(500).collect(),
        retry_after,
    }
}

#[async_trait]
impl Provider for HttpProvider {
    fn id(&self) -> &str {
        &self.id
    }
    fn capabilities(&self, m: &ModelRef) -> Option<Capabilities> {
        Some(self.caps_for_model(self.models.get(self.served_model_name(m)?)))
    }
    fn sends_tool_images(&self, c: &Capabilities) -> bool {
        self.protocol.supports_tool_images() && c.image_input != Some(false)
    }
    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        self.protocol.reasoning_replay_policy()
    }
    fn reasoning_default(&self, m: &ModelRef) -> Option<ReasoningEffort> {
        self.models
            .get(self.served_model_name(m)?)?
            .reasoning_default
    }

    fn supports_reasoning_effort(&self, m: &ModelRef, e: ReasoningEffort) -> Option<bool> {
        let s = self.served_model_name(m)?;
        if e == ReasoningEffort::Off {
            return Some(true);
        }
        if !self.caps.reasoning_request {
            return Some(false);
        }
        let ok = |v: &str| ReasoningEffort::parse(v) == Some(e);
        Some(
            self.models
                .get(s)
                .and_then(|r| r.reasoning_variants.as_ref())
                .map_or_else(
                    || {
                        self.protocol
                            .reasoning_variant_labels()
                            .iter()
                            .any(|v| ok(v))
                    },
                    |vs| vs.iter().any(|v| ok(v)),
                ),
        )
    }

    fn catalog(&self) -> Vec<ProviderModel> {
        let def: Vec<String> = if self.caps.reasoning_request {
            self.protocol
                .reasoning_variant_labels()
                .iter()
                .map(|s| (*s).into())
                .collect()
        } else {
            Vec::new()
        };
        let mut rows: Vec<_> = self.models.iter().filter(|(_, r)| r.served).collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        rows.into_iter()
            .map(|(id, r)| {
                let mut capabilities = self.caps_for_model(Some(r));
                capabilities.max_context = r.limit.as_ref().map_or(0, |l| l.context);
                ProviderModel {
                    provider_id: self.id.clone(),
                    model_id: id.clone(),
                    capabilities,
                    reasoning_variants: r.reasoning_variants.clone().unwrap_or_else(|| def.clone()),
                    reasoning_default: r.reasoning_default,
                    reasoning: r.reasoning_declared,
                    display_name: r.display_name.clone(),
                    source: r.source.unwrap_or(self.catalog_source),
                }
            })
            .collect()
    }

    fn account_candidates(&self) -> Vec<ProviderAccountCandidate> {
        self.account_lister.as_ref().map_or_else(Vec::new, |f| f())
    }

    async fn stream(
        &self,
        req: CompletionRequest,
        s: SessionId,
        m: MessageId,
    ) -> Result<EventStream, ProviderError> {
        self.stream_batches(req, s, m)
            .await
            .map(crate::provider::router::flatten_batches)
    }

    async fn compact_responses(
        &self,
        model: &ModelRef,
        messages: &[Message],
        system: Option<&str>,
    ) -> Result<Option<CompactedWindow>, ProviderError> {
        let images = self
            .capabilities(model)
            .is_some_and(|c| self.sends_tool_images(&c));
        let model_id = self.served_model_name(model).unwrap_or(model.as_str());
        let (resp, slot) = if let Some(codec) = &self.host_codec {
            let (mref, resolved) = (ModelRef::new(model_id), self.resolve_account(None).await?);
            let base_url = self.effective_base_url(&resolved).to_owned();
            let authority = Authority::new(
                Purpose::Compaction,
                resolved.credential.as_ref(),
                resolved.session_headers,
            );
            let Some(encoded) = codec
                .compact_request(EncodeInput {
                    base_url: &base_url,
                    model: &mref,
                    session: None,
                    authority,
                    system,
                    messages,
                    tools: &[],
                    output_limit: None,
                    max_output_tokens: None,
                    reasoning: None,
                    temperature: None,
                    images,
                    prompt_cache: false,
                    compat: &ModelCompat::default(),
                    unchanged_messages: 0,
                    tool_revision: None,
                })
                .await?
            else {
                return Ok(None);
            };
            self.send_request(
                &encoded.url,
                HttpBody::Host {
                    encoded: &encoded,
                    base_url: &base_url,
                    authority,
                },
                &BTreeMap::new(),
                Some(model_id),
                1,
                false,
                &resolved,
            )
            .await?
        } else {
            let Some(wire) = self.protocol.compaction() else {
                return Ok(None);
            };
            let resolved = self.resolve_account(None).await?;
            let base_url = self.effective_base_url(&resolved).to_owned();
            let body = Bytes::from(
                serde_json::to_vec(&wire.encode(messages, system, model_id, images)?)
                    .map_err(|e| ProviderError::Http(e.to_string()))?,
            );
            self.send_request(
                &wire.endpoint(&base_url),
                HttpBody::Bytes(&body),
                &BTreeMap::new(),
                Some(model_id),
                1,
                false,
                &resolved,
            )
            .await?
        };
        let (mut bytes, mut chunks) = (Vec::new(), resp.bytes_stream());
        while let Some(chunk) = timeout(self.stream_idle_timeout, chunks.next())
            .await
            .map_err(|_| {
                ProviderError::Transport(format!(
                    "stalled compaction body: no read within {:#?}",
                    self.stream_idle_timeout
                ))
            })?
        {
            let chunk = chunk.map_err(|e| ProviderError::Http(e.to_string()))?;
            if bytes.len() + chunk.len() > MAX_COMPACT_BYTES {
                return Err(ProviderError::Http(format!(
                    "compaction body exceeds {MAX_COMPACT_BYTES} bytes"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        drop(slot);
        let items = match &self.host_codec {
            Some(c) => c.compact_reply(bytes).await?,
            None => self
                .protocol
                .compaction()
                .ok_or_else(|| ProviderError::Http("missing compaction wire".into()))?
                .parse(
                    &serde_json::from_slice(&bytes)
                        .map_err(|e| ProviderError::Http(e.to_string()))?,
                )?,
        };
        Ok(Some(CompactedWindow { items }))
    }
}

pub mod host_codec {
    use super::{ProviderError, ReasoningEffort, RouteCredential, header_value};
    use crate::provider::{
        AuthPresence, CatalogFailure, DiscoveredModel, ModelCompat, ProviderDiscoveryOutcome,
        catalog_discovery::{discovery_client, fetch_page, run_paginated},
    };
    use bytes::Bytes;
    use futures::future::BoxFuture;
    use hya_native_v3_wire::domain::{Event, Message, MessageId, ModelRef, SessionId, ToolSchema};
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    use std::collections::BTreeMap;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Purpose {
        Completion,
        Compaction,
        Catalog,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub struct Authority<'a> {
        pub purpose: Purpose,
        pub has_bearer: bool,
        pub account_id: Option<&'a str>,
        pub gateway_partition: bool,
    }
    pub struct Encoded {
        pub url: String,
        pub slices: Vec<Bytes>,
        pub headers: Vec<(String, Vec<u8>)>,
        pub bindings: Vec<(String, String)>,
    }
    pub struct EncodeInput<'a> {
        pub base_url: &'a str,
        pub model: &'a ModelRef,
        pub session: Option<SessionId>,
        pub authority: Authority<'a>,
        pub messages: &'a [Message],
        pub system: Option<&'a str>,
        pub tools: &'a [ToolSchema],
        pub output_limit: Option<u32>,
        pub max_output_tokens: Option<u32>,
        pub temperature: Option<f32>,
        pub reasoning: Option<ReasoningEffort>,
        pub images: bool,
        pub prompt_cache: bool,
        pub compat: &'a ModelCompat,
        pub unchanged_messages: usize,
        pub tool_revision: Option<u64>,
    }
    #[derive(Default)]
    pub struct SseRead {
        pub data: Vec<u8>,
        pub frames: Vec<std::ops::Range<usize>>,
    }

    pub type CatalogPage = (Vec<DiscoveredModel>, Option<String>);

    impl<'a> Authority<'a> {
        pub(super) fn new(purpose: Purpose, cred: Option<&'a RouteCredential>, sh: bool) -> Self {
            Self {
                purpose,
                has_bearer: cred.is_some(),
                account_id: cred.filter(|_| sh).and_then(|c| c.account_id.as_deref()),
                gateway_partition: !sh,
            }
        }
    }

    impl Encoded {
        pub(super) fn body(&self) -> reqwest::Body {
            reqwest::Body::wrap_stream(futures::stream::iter(
                self.slices.clone().into_iter().map(Ok::<_, std::io::Error>),
            ))
        }

        pub(super) fn content_length(&self) -> usize {
            self.slices.iter().map(Bytes::len).sum()
        }

        pub(super) fn header_map(
            &self,
            base: &str,
            cred: Option<&RouteCredential>,
            sh: bool,
            extra: &BTreeMap<String, String>,
        ) -> Result<HeaderMap, ProviderError> {
            checked_url(base, &self.url)?;
            let mut headers = HeaderMap::new();
            let allowed = |n: &str| {
                sh || !matches!(n, "chatgpt-account-id" | "originator" | "session_id")
                    && !n.starts_with("x-xai-")
                    && !n.starts_with("x-grok-")
            };
            for (name, val) in &self.headers {
                let n = codec_header_name(name)?;
                if allowed(n.as_str()) {
                    headers.insert(
                        n,
                        HeaderValue::from_bytes(val).map_err(|_| {
                            ProviderError::Http("invalid codec header value".into())
                        })?,
                    );
                }
            }
            for (name, prefix) in &self.bindings {
                let n = codec_header_name(name)?;
                if allowed(n.as_str())
                    && let Some(c) = cred
                {
                    headers.insert(
                        n,
                        header_value(
                            &format!("{prefix}{}", c.token()),
                            true,
                            "invalid codec auth header value",
                        )?,
                    );
                }
            }
            for (name, val) in extra {
                headers.insert(
                    HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| ProviderError::Http("invalid request header name".into()))?,
                    header_value(val, true, "invalid request header value")?,
                );
            }
            Ok(headers)
        }
    }

    fn codec_header_name(name: &str) -> Result<HeaderName, ProviderError> {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| ProviderError::Http("invalid codec header name".into()))?;
        if matches!(
            name.as_str(),
            "host" | "connection" | "transfer-encoding" | "content-length" | "proxy-authorization"
        ) {
            return Err(ProviderError::Http(format!(
                "codec cannot set transport header {name}"
            )));
        }
        Ok(name)
    }

    fn checked_url(base: &str, url: &str) -> Result<reqwest::Url, ProviderError> {
        let err =
            || ProviderError::Http("codec URL is outside the configured upstream origin".into());
        let (base, url) = (
            reqwest::Url::parse(base).map_err(|_| err())?,
            reqwest::Url::parse(url).map_err(|_| err())?,
        );
        if !matches!(url.scheme(), "https" | "http")
            || url.origin() != base.origin()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(err());
        }
        Ok(url)
    }

    pub trait HostEncoder: Send + Sync {
        fn encode<'a>(
            &'a mut self,
            input: EncodeInput<'a>,
        ) -> BoxFuture<'a, Result<Encoded, ProviderError>>;
    }

    pub trait HostDecoder: Send {
        fn read<'a>(
            &'a mut self,
            read: SseRead,
            eof: bool,
            events: &'a mut Vec<Event>,
        ) -> BoxFuture<'a, Result<(), ProviderError>>;
    }

    pub trait HostProtocol: Send + Sync {
        fn reasoning_variant_labels(&self) -> &[String];
        fn encoder(&self) -> Box<dyn HostEncoder>;
        fn decoder<'a>(
            &'a self,
            session: SessionId,
            message: MessageId,
            reasoning: Option<ReasoningEffort>,
        ) -> BoxFuture<'a, Result<Box<dyn HostDecoder>, ProviderError>>;
        fn compact_request<'a>(
            &'a self,
            input: EncodeInput<'a>,
        ) -> BoxFuture<'a, Result<Option<Encoded>, ProviderError>>;
        fn compact_reply<'a>(
            &'a self,
            payload: Vec<u8>,
        ) -> BoxFuture<'a, Result<Vec<serde_json::Value>, ProviderError>>;
        fn catalog_request<'a>(
            &'a self,
            base_url: &'a str,
            endpoint: Option<&'a str>,
            cursor: Option<&'a str>,
            authority: Authority<'a>,
        ) -> BoxFuture<'a, Result<Encoded, ProviderError>>;
        fn catalog_parse<'a>(
            &'a self,
            payload: Vec<u8>,
        ) -> BoxFuture<'a, Result<CatalogPage, ProviderError>>;
    }

    pub async fn probe_request(
        codec: &dyn HostProtocol,
        base: &str,
        cred: Option<&RouteCredential>,
        extra: &BTreeMap<String, String>,
    ) -> Result<(reqwest::Url, HeaderMap), ProviderError> {
        let authority = Authority::new(Purpose::Catalog, cred, true);
        let req = codec.catalog_request(base, None, None, authority).await?;
        let mut headers = req.header_map(base, cred, true, extra)?;
        headers
            .entry(HeaderName::from_static("accept"))
            .or_insert(HeaderValue::from_static("application/json"));
        let url = checked_url(base, &req.url)?;
        Ok((url, headers))
    }

    pub async fn discover(
        codec: &dyn HostProtocol,
        base: &str,
        cred: Option<RouteCredential>,
        extra: &BTreeMap<String, String>,
        proxy: Option<&str>,
    ) -> ProviderDiscoveryOutcome {
        let auth = if cred.is_some() {
            AuthPresence::Credentialed
        } else {
            AuthPresence::Unauthenticated
        };
        let authority = Authority::new(Purpose::Catalog, cred.as_ref(), true);
        let client = match discovery_client(base, proxy) {
            Ok(c) => c,
            Err(error) => return ProviderDiscoveryOutcome::Failed { error },
        };
        let client = &client;
        run_paginated(auth, None::<String>, |mut ep, cursor| {
            let cred = cred.as_ref();
            async move {
                let req = codec
                    .catalog_request(base, ep.as_deref(), cursor.as_deref(), authority)
                    .await
                    .map_err(|_| CatalogFailure::Schema)?;
                let mut headers = req
                    .header_map(base, cred, true, extra)
                    .map_err(|_| CatalogFailure::UnsafeUrl)?;
                headers
                    .entry(HeaderName::from_static("accept"))
                    .or_insert(HeaderValue::from_static("application/json"));
                let url = checked_url(base, &req.url).map_err(|_| CatalogFailure::UnsafeUrl)?;
                ep.get_or_insert(req.url);
                let (page, next) = codec
                    .catalog_parse(fetch_page(client, url, &headers).await?)
                    .await
                    .map_err(|_| CatalogFailure::Decode)?;
                Ok((ep, page, next))
            }
        })
        .await
    }
}

struct Queued {
    item: Result<Vec<Event>, ProviderError>,
    _bytes: OwnedSemaphorePermit,
}

enum ReadDecoder {
    Legacy(Box<dyn Decoder>),
    Host(Box<dyn HostDecoder>),
}

fn estimate_json_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(_) => 5,
        Value::Number(_) => 16,
        Value::String(s) => s.len() + 2,
        Value::Array(items) => 2 + items.iter().map(estimate_json_bytes).sum::<usize>(),
        Value::Object(map) => {
            2 + map
                .iter()
                .map(|(k, v)| k.len() + 4 + estimate_json_bytes(v))
                .sum::<usize>()
        }
    }
}

fn estimate_event_bytes(ev: &Event) -> usize {
    match ev {
        Event::TextDelta { delta, .. } | Event::ReasoningDelta { delta, .. } => delta.len() + 64,
        Event::ToolInputDelta { name, delta, .. } => name.as_str().len() + delta.len() + 64,
        Event::TextReplace { text, .. } | Event::ReasoningReplace { text, .. } => text.len() + 64,
        Event::ReasoningStart { reason, .. } => reason.as_deref().map_or(0, str::len) + 64,
        Event::ReasoningEnd { provider_data, .. } => {
            provider_data.as_ref().map_or(0, estimate_json_bytes) + 64
        }
        Event::ToolInputStart { name, .. } => name.as_str().len() + 64,
        Event::ToolCallRequested {
            name,
            input,
            provider_data,
            ..
        } => {
            name.as_str().len()
                + estimate_json_bytes(input)
                + provider_data.as_ref().map_or(0, estimate_json_bytes)
                + 64
        }
        Event::UsageRecorded { model, .. } => model.as_str().len() + 64,
        Event::Error { code, message, .. } => code.len() + message.len() + 64,
        _ => 64,
    }
}

#[derive(Default)]
struct Framing {
    pending: Vec<u8>,
    in_line: bool,
    skip_lf: bool,
    skip_lf_count: bool,
    comment: bool,
    bom: usize,
}

fn start_decoder(
    resp: reqwest::Response,
    slot: RequestSlot,
    decoder: ReadDecoder,
    idle: Duration,
) -> BatchEventStream {
    let json_content_type = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| {
            let media_type = media_type.trim();
            media_type.eq_ignore_ascii_case("application/json")
                || media_type.rsplit_once('+').is_some_and(|(base, suffix)| {
                    base.contains('/') && suffix.eq_ignore_ascii_case("json")
                })
        });
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let budget = Arc::new(Semaphore::new(MAX_STREAM_BYTES as usize));
        tokio::select! {
            biased;
            () = tx.closed() => {}
            () = pump_decoder(resp.bytes_stream(), decoder, &tx, idle, &budget, MAX_STREAM_BYTES, json_content_type) => {}
        }
        drop(slot);
    });
    Box::pin(UnboundedReceiverStream::new(rx).map(|q: Queued| q.item))
}

fn decode_frame(
    frame: &[u8],
    accept: &mut impl FnMut(&str) -> Result<(), ProviderError>,
) -> Result<(), ProviderError> {
    let frame =
        std::str::from_utf8(frame).map_err(|e| ProviderError::Http(format!("UTF8 error: {e}")))?;
    let mut data = frame.split(['\r', '\n']).filter_map(|l| {
        l.strip_prefix("data:")
            .map(|v| v.strip_prefix(' ').unwrap_or(v))
            .or_else(|| (l == "data").then_some(""))
    });
    let Some(first) = data.next() else {
        return Ok(());
    };
    let joined;
    let data = if let Some(second) = data.next() {
        joined = [first, second]
            .into_iter()
            .chain(data)
            .collect::<Vec<_>>()
            .join("\n");
        &joined
    } else {
        first
    };
    if data.contains("\"error\"")
        && let Some(err) = error_frame(data.as_bytes())
    {
        return Err(err);
    }
    accept(data)
}

fn error_frame(data: &[u8]) -> Option<ProviderError> {
    let val = serde_json::from_slice::<Value>(data).ok()?;
    let err = val
        .get("error")
        .filter(|e| e.is_object() || e.is_string())?;
    Some(classify_error_frame(
        err,
        &val,
        "provider returned an error",
    ))
}

impl Framing {
    fn frames(
        &mut self,
        mut read: &[u8],
        mut accept: impl FnMut(&str) -> Result<(), ProviderError>,
    ) -> Result<(), ProviderError> {
        while self.bom < UTF8_BOM.len() {
            let Some((&b, rest)) = read.split_first() else {
                return Ok(());
            };
            if b != UTF8_BOM[self.bom] {
                self.pending.extend_from_slice(&UTF8_BOM[..self.bom]);
                (self.in_line, self.bom) = (self.bom != 0, UTF8_BOM.len());
                break;
            }
            (self.bom, read) = (self.bom + 1, rest);
        }
        let (mut start, mut tail) = (0, read);
        while let Some(&first) = tail.first() {
            let (offset, skip_lf_count) = (
                read.len() - tail.len(),
                std::mem::take(&mut self.skip_lf_count),
            );
            if std::mem::take(&mut self.skip_lf) && first == b'\n' {
                tail = &tail[1..];
                if start == offset {
                    if skip_lf_count {
                        self.retain(b"\n")?;
                    }
                    start += 1;
                }
                continue;
            }
            if !self.in_line && first == b':' {
                self.retain(&read[start..offset])?;
                self.comment = true;
            }
            let Some(end) = tail.iter().position(|&b| matches!(b, b'\r' | b'\n')) else {
                self.in_line = true;
                break;
            };
            let (is_cr, index, was_comment) = (
                tail[end] == b'\r',
                offset + end,
                std::mem::take(&mut self.comment),
            );
            tail = &tail[end + 1..];
            if was_comment {
                start = index + 1;
            }
            if std::mem::take(&mut self.in_line) || end != 0 {
                (self.skip_lf, self.skip_lf_count) = (is_cr, is_cr && !was_comment);
                continue;
            }
            (self.skip_lf, self.skip_lf_count) = (is_cr, false);
            let piece = &read[start..index];
            if self.pending.is_empty() {
                check_stream_len(piece.len(), "SSE frame")?;
                decode_frame(piece, &mut accept)?;
            } else {
                self.retain(piece)?;
                decode_frame(&self.pending, &mut accept)?;
                self.pending.clear();
            }
            start = index + 1;
        }
        if !self.comment {
            self.retain(&read[start..])?;
        }
        Ok(())
    }

    fn retain(&mut self, bytes: &[u8]) -> Result<(), ProviderError> {
        retain_stream_bytes(&mut self.pending, bytes, "SSE frame")
    }
}

fn sniff_json(prefix: &[u8], read: &[u8]) -> Option<bool> {
    // A longer prefix already contains only whitespace and an optional BOM.
    let at_start = prefix.len() < UTF8_BOM.len();
    let prefix = if at_start { prefix } else { &[] };
    let mut bytes = prefix.iter().chain(read).copied().peekable();
    if at_start && bytes.peek() == UTF8_BOM.first() {
        for &expected in UTF8_BOM {
            if bytes.next()? != expected {
                return Some(false);
            }
        }
    }
    bytes
        .find(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        .map(|b| matches!(b, b'{' | b'['))
}

fn retain_stream_bytes(
    pending: &mut Vec<u8>,
    bytes: &[u8],
    kind: &str,
) -> Result<(), ProviderError> {
    let len = pending.len() + bytes.len();
    check_stream_len(len, kind)?;
    if len > pending.capacity() {
        let target = len
            .max(pending.capacity().saturating_mul(2))
            .min(MAX_STREAM_BYTES as usize);
        pending.reserve_exact(target - pending.len());
    }
    pending.extend_from_slice(bytes);
    Ok(())
}

fn check_stream_len(len: usize, kind: &str) -> Result<(), ProviderError> {
    if len > MAX_STREAM_BYTES as usize {
        return Err(ProviderError::Http(format!(
            "{kind} exceeds {MAX_STREAM_BYTES} bytes"
        )));
    }
    Ok(())
}

#[allow(
    clippy::expect_used,
    reason = "the stream owns the semaphore and never closes it"
)]
async fn enqueue(
    tx: &mpsc::UnboundedSender<Queued>,
    budget: &Arc<Semaphore>,
    max: u32,
    item: Result<Vec<Event>, ProviderError>,
) {
    let mut bytes = size_of::<Queued>();
    match &item {
        Ok(evs) => {
            bytes += evs.capacity() * size_of::<Event>();
            for ev in evs {
                bytes += estimate_event_bytes(ev);
            }
        }
        Err(e) => bytes += e.to_string().len(),
    }
    let permit = Arc::clone(budget)
        .acquire_many_owned(bytes.min(max as usize) as u32)
        .await
        .expect("stream budget is never closed");
    let _ = tx.send(Queued {
        item,
        _bytes: permit,
    });
}

#[allow(
    clippy::expect_used,
    reason = "the stream owns the semaphore and never closes it"
)]
async fn pump_decoder(
    mut reads: impl Stream<Item = reqwest::Result<impl AsRef<[u8]> + Send>> + Unpin,
    mut decoder: ReadDecoder,
    tx: &mpsc::UnboundedSender<Queued>,
    idle_timeout: Duration,
    budget: &Arc<Semaphore>,
    max_stream_bytes: u32,
    json_content_type: bool,
) {
    const MAX_HOST_COALESCE_BYTES: usize = 64 * 1024;
    let (mut framing, mut idle) = (Framing::default(), pin!(sleep(Duration::ZERO)));
    let mut is_json = (!json_content_type).then_some(false);
    let mut json_body = Vec::new();
    let min_permits = size_of::<Queued>().min(max_stream_bytes as usize) as u32;
    let res: Result<(), ProviderError> = async {
        loop {
            if budget.available_permits() < min_permits as usize {
                drop(
                    budget
                        .acquire_many(min_permits)
                        .await
                        .expect("stream budget is never closed"),
                );
            }
            let mut armed = false;
            let Some(read) = poll_fn(|cx| {
                if let Poll::Ready(r) = Pin::new(&mut reads).poll_next(cx) {
                    return Poll::Ready(Ok(r));
                }
                if !armed {
                    let Some(dl) = TokioInstant::now().checked_add(idle_timeout) else {
                        return Poll::Pending;
                    };
                    idle.as_mut().reset(dl);
                    armed = true;
                }
                idle.as_mut().poll(cx).map(|()| {
                    Err(ProviderError::StreamInterrupted(format!(
                        "stalled stream: no network read within {idle_timeout:#?}"
                    )))
                })
            })
            .await?
            else {
                break;
            };
            let read = read
                .map_err(|e| ProviderError::StreamInterrupted(format!("Transport error: {e}")))?;
            if is_json.is_none() {
                is_json = sniff_json(&json_body, read.as_ref());
                if is_json == Some(false) {
                    // The buffered prefix has no data fields. Replay it for the SSE line state.
                    framing.frames(&std::mem::take(&mut json_body), |_| Ok(()))?;
                }
            }
            if is_json != Some(false) {
                retain_stream_bytes(&mut json_body, read.as_ref(), "JSON response body")?;
                continue;
            }
            let mut batch = Vec::new();
            let mut pending_err = None;
            let mut stream_eof = false;
            let decoded = match &mut decoder {
                ReadDecoder::Legacy(dec) => {
                    const MAX_LEGACY_COALESCE_BYTES: usize = 16 * 1024;
                    let mut drained = read.as_ref().len();
                    let mut parsed = framing.frames(read.as_ref(), |data| {
                        for ev in dec.push(data)? {
                            push_coalesced(&mut batch, ev);
                        }
                        Ok(())
                    });
                    if max_stream_bytes as usize >= MAX_HOST_COALESCE_BYTES {
                        while parsed.is_ok() && drained < MAX_LEGACY_COALESCE_BYTES {
                            match reads.next().now_or_never() {
                                Some(Some(Ok(more))) => {
                                    drained += more.as_ref().len();
                                    parsed = framing.frames(more.as_ref(), |data| {
                                        for ev in dec.push(data)? {
                                            push_coalesced(&mut batch, ev);
                                        }
                                        Ok(())
                                    });
                                }
                                Some(Some(Err(e))) => {
                                    pending_err = Some(ProviderError::StreamInterrupted(format!(
                                        "Transport error: {e}"
                                    )));
                                    break;
                                }
                                Some(None) => {
                                    stream_eof = true;
                                    break;
                                }
                                None => break,
                            }
                        }
                    }
                    parsed
                }
                ReadDecoder::Host(dec) => {
                    let coalesce_cap = MAX_HOST_COALESCE_BYTES.min(max_stream_bytes as usize);
                    let (mut input, mut events) = (SseRead::default(), Vec::new());
                    let mut parsed = framing.frames(read.as_ref(), |data| {
                        let s = input.data.len();
                        input.data.extend_from_slice(data.as_bytes());
                        input.frames.push(s..input.data.len());
                        Ok(())
                    });
                    while parsed.is_ok() && input.data.len() < coalesce_cap {
                        match reads.next().now_or_never() {
                            Some(Some(Ok(more))) => {
                                parsed = framing.frames(more.as_ref(), |data| {
                                    let s = input.data.len();
                                    input.data.extend_from_slice(data.as_bytes());
                                    input.frames.push(s..input.data.len());
                                    Ok(())
                                });
                            }
                            Some(Some(Err(e))) => {
                                pending_err = Some(ProviderError::StreamInterrupted(format!(
                                    "Transport error: {e}"
                                )));
                                break;
                            }
                            Some(None) => {
                                stream_eof = true;
                                break;
                            }
                            None => break,
                        }
                    }
                    let decoded = if input.frames.is_empty() {
                        Ok(())
                    } else {
                        dec.read(input, false, &mut events).await
                    };
                    for ev in events {
                        push_coalesced(&mut batch, ev);
                    }
                    decoded.and(parsed)
                }
            };
            if !batch.is_empty() {
                enqueue(tx, budget, max_stream_bytes, Ok(batch)).await;
            }
            decoded?;
            if let Some(err) = pending_err {
                return Err(err);
            }
            if stream_eof {
                break;
            }
        }
        // Keep recognizing unframed errors from providers without a JSON content type.
        let error_body = if is_json == Some(true) {
            json_body.strip_prefix(UTF8_BOM).unwrap_or(&json_body)
        } else {
            &framing.pending
        };
        if let Some(err) = error_frame(error_body) {
            return Err(err);
        }
        let mut events = Vec::new();
        match &mut decoder {
            ReadDecoder::Legacy(dec) => {
                for ev in dec.finish()? {
                    push_coalesced(&mut events, ev);
                }
            }
            ReadDecoder::Host(dec) => dec.read(SseRead::default(), true, &mut events).await?,
        }
        if !events.is_empty() {
            enqueue(tx, budget, max_stream_bytes, Ok(events)).await;
        }
        Ok(())
    }
    .await;
    if let Err(err) = res {
        enqueue(tx, budget, max_stream_bytes, Err(err)).await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod stream_tests {
    use super::*;
    use hya_native_v3_wire::domain::{MessageId, PartId, SessionId};

    #[tokio::test]
    async fn json_content_type_sniffs_across_reads() {
        let bom_and_whitespace = [b"\xef".as_slice(), b"\xbb", b"\xbf\r\n", b"\r\n"];
        for body in [
            b"event: message\ndata: [DONE]\n\n".as_slice(),
            b"{\"error\":\r\n\r\n{\"message\":\"quota exceeded\"}}",
        ] {
            let reads = futures::stream::iter(bom_and_whitespace.into_iter().chain([body]).map(Ok));
            let (tx, mut rx) = mpsc::unbounded_channel();
            let dec = Box::new(crate::provider::OpenAiChatDecoder::new(
                SessionId::new(),
                MessageId::new(),
            ));
            pump_decoder(
                reads,
                ReadDecoder::Legacy(dec),
                &tx,
                Duration::from_secs(1),
                &Arc::new(Semaphore::new(MAX_STREAM_BYTES as usize)),
                MAX_STREAM_BYTES,
                true,
            )
            .await;
            let item = rx.try_recv().unwrap().item;
            if body.starts_with(b"{") {
                assert!(
                    matches!(item, Err(ProviderError::Http(message)) if message == "quota exceeded")
                );
            } else {
                assert!(
                    matches!(item, Ok(events) if matches!(events.as_slice(), [Event::MessageFinished { .. }]))
                );
            }
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sse_framing_coalescing_and_byte_budget() {
        let (mut f, mut got) = (Framing::default(), Vec::new());
        for chunk in [
            b"\xef\xbb".as_slice(),
            b"\xbf: ping\n".as_slice(),
            b"data: a\r".as_slice(),
            b"\ndata: b\r\n\r\n".as_slice(),
        ] {
            f.frames(chunk, |d| {
                got.push(d.to_owned());
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(got, ["a\nb"]);
        let mut hb = Framing::default();
        hb.frames(b": keepalive\n\n: keepalive\r\n\r\n", |_| Ok(()))
            .unwrap();
        assert_eq!(hb.pending.capacity(), 0);
        assert!(
            Framing::default()
                .frames(
                    format!("data: {}\n\n", "x".repeat(MAX_STREAM_BYTES as usize)).as_bytes(),
                    |_| Ok(())
                )
                .is_err()
        );
        let (s, m, p1, p2) = (
            SessionId::new(),
            MessageId::new(),
            PartId::new(),
            PartId::new(),
        );
        let mut batch = Vec::new();
        for ev in [
            Event::TextDelta {
                session: s,
                message: m,
                part: p1,
                delta: "a".into(),
            },
            Event::TextDelta {
                session: s,
                message: m,
                part: p1,
                delta: "b".into(),
            },
            Event::TextDelta {
                session: s,
                message: m,
                part: p2,
                delta: "c".into(),
            },
            Event::ReasoningDelta {
                session: s,
                message: m,
                part: p2,
                delta: "r".into(),
            },
            Event::ReasoningDelta {
                session: s,
                message: m,
                part: p2,
                delta: "2".into(),
            },
        ] {
            push_coalesced(&mut batch, ev);
        }
        assert_eq!(batch.len(), 3);
        assert!(matches!(&batch[0], Event::TextDelta { delta, .. } if delta == "ab"));
        assert!(matches!(&batch[2], Event::ReasoningDelta { delta, .. } if delta == "r2"));
        let ((rtx, rrx), (tx, mut rx), budget) = (
            mpsc::unbounded_channel::<reqwest::Result<Vec<u8>>>(),
            mpsc::unbounded_channel(),
            Arc::new(Semaphore::new(512)),
        );
        let dec = Box::new(crate::provider::OpenAiChatDecoder::new(s, m));
        let pump = tokio::spawn(async move {
            pump_decoder(
                UnboundedReceiverStream::new(rrx),
                ReadDecoder::Legacy(dec),
                &tx,
                Duration::from_millis(80),
                &budget,
                512,
                false,
            )
            .await;
        });
        rtx.send(Ok(format!(
            "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{}\"}}}}]}}\n\n",
            "x".repeat(400)
        )
        .into_bytes()))
            .unwrap();
        rtx.send(Ok(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {\"error\":{\"code\":429,\"message\":\"slow\"}}\n\n".to_vec())).unwrap();
        drop(rtx);
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            matches!(&rx.recv().await.unwrap().item.unwrap()[1], Event::TextDelta { delta, .. } if delta.len() == 400)
        );
        assert!(
            matches!(&rx.recv().await.unwrap().item.unwrap()[0], Event::TextDelta { delta, .. } if delta == "ok")
        );
        assert!(matches!(
            rx.recv().await.unwrap().item.unwrap_err(),
            ProviderError::HttpStatus { status: 429, .. }
        ));
        pump.await.unwrap();
    }

    #[tokio::test]
    async fn retry_pins_account_and_never_sends_account_b_credential_to_endpoint_a() {
        use futures::StreamExt as _;
        use http_body_util::Full;
        use hyper::{Response, server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let endpoint_a = format!("http://127.0.0.1:{}/v1", addr_a.port());
        let endpoint_b = "http://127.0.0.1:1/v1".to_owned();

        let active = Arc::new(Mutex::new("1".to_owned()));
        let seen_auth_a = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let hits_a = Arc::new(AtomicUsize::new(0));

        let active_srv = active.clone();
        let seen_srv = seen_auth_a.clone();
        let hits_srv = hits_a.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener_a.accept().await else {
                    break;
                };
                let active = active_srv.clone();
                let seen = seen_srv.clone();
                let hits = hits_srv.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                                let active = active.clone();
                                let seen = seen.clone();
                                let hits = hits.clone();
                                async move {
                                    let auth = req
                                        .headers()
                                        .get("authorization")
                                        .and_then(|v| v.to_str().ok())
                                        .map(str::to_owned);
                                    seen.lock().unwrap().push(auth);
                                    let n = hits.fetch_add(1, Ordering::SeqCst);
                                    if n == 0 {
                                        // Simulate SetActiveAccount switching active slot from A ("1")
                                        // to B ("2") while this request is in retry backoff.
                                        *active.lock().unwrap() = "2".into();
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(429)
                                                .body(Full::new(hyper::body::Bytes::from_static(
                                                    b"rate limited",
                                                )))
                                                .unwrap(),
                                        )
                                    } else {
                                        let sse = concat!(
                                            "data: {\"choices\":[{\"delta\":{\"content\":\"ok-from-a\"}}]}\n\n",
                                            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                                            "data: [DONE]\n\n"
                                        );
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(200)
                                                .header("content-type", "text/event-stream")
                                                .body(Full::new(hyper::body::Bytes::from_static(
                                                    sse.as_bytes(),
                                                )))
                                                .unwrap(),
                                        )
                                    }
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        let active_res = active.clone();
        let ep_a = endpoint_a.clone();
        let ep_b = endpoint_b.clone();
        let provider =
            HttpProvider::new_openai_chat("openai", &endpoint_a, None, ["gpt-test".to_owned()])
                .unwrap()
                .with_retry(RetryConfig {
                    max_attempts: 3,
                    backoff_base: Duration::from_millis(5),
                    backoff_max: Duration::from_millis(20),
                })
                .with_account_resolver(Arc::new(move |sel| {
                    let active = active_res.clone();
                    let ep_a = ep_a.clone();
                    let ep_b = ep_b.clone();
                    Box::pin(async move {
                        let key = sel.unwrap_or_else(|| active.lock().unwrap().clone());
                        match key.as_str() {
                            "1" => Ok(ResolvedAccount {
                                account_key: "1".into(),
                                credential: Some(RouteCredential::new("sk-account-A", None)),
                                session_headers: false,
                                base_url_override: Some(ep_a),
                                extra_headers: BTreeMap::new(),
                            }),
                            "2" => Ok(ResolvedAccount {
                                account_key: "2".into(),
                                credential: Some(RouteCredential::new("sk-account-B", None)),
                                session_headers: false,
                                base_url_override: Some(ep_b),
                                extra_headers: BTreeMap::new(),
                            }),
                            other => Err(ProviderError::Http(format!("unknown account {other}"))),
                        }
                    })
                }));

        let req = CompletionRequest {
            model: ModelRef::new("gpt-test"),
            messages: Vec::new(),
            tools: Vec::new(),
            system: None,
            max_output_tokens: None,
            temperature: None,
            reasoning: None,
            headers: BTreeMap::new(),
            account_selector: None,
            skip_transient_retry: false,
        };
        let mut st = provider
            .stream(req, SessionId::new(), MessageId::new())
            .await
            .unwrap();
        while let Some(ev) = st.next().await {
            ev.unwrap();
        }
        srv.abort();

        // Both the initial request and the retry after 429 must send account A's key
        // to endpoint A; account B's key must NEVER be sent to endpoint A.
        let seen = seen_auth_a.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![
                Some("Bearer sk-account-A".into()),
                Some("Bearer sk-account-A".into()),
            ]
        );
    }

    #[tokio::test]
    async fn oauth_401_refresh_pins_slot_and_aborts_if_base_url_changes() {
        use futures::StreamExt as _;
        use http_body_util::Full;
        use hyper::{Response, server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ep_a = format!("http://127.0.0.1:{}/v1", addr.port());
        let ep_changed = format!("http://127.0.0.1:{}/v2-changed", addr.port());

        let seen_auth = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let seen_srv = seen_auth.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let seen = seen_srv.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                                let seen = seen.clone();
                                async move {
                                    let auth = req
                                        .headers()
                                        .get("authorization")
                                        .and_then(|v| v.to_str().ok())
                                        .map(str::to_owned);
                                    seen.lock().unwrap().push(auth.clone());
                                    if auth.as_deref() == Some("Bearer tok-a-refreshed") {
                                        let sse = concat!(
                                            "data: {\"choices\":[{\"delta\":{\"content\":\"refreshed-ok\"}}]}\n\n",
                                            "data: [DONE]\n\n"
                                        );
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(200)
                                                .header("content-type", "text/event-stream")
                                                .body(Full::new(hyper::body::Bytes::from_static(
                                                    sse.as_bytes(),
                                                )))
                                                .unwrap(),
                                        )
                                    } else {
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(401)
                                                .body(Full::new(hyper::body::Bytes::from_static(
                                                    b"expired",
                                                )))
                                                .unwrap(),
                                        )
                                    }
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        // Subcase 1: active changes from "1" to "2" before 401 refresh; refresh must target
        // pinned selector Some("1") and send slot 1's refreshed token, never slot 2's.
        let active = Arc::new(Mutex::new("1".to_owned()));
        let slot1_token = Arc::new(Mutex::new("tok-a-stale".to_owned()));
        let slot1_url = Arc::new(Mutex::new(ep_a.clone()));
        let refresh_selectors = Arc::new(Mutex::new(Vec::<Option<String>>::new()));

        let make_provider = |active: Arc<Mutex<String>>,
                             slot1_token: Arc<Mutex<String>>,
                             slot1_url: Arc<Mutex<String>>,
                             refresh_selectors: Arc<Mutex<Vec<Option<String>>>>,
                             mutate_url: Option<String>| {
            let active_r = active.clone();
            let tok_r = slot1_token.clone();
            let url_r = slot1_url.clone();
            let tok_ref = slot1_token;
            let url_ref = slot1_url;
            let sel_ref = refresh_selectors;
            let active_ref = active;
            HttpProvider::new_openai_chat("openai", &ep_a, None, ["gpt-test".to_owned()])
                .unwrap()
                .with_retry(RetryConfig {
                    max_attempts: 2,
                    backoff_base: Duration::from_millis(5),
                    backoff_max: Duration::from_millis(20),
                })
                .with_account_resolver(Arc::new(move |sel| {
                    let active = active_r.clone();
                    let tok = tok_r.clone();
                    let url = url_r.clone();
                    Box::pin(async move {
                        let key = sel.unwrap_or_else(|| active.lock().unwrap().clone());
                        match key.as_str() {
                            "1" => Ok(ResolvedAccount {
                                account_key: "1".into(),
                                credential: Some(RouteCredential::new(
                                    tok.lock().unwrap().clone(),
                                    None,
                                )),
                                session_headers: false,
                                base_url_override: Some(url.lock().unwrap().clone()),
                                extra_headers: BTreeMap::new(),
                            }),
                            "2" => Ok(ResolvedAccount {
                                account_key: "2".into(),
                                credential: Some(RouteCredential::new("tok-b-secret", None)),
                                session_headers: false,
                                base_url_override: Some("http://127.0.0.1:1/v1".into()),
                                extra_headers: BTreeMap::new(),
                            }),
                            other => Err(ProviderError::Http(format!("unknown {other}"))),
                        }
                    })
                }))
                .with_account_refresher(Arc::new(move |sel, _stale| {
                    let tok = tok_ref.clone();
                    let url = url_ref.clone();
                    let sels = sel_ref.clone();
                    let active = active_ref.clone();
                    let mutate_url = mutate_url.clone();
                    Box::pin(async move {
                        sels.lock().unwrap().push(sel);
                        *active.lock().unwrap() = "2".into();
                        *tok.lock().unwrap() = "tok-a-refreshed".into();
                        if let Some(new_u) = mutate_url {
                            *url.lock().unwrap() = new_u;
                        }
                        Ok(())
                    })
                }))
        };

        let provider = make_provider(
            active,
            slot1_token,
            slot1_url,
            refresh_selectors.clone(),
            None,
        );
        let mk_req = || CompletionRequest {
            model: ModelRef::new("gpt-test"),
            messages: Vec::new(),
            tools: Vec::new(),
            system: None,
            max_output_tokens: None,
            temperature: None,
            reasoning: None,
            headers: BTreeMap::new(),
            account_selector: None,
            skip_transient_retry: false,
        };
        let mut st = provider
            .stream(mk_req(), SessionId::new(), MessageId::new())
            .await
            .unwrap();
        while let Some(ev) = st.next().await {
            ev.unwrap();
        }
        assert_eq!(*refresh_selectors.lock().unwrap(), vec![Some("1".into())]);
        assert_eq!(
            *seen_auth.lock().unwrap(),
            vec![
                Some("Bearer tok-a-stale".into()),
                Some("Bearer tok-a-refreshed".into()),
            ]
        );

        // Subcase 2: slot 1's base_url mutates during 401 refresh -> attempt must abort cleanly
        // without posting the refreshed credential to the stale endpoint.
        seen_auth.lock().unwrap().clear();
        let provider2 = make_provider(
            Arc::new(Mutex::new("1".to_owned())),
            Arc::new(Mutex::new("tok-a-stale".to_owned())),
            Arc::new(Mutex::new(ep_a.clone())),
            Arc::new(Mutex::new(Vec::new())),
            Some(ep_changed),
        );
        let err = match provider2
            .stream(mk_req(), SessionId::new(), MessageId::new())
            .await
        {
            Ok(_) => panic!("expected abort when pinned base_url changed during refresh"),
            Err(e) => e,
        };
        assert!(
            matches!(err, ProviderError::Http(ref m) if m.contains("binding changed")),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            *seen_auth.lock().unwrap(),
            vec![Some("Bearer tok-a-stale".into())]
        );

        srv.abort();
    }
}

#[cfg(test)]
mod output_limit_tests;
#[cfg(test)]
mod shard_tests;
