//! Multi-language process model providers over JSON-RPC 2.0 stdio.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream;
use hya_native_v3_wire::domain::{Event, MessageId, ModelRef, SessionId};
use secrecy::ExposeSecret as _;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout, timeout_at};
use uuid::Uuid;

use crate::plugin::messages::{
    ProviderAuthWire, ProviderCatalogErrorKindWire, ProviderCredentialWire,
    ProviderDiscoveredModelWire, ProviderKindInfo, ProviderModelsErrorWire, ProviderModelsParams,
    ProviderModelsResult, ProviderOAuthErrorKindWire, ProviderOAuthErrorWire,
    ProviderOAuthExchangeParams, ProviderOAuthInfo, ProviderOAuthRefreshParams,
    ProviderOAuthResult, ProviderOAuthRevokeParams, ProviderOAuthStartParams,
    ProviderStreamStartParams, ProviderWireError, ProviderWireErrorKind, ReasoningReplayWire,
};
use crate::plugin::{PluginConn, PluginError, ProviderStreamFrame, ProviderStreamHandle};
use crate::provider::http::{
    AccountLister, AccountRefresher, AccountResolver, AuthRefresher, CredentialResolver,
    ModelLimitOverride, ModelMetadata, ResolvedAccount, RetryConfig, retry_delay,
};
use crate::provider::login::{LoginPrompt, LoginWait};
use crate::provider::router::BatchEventStream;
use crate::provider::{
    AuthPresence, Capabilities, CatalogFailure, CompletionRequest, Decoder, DiscoveredModel,
    EventStream, ModelCatalogSource, ModelCompat, ModelCost, OAuthCredential, OAuthError,
    OAuthHttpClient, OAuthLoginRequest, Protocol, Provider, ProviderAccountCandidate,
    ProviderAuthFlow, ProviderDiscoveryOutcome, ProviderError, ProviderModel, ReasoningEffort,
    ReasoningReplayPolicy, RouteCredential,
};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);
const OAUTH_RPC_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_STREAM_START_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

#[must_use]
pub fn replay_policy_from_wire(wire: ReasoningReplayWire) -> ReasoningReplayPolicy {
    match wire {
        ReasoningReplayWire::None => ReasoningReplayPolicy::None,
        ReasoningReplayWire::ProviderData => ReasoningReplayPolicy::ProviderData,
        ReasoningReplayWire::SignedCurrentTurn => ReasoningReplayPolicy::SignedCurrentTurn,
        ReasoningReplayWire::ReasoningContent => ReasoningReplayPolicy::ReasoningContent,
        ReasoningReplayWire::GoogleThought => ReasoningReplayPolicy::GoogleThought,
    }
}

pub struct ProcessProviderKind {
    conn: Arc<PluginConn>,
    _owner: Option<Arc<dyn Any + Send + Sync>>,
    info: ProviderKindInfo,
    replay: ReasoningReplayPolicy,
}

impl ProcessProviderKind {
    #[must_use]
    pub fn new(conn: Arc<PluginConn>, info: ProviderKindInfo) -> Self {
        let replay = replay_policy_from_wire(info.reasoning_replay);
        Self {
            conn,
            _owner: None,
            info,
            replay,
        }
    }

    #[must_use]
    pub fn with_owner(mut self, owner: Arc<dyn Any + Send + Sync>) -> Self {
        self._owner = Some(owner);
        self
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        &self.info.kind
    }

    #[must_use]
    pub fn aliases(&self) -> &[String] {
        &self.info.aliases
    }

    #[must_use]
    pub fn info(&self) -> &ProviderKindInfo {
        &self.info
    }

    #[must_use]
    pub fn reasoning_variant_labels(&self) -> &[String] {
        &self.info.reasoning_variant_labels
    }

    #[must_use]
    pub fn supports_subscription_auth(&self) -> bool {
        self.info.supports_subscription_auth
    }

    #[must_use]
    pub fn protocol_facts(self: &Arc<Self>) -> Arc<dyn Protocol> {
        Arc::new(ProcessFacts(Arc::clone(self)))
    }

    #[must_use]
    pub fn auth_flow(&self) -> Option<Arc<dyn ProviderAuthFlow>> {
        self.info.oauth.clone().map(|info| {
            Arc::new(ProcessProviderAuthFlow {
                conn: Arc::clone(&self.conn),
                _owner: self._owner.clone(),
                info,
            }) as Arc<dyn ProviderAuthFlow>
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call_models(
        &self,
        provider_id: &str,
        route_kind: Option<&str>,
        base_url: &str,
        credential: Option<RouteCredential>,
        headers: &BTreeMap<String, String>,
        proxy: Option<&str>,
        timeout: Duration,
    ) -> Result<ProviderModelsResult, CatalogFailure> {
        let params = ProviderModelsParams {
            kind: route_kind.unwrap_or(self.kind()).to_owned(),
            provider_id: provider_id.to_owned(),
            base_url: base_url.trim_end_matches('/').to_owned(),
            credential: credential.filter(|c| !c.token().is_empty()).map(|c| {
                ProviderCredentialWire {
                    token: c.token().to_owned(),
                    account_id: c.account_id,
                    oauth_type: c.oauth_type,
                }
            }),
            headers: headers.clone(),
            proxy: proxy.map(str::to_owned),
        };
        match self.conn.call_provider_models(params, timeout).await {
            Ok(res) => Ok(res),
            Err(PluginError::Timeout { .. }) => Err(CatalogFailure::Timeout),
            Err(_) => Err(CatalogFailure::Transport),
        }
    }

    pub async fn discover(
        &self,
        provider_id: &str,
        route_kind: Option<&str>,
        base_url: &str,
        credential: Option<RouteCredential>,
        headers: &BTreeMap<String, String>,
        proxy: Option<&str>,
    ) -> ProviderDiscoveryOutcome {
        let res = match self
            .call_models(
                provider_id,
                route_kind,
                base_url,
                credential,
                headers,
                proxy,
                DISCOVERY_TIMEOUT,
            )
            .await
        {
            Ok(res) => res,
            Err(error) => return ProviderDiscoveryOutcome::Failed { error },
        };
        classify_discovery_result(res)
    }
}

struct ProcessProviderAuthFlow {
    conn: Arc<PluginConn>,
    _owner: Option<Arc<dyn Any + Send + Sync>>,
    info: ProviderOAuthInfo,
}

impl ProcessProviderAuthFlow {
    fn map_plugin_err(err: PluginError) -> OAuthError {
        match err {
            PluginError::Timeout { .. } => OAuthError::Timeout(err.to_string()),
            other => OAuthError::Protocol(other.to_string()),
        }
    }

    fn map_oauth_result(&self, res: ProviderOAuthResult) -> Result<OAuthCredential, OAuthError> {
        if let Some(err) = res.error {
            return Err(self.map_wire_error(err));
        }
        let cred = res
            .credential
            .ok_or_else(|| OAuthError::Protocol("process OAuth returned no credential".into()))?;
        if cred.oauth_type != self.info.oauth_type {
            return Err(OAuthError::Protocol(format!(
                "process OAuth returned unexpected oauth_type `{}` (expected `{}`)",
                cred.oauth_type, self.info.oauth_type
            )));
        }
        if cred.access_token.trim().is_empty() {
            return Err(OAuthError::Protocol(
                "process OAuth returned an empty access_token".into(),
            ));
        }
        chrono::DateTime::parse_from_rfc3339(&cred.expires_at).map_err(|_| {
            OAuthError::Protocol("process OAuth expires_at must be RFC 3339".into())
        })?;
        Ok(OAuthCredential {
            oauth_type: cred.oauth_type,
            client_id: cred.client_id,
            access_token: cred.access_token,
            refresh_token: cred.refresh_token,
            expires_at: cred.expires_at,
            account_id: cred.account_id,
            id_token: cred.id_token,
        })
    }

    fn map_wire_error(&self, err: ProviderOAuthErrorWire) -> OAuthError {
        let msg = if err.message.trim().is_empty() {
            "OAuth request failed".to_owned()
        } else {
            err.message
        };
        match err.kind {
            ProviderOAuthErrorKindWire::NeedsLogin => {
                OAuthError::needs_login("", &self.info.oauth_type, msg)
            }
            ProviderOAuthErrorKindWire::Entitlement => OAuthError::Entitlement {
                provider: String::new(),
                detail: msg,
            },
            ProviderOAuthErrorKindWire::Network => OAuthError::Network(msg),
            ProviderOAuthErrorKindWire::Protocol => OAuthError::Protocol(msg),
            ProviderOAuthErrorKindWire::Timeout => OAuthError::Timeout(msg),
        }
    }

    fn validate_authorize_url(&self, raw: &str) -> Result<reqwest::Url, OAuthError> {
        let url = reqwest::Url::parse(raw)
            .map_err(|_| OAuthError::Protocol("invalid OAuth authorize URL".into()))?;
        let origin = url.origin().ascii_serialization();
        if url.scheme() != "https"
            || !self.info.authorize_origins.contains(&origin)
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(OAuthError::Protocol("unsafe OAuth authorize URL".into()));
        }
        Ok(url)
    }

    async fn run_login(
        &self,
        req: OAuthLoginRequest,
        proxy: Option<String>,
        deadline: Instant,
    ) -> Result<OAuthCredential, OAuthError> {
        let use_loopback = if req.loopback {
            true
        } else if self.info.supports_loopback && self.info.supports_manual_code {
            req.browser != Some(false)
        } else {
            self.info.supports_loopback
        };

        let loopback_path = self.info.loopback_path.as_deref().unwrap_or("/callback");
        let (listener, redirect_uri) = if use_loopback {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let port = listener.local_addr()?.port();
            (
                Some(listener),
                Some(format!("http://localhost:{port}{loopback_path}")),
            )
        } else {
            (None, None)
        };

        let start = self
            .conn
            .call_provider_oauth_start(
                ProviderOAuthStartParams {
                    oauth_type: self.info.oauth_type.clone(),
                    loopback: use_loopback,
                    redirect_uri,
                    client_id: req.client_id,
                    login_hint: req.login_hint,
                    proxy: proxy.clone(),
                },
                OAUTH_RPC_TIMEOUT,
            )
            .await
            .map_err(Self::map_plugin_err)?;

        if start.flow_id.trim().is_empty() || start.state.trim().is_empty() {
            return Err(OAuthError::Protocol(
                "process OAuth start returned empty flow_id or state".into(),
            ));
        }
        let authorize_url = self.validate_authorize_url(&start.authorize_url)?;
        let wait = if start.loopback {
            LoginWait::Callback
        } else {
            LoginWait::Paste {
                prompt: start.manual_code_prompt.clone(),
            }
        };
        let pasted = req
            .interaction
            .prompt(
                LoginPrompt {
                    url: authorize_url.as_str().to_owned(),
                    browser_url: None,
                    verification_code: None,
                    wait,
                    open_browser: req.browser.unwrap_or(start.loopback),
                },
                deadline,
            )
            .await?;

        let (code, state) = if start.loopback {
            let l = listener
                .ok_or_else(|| OAuthError::Protocol("unexpected OAuth loopback callback".into()))?;
            accept_loopback_callback(l, loopback_path, &start.state).await?
        } else {
            let raw = pasted
                .ok_or_else(|| OAuthError::Protocol("no authorization code was pasted".into()))?;
            parse_manual_oauth_code(&raw, &start.state)?
        };

        let exchanged = self
            .conn
            .call_provider_oauth_exchange(
                ProviderOAuthExchangeParams {
                    oauth_type: self.info.oauth_type.clone(),
                    flow_id: start.flow_id,
                    code,
                    state: Some(state),
                    proxy,
                },
                OAUTH_RPC_TIMEOUT,
            )
            .await
            .map_err(Self::map_plugin_err)?;
        self.map_oauth_result(exchanged)
    }
}

fn parse_callback_query(url: &reqwest::Url) -> Result<BTreeMap<String, String>, String> {
    let mut params = BTreeMap::new();
    for (key, value) in url.query_pairs().into_owned() {
        if matches!(key.as_str(), "code" | "state") && params.contains_key(&key) {
            return Err(format!("Duplicate OAuth callback `{key}` parameter."));
        }
        params.insert(key, value);
    }
    Ok(params)
}

async fn accept_loopback_callback(
    listener: TcpListener,
    expected_path: &str,
    expected_state: &str,
) -> Result<(String, String), OAuthError> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut bytes = Vec::new();
        let read = timeout(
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
        let prefix = format!("{expected_path}?");
        let url = target
            .filter(|t| t.starts_with(&prefix))
            .and_then(|t| reqwest::Url::parse(&format!("http://localhost{t}")).ok());
        let (mut params, duplicate) = match url.as_ref().map(parse_callback_query).transpose() {
            Ok(params) => (params.unwrap_or_default(), None),
            Err(error) => (BTreeMap::new(), Some(error)),
        };
        let state = params.remove("state");
        let valid_state = state.as_deref() == Some(expected_state);
        if valid_state && let Some(err) = params.remove("error") {
            let desc = params.remove("error_description");
            let body = "Authorization was denied. You can close this tab and return to Hya.";
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
            let detail = match desc {
                Some(d) if !d.is_empty() => format!("{err}: {d}"),
                _ => err,
            };
            return Err(OAuthError::Protocol(format!(
                "OAuth authorization failed: {detail}"
            )));
        }
        let code = if valid_state {
            params.remove("code").filter(|c| !c.is_empty())
        } else {
            None
        };
        let (status, body) = if code.is_some() {
            (
                "200 OK",
                "OAuth callback received. You can close this tab and return to Hya.",
            )
        } else {
            (
                "400 Bad Request",
                duplicate.as_deref().unwrap_or("Invalid OAuth callback."),
            )
        };
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes()).await;
        let _ = stream.shutdown().await;
        if let Some(code) = code {
            return Ok((code, expected_state.to_owned()));
        }
    }
}

fn parse_manual_oauth_code(
    raw: &str,
    expected_state: &str,
) -> Result<(String, String), OAuthError> {
    let invalid_response = || {
        OAuthError::Protocol(
            "OAuth response must include a code and matching state. Paste code#state or the full callback URL from this login.".into(),
        )
    };
    let trimmed = raw.trim();
    let (code, state) = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let url = reqwest::Url::parse(trimmed).map_err(|_| {
            OAuthError::Protocol(
                "invalid callback URL. Paste code#state or the full callback URL from this login."
                    .into(),
            )
        })?;
        let mut params = parse_callback_query(&url).map_err(OAuthError::Protocol)?;
        if let Some(err) = params.remove("error") {
            return Err(OAuthError::Protocol(format!(
                "OAuth authorization failed: {err}"
            )));
        }
        (
            params.remove("code").ok_or_else(invalid_response)?,
            params.remove("state").ok_or_else(invalid_response)?,
        )
    } else {
        let (code, state) = trimmed.split_once('#').ok_or_else(invalid_response)?;
        (code.trim().to_owned(), state.to_owned())
    };
    if code.is_empty() || state.is_empty() || state != expected_state {
        return Err(invalid_response());
    }
    Ok((code, state))
}

impl ProviderAuthFlow for ProcessProviderAuthFlow {
    fn oauth_type(&self) -> &str {
        &self.info.oauth_type
    }

    fn default_base_url(&self) -> &str {
        &self.info.default_base_url
    }

    fn default_model(&self) -> &str {
        &self.info.default_model
    }

    fn supports_loopback(&self) -> bool {
        self.info.supports_loopback
    }

    fn requires_loopback(&self) -> bool {
        self.info.supports_loopback && !self.info.supports_manual_code
    }

    fn supports_revoke(&self) -> bool {
        self.info.supports_revoke
    }

    fn revoke<'a>(
        &'a self,
        cred: &'a OAuthCredential,
        http: Arc<dyn OAuthHttpClient>,
    ) -> BoxFuture<'a, Result<(), OAuthError>> {
        Box::pin(async move {
            if !self.info.supports_revoke || cred.oauth_type != self.info.oauth_type {
                return Err(OAuthError::Protocol(
                    "OAuth revocation is unsupported".into(),
                ));
            }
            let res = self
                .conn
                .call_provider_oauth_revoke(
                    ProviderOAuthRevokeParams {
                        oauth_type: self.info.oauth_type.clone(),
                        refresh_token: cred.refresh_token.clone(),
                        client_id: cred.client_id.clone(),
                        proxy: http.proxy().map(str::to_owned),
                    },
                    OAUTH_RPC_TIMEOUT,
                )
                .await
                .map_err(Self::map_plugin_err)?;
            if let Some(err) = res.error {
                return Err(self.map_wire_error(err));
            }
            if !res.ok {
                return Err(OAuthError::Protocol("OAuth revocation failed".into()));
            }
            Ok(())
        })
    }

    fn login<'a>(
        &'a self,
        request: OAuthLoginRequest,
        http: Arc<dyn OAuthHttpClient>,
    ) -> BoxFuture<'a, Result<OAuthCredential, OAuthError>> {
        Box::pin(async move {
            let deadline = Instant::now() + request.timeout;
            let proxy = http.proxy().map(str::to_owned);
            timeout_at(deadline.into(), self.run_login(request, proxy, deadline))
                .await
                .map_err(|_| OAuthError::Timeout("process OAuth login".into()))?
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a OAuthCredential,
        http: Arc<dyn OAuthHttpClient>,
    ) -> BoxFuture<'a, Result<OAuthCredential, OAuthError>> {
        Box::pin(async move {
            if credential.oauth_type != self.info.oauth_type {
                return Err(OAuthError::Protocol(
                    "OAuth credential type does not match the flow".into(),
                ));
            }
            let res = self
                .conn
                .call_provider_oauth_refresh(
                    ProviderOAuthRefreshParams {
                        oauth_type: self.info.oauth_type.clone(),
                        refresh_token: credential.refresh_token.clone(),
                        client_id: credential.client_id.clone(),
                        proxy: http.proxy().map(str::to_owned),
                    },
                    OAUTH_RPC_TIMEOUT,
                )
                .await
                .map_err(Self::map_plugin_err)?;
            let mut refreshed = self.map_oauth_result(res)?;
            if refreshed.refresh_token.is_empty() {
                refreshed
                    .refresh_token
                    .clone_from(&credential.refresh_token);
            }
            if refreshed.account_id.is_none() {
                refreshed.account_id.clone_from(&credential.account_id);
            }
            if refreshed.client_id.is_none() {
                refreshed.client_id.clone_from(&credential.client_id);
            }
            if refreshed.id_token.is_none() {
                refreshed.id_token.clone_from(&credential.id_token);
            }
            Ok(refreshed)
        })
    }
}

fn classify_discovery_result(res: ProviderModelsResult) -> ProviderDiscoveryOutcome {
    if let Some(err) = res.error {
        let is_auth_http_status = err.kind == ProviderCatalogErrorKindWire::HttpStatus
            && matches!(err.status, Some(401 | 403));
        if !is_auth_http_status {
            return ProviderDiscoveryOutcome::Failed {
                error: map_catalog_error(err),
            };
        }
        return match res.auth {
            ProviderAuthWire::AuthRequired => ProviderDiscoveryOutcome::AuthRequired,
            ProviderAuthWire::AuthRejected => ProviderDiscoveryOutcome::AuthRejected,
            ProviderAuthWire::Credentialed | ProviderAuthWire::Unauthenticated => {
                ProviderDiscoveryOutcome::Failed {
                    error: map_catalog_error(err),
                }
            }
        };
    }
    match res.auth {
        ProviderAuthWire::AuthRequired => return ProviderDiscoveryOutcome::AuthRequired,
        ProviderAuthWire::AuthRejected => return ProviderDiscoveryOutcome::AuthRejected,
        ProviderAuthWire::Credentialed | ProviderAuthWire::Unauthenticated => {}
    }
    let auth = match res.auth {
        ProviderAuthWire::Credentialed => AuthPresence::Credentialed,
        ProviderAuthWire::Unauthenticated
        | ProviderAuthWire::AuthRequired
        | ProviderAuthWire::AuthRejected => AuthPresence::Unauthenticated,
    };
    let models: Vec<DiscoveredModel> = res
        .models
        .into_iter()
        .filter(|m| !m.id.trim().is_empty())
        .map(map_discovered_model)
        .collect();
    if models.is_empty() {
        ProviderDiscoveryOutcome::Empty { auth }
    } else {
        ProviderDiscoveryOutcome::Discovered { models, auth }
    }
}

struct ProcessFacts(Arc<ProcessProviderKind>);
struct ProcessFactsOnlyDecoder;

fn facts_only_err() -> ProviderError {
    ProviderError::Decode("process provider requires ProcessProvider transport".into())
}

impl Protocol for ProcessFacts {
    fn kind(&self) -> &str {
        &self.0.info.kind
    }
    fn description(&self) -> &str {
        &self.0.info.description
    }
    fn min_output_tokens(&self) -> u32 {
        self.0.info.min_output_tokens.max(1)
    }
    fn supports_prompt_cache(&self) -> bool {
        self.0.info.prompt_cache
    }
    fn supports_tool_images(&self) -> bool {
        self.0.info.tool_images
    }
    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        self.0.replay
    }
    fn models_url(&self, _: &str) -> Result<String, CatalogFailure> {
        Err(CatalogFailure::Schema)
    }
    fn encode(&self, _: &CompletionRequest) -> Result<serde_json::Value, ProviderError> {
        Err(facts_only_err())
    }
    fn decoder(&self, _: SessionId, _: MessageId, _: Option<ReasoningEffort>) -> Box<dyn Decoder> {
        Box::new(ProcessFactsOnlyDecoder)
    }
}

impl Decoder for ProcessFactsOnlyDecoder {
    fn push(&mut self, _: &str) -> Result<Vec<Event>, ProviderError> {
        Err(facts_only_err())
    }
    fn finish(&mut self) -> Result<Vec<Event>, ProviderError> {
        Err(facts_only_err())
    }
}

#[derive(Default)]
struct ProcessRouteModel {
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

pub struct ProcessProvider {
    id: String,
    kind: Arc<ProcessProviderKind>,
    route_kind: String,
    base_url: String,
    credential: Option<RouteCredential>,
    credential_resolver: Option<CredentialResolver>,
    auth_refresher: Option<AuthRefresher>,
    account_resolver: Option<AccountResolver>,
    account_refresher: Option<AccountRefresher>,
    account_lister: Option<AccountLister>,
    response_header_timeout: Duration,
    stream_idle_timeout: Duration,
    retry: RetryConfig,
    proxy: Option<String>,
    models: HashMap<String, ProcessRouteModel>,
    has_reasoning_variants: bool,
    prompt_caching: bool,
    caps: Capabilities,
    catalog_source: ModelCatalogSource,
}

macro_rules! process_setters {
    (opt { $($fn:ident -> $field:ident : $ty:ty;)* } val { $($vfn:ident -> $vfield:ident : $vty:ty;)* } map { $($mfn:ident -> $mfield:ident : $mty:ty;)* }) => {
        $(#[must_use] pub fn $fn(mut self, v: $ty) -> Self { self.$field = Some(v); self })*
        $(#[must_use] pub fn $vfn(mut self, v: $vty) -> Self { self.$vfield = v; self })*
        $(#[must_use] pub fn $mfn(self, i: impl IntoIterator<Item = (String, $mty)>) -> Self { self.set_m(i, |r, v| r.$mfield = v) })*
    };
}

impl ProcessProvider {
    #[must_use]
    pub fn new(
        id: impl Into<String>,
        kind: Arc<ProcessProviderKind>,
        route_kind: Option<&str>,
        base_url: &str,
        credential: Option<RouteCredential>,
        models: impl IntoIterator<Item = String>,
    ) -> Self {
        let prompt_caching = kind.info.prompt_cache;
        Self {
            id: id.into(),
            route_kind: route_kind.unwrap_or(kind.kind()).to_owned(),
            kind,
            base_url: base_url.trim_end_matches('/').to_owned(),
            credential: credential.filter(|c| !c.token().is_empty()),
            credential_resolver: None,
            auth_refresher: None,
            account_resolver: None,
            account_refresher: None,
            account_lister: None,
            response_header_timeout: DEFAULT_STREAM_START_TIMEOUT,
            stream_idle_timeout: DEFAULT_STREAM_IDLE_TIMEOUT,
            retry: RetryConfig::default(),
            proxy: None,
            models: models
                .into_iter()
                .map(|m| {
                    (
                        m,
                        ProcessRouteModel {
                            served: true,
                            ..ProcessRouteModel::default()
                        },
                    )
                })
                .collect(),
            has_reasoning_variants: false,
            prompt_caching,
            caps: Capabilities {
                streaming_tool_calls: true,
                usage_reporting: true,
                reasoning_request: true,
                prompt_caching,
                max_context: 200_000,
                max_output: 0,
                ..Capabilities::default()
            },
            catalog_source: ModelCatalogSource::Configured,
        }
    }

    process_setters! {
        opt {
            with_credential_resolver -> credential_resolver: CredentialResolver;
            with_auth_refresher -> auth_refresher: AuthRefresher;
            with_account_resolver -> account_resolver: AccountResolver;
            with_account_refresher -> account_refresher: AccountRefresher;
            with_account_lister -> account_lister: AccountLister;
        }
        val {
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

    /// Tells the bundle process to send this route's requests through an
    /// `http(s)://` proxy (the process does its own HTTP).
    #[must_use]
    pub fn with_proxy(mut self, proxy: Option<String>) -> Self {
        self.proxy = proxy;
        self
    }

    #[must_use]
    pub fn with_prompt_cache(mut self, enabled: bool) -> Self {
        self.prompt_caching = enabled && self.kind.info.prompt_cache;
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
        mut f: impl FnMut(&mut ProcessRouteModel, Option<T>),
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
        self.kind.kind()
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

    fn caps_for_model(&self, row: Option<&ProcessRouteModel>) -> Capabilities {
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

    fn resolve_model(
        &self,
        model: &ModelRef,
        max_out: Option<u32>,
    ) -> (
        Option<&ProcessRouteModel>,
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
        row: Option<&ProcessRouteModel>,
    ) -> ModelCompat {
        let Some(row) = row else {
            return ModelCompat::default();
        };
        let reg = crate::provider::registry::embedded_registry();
        let mut compat = reg
            .get(self.kind.kind(), model.as_str())
            .or_else(|| reg.get("deepseek", model.as_str()))
            .map_or_else(ModelCompat::default, |m| m.compat.clone());
        compat.overlay(&row.metadata.compat);
        let orig = std::mem::take(headers);
        *headers = compat.headers.clone();
        headers.extend(orig);
        compat.headers.clear();
        compat
    }

    fn effective_base_url<'a>(&'a self, resolved: &'a ResolvedAccount) -> &'a str {
        resolved
            .base_url_override
            .as_deref()
            .unwrap_or(&self.base_url)
    }

    async fn resolve_account(
        &self,
        selector: Option<&str>,
    ) -> Result<ResolvedAccount, ProviderError> {
        if let Some(resolver) = &self.account_resolver {
            return resolver(selector.map(str::to_owned)).await;
        }
        let (credential, session_headers) = if let Some(resolver) = &self.credential_resolver {
            resolver().await?
        } else {
            (self.credential.clone(), false)
        };
        Ok(ResolvedAccount {
            account_key: selector.unwrap_or("default").to_owned(),
            credential,
            session_headers,
            base_url_override: None,
            extra_headers: BTreeMap::new(),
        })
    }

    pub async fn stream_batches(
        &self,
        req: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<BatchEventStream, ProviderError> {
        let (row, served_model, output_limit, max_output_tokens, images) =
            self.resolve_model(&req.model, req.max_output_tokens);
        let mut headers = req.headers.clone();
        let compat = self.apply_compat(&served_model, &mut headers, row);
        let compat_json =
            serde_json::to_value(&compat).map_err(|e| ProviderError::Http(e.to_string()))?;
        let prompt_cache = row
            .and_then(|r| r.metadata.prompt_cache)
            .unwrap_or(self.prompt_caching);
        let reasoning_effort = req.reasoning.map(|e| e.as_str().to_owned());

        // Pin resolved account, effective base_url, and bound headers ONCE for this attempt.
        let pinned = self
            .resolve_account(req.account_selector.as_deref())
            .await?;
        let pinned_base_url = self.effective_base_url(&pinned).to_owned();
        let mut current = pinned.clone();

        let max_attempts = self.retry.max_attempts.max(1);
        let max_transient = if req.skip_transient_retry {
            1
        } else {
            max_attempts
        };
        let started = Instant::now();
        let mut auth_recovered = false;
        let mut attempt = 0usize;

        loop {
            let mut merged_headers = current.extra_headers.clone();
            merged_headers.extend(headers.iter().map(|(k, v)| (k.clone(), v.clone())));
            let has_explicit_auth = merged_headers
                .keys()
                .any(|k| k.eq_ignore_ascii_case("authorization"));
            let attempted = (!has_explicit_auth)
                .then(|| current.credential.as_ref().map(|c| c.token.clone()))
                .flatten();
            let wire_cred = current
                .credential
                .as_ref()
                .filter(|c| !c.token().is_empty())
                .map(|c| ProviderCredentialWire {
                    token: c.token().to_owned(),
                    account_id: c.account_id.clone(),
                    oauth_type: c.oauth_type.clone(),
                });
            let params = ProviderStreamStartParams {
                stream_id: Uuid::new_v4().to_string(),
                kind: self.route_kind.clone(),
                provider_id: self.id.clone(),
                base_url: pinned_base_url.clone(),
                credential: wire_cred,
                session,
                message,
                model: served_model.as_str().to_owned(),
                system: req.system.clone(),
                messages: req.messages.clone(),
                tools: req.tools.clone(),
                temperature: req.temperature,
                max_output_tokens,
                output_limit,
                reasoning_effort: reasoning_effort.clone(),
                images,
                prompt_cache,
                headers: merged_headers,
                compat: compat_json.clone(),
                proxy: self.proxy.clone(),
            };

            let start_result = self
                .kind
                .conn
                .start_provider_stream(params, self.response_header_timeout)
                .await
                .map_err(|e| map_plugin_error(&self.id, e));

            let error = match start_result {
                Ok(mut handle) => {
                    match timeout(self.stream_idle_timeout, handle.recv()).await {
                        Ok(Some(ProviderStreamFrame::Events(first))) => {
                            return Ok(stream_from_handle(
                                handle,
                                first,
                                self.stream_idle_timeout,
                                self.id.clone(),
                            ));
                        }
                        Ok(Some(ProviderStreamFrame::End(None))) => {
                            return Ok(Box::pin(stream::empty()));
                        }
                        Ok(Some(ProviderStreamFrame::End(Some(wire_err)))) => {
                            map_wire_error(&self.id, wire_err)
                        }
                        Ok(Some(ProviderStreamFrame::Closed(reason))) => {
                            ProviderError::Transport(format!("provider process closed: {reason}"))
                        }
                        Ok(None) => ProviderError::Transport(
                            "provider process stream closed unexpectedly".into(),
                        ),
                        Err(_) => {
                            // Dropping `handle` emits `provider/stream_cancel`.
                            drop(handle);
                            ProviderError::Transport(format!(
                                "provider stream idle for {:#?} before first event",
                                self.stream_idle_timeout
                            ))
                        }
                    }
                }
                Err(err) => err,
            };

            let can_refresh = if self.account_resolver.is_some() {
                self.account_refresher.is_some() && pinned.account_key != "default"
            } else {
                self.account_refresher.is_some() || self.auth_refresher.is_some()
            };
            if !auth_recovered
                && matches!(
                    error,
                    ProviderError::HttpStatus {
                        status: 401 | 403,
                        ..
                    }
                )
                && (attempt + 1 < max_attempts || req.skip_transient_retry)
                && can_refresh
                && let Some(stale) = attempted
            {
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
                                "pinned account binding changed during auth refresh".into(),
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

            if attempt + 1 >= max_transient || !error.is_retryable_before_stream() {
                if attempt > 0 && error.is_retryable_before_stream() {
                    let detail = format!(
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
                            message: format!("{detail}: {message}"),
                            retry_after,
                        },
                        ProviderError::Transport(m) => {
                            ProviderError::Transport(format!("{detail}: {m}"))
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

#[async_trait]
impl Provider for ProcessProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn capabilities(&self, m: &ModelRef) -> Option<Capabilities> {
        Some(self.caps_for_model(self.models.get(self.served_model_name(m)?)))
    }

    fn sends_tool_images(&self, c: &Capabilities) -> bool {
        self.kind.info.tool_images && c.image_input != Some(false)
    }

    fn reasoning_replay_policy(&self) -> ReasoningReplayPolicy {
        self.kind.replay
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
                    || self.kind.reasoning_variant_labels().iter().any(|v| ok(v)),
                    |vs| vs.iter().any(|v| ok(v)),
                ),
        )
    }

    fn catalog(&self) -> Vec<ProviderModel> {
        let def: Vec<String> = if self.caps.reasoning_request {
            self.kind.reasoning_variant_labels().to_vec()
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
        self.account_lister
            .as_ref()
            .map_or_else(Vec::new, |lister| lister())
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
}

struct StreamState {
    handle: Option<ProviderStreamHandle>,
    first: Option<Vec<Event>>,
    idle_timeout: Duration,
    provider_id: String,
    done: bool,
}

fn stream_from_handle(
    handle: ProviderStreamHandle,
    first: Vec<Event>,
    idle_timeout: Duration,
    provider_id: String,
) -> BatchEventStream {
    let state = StreamState {
        handle: Some(handle),
        first: (!first.is_empty()).then_some(first),
        idle_timeout,
        provider_id,
        done: false,
    };
    Box::pin(stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        if let Some(batch) = st.first.take() {
            return Some((Ok(batch), st));
        }
        loop {
            let handle = st.handle.as_mut()?;
            match timeout(st.idle_timeout, handle.recv()).await {
                Ok(Some(ProviderStreamFrame::Events(evs))) => {
                    if evs.is_empty() {
                        continue;
                    }
                    return Some((Ok(evs), st));
                }
                Ok(Some(ProviderStreamFrame::End(None))) => {
                    return None;
                }
                Ok(Some(ProviderStreamFrame::End(Some(wire_err)))) => {
                    st.done = true;
                    st.handle = None;
                    return Some((Err(map_wire_error(&st.provider_id, wire_err)), st));
                }
                Ok(Some(ProviderStreamFrame::Closed(reason))) => {
                    st.done = true;
                    st.handle = None;
                    return Some((
                        Err(ProviderError::StreamInterrupted(format!(
                            "provider process closed: {reason}"
                        ))),
                        st,
                    ));
                }
                Ok(None) => {
                    st.done = true;
                    st.handle = None;
                    return Some((
                        Err(ProviderError::StreamInterrupted(
                            "provider stream closed before end".into(),
                        )),
                        st,
                    ));
                }
                Err(_) => {
                    st.done = true;
                    st.handle = None; // drops handle -> sends provider/stream_cancel
                    return Some((
                        Err(ProviderError::StreamInterrupted(format!(
                            "provider stream idle for {:#?}",
                            st.idle_timeout
                        ))),
                        st,
                    ));
                }
            }
        }
    }))
}

fn map_wire_error(provider_id: &str, err: ProviderWireError) -> ProviderError {
    match err.kind {
        ProviderWireErrorKind::HttpStatus => ProviderError::HttpStatus {
            status: err.status.unwrap_or(500),
            message: err.message,
            retry_after: err.retry_after_ms.map(Duration::from_millis),
        },
        ProviderWireErrorKind::AuthExpired => ProviderError::AuthExpired {
            provider: provider_id.to_owned(),
            hint: err.message,
        },
        ProviderWireErrorKind::Transport => ProviderError::Transport(err.message),
        ProviderWireErrorKind::StreamInterrupted => ProviderError::StreamInterrupted(err.message),
        ProviderWireErrorKind::Decode => ProviderError::Decode(err.message),
        ProviderWireErrorKind::Incompatible => ProviderError::Incompatible(err.message),
        ProviderWireErrorKind::Http => ProviderError::Http(err.message),
    }
}

fn map_plugin_error(provider_id: &str, err: PluginError) -> ProviderError {
    match err {
        PluginError::Rpc {
            message,
            data: Some(data),
            ..
        } => match serde_json::from_value::<ProviderWireError>(data) {
            Ok(wire) => map_wire_error(provider_id, wire),
            Err(_) => ProviderError::Http(message),
        },
        PluginError::Rpc { message, .. } => ProviderError::Http(message),
        PluginError::Timeout { method } => {
            ProviderError::Transport(format!("provider RPC timed out: {method}"))
        }
        PluginError::Closed | PluginError::Io(_) | PluginError::Overloaded => {
            ProviderError::Transport(err.to_string())
        }
        other => ProviderError::Http(other.to_string()),
    }
}

fn map_catalog_error(err: ProviderModelsErrorWire) -> CatalogFailure {
    match err.kind {
        ProviderCatalogErrorKindWire::Transport => CatalogFailure::Transport,
        ProviderCatalogErrorKindWire::Timeout => CatalogFailure::Timeout,
        ProviderCatalogErrorKindWire::HttpStatus => CatalogFailure::HttpStatus {
            status: err.status.unwrap_or(500),
        },
        ProviderCatalogErrorKindWire::Decode => CatalogFailure::Decode,
        ProviderCatalogErrorKindWire::Schema => CatalogFailure::Schema,
        ProviderCatalogErrorKindWire::InvalidUrl => CatalogFailure::InvalidUrl,
    }
}

fn map_discovered_model(m: ProviderDiscoveredModelWire) -> DiscoveredModel {
    DiscoveredModel {
        id: m.id,
        reasoning_default: m.reasoning_default,
        reasoning_variants: m.reasoning_variants,
        display_name: m.display_name,
        context_limit: m.context_limit,
        output_limit: m.output_limit,
        tools: m.tools,
        image_input: m.image_input,
        cost: m
            .cost
            .and_then(|c| ModelCost::checked(c.input, c.output, c.cache_read, c.cache_write)),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    #[test]
    fn parse_manual_oauth_code_accepts_hash_and_callback_with_matching_state() {
        use super::parse_manual_oauth_code;

        for (raw, code) in [
            ("abc123#st-1\n", "abc123"),
            (
                "http://localhost:53692/callback?code=urlcode&state=st-1",
                "urlcode",
            ),
        ] {
            assert_eq!(
                parse_manual_oauth_code(raw, "st-1").unwrap(),
                (code.into(), "st-1".into()),
            );
        }
    }

    #[test]
    fn parse_manual_oauth_code_rejects_missing_empty_and_mismatched_state() {
        use super::parse_manual_oauth_code;

        for raw in [
            "   ",
            "abc123",
            "abc123#",
            "#st-1",
            "abc123#wrong",
            "http://localhost/callback?code=urlcode",
            "http://localhost/callback?code=urlcode&state=",
            "http://localhost/callback?code=urlcode&state=wrong",
        ] {
            let error = parse_manual_oauth_code(raw, "st-1").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Paste code#state or the full callback URL")
            );
        }

        let error = parse_manual_oauth_code(
            "http://localhost/callback?error=access_denied&state=st-1",
            "st-1",
        )
        .unwrap_err();
        assert!(error.to_string().contains("access_denied"));
    }
    const DUPLICATE_CALLBACK_QUERIES: [(&str, &str); 4] = [
        ("code=good&code=bogus&state=st-1", "code"),
        ("code=bogus&code=good&state=st-1", "code"),
        ("code=good&state=st-1&state=bogus", "state"),
        ("code=good&state=bogus&state=st-1", "state"),
    ];

    #[test]
    fn parse_manual_oauth_code_rejects_duplicate_callback_parameters() {
        for (query, field) in DUPLICATE_CALLBACK_QUERIES {
            let url = format!("http://localhost/callback?{query}");
            let error = super::parse_manual_oauth_code(&url, "st-1").unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("Duplicate OAuth callback `{field}` parameter."))
            );
        }
    }

    #[tokio::test]
    async fn loopback_oauth_rejects_duplicate_callback_parameters() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let callback = format!("http://{}/callback", listener.local_addr().unwrap());
        let accept = tokio::spawn(async move {
            super::accept_loopback_callback(listener, "/callback", "st-1").await
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        for (query, field) in DUPLICATE_CALLBACK_QUERIES {
            let response = client
                .get(format!("{callback}?{query}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400);
            assert_eq!(
                response.text().await.unwrap(),
                format!("Duplicate OAuth callback `{field}` parameter."),
            );
        }
        let response = client
            .get(format!("{callback}?code=good&state=st-1"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            accept.await.unwrap().unwrap(),
            ("good".into(), "st-1".into())
        );
    }
}
