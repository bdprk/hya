//! Interactive OAuth login, token refresh, and catalog preview.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::app::auth::{
    AccountLogout, AuthCredential, CachedAuth, JsonFileCredentialStore, SaveAccountMode,
    SaveAccountOptions, merge_account_headers,
};
use crate::app::config::{self};
use crate::app::provider_kinds::ProviderKinds;
pub(crate) use crate::provider::OAuthError;
use crate::provider::{
    ExposeSecret, OAuthCredential, OAuthHttpClient, OAuthLoginRequest, ProviderAuthFlow,
    ReqwestOAuthHttpClient, SecretString,
};

const DEFAULT_SKEW: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

fn default_oauth_http() -> Result<Arc<dyn OAuthHttpClient>, OAuthError> {
    static CLIENT: OnceLock<Arc<dyn OAuthHttpClient>> = OnceLock::new();
    if let Some(c) = CLIENT.get() {
        return Ok(Arc::clone(c));
    }
    let built: Arc<dyn OAuthHttpClient> = Arc::new(ReqwestOAuthHttpClient::new()?);
    Ok(Arc::clone(CLIENT.get_or_init(|| built)))
}

/// The HTTP client for a provider's OAuth calls: the shared one, or one that
/// sends through the provider's `proxy`.
///
/// * `proxy` - the provider's `proxy` URL.
fn oauth_http(proxy: Option<&str>) -> Result<Arc<dyn OAuthHttpClient>, OAuthError> {
    match proxy {
        None => default_oauth_http(),
        Some(p) => Ok(Arc::new(ReqwestOAuthHttpClient::with_proxy(Some(p))?)),
    }
}

pub(crate) fn decode_jwt_payload(token: &str) -> Option<serde_json::Value> {
    use base64::Engine as _;
    let p = token.split('.').nth(1)?;
    let b = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(p)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(p))
        .ok()?;
    serde_json::from_slice(&b).ok()
}

pub(crate) fn id_token_email(id_token: &str) -> Option<String> {
    Some(
        decode_jwt_payload(id_token)?
            .get("email")?
            .as_str()?
            .to_owned(),
    )
}

pub(crate) fn parse_expires_at(
    expires_at: &str,
) -> Result<chrono::DateTime<chrono::FixedOffset>, OAuthError> {
    chrono::DateTime::parse_from_rfc3339(expires_at)
        .map_err(|e| OAuthError::Protocol(format!("invalid expires_at '{expires_at}': {e}")))
}

pub(crate) fn is_expired(expires_at: &str, skew: Duration) -> Result<bool, OAuthError> {
    let exp = parse_expires_at(expires_at)?;
    let skew = chrono::TimeDelta::from_std(skew)
        .map_err(|_| OAuthError::Protocol("invalid refresh skew".into()))?;
    Ok(chrono::Utc::now() >= exp - skew)
}

#[derive(Debug, Clone)]
pub(crate) struct OAuthLoginOptions {
    pub provider: String,
    pub oauth_type: String,
    pub account: Option<u32>,
    pub new_account: bool,
    pub label: Option<String>,
    pub loopback: bool,
    pub browser: Option<bool>,
    pub model: Option<String>,
    pub base_url: Option<String>,
    /// `http(s)://` proxy for the sign-in's HTTP; written to the provider's
    /// `models.toml` entry. `None` uses the entry's own `proxy`, if any.
    /// Secret because the URL may carry credentials.
    pub proxy: Option<SecretString>,
    pub auth_dir: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
    pub timeout: Duration,
    /// Shows the flow's steps to the person: the terminal for the CLI, the
    /// API client for the server.
    pub interaction: Arc<dyn crate::provider::login::LoginInteraction>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OAuthLoginResult {
    pub provider: String,
    pub oauth_type: String,
    pub kind: String,
    pub auth_path: PathBuf,
    pub account: u32,
    pub config_path: PathBuf,
    pub provider_base_url: Option<String>,
    pub endpoint: String,
    pub model: String,
    pub models: Vec<String>,
    pub models_from_catalog: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OAuthStatus {
    pub provider: String,
    pub account: u32,
    pub label: Option<String>,
    pub base_url: Option<String>,
    pub active: bool,
    pub signed_in: bool,
    pub kind: String,
    pub oauth_type: Option<String>,
    pub expires_at: Option<String>,
    pub expired: bool,
    pub account_id: Option<String>,
    pub email: Option<String>,
}

pub(crate) async fn login(
    opts: OAuthLoginOptions,
    kinds: &ProviderKinds,
) -> Result<OAuthLoginResult, OAuthError> {
    login_if_active(opts, kinds, || true).await
}

pub(super) async fn login_if_active(
    opts: OAuthLoginOptions,
    kinds: &ProviderKinds,
    begin_save: impl FnOnce() -> bool,
) -> Result<OAuthLoginResult, OAuthError> {
    let p = opts.provider.trim();
    if p.is_empty() {
        return Err(OAuthError::Protocol(
            "provider name must not be empty".into(),
        ));
    }
    crate::app::auth::validate_provider_id(p).map_err(|e| OAuthError::Protocol(e.to_string()))?;
    if let Some(ref lbl) = opts.label {
        crate::app::auth::validate_account_label(lbl)
            .map_err(|e| OAuthError::Config(e.to_string()))?;
    }
    if let Some(ref url) = opts.base_url {
        config::validate_base_url(url).map_err(OAuthError::Config)?;
    }
    let config_error = |e: anyhow::Error| OAuthError::Config(format!("{e:#}"));
    let config_path = opts
        .config_path
        .clone()
        .unwrap_or_else(config::expected_config_path);
    // The sign-in's own HTTP goes through the proxy being saved, or else
    // through the one the provider's entry already has.
    let new_proxy =
        config::validated_proxy(p, opts.proxy.as_ref().map(|s| s.expose_secret().as_str()))
            .map_err(config_error)?;
    let proxy = match &new_proxy {
        Some(px) => Some(px.clone()),
        None => config::configured_proxy(&config_path, p).map_err(config_error)?,
    };
    let Some(crate::provider::OAuthKind { protocol, flow }) = kinds.oauth_kind(&opts.oauth_type)
    else {
        let sup = kinds.oauth_types().collect::<Vec<_>>().join(", ");
        let unavail = config::unavailable_provider_bundles(kinds);
        let tail = if sup.is_empty() {
            "no OAuth types are registered in the active bundle selection".into()
        } else {
            format!("supported: {sup}")
        };
        return Err(OAuthError::Protocol(format!(
            "unknown OAuth type `{}`; {tail}{unavail}",
            opts.oauth_type
        )));
    };
    if opts.loopback && !flow.supports_loopback() {
        return Err(OAuthError::Protocol(format!(
            "--loopback is not supported for --type {}",
            flow.oauth_type()
        )));
    }
    let auth_path = opts
        .auth_dir
        .as_deref()
        .map(crate::app::auth::auth_file_in)
        .or_else(crate::app::auth::auth_file_path)
        .ok_or_else(|| OAuthError::Config(crate::app::auth::MISSING_DATA_DIR.into()))?;
    let store = JsonFileCredentialStore::new(auth_path.clone());
    let selected = match opts.account {
        Some(id) => Some(
            store
                .accounts(p)?
                .into_iter()
                .find(|a| a.id == id)
                .ok_or_else(|| {
                    OAuthError::Config(format!("`{p}` has no account {id} (see `hya auth list`)"))
                })?,
        ),
        None => None,
    };
    let (client_id, login_hint, id_token_hint, identity) = match selected.as_ref() {
        Some(a) => match &a.credential {
            AuthCredential::OAuth(o) if o.oauth_type == flow.oauth_type() => (
                o.client_id.clone(),
                o.id_token.as_deref().and_then(id_token_email),
                o.id_token.clone().map(SecretString::new),
                crate::app::auth::account_identity(o),
            ),
            AuthCredential::SignedOut(s) if s.oauth_type == flow.oauth_type() => (
                Some(s.client_id.clone()),
                s.email.clone(),
                None,
                s.account_id.clone().or_else(|| s.email.clone()),
            ),
            _ => {
                return Err(OAuthError::Config(format!(
                    "account {} of `{p}` is not a {} account",
                    a.id,
                    flow.oauth_type()
                )));
            }
        },
        None => (None, None, None, None),
    };
    let req = OAuthLoginRequest {
        client_id,
        login_hint,
        id_token_hint,
        loopback: opts.loopback,
        browser: opts.browser,
        timeout: opts.timeout,
        interaction: Arc::clone(&opts.interaction),
    };
    let cred = flow.login(req, oauth_http(proxy.as_deref())?).await?;
    if let (Some(account), Some(was)) = (selected.as_ref(), identity) {
        let now = crate::app::auth::account_identity(&cred);
        if now.as_ref() != Some(&was) {
            return Err(OAuthError::Protocol(format!(
                "signed in as `{}`, but account {} of `{p}` is `{was}`; nothing was saved. Sign in as `{was}`, or omit --account to add an account",
                now.unwrap_or_else(|| "an unidentified account".into()),
                account.id
            )));
        }
    }
    let auth_cred = AuthCredential::OAuth(cred.clone());
    let kind = protocol.kind().to_owned();
    let base_url = opts
        .base_url
        .clone()
        .unwrap_or_else(|| flow.default_base_url().into());
    if !begin_save() {
        return Err(OAuthError::Protocol("the sign-in was cancelled".into()));
    }
    let (provider_config, saved) = config::with_oauth_provider(
        &config_path,
        kinds,
        p,
        &kind,
        &base_url,
        new_proxy.as_deref(),
        |provider, pending| {
            let normalized = |url: &str| reqwest::Url::parse(url.trim_end_matches('/')).ok();
            let login_url = normalized(&base_url);
            let needs_fallback = opts.base_url.is_none()
                && (login_url.is_none()
                    || provider.base_url.as_deref().and_then(normalized) != login_url);
            store.save_login(
                p,
                &auth_cred,
                SaveAccountOptions {
                    mode: if opts.new_account {
                        SaveAccountMode::InsertNew
                    } else {
                        SaveAccountMode::ReplaceOrInsert
                    },
                    label: opts.label,
                    base_url: opts.base_url,
                    headers: Default::default(),
                },
                opts.account,
                needs_fallback.then_some(&base_url),
                pending.map(|file| (provider.path.as_path(), file)),
            )
        },
    )?;
    if let Some(k) = provider_config.kind.filter(|k| *k != kind) {
        eprintln!(
            "hya: provider `{p}` in models.toml has kind `{k}`; OAuth login uses `{kind}`. The provider entry was left unchanged"
        );
    }
    let base_url = saved
        .base_url
        .or_else(|| provider_config.base_url.clone())
        .unwrap_or(base_url);
    let headers = merge_account_headers(provider_config.headers.iter().chain(&saved.headers));
    let preferred = opts.model.unwrap_or_else(|| flow.default_model().into());
    let rc = Some(
        crate::provider::RouteCredential::new(cred.access_token, cred.account_id)
            .with_oauth_type(Some(cred.oauth_type)),
    );
    let (models, models_from_catalog) = match config::discover_raw(
        kinds,
        "oauth-preview",
        None,
        Arc::clone(protocol),
        &base_url,
        rc,
        &headers,
        provider_config.proxy.as_deref(),
    )
    .await
    {
        crate::provider::ProviderDiscoveryOutcome::Discovered { models, .. }
            if !models.is_empty() =>
        {
            (models.into_iter().map(|m| m.id).collect::<Vec<_>>(), true)
        }
        _ => {
            eprintln!("hya: could not fetch model catalog; startup will retry discovery");
            (Vec::new(), false)
        }
    };
    let model = models.first().cloned().unwrap_or(preferred);
    Ok(OAuthLoginResult {
        provider: p.into(),
        oauth_type: flow.oauth_type().into(),
        kind,
        auth_path,
        account: saved.id,
        config_path: provider_config.path,
        provider_base_url: provider_config.base_url,
        endpoint: base_url,
        model,
        models,
        models_from_catalog,
    })
}

pub(crate) async fn logout(
    account: AccountLogout<'_>,
    forget: bool,
    kinds: Option<&ProviderKinds>,
    config_path: &std::path::Path,
    provider: &str,
) -> std::io::Result<Option<&'static str>> {
    logout_with_http(account, forget, kinds, || {
        let proxy = config::configured_proxy(config_path, provider)
            .map_err(|e| OAuthError::Config(e.to_string()))?;
        oauth_http(proxy.as_deref())
    })
    .await
}

pub(crate) async fn logout_with_http(
    account: AccountLogout<'_>,
    forget: bool,
    kinds: Option<&ProviderKinds>,
    http: impl FnOnce() -> Result<Arc<dyn OAuthHttpClient>, OAuthError>,
) -> std::io::Result<Option<&'static str>> {
    let mut warning = None;
    if let Some(cred) = account.credential().oauth() {
        let chatgpt = cred.oauth_type == "chatgpt-plan";
        let unconfirmed = if chatgpt {
            "remote revocation was not confirmed. You can disconnect the app in ChatGPT Settings."
        } else {
            "remote revocation was not confirmed. You can disconnect the app in your provider's account settings."
        };
        warning = match kinds.and_then(|k| k.auth_flow(&cred.oauth_type)) {
            None if chatgpt => Some(
                "remote revocation could not be attempted because the OAuth flow was unavailable. You can disconnect the app in ChatGPT Settings.",
            ),
            None => Some(
                "remote revocation could not be attempted because the OAuth flow was unavailable. You can disconnect the app in your provider's account settings.",
            ),
            Some(flow) if !flow.supports_revoke() => chatgpt.then_some(unconfirmed),
            Some(flow) => match http() {
                Ok(http) => flow.revoke(cred, http).await.err().map(|_| unconfirmed),
                Err(_) => Some(unconfirmed),
            },
        };
    }
    account.finish(forget)?;
    Ok(warning)
}

fn verify_type(p: &str, exp: &str, act: &str) -> Result<(), OAuthError> {
    if act != exp {
        Err(OAuthError::TypeMismatch {
            provider: p.into(),
            expected: exp.into(),
            actual: act.into(),
        })
    } else {
        Ok(())
    }
}

fn needs_login(p: &str, ot: &str) -> OAuthError {
    OAuthError::NeedsLogin {
        provider: p.into(),
        oauth_type: ot.into(),
        reason: "no saved credentials".into(),
    }
}

fn unwrap_usable<'a>(
    cred: &'a AuthCredential,
    p: &str,
    exp: &str,
) -> Result<Result<SecretString, &'a OAuthCredential>, OAuthError> {
    match cred {
        AuthCredential::Api { token } => Ok(Ok(SecretString::new(token.clone()))),
        AuthCredential::OAuth(o) => {
            verify_type(p, exp, &o.oauth_type)?;
            Ok(Err(o))
        }
        AuthCredential::SignedOut(_) => unreachable!("cached usable credential"),
    }
}

#[cfg(test)]
pub(crate) async fn ensure_token(
    auth: &CachedAuth,
    p: &str,
    flow: &dyn ProviderAuthFlow,
    stale: Option<&str>,
) -> Result<SecretString, OAuthError> {
    ensure_token_for(auth, p, None, flow, stale, None).await
}

pub(crate) async fn ensure_token_for(
    auth: &CachedAuth,
    p: &str,
    account_ref: Option<&str>,
    flow: &dyn ProviderAuthFlow,
    stale: Option<&str>,
    proxy: Option<&str>,
) -> Result<SecretString, OAuthError> {
    let exp = flow.oauth_type();
    let initial = match auth.credential_for(p, account_ref, stale.is_some())? {
        Some(c) => Some(c),
        None => auth.credential_for(p, account_ref, true)?,
    }
    .ok_or_else(|| needs_login(p, exp))?;
    let account_id = initial.id();
    if stale.is_none() {
        match unwrap_usable(initial.credential(), p, exp)? {
            Ok(tok) => return Ok(tok),
            Err(o) if !initial.expired(DEFAULT_SKEW)? => {
                return Ok(SecretString::new(o.access_token.clone()));
            }
            Err(_) => {}
        }
    }
    let lock = auth.refresh_lock_for(p, account_id);
    let _guard = lock.lock().await;
    let id_str = account_id.to_string();
    let latest = auth
        .credential_for(p, Some(id_str.as_str()), stale.is_some())?
        .ok_or_else(|| needs_login(p, exp))?;
    let oauth = match unwrap_usable(latest.credential(), p, exp)? {
        Ok(tok) => return Ok(tok),
        Err(o) => o,
    };
    let needs_refresh = match stale {
        Some(s) => s == oauth.access_token,
        None => latest.expired(DEFAULT_SKEW)?,
    };
    if !needs_refresh {
        return Ok(SecretString::new(oauth.access_token.clone()));
    }
    let outcome = match flow.refresh(oauth, oauth_http(proxy)?).await {
        Ok(mut c) => {
            verify_type(p, exp, &c.oauth_type)?;
            if c.account_id.is_none() {
                c.account_id = oauth.account_id.clone();
            }
            let access = SecretString::new(c.access_token.clone());
            if auth
                .store()
                .save_refresh_for(p, Some(account_id), oauth, c)?
            {
                return Ok(access);
            }
            needs_login(p, exp)
        }
        Err(OAuthError::NeedsLogin {
            oauth_type, reason, ..
        }) => OAuthError::NeedsLogin {
            provider: p.into(),
            oauth_type,
            reason,
        },
        Err(OAuthError::TypeMismatch {
            expected, actual, ..
        }) => {
            return Err(OAuthError::TypeMismatch {
                provider: p.into(),
                expected,
                actual,
            });
        }
        Err(OAuthError::Entitlement { detail, .. }) => {
            return Err(OAuthError::Entitlement {
                provider: p.into(),
                detail,
            });
        }
        Err(e) => return Err(e),
    };
    match auth
        .credential_for(p, Some(id_str.as_str()), true)?
        .as_deref()
        .map(|entry| unwrap_usable(entry.credential(), p, exp))
        .transpose()?
    {
        Some(Ok(tok)) => Ok(tok),
        Some(Err(cur)) if cur.access_token != oauth.access_token => {
            Ok(SecretString::new(cur.access_token.clone()))
        }
        _ => Err(outcome),
    }
}

pub(crate) fn oauth_status_in(
    dir: &Path,
    provider: Option<&str>,
) -> Result<Vec<OAuthStatus>, OAuthError> {
    let ps = match provider {
        Some(p) => vec![p.to_owned()],
        None => crate::app::auth::list_tokens_in(dir)?,
    };
    let mut out = Vec::new();
    for p in ps {
        for a in crate::app::auth::accounts_in(dir, &p)? {
            let mut s = OAuthStatus {
                provider: p.clone(),
                account: a.id,
                label: a.label,
                base_url: a.base_url,
                active: a.active,
                signed_in: a.credential.signed_in(),
                kind: "api".into(),
                oauth_type: None,
                expires_at: None,
                expired: false,
                account_id: None,
                email: None,
            };
            match a.credential {
                AuthCredential::OAuth(o) => {
                    s.kind = "oauth".into();
                    s.expired = is_expired(&o.expires_at, Duration::ZERO).unwrap_or(true);
                    s.email = o.id_token.as_deref().and_then(id_token_email);
                    s.oauth_type = Some(o.oauth_type);
                    s.expires_at = Some(o.expires_at);
                    s.account_id = o.account_id;
                }
                AuthCredential::SignedOut(o) => {
                    s.kind = "oauth".into();
                    s.email = o.email;
                    s.oauth_type = Some(o.oauth_type);
                    s.account_id = o.account_id;
                }
                AuthCredential::Api { .. } => {}
            }
            out.push(s);
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::app::auth::cached_auth_file;
    use crate::provider::{
        CompletionRequest, Decoder, Protocol, ProviderError, ProviderKindEntry, ReasoningEffort,
    };
    use hya_native_v3_wire::domain::{MessageId, SessionId};

    #[test]
    fn expiry_skew_and_jwt_email() {
        let fmt = |d: chrono::TimeDelta| {
            (chrono::Utc::now() + d).to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        };
        let skew = Duration::from_secs(60);
        assert!(!is_expired(&fmt(chrono::TimeDelta::hours(1)), skew).unwrap());
        assert!(is_expired(&fmt(chrono::TimeDelta::seconds(30)), skew).unwrap());
        assert!(is_expired("bad", skew).is_err());
        use base64::Engine as _;
        let payload =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"email":"a@b.c"}"#);
        assert_eq!(
            id_token_email(&format!("h.{payload}.s")).as_deref(),
            Some("a@b.c")
        );
    }

    struct DummyFlow;

    impl DummyFlow {
        fn credential(&self, account_id: &str) -> OAuthCredential {
            OAuthCredential {
                oauth_type: self.oauth_type().into(),
                client_id: None,
                access_token: "fixture-access".into(),
                refresh_token: "fixture-refresh".into(),
                expires_at: "2099-01-01T00:00:00Z".into(),
                account_id: Some(account_id.into()),
                id_token: None,
            }
        }
    }

    impl ProviderAuthFlow for DummyFlow {
        fn oauth_type(&self) -> &'static str {
            "flow"
        }
        fn default_base_url(&self) -> &'static str {
            "https://api.openai.com/v1"
        }
        fn default_model(&self) -> &'static str {
            "model"
        }
        fn login(
            &self,
            _request: OAuthLoginRequest,
            _http: Arc<dyn OAuthHttpClient>,
        ) -> futures::future::BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            Box::pin(async { Ok(DummyFlow.credential("other-account")) })
        }
        fn refresh(
            &self,
            _cred: &OAuthCredential,
            _http: Arc<dyn OAuthHttpClient>,
        ) -> futures::future::BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            Box::pin(async { Err(OAuthError::Protocol("unused".into())) })
        }
    }

    impl Protocol for DummyFlow {
        fn kind(&self) -> &str {
            "test-oauth"
        }

        fn description(&self) -> &str {
            "Test OAuth provider"
        }

        fn models_url(&self, base: &str) -> Result<String, crate::provider::CatalogFailure> {
            if !base.starts_with("http://127.0.0.1:") {
                return Err(crate::provider::CatalogFailure::InvalidUrl);
            }
            Ok(format!("{base}/models"))
        }

        fn encode(&self, _: &CompletionRequest) -> Result<serde_json::Value, ProviderError> {
            unreachable!("OAuth test does not run inference")
        }

        fn decoder(
            &self,
            _: SessionId,
            _: MessageId,
            _: Option<ReasoningEffort>,
        ) -> Box<dyn Decoder> {
            unreachable!("OAuth test does not run inference")
        }
    }

    fn login_fixture(dir: &Path, provider: &str) -> (ProviderKinds, OAuthLoginOptions) {
        let mut kinds = ProviderKinds::core();
        kinds
            .register(
                "test",
                ProviderKindEntry {
                    protocol: Arc::new(DummyFlow),
                    auth_flow: Some(Arc::new(DummyFlow)),
                },
            )
            .unwrap();
        let opts = OAuthLoginOptions {
            provider: provider.into(),
            oauth_type: DummyFlow.oauth_type().into(),
            account: None,
            new_account: false,
            label: None,
            loopback: false,
            browser: Some(false),
            model: None,
            base_url: None,
            proxy: None,
            auth_dir: Some(dir.into()),
            config_path: Some(dir.join("config.toml")),
            timeout: Duration::from_secs(1),
            interaction: std::sync::Arc::new(crate::provider::login::TerminalLoginInteraction),
        };
        (kinds, opts)
    }

    #[tokio::test]
    async fn login_endpoint_inheritance_fallback_preview_and_summary() {
        // 1. Saved account endpoint & headers drive models preview.
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let relay = format!("http://{}/v1", listener.local_addr().unwrap());
            let app = axum::Router::new().route(
                "/v1/models",
                axum::routing::get(|headers: axum::http::HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-access");
                    assert_eq!(headers.get_all("x-tenant").iter().count(), 1);
                    assert_eq!(headers["x-tenant"], "account");
                    assert_eq!(headers["x-provider"], "keep");
                    axum::Json(serde_json::json!({"data": [{"id": "relay-model"}]}))
                }),
            );
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("models.toml"),
                r#"schema_version = 1
[providers.openai]
kind = "test-oauth"
headers = { x-tenant = "default", x-provider = "keep" }
"#,
            )
            .unwrap();
            let store = JsonFileCredentialStore::new(crate::app::auth::auth_file_in(dir.path()));
            let account = store
                .save_account(
                    "openai",
                    &AuthCredential::OAuth(DummyFlow.credential("other-account")),
                    SaveAccountOptions {
                        base_url: Some(relay.clone()),
                        headers: [("X-Tenant".into(), "account".into())].into(),
                        ..Default::default()
                    },
                )
                .unwrap();
            let (kinds, mut opts) = login_fixture(dir.path(), "openai");
            opts.account = Some(account);
            let result = login(opts, &kinds).await.unwrap();
            server.abort();

            assert_eq!(result.endpoint, relay);
            assert!(result.models_from_catalog);
            assert_eq!(result.models, ["relay-model"]);
        }

        // 2. Fallback endpoint persists in one auth write.
        for explicit_account in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("models.toml"),
                r#"schema_version = 1
[providers.openai]
kind = "test-oauth"
base_url = "https://configured.invalid/v1"
"#,
            )
            .unwrap();
            let cache = cached_auth_file(crate::app::auth::auth_file_in(dir.path()));
            let id = cache
                .store()
                .save(
                    "openai",
                    &AuthCredential::OAuth(DummyFlow.credential("other-account")),
                )
                .unwrap();
            let before = cache.generation().unwrap();
            let (kinds, mut opts) = login_fixture(dir.path(), "openai");
            opts.account = explicit_account.then_some(id);
            let result = login(opts, &kinds).await.unwrap();
            assert_eq!(result.account, id);
            let saved = cache.store().accounts("openai").unwrap().remove(0);
            assert_eq!(
                saved.base_url.as_deref(),
                Some(DummyFlow.default_base_url())
            );
            assert_eq!(cache.generation(), Some(before + 1));
        }

        // 3. Equivalent provider endpoint stays inherited (`base_url == None`).
        for base_url in ["", "base_url = \"https://API.openai.com:443/v1/\"\n"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("models.toml"),
                format!(
                    "schema_version = 1\n[providers.openai]\nkind = \"test-oauth\"\n{base_url}"
                ),
            )
            .unwrap();
            let (kinds, opts) = login_fixture(dir.path(), "openai");
            let result = login(opts, &kinds).await.unwrap();
            let saved = JsonFileCredentialStore::new(result.auth_path)
                .accounts("openai")
                .unwrap()
                .remove(0);
            assert_eq!(saved.base_url, None);
        }

        // 4. Summary reports provider config URL and account endpoint separately.
        {
            let dir = tempfile::tempdir().unwrap();
            let provider_url = "https://configured.invalid/v1";
            let account_url = "https://account.invalid/v1";
            let models = format!(
                "schema_version = 1\n[providers.oauth-test]\nkind = \"test-oauth\"\nbase_url = \"{provider_url}\"\n"
            );
            let models_path = dir.path().join("models.toml");
            std::fs::write(&models_path, &models).unwrap();
            let id = JsonFileCredentialStore::new(crate::app::auth::auth_file_in(dir.path()))
                .save_account(
                    "oauth-test",
                    &AuthCredential::OAuth(DummyFlow.credential("other-account")),
                    SaveAccountOptions {
                        base_url: Some(account_url.into()),
                        ..Default::default()
                    },
                )
                .unwrap();
            let (kinds, mut opts) = login_fixture(dir.path(), "oauth-test");
            opts.account = Some(id);
            let result = login(opts, &kinds).await.unwrap();
            assert_eq!(result.config_path, models_path);
            let summary = crate::admin::oauth_login_summary(&result);
            let config_line = summary
                .lines()
                .find(|line| line.contains("config:"))
                .unwrap();
            assert!(config_line.contains(provider_url), "{summary}");
            assert!(!config_line.contains(account_url), "{summary}");
            assert!(
                summary.contains(&format!("endpoint: {account_url}")),
                "{summary}"
            );
            assert_eq!(std::fs::read_to_string(models_path).unwrap(), models);
        }
    }

    /// A sign-in flow that records the proxy of the HTTP client it is given.
    struct SpyFlow(Arc<std::sync::Mutex<Vec<Option<String>>>>);

    impl ProviderAuthFlow for SpyFlow {
        fn oauth_type(&self) -> &'static str {
            "flow"
        }
        fn default_base_url(&self) -> &'static str {
            "https://api.openai.com/v1"
        }
        fn default_model(&self) -> &'static str {
            "model"
        }
        fn supports_revoke(&self) -> bool {
            true
        }
        fn revoke<'a>(
            &'a self,
            _: &'a OAuthCredential,
            http: Arc<dyn OAuthHttpClient>,
        ) -> futures::future::BoxFuture<'a, Result<(), OAuthError>> {
            self.0.lock().unwrap().push(http.proxy().map(str::to_owned));
            Box::pin(async { Ok(()) })
        }
        fn login(
            &self,
            _request: OAuthLoginRequest,
            http: Arc<dyn OAuthHttpClient>,
        ) -> futures::future::BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            self.0.lock().unwrap().push(http.proxy().map(str::to_owned));
            Box::pin(async { Ok(DummyFlow.credential("other-account")) })
        }
        fn refresh(
            &self,
            _cred: &OAuthCredential,
            _http: Arc<dyn OAuthHttpClient>,
        ) -> futures::future::BoxFuture<'static, Result<OAuthCredential, OAuthError>> {
            Box::pin(async { Err(OAuthError::Protocol("unused".into())) })
        }
    }

    #[tokio::test]
    async fn login_uses_saves_and_reuses_the_provider_proxy() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut kinds = ProviderKinds::core();
        kinds
            .register(
                "test",
                ProviderKindEntry {
                    protocol: Arc::new(DummyFlow),
                    auth_flow: Some(Arc::new(SpyFlow(Arc::clone(&seen)))),
                },
            )
            .unwrap();
        let models_path = dir.path().join("models.toml");
        let proxy = "http://127.0.0.1:9";

        // A proxy given to the sign-in drives its HTTP and lands in models.toml.
        let (_, mut opts) = login_fixture(dir.path(), "oauth-test");
        opts.proxy = Some(SecretString::new(proxy.into()));
        login(opts, &kinds).await.unwrap();
        let written = std::fs::read_to_string(&models_path).unwrap();
        assert!(
            written.contains(&format!("proxy = \"{proxy}\"")),
            "{written}"
        );

        // Without one, the entry's own proxy applies.
        let (_, opts) = login_fixture(dir.path(), "oauth-test");
        let saved = login(opts, &kinds).await.unwrap();
        let store = JsonFileCredentialStore::new(saved.auth_path);
        let account = store
            .begin_logout("oauth-test", saved.account)
            .unwrap()
            .unwrap();
        let warning = logout(
            account,
            false,
            Some(&kinds),
            &dir.path().join("config.toml"),
            "oauth-test",
        )
        .await
        .unwrap();
        assert!(warning.is_none());
        assert_eq!(*seen.lock().unwrap(), vec![Some(proxy.to_owned()); 3]);

        // Another scheme is refused before any HTTP and changes nothing.
        let (_, mut opts) = login_fixture(dir.path(), "oauth-test");
        opts.proxy = Some(SecretString::new("socks5://127.0.0.1:1080".into()));
        let err = login(opts, &kinds).await.unwrap_err();
        assert!(
            matches!(err, OAuthError::Config(ref m) if m.contains("proxy")),
            "{err}"
        );
        assert_eq!(seen.lock().unwrap().len(), 3);
        assert_eq!(std::fs::read_to_string(&models_path).unwrap(), written);
    }

    #[tokio::test]
    async fn an_unloaded_bundle_without_an_endpoint_does_not_block_other_logins() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("models.toml");
        let before = "schema_version = 1\n[providers.offline]\nkind = 'unloaded-cli'\n";
        std::fs::write(&path, before).unwrap();
        let (kinds, opts) = login_fixture(dir.path(), "oauth-test");
        login(opts, &kinds).await.unwrap();
        let written = std::fs::read_to_string(path).unwrap();
        assert!(written.contains("[providers.oauth-test]"));
        assert!(written.contains("kind = 'unloaded-cli'"));
    }

    #[tokio::test]
    async fn invalid_or_rejected_login_preflight_leaves_models_and_auth_unchanged() {
        // 1. Duplicate label & mismatched selected account identity leave existing auth & models unchanged.
        for duplicate_label in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let models_path = dir.path().join("models.toml");
            let models_before = "# Keep this comment\nschema_version = 1\n";
            std::fs::write(&models_path, models_before).unwrap();
            let auth_path = crate::app::auth::auth_file_in(dir.path());
            let store = JsonFileCredentialStore::new(auth_path.clone());
            let account = store
                .save_account(
                    "oauth-test",
                    &AuthCredential::OAuth(DummyFlow.credential(if duplicate_label {
                        "other-account"
                    } else {
                        "selected-account"
                    })),
                    SaveAccountOptions {
                        label: duplicate_label.then(|| "work".into()),
                        ..Default::default()
                    },
                )
                .unwrap();
            let auth_before = std::fs::read(&auth_path).unwrap();
            let (kinds, mut opts) = login_fixture(dir.path(), "oauth-test");
            if duplicate_label {
                opts.new_account = true;
                opts.label = Some("work".into());
            } else {
                opts.account = Some(account);
            }
            let err = login(opts, &kinds).await.unwrap_err();
            if duplicate_label {
                assert!(
                    matches!(err, OAuthError::Io(e) if e.kind() == std::io::ErrorKind::AlreadyExists
                        && e.to_string().contains("already has an account labeled `work`"))
                );
            } else {
                assert!(
                    matches!(err, OAuthError::Protocol(message) if message.contains(
                        &format!("signed in as `other-account`, but account {account} of `oauth-test` is `selected-account`; nothing was saved")
                    ))
                );
            }
            assert_eq!(std::fs::read_to_string(models_path).unwrap(), models_before);
            assert_eq!(std::fs::read(auth_path).unwrap(), auth_before);
        }

        // 2. Malformed models.toml and existing invalid provider entry reject login before saving credentials.
        for (models_before, expect_base_url) in [
            ("schema_version = 1\n[providers.oauth-test\n", false),
            (
                "schema_version = 1\n[providers.oauth-test]\nkind = 'test-oauth'\n",
                true,
            ),
            (
                "schema_version = 1\n[providers.other]\nkind = 'test-oauth'\n",
                true,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let models_path = dir.path().join("models.toml");
            std::fs::write(&models_path, models_before).unwrap();
            let auth_path = crate::app::auth::auth_file_in(dir.path());
            let (kinds, opts) = login_fixture(dir.path(), "oauth-test");
            let error = login(opts, &kinds).await.unwrap_err();
            if expect_base_url {
                assert!(
                    matches!(&error, OAuthError::Config(m) if m.contains("base_url")),
                    "{error}"
                );
            } else {
                assert!(matches!(error, OAuthError::Config(_)));
            }
            assert!(!auth_path.exists());
            assert_eq!(
                std::fs::read_to_string(&models_path).unwrap(),
                models_before
            );
        }

        // 3. Valid existing provider logs in & re-logs in while ignoring unrelated invalid provider;
        //    creating a new provider entry rejects invalid document without saving credentials.
        {
            let dir = tempfile::tempdir().unwrap();
            let models_path = dir.path().join("models.toml");
            let models_before = "# keep\nschema_version = 1\n[providers.openai]\nkind = 'test-oauth'\nbase_url = 'https://configured.invalid/v1'\n[providers.other]\nkind = 'test-oauth'\nbase_url = 'relative'\n";
            std::fs::write(&models_path, models_before).unwrap();
            let auth_path = crate::app::auth::auth_file_in(dir.path());
            for _ in 0..2 {
                let (kinds, opts) = login_fixture(dir.path(), "openai");
                login(opts, &kinds).await.unwrap();
                assert_eq!(
                    JsonFileCredentialStore::new(auth_path.clone())
                        .accounts("openai")
                        .unwrap()
                        .len(),
                    1
                );
                assert_eq!(
                    std::fs::read_to_string(&models_path).unwrap(),
                    models_before
                );
            }

            let (kinds, opts) = login_fixture(dir.path(), "oauth-test");
            let error = login(opts, &kinds).await.unwrap_err();
            assert!(
                matches!(&error, OAuthError::Config(m) if m.contains("provider other")),
                "{error}"
            );
            assert!(
                JsonFileCredentialStore::new(auth_path)
                    .accounts("oauth-test")
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                std::fs::read_to_string(&models_path).unwrap(),
                models_before
            );
        }

        // 4. Read-only config directory fails models.toml publish without creating auth.json.
        #[cfg(unix)]
        {
            use std::fs::{self, Permissions};
            use std::os::unix::fs::PermissionsExt as _;

            let config = tempfile::tempdir().unwrap();
            let auth = tempfile::tempdir().unwrap();
            let models_path = config.path().join("models.toml");
            let models_before = "schema_version = 1\n";
            fs::write(&models_path, models_before).unwrap();
            fs::File::create(config.path().join(".models.toml.lock")).unwrap();
            fs::set_permissions(config.path(), Permissions::from_mode(0o500)).unwrap();
            let (kinds, mut opts) = login_fixture(config.path(), "oauth-test");
            opts.auth_dir = Some(auth.path().into());
            let result = login(opts, &kinds).await;
            fs::set_permissions(config.path(), Permissions::from_mode(0o700)).unwrap();

            assert!(
                matches!(&result, Err(OAuthError::Config(e)) if e.contains("Permission denied")),
                "expected config permission error, got {result:?}"
            );
            assert_eq!(fs::read_to_string(models_path).unwrap(), models_before);
            let auth_path = crate::app::auth::auth_file_in(auth.path());
            assert!(!auth_path.exists(), "failed login created auth.json");
        }
    }

    #[test]
    fn models_rename_failure_rolls_back_credentials_symlinks_and_hard_links() {
        use std::fs;

        for (existing, other_provider) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let config = tempfile::tempdir().unwrap();
            let auth = tempfile::tempdir().unwrap();
            let models_path = config.path().join("models.toml");
            let pending = tempfile::NamedTempFile::new_in(config.path()).unwrap();
            let pending_path = pending.path().to_owned();
            fs::create_dir(&models_path).unwrap();
            let auth_path = crate::app::auth::auth_file_in(auth.path());
            let regs_path = auth.path().join("auth-registrations.json");
            let store = JsonFileCredentialStore::new(auth_path.clone());
            let mut credential = DummyFlow.credential("other-account");
            credential.client_id = Some("client".into());
            let credential = AuthCredential::OAuth(credential);
            if other_provider {
                let id = store.save("other-provider", &credential).unwrap();
                store
                    .begin_logout("other-provider", id)
                    .unwrap()
                    .unwrap()
                    .finish(false)
                    .unwrap();
                store
                    .save(
                        "other-provider",
                        &AuthCredential::Api {
                            token: "fixture-api-key".into(),
                        },
                    )
                    .unwrap();
            }
            let account = existing.then(|| {
                let id = store.save("oauth-test", &credential).unwrap();
                store
                    .begin_logout("oauth-test", id)
                    .unwrap()
                    .unwrap()
                    .finish(false)
                    .unwrap();
                id
            });
            let before = (existing || other_provider)
                .then(|| (fs::read(&auth_path).unwrap(), fs::read(&regs_path).unwrap()));

            let error = store
                .save_login(
                    "oauth-test",
                    &credential,
                    SaveAccountOptions::default(),
                    account,
                    None,
                    Some((&models_path, pending)),
                )
                .unwrap_err();

            assert!(
                matches!(&error, OAuthError::Config(message) if message.starts_with("publish ")),
                "{error}"
            );
            if let Some((auth_before, regs_before)) = before {
                assert_eq!(fs::read(&auth_path).unwrap(), auth_before);
                assert_eq!(fs::read(&regs_path).unwrap(), regs_before);
            } else {
                assert!(!auth_path.exists());
                assert!(!regs_path.exists());
            }
            assert!(models_path.is_dir());
            assert!(!pending_path.exists());
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;

            let ino = |path: &std::path::Path| fs::metadata(path).unwrap().ino();
            for (is_hard_link, name) in [
                (false, "auth.json"),
                (false, "auth-registrations.json"),
                (true, "auth.json"),
                (true, "auth-registrations.json"),
            ] {
                let config = tempfile::tempdir().unwrap();
                let auth = tempfile::tempdir().unwrap();
                let models_path = config.path().join("models.toml");
                fs::create_dir(&models_path).unwrap();
                let pending = tempfile::NamedTempFile::new_in(config.path()).unwrap();
                let store =
                    JsonFileCredentialStore::new(crate::app::auth::auth_file_in(auth.path()));
                let mut credential = DummyFlow.credential("account");
                credential.client_id = Some("client".into());
                let credential = AuthCredential::OAuth(credential);
                let id = store.save("oauth-test", &credential).unwrap();
                store
                    .begin_logout("oauth-test", id)
                    .unwrap()
                    .unwrap()
                    .finish(false)
                    .unwrap();
                let target = auth.path().join(name);
                let managed = auth.path().join("managed.json");
                if is_hard_link {
                    fs::hard_link(&target, &managed).unwrap();
                    assert_eq!(ino(&managed), ino(&target));
                } else {
                    fs::rename(&target, &managed).unwrap();
                    std::os::unix::fs::symlink(&managed, &target).unwrap();
                }

                let error = store
                    .save_login(
                        "oauth-test",
                        &credential,
                        SaveAccountOptions::default(),
                        Some(id),
                        None,
                        Some((&models_path, pending)),
                    )
                    .unwrap_err();
                assert!(
                    matches!(&error, OAuthError::Config(message) if message.starts_with("publish ")),
                    "{error}"
                );
                let update = r#"{"updated":true}"#;
                fs::write(&managed, update).unwrap();
                if is_hard_link {
                    assert_eq!(ino(&managed), ino(&target));
                    assert_eq!(fs::read_to_string(&target).unwrap(), update);
                } else {
                    assert!(target.is_symlink());
                    assert_eq!(fs::read_link(&target).unwrap(), managed);
                    assert_eq!(fs::read_to_string(&target).unwrap(), update);
                }
            }
        }
    }

    /// Child half of `registration_write_failure_rolls_back_login`, which runs it
    /// under `RLIMIT_FSIZE=2048`.
    #[tokio::test]
    #[ignore = "run by registration_write_failure_rolls_back_login"]
    async fn registration_write_failure_is_atomic() {
        use serde_json::{Map, Value, json};
        use std::fs;

        let other: Map<String, Value> = (1..=32)
            .map(|i| {
                (
                    i.to_string(),
                    json!({"oauth_type":"flow","client_id":"client"}),
                )
            })
            .collect();
        let regs = json!({"other":other, "oauth-test":{"1":{
            "oauth_type":"flow","client_id":"client","account_id":"other-account"
        }}});
        let before = serde_json::to_vec(&regs).unwrap();

        // A missing provider entry publishes models.toml with the credentials; an existing one does not.
        for models_before in [
            "schema_version = 1\n",
            "schema_version = 1\n[providers.oauth-test]\nkind = \"test-oauth\"\nbase_url = \"https://configured.invalid/v1\"\n",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let registrations = dir.path().join("auth-registrations.json");
            fs::write(&registrations, &before).unwrap();
            let models = dir.path().join("models.toml");
            fs::write(&models, models_before).unwrap();
            let (kinds, mut opts) = login_fixture(dir.path(), "oauth-test");
            opts.account = Some(1);
            let err = login(opts, &kinds).await.unwrap_err();
            assert!(err.to_string().contains("File too large"), "{err}");
            assert_eq!(fs::read(&registrations).unwrap(), before);
            assert_eq!(fs::read_to_string(models).unwrap(), models_before);
            let auth_path = crate::app::auth::auth_file_in(dir.path());
            assert!(!auth_path.exists(), "{err}");
            let store = JsonFileCredentialStore::new(auth_path);
            let active = store.load("oauth-test").unwrap().unwrap().signed_in();
            assert!(!active, "{err}; signed_in={active}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn registration_write_failure_rolls_back_login() {
        use std::os::unix::process::CommandExt as _;

        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "app::oauth::tests::registration_write_failure_is_atomic",
            "--ignored",
            "--test-threads=1",
        ]);
        // Limit only the child: the fixture fits, the rewritten registrations do not.
        unsafe {
            cmd.pre_exec(|| {
                let limit = libc::rlimit {
                    rlim_cur: 2048,
                    rlim_max: 2048,
                };
                if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                Ok(())
            });
        }
        let out = cmd.output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    async fn bearer_cache_uses_no_io_until_external_atomic_replacement() {
        use crate::app::auth::{auth_file_in, cached_auth};
        use crate::provider::ExposeSecret as _;

        let save = |dir: &Path, token: &str| {
            JsonFileCredentialStore::new(auth_file_in(dir))
                .save(
                    "api",
                    &AuthCredential::Api {
                        token: token.into(),
                    },
                )
                .unwrap();
        };

        let dir = tempfile::tempdir().unwrap();
        let replacement = tempfile::tempdir_in(dir.path()).unwrap();
        let flow = DummyFlow;
        let cache = cached_auth(dir.path());
        save(dir.path(), "first");
        assert_eq!(
            ensure_token(&cache, "api", &flow, None)
                .await
                .unwrap()
                .expose_secret(),
            "first"
        );
        let before = cache.slow_paths();
        for _ in 0..32 {
            assert_eq!(
                ensure_token(&cache, "api", &flow, None)
                    .await
                    .unwrap()
                    .expose_secret(),
                "first"
            );
        }
        if cache.is_watched() {
            assert_eq!(
                cache.slow_paths(),
                before,
                "steady state skips the reload mutex, stat and read"
            );
        }

        save(replacement.path(), "second");
        std::fs::rename(auth_file_in(replacement.path()), auth_file_in(dir.path())).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let token = ensure_token(&cache, "api", &flow, None).await.unwrap();
                if token.expose_secret() == "second" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("external atomic rename did not invalidate the credential");
        let released = Arc::downgrade(&cache);
        drop(cache);
        assert!(
            released.upgrade().is_none(),
            "the global index must not own the cache"
        );
    }

    #[tokio::test]
    async fn oauth_posts_send_one_content_type() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/token", lis.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut heads = Vec::new();
            for _ in 0..2 {
                let (mut sock, _) = lis.accept().await.unwrap();
                let mut buf = Vec::new();
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let mut chunk = [0; 1024];
                    let n = sock.read(&mut chunk).await.unwrap();
                    assert!(n > 0, "request ended before its headers");
                    buf.extend_from_slice(&chunk[..n]);
                }
                heads.push(String::from_utf8_lossy(&buf).to_ascii_lowercase());
                sock.write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                )
                .await
                .unwrap();
            }
            heads
        });
        let client = ReqwestOAuthHttpClient::new().unwrap();
        client
            .post_form(&url, &[("grant_type".into(), "refresh_token".into())])
            .await
            .unwrap();
        client
            .post_json(&url, &serde_json::json!({ "a": 1 }))
            .await
            .unwrap();
        for head in server.await.unwrap() {
            assert_eq!(head.matches("\r\ncontent-type:").count(), 1, "{head}");
        }
    }
}
