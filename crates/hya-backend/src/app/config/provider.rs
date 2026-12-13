//! `models.toml` parsing, provider route planning, discovery, and live catalog splicing.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, ensure};
use serde::Deserialize;

use super::{
    ConfigEditError, EffectiveConfigReport, EngineSettings, FileConfig, PermissionsStore,
    ResolvedConfig, active_config_path, getters, parse_toml_err, read_opt, resolve_mcp,
    toml_structs,
};
use crate::app::{
    auth::{
        AuthCredential, CachedAuth, CachedCredential, JsonFileCredentialStore, SignedOutCredential,
        cached_auth_file, merge_account_headers,
    },
    model_cache::{self as mc, CachedModel, CatalogScope, LiteLlmPrices},
    provider_control::SavedProviderKey,
    provider_kinds::ProviderKinds,
};
use crate::provider::{
    AuthPresence, CatalogDiscoveryRequest, CatalogFailure as CF, ExposeSecret as _, HttpProvider,
    ModelCatalogSource as MCS, ModelCompat, ModelCost, ModelLimitOverride, OAuthError, Protocol,
    ProviderAccountCandidate, ProviderAuthFlow, ProviderAuthState as PAS,
    ProviderCatalogResult as PCR, ProviderCatalogSnapshot as Snap, ProviderCatalogSource as PCS,
    ProviderCatalogState, ProviderDiscoveryOutcome as PDO, ProviderError as PE, ProviderModel,
    ProviderRouter, ReasoningEffort, ResolvedAccount, RetryConfig, RouteCredential, SecretString,
    discover_models,
    http::ModelMetadata,
    registry::{ModelRegistry, RegistryModel, embedded_registry},
};
use hya_native_v3_wire::domain::ModelRef;

pub(super) const DEFAULT_MODELS_TOML: &str =
    "#:schema https://hya.ed-aisys.com/schema/v3/models.json\nschema_version = 1\n";
const MAX_SECRET_BYTES: u64 = 64 * 1024;

toml_structs! {
    pub(super) struct ModelsFile {
        schema_version: u32, pub(super) catalog: CatalogFile,
        pub(super) providers: BTreeMap<String, ProviderConfig>,
    }
    pub(super) struct ProviderRetryFile {
        max_attempts: Option<usize>, backoff_base_ms: Option<u64>, backoff_max_ms: Option<u64>,
    }
    pub(super) struct DetailedModelConfig {
        id: String, name: Option<String>, kind: Option<String>, reasoning: Option<ReasoningField>,
        limit: Option<ModelLimitFile>, modalities: Option<ModelModalitiesFile>,
        tools: Option<bool>, prompt_cache: Option<bool>, cost: Option<ModelCost>, compat: ModelCompat,
    }
    struct ModelLimitFile { context: Option<u32>, output: Option<u32> }
    struct ModelModalitiesFile { input: Option<Vec<String>>, output: Option<Vec<String>> }
    struct ModelReasoningConfig { default: Option<String>, variants: Option<Vec<String>> }
}

#[derive(Clone, Debug)]
struct ModelEntry {
    id: String,
    kind: String,
    display_name: Option<String>,
    variants: Vec<String>,
    variants_cfg: bool,
    default_effort: Option<ReasoningEffort>,
    limit: ModelLimitOverride,
    image_input: Option<bool>,
    reasoning_declared: Option<bool>,
    source: MCS,
    meta: ModelMetadata,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct ParsedAccount {
    label: String,
    base_url: Option<String>,
    api_key: Option<String>,
    headers: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct ParsedProvider {
    id: String,
    kind: String,
    base_url: String,
    api_key: Option<String>,
    models: Vec<ModelEntry>,
    retry: RetryConfig,
    prompt_cache: Option<bool>,
    headers: BTreeMap<String, String>,
    proxy: Option<String>,
    compat: ModelCompat,
    include: Vec<String>,
    exclude: Vec<String>,
    accounts: Vec<ParsedAccount>,
    registry: Option<Arc<ModelRegistry>>,
    litellm: Option<Arc<LiteLlmPrices>>,
    auth_disc: bool,
}
#[derive(Clone, Default, PartialEq, Eq)]
struct ProviderCred {
    saved: Option<PathBuf>,
    token: Option<String>,
    account_id: Option<String>,
    oauth_type: Option<String>,
    catalog_scope: Option<CatalogScope>,
}
#[derive(Clone)]
pub struct PendingCatalogDiscovery {
    pub provider_id: String,
    pub base_url: String,
    pub(crate) provider: ParsedProvider,
    pub(crate) kinds: Arc<ProviderKinds>,
    pub(crate) implicit: bool,
    pub(crate) filtered_registry: bool,
}
pub struct ParsedConfig {
    path: PathBuf,
    file: FileConfig,
    models: ModelsFile,
    permissions_store: Arc<PermissionsStore>,
}
#[derive(Clone, Debug)]
pub(crate) struct DiscoveryResult {
    auth: PAS,
    result: PCR,
    rows: Option<Vec<CachedModel>>,
    scope: Option<CatalogScope>,
    error: Option<String>,
}
pub(crate) struct ProviderRebuild {
    pub router: ProviderRouter,
    pub catalog: Arc<Snap>,
    pub configured: BTreeSet<String>,
    pub discovery: BTreeMap<String, DiscoveryResult>,
}
enum PlannedRoute {
    Http(Arc<HttpProvider>),
    Process(Arc<crate::provider::ProcessProvider>),
}

impl PlannedRoute {
    fn catalog(&self) -> Vec<ProviderModel> {
        match self {
            Self::Http(h) => crate::provider::Provider::catalog(h.as_ref()),
            Self::Process(p) => crate::provider::Provider::catalog(p.as_ref()),
        }
    }
}

struct Plan {
    routes: Vec<PlannedRoute>,
    models: Vec<ProviderModel>,
    state: ProviderCatalogState,
}
struct DeclarativeAccount {
    label: String,
    base_url: Option<String>,
    credential: Result<Option<RouteCredential>, String>,
    headers: BTreeMap<String, String>,
}
struct LiveAuth {
    auth: Option<Arc<crate::app::auth::CachedAuth>>,
    flows: HashMap<String, Arc<dyn ProviderAuthFlow>>,
    fallback: Result<Option<RouteCredential>, String>,
    declarative: Vec<DeclarativeAccount>,
    default_base_url: String,
    proxy: Option<String>,
    id: String,
    own_proto: bool,
    proto: String,
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct CatalogFile {
    pub(super) models_dev: bool,
    pub(super) litellm: bool,
    pub(super) refresh_ttl_hours: u64,
    pub(super) discover_local: bool,
}
impl Default for CatalogFile {
    fn default() -> Self {
        Self {
            models_dev: true,
            litellm: true,
            refresh_ttl_hours: 24,
            discover_local: true,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct ProviderAccountConfig {
    pub(super) base_url: Option<String>,
    pub(super) api_key: Option<String>,
    pub(super) headers: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct ProviderConfig {
    pub(super) kind: Option<String>,
    pub(super) base_url: Option<String>,
    pub(super) api_key: Option<String>,
    #[serde(default = "yes")]
    pub(super) enabled: bool,
    pub(super) headers: BTreeMap<String, String>,
    /// `http(s)://` proxy for every request made for this provider. Takes
    /// precedence over `HTTPS_PROXY` / `HTTP_PROXY`; not env-expanded, like `base_url`.
    pub(super) proxy: Option<String>,
    include: Vec<String>,
    exclude: Vec<String>,
    compat: ModelCompat,
    #[serde(deserialize_with = "de_models")]
    pub(super) models: Vec<ModelConfig>,
    pub(super) retry: Option<ProviderRetryFile>,
    prompt_cache: Option<bool>,
    pub(super) accounts: BTreeMap<String, ProviderAccountConfig>,
}
fn yes() -> bool {
    true
}
pub(crate) fn is_local(id: &str) -> bool {
    matches!(id, "ollama" | "lmstudio")
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawModels {
    List(Vec<ModelConfig>),
    Map(BTreeMap<String, DetailedModelConfig>),
}
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum ModelConfig {
    Id(String),
    Detailed(Box<DetailedModelConfig>),
}
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ReasoningField {
    Flag(bool),
    Detailed(ModelReasoningConfig),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DiscoverMode {
    Always,
    ProviderUpsert,
    IfUncached,
    Never,
}

getters!(ParsedConfig {
    pub(crate) permission_settings -> (Arc<PermissionsStore>, Option<String>) : |s| (s.permissions_store.clone(), s.file.permission_preset.clone());
    pub(crate) builtin_bundles -> &crate::bundle::BuiltinBundleSelection : |s| &s.file.bundles.builtin;
    pub(crate) default_model -> Option<&str> : |s| s.file.default_model.as_deref();
    pub(crate) provider_count -> usize : |s| s.models.providers.len();
});

getters!(DiscoveryResult {
    pub(crate) ok -> bool : |s| matches!(s.result, PCR::Models | PCR::Empty);
    pub(crate) error_message -> Option<&str> : |s| s.error.as_deref();
    pub(crate) model_count -> usize : |s| s.rows.as_ref().map_or(0, Vec::len);
    pub(crate) model_ids -> Vec<&str> : |s| s.rows.as_ref().map_or_else(Vec::new, |r| r.iter().map(|m| m.id.as_str()).collect());
    pub(crate) label -> &'static str : |s| match (s.auth, s.result) {
        (PAS::AuthRequired, _) => "auth_required", (PAS::AuthRejected, _) => "auth_rejected",
        (_, PCR::Models) => "models", (_, PCR::Empty) => "empty",
        (_, PCR::Invalid) => "invalid", (_, PCR::Unsupported) => "unsupported", _ => "unavailable",
    };
});

fn de_models<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<ModelConfig>, D::Error> {
    match RawModels::deserialize(de)? {
        RawModels::List(l) => {
            if l.iter()
                .any(|m| matches!(m, ModelConfig::Detailed(d) if d.id.is_empty()))
            {
                return Err(serde::de::Error::missing_field("id"));
            }
            Ok(l)
        }
        RawModels::Map(m) => m
            .into_iter()
            .map(|(id, mut d)| {
                if !d.id.is_empty() {
                    return Err(serde::de::Error::custom(
                        "model ID is already the table key",
                    ));
                }
                d.id = id;
                Ok(ModelConfig::Detailed(Box::new(d)))
            })
            .collect(),
    }
}

pub(crate) fn preset(id: &str) -> Option<(&'static str, &'static str, &'static [&'static str])> {
    Some(match id {
        "anthropic" => (
            "anthropic",
            "https://api.anthropic.com/v1",
            &["ANTHROPIC_API_KEY"],
        ),
        "openai" => ("openai", "https://api.openai.com/v1", &["OPENAI_API_KEY"]),
        "google" => (
            "google",
            "https://generativelanguage.googleapis.com/v1beta",
            &["GEMINI_API_KEY", "GOOGLE_API_KEY"],
        ),
        "openrouter" => (
            "openai",
            "https://openrouter.ai/api/v1",
            &["OPENROUTER_API_KEY"],
        ),
        "grok" => ("openai", "https://api.x.ai/v1", &["XAI_API_KEY"]),
        "ollama" => ("openai", "http://127.0.0.1:11434/v1", &[]),
        "lmstudio" => ("openai", "http://127.0.0.1:1234/v1", &[]),
        _ => return None,
    })
}

impl ProviderConfig {
    pub(super) fn effective_kind(&self, id: &str) -> Option<&str> {
        self.kind
            .as_deref()
            .or_else(|| preset(id).map(|p| p.0))
            .map(str::trim)
    }

    pub(super) fn effective_base_url(&self, id: &str) -> Option<&str> {
        self.base_url.as_deref().or_else(|| preset(id).map(|p| p.1))
    }

    /// Returns the entry's kind and base URL. The URL is empty when the
    /// entry has none: a kind whose process provider declared
    /// `endpoint: none` needs no URL, and the kinds are not known while the
    /// file is parsed, so [`require_endpoint`] checks it once they are.
    pub(super) fn endpoint(&self, id: &str) -> anyhow::Result<(&str, &str)> {
        let kind = self
            .effective_kind(id)
            .with_context(|| format!("provider {id} requires kind"))?;
        Ok((kind, self.effective_base_url(id).unwrap_or("")))
    }
}

pub fn models_path_from_report(cfg: &Path, r: &EffectiveConfigReport) -> PathBuf {
    super::user_file_path(
        cfg,
        r,
        "HYA_MODELS_CONFIG",
        "models_file",
        r.settings.file.models_file.as_deref(),
        "models.toml",
    )
}

pub(super) fn parse_models(raw: &str) -> anyhow::Result<ModelsFile> {
    let m: ModelsFile = parse_toml_err(raw, "hya models.toml")?;
    ensure!(
        m.schema_version == 1,
        "models.toml requires schema_version = 1"
    );
    Ok(m)
}

pub(super) fn load_models_at(path: &Path) -> anyhow::Result<ModelsFile> {
    read_opt(path)?.map_or_else(
        || Ok(ModelsFile::default()),
        |raw| parse_models(&raw).with_context(|| format!("load {}", path.display())),
    )
}

pub fn validate_models_file(path: &Path) -> anyhow::Result<()> {
    resolve_providers_filtered(&load_models_at(path)?, None, None, false)
        .with_context(|| format!("validate {}", path.display()))?;
    Ok(())
}

fn matches_glob(pat: &str, text: &str) -> bool {
    let (mut p, mut t, mut star) = (pat.chars().peekable(), text.chars(), None);
    loop {
        match (p.peek().copied(), t.clone().next()) {
            (Some('*'), _) => {
                p.next();
                star = Some((p.clone(), t.clone()));
            }
            (Some(a), Some(b)) if a == '?' || a == b => {
                p.next();
                t.next();
            }
            (None, None) => return true,
            _ => match &mut star {
                Some((r, c)) if !c.as_str().is_empty() => {
                    c.next();
                    p = r.clone();
                    t = c.clone();
                }
                _ => return false,
            },
        }
    }
}

fn resolve_retry(
    global: Option<&ProviderRetryFile>,
    per: Option<&ProviderRetryFile>,
) -> RetryConfig {
    let mut r = RetryConfig::default();
    let mut apply = |max: Option<usize>, base: Option<u64>, cap: Option<u64>| {
        if let Some(n) = max {
            r.max_attempts = n;
        }
        if let Some(ms) = base.filter(|&m| m > 0) {
            r.backoff_base = Duration::from_millis(ms);
        }
        if let Some(ms) = cap.filter(|&m| m > 0) {
            r.backoff_max = Duration::from_millis(ms);
        }
    };
    for b in [global, per].into_iter().flatten() {
        apply(b.max_attempts, b.backoff_base_ms, b.backoff_max_ms);
    }
    let env = |k| std::env::var(k).ok()?.trim().parse::<u64>().ok();
    apply(
        env("HYA_PROVIDER_RETRY_MAX_ATTEMPTS").and_then(|v| usize::try_from(v).ok()),
        env("HYA_PROVIDER_RETRY_BACKOFF_BASE_MS"),
        env("HYA_PROVIDER_RETRY_BACKOFF_MAX_MS"),
    );
    r.normalized()
}

pub(crate) fn resolve_secret(raw: &str) -> anyhow::Result<String> {
    if let Some(v) = raw.strip_prefix("{env:").and_then(|s| s.strip_suffix('}')) {
        std::env::var(v).with_context(|| format!("config env var {v} is not set"))
    } else if let Some(path) = raw.strip_prefix("{file:").and_then(|s| s.strip_suffix('}')) {
        use std::io::Read as _;
        let f =
            std::fs::File::open(path).with_context(|| format!("read config value from {path}"))?;
        let meta = f
            .metadata()
            .with_context(|| format!("stat config value file {path}"))?;
        ensure!(
            meta.is_file(),
            "config value file {path} must be a regular file"
        );
        ensure!(
            meta.len() <= MAX_SECRET_BYTES,
            "config value file {path} exceeds {MAX_SECRET_BYTES} bytes"
        );
        let mut buf = Vec::new();
        f.take(MAX_SECRET_BYTES + 1)
            .read_to_end(&mut buf)
            .with_context(|| format!("read config value from {path}"))?;
        ensure!(
            buf.len() as u64 <= MAX_SECRET_BYTES,
            "config value file {path} exceeds {MAX_SECRET_BYTES} bytes"
        );
        Ok(String::from_utf8(buf)
            .with_context(|| format!("config value file {path} is not valid UTF-8"))?
            .trim()
            .into())
    } else {
        Ok(raw.into())
    }
}

/// Checks that a provider has a base URL unless its kind declared it needs
/// none.
///
/// * `kinds` - the registered provider kinds.
/// * `id` - the provider id, for the message.
/// * `kind` - the provider's kind.
/// * `url` - its configured base URL, empty when unset.
pub(crate) fn require_endpoint(
    kinds: &ProviderKinds,
    id: &str,
    kind: &str,
    url: &str,
) -> Result<(), String> {
    if !url.is_empty() {
        return validate_base_url(url);
    }
    if !kinds.endpoint_optional(kind) {
        return Err(format!("provider {id} requires base_url"));
    }
    Ok(())
}

pub(crate) fn validate_base_url(url: &str) -> Result<(), String> {
    let u = reqwest::Url::parse(url).map_err(|e| format!("invalid base URL: {e}"))?;
    if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() {
        return Err("invalid base URL: use http:// or https:// with a host".into());
    }
    if !u.username().is_empty() || u.password().is_some() {
        return Err(
            "invalid base URL: credentials in the URL are not allowed (save an API key instead)"
                .into(),
        );
    }
    Ok(())
}

/// Validates a provider's `proxy` and returns it trimmed, or `None` when unset
/// or blank. The error names the provider and never echoes the URL.
///
/// * `id` - provider id, for the message.
/// * `proxy` - the configured value.
pub(crate) fn validated_proxy(id: &str, proxy: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(raw) = proxy.map(str::trim).filter(|p| !p.is_empty()) else {
        return Ok(None);
    };
    crate::provider::validate_proxy_url(raw).map_err(|e| anyhow::anyhow!("provider {id}: {e}"))?;
    Ok(Some(raw.to_owned()))
}

impl ProviderCred {
    fn status(&self) -> PAS {
        if self.token.as_deref().is_some_and(|t| !t.is_empty()) {
            PAS::Credentialed
        } else {
            PAS::Unauthenticated
        }
    }
    fn cached_models(&self, id: &str) -> Option<Vec<CachedModel>> {
        mc::read_provider(id, self.catalog_scope.as_ref()?)
    }

    fn route(&self) -> Option<RouteCredential> {
        self.token.as_deref().map(|t| {
            RouteCredential::new(t, self.account_id.clone())
                .with_oauth_type(self.oauth_type.clone())
        })
    }
}

pub(super) fn expand_hdrs(
    h: &BTreeMap<String, String>,
    exp: bool,
) -> anyhow::Result<BTreeMap<String, String>> {
    if !exp {
        return Ok(h.clone());
    }
    h.iter()
        .map(|(k, v)| Ok((k.clone(), resolve_secret(v)?)))
        .collect()
}

fn expand_compat(c: &ModelCompat, exp: bool) -> anyhow::Result<ModelCompat> {
    let mut o = c.clone();
    o.headers = expand_hdrs(&c.headers, exp)?;
    Ok(o)
}

fn configured_token(p: &ParsedProvider) -> anyhow::Result<Option<String>> {
    Ok(match p.api_key.as_deref() {
        Some(raw) => {
            let s = resolve_secret(raw)?;
            let t = s.trim();
            (!t.is_empty()).then(|| t.into())
        }
        None => None,
    }
    .or_else(|| {
        preset(&p.id)?
            .2
            .iter()
            .find_map(|k| std::env::var(k).ok().filter(|v| !v.trim().is_empty()))
    }))
}

fn resolve_cred(p: &ParsedProvider) -> anyhow::Result<ProviderCred> {
    if let Some(path) = crate::app::auth::auth_file_path()
        && let Some(account) =
            JsonFileCredentialStore::new(path.clone()).load_active_account(&p.id)?
    {
        let (tok, o) = (
            account.credential.access_token().trim(),
            account.credential.oauth(),
        );
        let mut cred = ProviderCred {
            saved: Some(path),
            token: (!tok.is_empty()).then(|| tok.into()),
            account_id: o.and_then(|o| o.account_id.clone()),
            oauth_type: o.filter(|_| !tok.is_empty()).map(|o| o.oauth_type.clone()),
            catalog_scope: None,
        };
        if account.credential.signed_in() {
            let (url, headers) =
                p.discovery_endpoint(Some((account.base_url.as_deref(), &account.headers)));
            cred.catalog_scope = Some(CatalogScope::new(
                &p.kind,
                url,
                &headers,
                saved_catalog_credential(&account.credential).as_ref(),
            ));
        }
        return Ok(cred);
    }
    let mut cred = ProviderCred {
        token: configured_token(p)?,
        ..Default::default()
    };
    cred.catalog_scope = Some(CatalogScope::new(
        &p.kind,
        &p.base_url,
        &p.headers,
        cred.route().as_ref(),
    ));
    Ok(cred)
}

fn parse_model_entry(
    id: &str,
    kind: &str,
    mid: &str,
    det: Option<&DetailedModelConfig>,
    expand: bool,
) -> anyhow::Result<ModelEntry> {
    let (r_decl, r_cfg, r_off) = match det.and_then(|d| d.reasoning.as_ref()) {
        Some(ReasoningField::Flag(f)) => (Some(*f), None, !*f),
        Some(ReasoningField::Detailed(c)) => (Some(true), Some(c), false),
        None => (None, None, false),
    };
    let variants_cfg = r_off || r_cfg.is_some_and(|c| c.variants.is_some());
    let parse_eff = |v: &str, what: &str| {
        ReasoningEffort::parse(v)
            .with_context(|| format!("provider {id} model {mid} has unknown reasoning {what} {v}"))
    };
    let efforts: Vec<_> = r_cfg
        .and_then(|c| c.variants.as_ref())
        .into_iter()
        .flatten()
        .map(|v| parse_eff(v, "variant"))
        .collect::<anyhow::Result<_>>()?;
    let default_effort = r_cfg
        .and_then(|c| c.default.as_deref())
        .map(|v| parse_eff(v, "default"))
        .transpose()?;
    if let Some(d) = default_effort
        && variants_cfg
        && d != ReasoningEffort::Off
        && !efforts.contains(&d)
    {
        anyhow::bail!(
            "provider {id} model {mid} reasoning default {} is not advertised",
            d.as_str()
        );
    }
    let limit = if let Some(l) = det.and_then(|d| d.limit.as_ref()) {
        for (k, v) in [("context", l.context), ("output", l.output)] {
            ensure!(
                v != Some(0),
                "provider {id} model {mid} limit.{k} must be a positive integer"
            );
        }
        let r = ModelLimitOverride {
            context: l.context.unwrap_or(0),
            output: l.output.unwrap_or(0),
        };
        ensure!(
            r.context == 0 || r.output <= r.context,
            "provider {id} model {mid} limit.output {} exceeds limit.context {}",
            r.output,
            r.context
        );
        r
    } else {
        ModelLimitOverride::default()
    };
    let mods = det.and_then(|d| d.modalities.as_ref());
    Ok(ModelEntry {
        id: mid.into(),
        kind: det
            .and_then(|d| d.kind.as_deref())
            .unwrap_or(kind)
            .trim()
            .into(),
        display_name: det
            .and_then(|d| d.name.as_deref())
            .map(str::trim)
            .filter(|n| !n.is_empty() && !n.chars().any(char::is_control))
            .map(str::to_owned),
        variants: efforts.iter().map(|e| e.as_str().into()).collect(),
        variants_cfg,
        default_effort,
        limit,
        image_input: mods
            .and_then(|m| m.input.as_ref())
            .map(|v| v.iter().any(|s| s.trim().eq_ignore_ascii_case("image"))),
        reasoning_declared: r_decl,
        source: MCS::Configured,
        meta: ModelMetadata {
            modalities_input: mods.and_then(|m| m.input.clone()),
            modalities_output: mods.and_then(|m| m.output.clone()),
            cost: det.and_then(|d| d.cost),
            tools: det.and_then(|d| d.tools),
            prompt_cache: det.and_then(|d| d.prompt_cache),
            compat: det.map_or(Ok(ModelCompat::default()), |d| {
                expand_compat(&d.compat, expand)
            })?,
        },
    })
}

pub(super) fn resolve_providers_filtered(
    file: &ModelsFile,
    global_retry: Option<&ProviderRetryFile>,
    only: Option<&BTreeSet<String>>,
    expand: bool,
) -> anyhow::Result<Vec<ParsedProvider>> {
    let mut out = Vec::new();
    for (id, p) in &file.providers {
        if !p.enabled || only.is_some_and(|o| !o.contains(id)) {
            continue;
        }
        ensure!(
            crate::provider::valid_provider_id(id),
            "invalid provider id: {id}"
        );
        let (kind, base_url) = p.endpoint(id)?;
        if !base_url.is_empty() {
            validate_base_url(base_url).map_err(|e| anyhow::anyhow!("provider {id}: {e}"))?;
        }
        let (mut seen, mut models) = (BTreeSet::new(), Vec::new());
        for m in &p.models {
            let (raw_id, det) = match m {
                ModelConfig::Id(s) => (s.as_str(), None),
                ModelConfig::Detailed(d) => (d.id.as_str(), Some(d.as_ref())),
            };
            let mid = raw_id.trim();
            if mid.is_empty() || mid.chars().any(char::is_control) {
                continue;
            }
            ensure!(
                !(id == "hya" && mid == "offline"),
                "provider hya cannot claim reserved model hya/offline"
            );
            if seen.insert(mid.to_owned()) {
                models.push(parse_model_entry(id, kind, mid, det, expand)?);
            }
        }
        let mut accounts = Vec::with_capacity(p.accounts.len());
        for (label, acc) in &p.accounts {
            crate::app::auth::validate_account_label(label)
                .map_err(|e| anyhow::anyhow!("provider {id}: {e}"))?;
            let acc_base_url = match acc.base_url.as_deref() {
                Some(u) => {
                    validate_base_url(u)
                        .map_err(|e| anyhow::anyhow!("provider {id} account {label}: {e}"))?;
                    Some(u.trim_end_matches('/').to_owned())
                }
                None => None,
            };
            accounts.push(ParsedAccount {
                label: label.clone(),
                base_url: acc_base_url,
                api_key: acc.api_key.clone(),
                headers: expand_hdrs(&acc.headers, expand)?,
            });
        }
        out.push(ParsedProvider {
            id: id.clone(),
            kind: kind.into(),
            base_url: base_url.into(),
            api_key: p.api_key.clone(),
            models,
            retry: resolve_retry(global_retry, p.retry.as_ref()),
            prompt_cache: p.prompt_cache,
            headers: expand_hdrs(&p.headers, expand)?,
            proxy: validated_proxy(id, p.proxy.as_deref())?,
            compat: expand_compat(&p.compat, expand)?,
            include: p.include.clone(),
            exclude: p.exclude.clone(),
            accounts,
            ..Default::default()
        });
    }
    Ok(out)
}

pub(crate) fn unavailable_bundles(kinds: &ProviderKinds) -> String {
    let u: Vec<_> = kinds
        .unavailable()
        .map(|(id, r)| format!("{id} ({r})"))
        .collect();
    if u.is_empty() {
        String::new()
    } else {
        format!("; provider bundles not loaded: {}", u.join(", "))
    }
}

pub(crate) fn unknown_kind(kind: &str, kinds: &ProviderKinds) -> String {
    format!(
        "unknown provider kind `{kind}` (expected one of {}{})",
        kinds.labels().collect::<Vec<_>>().join(", "),
        unavailable_bundles(kinds)
    )
}

fn kind_proto(kinds: &ProviderKinds, pid: &str, l: &str) -> anyhow::Result<Arc<dyn Protocol>> {
    kinds.protocol(l).cloned().ok_or_else(|| {
        anyhow::anyhow!(
            "provider {pid} has unknown kind {l} (expected one of {})",
            kinds.labels().collect::<Vec<_>>().join(", ")
        )
    })
}

type Prep = Result<(ProviderCred, Arc<dyn Protocol>), Plan>;
type Merged = (Vec<ModelEntry>, Vec<(String, String)>);

fn missing_kind_msg(who: &str, kind: &str, kinds: &ProviderKinds) -> String {
    format!(
        "{who}: kind `{kind}` is not provided by any enabled bundle (enabled kinds: {}{})",
        kinds.labels().collect::<Vec<_>>().join(", "),
        unavailable_bundles(kinds)
    )
}

fn prepare_provider(p: &ParsedProvider, kinds: &ProviderKinds) -> Prep {
    let cred = match resolve_cred(p) {
        Ok(cred) => cred,
        Err(e) => {
            let r = format!("provider {}: {e:#}", p.id);
            return Err(unsupported(p, &ProviderCred::default(), &r));
        }
    };
    let Some(pr) = kinds.protocol(&p.kind).cloned() else {
        let r = missing_kind_msg(&format!("provider {}", p.id), &p.kind, kinds);
        return Err(unsupported(p, &cred, &r));
    };
    if let Some(ot) = &cred.oauth_type
        && kinds.auth_flow(ot).is_none()
    {
        let r = format!(
            "provider {}: OAuth type `{ot}` of its saved credential is not provided by any enabled bundle{}",
            p.id,
            unavailable_bundles(kinds)
        );
        return Err(unsupported(p, &cred, &r));
    }
    Ok((cred, pr))
}

fn variant_labels(kinds: &ProviderKinds, pr: &dyn Protocol) -> Vec<String> {
    if let Some(c) = kinds.host_codec(pr.kind()) {
        return c.reasoning_variant_labels().to_vec();
    }
    if let Some(p) = kinds.process_provider(pr.kind()) {
        return p.reasoning_variant_labels().to_vec();
    }
    pr.reasoning_variant_labels()
        .iter()
        .map(|s| (*s).into())
        .collect()
}

impl ParsedProvider {
    pub(super) fn require_endpoint(&self, kinds: &ProviderKinds) -> Result<(), String> {
        require_endpoint(kinds, &self.id, &self.kind, &self.base_url)
    }

    pub(super) fn validate_endpoints(&self, kinds: &ProviderKinds) -> Result<(), String> {
        // Unloaded bundles leave their declarations on disk. Only registered
        // protocols can say whether a missing endpoint is valid.
        if !self.base_url.is_empty() || kinds.protocol(&self.kind).is_none() {
            return Ok(());
        }
        self.require_endpoint(kinds)?;
        for model in &self.models {
            if let Some(pr) = kinds.protocol(&model.kind) {
                require_endpoint(kinds, &self.id, pr.kind(), &self.base_url)?;
            }
        }
        Ok(())
    }

    fn discovery_endpoint<'a>(
        &'a self,
        account: Option<(Option<&'a str>, &'a BTreeMap<String, String>)>,
    ) -> (&'a str, Cow<'a, BTreeMap<String, String>>) {
        match account {
            Some((url, headers)) => (
                url.unwrap_or(&self.base_url),
                Cow::Owned(merge_account_headers(self.headers.iter().chain(headers))),
            ),
            None => (&self.base_url, Cow::Borrowed(&self.headers)),
        }
    }

    fn includes(&self, id: &str) -> bool {
        (self.include.is_empty() || self.include.iter().any(|g| matches_glob(g, id)))
            && !self.exclude.iter().any(|g| matches_glob(g, id))
    }
    fn reg_models(&self, id: &str, kind: &str) -> [Option<&RegistryModel>; 2] {
        fn find<'a>(
            r: &'a ModelRegistry,
            pid: &str,
            kind: &str,
            id: &str,
        ) -> Option<&'a RegistryModel> {
            r.get(pid, id)
                .or_else(|| r.get(kind, id))
                .or_else(|| r.get("deepseek", id))
        }
        [
            self.registry
                .as_deref()
                .and_then(|r| find(r, &self.id, kind, id)),
            find(embedded_registry(), &self.id, kind, id),
        ]
    }
}

fn eff_model(
    kinds: &ProviderKinds,
    p: &ParsedProvider,
    pr: &dyn Protocol,
    id: &str,
    cfg: Option<&ModelEntry>,
    row: Option<&CachedModel>,
) -> ModelEntry {
    let kind = cfg.map_or_else(|| pr.kind(), |m| &m.kind);
    let [synced, offline] = p.reg_models(id, kind);
    let reg = || synced.into_iter().chain(offline);
    let row_rd = row.and_then(|r| {
        (r.reasoning_variants
            .iter()
            .any(|v| ReasoningEffort::parse(v).is_some())
            || r.reasoning_default.is_some())
        .then_some(true)
    });
    let rd = cfg
        .and_then(|m| m.reasoning_declared)
        .or(row_rd)
        .or_else(|| reg().find_map(|m| m.reasoning));
    let variants = if let Some(m) = cfg.filter(|m| m.variants_cfg) {
        m.variants.clone()
    } else if rd == Some(false) {
        Vec::new()
    } else {
        let rv: Vec<_> = row
            .into_iter()
            .flat_map(|r| &r.reasoning_variants)
            .filter_map(|v| ReasoningEffort::parse(v))
            .map(|e| e.as_str().into())
            .collect();
        if rv.is_empty() {
            cfg.map_or_else(|| variant_labels(kinds, pr), |m| m.variants.clone())
        } else {
            rv
        }
    };
    let lims = [
        cfg.map_or((0, 0), |m| (m.limit.context, m.limit.output)),
        row.map_or((0, 0), |r| (r.context_limit, r.output_limit)),
        synced.map_or((0, 0), |m| {
            (m.limit.context.unwrap_or(0), m.limit.output.unwrap_or(0))
        }),
        offline.map_or((0, 0), |m| {
            (m.limit.context.unwrap_or(0), m.limit.output.unwrap_or(0))
        }),
    ];
    let (ci, oi) = (
        lims.iter().position(|(c, _)| *c > 0),
        lims.iter().position(|(_, o)| *o > 0),
    );
    let mut limit = ModelLimitOverride {
        context: ci.map_or(0, |i| lims[i].0),
        output: oi.map_or(0, |i| lims[i].1),
    };
    if limit.context > 0 && limit.output > limit.context {
        if oi < ci {
            limit.context = 0;
        } else {
            limit.output = 0;
        }
    }
    let mi = cfg
        .and_then(|m| m.meta.modalities_input.clone())
        .or_else(|| reg().find_map(|m| m.modalities.input.clone()));
    let mo = cfg
        .and_then(|m| m.meta.modalities_output.clone())
        .or_else(|| reg().find_map(|m| m.modalities.output.clone()));
    let mut compat = ModelCompat::default();
    for m in offline.into_iter().chain(synced) {
        compat.overlay(&m.compat);
    }
    compat.headers.extend(p.headers.clone());
    compat.overlay(&p.compat);
    if let Some(m) = cfg {
        compat.overlay(&m.meta.compat);
    }
    let costs = [
        cfg.and_then(|m| m.meta.cost),
        row.and_then(|r| r.cost),
        synced.and_then(|m| m.cost),
        offline.and_then(|m| m.cost),
    ];
    let litellm = || p.litellm.as_ref()?.get(&p.id, id);
    let cost = match costs.into_iter().flatten().next() {
        Some(c) => {
            // LiteLLM never prices a model that an earlier source prices. It
            // only fills a cache rate that a user override leaves out.
            let last = costs[0].and_then(|_| litellm());
            let rate =
                |f: fn(&ModelCost) -> Option<f64>| costs.iter().flatten().chain(&last).find_map(f);
            Some(ModelCost {
                cache_read: rate(|x| x.cache_read),
                cache_write: rate(|x| x.cache_write),
                ..c
            })
        }
        None => litellm(),
    };
    ModelEntry {
        id: id.into(),
        kind: kind.into(),
        variants,
        variants_cfg: false,
        default_effort: cfg.and_then(|m| m.default_effort),
        limit,
        reasoning_declared: rd,
        display_name: cfg
            .and_then(|m| m.display_name.clone())
            .or_else(|| row.and_then(|r| r.display_name.clone()))
            .or_else(|| reg().find_map(|m| m.name.clone())),
        image_input: cfg
            .and_then(|m| m.image_input)
            .or_else(|| row.and_then(|r| r.image_input))
            .or_else(|| {
                mi.as_ref()
                    .map(|v| v.iter().any(|s| s.eq_ignore_ascii_case("image")))
            }),
        source: match (cfg, row) {
            (Some(_), Some(_)) => MCS::Overridden,
            (None, Some(_)) => MCS::Discovered,
            _ => MCS::Configured,
        },
        meta: ModelMetadata {
            cost,
            modalities_input: mi,
            modalities_output: mo,
            compat,
            tools: cfg
                .and_then(|m| m.meta.tools)
                .or_else(|| row.and_then(|r| r.tools))
                .or_else(|| reg().find_map(|m| m.tools)),
            prompt_cache: cfg
                .and_then(|m| m.meta.prompt_cache)
                .or(p.prompt_cache)
                .or_else(|| reg().find_map(|m| m.prompt_caching)),
        },
    }
}

fn merge_models(
    p: &ParsedProvider,
    cached: &[CachedModel],
    kinds: &ProviderKinds,
) -> anyhow::Result<Merged> {
    let (base, mut cfgd, mut skipped, mut skip_ids) = (
        kind_proto(kinds, &p.id, &p.kind)?,
        Vec::new(),
        Vec::new(),
        BTreeSet::new(),
    );
    for m in &p.models {
        let Some(pr) = kinds.protocol(&m.kind).cloned() else {
            let reason =
                missing_kind_msg(&format!("provider {} model {}", p.id, m.id), &m.kind, kinds);
            skip_ids.insert(m.id.as_str());
            skipped.push((m.id.clone(), reason));
            continue;
        };
        let mut m = m.clone();
        m.kind = pr.kind().into();
        if !m.variants_cfg {
            m.variants = variant_labels(kinds, pr.as_ref());
            if let Some(d) = m.default_effort
                && d != ReasoningEffort::Off
                && !m.variants.iter().any(|v| v == d.as_str())
            {
                anyhow::bail!(
                    "provider {} model {} reasoning default {} is not advertised",
                    p.id,
                    m.id,
                    d.as_str()
                );
            }
        }
        cfgd.push(m);
    }
    let (mut seen, mut out) = (BTreeSet::new(), Vec::new());
    for row in cached {
        let id = row.id.trim();
        if id.is_empty()
            || (p.id == "hya" && id == "offline")
            || skip_ids.contains(id)
            || !seen.insert(id)
        {
            continue;
        }
        let cfg = cfgd.iter().find(|m| m.id == id);
        if cfg.is_some() || p.includes(id) {
            out.push(eff_model(kinds, p, base.as_ref(), id, cfg, Some(row)));
        }
    }
    for m in &cfgd {
        if seen.insert(m.id.as_str()) {
            out.push(eff_model(kinds, p, base.as_ref(), &m.id, Some(m), None));
        }
    }
    if !p.auth_disc
        && p.models.is_empty()
        && cached.is_empty()
        && preset(&p.id).is_some()
        && !is_local(&p.id)
    {
        for (id, _) in embedded_registry()
            .models(&p.id)
            .chain(p.registry.iter().flat_map(|r| r.models(&p.id)))
        {
            if p.includes(id) && seen.insert(id) {
                out.push(eff_model(kinds, p, base.as_ref(), id, None, None));
            }
        }
    }
    Ok((out, skipped))
}

fn map_oauth_err(err: crate::app::oauth::OAuthError) -> PE {
    use crate::app::oauth::OAuthError as OE;
    match err {
        OE::NeedsLogin {
            provider,
            oauth_type,
            reason,
        } => PE::AuthExpired {
            hint: format!("{reason}. Re-login: hya auth login {provider} --oauth {oauth_type}"),
            provider,
        },
        OE::TypeMismatch {
            provider,
            expected,
            actual,
        } => PE::AuthExpired {
            hint: format!(
                "saved OAuth credential changed from `{expected}` to `{actual}`; reload provider routes (`hya model list --refresh` or restart the backend) before retrying"
            ),
            provider,
        },
        OE::Entitlement { provider, detail } => PE::AuthExpired {
            hint: format!(
                "not entitled for API access ({detail}); API key path or subscription upgrade required"
            ),
            provider,
        },
        other => PE::Http(other.to_string()),
    }
}

impl LiveAuth {
    fn expired(&self, hint: impl Into<String>) -> PE {
        PE::AuthExpired {
            provider: self.id.clone(),
            hint: hint.into(),
        }
    }
    fn flow(&self, ot: &str) -> Result<&dyn ProviderAuthFlow, PE> {
        self.flows.get(ot).map(AsRef::as_ref).ok_or_else(|| {
            self.expired(format!("OAuth type `{ot}` is unavailable in this runtime"))
        })
    }
    fn load_for(
        &self,
        account_ref: Option<&str>,
        force: bool,
    ) -> Result<Option<Arc<crate::app::auth::CachedCredential>>, PE> {
        let Some(auth) = &self.auth else {
            return Ok(None);
        };
        auth.credential_for(&self.id, account_ref, force)
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::PermissionDenied {
                    self.expired(e.to_string())
                } else {
                    PE::Http(e.to_string())
                }
            })
    }
    fn resolve_declarative(&self, label: &str) -> Option<Result<ResolvedAccount, PE>> {
        let acc = self.declarative.iter().find(|d| d.label == label)?;
        Some(
            acc.credential
                .clone()
                .map_err(PE::Http)
                .map(|credential| ResolvedAccount {
                    account_key: format!("cfg:{}", acc.label),
                    credential,
                    session_headers: self.own_proto,
                    base_url_override: acc.base_url.clone(),
                    extra_headers: acc.headers.clone(),
                }),
        )
    }
    async fn resolve_account(&self, selector: Option<&str>) -> Result<ResolvedAccount, PE> {
        if let Some(sel) = selector {
            if let Some(label) = sel.strip_prefix("cfg:") {
                return self.resolve_declarative(label).unwrap_or_else(|| {
                    Err(PE::Http(format!(
                        "unknown account `{sel}` for provider `{}`",
                        self.id
                    )))
                });
            }
            if let Some(entry) = self.load_for(Some(sel), false)? {
                return self.resolve_cached_entry(entry).await;
            }
            if let Some(res) = self.resolve_declarative(sel) {
                return res;
            }
            return Err(PE::Http(format!(
                "unknown account `{sel}` for provider `{}`",
                self.id
            )));
        }
        match self.load_for(None, false)? {
            Some(entry) => self.resolve_cached_entry(entry).await,
            None => self
                .fallback
                .clone()
                .map(|credential| ResolvedAccount {
                    account_key: "default".into(),
                    credential,
                    session_headers: self.own_proto,
                    base_url_override: None,
                    extra_headers: BTreeMap::new(),
                })
                .map_err(PE::Http),
        }
    }
    async fn resolve_cached_entry(
        &self,
        entry: Arc<crate::app::auth::CachedCredential>,
    ) -> Result<ResolvedAccount, PE> {
        let account_key = entry.id().to_string();
        let base_url_override = entry.base_url().map(str::to_owned);
        let extra_headers = entry.headers().clone();
        match entry.credential() {
            AuthCredential::SignedOut(_) => unreachable!("cached usable credential"),
            AuthCredential::Api { token } => Ok(ResolvedAccount {
                account_key,
                credential: Some(RouteCredential::new(token.clone(), None)),
                session_headers: self.own_proto,
                base_url_override,
                extra_headers,
            }),
            AuthCredential::OAuth(o) => {
                let auth = self
                    .auth
                    .as_ref()
                    .ok_or_else(|| self.expired("credential store unavailable"))?;
                let flow = self.flow(&o.oauth_type)?;
                let (current, credential) =
                    refresh_saved_oauth(auth, &self.id, &account_key, flow, self.proxy.as_deref())
                        .await
                        .map_err(map_oauth_err)?;
                Ok(ResolvedAccount {
                    account_key,
                    session_headers: self.own_proto
                        || credential.oauth_type.as_deref() == Some(self.proto.as_str()),
                    credential: Some(credential),
                    base_url_override: current.base_url().map(str::to_owned),
                    extra_headers: current.headers().clone(),
                })
            }
        }
    }
    async fn refresh_account(&self, selector: Option<&str>, stale: SecretString) -> Result<(), PE> {
        if selector.is_some_and(|s| s.starts_with("cfg:")) {
            return Ok(());
        }
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        let cur = self.load_for(selector, true)?;
        if let Some(entry) = cur.as_deref()
            && let Some(o) = entry.credential().oauth()
            && o.access_token == *stale.expose_secret()
        {
            let flow = self.flow(&o.oauth_type)?;
            let id_str = entry.id().to_string();
            crate::app::oauth::ensure_token_for(
                auth,
                &self.id,
                Some(&id_str),
                flow,
                Some(stale.expose_secret()),
                self.proxy.as_deref(),
            )
            .await
            .map_err(map_oauth_err)?;
        }
        Ok(())
    }
    fn list_candidates(&self) -> Vec<ProviderAccountCandidate> {
        let default_host = crate::app::auth::base_url_host(&self.default_base_url);
        let mut out = Vec::new();
        if let Some(auth) = &self.auth
            && let Ok(metas) = auth.accounts_meta(&self.id, false)
        {
            for m in metas {
                out.push(ProviderAccountCandidate {
                    account_id: m.account_id,
                    label: m.label,
                    auth_kind: m.auth_kind,
                    email: m.email,
                    base_url_host: m.base_url_host.or_else(|| default_host.clone()),
                    active: m.active,
                    signed_in: m.signed_in,
                    expired: m.expired,
                });
            }
        }
        for d in &self.declarative {
            let signed_in = d.credential.as_ref().is_ok_and(Option::is_some) || is_local(&self.id);
            out.push(ProviderAccountCandidate {
                account_id: format!("cfg:{}", d.label),
                label: Some(d.label.clone()),
                auth_kind: "config_api".into(),
                email: None,
                base_url_host: d
                    .base_url
                    .as_deref()
                    .and_then(crate::app::auth::base_url_host)
                    .or_else(|| default_host.clone()),
                active: false,
                signed_in,
                expired: false,
            });
        }
        out
    }
}

fn build_route(
    p: &ParsedProvider,
    cred: &ProviderCred,
    pr: Arc<dyn Protocol>,
    kinds: &ProviderKinds,
    ms: &[ModelEntry],
    sh: bool,
) -> anyhow::Result<PlannedRoute> {
    // A model can override the provider's default protocol.
    require_endpoint(kinds, &p.id, pr.kind(), &p.base_url).map_err(anyhow::Error::msg)?;
    let (pc, ids) = (
        p.prompt_cache.unwrap_or_else(|| pr.supports_prompt_cache()),
        ms.iter().map(|m| m.id.clone()),
    );
    let live_auth = |proto_kind: &str| -> Option<Arc<LiveAuth>> {
        let auth_path = crate::app::auth::auth_file_path();
        if auth_path.is_none() && p.accounts.is_empty() {
            return None;
        }
        let fb = if cred.saved.is_some() {
            configured_token(p)
                .map(|k| k.map(|k| RouteCredential::new(k, None)))
                .map_err(|e| e.to_string())
        } else {
            Ok(cred.route())
        };
        let declarative = p
            .accounts
            .iter()
            .map(|a| {
                let credential = match a.api_key.as_deref() {
                    Some(raw) => resolve_secret(raw)
                        .map(|s| {
                            let t = s.trim();
                            (!t.is_empty()).then(|| RouteCredential::new(t.to_owned(), None))
                        })
                        .map_err(|e| e.to_string()),
                    None => Ok(None),
                };
                DeclarativeAccount {
                    label: a.label.clone(),
                    base_url: a.base_url.clone(),
                    credential,
                    headers: a.headers.clone(),
                }
            })
            .collect();
        Some(Arc::new(LiveAuth {
            auth: auth_path.map(crate::app::auth::cached_auth_file),
            flows: kinds
                .oauth_types()
                .filter_map(|k| Some((k.into(), Arc::clone(kinds.auth_flow(k)?))))
                .collect(),
            fallback: fb,
            declarative,
            default_base_url: p.base_url.clone(),
            proxy: p.proxy.clone(),
            id: p.id.clone(),
            own_proto: sh,
            proto: proto_kind.into(),
        }))
    };
    if let Some(pk) = kinds.process_provider(pr.kind()) {
        let mut r = crate::provider::ProcessProvider::new(
            p.id.clone(),
            Arc::clone(pk),
            Some(&p.kind),
            &p.base_url,
            cred.route(),
            ids,
        )
        .with_model_metadata(ms.iter().map(|m| (m.id.clone(), m.meta.clone())))
        .with_prompt_cache(pc)
        .with_catalog_source(MCS::Configured)
        .with_retry(p.retry)
        .with_proxy(p.proxy.clone())
        .with_model_sources(ms.iter().map(|m| (m.id.clone(), m.source)))
        .with_model_reasoning_variants(ms.iter().map(|m| (m.id.clone(), m.variants.clone())))
        .with_model_reasoning_defaults(ms.iter().map(|m| (m.id.clone(), m.default_effort)))
        .with_model_limits(
            ms.iter()
                .filter(|m| m.limit.context > 0 || m.limit.output > 0)
                .map(|m| (m.id.clone(), m.limit.clone())),
        )
        .with_model_display_names(
            ms.iter()
                .filter_map(|m| m.display_name.clone().map(|n| (m.id.clone(), n))),
        )
        .with_model_image_input(
            ms.iter()
                .filter_map(|m| m.image_input.map(|i| (m.id.clone(), i))),
        )
        .with_model_reasoning_declared(
            ms.iter()
                .filter_map(|m| m.reasoning_declared.map(|d| (m.id.clone(), d))),
        );
        if let Some(live) = live_auth(r.kind()) {
            let l2 = Arc::clone(&live);
            let l3 = Arc::clone(&live);
            r = r
                .with_account_resolver(Arc::new(move |sel| {
                    let l = Arc::clone(&l2);
                    Box::pin(async move { l.resolve_account(sel.as_deref()).await })
                }))
                .with_account_refresher(Arc::new(move |sel, s| {
                    let l = Arc::clone(&l3);
                    Box::pin(async move { l.refresh_account(sel.as_deref(), s).await })
                }))
                .with_account_lister(Arc::new(move || live.list_candidates()));
        }
        return Ok(PlannedRoute::Process(Arc::new(r)));
    }
    let mut r = if kinds
        .protocol("openai")
        .is_some_and(|b| Arc::ptr_eq(b, &pr))
    {
        HttpProvider::new_openai_chat(p.id.clone(), &p.base_url, cred.route(), ids)
    } else {
        HttpProvider::new(p.id.clone(), pr, &p.base_url, cred.route(), ids)
    }?
    .with_model_metadata(ms.iter().map(|m| (m.id.clone(), m.meta.clone())))
    .with_prompt_cache(pc)
    .with_session_headers(sh)
    .with_catalog_source(MCS::Configured)
    .with_retry(p.retry)
    .with_proxy(p.proxy.clone())
    .with_model_sources(ms.iter().map(|m| (m.id.clone(), m.source)))
    .with_model_reasoning_variants(ms.iter().map(|m| (m.id.clone(), m.variants.clone())))
    .with_model_reasoning_defaults(ms.iter().map(|m| (m.id.clone(), m.default_effort)))
    .with_model_limits(
        ms.iter()
            .filter(|m| m.limit.context > 0 || m.limit.output > 0)
            .map(|m| (m.id.clone(), m.limit.clone())),
    )
    .with_model_display_names(
        ms.iter()
            .filter_map(|m| m.display_name.clone().map(|n| (m.id.clone(), n))),
    )
    .with_model_image_input(
        ms.iter()
            .filter_map(|m| m.image_input.map(|i| (m.id.clone(), i))),
    )
    .with_model_reasoning_declared(
        ms.iter()
            .filter_map(|m| m.reasoning_declared.map(|d| (m.id.clone(), d))),
    );
    if let Some(c) = kinds.host_codec(r.kind()) {
        r = r.with_host_codec(c.clone());
    }
    if let Some(live) = live_auth(r.kind()) {
        let l2 = Arc::clone(&live);
        let l3 = Arc::clone(&live);
        r = r
            .with_account_resolver(Arc::new(move |sel| {
                let l = Arc::clone(&l2);
                Box::pin(async move { l.resolve_account(sel.as_deref()).await })
            }))
            .with_account_refresher(Arc::new(move |sel, s| {
                let l = Arc::clone(&l3);
                Box::pin(async move { l.refresh_account(sel.as_deref(), s).await })
            }))
            .with_account_lister(Arc::new(move || live.list_candidates()));
    }
    Ok(PlannedRoute::Http(Arc::new(r)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn discover_raw(
    kinds: &ProviderKinds,
    pid: &str,
    route_kind: Option<&str>,
    pr: Arc<dyn Protocol>,
    url: &str,
    cred: Option<RouteCredential>,
    hdrs: &BTreeMap<String, String>,
    proxy: Option<&str>,
) -> PDO {
    if let Some(pk) = kinds.process_provider(pr.kind()) {
        return pk.discover(pid, route_kind, url, cred, hdrs, proxy).await;
    }
    match kinds.host_codec(pr.kind()) {
        Some(c) => {
            crate::provider::http::host_codec::discover(c.as_ref(), url, cred, hdrs, proxy).await
        }
        None => {
            discover_models(
                CatalogDiscoveryRequest::new(pid.to_owned(), pr, url.to_owned(), cred)
                    .with_headers(hdrs.clone())
                    .with_proxy(proxy.map(str::to_owned)),
            )
            .await
        }
    }
}

async fn refresh_saved_oauth(
    auth: &CachedAuth,
    provider: &str,
    account: &str,
    flow: &dyn ProviderAuthFlow,
    proxy: Option<&str>,
) -> Result<(Arc<CachedCredential>, RouteCredential), OAuthError> {
    let token =
        crate::app::oauth::ensure_token_for(auth, provider, Some(account), flow, None, proxy)
            .await?;
    let entry = auth
        .credential_for(provider, Some(account), false)?
        .filter(|entry| entry.credential().access_token() == *token.expose_secret())
        .ok_or_else(|| {
            OAuthError::Protocol(
                "the selected credential changed during request preparation; retry the request"
                    .into(),
            )
        })?;
    let oauth = entry.credential().oauth();
    let route = RouteCredential {
        token,
        account_id: oauth.and_then(|o| o.account_id.clone()),
        oauth_type: oauth.map(|o| o.oauth_type.clone()),
    };
    Ok((entry, route))
}

fn saved_catalog_credential(credential: &AuthCredential) -> Option<RouteCredential> {
    let token = credential.access_token();
    let oauth = credential.oauth();
    (!token.is_empty()).then(|| {
        RouteCredential::new(token, oauth.and_then(|o| o.account_id.clone()))
            .with_oauth_type(oauth.map(|o| o.oauth_type.clone()))
    })
}

async fn resolve_saved_route(
    kinds: &ProviderKinds,
    auth: &CachedAuth,
    provider: &str,
    entry: Arc<CachedCredential>,
    proxy: Option<&str>,
) -> Result<(Arc<CachedCredential>, Option<RouteCredential>), OAuthError> {
    match entry.credential() {
        AuthCredential::Api { .. } => {
            let route = saved_catalog_credential(entry.credential());
            Ok((entry, route))
        }
        AuthCredential::OAuth(oauth) => {
            let flow = kinds.auth_flow(&oauth.oauth_type).ok_or_else(|| {
                OAuthError::Protocol(format!(
                    "OAuth type `{}` is unavailable in this runtime",
                    oauth.oauth_type
                ))
            })?;
            let account = entry.id().to_string();
            let (entry, route) =
                refresh_saved_oauth(auth, provider, &account, flow.as_ref(), proxy).await?;
            Ok((entry, Some(route)))
        }
        AuthCredential::SignedOut(_) => unreachable!("cached usable credential"),
    }
}

async fn discover(
    kinds: &ProviderKinds,
    p: &ParsedProvider,
    cred: &ProviderCred,
    pr: Arc<dyn Protocol>,
) -> DiscoveryResult {
    let mk = |auth, result, rows, error| DiscoveryResult {
        auth,
        result,
        rows,
        scope: None,
        error,
    };
    if let Err(e) = p.require_endpoint(kinds) {
        return mk(cred.status(), PCR::Unavailable, None, Some(e));
    }
    let (entry, cur) = if let Some(path) = &cred.saved {
        let auth = cached_auth_file(path.clone());
        let entry = match auth.credential_for(&p.id, None, false) {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                return mk(
                    PAS::AuthRequired,
                    PCR::Unavailable,
                    None,
                    Some("saved credential is no longer available".into()),
                );
            }
            Err(e) => {
                let status = if e.get_ref().is_some_and(|e| e.is::<SignedOutCredential>()) {
                    PAS::AuthRequired
                } else {
                    cred.status()
                };
                return mk(status, PCR::Unavailable, None, Some(e.to_string()));
            }
        };
        match resolve_saved_route(kinds, &auth, &p.id, Arc::clone(&entry), p.proxy.as_deref()).await
        {
            Ok((entry, route)) => (Some(entry), route),
            Err(e) => {
                let status = match &e {
                    OAuthError::NeedsLogin { .. } => PAS::AuthRequired,
                    OAuthError::Io(e)
                        if e.get_ref().is_some_and(|e| e.is::<SignedOutCredential>()) =>
                    {
                        PAS::AuthRequired
                    }
                    _ => cred.status(),
                };
                let (url, headers) =
                    p.discovery_endpoint(Some((entry.base_url(), entry.headers())));
                let scope = CatalogScope::new(
                    &p.kind,
                    url,
                    &headers,
                    saved_catalog_credential(entry.credential()).as_ref(),
                );
                return DiscoveryResult {
                    scope: Some(scope),
                    ..mk(
                        status,
                        PCR::Unavailable,
                        None,
                        Some(map_oauth_err(e).to_string()),
                    )
                };
            }
        }
    } else {
        (None, cred.route())
    };
    let subscription_auth = kinds
        .process_provider(pr.kind())
        .is_some_and(|pk| pk.supports_subscription_auth());
    let (base_url, headers) =
        p.discovery_endpoint(entry.as_deref().map(|e| (e.base_url(), e.headers())));
    let scope = CatalogScope::new(&p.kind, base_url, &headers, cur.as_ref());
    let mk_scoped = |auth, result, rows, error| DiscoveryResult {
        scope: Some(scope.clone()),
        ..mk(auth, result, rows, error)
    };
    let ts = mc::now_ms();
    let fut = discover_raw(
        kinds,
        &p.id,
        Some(&p.kind),
        pr,
        base_url,
        cur,
        &headers,
        p.proxy.as_deref(),
    );
    let outcome = if is_local(&p.id) {
        match tokio::time::timeout(Duration::from_millis(200), fut).await {
            Ok(o) => o,
            Err(_) => {
                return mk_scoped(
                    cred.status(),
                    PCR::Unavailable,
                    None,
                    Some(CF::Timeout.to_string()),
                );
            }
        }
    } else {
        fut.await
    };
    let pa = |a| {
        if matches!(a, AuthPresence::Credentialed) {
            PAS::Credentialed
        } else {
            PAS::Unauthenticated
        }
    };
    match outcome {
        PDO::Discovered { models, auth } => {
            let rows: Vec<_> = models
                .iter()
                .filter(|m| p.id != "hya" || m.id != "offline")
                .map(|m| CachedModel::from_discovered(m, ts))
                .collect();
            let res = if rows.is_empty() {
                PCR::Empty
            } else {
                PCR::Models
            };
            mk_scoped(pa(auth), res, Some(rows), None)
        }
        PDO::Empty { auth } => mk_scoped(pa(auth), PCR::Empty, Some(Vec::new()), None),
        PDO::AuthRequired => mk_scoped(
            PAS::AuthRequired,
            PCR::Unavailable,
            Some(Vec::new()),
            Some(
                if subscription_auth {
                    "authentication required (configure an API key or sign in to your subscription)"
                } else {
                    "the model list requires an API key (HTTP 401/403)"
                }
                .into(),
            ),
        ),
        PDO::AuthRejected => mk_scoped(
            PAS::AuthRejected,
            PCR::Unavailable,
            Some(Vec::new()),
            Some("the provider rejected the API key (HTTP 401/403)".into()),
        ),
        PDO::Unsupported { .. } => mk_scoped(
            cred.status(),
            PCR::Unsupported,
            None,
            Some("no model-list adapter for this provider kind".into()),
        ),
        PDO::Failed { error } => {
            let r = if matches!(
                error,
                CF::Decode | CF::Schema | CF::BodyTooLarge | CF::PaginationLimit
            ) {
                PCR::Invalid
            } else {
                PCR::Unavailable
            };
            mk_scoped(cred.status(), r, None, Some(error.to_string()))
        }
    }
}

pub(crate) async fn probe_provider(
    id: &str,
    kind: &str,
    url: &str,
    key: SavedProviderKey<'_>,
    proxy: Option<&str>,
    kinds: &ProviderKinds,
) -> Result<DiscoveryResult, ConfigEditError> {
    let pr = kinds
        .protocol(kind)
        .cloned()
        .ok_or_else(|| ConfigEditError::Invalid(unknown_kind(kind, kinds)))?;
    require_endpoint(kinds, id, kind, url).map_err(ConfigEditError::Invalid)?;
    let mut p = ParsedProvider {
        id: id.into(),
        kind: kind.into(),
        base_url: url.into(),
        proxy: validated_proxy(id, proxy)
            .map_err(|e| ConfigEditError::Invalid(format!("{e:#}")))?,
        ..Default::default()
    };
    let cred = match key {
        SavedProviderKey::Keep => {
            // Use the same account, headers and endpoint as live discovery
            // when previewing the current provider with its saved credentials.
            let models = load_models_at(&super::active_models_path()?)?;
            if let Some(existing) = models.providers.get(id).filter(|e| e.enabled)
                && let (known_kind, known_url) = existing.endpoint(id)?
                && known_url.trim_end_matches('/') == url
                && kinds
                    .protocol(known_kind)
                    .is_some_and(|k| k.kind() == pr.kind())
            {
                p.api_key = existing.api_key.clone();
                p.headers = expand_hdrs(&existing.headers, true)?;
                resolve_cred(&p)?
            } else {
                ProviderCred::default()
            }
        }
        SavedProviderKey::Set(token) => ProviderCred {
            token: Some(token.to_owned()),
            ..Default::default()
        },
        SavedProviderKey::Remove => ProviderCred::default(),
    };
    Ok(discover(kinds, &p, &cred, pr).await)
}

impl DiscoveryResult {
    fn cached_models(&self, id: &str) -> Option<Vec<CachedModel>> {
        mc::read_provider(id, self.scope.as_ref()?)
    }
}

pub(crate) async fn store_discovery(id: &str, d: &DiscoveryResult) {
    if let (Some(scope), Some(rows)) = (&d.scope, &d.rows) {
        mc::store_provider_or_warn(id, scope, rows).await;
    }
}

fn unsupported(p: &ParsedProvider, cred: &ProviderCred, reason: &str) -> Plan {
    eprintln!("hya: {reason}");
    Plan {
        routes: Vec::new(),
        models: Vec::new(),
        state: ProviderCatalogState {
            provider_id: p.id.clone(),
            kind: p.kind.clone(),
            supports_oauth: false,
            min_output_tokens: 1,
            source: PCS::None,
            auth: cred.status(),
            result: PCR::Unsupported,
        },
    }
}

fn plan_one(
    p: &ParsedProvider,
    cred: &ProviderCred,
    pr: &Arc<dyn Protocol>,
    cached: &[CachedModel],
    d: Option<&DiscoveryResult>,
    kinds: &ProviderKinds,
) -> anyhow::Result<Plan> {
    let mut p = p.clone();
    p.auth_disc |= d.is_some_and(|d| d.rows.is_some());
    let (merged, skipped) = merge_models(&p, cached, kinds)?;
    for (mid, r) in &skipped {
        eprintln!("hya: skipped model `{mid}` — {r}");
    }
    if merged.is_empty() && !skipped.is_empty() {
        let reason = skipped
            .iter()
            .map(|(_, r)| r.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        return Ok(unsupported(&p, cred, &reason));
    }
    let auth = d.map_or_else(|| cred.status(), |d| d.auth);
    let source = if merged.is_empty() {
        PCS::None
    } else if merged.iter().any(|m| m.source != MCS::Configured) {
        PCS::Discovered
    } else {
        PCS::Configured
    };
    let result = if merged.is_empty() {
        d.map_or(PCR::Empty, |d| d.result)
    } else {
        PCR::Models
    };
    let state = ProviderCatalogState {
        provider_id: p.id.clone(),
        kind: pr.kind().into(),
        supports_oauth: kinds.supports_oauth(pr.kind()),
        min_output_tokens: pr.min_output_tokens(),
        source,
        auth,
        result,
    };
    if merged.is_empty() {
        if auth == PAS::AuthRequired
            && let Some(e) = d.and_then(DiscoveryResult::error_message)
        {
            eprintln!("hya: {e}");
        }
        return Ok(Plan {
            routes: Vec::new(),
            models: Vec::new(),
            state,
        });
    }
    let mut parts: Vec<(&str, Vec<ModelEntry>)> = Vec::new();
    for m in &merged {
        match parts.iter_mut().find(|(k, _)| *k == m.kind) {
            Some((_, v)) => v.push(m.clone()),
            None => parts.push((&m.kind, vec![m.clone()])),
        }
    }
    parts.sort_by_key(|(k, _)| usize::from(*k != pr.kind()));
    let (mut routes, mut models) = (Vec::with_capacity(parts.len()), Vec::new());
    for (kind, part) in parts {
        let route = build_route(
            &p,
            cred,
            kind_proto(kinds, &p.id, kind)?,
            kinds,
            &part,
            kind == pr.kind(),
        )?;
        models.extend(route.catalog());
        routes.push(route);
    }
    Ok(Plan {
        routes,
        models,
        state,
    })
}

pub fn parse() -> anyhow::Result<Option<ParsedConfig>> {
    let path = active_config_path();
    let report = super::load_existing_layers(&path, &[])?;
    let mpath = models_path_from_report(&path, &report);
    let ppath = super::permissions_path_from_report(&path, &report);
    let exists = path.try_exists()?
        || super::profile_path(&path, report.settings.active_profile())?.try_exists()?
        || mpath.try_exists()?
        || ppath.try_exists()?
        || report.settings.file.permission_preset.is_some();
    if !exists {
        return Ok(None);
    }
    Ok(Some(ParsedConfig {
        path,
        models: load_models_at(&mpath)?,
        permissions_store: Arc::new(PermissionsStore::with_preset(
            ppath,
            report.settings.file.permission_preset.clone(),
        )?),
        file: report.settings.file,
    }))
}

fn prep_local(m: &mut ModelsFile) -> (bool, BTreeSet<String>) {
    let local = m.catalog.discover_local
        && !std::env::var_os("HYA_DISABLE_LOCAL_DISCOVERY").is_some_and(|v| v == "1");
    let mut imp = BTreeSet::new();
    if local {
        for id in ["ollama", "lmstudio"] {
            if !m.providers.contains_key(id) {
                m.providers.insert(
                    id.into(),
                    ProviderConfig {
                        enabled: true,
                        ..Default::default()
                    },
                );
                imp.insert(id.into());
            }
        }
    }
    (local, imp)
}

fn splice(
    cur: Option<(&Snap, &ProviderRouter)>,
    replaced: &BTreeSet<String>,
    mut plans: Vec<Plan>,
    req_def: Option<ModelRef>,
) -> (ProviderRouter, Arc<Snap>) {
    plans.sort_unstable_by(|a, b| a.state.provider_id.cmp(&b.state.provider_id));
    let (mut states, mut models) = match cur {
        Some((c, _)) => (
            c.providers()
                .iter()
                .filter(|s| !replaced.contains(&s.provider_id) && s.source != PCS::Offline)
                .cloned()
                .collect(),
            c.models()
                .iter()
                .filter(|m| !replaced.contains(&m.provider_id) && m.source != MCS::Offline)
                .cloned()
                .collect(),
        ),
        None => (Vec::new(), Vec::new()),
    };
    for p in &plans {
        states.push(p.state.clone());
        models.extend(p.models.iter().cloned());
    }
    states.sort_unstable_by(|a, b| a.provider_id.cmp(&b.provider_id));
    let catalog = Arc::new(Snap::build(
        models,
        states,
        req_def.or_else(|| cur.map(|(c, _)| c.default_model().clone())),
    ));
    let offline = catalog.models().iter().all(|m| m.source == MCS::Offline);
    let mut router = match cur {
        Some((c, r)) => {
            let had_off = c.models().iter().all(|m| m.source == MCS::Offline);
            let mut r = r.clone();
            r.retain(|p| !(replaced.contains(p.id()) || (had_off && p.id() == "hya")));
            r
        }
        None => ProviderRouter::new(),
    };
    for p in plans {
        for r in p.routes {
            router = match r {
                PlannedRoute::Http(h) => router.with_http(h),
                PlannedRoute::Process(pr) => router.with(pr),
            };
        }
    }
    if offline {
        router = router.with(Arc::new(crate::provider::DevProvider::new()));
    }
    (router.with_catalog_snapshot(Arc::clone(&catalog)), catalog)
}

pub async fn resolve(
    parsed: ParsedConfig,
    kinds: &Arc<ProviderKinds>,
) -> anyhow::Result<ResolvedConfig> {
    let ParsedConfig {
        path,
        file,
        mut models,
        permissions_store,
    } = parsed;
    let permission = super::compile_effective_policy(
        &permissions_store.snapshot(),
        file.permission_preset.as_deref(),
        &[],
        None,
    )?;
    let mcp = resolve_mcp(&file)?;
    let (local, implicit_local) = prep_local(&mut models);
    let declared = resolve_providers_filtered(&models, file.provider_retry.as_ref(), None, true)?;
    let filtered_reg = declared.iter().any(|p| !is_local(&p.id));
    let (mut providers, mut plans) = (Vec::with_capacity(declared.len()), Vec::new());
    for p in declared {
        match prepare_provider(&p, kinds) {
            Ok((cred, pr)) => {
                let cached = cred.cached_models(&p.id);
                providers.push((p, cred, pr, cached));
            }
            Err(pl) => plans.push(pl),
        }
    }
    if filtered_reg {
        let mut fams = BTreeSet::from(["deepseek"]);
        for (p, _, pr, cached) in providers
            .iter()
            .filter(|(p, ..)| !implicit_local.contains(&p.id))
        {
            fams.extend([p.id.as_str(), pr.kind()]);
            fams.extend(
                p.models
                    .iter()
                    .filter_map(|m| kinds.protocol(&m.kind))
                    .map(|pr| pr.kind()),
            );
            fams.extend(
                cached
                    .iter()
                    .flatten()
                    .map(|r| r.id.trim())
                    .chain(p.models.iter().map(|m| m.id.as_str()))
                    .filter_map(|id| id.split_once('/').map(|(v, _)| v)),
            );
        }
        let reg = mc::startup_registry(
            models.catalog.models_dev,
            models.catalog.refresh_ttl_hours,
            Some(&fams),
        )
        .await
        .map(Arc::new);
        for (p, ..) in providers
            .iter_mut()
            .filter(|(p, ..)| !implicit_local.contains(&p.id))
        {
            p.registry.clone_from(&reg);
        }
    }
    let litellm = if providers.is_empty() {
        None
    } else {
        mc::startup_litellm(models.catalog.litellm, models.catalog.refresh_ttl_hours).map(Arc::new)
    };
    let mut pending_discovery = Vec::new();
    for (mut p, cred, pr, cached) in providers {
        p.litellm.clone_from(&litellm);
        p.auth_disc = cached.is_some();
        let (cached, implicit, fetch) = (
            cached.unwrap_or_default(),
            implicit_local.contains(&p.id),
            local || !is_local(&p.id),
        );
        let pend = PendingCatalogDiscovery {
            provider_id: p.id.clone(),
            base_url: p.base_url.clone(),
            provider: p.clone(),
            kinds: Arc::clone(kinds),
            implicit,
            filtered_registry: !implicit && filtered_reg,
        };
        if implicit && cached.is_empty() && p.models.is_empty() {
            if fetch {
                pending_discovery.push(pend);
            }
            continue;
        }
        if !implicit && fetch && (cached.is_empty() || p.models.is_empty()) {
            pending_discovery.push(pend);
        }
        plans.push(plan_one(&p, &cred, &pr, &cached, None, kinds)?);
    }
    let live_ids: BTreeSet<_> = plans
        .iter()
        .flat_map(|pl| &pl.models)
        .map(|r| format!("{}/{}", r.provider_id, r.model_id))
        .collect();
    let req_def = match file.default_model.as_deref() {
        Some(v) if v.starts_with('@') => super::resolve_categories(&file)?
            .resolve_servable(v.trim_start_matches('@'), |m| {
                live_ids.contains(m.as_str().split_once('#').map_or(m.as_str(), |(b, _)| b))
            })
            .map(|r| r.model)
            .or_else(|| Some(ModelRef::new(v))),
        Some(v) => Some(ModelRef::new(v)),
        None => None,
    };
    let (router, catalog) = splice(None, &BTreeSet::new(), plans, req_def);
    if let Some(v) = file.reasoning.as_deref()
        && ReasoningEffort::parse(v).is_none()
    {
        anyhow::bail!("invalid global reasoning effort `{v}`");
    }
    Ok(ResolvedConfig {
        router,
        default_model: catalog.default_model().to_string(),
        catalog,
        mcp,
        default_agent: file.default_agent.clone(),
        plugins: file.plugins.clone(),
        permission,
        pending_discovery,
        settings: EngineSettings {
            file,
            config_file: Some(path),
            permissions_store: Some(permissions_store),
            ..Default::default()
        },
    })
}

// Startup discovery can be queued while clients replace or delete a provider.
// Resolve the queued IDs under the same lock as live catalog changes.
pub(crate) fn update_pending(pending: &mut Vec<PendingCatalogDiscovery>) -> anyhow::Result<()> {
    let cfg = active_config_path();
    let report = super::load_existing_layers(&cfg, &[])?;
    let mut models = load_models_at(&models_path_from_report(&cfg, &report))?;
    let ids = pending.iter().map(|e| e.provider_id.clone()).collect();
    let (local, implicit) = prep_local(&mut models);
    let mut current: BTreeMap<_, _> = resolve_providers_filtered(
        &models,
        report.settings.file.provider_retry.as_ref(),
        Some(&ids),
        true,
    )?
    .into_iter()
    .map(|p| (p.id.clone(), p))
    .collect();
    pending.retain_mut(|entry| {
        let Some(mut provider) = current.remove(&entry.provider_id) else {
            return false;
        };
        if !local && is_local(&provider.id) {
            return false;
        }
        entry.implicit = implicit.contains(&provider.id);
        provider.registry = entry.provider.registry.take();
        provider.litellm = entry.provider.litellm.take();
        entry.base_url.clone_from(&provider.base_url);
        entry.provider = provider;
        true
    });
    Ok(())
}

pub(crate) async fn refresh_pending_catalogs(
    pending: Vec<PendingCatalogDiscovery>,
    cur: &Snap,
    cur_router: &ProviderRouter,
) -> anyhow::Result<(ProviderRouter, Arc<Snap>)> {
    let replaced: BTreeSet<_> = pending.iter().map(|e| e.provider_id.clone()).collect();
    let sem = Arc::new(tokio::sync::Semaphore::new(4));
    let (mut prep, mut plans) = (
        Vec::with_capacity(pending.len()),
        Vec::with_capacity(pending.len()),
    );
    for e in pending {
        match prepare_provider(&e.provider, &e.kinds) {
            Ok((cred, pr)) => prep.push((e, cred, pr)),
            Err(pl) => plans.push(pl),
        }
    }
    let disc = futures::future::join_all(prep.into_iter().map(|(e, cred, pr)| {
        let sem = Arc::clone(&sem);
        async move {
            let _p = sem.acquire_owned().await.ok();
            let d = discover(&e.kinds, &e.provider, &cred, Arc::clone(&pr)).await;
            (e, cred, pr, d)
        }
    }))
    .await;
    let mut full_reg: Option<Option<Arc<ModelRegistry>>> = None;
    for (mut e, cred, pr, d) in disc {
        let cached = d.cached_models(&e.provider_id);
        e.provider.auth_disc = cached.is_some();
        let cached = cached.unwrap_or_default();
        if e.implicit && d.model_count() == 0 && cached.is_empty() {
            continue;
        }
        if e.filtered_registry && d.model_count() > 0 {
            let reg = match &full_reg {
                Some(r) => r.clone(),
                None => {
                    let r = mc::read_cached_full_registry().await.map(Arc::new);
                    full_reg = Some(r.clone());
                    r
                }
            };
            if reg.is_some() {
                e.provider.registry = reg;
            }
        }
        store_discovery(&e.provider_id, &d).await;
        plans.push(plan_one(
            &e.provider,
            &cred,
            &pr,
            d.rows.as_deref().unwrap_or(&cached),
            Some(&d),
            &e.kinds,
        )?);
    }
    Ok(splice(Some((cur, cur_router)), &replaced, plans, None))
}

pub(crate) async fn rebuild_providers(
    ids: Option<&BTreeSet<String>>,
    mode: DiscoverMode,
    cur: &Snap,
    cur_router: &ProviderRouter,
    kinds: &ProviderKinds,
) -> anyhow::Result<ProviderRebuild> {
    let (mut selected, mut local, mut implicit_local) = (Vec::new(), false, BTreeSet::new());
    if let Some(mut parsed) = parse()? {
        (local, implicit_local) = prep_local(&mut parsed.models);
        selected = resolve_providers_filtered(
            &parsed.models,
            parsed.file.provider_retry.as_ref(),
            ids,
            true,
        )?;
        let force = matches!(mode, DiscoverMode::Always);
        if !selected.is_empty() {
            let catalog = &parsed.models.catalog;
            let sync_models_dev =
                catalog.models_dev && (force || selected.iter().any(|p| !is_local(&p.id)));
            let (reg, litellm) = tokio::join!(
                mc::synced_registry(sync_models_dev, catalog.refresh_ttl_hours, force),
                mc::synced_litellm(catalog.litellm, catalog.refresh_ttl_hours, force),
            );
            let (reg, litellm) = (reg.map(Arc::new), litellm.map(Arc::new));
            for p in &mut selected {
                p.registry.clone_from(&reg);
                p.litellm.clone_from(&litellm);
            }
        }
    }
    let configured: BTreeSet<_> = selected
        .iter()
        .filter(|p| !implicit_local.contains(&p.id))
        .map(|p| p.id.clone())
        .collect();
    let mut replaced = configured.clone();
    match ids {
        Some(ids) => replaced.extend(ids.iter().cloned()),
        None => replaced.extend(cur.providers().iter().map(|s| s.provider_id.clone())),
    }
    let mut plans = Vec::with_capacity(selected.len());
    let mut discovery = BTreeMap::new();
    for mut p in selected {
        let (cred, pr) = match prepare_provider(&p, kinds) {
            Ok(x) => x,
            Err(pl) => {
                plans.push(pl);
                continue;
            }
        };
        let cached = cred.cached_models(&p.id);
        p.auth_disc = cached.is_some();
        let mut cached = cached.unwrap_or_default();
        let fetch = (local || !is_local(&p.id))
            && match mode {
                DiscoverMode::Always | DiscoverMode::ProviderUpsert => true,
                DiscoverMode::IfUncached => cached.is_empty(),
                DiscoverMode::Never => false,
            };
        let outcome = if fetch {
            let d = discover(kinds, &p, &cred, Arc::clone(&pr)).await;
            store_discovery(&p.id, &d).await;
            if let Some(rows) = &d.rows {
                cached = rows.clone();
            } else if d.scope != cred.catalog_scope {
                let matching_cache = d.cached_models(&p.id);
                p.auth_disc = matching_cache.is_some();
                cached = matching_cache.unwrap_or_default();
            }
            Some(d)
        } else {
            None
        };
        if implicit_local.contains(&p.id) && cached.is_empty() {
            continue;
        }
        plans.push(plan_one(&p, &cred, &pr, &cached, outcome.as_ref(), kinds)?);
        if let Some(d) = outcome {
            discovery.insert(p.id.clone(), d);
        }
    }
    let (router, catalog) = splice(Some((cur, cur_router)), &replaced, plans, None);
    Ok(ProviderRebuild {
        router,
        catalog,
        configured,
        discovery,
    })
}

pub(crate) struct ProbeAccountTarget {
    pub(crate) provider_id: String,
    pub(crate) kind: String,
    pub(crate) base_url: String,
    pub(crate) credential: Option<RouteCredential>,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) proxy: Option<String>,
}

pub(crate) fn merged_provider_accounts(
    auth_file: Option<&Path>,
    models_file: Option<&Path>,
    provider_filter: Option<&str>,
) -> anyhow::Result<Vec<(String, Vec<ProviderAccountCandidate>)>> {
    if let Some(p) = provider_filter {
        crate::app::auth::validate_provider_id(p)?;
    }
    let models = match models_file {
        Some(path) => load_models_at(path)?,
        None => match super::active_models_path() {
            Ok(path) => load_models_at(&path)?,
            Err(_) => ModelsFile::default(),
        },
    };
    let mut parsed_map: BTreeMap<String, ParsedProvider> = BTreeMap::new();
    for p in resolve_providers_filtered(&models, None, None, false)? {
        parsed_map.insert(p.id.clone(), p);
    }
    let auth_map = match auth_file
        .map(Path::to_path_buf)
        .or_else(crate::app::auth::auth_file_path)
    {
        Some(path) => {
            let cache = crate::app::auth::cached_auth_file(path);
            match provider_filter {
                Some(p) => {
                    let metas = cache.accounts_meta(p, false)?;
                    if metas.is_empty() {
                        BTreeMap::new()
                    } else {
                        BTreeMap::from([(p.to_owned(), metas)])
                    }
                }
                None => cache.all_accounts_meta(false)?,
            }
        }
        None => BTreeMap::new(),
    };
    let mut provider_ids: BTreeSet<String> = BTreeSet::new();
    match provider_filter {
        Some(p) => {
            if auth_map.contains_key(p)
                || parsed_map
                    .get(p)
                    .is_some_and(|cfg| !cfg.accounts.is_empty())
            {
                provider_ids.insert(p.to_owned());
            }
        }
        None => {
            provider_ids.extend(auth_map.keys().cloned());
            for (id, cfg) in &parsed_map {
                if !cfg.accounts.is_empty() {
                    provider_ids.insert(id.clone());
                }
            }
        }
    }
    let mut groups = Vec::with_capacity(provider_ids.len());
    for pid in provider_ids {
        let default_url = parsed_map
            .get(&pid)
            .map(|p| p.base_url.as_str())
            .or_else(|| preset(&pid).map(|pr| pr.1));
        let default_host = default_url.and_then(crate::app::auth::base_url_host);
        let mut cands = Vec::new();
        if let Some(metas) = auth_map.get(&pid) {
            for m in metas {
                cands.push(ProviderAccountCandidate {
                    account_id: m.account_id.clone(),
                    label: m.label.clone(),
                    auth_kind: m.auth_kind.clone(),
                    email: m.email.clone(),
                    base_url_host: m.base_url_host.clone().or_else(|| default_host.clone()),
                    active: m.active,
                    signed_in: m.signed_in,
                    expired: m.expired,
                });
            }
        }
        if let Some(cfg) = parsed_map.get(&pid) {
            for acc in &cfg.accounts {
                let signed_in = acc
                    .api_key
                    .as_deref()
                    .and_then(|raw| resolve_secret(raw).ok())
                    .is_some_and(|s| !s.trim().is_empty())
                    || is_local(&pid);
                cands.push(ProviderAccountCandidate {
                    account_id: format!("cfg:{}", acc.label),
                    label: Some(acc.label.clone()),
                    auth_kind: "config_api".into(),
                    email: None,
                    base_url_host: acc
                        .base_url
                        .as_deref()
                        .and_then(crate::app::auth::base_url_host)
                        .or_else(|| default_host.clone()),
                    active: false,
                    signed_in,
                    expired: false,
                });
            }
        }
        groups.push((pid, cands));
    }
    Ok(groups)
}

pub(crate) async fn resolve_probe_target(
    kinds: &ProviderKinds,
    auth_file: Option<&Path>,
    models_file: Option<&Path>,
    provider: &str,
    account_ref: &str,
) -> std::result::Result<ProbeAccountTarget, crate::tool::host_runtime::HostError> {
    use crate::tool::host_runtime::HostError;
    crate::app::auth::validate_provider_id(provider)
        .map_err(|e| HostError::InvalidInput(e.to_string()))?;
    let models = match models_file {
        Some(path) => load_models_at(path),
        None => match super::active_models_path() {
            Ok(path) => load_models_at(&path),
            Err(_) => Ok(ModelsFile::default()),
        },
    }
    .map_err(|e| HostError::Internal(e.to_string()))?;
    let parsed = resolve_providers_filtered(&models, None, None, true)
        .map_err(|e| HostError::Internal(e.to_string()))?
        .into_iter()
        .find(|p| p.id == provider);
    let provider_kind = parsed
        .as_ref()
        .map(|p| p.kind.clone())
        .or_else(|| preset(provider).map(|pr| pr.0.to_owned()))
        .unwrap_or_else(|| "openai".to_owned());
    let default_base_url = parsed
        .as_ref()
        .map(|p| p.base_url.clone())
        .or_else(|| preset(provider).map(|pr| pr.1.to_owned()));
    let provider_headers = parsed
        .as_ref()
        .map(|p| p.headers.clone())
        .unwrap_or_default();
    let provider_proxy = parsed.as_ref().and_then(|p| p.proxy.clone());

    let resolve_decl = |label: &str| -> Option<Result<ProbeAccountTarget, HostError>> {
        let acc = parsed
            .as_ref()?
            .accounts
            .iter()
            .find(|a| a.label == label)?;
        let Some(base_url) = acc.base_url.clone().or_else(|| default_base_url.clone()) else {
            return Some(Err(HostError::InvalidInput(format!(
                "provider `{provider}` account `cfg:{label}` has no base_url"
            ))));
        };
        let credential = match acc.api_key.as_deref() {
            Some(raw) => match resolve_secret(raw) {
                Ok(s) => {
                    let t = s.trim();
                    (!t.is_empty()).then(|| RouteCredential::new(t.to_owned(), None))
                }
                Err(e) => return Some(Err(HostError::InvalidInput(e.to_string()))),
            },
            None => None,
        };
        let mut headers = provider_headers.clone();
        headers.extend(acc.headers.clone());
        Some(Ok(ProbeAccountTarget {
            provider_id: provider.to_owned(),
            kind: provider_kind.clone(),
            base_url,
            credential,
            headers,
            proxy: provider_proxy.clone(),
        }))
    };

    if let Some(label) = account_ref.strip_prefix("cfg:") {
        return resolve_decl(label).unwrap_or_else(|| {
            Err(HostError::NotFound(format!(
                "provider `{provider}` has no account `{account_ref}`"
            )))
        });
    }

    if let Some(path) = auth_file
        .map(Path::to_path_buf)
        .or_else(crate::app::auth::auth_file_path)
    {
        let cache = crate::app::auth::cached_auth_file(path);
        match cache.credential_for(provider, Some(account_ref), false) {
            Ok(Some(entry)) => {
                let (entry, credential) =
                    resolve_saved_route(kinds, &cache, provider, entry, provider_proxy.as_deref())
                        .await
                        .map_err(map_oauth_err)
                        .map_err(|e| HostError::Unavailable(e.to_string()))?;
                let Some(base_url) = entry
                    .base_url()
                    .map(str::to_owned)
                    .or_else(|| default_base_url.clone())
                else {
                    return Err(HostError::InvalidInput(format!(
                        "provider `{provider}` account `{account_ref}` has no base_url"
                    )));
                };
                let mut headers = provider_headers;
                headers.extend(entry.headers().clone());
                return Ok(ProbeAccountTarget {
                    provider_id: provider.to_owned(),
                    kind: provider_kind,
                    base_url,
                    credential,
                    headers,
                    proxy: provider_proxy,
                });
            }
            Ok(None) => {}
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                return Err(HostError::PermissionDenied(e.to_string()));
            }
            Err(e) => return Err(HostError::Storage(e.to_string())),
        }
    }

    if let Some(res) = resolve_decl(account_ref) {
        return res;
    }

    Err(HostError::NotFound(format!(
        "provider `{provider}` has no account `{account_ref}`"
    )))
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::app::installed_bundle_refresh::ActiveBundles;
    use crate::app::provider_kinds::load_from_active;
    use crate::bundle::{BundleSource, SourceFile, prepare::prepare_package};
    use crate::provider::{OAuthHttpClient, OAuthLoginRequest, ReqwestOAuthHttpClient};

    /// Loads two mock process providers: `cli-proc` declares
    /// `endpoint: none`, `http-proc` declares nothing.
    async fn endpoint_kinds() -> Arc<ProviderKinds> {
        const MOCK_PY: &str = r#"import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        base = {"aliases": [], "description": "mock", "min_output_tokens": 1}
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocol_version": 1,
            "plugin": {"id": "mock-endpoint", "version": "0.1.0", "kind": "bun"},
            "tools": [], "hooks": [],
            "providers": [
                dict(base, kind="cli-proc", endpoint="none", supports_subscription_auth=True),
                dict(base, kind="http-proc"),
            ],
        }}) + "\n")
        sys.stdout.flush()
    elif msg.get("method") == "shutdown":
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}) + "\n")
        sys.stdout.flush()
        break
"#;
        let prepared = prepare_package(BundleSource::new(
            "mock-endpoint",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    r#"kind: Bundle
schema_version: 2
identity:
  id: test/provider-endpoint
  version: 0.1.0
  publisher: test
namespace: mock-endpoint
runtime:
  kind: js
  mode: process
  command: [python3, '${BUNDLE_ROOT}/dist/main.py']
  capabilities: [providers]
assets:
  - { id: main, path: dist/main.py }
"#
                    .as_bytes(),
                ),
                SourceFile::new("dist/main.py", MOCK_PY.as_bytes()),
            ],
        ))
        .unwrap();
        let active = ActiveBundles {
            unsatisfied: Vec::new(),
            prerequisite_failures: Default::default(),
            installed: vec![prepared],
            profile_overrides: Default::default(),
            unreadable: Vec::new(),
            preloaded: None,
        };
        load_from_active(&active).await.unwrap()
    }

    #[tokio::test]
    async fn a_provider_whose_kind_declares_no_endpoint_needs_no_base_url() {
        let kinds = endpoint_kinds().await;
        assert!(kinds.endpoint_optional("cli-proc"));
        assert!(!kinds.endpoint_optional("http-proc"));
        assert!(!kinds.endpoint_optional("openai"));

        // The file parses without base_url; the kind decides once known.
        let file = parse_models(
            "schema_version = 1\n[providers.agy]\nkind = \"cli-proc\"\n\n[providers.web]\nkind = \"http-proc\"\n",
        )
        .unwrap();
        let parsed = resolve_providers_filtered(&file, None, None, false).unwrap();
        assert!(parsed.iter().all(|p| p.base_url.is_empty()));
        assert_eq!(require_endpoint(&kinds, "agy", "cli-proc", ""), Ok(()));
        assert_eq!(
            require_endpoint(&kinds, "web", "http-proc", ""),
            Err("provider web requires base_url".into())
        );
        assert_eq!(
            require_endpoint(&kinds, "web", "http-proc", "https://x.example"),
            Ok(())
        );

        // A per-model HTTP codec still needs an endpoint.
        let file = parse_models(
            "schema_version = 1\n[providers.agy]\nkind = 'cli-proc'\nmodels = [{ id = 'web', kind = 'openai' }]\n",
        ).unwrap();
        let parsed = resolve_providers_filtered(&file, None, None, false).unwrap();
        let plan = plan_one(
            &parsed[0],
            &ProviderCred::default(),
            kinds.protocol("cli-proc").unwrap(),
            &[],
            None,
            &kinds,
        );
        assert!(matches!(plan, Err(e) if e.to_string().contains("requires base_url")));

        // A present base_url is still checked while parsing.
        let bad = parse_models(
            "schema_version = 1\n[providers.agy]\nkind = \"cli-proc\"\nbase_url = \"ftp://x\"\n",
        )
        .unwrap();
        assert!(resolve_providers_filtered(&bad, None, None, false).is_err());
    }

    #[tokio::test]
    async fn removing_the_endpoint_preserves_models_that_override_the_protocol() {
        use crate::app::provider_control::persist_provider_upsert;
        let kinds = endpoint_kinds().await;
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("config.toml");
        let models = dir.path().join("models.toml");
        let before = "schema_version = 1\n[providers.agy]\nkind = 'cli-proc'\nbase_url = 'https://models.example'\nmodels = [{id = 'web', kind = 'openai'}]\n";
        std::fs::write(&cfg, "schema_version = 3\n").unwrap();
        std::fs::write(&models, before).unwrap();
        let result = persist_provider_upsert(
            &cfg,
            "agy",
            "cli-proc",
            "",
            SavedProviderKey::Keep,
            None,
            None,
            &kinds,
        )
        .await;
        assert_eq!(std::fs::read_to_string(&models).unwrap(), before);
        assert!(
            matches!(result, Err(ConfigEditError::Invalid(e)) if e.contains("requires base_url"))
        );
    }

    async fn mock_oauth_kinds(redirect_file: &Path) -> Arc<ProviderKinds> {
        let server_py = format!(
            r#"import json, sys
REDIRECT_FILE = {redirect_file:?}

def reply(rid, result=None, error=None):
    frame = {{"jsonrpc": "2.0", "id": rid}}
    if error is not None:
        frame["error"] = error
    else:
        frame["result"] = result
    sys.stdout.write(json.dumps(frame) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {{}}
    if method == "initialize":
        reply(rid, {{
            "protocol_version": 1,
            "plugin": {{"id": "mock-oauth-prov", "version": "0.1.0", "kind": "bun"}},
            "hooks": [],
            "tools": [],
            "providers": [{{
                "kind": "mock-oauth-anthropic",
                "aliases": [],
                "description": "Mock OAuth process provider",
                "min_output_tokens": 1,
                "prompt_cache": True,
                "tool_images": True,
                "reasoning_replay": "none",
                "reasoning_variant_labels": [],
                "supports_subscription_auth": True,
                "oauth": {{
                    "oauth_type": "mock-claude-plan",
                    "default_base_url": "https://api.anthropic.com/v1",
                    "default_model": "claude-sonnet-4-6",
                    "supports_loopback": True,
                    "supports_manual_code": True,
                    "supports_revoke": False,
                    "loopback_path": "/callback",
                    "authorize_origins": ["https://claude.ai"]
                }}
            }}, {{
                "kind": "mock-revocable",
                "description": "Mock revocable OAuth process provider",
                "oauth": {{
                    "oauth_type": "mock-revocable",
                    "default_base_url": "https://api.anthropic.com/v1",
                    "default_model": "claude-sonnet-4-6",
                    "supports_manual_code": True,
                    "supports_revoke": True,
                    "authorize_origins": ["https://claude.ai"]
                }}
            }}]
        }})
    elif method == "provider/oauth_start":
        assert params["oauth_type"] == "mock-claude-plan"
        if params["loopback"]:
            with open(REDIRECT_FILE, "w") as f:
                f.write(params["redirect_uri"] + "\nstate-xyz\n")
        else:
            assert "redirect_uri" not in params
        reply(rid, {{
            "flow_id": "flow-1",
            "authorize_url": "https://claude.ai/oauth/authorize?state=state-xyz",
            "state": "state-xyz",
            "loopback": params["loopback"]
        }})
    elif method == "provider/oauth_exchange":
        assert params["flow_id"] == "flow-1"
        assert params["code"] == "cb-code-99"
        assert params["state"] == "state-xyz"
        reply(rid, {{
            "credential": {{
                "oauth_type": "mock-claude-plan",
                "client_id": "cid-1",
                "access_token": "sk-ant-oat01-initial",
                "refresh_token": "sk-ant-ort01-initial",
                "expires_at": "2000-01-01T00:00:00Z",
                "account_id": "acct-42"
            }}
        }})
    elif method == "provider/oauth_refresh":
        if params["refresh_token"] == "sk-ant-ort01-revoked":
            reply(rid, {{
                "error": {{"kind": "needs_login", "message": "invalid_grant"}}
            }})
        elif params["refresh_token"] == "temporary-outage":
            reply(rid, {{
                "error": {{"kind": "network", "message": "token endpoint unavailable"}}
            }})
        else:
            assert params["refresh_token"] in ("sk-ant-ort01-initial", "malformed-expiry")
            reply(rid, {{
                "credential": {{
                    "oauth_type": "mock-claude-plan",
                    "client_id": "cid-1",
                    "access_token": "sk-ant-oat01-refreshed",
                    "refresh_token": "sk-ant-ort01-rotated",
                    "expires_at": "tomorrow" if params["refresh_token"] == "malformed-expiry" else "2099-01-02T00:00:00Z"
                }}
            }})
    elif method == "provider/oauth_revoke":
        assert params["oauth_type"] == "mock-revocable"
        if params["refresh_token"] == "fail":
            reply(rid, {{"ok": False, "error": {{"kind": "network"}}}})
        else:
            assert params["refresh_token"] == "success"
            reply(rid, {{"ok": True}})
    elif method == "provider/models":
        cred = params.get("credential") or {{}}
        assert cred.get("token") == "sk-ant-oat01-refreshed"
        assert cred.get("oauth_type") == "mock-claude-plan"
        assert cred.get("account_id") == "acct-42"
        if params["provider_id"] == "catalog-relay":
            assert params["base_url"] == "https://relay.invalid/v1"
            headers = params["headers"]
            assert len(headers) == 2
            assert {{name.lower(): value for name, value in headers.items()}} == {{
                "x-tenant": "account",
                "x-provider": "keep"
            }}
        reply(rid, {{
            "auth": "credentialed",
            "models": [{{"id": "claude-sonnet-4-6"}}],
            "error": None
        }})
    elif method == "shutdown":
        reply(rid, {{}})
        break
"#,
            redirect_file = redirect_file.display().to_string(),
        );

        let prepared = prepare_package(BundleSource::new(
            "mock-oauth-prov",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    r#"kind: Bundle
schema_version: 2
identity:
  id: test/mock-oauth-anthropic
  version: 0.1.0
  publisher: test
namespace: mock-oauth-prov
runtime:
  kind: js
  mode: process
  command: [python3, '${BUNDLE_ROOT}/dist/main.py']
  capabilities: [providers]
assets:
  - { id: main, path: dist/main.py }
"#
                    .as_bytes(),
                ),
                SourceFile::new("dist/main.py", server_py.as_bytes()),
            ],
        ))
        .unwrap();
        let active = ActiveBundles {
            unsatisfied: Vec::new(),
            prerequisite_failures: Default::default(),
            installed: vec![prepared],
            profile_overrides: Default::default(),
            unreadable: Vec::new(),
            preloaded: None,
        };
        load_from_active(&active).await.unwrap()
    }

    #[tokio::test]
    async fn manual_oauth_login_times_out_and_runtime_exits_with_stdin_open() {
        const CHILD: &str = "HYA_TEST_IDLE_OAUTH_STDIN";
        if std::env::var_os(CHILD).is_none() {
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .stdin(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let _open_stdin = child.stdin.take().unwrap();
            let output = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output())
                .await
                .expect("login runtime did not shut down while stdin was open")
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{stderr}");
            assert!(stderr.contains("Paste code#state or the full callback URL"));
            return;
        }

        let tmp = tempfile::tempdir().unwrap();
        let kinds = mock_oauth_kinds(&tmp.path().join("redirect.txt")).await;
        let flow = kinds.auth_flow("mock-claude-plan").unwrap();
        let err = flow
            .login(
                OAuthLoginRequest {
                    client_id: None,
                    login_hint: None,
                    id_token_hint: None,
                    loopback: false,
                    browser: Some(false),
                    timeout: Duration::from_millis(40),
                    interaction: std::sync::Arc::new(
                        crate::provider::login::TerminalLoginInteraction,
                    ),
                },
                Arc::new(ReqwestOAuthHttpClient::new().unwrap()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, OAuthError::Timeout(_)));
    }

    #[tokio::test]
    async fn process_oauth_discovery_refreshes_expired_login_before_model_rpc() {
        let tmp = tempfile::tempdir().unwrap();
        let redirect_file = tmp.path().join("redirect.txt");
        let kinds = mock_oauth_kinds(&redirect_file).await;
        assert!(kinds.supports_oauth("mock-oauth-anthropic"));
        let oauth_kind = kinds.oauth_kind("mock-claude-plan").unwrap();
        assert_eq!(oauth_kind.flow.oauth_type(), "mock-claude-plan");
        assert!(oauth_kind.flow.supports_loopback());
        assert!(!oauth_kind.flow.requires_loopback());
        assert!(!oauth_kind.flow.supports_revoke());

        // Discovery honors OAuth account-level base_url and case-insensitive header overrides.
        {
            let relay_path = tmp.path().join("relay-auth.json");
            let relay_provider = ParsedProvider {
                id: "catalog-relay".into(),
                kind: "mock-oauth-anthropic".into(),
                base_url: "https://provider.invalid/v1".into(),
                headers: [
                    ("x-tenant".into(), "default".into()),
                    ("x-provider".into(), "keep".into()),
                ]
                .into(),
                ..Default::default()
            };
            JsonFileCredentialStore::new(relay_path.clone())
                .save_account(
                    &relay_provider.id,
                    &AuthCredential::OAuth(crate::provider::OAuthCredential {
                        oauth_type: "mock-claude-plan".into(),
                        client_id: Some("cid-1".into()),
                        access_token: "sk-ant-oat01-refreshed".into(),
                        refresh_token: "sk-ant-ort01-rotated".into(),
                        expires_at: "2099-01-02T00:00:00Z".into(),
                        account_id: Some("acct-42".into()),
                        id_token: None,
                    }),
                    crate::app::auth::SaveAccountOptions {
                        base_url: Some("https://relay.invalid/v1".into()),
                        headers: [("X-Tenant".into(), "account".into())].into(),
                        ..Default::default()
                    },
                )
                .unwrap();
            let relay_cred = ProviderCred {
                saved: Some(relay_path),
                ..Default::default()
            };
            let protocol = kinds.protocol(&relay_provider.kind).unwrap().clone();
            let result = discover(&kinds, &relay_provider, &relay_cred, protocol).await;
            assert_eq!(result.result, PCR::Models, "{:?}", result.error);
            assert_eq!(result.rows.unwrap()[0].id, "claude-sonnet-4-6");
        }

        let redirect_file_bg = redirect_file.clone();
        let callback_task = tokio::spawn(async move {
            for _ in 0..100 {
                if let Ok(content) = std::fs::read_to_string(&redirect_file_bg) {
                    let mut lines = content.lines();
                    if let (Some(uri), Some(state)) = (lines.next(), lines.next()) {
                        let url = format!("{uri}?code=cb-code-99&state={state}");
                        let resp = reqwest::get(&url).await.unwrap();
                        assert_eq!(resp.status(), 200);
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("timed out waiting for loopback redirect URI");
        });

        let http = Arc::new(crate::provider::ReqwestOAuthHttpClient::new().unwrap());
        let cred = oauth_kind
            .flow
            .login(
                OAuthLoginRequest {
                    client_id: None,
                    login_hint: None,
                    id_token_hint: None,
                    loopback: true,
                    browser: Some(false),
                    timeout: Duration::from_secs(15),
                    interaction: std::sync::Arc::new(
                        crate::provider::login::TerminalLoginInteraction,
                    ),
                },
                Arc::clone(&http) as Arc<dyn OAuthHttpClient>,
            )
            .await
            .unwrap();
        callback_task.await.unwrap();
        assert_eq!(cred.access_token, "sk-ant-oat01-initial");
        assert_eq!(cred.refresh_token, "sk-ant-ort01-initial");
        assert_eq!(cred.account_id.as_deref(), Some("acct-42"));

        let path = tmp.path().join("auth.json");
        let store = JsonFileCredentialStore::new(path.clone());
        let provider = ParsedProvider {
            id: "anthropic".into(),
            kind: "mock-oauth-anthropic".into(),
            base_url: "https://api.anthropic.com/v1".into(),
            ..Default::default()
        };
        let account = store
            .save(&provider.id, &AuthCredential::OAuth(cred.clone()))
            .unwrap();
        let saved = ProviderCred {
            saved: Some(path.clone()),
            ..Default::default()
        };
        let protocol = kinds.protocol(&provider.kind).unwrap().clone();
        let result = discover(&kinds, &provider, &saved, protocol).await;
        assert_eq!(result.result, PCR::Models, "{:?}", result.error);
        assert_eq!(result.rows.unwrap()[0].id, "claude-sonnet-4-6");

        let stored = store.load(&provider.id).unwrap().unwrap();
        let refreshed = stored.oauth().unwrap();
        assert_eq!(refreshed.access_token, "sk-ant-oat01-refreshed");
        assert_eq!(refreshed.refresh_token, "sk-ant-ort01-rotated");
        assert_eq!(refreshed.account_id.as_deref(), Some("acct-42"));

        // Verify probing independently refreshes a selected expired account.
        store
            .save(&provider.id, &AuthCredential::OAuth(cred.clone()))
            .unwrap();
        let models = tmp.path().join("models.toml");
        std::fs::write(&models, DEFAULT_MODELS_TOML).unwrap();
        let target = resolve_probe_target(
            &kinds,
            Some(&path),
            Some(&models),
            &provider.id,
            &account.to_string(),
        )
        .await
        .unwrap();
        let route = target.credential.unwrap();
        assert_eq!(route.token.expose_secret(), "sk-ant-oat01-refreshed");
        assert_eq!(route.oauth_type.as_deref(), Some("mock-claude-plan"));

        let mut malformed = cred.clone();
        malformed.refresh_token = "malformed-expiry".into();
        let err = oauth_kind
            .flow
            .refresh(&malformed, Arc::clone(&http) as Arc<dyn OAuthHttpClient>)
            .await
            .unwrap_err();
        assert!(
            matches!(err, OAuthError::Protocol(msg) if msg.contains("expires_at must be RFC 3339"))
        );

        for (refresh_token, expected_auth, message) in [
            (
                "temporary-outage",
                PAS::Credentialed,
                "token endpoint unavailable",
            ),
            ("sk-ant-ort01-revoked", PAS::AuthRequired, "invalid_grant"),
        ] {
            let mut expired = cred.clone();
            expired.refresh_token = refresh_token.into();
            store
                .save(&provider.id, &AuthCredential::OAuth(expired))
                .unwrap();
            let saved = ProviderCred {
                token: Some(cred.access_token.clone()),
                ..saved.clone()
            };
            let protocol = kinds.protocol(&provider.kind).unwrap().clone();
            let outcome = discover(&kinds, &provider, &saved, protocol).await;
            assert_eq!(outcome.auth, expected_auth);
            assert_eq!(outcome.result, PCR::Unavailable);
            assert!(outcome.rows.is_none());
            assert!(outcome.error.unwrap().contains(message));
        }

        for (oauth_type, token, expected_warning) in [
            ("unavailable", "unused", Some("flow was unavailable")),
            ("mock-claude-plan", "unused", None),
            (
                "mock-revocable",
                "fail",
                Some("revocation was not confirmed"),
            ),
            ("mock-revocable", "success", None),
            ("chatgpt-plan", "unused", Some("ChatGPT Settings")),
        ] {
            let mut credential = cred.clone();
            credential.oauth_type = oauth_type.into();
            credential.refresh_token = token.into();
            let id = store
                .save("logout-test", &AuthCredential::OAuth(credential))
                .unwrap();
            let logout = store.begin_logout("logout-test", id).unwrap().unwrap();
            let warning = crate::app::oauth::logout_with_http(logout, false, Some(&kinds), || {
                assert_eq!(oauth_type, "mock-revocable");
                Ok(Arc::new(
                    crate::provider::ReqwestOAuthHttpClient::new().unwrap(),
                ))
            })
            .await
            .unwrap();
            match expected_warning {
                Some(expected) => assert!(warning.unwrap().contains(expected)),
                None => assert_eq!(warning, None),
            }
            assert!(matches!(
                store.load("logout-test").unwrap(),
                Some(AuthCredential::SignedOut(_))
            ));
        }
    }

    /// Serves one fixed response per connection and records each request head.
    async fn models_server(response: String) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut reader = BufReader::new(&mut s);
                let mut head = String::new();
                loop {
                    let n = reader.read_line(&mut head).await.unwrap();
                    if n == 0 || head.ends_with("\r\n\r\n") {
                        break;
                    }
                }
                log.lock().unwrap().push(head.to_ascii_lowercase());
                s.write_all(response.as_bytes()).await.unwrap();
                s.shutdown().await.unwrap();
            }
        });
        (url, seen)
    }

    #[tokio::test]
    async fn discovery_uses_active_account_endpoint_and_overrides_headers_case_insensitively() {
        let (default_url, default_seen) = models_server(
            "HTTP/1.1 401 Unauthorized\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}".into(),
        )
        .await;
        let body = r#"{"data":[{"id":"relay-model"}]}"#;
        let ok = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let (relay_url, relay_seen) = models_server(ok).await;

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("auth.json");
        JsonFileCredentialStore::new(path.clone())
            .save_account(
                "openai",
                &AuthCredential::Api {
                    token: "sk-relay-only".into(),
                },
                crate::app::auth::SaveAccountOptions {
                    mode: crate::app::auth::SaveAccountMode::InsertNew,
                    label: Some("relay".into()),
                    base_url: Some(relay_url),
                    headers: BTreeMap::from([("X-Relay".into(), "on".into())]),
                },
            )
            .unwrap();
        let kinds = ProviderKinds::core();
        let provider = ParsedProvider {
            id: "openai".into(),
            kind: "openai".into(),
            base_url: default_url,
            headers: BTreeMap::from([
                ("x-relay".into(), "off".into()),
                ("X-Provider-Default".into(), "keep".into()),
            ]),
            ..Default::default()
        };
        let cred = ProviderCred {
            saved: Some(path),
            ..Default::default()
        };
        let protocol = kinds.protocol("openai").unwrap().clone();
        let r = discover(&kinds, &provider, &cred, protocol).await;

        assert!(default_seen.lock().unwrap().is_empty());
        let relay = relay_seen.lock().unwrap();
        assert_eq!(relay.len(), 1);
        assert!(relay[0].contains("authorization: bearer sk-relay-only"));
        let routing: Vec<_> = relay[0]
            .lines()
            .filter(|line| line.starts_with("x-relay:"))
            .collect();
        assert_eq!(routing, ["x-relay: on"]);
        assert!(
            relay[0]
                .lines()
                .any(|line| line == "x-provider-default: keep")
        );
        assert_eq!(r.result, PCR::Models, "{:?}", r.error);
        assert_eq!(r.rows.unwrap()[0].id, "relay-model");
    }

    #[tokio::test]
    async fn litellm_prices_are_a_provider_scoped_last_fallback() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut env = crate::app::test_env::EnvGuard::new();
        env.set("HYA_HOME", tmp.path());
        env.remove("HYA_DISABLE_MODELS_FETCH");
        let config = tmp.path().join("config");
        let cache = crate::version::paths::cache_dir().unwrap();
        std::fs::create_dir_all(&config)?;
        std::fs::create_dir_all(&cache)?;
        std::fs::write(
            cache.join("models-litellm.json"),
            include_str!("../../../tests/fixtures/litellm_prices.json"),
        )?;
        std::fs::write(
            cache.join("models-registry.json"),
            r#"{"openai":{"models":{
                "hya-fixture-synced":{"cost":{"input":3.0,"output":4.0}},
                "hya-fixture-override":{"cost":{"input":3.0,"output":4.0,"cache_read":0.75}}
            }}}"#,
        )?;
        let models = config.join("models.toml");
        let source = r#"schema_version = 1
[catalog]
discover_local = false
[providers.openai]
api_key = "fixture-key"
[providers.openai.models.hya-fixture-base]
[providers.openai.models.hya-fixture-bare]
[providers.openai.models.hya-fixture-mismatch]
[providers.openai.models.hya-fixture-invalid]
[providers.openai.models.hya-fixture-non-base-only]
[providers.openai.models.hya-fixture-synced]
[providers.openai.models.gpt-5]
[providers.openai.models.hya-fixture-override]
cost = { input = 12.0, output = 17.0 }
[providers.relay]
kind = "openai"
base_url = "https://relay.invalid/v1"
api_key = "fixture-key"
models = ["hya-fixture-base", "hya-fixture-bare"]
"#;
        let kinds = Arc::new(ProviderKinds::core());
        let cost = |cfg: &ResolvedConfig, provider: &str, model: &str| {
            cfg.catalog
                .models()
                .iter()
                .find(|r| r.provider_id == provider && r.model_id == model)
                .unwrap()
                .capabilities
                .cost
        };
        std::fs::write(&models, source)?;
        let cfg = resolve(parse()?.unwrap(), &kinds).await?;
        assert_eq!(
            cost(&cfg, "openai", "hya-fixture-base"),
            ModelCost::checked(1.25, 10.0, Some(0.125), Some(2.5))
        );
        assert_eq!(
            cost(&cfg, "openai", "hya-fixture-bare"),
            ModelCost::checked(1.0, 2.0, None, None)
        );
        for model in [
            "hya-fixture-mismatch",
            "hya-fixture-invalid",
            "hya-fixture-non-base-only",
        ] {
            assert_eq!(cost(&cfg, "openai", model), None);
        }
        assert_eq!(cost(&cfg, "relay", "hya-fixture-base"), None);
        assert_eq!(cost(&cfg, "relay", "hya-fixture-bare"), None);
        assert_eq!(
            cost(&cfg, "openai", "hya-fixture-synced"),
            ModelCost::checked(3.0, 4.0, None, None)
        );
        let offline = embedded_registry()
            .get("openai", "gpt-5")
            .and_then(|m| m.cost);
        assert!(offline.is_some());
        assert_eq!(cost(&cfg, "openai", "gpt-5"), offline);
        // The override's rates win. models.dev fills the cache-read rate
        // before LiteLLM can; only LiteLLM has the cache-write rate.
        assert_eq!(
            cost(&cfg, "openai", "hya-fixture-override"),
            ModelCost::checked(12.0, 17.0, Some(0.75), Some(0.5))
        );

        std::fs::write(
            &models,
            source.replace("[catalog]", "[catalog]\nlitellm = false"),
        )?;
        let disabled = resolve(parse()?.unwrap(), &kinds).await?;
        assert_eq!(cost(&disabled, "openai", "hya-fixture-base"), None);
        assert_eq!(
            cost(&disabled, "openai", "hya-fixture-synced"),
            ModelCost::checked(3.0, 4.0, None, None)
        );
        Ok(())
    }

    #[tokio::test]
    async fn partial_cost_override_keeps_fetched_cache_rates() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut env = crate::app::test_env::EnvGuard::new();
        env.set("HYA_HOME", tmp.path());
        env.remove("HYA_DISABLE_MODELS_FETCH");
        let config = tmp.path().join("config");
        let cache = crate::version::paths::cache_dir().unwrap();
        std::fs::create_dir_all(&config)?;
        std::fs::create_dir_all(&cache)?;
        std::fs::write(
            cache.join("models-registry.json"),
            r#"{"openai":{"models":{"hya-fixture-cached":{"cost":{
                "input":9.0,"output":9.0,"cache_read":0.3,"cache_write":3.75
            }}}}}"#,
        )?;
        std::fs::write(
            config.join("models.toml"),
            r#"schema_version = 1
[catalog]
discover_local = false
litellm = false
[providers.openai]
api_key = "fixture-key"
[providers.openai.models.hya-fixture-cached]
cost = { input = 3.0, output = 15.0 }
"#,
        )?;
        let cfg = resolve(parse()?.unwrap(), &Arc::new(ProviderKinds::core())).await?;
        let price = cfg
            .catalog
            .models()
            .iter()
            .find(|r| r.model_id == "hya-fixture-cached")
            .unwrap()
            .capabilities
            .cost;
        assert_eq!(price, ModelCost::checked(3.0, 15.0, Some(0.3), Some(3.75)));
        let usd = price
            .unwrap()
            .usd_for(hya_native_v3_wire::domain::TokenUsage {
                input: 10_000,
                output: 5_000,
                cache_read: 2_000_000,
                ..Default::default()
            });
        assert!((usd.unwrap() - 0.705).abs() < 1e-12, "{usd:?}");
        Ok(())
    }

    #[tokio::test]
    async fn invalid_saved_credential_only_disables_its_provider() {
        let tmp = tempfile::tempdir().unwrap();
        let mut env = crate::app::test_env::EnvGuard::new();
        env.set("HYA_HOME", tmp.path());
        std::fs::create_dir_all(tmp.path().join("config")).unwrap();
        std::fs::create_dir_all(tmp.path().join("data")).unwrap();
        std::fs::write(
            tmp.path().join("config/models.toml"),
            r#"schema_version = 1
[catalog]
discover_local = false
models_dev = false
litellm = false
[providers.anthropic]
kind = "openai"
base_url = "http://127.0.0.1:9/v1"
models = ["m"]
[providers.openai]
kind = "openai"
base_url = "http://127.0.0.1:9/v1"
models = ["m"]
"#,
        )
        .unwrap();
        // A blank `expires_at` makes the openai entry fail to load.
        std::fs::write(
            tmp.path().join("data/auth.json"),
            r#"{"anthropic":{"type":"api","token":"sk-ant-valid"},"openai":{"type":"oauth","oauth_type":"chatgpt-plan","access_token":"a","refresh_token":"r","expires_at":""}}"#,
        )
        .unwrap();
        let kinds = Arc::new(ProviderKinds::core());
        let resolved = resolve(parse().unwrap().unwrap(), &kinds).await.unwrap();

        assert!(
            resolved
                .catalog
                .models()
                .iter()
                .any(|m| m.provider_id == "anthropic")
        );
        let openai = resolved
            .catalog
            .providers()
            .iter()
            .find(|s| s.provider_id == "openai")
            .unwrap();
        assert_eq!(openai.result, PCR::Unsupported);
    }
}
