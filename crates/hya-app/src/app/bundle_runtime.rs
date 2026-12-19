//! Prepare immutable bundle process/MCP/native resources before generation publication.

mod commands;
pub use commands::commands_from_bundles;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
#[cfg(all(unix, feature = "native-v3"))]
use std::sync::atomic::{AtomicBool, Ordering};

use crate::app::bundle_config::{
    BundleConfigLocation, argv_vars, expand_vars, resolve_process_command,
};
use crate::app::plugin_adapter::{
    PluginHostAdapter, parse_skill_contribution, session_usage_reader,
};
use crate::app::runtime_source::ReconcileError;
use crate::app::{
    files::DirGuard,
    provider_sources::{BundleKinds, ProcessProviderHost},
};
use crate::bundle::{
    Bundle, PreparedApi, PreparedCatalog, PreparedProcessExtension, PreparedProcessKind,
    PreparedResource, PreparedSchema,
};
use crate::core_kernel::CoreError;
use crate::engine::runtime_registry::{RuntimeSourceSkill, SourceSchema};
use crate::engine::{RuntimeSource, RuntimeSourceExport, RuntimeSourceId};
use crate::plugin::PluginHost;
use crate::plugin::config::PluginSpec;
use crate::plugin::mcp::{McpServerConfig, PreparedMcpServer};
use crate::plugin::messages::{PluginContributionSet, SkillContribution};
use crate::tool::{NamedTool, SkillCatalogEntry, Tool, ToolPermission};
use sha2::{Digest, Sha256};

pub const PROVIDER_FORWARDED_ENV: &[&str] = &[
    "HOME",
    "USER",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
];

macro_rules! ensure_inv {
    ($cond:expr, $($arg:tt)+) => {
        if !$cond {
            return Err(CoreError::Invalid(format!($($arg)+)));
        }
    };
}

#[derive(Clone)]
pub(crate) struct CachedBundleSource {
    pub(crate) source: RuntimeSource,
    pub(crate) providers: Option<Arc<BundleKinds>>,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) native: Option<Arc<NativeGeneration>>,
}

impl CachedBundleSource {
    /// Whether the source's native services failed to start, which shut its library down.
    pub(crate) fn failed(&self) -> bool {
        #[cfg(all(unix, feature = "native-v3"))]
        let failed = self
            .native
            .as_ref()
            .is_some_and(|n| n.failed.load(Ordering::Acquire) || n.loaded.bus.stale());
        #[cfg(not(all(unix, feature = "native-v3")))]
        let failed = false;
        failed
    }
}

#[cfg(all(unix, feature = "native-v3"))]
pub(crate) struct NativeGeneration {
    pub(crate) loaded: Arc<crate::app::native_rpc::LazyLoaded>,
    pub(crate) services: Vec<Arc<crate::app::native_v3::Service>>,
    pub(crate) reducer: Option<Arc<dyn crate::store::StatefulReducer>>,
    pub(crate) governor: Option<Arc<super::governor::Instance>>,
    retired: AtomicBool,
    failed: AtomicBool,
    drivers: Vec<Arc<dyn crate::tool::host_runtime::NativeDriver>>,
    tools: crate::tool_loader::NativeTools,
}

#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct BundleRuntimeConfig {
    location: BundleConfigLocation,
    digest: Option<[u8; 32]>,
    watched: bool,
}

struct BundleOwner {
    plugin: Option<Arc<PluginHostAdapter>>,
    _process_host: Option<Arc<ProcessProviderHost>>,
    #[cfg(all(unix, feature = "native-v3"))]
    native: Option<Arc<NativeGeneration>>,
    _mcp: Vec<Arc<PreparedMcpServer>>,
    _root: Option<DirGuard>,
}

pub(crate) struct BundleRuntimeParts<'a> {
    pub(crate) reads: Option<&'a Arc<dyn crate::engine::HostSessionReads>>,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) host_runtime: Option<&'a Arc<crate::app::host_runtime::AppHostRuntime>>,
    pub(crate) official: bool,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) preload: Option<Arc<crate::app::native_generation::Negotiated>>,
    pub(crate) preload_process: Option<Arc<ProcessProviderHost>>,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) defer_cached_services: bool,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) skip_services: bool,
}

#[cfg(all(unix, feature = "native-v3"))]
impl crate::app::native_v3::bus::Generation for NativeGeneration {
    fn peer(&self) -> &Arc<crate::app::native_rpc::LazyLoaded> {
        &self.loaded
    }

    fn has_services(&self) -> bool {
        !self.services.is_empty()
    }
}

#[cfg(all(unix, feature = "native-v3"))]
impl NativeGeneration {
    pub(crate) async fn start_services(&self) -> Result<(), CoreError> {
        if self.retired.load(Ordering::Acquire) {
            return Ok(());
        }
        let res = futures::future::join_all(
            self.services
                .iter()
                .map(|s| async move { (s.name(), s.start(&self.retired).await) }),
        )
        .await;
        if let Some((name, Err(e))) = res.into_iter().find(|(_, r)| r.is_err()) {
            self.failed.store(true, Ordering::Release);
            if let Some(g) = &self.governor {
                g.retire();
            }
            self.loaded.shutdown().await;
            return Err(CoreError::Invalid(format!(
                "start native v3 service `{name}`: {e}"
            )));
        }
        self.loaded.bus.started();
        Ok(())
    }

    pub(crate) fn retire(&self) {
        self.loaded.bus.retire();
        self.retired.store(true, Ordering::Release);
    }

    pub(crate) async fn stop_services(self: &Arc<Self>) {
        self.retire();
        let generation = self.clone();
        self.loaded
            .bus
            .after_drain(async move {
                generation.stop_ready_services().await;
            })
            .await;
    }

    async fn stop_ready_services(&self) {
        let deadline = tokio::time::Instant::now() + crate::tool_loader::TEARDOWN_DEADLINE;
        futures::future::join_all(self.services.iter().map(|s| async move {
            if let Err(e) = s
                .stop(hya_domain::domain::FinishCause::Shutdown, deadline)
                .await
            {
                tracing::warn!(service = s.name(), %e, "native v3 service stop failed");
            }
        }))
        .await;
    }
}

impl BundleRuntimeConfig {
    pub(crate) fn capture(
        bundle: &Bundle,
        process: Option<&PreparedProcessExtension>,
        location: BundleConfigLocation,
    ) -> Self {
        let has_js_res = bundle.agents().is_empty()
            && (!bundle.tools().is_empty() || !bundle.hooks().is_empty());
        let watched = !is_native_runtime(bundle)
            && (process.is_some() || !bundle.mcp().is_empty() || has_js_res);
        Self {
            digest: watched.then(|| location.content_digest()).flatten(),
            location,
            watched,
        }
    }
    pub(crate) fn location(&self) -> &BundleConfigLocation {
        &self.location
    }
    pub(crate) fn watched(&self) -> bool {
        self.watched
    }
    pub(crate) fn digest(&self) -> Option<[u8; 32]> {
        self.digest
    }
}

impl crate::engine::RuntimeSourceOwner for BundleOwner {
    fn tool_hooks(&self) -> Option<Arc<[crate::engine::hooks::HostToolHook]>> {
        self.plugin.as_ref().map(|p| p.tool_hooks.clone())
    }
    fn chat_params_hook(&self) -> Option<&dyn crate::engine::hooks::ChatParamsHook> {
        self.plugin
            .as_deref()
            .map(|p| p as &dyn crate::engine::hooks::ChatParamsHook)
    }
    #[cfg(all(unix, feature = "native-v3"))]
    fn register_native_tools(&self, reg: &crate::tool::ToolRegistry) -> Result<(), String> {
        if let Some(n) = &self.native {
            n.tools.register(reg)?;
        }
        Ok(())
    }
    #[cfg(all(unix, feature = "native-v3"))]
    fn native_tools(&self) -> Option<&crate::tool::ToolRegistrySnapshot> {
        Some(self.native.as_ref()?.tools.exports())
    }
    #[cfg(all(unix, feature = "native-v3"))]
    fn push_services(&self) -> Vec<Arc<dyn crate::engine::PushService>> {
        self.native
            .iter()
            .flat_map(|n| n.services.iter().cloned())
            .map(|s| s as Arc<dyn crate::engine::PushService>)
            .collect()
    }
    #[cfg(all(unix, feature = "native-v3"))]
    fn drivers(&self) -> &[Arc<dyn crate::tool::host_runtime::NativeDriver>] {
        self.native.as_ref().map_or(&[], |n| &n.drivers)
    }
    fn shutdown(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            #[cfg(all(unix, feature = "native-v3"))]
            if let Some(n) = &self.native {
                n.retire();
                let retired = n.clone();
                n.loaded
                    .bus
                    .after_drain(async move {
                        retired.stop_ready_services().await;
                        let report = retired.loaded.shutdown().await;
                        if !report.service_errors.is_empty() {
                            tracing::warn!(
                                bundle = retired.loaded.description.bundle_id,
                                ?report,
                                "native v3 service stop failed"
                            );
                        }
                    })
                    .await;
            }
            if let Some(p) = &self.plugin {
                p.shutdown().await;
            }
            for s in &self._mcp {
                s.shutdown().await;
            }
        })
    }
}

fn is_native_runtime(b: &Bundle) -> bool {
    b.runtime()
        .is_some_and(|rt| rt.kind == crate::bundle::PreparedRuntimeKind::Native)
}
fn invalid(ctx: &str, e: impl std::fmt::Display) -> CoreError {
    CoreError::Invalid(format!("{ctx}: {e}"))
}
pub(crate) fn fingerprint(
    bundle: &Bundle,
    config: &BundleRuntimeConfig,
    official: bool,
) -> Result<[u8; 32], CoreError> {
    let bytes = serde_json::to_vec(&(bundle.digest(), config.watched.then_some(config), official))
        .map_err(|e| invalid("encode bundle runtime identity", e))?;
    Ok(Sha256::digest(bytes).into())
}
pub(crate) fn validate_rel_path(p: &str) -> Result<(), CoreError> {
    let ok = crate::bundle::is_safe_rel_path(p, usize::MAX, usize::MAX)
        && Path::new(p)
            .components()
            .all(|c| matches!(c, Component::Normal(_)));
    ensure_inv!(ok, "unsafe bundle resource path `{p}`");
    Ok(())
}

fn materialize(bundle: &Bundle) -> Result<DirGuard, CoreError> {
    let name = format!(
        "hya-bundle-runtime-{}",
        hya_domain::domain::SessionId::new()
    );
    let root = std::env::temp_dir().join(name);
    let mut b = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
    b.create(&root)
        .map_err(|e| invalid("create private bundle directory", e))?;
    let guard = DirGuard(Some(root.clone()));
    let execs: BTreeSet<_> = bundle
        .extensions()
        .iter()
        .filter(|r| r.binary_base64.is_some())
        .map(|r| r.source_path.as_str())
        .collect();
    let mut seen = BTreeMap::new();
    for r in crate::bundle::all_resources(bundle) {
        if bundle.commands().iter().any(|c| std::ptr::eq(c, r)) {
            continue;
        }
        validate_rel_path(&r.source_path)?;
        let bytes = r
            .source_bytes()
            .map_err(|e| invalid("decode bundle resource", e))?;
        if let Some(prev) = seen.insert(r.source_path.as_str(), bytes.clone()) {
            ensure_inv!(
                prev == bytes,
                "conflicting bundle resource {}",
                r.source_path
            );
            continue;
        }
        let path = root.join(&r.source_path);
        if let Some(p) = path.parent() {
            std::fs::create_dir_all(p).map_err(|e| invalid("create bundle resource parent", e))?;
        }
        if execs.contains(r.source_path.as_str()) {
            write_executable(&path, &bytes)?;
        } else {
            std::fs::write(&path, bytes).map_err(|e| invalid("write bundle resource", e))?;
        }
    }
    Ok(guard)
}

fn write_executable(path: &Path, bytes: &[u8]) -> Result<(), CoreError> {
    use std::io::Write as _;
    use std::process::{Command, Stdio};
    let mut child = Command::new("tee")
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .map_err(|e| invalid("start bundle executable writer", e))?;
    let written = child
        .stdin
        .take()
        .ok_or_else(|| CoreError::Invalid("writer has no stdin".into()))
        .and_then(|mut s| {
            s.write_all(bytes)
                .map_err(|e| invalid("write bundle executable", e))
        });
    let status = child
        .wait()
        .map_err(|e| invalid("wait for bundle executable writer", e))?;
    written?;
    if !status.success() {
        return Err(invalid("bundle executable writer failed", status));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| invalid("mark bundle executable", e))?;
    }
    Ok(())
}

fn process_env(
    root: &Path,
    cfg: &BundleConfigLocation,
    provider_id: Option<&str>,
    official: bool,
) -> BTreeMap<String, String> {
    let mut env = cfg.env();
    let r = root.to_string_lossy().into_owned();
    env.insert("HYA_BUNDLE_ROOT".into(), r.clone());
    env.insert("CLAUDE_PLUGIN_ROOT".into(), r);
    if let Ok(path) = std::env::var("PATH") {
        env.insert("PATH".into(), path);
    }
    if let Some(id) = provider_id {
        let claude = [
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_EXECUTABLE",
            "CLAUDE_CODE_OAUTH_TOKEN",
        ];
        let extra = if official && id == "hya/provider-anthropic" {
            &claude[..]
        } else {
            &[]
        };
        for &key in PROVIDER_FORWARDED_ENV.iter().chain(extra) {
            if let Ok(val) = std::env::var(key) {
                env.entry(key.into()).or_insert(val);
            }
        }
    }
    env
}

pub(crate) async fn start_process_provider_host(
    bundle: &Bundle,
    proc: &PreparedProcessExtension,
    config: &BundleRuntimeConfig,
    official: bool,
    reads: Option<Arc<dyn crate::engine::HostSessionReads>>,
) -> Result<Arc<ProcessProviderHost>, CoreError> {
    let id = &bundle.identity().id;
    let root_guard = materialize(bundle)?;
    let root = root_guard
        .0
        .as_deref()
        .ok_or_else(|| CoreError::Invalid("bundle root missing".into()))?;
    let eff = config
        .location()
        .materialize(root)
        .map_err(|e| invalid("prepare bundle configuration", e))?;
    let (command, kind) =
        resolve_process_command(bundle.namespace(), proc, root, eff.file(), eff.dir())?;
    let spec = PluginSpec {
        id: bundle.namespace().into(),
        kind,
        command,
        timeout_ms: proc.timeout_ms,
        env: process_env(root, &eff, Some(id), official),
        config: Default::default(),
        plugin_dir: None,
        launch: Default::default(),
    };
    let host = Arc::new(
        PluginHost::connect(
            spec.in_bundle(root.to_path_buf()),
            crate::app::host_info(),
            reads.map(session_usage_reader),
        )
        .await
        .map_err(|e| invalid("start bundle process", e))?,
    );
    if host.declared_providers().is_empty() {
        let _ = host.terminate().await;
        return Err(CoreError::Invalid(format!(
            "bundle `{id}` declares `capabilities: [providers]` but process did not register any providers"
        )));
    }
    Ok(Arc::new(ProcessProviderHost {
        host,
        official,
        config_digest: config.digest(),
        _root: root_guard,
    }))
}

fn source_apis(
    bundle: &Bundle,
    apis: &[PreparedApi],
) -> Result<Vec<crate::engine::SourceApi>, CoreError> {
    let id = &bundle.identity().id;
    let schema = |path: &Option<String>| -> Result<Option<serde_json::Value>, CoreError> {
        let Some(path) = path else { return Ok(None) };
        let res = bundle
            .extensions()
            .iter()
            .find(|r| &r.source_path == path)
            .ok_or_else(|| {
                CoreError::Invalid(format!("bundle `{id}` API schema `{path}` is not packaged"))
            })?;
        serde_json::from_slice(res.content.as_bytes())
            .map(Some)
            .map_err(|e| CoreError::Invalid(format!("bundle `{id}` API schema `{path}`: {e}")))
    };
    apis.iter()
        .map(|api| {
            let path = crate::engine::ApiPathTemplate::parse(&api.path).map_err(|r| {
                CoreError::Invalid(format!(
                    "bundle `{id}` API `{}` path `{}` {r}",
                    api.id, api.path
                ))
            })?;
            Ok(crate::engine::SourceApi {
                id: api.id.clone(),
                method: api.method,
                scope: api.scope,
                path,
                description: api.description.clone(),
                request_schema: schema(&api.request_schema)?,
                response_schema: schema(&api.response_schema)?,
            })
        })
        .collect()
}

pub(crate) fn adapt_prepared_bundle_skills(
    bundle_id: &str,
    resources: &[PreparedResource],
    contributions: &PluginContributionSet,
) -> Result<Vec<SkillCatalogEntry>, ReconcileError> {
    Ok(
        prepared_bundle_skill_exports(bundle_id, resources, contributions)?
            .into_iter()
            .map(|s| s.entry().clone())
            .collect(),
    )
}

pub(crate) fn bundle_schema_claims(
    bundle_id: &str,
    schemas: &[PreparedSchema],
    tools: &[PreparedResource],
) -> Result<Vec<SourceSchema>, ReconcileError> {
    schemas
        .iter()
        .map(|s| {
            let t = tools.iter().find(|t| t.local_id == s.tool).ok_or_else(|| {
                ReconcileError::InvalidPrepared(format!(
                    "bundle `{bundle_id}` schema `{}` references unknown tool `{}`",
                    s.scheme, s.tool
                ))
            })?;
            Ok(SourceSchema {
                scheme: s.scheme.clone(),
                canonical_tool: t.stable_id.clone(),
                writable: s.writable,
            })
        })
        .collect()
}

pub(crate) fn prepared_bundle_skill_exports(
    bundle_id: &str,
    resources: &[PreparedResource],
    contributions: &PluginContributionSet,
) -> Result<Vec<RuntimeSourceSkill>, ReconcileError> {
    let inv = ReconcileError::InvalidPrepared;
    contributions
        .validate(bundle_id)
        .map_err(|e| inv(format!("Skill contribution validation failed: {e}")))?;
    let mut by_id = BTreeMap::new();
    for r in resources {
        if r.stable_id != format!("bundle:{bundle_id}/skill/{}", r.local_id) {
            return Err(inv(format!(
                "prepared Skill `{}` has unexpected stable id `{}`",
                r.local_id, r.stable_id
            )));
        }
        if by_id.insert(r.local_id.as_str(), r).is_some() {
            return Err(inv(format!("duplicate prepared Skill `{}`", r.local_id)));
        }
    }
    if !contributions.skills.is_empty() && by_id.len() != contributions.skills.len() {
        return Err(inv(format!(
            "prepared Skill count {} != contribution count {}",
            by_id.len(),
            contributions.skills.len()
        )));
    }
    let mut c_by_id = BTreeMap::new();
    for c in &contributions.skills {
        if c_by_id.insert(c.id.as_str(), c).is_some() {
            return Err(inv(format!("duplicate Skill contribution `{}`", c.id)));
        }
    }
    by_id
        .into_iter()
        .map(|(local, r)| {
            if !contributions.skills.is_empty() {
                let c = c_by_id.get(local).ok_or_else(|| {
                    inv(format!(
                        "prepared Skill `{local}` missing from contributions"
                    ))
                })?;
                if c.content != r.content || c.digest != r.digest {
                    return Err(inv(format!(
                        "Skill contribution `{local}` differs from prepared content/digest"
                    )));
                }
            }
            let sc = SkillContribution {
                id: local.to_string(),
                content: r.content.clone(),
                digest: r.digest.clone(),
            };
            let entry = parse_skill_contribution(
                &sc,
                PathBuf::from(format!("bundle:{bundle_id}/{}", r.source_path)),
            )?;
            Ok(RuntimeSourceSkill::new(
                r.stable_id.clone(),
                r.local_id.clone(),
                r.aliases.clone(),
                r.digest.clone(),
                r.content.clone(),
                entry,
            ))
        })
        .collect()
}

pub(crate) async fn prepare_source(
    catalog: &PreparedCatalog,
    parts: BundleRuntimeParts<'_>,
    config: &BundleRuntimeConfig,
) -> Result<CachedBundleSource, CoreError> {
    let bundle = catalog.bundle();
    let id = &bundle.identity().id;
    let process = catalog.bundle_process(id);
    let apis = catalog.bundle_apis(id);
    let permission_modes = catalog.bundle_permission_modes(id);
    let fp = fingerprint(bundle, config, parts.official)?;
    let commands = commands_from_bundles([bundle]).map_err(CoreError::Invalid)?;
    let implicit = if !is_native_runtime(bundle) && process.is_none() && bundle.agents().is_empty()
    {
        let eps: BTreeSet<_> = bundle
            .tools()
            .iter()
            .chain(bundle.hooks())
            .map(|r| r.source_path.as_str())
            .collect();
        if eps.is_empty() {
            None
        } else {
            let mut cmd = crate::app::plugins::bundle_sidecar_command().ok_or_else(|| {
                CoreError::Invalid("Bun is required for JavaScript Plugin resources".into())
            })?;
            cmd.extend(["--plugin-id".into(), bundle.namespace().into()]);
            for p in eps {
                cmd.extend(["--bundle-extension".into(), format!("${{BUNDLE_ROOT}}/{p}")]);
            }
            Some(PreparedProcessExtension {
                kind: PreparedProcessKind::Bun,
                command: cmd,
                timeout_ms: None,
            })
        }
    } else {
        None
    };
    let process = process.or(implicit.as_ref());
    let contribs = PluginContributionSet {
        skills: bundle
            .skills()
            .iter()
            .map(|r| SkillContribution {
                id: r.local_id.clone(),
                content: r.content.clone(),
                digest: r.digest.clone(),
            })
            .collect(),
        ..Default::default()
    };
    let skills = prepared_bundle_skill_exports(id, bundle.skills(), &contribs)
        .map_err(|e| invalid("prepare bundle Skills", e))?;
    let mut claims = bundle_schema_claims(id, catalog.bundle_schemas(id), bundle.tools())
        .map_err(|e| invalid("prepare bundle schema claims", e))?;
    let mut exports = Vec::new();
    if let Some(rt) = bundle.runtime().filter(|_| is_native_runtime(bundle)) {
        crate::bundle::require_native_abi(id, rt.abi_version).map_err(CoreError::bundle)?;
    }
    let declares_providers = bundle.runtime().is_some_and(|rt| {
        rt.capabilities
            .contains(&crate::bundle::PreparedNativeCapability::Providers)
    });
    #[cfg(all(unix, feature = "native-v3"))]
    let (native, mut bundle_providers, regs, native_hooks, native_apis, stateful) =
        if crate::tool_loader::is_v3_bundle(bundle) {
            use crate::app::native_v3::PeerSource;
            let host = parts.host_runtime.ok_or_else(|| {
                CoreError::Invalid(format!("native bundle `{id}` needs a host runtime"))
            })?;
            let (generation, mut regs, services) = crate::app::native_v3::load_generation_async(
                catalog.runtime_bundle(),
                host,
                parts.official,
                parts.preload,
                parts.defer_cached_services,
                parts.skip_services,
            )
            .await
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
            let loaded = Arc::clone(&generation.loaded);
            let providers = declares_providers
                .then(|| Arc::new(BundleKinds::negotiated(bundle, parts.official, generation)));
            let stateful = crate::app::native_v3::is_stateful(bundle, &loaded);
            let has_modes = !permission_modes.is_empty();
            let bundle_digest = Some(bundle.digest().to_owned());
            let (tools, hooks, reducer) = if let Some(raw) = loaded.get_if_loaded() {
                (
                    crate::tool_loader::prepare_v3_tools(bundle, raw)
                        .map_err(CoreError::Invalid)?,
                    PeerSource::Eager(raw).hook_entries(bundle, host, has_modes)?,
                    raw.stateful_reducer_with_digest(bundle_digest)?,
                )
            } else {
                let lazy = Arc::clone(&loaded) as Arc<dyn crate::tool_loader::LazyV3Loader>;
                (
                    crate::tool_loader::prepare_v3_tools_lazy(
                        bundle,
                        &loaded.description,
                        lazy.clone(),
                    )
                    .map_err(CoreError::Invalid)?,
                    PeerSource::Lazy(&loaded).hook_entries(bundle, host, has_modes)?,
                    crate::tool_loader::stateful_reducer_lazy_with_digest(
                        &loaded.description,
                        lazy,
                        bundle_digest,
                    )?,
                )
            };
            let native_apis = PeerSource::Lazy(&loaded).apis(bundle)?;
            let governor = regs.governor.take();
            let drivers = std::mem::take(&mut regs.drivers);
            let native_gen = Arc::new(NativeGeneration {
                loaded,
                services,
                reducer,
                governor,
                retired: AtomicBool::new(false),
                failed: AtomicBool::new(false),
                drivers,
                tools,
            });
            (
                Some(native_gen),
                providers,
                regs,
                hooks,
                native_apis,
                stateful,
            )
        } else {
            (
                None,
                None,
                Default::default(),
                Vec::new(),
                None,
                declares_providers,
            )
        };
    #[cfg(not(all(unix, feature = "native-v3")))]
    let (mut bundle_providers, stateful) = {
        if is_native_runtime(bundle) {
            return Err(CoreError::Invalid(super::native_v3::unavailable(id)));
        }
        (None, declares_providers)
    };
    let mut owner = BundleOwner {
        plugin: None,
        _process_host: None,
        #[cfg(all(unix, feature = "native-v3"))]
        native: native.clone(),
        _mcp: Vec::new(),
        _root: None,
    };
    let mut resources = BTreeMap::new();
    let mut hooks = None;
    let mut api_provider = None;
    let mut decl = Sha256::new();
    decl.update(fp);
    if process.is_some() || !bundle.mcp().is_empty() {
        let reuse_preloaded =
            declares_providers && process.is_some() && parts.preload_process.is_some();
        let mut root_guard = if reuse_preloaded && bundle.mcp().is_empty() {
            None
        } else {
            Some(materialize(bundle)?)
        };
        let eff = if let Some(ref rg) = root_guard {
            let root =
                rg.0.as_deref()
                    .ok_or_else(|| CoreError::Invalid("bundle root missing".into()))?;
            Some(
                config
                    .location()
                    .materialize(root)
                    .map_err(|e| invalid("prepare bundle configuration", e))?,
            )
        } else {
            None
        };
        let mut spawned_provider_host: Option<Arc<PluginHost>> = None;
        if let Some(proc) = process {
            let host = if let Some(preloaded) = parts.preload_process.filter(|_| declares_providers)
            {
                let h = Arc::clone(&preloaded.host);
                bundle_providers = Some(Arc::new(BundleKinds::process(
                    bundle,
                    Arc::clone(&preloaded),
                )));
                owner._process_host = Some(preloaded);
                h
            } else {
                let root = root_guard
                    .as_ref()
                    .and_then(|g| g.0.as_deref())
                    .ok_or_else(|| CoreError::Invalid("bundle root missing".into()))?;
                let eff = eff
                    .as_ref()
                    .ok_or_else(|| CoreError::Invalid("bundle config missing".into()))?;
                let (mut command, kind) =
                    resolve_process_command(bundle.namespace(), proc, root, eff.file(), eff.dir())?;
                super::oneshot::configure(id, &mut command);
                let spec = PluginSpec {
                    id: bundle.namespace().into(),
                    kind,
                    command,
                    timeout_ms: proc.timeout_ms,
                    env: process_env(
                        root,
                        eff,
                        declares_providers.then_some(bundle.identity().id.as_str()),
                        parts.official,
                    ),
                    config: Default::default(),
                    plugin_dir: None,
                    launch: Default::default(),
                };
                let h = Arc::new(
                    PluginHost::connect(
                        spec.in_bundle(root.to_path_buf()),
                        crate::app::host_info(),
                        parts.reads.cloned().map(session_usage_reader),
                    )
                    .await
                    .map_err(|e| invalid("start bundle process", e))?,
                );
                if declares_providers {
                    spawned_provider_host = Some(Arc::clone(&h));
                }
                h
            };
            let declared_providers = host.declared_providers();
            if declares_providers {
                ensure_inv!(
                    !declared_providers.is_empty(),
                    "bundle `{id}` declares `capabilities: [providers]` but process did not register any providers"
                );
            } else {
                ensure_inv!(
                    declared_providers.is_empty(),
                    "bundle `{id}` process registered providers without declaring `capabilities: [providers]`"
                );
            }
            let tools = host.tools();
            let d_tools: BTreeSet<_> = bundle.tools().iter().map(|t| t.local_id.as_str()).collect();
            let a_tools: BTreeSet<_> = tools.iter().map(|t| t.name()).collect();
            ensure_inv!(
                d_tools == a_tools,
                "bundle `{id}` process tools differ from declared: expected {d_tools:?}, got {a_tools:?}"
            );
            let d_hooks: BTreeSet<_> = bundle.hooks().iter().map(|h| h.local_id.as_str()).collect();
            let a_hooks: BTreeSet<_> = host
                .contributions()
                .iter()
                .flat_map(|(_, s)| s.hooks.iter().map(|h| h.name.as_str()))
                .collect();
            ensure_inv!(
                d_hooks == a_hooks,
                "bundle `{id}` process hooks differ from declared resources"
            );
            let d_apis: BTreeSet<_> = apis.iter().map(|a| a.id.as_str()).collect();
            let raw_apis = host.declared_apis();
            let a_apis: BTreeSet<_> = raw_apis.iter().map(|a| a.name.as_str()).collect();
            ensure_inv!(
                d_apis == a_apis,
                "bundle `{id}` process APIs differ from declared: expected {d_apis:?}, got {a_apis:?}"
            );
            let adapter = Arc::new(PluginHostAdapter::new(host.clone()));
            if !apis.is_empty() {
                api_provider = Some(adapter.clone() as Arc<dyn crate::engine::BundleApiProvider>);
            }
            for (_, set) in host.contributions() {
                prepared_bundle_skill_exports(id, bundle.skills(), set)
                    .map_err(|e| invalid("bundle process Skill declarations", e))?;
            }
            for tool in tools {
                let local = tool.name().to_string();
                let meta = bundle
                    .tools()
                    .iter()
                    .find(|r| r.local_id == local)
                    .ok_or_else(|| {
                        CoreError::Invalid("bundle tool declaration disappeared".into())
                    })?;
                let canonical = format!("{}__{local}", bundle.namespace());
                let named: Arc<dyn Tool> = Arc::new(NamedTool::new(canonical.clone(), tool));
                let effects =
                    crate::bundle::tool_effect_selector(meta).map_err(CoreError::Invalid)?;
                exports.push(
                    RuntimeSourceExport::tool(
                        local,
                        canonical.clone(),
                        meta.aliases.clone(),
                        named,
                        ToolPermission::Tool,
                    )
                    .with_effect_selector(effects),
                );
                for c in &mut claims {
                    if bundle.agents().is_empty() && c.canonical_tool == meta.stable_id {
                        c.canonical_tool = canonical.clone();
                    }
                }
            }
            for p in host.prepared_plugins() {
                decl.update(p.canonical_declaration());
            }
            hooks = Some(adapter.clone() as Arc<dyn crate::engine::NativeHook>);
            owner.plugin = Some(adapter);
        }
        if !bundle.mcp().is_empty() {
            let root = root_guard
                .as_ref()
                .and_then(|g| g.0.as_deref())
                .ok_or_else(|| CoreError::Invalid("bundle root missing".into()))?;
            let eff = eff
                .as_ref()
                .ok_or_else(|| CoreError::Invalid("bundle config missing".into()))?;
            for res in bundle.mcp() {
                let mut mc: McpServerConfig = serde_json::from_slice(res.content.as_bytes())
                    .map_err(|e| invalid("decode bundle MCP", e))?;
                if mc.enabled == Some(false) {
                    continue;
                }
                if mc.description.is_some() || mc.exposure.is_some() || mc.tool_exposure.is_some() {
                    return Err(invalid(
                        "decode bundle MCP",
                        "`description`, `exposure`, and `tool_exposure` belong to `[mcp.<server>]` in the user's config",
                    ));
                }
                mc.command = argv_vars(&mc.command, root, eff.file(), eff.dir());
                let mut env = eff.env();
                if let Some(d) = mc.env.take() {
                    env.extend(
                        d.into_iter()
                            .map(|(k, v)| (k, expand_vars(&v, root, eff.file(), eff.dir()))),
                    );
                }
                mc.env = Some(env);
                let srv = Arc::new(
                    crate::plugin::mcp::prepare_bundle(
                        format!("{}_{}", bundle.namespace(), res.local_id),
                        mc,
                        root.to_path_buf(),
                    )
                    .await
                    .map_err(|e| invalid("start bundle MCP", e))?,
                );
                for (tool, effects) in srv.tools_with_effects() {
                    decl.update(
                        serde_json::to_vec(&tool.schema())
                            .map_err(|e| invalid("encode MCP schema", e))?,
                    );
                    if let Some(e) = effects {
                        decl.update(
                            serde_json::to_vec(e).map_err(|e| invalid("encode MCP effects", e))?,
                        );
                    }
                    let local = tool
                        .name()
                        .strip_prefix(&format!("mcp__{}__", srv.name()))
                        .ok_or_else(|| {
                            CoreError::Invalid(format!(
                                "bundle MCP tool `{}` has invalid server prefix",
                                tool.name()
                            ))
                        })?
                        .to_string();
                    // Batch authorization derives the bridge identity from the bundle name.
                    let qualify = |name: &str| {
                        format!("{}__mcp__{}__{name}", bundle.namespace(), res.local_id)
                    };
                    let canonical = qualify(&local);
                    let permission_name = srv
                        .source_tool_name(tool.name())
                        .filter(|&name| name != local)
                        .map(qualify);
                    let named: Arc<dyn Tool> = Arc::new(
                        NamedTool::new(canonical.clone(), tool.clone())
                            .with_mcp_permission_name(permission_name),
                    );
                    exports.push(
                        RuntimeSourceExport::tool(
                            format!("mcp/{}/{local}", res.local_id),
                            canonical,
                            Vec::new(),
                            named,
                            ToolPermission::Mcp,
                        )
                        .with_effect_selector(effects.clone()),
                    );
                }
                resources.extend(srv.resources());
                owner._mcp.push(srv);
            }
        }
        if let Some(host) = spawned_provider_host {
            let root_guard = root_guard
                .take()
                .ok_or_else(|| CoreError::Invalid("bundle root missing".into()))?;
            let proc_host = Arc::new(ProcessProviderHost {
                host,
                official: parts.official,
                config_digest: config.digest(),
                _root: root_guard,
            });
            bundle_providers = Some(Arc::new(BundleKinds::process(
                bundle,
                Arc::clone(&proc_host),
            )));
            owner._process_host = Some(proc_host);
        } else {
            owner._root = root_guard;
        }
    }
    let mut source = RuntimeSource::new(
        RuntimeSourceId::bundle(id),
        decl.finalize().into(),
        Arc::new(owner),
        exports,
    )
    .with_skills(skills)
    .with_resources(resources)
    .with_schemas(claims)
    .with_stateful(stateful)
    .with_commands(commands);
    let publishes_modes = hooks.is_some();
    #[cfg(all(unix, feature = "native-v3"))]
    let publishes_modes = publishes_modes || !native_hooks.is_empty();
    if let Some(h) = hooks {
        source = source.with_hooks(h);
    }
    #[cfg(all(unix, feature = "native-v3"))]
    {
        if let Some(n) = &native {
            source = source.with_bus_instance(n.loaded.bus.id());
        }
        if let (Some(n), Some(host)) = (&native, parts.host_runtime)
            && !n.loaded.description.capability_offers.is_empty()
            && host.bus_enabled()
        {
            let offers = crate::app::native_v3::bus::offers(n, host)
                .map_err(|e| CoreError::Invalid(e.to_string()))?;
            source = source.with_bus(offers);
        }
        source = source.with_native_integrations(
            native_hooks,
            regs.rewriters,
            regs.post_write_normalizers,
            regs.uri_handlers,
        );
    }
    if publishes_modes {
        let modes = permission_modes
            .iter()
            .map(|m| crate::engine::RuntimePermissionMode {
                id: m.id.clone(),
                title: m.title.clone(),
                description: m.description.clone(),
            })
            .collect();
        source = source.with_permission_modes(modes);
    }
    #[cfg(all(unix, feature = "native-v3"))]
    if let Some((a, p)) = native_apis {
        source = source.with_apis(a, p);
    }
    if let Some(p) = api_provider {
        source = source.with_apis(source_apis(bundle, apis)?, p);
    }
    Ok(CachedBundleSource {
        source,
        providers: bundle_providers,
        #[cfg(all(unix, feature = "native-v3"))]
        native,
    })
}

pub(crate) mod sidecar {
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::path::{Component, Path, PathBuf};
    use std::sync::Arc;

    use super::{DirGuard, adapt_prepared_bundle_skills, invalid, validate_rel_path};
    use crate::app::host_info;
    use crate::app::plugin_adapter::PluginHostAdapter;
    use crate::app::plugins;
    use crate::bundle::{ExportKind, PreparedResource};
    use crate::core_kernel::CoreError;
    use crate::engine::{
        BoundSidecarFactory, SidecarEnvironment, SidecarHandle, SidecarLifecycle, SidecarStart,
        TurnBinding,
    };
    use crate::plugin::config::{PluginSpec, ProcessLaunch};
    use crate::plugin::messages::{
        ActivationLifecycle, ActivationMetadata, HookId, HookName, HookRegistration, PluginKindWire,
    };
    use crate::plugin::{PluginContributionSet, PluginHost, PreparedPlugin};
    use crate::tool::{ResolvedTool, ToolPermission};
    use futures::future::BoxFuture;

    pub(crate) struct BundleSidecarEnvironment {
        io_tasks: Option<tokio_util::task::TaskTracker>,
        command: Option<Vec<String>>,
        staging_root: PathBuf,
    }
    struct BundleSidecarFactory {
        io_tasks: Option<tokio_util::task::TaskTracker>,
        binding: TurnBinding,
        stable_agent_id: String,
        command: Vec<String>,
        staging_root: PathBuf,
    }
    struct BundleSidecarHandle {
        host: Option<Arc<PluginHost>>,
        loss: tokio_util::sync::CancellationToken,
        activation_dir: Option<PathBuf>,
        tools: Arc<[ResolvedTool]>,
        hooks: Option<crate::engine::HookEntry>,
    }

    impl BundleSidecarEnvironment {
        pub(crate) fn production(io_tasks: tokio_util::task::TaskTracker) -> Self {
            let staging_root = crate::version::paths::bundle_dir().join("activations");
            Self {
                io_tasks: Some(io_tasks),
                command: plugins::bundle_sidecar_command(),
                staging_root,
            }
        }
    }

    impl SidecarEnvironment for BundleSidecarEnvironment {
        fn factory_for(
            &self,
            binding: &TurnBinding,
            agent: &str,
        ) -> Result<Option<Arc<dyn BoundSidecarFactory>>, CoreError> {
            let def =
                binding
                    .resolve_agent(agent)
                    .ok_or_else(|| CoreError::AgentDefinitionMissing {
                        agent_id: agent.into(),
                    })?;
            let eligible = !def.origin.is_builtin()
                && binding
                    .has_selected_bundle_sidecar_capability(agent)
                    .map_err(CoreError::bundle)?;
            if !eligible {
                return Ok(None);
            }
            let Some(command) = &self.command else {
                return Err(CoreError::Invalid(
                    "Bun is required for executable Bundle sidecars".into(),
                ));
            };
            Ok(Some(Arc::new(BundleSidecarFactory {
                io_tasks: self.io_tasks.clone(),
                binding: binding.clone(),
                stable_agent_id: agent.into(),
                command: command.clone(),
                staging_root: self.staging_root.clone(),
            })))
        }
    }

    impl BoundSidecarFactory for BundleSidecarFactory {
        fn start<'a>(
            &'a self,
            start: SidecarStart,
        ) -> BoxFuture<'a, Result<Box<dyn SidecarHandle>, CoreError>> {
            Box::pin(async move {
                let mut comps = Path::new(&start.activation_id).components();
                let safe_id = !start.activation_id.is_empty()
                    && !start.activation_id.contains(['/', '\\', ':'])
                    && !start.activation_id.as_bytes().contains(&0)
                    && matches!(comps.next(), Some(Component::Normal(_)))
                    && comps.next().is_none();
                ensure_inv!(
                    safe_id,
                    "unsafe bundle sidecar activation id `{}`",
                    start.activation_id
                );
                ensure_inv!(!self.command.is_empty(), "bundle sidecar command is empty");
                std::fs::create_dir_all(&self.staging_root)
                    .map_err(|e| invalid("create staging root", e))?;
                let dir = self.staging_root.join(&start.activation_id);
                std::fs::create_dir(&dir).map_err(|e| invalid("create activation dir", e))?;
                let mut guard = DirGuard(Some(dir));
                let act_dir = guard
                    .0
                    .as_deref()
                    .ok_or_else(|| CoreError::Invalid("activation dir missing".into()))?;
                let ext_paths =
                    materialize_resources(&self.binding, &self.stable_agent_id, act_dir)?;
                let mut command = self.command.clone();
                if !ext_paths.is_empty() {
                    command.push("--".into());
                    for p in ext_paths {
                        ensure_inv!(
                            p.is_absolute(),
                            "bundle extension path must be absolute: `{}`",
                            p.display()
                        );
                        let s = p.to_str().ok_or_else(|| {
                            CoreError::Invalid("bundle extension path is not UTF-8".into())
                        })?;
                        command.extend(["--bundle-extension".into(), s.into()]);
                    }
                }
                let def = self
                    .binding
                    .resolve_agent(&self.stable_agent_id)
                    .ok_or_else(|| CoreError::AgentDefinitionMissing {
                        agent_id: self.stable_agent_id.clone(),
                    })?;
                let bundle_id = def
                    .origin
                    .bundle_id()
                    .ok_or_else(|| CoreError::Invalid("activation has no owning bundle".into()))?;
                let env = crate::app::bundle_config::BundleConfigResolver::new(
                    crate::app::config::active_config_path(),
                    self.binding.project_bundle_dirs().clone(),
                )
                .location(bundle_id)
                .and_then(|l| l.materialize(act_dir))
                .map_err(|e| CoreError::Invalid(format!("prepare bundle configuration: {e:#}")))?
                .env();
                let lifecycle = match start.lifecycle {
                    SidecarLifecycle::Transient => ActivationLifecycle::Transient,
                    SidecarLifecycle::Persistent => ActivationLifecycle::Persistent,
                };
                let spec = PluginSpec {
                    id: self.stable_agent_id.clone(),
                    kind: PluginKindWire::Bun,
                    command,
                    timeout_ms: None,
                    env,
                    config: Default::default(),
                    plugin_dir: None,
                    launch: ProcessLaunch::Bundle {
                        root: act_dir.to_path_buf(),
                        activation: Some(ActivationMetadata {
                            activation_id: start.activation_id,
                            lifecycle,
                        }),
                    },
                };
                let host = Arc::new(
                    crate::plugin::child_io::io_tasks::scope(
                        self.io_tasks.clone(),
                        PluginHost::connect(spec, host_info(), None),
                    )
                    .await
                    .map_err(|e| invalid("initialize bundle sidecar", e))?,
                );
                let plugin = host.prepared_plugins().remove(0);
                let bind_res = (|| -> Result<_, CoreError> {
                    let c = plugin.contributions();
                    validate_hooks(&self.binding, &self.stable_agent_id, &c.hooks)?;
                    validate_skills(&self.binding, &self.stable_agent_id, c)?;
                    let tools = bind_tools(&self.binding, &self.stable_agent_id, &plugin)?;
                    ensure_inv!(
                        c.apis.is_empty(),
                        "bundle sidecar has undeclared API exports"
                    );
                    let adapter = Arc::new(PluginHostAdapter::new(host.clone()));
                    let hooks = self
                        .binding
                        .sidecar_hook_view(&self.stable_agent_id, adapter.clone())
                        .map_err(CoreError::bundle)?
                        .map(|e| {
                            e.with_tool_hooks(adapter.tool_hooks.clone())
                                .with_chat_params_hook(adapter)
                        });
                    Ok((tools, hooks))
                })();
                let (tools, hooks) = match bind_res {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = host.terminate().await;
                        return Err(e);
                    }
                };
                let loss = plugin.loss_token().ok_or_else(|| {
                    CoreError::Invalid("private process has no loss token".into())
                })?;
                Ok(Box::new(BundleSidecarHandle {
                    host: Some(host),
                    loss,
                    activation_dir: guard.0.take(),
                    tools,
                    hooks,
                }) as Box<dyn SidecarHandle>)
            })
        }
    }

    impl BundleSidecarHandle {
        fn cleanup(&mut self) -> Option<CoreError> {
            self.activation_dir.take().and_then(|d| {
                std::fs::remove_dir_all(&d)
                    .err()
                    .map(|e| invalid(&format!("remove activation dir `{}`", d.display()), e))
            })
        }
        async fn finish(&mut self, terminate: bool) -> Result<(), CoreError> {
            let err = match self.host.take() {
                Some(h) if terminate => h
                    .terminate()
                    .await
                    .err()
                    .map(|e| invalid("terminate bundle sidecar", e)),
                Some(h) => h
                    .shutdown()
                    .await
                    .err()
                    .map(|e| invalid("shutdown bundle sidecar", e)),
                None => None,
            };
            err.or_else(|| self.cleanup()).map_or(Ok(()), Err)
        }
    }

    impl Drop for BundleSidecarHandle {
        fn drop(&mut self) {
            if let Some(h) = self.host.take() {
                h.stop_now();
            }
            let _ = self.cleanup();
        }
    }

    impl SidecarHandle for BundleSidecarHandle {
        fn ready<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
            Box::pin(async { Ok(()) })
        }
        fn shutdown<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
            Box::pin(self.finish(false))
        }
        fn terminate<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
            Box::pin(self.finish(true))
        }
        fn is_healthy(&self) -> bool {
            self.host.is_some() && !self.loss.is_cancelled()
        }
        fn loss_token(&self) -> Option<tokio_util::sync::CancellationToken> {
            Some(self.loss.clone())
        }
        fn tool_bindings(&self) -> Arc<[ResolvedTool]> {
            Arc::clone(&self.tools)
        }
        fn hook_dispatcher(&self) -> Option<crate::engine::HookEntry> {
            self.hooks.clone()
        }
    }

    type SelectedEntries<'a> = (&'a str, Vec<(&'a str, &'a PreparedResource)>);
    fn selected_entries<'a>(
        binding: &'a TurnBinding,
        agent: &str,
    ) -> Result<SelectedEntries<'a>, CoreError> {
        let (bundle_id, _) = binding
            .bundle_catalog()
            .resolve_agent_entry(agent)
            .ok_or_else(|| CoreError::AgentDefinitionMissing {
                agent_id: agent.into(),
            })?;
        let policy = binding
            .agent_resource_policy(agent)
            .map_err(CoreError::bundle)?;
        let cat = binding.bundle_catalog();
        let mut out = Vec::new();
        for (kind, ids) in [
            (ExportKind::Tool, policy.selected_bundle_tool_ids()),
            (ExportKind::Hook, policy.canonical_hook_ids()),
        ] {
            for sid in ids {
                out.push(
                    cat.resolve_resource_entry(bundle_id, kind, sid)
                        .map_err(CoreError::bundle)?,
                );
            }
        }
        Ok((bundle_id, out))
    }

    fn materialize_resources(
        binding: &TurnBinding,
        agent: &str,
        dir: &Path,
    ) -> Result<Vec<PathBuf>, CoreError> {
        binding
            .has_selected_bundle_sidecar_capability(agent)
            .map_err(CoreError::bundle)?;
        let (_, entries) = selected_entries(binding, agent)?;
        let cat = binding.bundle_catalog();
        let mut resources = BTreeMap::new();
        let mut entrypoints = BTreeMap::new();
        for (owner, res) in entries {
            let exts = cat
                .bundle_resources(owner, ExportKind::Extension)
                .ok_or_else(|| {
                    CoreError::Invalid(format!("bundle extension catalog missing `{owner}`"))
                })?;
            let matches: Vec<_> = exts
                .iter()
                .filter(|e| e.source_path == res.source_path)
                .collect();
            let [ext] = matches.as_slice() else {
                return Err(CoreError::Invalid(format!(
                    "expected exactly one extension for bundle resource `{}`",
                    res.stable_id
                )));
            };
            for r in [res, *ext] {
                validate_rel_path(&r.source_path)?;
                if let Some(prev) = resources.insert((owner.to_string(), r.source_path.clone()), r)
                {
                    ensure_inv!(
                        prev.digest == r.digest && prev.content == r.content,
                        "conflicting bundle resource path `{}`",
                        r.source_path
                    );
                }
            }
            entrypoints
                .entry((owner.to_string(), ext.stable_id.clone()))
                .or_insert_with(|| ext.source_path.clone());
        }
        let owners: BTreeSet<_> = resources.keys().map(|(o, _)| o.as_str()).collect();
        let slots: Option<BTreeMap<_, _>> = (owners.len() > 1).then(|| {
            owners
                .iter()
                .enumerate()
                .map(|(i, o)| ((*o).to_string(), format!("owner-{i:04}")))
                .collect()
        });
        let resolve = |owner: &str, path: &str| match &slots {
            Some(m) => Ok(dir
                .join(
                    m.get(owner)
                        .ok_or_else(|| CoreError::Invalid(format!("missing slot for `{owner}`")))?,
                )
                .join(path)),
            None => Ok(dir.join(path)),
        };
        for ((owner, path), res) in &resources {
            let out = resolve(owner, path)?;
            if let Some(p) = out.parent() {
                std::fs::create_dir_all(p).map_err(|e| invalid("create dir", e))?;
            }
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&out)
                .and_then(|mut f| f.write_all(res.content.as_bytes()))
                .map_err(|e| invalid(&format!("write `{}`", out.display()), e))?;
        }
        entrypoints
            .into_iter()
            .map(|((o, _), p)| resolve(&o, &p))
            .collect()
    }

    fn module_resources<'a>(
        binding: &'a TurnBinding,
        agent: &str,
        kind: ExportKind,
    ) -> Result<Vec<&'a PreparedResource>, CoreError> {
        let (bundle_id, entries) = selected_entries(binding, agent)?;
        let paths: BTreeSet<_> = entries
            .into_iter()
            .map(|(_, r)| r.source_path.as_str())
            .collect();
        Ok(binding
            .bundle_catalog()
            .bundle_resources(bundle_id, kind)
            .into_iter()
            .flatten()
            .filter(|r| paths.contains(r.source_path.as_str()))
            .collect())
    }

    fn bind_tools(
        binding: &TurnBinding,
        agent: &str,
        plugin: &PreparedPlugin,
    ) -> Result<Arc<[ResolvedTool]>, CoreError> {
        let (bundle_id, _) = binding
            .bundle_catalog()
            .resolve_agent_entry(agent)
            .ok_or_else(|| CoreError::AgentDefinitionMissing {
                agent_id: agent.into(),
            })?;
        let policy = binding
            .agent_resource_policy(agent)
            .map_err(CoreError::bundle)?;
        let selected: Vec<_> = policy
            .selected_bundle_tool_ids()
            .iter()
            .map(|sid| {
                binding
                    .bundle_catalog()
                    .resolve_resource_entry(bundle_id, ExportKind::Tool, sid)
                    .map(|(_, r)| r)
            })
            .collect::<Result<_, _>>()
            .map_err(CoreError::bundle)?;
        let expected = module_resources(binding, agent, ExportKind::Tool)?;
        let decls = &plugin.contributions().tools;
        ensure_inv!(
            expected.len() == decls.len(),
            "bundle sidecar tool count mismatch: expected {}, got {}",
            expected.len(),
            decls.len()
        );
        for r in &expected {
            ensure_inv!(
                decls.iter().any(|d| d.name == r.local_id),
                "missing bundle sidecar tool declaration `{}`",
                r.local_id
            );
        }
        let bound: Vec<_> = selected
            .into_iter()
            .map(|r| {
                let effects = crate::bundle::tool_effect_selector(r)
                    .map_err(CoreError::Invalid)?
                    .or_else(|| {
                        decls
                            .iter()
                            .find(|d| d.name == r.local_id)
                            .and_then(|d| d.effects.clone())
                    });
                let tool = plugin.tool(&r.local_id, &r.stable_id).ok_or_else(|| {
                    CoreError::Invalid(format!("missing bundle sidecar tool `{}`", r.local_id))
                })?;
                Ok(ResolvedTool::new(tool, ToolPermission::Tool).with_effect_selector(effects))
            })
            .collect::<Result<_, CoreError>>()?;
        Ok(Arc::from(bound))
    }

    fn validate_hooks(
        binding: &TurnBinding,
        agent: &str,
        regs: &[HookRegistration],
    ) -> Result<(), CoreError> {
        let mut actual = BTreeSet::new();
        for reg in regs {
            let HookId::Core(
                n @ (HookName::ToolExecuteBefore | HookName::ToolExecuteAfter | HookName::Event),
            ) = reg.name
            else {
                return Err(CoreError::Invalid(format!(
                    "unsupported Bundle sidecar hook declaration `{}`",
                    reg.name.as_str()
                )));
            };
            actual.insert(n);
        }
        PluginContributionSet {
            hooks: regs.to_vec(),
            ..Default::default()
        }
        .validate("bundle sidecar")
        .map_err(|e| CoreError::Invalid(e.to_string()))?;
        let mut expected = BTreeSet::new();
        for r in module_resources(binding, agent, ExportKind::Hook)? {
            expected.insert(match r.local_id.as_str() {
                "event" => HookName::Event,
                "tool.execute.before" => HookName::ToolExecuteBefore,
                "tool.execute.after" => HookName::ToolExecuteAfter,
                other => {
                    return Err(CoreError::Invalid(format!(
                        "unsupported Bundle sidecar hook resource `{other}`"
                    )));
                }
            });
        }
        ensure_inv!(
            actual == expected,
            "Bundle sidecar hook declaration set mismatch: expected {expected:?}, got {actual:?}"
        );
        Ok(())
    }

    fn validate_skills(
        binding: &TurnBinding,
        agent: &str,
        c: &PluginContributionSet,
    ) -> Result<(), CoreError> {
        let policy = binding
            .agent_resource_policy(agent)
            .map_err(CoreError::bundle)?;
        let bundle_id = policy.bundle_id().ok_or_else(|| {
            CoreError::Invalid(format!(
                "bundle sidecar agent `{agent}` has no owning bundle"
            ))
        })?;
        let res = binding
            .bundle_catalog()
            .bundle_resources(bundle_id, ExportKind::Skill)
            .ok_or_else(|| {
                CoreError::Invalid(format!(
                    "bundle `{bundle_id}` has no prepared Skill namespace"
                ))
            })?;
        adapt_prepared_bundle_skills(bundle_id, res, c)
            .map(|_| ())
            .map_err(|e| invalid("bundle sidecar Skill declaration", e))
    }
}
