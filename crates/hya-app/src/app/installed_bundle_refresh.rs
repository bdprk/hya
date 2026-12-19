use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
#[cfg(all(unix, feature = "native-v3"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use crate::tool::host_runtime::HostProcessKind;

use super::installed_source::{InstalledSource, RegistryRead, Target};
use crate::app::bundle_config::{BundleConfigLocation, BundleConfigResolver};
#[cfg(all(unix, feature = "native-v3"))]
use crate::app::bundle_runtime::NativeGeneration;
use crate::app::bundle_runtime::{BundleRuntimeConfig, BundleRuntimeParts, CachedBundleSource};
use crate::app::provider_registry::ProviderKinds;
use crate::app::provider_sources::{BundleKinds, StartupProviders};
use crate::app::{ProviderManager, lock_unpoison};
use crate::bundle::installed::{BundleProfileOverrides, VerifiedRegistrySnapshot};
use crate::bundle::{BuiltinBundleSelection, Bundle, BundleCatalog, PreparedCatalog};
use crate::core_kernel::CoreError;
use crate::engine::{
    RuntimeCatalogRefresh, RuntimeRegistry, RuntimeSource, RuntimeSourceKind, ScopeKey,
};
use futures::future::BoxFuture;
use tokio::sync::Mutex;

/// The startup provider pass hands its verified snapshot to one refresh owner.
/// Other engines cannot pin or reuse this owner's catalog after it is dropped.
pub(crate) struct PreloadedRegistry {
    target: Target,
    profile: String,
    registry: Arc<dyn RegistryRead>,
    loaded: Arc<VerifiedRegistrySnapshot>,
}

impl PreloadedRegistry {
    async fn read(target: Target, profile: &str) -> anyhow::Result<Self> {
        let registry = target.open().await?;
        let loaded = Arc::new(registry.verified_profile(profile).await?);
        Ok(Self {
            target,
            profile: profile.to_owned(),
            registry,
            loaded,
        })
    }
}

#[cfg_attr(test, derive(Default))]
pub(crate) struct ActiveBundles {
    pub(crate) installed: Vec<PreparedCatalog>,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) profile_overrides: BundleProfileOverrides,
    pub(crate) unreadable: Vec<(String, String)>,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) unsatisfied: Unsatisfied,
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) prerequisite_failures: PrerequisiteFailures,
    pub(crate) preloaded: Option<PreloadedRegistry>,
}
pub(crate) type Unsatisfied = Vec<(String, String)>;
pub(crate) type SourceKey = (String, [u8; 32], bool);
#[derive(Default)]
pub(crate) struct SourceCache {
    state: std::sync::Mutex<SourceCacheState>,
}
#[derive(Default)]
struct SourceCacheState {
    startup_providers: Option<Arc<StartupProviders>>,
    entries: HashMap<SourceKey, (CachedBundleSource, usize)>,
    base: BTreeSet<SourceKey>,
    scopes: HashMap<ScopeKey, BTreeSet<SourceKey>>,
}
pub(crate) struct BaseCatalogs {
    pub(crate) revision: u64,
    pub(crate) installed: Vec<Arc<PreparedCatalog>>,
    pub(crate) profile_overrides: BundleProfileOverrides,
    unreadable_errors: Vec<(String, String)>,
}
pub(crate) struct Composition {
    pub(crate) bundles: Arc<BundleCatalog>,
    pub(crate) sources: BTreeMap<SourceKey, CachedBundleSource>,
    pub(crate) watched: Vec<(BundleConfigLocation, Option<[u8; 32]>)>,
}
pub struct InstalledBundleRefresh {
    io_tasks: Option<tokio_util::task::TaskTracker>,
    source: InstalledSource,
    config_file: PathBuf,
    state: Mutex<RefreshState>,
    #[cfg(all(unix, feature = "native-v3"))]
    retry_pending: AtomicBool,
    #[cfg(all(unix, feature = "native-v3"))]
    starting_services: AtomicBool,
    #[cfg(all(unix, feature = "native-v3"))]
    defer_cached_services: AtomicBool,
    #[cfg(all(unix, feature = "native-v3"))]
    pending_deferred_services:
        std::sync::Mutex<Vec<(Weak<NativeGeneration>, tokio::sync::watch::Sender<bool>)>>,
    #[cfg(all(unix, test, feature = "native-v3"))]
    stop_services_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    sources: Arc<SourceCache>,
    base: std::sync::Mutex<Arc<BaseCatalogs>>,
    host_reads: Option<Arc<dyn crate::engine::HostSessionReads>>,
    host_runtime: Option<Arc<crate::app::host_runtime::AppHostRuntime>>,
    providers: OnceLock<Weak<ProviderManager>>,
    builtin_selection: BuiltinBundleSelection,
    /// The configuration profile whose bundle enable state this runtime follows.
    profile: String,
    process_kind: HostProcessKind,
}

#[cfg(all(unix, feature = "native-v3"))]
struct StartingServices<'a>(&'a AtomicBool);
#[cfg(all(unix, feature = "native-v3"))]
impl Drop for StartingServices<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

macro_rules! opt_builders {
    ($($vis:vis fn $fn:ident($field:ident: $ty:ty);)*) => {
        $($vis fn $fn(mut self, v: $ty) -> Self { self.$field = Some(v); self })*
    };
}
macro_rules! ref_getters {
    ($($vis:vis fn $fn:ident(&$self:ident) -> $ty:ty => $expr:expr;)*) => {
        $($vis fn $fn(&$self) -> $ty { $expr })*
    };
}

pub(crate) fn resolve_active_bundles_from(
    selection: &BuiltinBundleSelection,
    all: Vec<PreparedCatalog>,
    profile: &str,
    profile_overrides: BundleProfileOverrides,
) -> ActiveBundles {
    let (enabled, off) =
        partition_catalog_selection(all.iter(), selection, profile, &profile_overrides);
    let mut prerequisite_failures = PrerequisiteFailures::default();
    prerequisite_failures.add_disabled(off, |c| bundle_requirements(c.bundle()));
    let (kept, unsatisfied) = retain_satisfied(enabled, &mut prerequisite_failures);
    #[cfg(not(all(unix, feature = "native-v3")))]
    let _ = unsatisfied;
    ActiveBundles {
        installed: kept.into_iter().cloned().collect(),
        #[cfg(all(unix, feature = "native-v3"))]
        unsatisfied,
        #[cfg(all(unix, feature = "native-v3"))]
        prerequisite_failures,
        #[cfg(all(unix, feature = "native-v3"))]
        profile_overrides,
        unreadable: Vec::new(),
        preloaded: None,
    }
}

pub(crate) fn known_bundle_tools<'a>(
    installed: impl IntoIterator<Item = &'a PreparedCatalog>,
) -> BTreeSet<String> {
    installed
        .into_iter()
        .flat_map(PreparedCatalog::bundles)
        .flat_map(Bundle::tools)
        .map(|t| t.local_id.clone())
        .collect()
}

pub fn bundle_requirements(bundle: &Bundle) -> Requirements<'_> {
    (&bundle.identity().id, bundle.overrides(), bundle.requires())
}

#[derive(Clone)]
pub struct UnmetPrerequisites {
    pub(crate) missing: Vec<String>,
    pub disabled: Vec<String>,
}

impl std::fmt::Display for UnmetPrerequisites {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.missing.is_empty() {
            write!(f, "missing {}", self.missing.join(", "))?;
        }
        if !self.disabled.is_empty() {
            if !self.missing.is_empty() {
                write!(f, "; ")?;
            }
            write!(f, "disabled {}", self.disabled.join(", "))?;
        }
        Ok(())
    }
}

// Install resolution follows these same capability edges, but can acquire
// missing leaves and treats disabled providers as installed.
pub type Requirements<'a> = (&'a str, Option<&'a str>, &'a [String]);

pub fn capabilities((id, overrides, _): Requirements<'_>) -> impl Iterator<Item = &str> {
    [Some(id), overrides].into_iter().flatten()
}

#[derive(Clone, Default)]
pub struct PrerequisiteFailures(BTreeMap<String, UnmetPrerequisites>);

impl PrerequisiteFailures {
    pub fn add_disabled<'a, T: 'a>(
        &mut self,
        entries: impl IntoIterator<Item = &'a T>,
        requirements: impl Fn(&'a T) -> Requirements<'a>,
    ) {
        for entry in entries {
            let req = requirements(entry);
            self.record(
                req,
                &UnmetPrerequisites {
                    missing: Vec::new(),
                    disabled: vec![req.0.to_owned()],
                },
            );
        }
    }

    pub fn record(&mut self, requirements: Requirements<'_>, reasons: &UnmetPrerequisites) {
        for capability in capabilities(requirements) {
            self.0.insert(capability.to_owned(), reasons.clone());
        }
    }
}

pub fn partition_prerequisites<'a, T>(
    mut enabled: Vec<&'a T>,
    blocked: &PrerequisiteFailures,
    requirements: impl Fn(&'a T) -> Requirements<'a>,
) -> (Vec<&'a T>, Vec<(&'a T, UnmetPrerequisites)>) {
    let mut removed = Vec::new();
    let present = loop {
        let present: BTreeSet<_> = enabled
            .iter()
            .flat_map(|&e| capabilities(requirements(e)))
            .collect();
        let before = enabled.len();
        enabled.retain(|&entry| {
            if requirements(entry)
                .2
                .iter()
                .all(|r| present.contains(r.as_str()))
            {
                true
            } else {
                removed.push(entry);
                false
            }
        });
        if before == enabled.len() {
            break present;
        }
    };
    let mut inactive: BTreeMap<&str, Vec<&[String]>> = BTreeMap::new();
    for &entry in &removed {
        let req = requirements(entry);
        for capability in capabilities(req) {
            inactive.entry(capability).or_default().push(req.2);
        }
    }
    let unmet = removed
        .into_iter()
        .map(|entry| {
            let (mut missing, mut disabled) = (BTreeSet::new(), BTreeSet::new());
            let mut seen = BTreeSet::new();
            let mut pending: Vec<_> = requirements(entry).2.iter().map(String::as_str).collect();
            while let Some(req) = pending.pop() {
                if present.contains(req) || !seen.insert(req) {
                    continue;
                }
                if let Some(providers) = inactive.get(req) {
                    pending.extend(
                        providers
                            .iter()
                            .flat_map(|requires| requires.iter().map(String::as_str)),
                    );
                } else if let Some(reasons) = blocked.0.get(req) {
                    missing.extend(reasons.missing.iter().cloned());
                    disabled.extend(reasons.disabled.iter().cloned());
                } else {
                    missing.insert(req.to_owned());
                }
            }
            (
                entry,
                UnmetPrerequisites {
                    missing: missing.into_iter().collect(),
                    disabled: disabled.into_iter().collect(),
                },
            )
        })
        .collect();
    (enabled, unmet)
}

pub(crate) fn partition_catalog_selection<'a>(
    catalogs: impl IntoIterator<Item = &'a PreparedCatalog>,
    selection: &BuiltinBundleSelection,
    profile: &str,
    overrides: &BundleProfileOverrides,
) -> (Vec<&'a PreparedCatalog>, Vec<&'a PreparedCatalog>) {
    catalogs.into_iter().partition(|c| {
        let id = &c.bundle().identity().id;
        super::oneshot::selectable(id)
            && selection.is_enabled(id)
            && overrides.allows_bundle(profile, c.bundle())
    })
}

pub(crate) fn retain_satisfied<'a>(
    catalogs: Vec<&'a PreparedCatalog>,
    blocked: &mut PrerequisiteFailures,
) -> (Vec<&'a PreparedCatalog>, Unsatisfied) {
    let req = |c: &'a PreparedCatalog| bundle_requirements(c.bundle());
    let (kept, unmet) = partition_prerequisites(catalogs, blocked, req);
    let warnings = unmet
        .into_iter()
        .map(|(c, unmet)| {
            let info = req(c);
            blocked.record(info, &unmet);
            (
                info.0.to_owned(),
                format!("bundle `{}` is not loaded: {unmet}", info.0),
            )
        })
        .collect();
    (kept, warnings)
}

/// The bundles this process loads: its own profile's enable state in the user registry.
pub(crate) async fn resolve_active_bundles(
    selection: &BuiltinBundleSelection,
    pure: bool,
    source: &InstalledSource,
) -> anyhow::Result<ActiveBundles> {
    resolve_profile_bundles(
        selection,
        pure,
        source,
        &crate::app::config::state_profile()?,
    )
    .await
}

pub(super) async fn resolve_profile_bundles(
    selection: &BuiltinBundleSelection,
    pure: bool,
    source: &InstalledSource,
    profile: &str,
) -> anyhow::Result<ActiveBundles> {
    let target = if pure || selection.is_bare() {
        None
    } else {
        source.target()?
    };
    let (all_installed, profile_overrides, unreadable, preloaded) = match target {
        None => (
            Vec::new(),
            BundleProfileOverrides::default(),
            Vec::new(),
            None,
        ),
        Some(target) => {
            let pre = PreloadedRegistry::read(target, profile)
                .await
                .map_err(|e| anyhow::anyhow!("read installed bundles: {e}"))?;
            let loaded = &pre.loaded;
            let profile_overrides = loaded.profile_overrides.clone();
            let unreadable = loaded
                .unreadable
                .iter()
                .filter(|r| !profile_overrides.disabled.contains(&r.bundle_id))
                .map(|r| (r.bundle_id.clone(), r.error.clone()))
                .collect();
            let all = loaded
                .bundles
                .iter()
                .map(|c| PreparedCatalog::clone(c))
                .collect();
            (all, profile_overrides, unreadable, Some(pre))
        }
    };
    let mut resolved =
        resolve_active_bundles_from(selection, all_installed, profile, profile_overrides);
    resolved.unreadable = unreadable;
    resolved.preloaded = preloaded;
    Ok(resolved)
}

pub(crate) async fn compose(
    project: &[&PreparedCatalog],
    installed: &[&PreparedCatalog],
    disabled: &BTreeSet<String>,
    resolver: &BundleConfigResolver<'_>,
    cache: &SourceCache,
    reads: Option<&Arc<dyn crate::engine::HostSessionReads>>,
    host_runtime: Option<&Arc<crate::app::host_runtime::AppHostRuntime>>,
) -> Result<Composition, CoreError> {
    compose_with_options(
        project,
        installed,
        disabled,
        resolver,
        cache,
        reads,
        host_runtime,
        HostProcessKind::Server,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn compose_with_options(
    project: &[&PreparedCatalog],
    installed: &[&PreparedCatalog],
    disabled: &BTreeSet<String>,
    resolver: &BundleConfigResolver<'_>,
    cache: &SourceCache,
    reads: Option<&Arc<dyn crate::engine::HostSessionReads>>,
    host_runtime: Option<&Arc<crate::app::host_runtime::AppHostRuntime>>,
    process_kind: HostProcessKind,
    defer_cached_services: bool,
) -> Result<Composition, CoreError> {
    #[cfg(not(all(unix, feature = "native-v3")))]
    let _ = (host_runtime, defer_cached_services);
    fn is_en<'a>(c: &'a PreparedCatalog, disabled: &BTreeSet<String>) -> Option<&'a Bundle> {
        c.bundles()
            .first()
            .filter(|b| !disabled.contains(&b.identity().id))
    }
    let proj_bundles: Vec<_> = project.iter().filter_map(|c| is_en(c, disabled)).collect();
    let mut refs: Vec<&PreparedCatalog> = Vec::new();
    for &c in installed {
        let Some(b) = is_en(c, disabled) else {
            continue;
        };
        let shadowed = proj_bundles
            .iter()
            .any(|p| p.identity().id == b.identity().id || p.namespace() == b.namespace());
        if shadowed {
            tracing::warn!(bundle_id = %b.identity().id, "project bundle shadows installed bundle");
            continue;
        }
        refs.push(c);
    }
    refs.extend(
        project
            .iter()
            .copied()
            .filter(|c| is_en(c, disabled).is_some()),
    );
    let bundles =
        Arc::new(BundleCatalog::from_verified_catalogs(&refs).map_err(CoreError::bundle)?);
    let mut sources = BTreeMap::new();
    let mut watched = Vec::new();
    for bundle in bundles.bundles() {
        let id = &bundle.identity().id;
        let attr = |e: CoreError| CoreError::BundleRuntime {
            bundle_id: id.clone(),
            source: Box::new(e),
        };
        let owner = refs
            .iter()
            .copied()
            .find(|c| &c.bundle().identity().id == id)
            .ok_or_else(|| {
                attr(CoreError::Invalid(format!(
                    "missing catalog for bundle {id}"
                )))
            })?;
        let process = owner.bundle_process(id);
        let loc = resolver.location(id).map_err(|e| {
            attr(CoreError::Invalid(format!(
                "resolve the bundle configuration: {e}"
            )))
        })?;
        let config = BundleRuntimeConfig::capture(bundle, process, loc);
        if config.watched() {
            watched.push((config.location().clone(), config.digest()));
        }
        let official = bundles.is_official(id);
        let fp =
            crate::app::bundle_runtime::fingerprint(bundle, &config, official).map_err(attr)?;
        // Project scopes can keep a copy of an installed bundle after retirement.
        // Their services never start, so keep those generations separate.
        let project_services = proj_bundles.iter().any(|b| &b.identity().id == id)
            && bundle.runtime().is_some_and(|r| {
                r.capabilities
                    .contains(&crate::bundle::PreparedNativeCapability::Services)
            });
        let skip_services = project_services
            || (bundle.service_run_in() == crate::bundle::PreparedServiceRunIn::Server
                && matches!(process_kind, HostProcessKind::Cli));
        let key = (id.clone(), fp, skip_services);
        let source = match cache.get(&key) {
            Some(s) if !s.failed() => s,
            _ => {
                let parts = {
                    let cache = cache.lock();
                    let startup = cache.startup_providers.as_ref();
                    BundleRuntimeParts {
                        reads,
                        #[cfg(all(unix, feature = "native-v3"))]
                        host_runtime,
                        official,
                        #[cfg(all(unix, feature = "native-v3"))]
                        preload: startup.and_then(|k| k.preloaded(bundle, official)),
                        preload_process: startup
                            .and_then(|k| k.preloaded_process(bundle, config.digest(), official)),
                        #[cfg(all(unix, feature = "native-v3"))]
                        defer_cached_services,
                        #[cfg(all(unix, feature = "native-v3"))]
                        skip_services,
                    }
                };
                crate::app::bundle_runtime::prepare_source(owner, parts, &config)
                    .await
                    .map_err(attr)?
            }
        };
        sources.insert(key, source);
    }
    Ok(Composition {
        bundles,
        sources,
        watched,
    })
}

impl SourceCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, SourceCacheState> {
        lock_unpoison(&self.state)
    }
    pub(crate) fn get(&self, key: &SourceKey) -> Option<CachedBundleSource> {
        self.lock().entries.get(key).map(|(s, _)| s.clone())
    }
    fn commit_slot(
        &self,
        scope: Option<ScopeKey>,
        sources: BTreeMap<SourceKey, CachedBundleSource>,
        live: &[ScopeKey],
    ) {
        let dropped = {
            let mut s = self.lock();
            let held = s.retain_sources(sources);
            let old = match scope {
                None => std::mem::replace(&mut s.base, held),
                Some(k) => s.scopes.insert(k, held).unwrap_or_default(),
            };
            let mut retired = s.release_sources(old);
            retired.extend(s.collect(live));
            retired
        };
        drop(dropped);
    }
    pub(crate) fn commit_base(
        &self,
        sources: BTreeMap<SourceKey, CachedBundleSource>,
        live: &[ScopeKey],
    ) {
        self.commit_slot(None, sources, live);
    }
    pub(crate) fn commit_scope(
        &self,
        scope: ScopeKey,
        sources: BTreeMap<SourceKey, CachedBundleSource>,
        live: &[ScopeKey],
    ) {
        self.commit_slot(Some(scope), sources, live);
    }
    pub(crate) fn detach_scope(&self, key: &ScopeKey) -> Vec<CachedBundleSource> {
        let mut s = self.lock();
        let old = s.scopes.remove(key).unwrap_or_default();
        s.release_sources(old)
    }
    pub(crate) fn collect(&self, live: &[ScopeKey]) {
        drop(self.lock().collect(live));
    }
}

impl SourceCacheState {
    fn collect(&mut self, live: &[ScopeKey]) -> Vec<CachedBundleSource> {
        let stale: Vec<_> = self
            .scopes
            .keys()
            .filter(|k| live.binary_search(k).is_err())
            .cloned()
            .collect();
        stale
            .into_iter()
            .flat_map(|k| {
                let old = self.scopes.remove(&k).unwrap_or_default();
                self.release_sources(old)
            })
            .collect()
    }
    fn retain_sources(
        &mut self,
        sources: BTreeMap<SourceKey, CachedBundleSource>,
    ) -> BTreeSet<SourceKey> {
        sources
            .into_iter()
            .map(|(k, v)| {
                match self.entries.entry(k.clone()) {
                    Entry::Vacant(e) => {
                        e.insert((v, 1));
                    }
                    Entry::Occupied(mut e) => {
                        let (cur, n) = e.get_mut();
                        // `compose` prepared a replacement for a generation that failed to start.
                        if cur.failed() {
                            *cur = v;
                        }
                        *n += 1;
                    }
                }
                k
            })
            .collect()
    }
    fn release_sources(&mut self, sources: BTreeSet<SourceKey>) -> Vec<CachedBundleSource> {
        sources
            .into_iter()
            .filter_map(|k| {
                let std::collections::hash_map::Entry::Occupied(mut e) = self.entries.entry(k)
                else {
                    unreachable!("source is retained")
                };
                e.get_mut().1 -= 1;
                (e.get().1 == 0).then(|| e.remove().0)
            })
            .collect()
    }
}

impl Composition {
    pub(crate) fn runtime_sources(&self) -> Vec<RuntimeSource> {
        self.sources.values().map(|c| c.source.clone()).collect()
    }
}

// The connection, verified snapshot and last published generation advance
// under the same lock. A failed publication is never marked as applied.
#[derive(Default)]
struct RefreshState {
    current: Option<PreloadedRegistry>,
    applied: Option<u64>,
    watched: WatchedConfigs,
}

impl RefreshState {
    async fn snapshot(
        &mut self,
        target: Option<Target>,
        profile: &str,
        reverify: bool,
    ) -> anyhow::Result<Option<Arc<VerifiedRegistrySnapshot>>> {
        let Some(target) = target else {
            if self.current.take().is_some() {
                self.applied = None;
            }
            return Ok(None);
        };
        if let Some(current) = &mut self.current
            && current.target.same_source(&target)
            && current.profile == profile
        {
            if reverify || current.registry.generation().await? != current.loaded.generation {
                current.loaded = Arc::new(current.registry.verified_profile(profile).await?);
            }
            return Ok(Some(Arc::clone(&current.loaded)));
        }
        // A different file or profile can legitimately have the same generation.
        self.applied = None;
        let current = PreloadedRegistry::read(target, profile).await?;
        let loaded = Arc::clone(&current.loaded);
        self.current = Some(current);
        Ok(Some(loaded))
    }
}

#[derive(Default)]
struct WatchedConfigs {
    locations: Vec<(BundleConfigLocation, Option<[u8; 32]>)>,
    checked: Option<[u8; 32]>,
}

impl WatchedConfigs {
    // Catalog reads also inspect failed slots. Avoid parsing the full settings file
    // once per slot on every bind, but never cache a read error or a racing edit.
    fn digest(&self, base: &std::path::Path) -> Option<[u8; 32]> {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        for path in std::iter::once(base).chain(self.locations.iter().map(|(loc, _)| loc.file())) {
            match std::fs::read(path) {
                Ok(bytes) => {
                    hash.update([1]);
                    hash.update(Sha256::digest(bytes));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => hash.update([0]),
                Err(_) => return None,
            }
        }
        Some(hash.finalize().into())
    }
    fn dirty(&mut self, base: &std::path::Path) -> bool {
        if self.locations.is_empty() {
            return false;
        }
        let digest = self.digest(base);
        if digest.is_some() && digest == self.checked {
            return false;
        }
        if self.locations.iter().any(|(l, d)| l.content_digest() != *d) {
            return true;
        }
        self.checked = digest.filter(|_| self.digest(base) == digest);
        false
    }
}

impl InstalledBundleRefresh {
    #[must_use]
    pub fn new(source: InstalledSource) -> Self {
        Self {
            source,
            io_tasks: None,
            config_file: crate::app::config::active_config_path(),
            state: Mutex::default(),
            #[cfg(all(unix, feature = "native-v3"))]
            retry_pending: AtomicBool::new(false),
            #[cfg(all(unix, feature = "native-v3"))]
            starting_services: AtomicBool::new(false),
            #[cfg(all(unix, feature = "native-v3"))]
            defer_cached_services: AtomicBool::new(false),
            #[cfg(all(unix, feature = "native-v3"))]
            pending_deferred_services: std::sync::Mutex::new(Vec::new()),
            #[cfg(all(unix, test, feature = "native-v3"))]
            stop_services_gate: None,
            sources: Arc::new(SourceCache::default()),
            builtin_selection: BuiltinBundleSelection::full(),
            profile: "default".into(),
            process_kind: HostProcessKind::Server,
            base: std::sync::Mutex::new(Arc::new(BaseCatalogs {
                revision: 0,
                installed: Vec::new(),
                profile_overrides: BundleProfileOverrides::default(),
                unreadable_errors: Vec::new(),
            })),
            host_reads: None,
            host_runtime: None,
            providers: OnceLock::new(),
        }
    }
    opt_builders! {
        pub(crate) fn with_io_tasks(io_tasks: tokio_util::task::TaskTracker);
        pub(crate) fn with_host_reads(host_reads: Arc<dyn crate::engine::HostSessionReads>);
        pub(crate) fn with_host_runtime(host_runtime: Arc<crate::app::host_runtime::AppHostRuntime>);
    }
    ref_getters! {
        pub(crate) fn io_tasks(&self) -> Option<tokio_util::task::TaskTracker> => self.io_tasks.clone();
        pub(crate) fn builtin_selection(&self) -> &BuiltinBundleSelection => &self.builtin_selection;
        pub(crate) fn registry_files(&self) -> &[PathBuf] => self.source.watch_files();
        pub(crate) fn profile(&self) -> &str => &self.profile;
        pub(crate) fn config_file(&self) -> &Path => &self.config_file;
        pub(crate) fn source_cache(&self) -> &Arc<SourceCache> => &self.sources;
        pub(crate) fn host_runtime(&self) -> Option<&Arc<crate::app::host_runtime::AppHostRuntime>> => self.host_runtime.as_ref();
        pub(crate) fn host_reads(&self) -> Option<&Arc<dyn crate::engine::HostSessionReads>> => self.host_reads.as_ref();
        pub(crate) fn base_catalogs(&self) -> Arc<BaseCatalogs> => Arc::clone(&lock_unpoison(&self.base));
    }
    pub(crate) fn with_startup_providers(self, providers: Option<Arc<StartupProviders>>) -> Self {
        self.sources.lock().startup_providers = providers;
        self
    }
    pub(crate) fn with_preloaded_registry(mut self, p: Option<PreloadedRegistry>) -> Self {
        self.state.get_mut().current = p;
        self
    }
    pub(crate) fn with_defer_cached_services(self, defer: bool) -> Self {
        #[cfg(all(unix, feature = "native-v3"))]
        self.defer_cached_services.store(defer, Ordering::Release);
        #[cfg(not(all(unix, feature = "native-v3")))]
        let _ = defer;
        self
    }
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) fn take_deferred_services(
        &self,
    ) -> Vec<(Arc<NativeGeneration>, tokio::sync::watch::Sender<bool>)> {
        std::mem::take(&mut *lock_unpoison(&self.pending_deferred_services))
            .into_iter()
            .filter_map(|(native, ready)| Some((native.upgrade()?, ready)))
            .collect()
    }
    #[cfg(all(unix, test, feature = "native-v3"))]
    pub(crate) fn with_stop_services_gate(
        mut self,
        gate: Arc<(tokio::sync::Notify, tokio::sync::Notify)>,
    ) -> Self {
        self.stop_services_gate = Some(gate);
        self
    }
    pub(crate) fn attach_providers(&self, providers: &Arc<ProviderManager>) {
        assert!(self.providers.set(Arc::downgrade(providers)).is_ok());
    }
    pub(crate) fn with_builtin_selection(mut self, selection: BuiltinBundleSelection) -> Self {
        self.builtin_selection = selection;
        self
    }
    pub(crate) fn with_process_kind(mut self, process_kind: HostProcessKind) -> Self {
        self.process_kind = process_kind;
        self
    }
    pub(crate) fn with_profile(mut self, profile: String) -> Self {
        self.profile = profile;
        self
    }
    pub fn with_config_file(mut self, config_file: PathBuf) -> Self {
        self.config_file = config_file;
        self
    }
    pub fn diagnostics(&self) -> Vec<String> {
        self.base_catalogs()
            .unreadable_errors
            .iter()
            .map(|(id, e)| format!("installed bundle {id}: {e}"))
            .collect()
    }
    pub async fn refresh_if_changed(&self, runtime: &RuntimeRegistry) -> Result<bool, CoreError> {
        self.refresh(runtime, false, false).await
    }
    /// Re-prepares bundles after a deferred service START failed: the failed generation is
    /// already published, and an unchanged registry would otherwise skip the refresh.
    #[cfg(all(unix, feature = "native-v3"))]
    pub(crate) async fn refresh_after_failed_start(
        &self,
        runtime: &RuntimeRegistry,
    ) -> Result<bool, CoreError> {
        self.retry_pending.store(true, Ordering::Release);
        self.refresh_if_changed(runtime).await
    }
    pub async fn refresh_watched(&self, runtime: &RuntimeRegistry) -> Result<bool, CoreError> {
        self.refresh(runtime, true, false).await
    }
    async fn refresh(
        &self,
        runtime: &RuntimeRegistry,
        inspect_configs: bool,
        explicit: bool,
    ) -> Result<bool, CoreError> {
        #[cfg(all(unix, feature = "native-v3"))]
        if !explicit && self.starting_services.load(Ordering::Acquire) {
            return Ok(false);
        }
        crate::plugin::child_io::io_tasks::scope(
            self.io_tasks(),
            self.refresh_scoped(runtime, inspect_configs, explicit),
        )
        .await
    }
    async fn refresh_scoped(
        &self,
        runtime: &RuntimeRegistry,
        inspect_configs: bool,
        explicit: bool,
    ) -> Result<bool, CoreError> {
        let resolver = BundleConfigResolver::new(self.config_file.clone(), BTreeMap::new());
        let mut state = self.state.lock().await;
        let reverify = explicit && !self.base_catalogs().unreadable_errors.is_empty();
        if reverify {
            state.applied = None;
        }
        #[cfg(all(unix, feature = "native-v3"))]
        if self.retry_pending.swap(false, Ordering::AcqRel) {
            state.applied = None;
        }
        let target = if self.builtin_selection.is_bare() {
            None
        } else {
            self.source.target().map_err(|e| {
                CoreError::Invalid(format!("inspect installed Bundle registry path: {e}"))
            })?
        };
        let loaded = state
            .snapshot(target, &self.profile, reverify)
            .await
            .map_err(|e| CoreError::Bundle(e.into_boxed_dyn_error().into()))?;
        let generation = loaded.as_ref().map_or(0, |l| l.generation);
        let cfg_dirty = inspect_configs && state.watched.dirty(&self.config_file);
        if state.applied == Some(generation) && !cfg_dirty {
            return Ok(false);
        }
        let profile_overrides = loaded
            .as_ref()
            .map(|l| l.profile_overrides.clone())
            .unwrap_or_default();
        let mut errors: Vec<(String, String)> = loaded.as_ref().map_or_else(Vec::new, |l| {
            l.unreadable
                .iter()
                .filter(|r| !profile_overrides.disabled.contains(&r.bundle_id))
                .map(|r| (r.bundle_id.clone(), r.error.clone()))
                .collect()
        });
        let installed = loaded.map_or_else(Vec::new, |l| l.bundles.clone());
        let known_tools = known_bundle_tools(installed.iter().map(Arc::as_ref));
        let previous = self.base_catalogs();
        #[cfg(all(unix, feature = "native-v3"))]
        let engine = self
            .host_runtime()
            .map(|h| h.engine())
            .transpose()
            .map_err(|e| CoreError::Invalid(e.to_string()))?;
        #[cfg(all(unix, feature = "native-v3"))]
        let _owner_transfer = self.host_runtime().map(|h| {
            h.governor().stage_owner_transfer(|id| {
                self.builtin_selection.is_enabled(id)
                    && installed.iter().any(|c| {
                        let bundle = c.bundle();
                        bundle.identity().id == id
                            && profile_overrides.allows_bundle(&self.profile, bundle)
                    })
            })
        });
        #[cfg(all(unix, feature = "native-v3"))]
        let previous_native: BTreeMap<String, Arc<NativeGeneration>> = {
            let c = self.sources.lock();
            c.base
                .iter()
                .filter_map(|k| Some((k.0.clone(), c.entries[k].0.native.clone()?)))
                .collect()
        };
        let previous_providers: BTreeMap<String, Arc<BundleKinds>> = {
            let c = self.sources.lock();
            c.base
                .iter()
                .filter_map(|k| Some((k.0.clone(), c.entries[k].0.providers.clone()?)))
                .collect()
        };
        let mut provider_candidates: BTreeMap<String, Arc<BundleKinds>> = installed
            .iter()
            .filter_map(|c| {
                let bundle = c.bundle();
                let id = &bundle.identity().id;
                let ok = profile_overrides.allows_bundle(&self.profile, bundle)
                    && self.builtin_selection.is_enabled(id);
                ok.then(|| previous_providers.get(id).cloned())
                    .flatten()
                    .map(|p| (id.clone(), p))
            })
            .collect();
        let mut watched = Vec::new();
        let mut slots = Vec::with_capacity(installed.len());
        for catalog in installed {
            let b = catalog.bundle();
            let id = b.identity().id.clone();
            if !profile_overrides.allows_bundle(&self.profile, b)
                || !self.builtin_selection.is_enabled(&id)
            {
                slots.push((catalog, None));
                continue;
            }
            let loc = resolver
                .location(&id)
                .map_err(|e| CoreError::Invalid(e.to_string()))?;
            let cfg = BundleRuntimeConfig::capture(b, catalog.bundle_process(&id), loc);
            if cfg.watched() {
                watched.push((cfg.location().clone(), cfg.digest()));
            }
            slots.push((catalog, Some(id)));
        }
        #[cfg(all(unix, feature = "native-v3"))]
        let defer = !explicit && self.defer_cached_services.swap(false, Ordering::AcqRel);
        #[cfg(not(all(unix, feature = "native-v3")))]
        let defer = false;
        let composed = futures::future::join_all(slots.iter().map(|(cat, active)| async {
            active.as_ref()?;
            Some(
                compose_with_options(
                    &[],
                    &[cat.as_ref()],
                    &profile_overrides.disabled,
                    &resolver,
                    &self.sources,
                    self.host_reads.as_ref(),
                    self.host_runtime(),
                    self.process_kind,
                    defer,
                )
                .await,
            )
        }))
        .await;
        enum Slot {
            Skip(Arc<PreparedCatalog>),
            Fail(String),
            Ok(
                Arc<PreparedCatalog>,
                String,
                Composition,
                #[cfg(all(unix, feature = "native-v3"))] Vec<Arc<NativeGeneration>>,
            ),
        }
        let mut resolved = Vec::with_capacity(slots.len());
        for ((cat, active), comp) in slots.into_iter().zip(composed) {
            match (active, comp) {
                (None, _) => resolved.push(Slot::Skip(cat)),
                (Some(id), Some(Ok(c))) => {
                    let provs = c.sources.values().find_map(|s| s.providers.as_ref());
                    let valid = if let Some(next) = provs
                        && !provider_candidates
                            .get(&id)
                            .is_some_and(|o| Arc::ptr_eq(o, next))
                    {
                        let mut upd = provider_candidates.clone();
                        upd.insert(id.clone(), Arc::clone(next));
                        ProviderKinds::from_bundles(&upd)
                            .map(|_| Some(upd))
                            .map_err(|e| CoreError::Invalid(e.to_string()))
                    } else {
                        Ok(None)
                    };
                    match valid {
                        Ok(upd) => {
                            #[cfg(all(unix, feature = "native-v3"))]
                            let to_start = c
                                .sources
                                .values()
                                .filter_map(|s| {
                                    let n = s.native.as_ref()?;
                                    let is_new = !previous_native
                                        .get(&id)
                                        .is_some_and(|o| Arc::ptr_eq(o, n));
                                    (is_new && !n.services.is_empty()).then(|| Arc::clone(n))
                                })
                                .collect();
                            if let Some(u) = upd {
                                provider_candidates = u;
                            } else if provs.is_none() {
                                provider_candidates.remove(&id);
                            }
                            #[cfg(all(unix, feature = "native-v3"))]
                            resolved.push(Slot::Ok(cat, id, c, to_start));
                            #[cfg(not(all(unix, feature = "native-v3")))]
                            resolved.push(Slot::Ok(cat, id, c));
                        }
                        Err(e) => {
                            errors.push((id.clone(), e.to_string()));
                            resolved.push(Slot::Fail(id));
                        }
                    }
                }
                (Some(id), Some(Err(e))) => {
                    errors.push((id.clone(), e.to_string()));
                    resolved.push(Slot::Fail(id));
                }
                (Some(id), None) => resolved.push(Slot::Fail(id)),
            }
        }
        #[cfg(all(unix, feature = "native-v3"))]
        let mut deferred_services = Vec::new();
        #[cfg(all(unix, feature = "native-v3"))]
        let svc_results: Vec<Option<Result<(), CoreError>>> = {
            if defer {
                for slot in &mut resolved {
                    if let Slot::Ok(_, _, _, to_start) = slot {
                        let mut eager = Vec::new();
                        for n in std::mem::take(to_start) {
                            if n.loaded.get_if_loaded().is_none() {
                                let (tx, rx) = tokio::sync::watch::channel(false);
                                n.loaded.set_services_ready_rx(rx);
                                // Only the published source (or a pin) should own the generation.
                                deferred_services.push((Arc::downgrade(&n), tx));
                            } else {
                                eager.push(n);
                            }
                        }
                        *to_start = eager;
                    }
                }
            }
            if resolved
                .iter()
                .any(|s| matches!(s, Slot::Ok(_, _, _, v) if !v.is_empty()))
            {
                self.starting_services.store(true, Ordering::Release);
                let _guard = StartingServices(&self.starting_services);
                futures::future::join_all(resolved.iter().map(|s| async move {
                    let Slot::Ok(_, _, _, to_start) = s else {
                        return None;
                    };
                    if to_start.is_empty() {
                        return None;
                    }
                    for n in to_start {
                        if let Err(e) = n.start_services().await {
                            return Some(Err(e));
                        }
                    }
                    Some(Ok(()))
                }))
                .await
            } else {
                vec![None; resolved.len()]
            }
        };
        #[cfg(not(all(unix, feature = "native-v3")))]
        let svc_results: Vec<Option<Result<(), CoreError>>> = vec![None; resolved.len()];
        let mut published = Vec::with_capacity(resolved.len());
        let mut sources = BTreeMap::new();
        let fallback =
            |id: &str,
             pub_out: &mut Vec<Arc<PreparedCatalog>>,
             src_out: &mut BTreeMap<SourceKey, CachedBundleSource>| {
                let Some(old) = previous
                    .installed
                    .iter()
                    .find(|o| o.bundle().identity().id == id)
                else {
                    return;
                };
                let c = self.sources.lock();
                let old_sources: Vec<_> = c
                    .base
                    .iter()
                    .filter(|k| k.0 == id)
                    .filter_map(|k| Some((k.clone(), c.entries.get(k)?.0.clone())))
                    .collect();
                // A generation that failed to start is shut down: drop the bundle instead.
                if old_sources.iter().any(|(_, s)| s.failed()) {
                    return;
                }
                pub_out.push(Arc::clone(old));
                src_out.extend(old_sources);
            };
        for (slot, sres) in resolved.into_iter().zip(svc_results) {
            match (slot, sres) {
                (Slot::Skip(c), _) => published.push(c),
                (Slot::Fail(id), _) => fallback(&id, &mut published, &mut sources),
                (Slot::Ok(_, id, ..), Some(Err(e))) => {
                    errors.push((id.clone(), e.to_string()));
                    fallback(&id, &mut published, &mut sources);
                }
                (Slot::Ok(cat, _, comp, ..), _) => {
                    sources.extend(comp.sources);
                    published.push(cat);
                }
            }
        }
        let (candidates, off) = partition_catalog_selection(
            published.iter().map(Arc::as_ref),
            &self.builtin_selection,
            &self.profile,
            &profile_overrides,
        );
        let mut blocked = PrerequisiteFailures::default();
        blocked.add_disabled(off, |c| bundle_requirements(c.bundle()));
        let (enabled, unsat) = retain_satisfied(candidates, &mut blocked);
        sources.retain(|(id, ..), _| enabled.iter().any(|c| c.bundle().identity().id == *id));
        errors.extend(unsat);
        let bundles =
            Arc::new(BundleCatalog::from_verified_catalogs(&enabled).map_err(CoreError::bundle)?);
        let composition = Composition {
            bundles,
            sources,
            watched,
        };
        #[cfg(all(unix, feature = "native-v3"))]
        let retired_native: Vec<_> = previous_native
            .values()
            .filter(|old| {
                !composition
                    .sources
                    .values()
                    .filter_map(|s| s.native.as_ref())
                    .any(|n| Arc::ptr_eq(old, n))
            })
            .cloned()
            .collect();
        let static_sources = composition.runtime_sources();
        let agent_catalog = Arc::new(
            crate::engine::AgentCatalog::new(Arc::clone(&composition.bundles))
                .map_err(CoreError::bundle)?,
        );
        let providers = self.providers.get().and_then(Weak::upgrade);
        let provider_pub = match &providers {
            Some(providers) => {
                let bundles: BTreeMap<String, Arc<BundleKinds>> = composition
                    .sources
                    .iter()
                    .filter_map(|((id, ..), s)| Some((id.clone(), s.providers.clone()?)))
                    .collect();
                providers.prepare_bundle_publication(bundles).await?
            }
            None => None,
        };
        let mut routes_published = false;
        runtime
            .refresh_prepared(
                |cand| {
                    cand.replace_catalog(Arc::clone(&agent_catalog));
                    cand.replace_sources_of_kind(RuntimeSourceKind::Bundle, static_sources)
                },
                || {
                    #[cfg(all(unix, feature = "native-v3"))]
                    if let (Some(engine), Some(host)) = (&engine, self.host_runtime()) {
                        let gens: Vec<_> = composition
                            .sources
                            .values()
                            .filter_map(|s| s.native.as_ref())
                            .collect();
                        let reducers: Vec<_> =
                            gens.iter().filter_map(|n| n.reducer.clone()).collect();
                        let old_r: Vec<_> = previous_native
                            .values()
                            .filter_map(|n| n.reducer.as_ref())
                            .collect();
                        let pub_err = |e: &dyn std::fmt::Display| {
                            crate::engine::RuntimeRefreshError::InvalidCandidate(e.to_string())
                        };
                        let changed = reducers.len() != old_r.len()
                            || reducers.iter().zip(old_r).any(|(a, b)| !Arc::ptr_eq(a, b));
                        if changed {
                            let reg = crate::store::ReducerRegistry::new(reducers)
                                .map_err(|e| pub_err(&e))?;
                            engine.store().set_reducer_registry(&reg);
                        }
                        for g in retired_native.iter().filter_map(|n| n.governor.as_ref()) {
                            g.retire();
                        }
                        host.governor()
                            .retain_owner(&composition.bundles)
                            .map_err(|e| pub_err(&e))?;
                        for g in gens.iter().filter_map(|n| n.governor.as_ref()) {
                            host.governor().publish(g).map_err(|e| pub_err(&e))?;
                        }
                    }
                    if let Some(p) = &provider_pub {
                        p.publish();
                        routes_published = true;
                    }
                    // Mark retired generations synchronously before the new snapshot becomes
                    // visible, so no concurrent deferred START can fire before the STOP task runs.
                    #[cfg(all(unix, feature = "native-v3"))]
                    for n in &retired_native {
                        n.retire();
                    }
                    Ok(())
                },
            )
            .map_err(CoreError::runtime_refresh)?;
        #[cfg(all(unix, feature = "native-v3"))]
        for n in &retired_native {
            n.retire();
        }
        if !routes_published && let Some(p) = &provider_pub {
            p.publish();
        }
        runtime.set_known_bundle_tools(known_tools);
        self.sources
            .commit_base(composition.sources, &runtime.scope_keys());
        #[cfg(all(unix, feature = "native-v3"))]
        if !deferred_services.is_empty() {
            lock_unpoison(&self.pending_deferred_services).extend(deferred_services);
        }
        state.watched = WatchedConfigs {
            locations: composition.watched,
            checked: None,
        };
        {
            let mut base = lock_unpoison(&self.base);
            *base = Arc::new(BaseCatalogs {
                revision: base.revision + 1,
                installed: published,
                profile_overrides,
                unreadable_errors: errors.clone(),
            });
        }
        self.sources.lock().startup_providers.take();
        state.applied = Some(generation);
        #[cfg(all(unix, feature = "native-v3"))]
        {
            drop((_owner_transfer, state));
            // Detached: the retired generations already left the base, so a dropped request
            // future must not skip stopping their daemon-level services. Their LoadedV3,
            // tools, hooks, and reducers stay alive via Arc<RuntimeGeneration> until the
            // last pinned session unpins or closes.
            #[cfg(test)]
            let stop_gate = self.stop_services_gate.clone();
            let stops = tokio::spawn(async move {
                #[cfg(test)]
                if !retired_native.is_empty()
                    && let Some(gate) = stop_gate
                {
                    gate.0.notify_one();
                    gate.1.notified().await;
                }
                futures::future::join_all(retired_native.iter().map(|n| n.stop_services())).await;
            });
            // The task is only cancelled when the runtime shuts down; a panic stays a panic.
            if let Err(e) = stops.await
                && e.is_panic()
            {
                std::panic::resume_unwind(e.into_panic());
            }
        }
        if errors.is_empty() {
            Ok(true)
        } else {
            Err(CoreError::BundleRefresh(errors))
        }
    }
}

impl RuntimeCatalogRefresh for InstalledBundleRefresh {
    fn refresh_if_changed<'a>(
        &'a self,
        runtime: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(InstalledBundleRefresh::refresh_if_changed(self, runtime))
    }
    fn refresh_explicit<'a>(
        &'a self,
        runtime: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            #[cfg(all(unix, feature = "native-v3"))]
            if let Some(host) = self.host_runtime() {
                host.bus.policy.reload();
            }
            let changed = self.refresh(runtime, true, true).await?;
            let base = self.base_catalogs();
            if base.unreadable_errors.is_empty() {
                Ok(changed)
            } else {
                Err(CoreError::BundleRefresh(base.unreadable_errors.clone()))
            }
        })
    }
    fn diagnostics<'a>(&'a self, _: &'a crate::engine::CatalogScope) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move { InstalledBundleRefresh::diagnostics(self) })
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use crate::app::test_registry;

    async fn snapshot(
        state: &mut RefreshState,
        path: &Path,
        profile: &str,
        reverify: bool,
    ) -> anyhow::Result<Arc<VerifiedRegistrySnapshot>> {
        state
            .snapshot(
                test_registry::source(path.to_owned()).target()?,
                profile,
                reverify,
            )
            .await?
            .ok_or_else(|| anyhow::anyhow!("expected a registry"))
    }

    #[tokio::test]
    async fn only_the_owning_refresh_reuses_and_retains_a_verified_view() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("registry.sqlite3");
        let _registry = test_registry::connect(&path.to_string_lossy()).await?;
        let mut first = RefreshState::default();
        let mut second = RefreshState::default();
        let initial = snapshot(&mut first, &path, "default", false).await?;
        let weak = Arc::downgrade(&initial);
        assert!(Arc::ptr_eq(
            &initial,
            &snapshot(&mut first, &path, "default", false).await?
        ));
        let other = snapshot(&mut second, &path, "default", false).await?;
        assert!(!Arc::ptr_eq(&initial, &other));
        drop(initial);
        assert!(weak.upgrade().is_some());
        drop(first);
        assert!(weak.upgrade().is_none());

        let reverified = snapshot(&mut second, &path, "default", true).await?;
        assert!(!Arc::ptr_eq(&other, &reverified));
        second.applied = Some(reverified.generation);
        let switched = snapshot(&mut second, &path, "work", false).await?;
        assert_eq!(switched.generation, reverified.generation);
        assert!(!Arc::ptr_eq(&switched, &reverified));
        assert!(second.applied.is_none());
        second.applied = Some(switched.generation);
        assert!(second.snapshot(None, "work", false).await?.is_none());
        assert!(second.current.is_none() && second.applied.is_none());
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_retargeted_registry_at_the_same_generation_invalidates_the_previous_view()
    -> anyhow::Result<()> {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir()?;
        let a = temp.path().join("a");
        let b = temp.path().join("b");
        for dir in [&a, &b] {
            std::fs::create_dir(dir)?;
            test_registry::connect(&dir.join("registry.sqlite3").to_string_lossy()).await?;
        }
        let alias = temp.path().join("installed");
        let path = alias.join("registry.sqlite3");
        symlink(&a, &alias)?;
        let mut state = RefreshState::default();
        let initial = snapshot(&mut state, &path, "default", false).await?;
        state.applied = Some(initial.generation);
        std::fs::remove_file(&alias)?;
        symlink(&b, &alias)?;
        let replacement = snapshot(&mut state, &path, "default", false).await?;
        assert_eq!(initial.generation, replacement.generation);
        assert!(!Arc::ptr_eq(&initial, &replacement));
        assert!(state.applied.is_none());
        Ok(())
    }
}
