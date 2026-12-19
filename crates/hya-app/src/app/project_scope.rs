//! Per-Project extension refresh with independent retention of failed sources.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::app::bundle_config::BundleConfigResolver;
use crate::app::bundle_runtime::CachedBundleSource;
use crate::app::config::permissions_file::{path_for_config, runtime_roots_trust};
use crate::app::config::user_settings::SettingsContext;
use crate::app::config::{PermissionsFile, PermissionsStore, RuntimePermissionMode};
use crate::app::file_changes::{FileChanges, WatchPath};
use crate::app::installed_bundle_refresh::{
    BaseCatalogs, InstalledBundleRefresh, PrerequisiteFailures, SourceKey, Unsatisfied,
    bundle_requirements, compose, partition_catalog_selection, retain_satisfied,
};
use crate::app::lock_unpoison;
use crate::app::project_bundles::{
    bundle_manifests_are_local, contained_bundle_root, directory_digest,
    prepare_project_bundle_dir, project_roots_digest, root_bundles_dir,
};
use crate::app::project_plugins::{ProjectPluginSettings, ProjectPlugins};
use crate::app::{runtime_reconcile::RuntimeReconciler, runtime_source::ReconcileError};
use crate::bundle::installed::BundleProfileOverrides;
use crate::bundle::{BuiltinBundleSelection, BundleCatalog, PreparedCatalog};
use crate::core_kernel::CoreError;
use crate::engine::{CatalogScope, RuntimeCatalogRefresh, RuntimeRegistry, ScopeKey, ScopeOverlay};
use crate::tool::{Action, PermissionPlane, permission_batch::saved_selector_scope};
use futures::future::BoxFuture;
use sha2::Digest as _;

pub struct ProjectScopeRefresh {
    installed: Arc<InstalledBundleRefresh>,
    plugins: ProjectPluginSettings,
    permissions: Option<RuntimePermissions>,
    changes: FileChanges,
    #[cfg(target_os = "macos")]
    watch_generation: std::sync::atomic::AtomicU64,
    watched_scopes: Mutex<HashMap<ScopeKey, Vec<(PathBuf, WatchPath)>>>,
    scopes: Mutex<HashMap<ScopeKey, Arc<tokio::sync::Mutex<ProjectSources>>>>,
    config_plugins: Option<ConfigPlugins>,
}
struct ConfigPlugins {
    reconciler: Arc<RuntimeReconciler>,
    config_file: PathBuf,
    applied: tokio::sync::Mutex<Option<String>>,
    pure: bool,
}
#[derive(Default)]
struct ProjectSources {
    diagnostics: Vec<String>,
    unsatisfied: Unsatisfied,
    base_revision: u64,
    roots: Vec<PathBuf>,
    skill_roots: Vec<PathBuf>,
    policy: Option<ScopedPermission>,
    attempted: Option<[u8; 32]>,
    bundle_inputs: Option<[u8; 32]>,
    bundle_input_generation: Option<u64>,
    plugins: ProjectPlugins,
    inline: BTreeMap<String, toml::Table>,
    bundles: BTreeMap<PathBuf, BundleRecord>,
}
struct ScopedPermission {
    snapshot: Arc<PermissionsFile>,
    roots: Vec<PathBuf>,
    preset: Option<String>,
    plane: PermissionPlane,
}
pub(crate) struct RuntimePermissions {
    store: Arc<PermissionsStore>,
    preset: Option<String>,
    mode: RuntimePermissionMode,
    global: PermissionPlane,
    published: Mutex<Arc<PermissionsFile>>,
    policy_error: Mutex<Option<String>>,
    remembered: tokio::sync::Mutex<RememberedSelectors>,
}
#[derive(Default)]
struct RememberedSelectors {
    global_snapshot: Option<Arc<PermissionsFile>>,
    rules: HashMap<String, HashSet<(Action, String, bool)>>,
}
#[derive(Default)]
struct BundleRecord {
    enabled: Option<bool>,
    attempted: Option<[u8; 32]>,
    published: Option<PublishedBundle>,
    error: Option<String>,
}
struct PublishedBundle {
    enabled: bool,
    catalog: PreparedCatalog,
    sources: BTreeMap<SourceKey, CachedBundleSource>,
}
struct ScopeInputs {
    fingerprint: [u8; 32],
    bundle_inputs: [u8; 32],
    permission_preset: Option<String>,
    plugins: BTreeMap<String, crate::plugin::config::PluginEntry>,
    inline: BTreeMap<String, toml::Table>,
}

impl RuntimePermissions {
    pub fn new(
        store: Arc<PermissionsStore>,
        preset: Option<String>,
        mode: RuntimePermissionMode,
        global: PermissionPlane,
        snapshot: Arc<PermissionsFile>,
    ) -> Self {
        Self {
            store,
            preset,
            mode,
            global,
            published: Mutex::new(snapshot),
            policy_error: Mutex::new(None),
            remembered: Default::default(),
        }
    }
    pub(crate) fn global(&self) -> &PermissionPlane {
        &self.global
    }
    fn refresh(&self) -> Arc<PermissionsFile> {
        let mut pub_guard = lock_unpoison(&self.published);
        if let Err(e) = self.store.reload_if_changed() {
            tracing::warn!(%e, "retaining last valid permissions");
        }
        let snap = self.store.snapshot();
        if !Arc::ptr_eq(&pub_guard, &snap) {
            match self.mode.compile(&snap, self.preset.as_deref(), &[]) {
                Ok(policy) => {
                    self.global.replace_policy(policy);
                    *pub_guard = snap;
                    *lock_unpoison(&self.policy_error) = None;
                }
                Err(e) => {
                    tracing::warn!(%e, "retaining last valid permission policy");
                    *lock_unpoison(&self.policy_error) = Some(format!("{e:#}"));
                }
            }
        }
        pub_guard.clone()
    }
    /// Why the enforced policy is not the one in permissions.toml, if it is not.
    fn load_error(&self) -> Option<String> {
        self.store
            .load_error()
            .or_else(|| lock_unpoison(&self.policy_error).clone())
    }
    pub(crate) async fn refresh_global(&self) -> anyhow::Result<Arc<PermissionsFile>> {
        let mut rem = self.remembered.lock().await;
        let snap = self.refresh();
        if rem
            .global_snapshot
            .as_ref()
            .is_none_or(|o| !Arc::ptr_eq(o, &snap))
        {
            self.publish_remembered(&mut rem, &snap, "global", &[])
                .await?;
            rem.global_snapshot = Some(snap.clone());
        }
        Ok(snap)
    }
    async fn publish_remembered(
        &self,
        installed: &mut RememberedSelectors,
        snapshot: &PermissionsFile,
        project: &str,
        roots: &[PathBuf],
    ) -> anyhow::Result<()> {
        let next: HashSet<_> = snapshot
            .remembered(roots)?
            .into_iter()
            .map(|r| {
                r.selector()
                    .map(|(pat, norm)| (r.action.clone(), pat.to_owned(), norm))
            })
            .collect::<anyhow::Result<_>>()?;
        let prev = installed.rules.remove(project).unwrap_or_default();
        for (a, p, n) in prev.difference(&next) {
            self.global
                .revoke_scoped(&saved_selector_scope(project, *n), a.clone(), p)
                .await;
        }
        for (a, p, n) in next.difference(&prev) {
            self.global
                .grant_scoped(saved_selector_scope(project, *n), a.clone(), p)
                .await;
        }
        if !next.is_empty() {
            installed.rules.insert(project.to_owned(), next);
        }
        Ok(())
    }
    async fn update_scope(
        &self,
        key: &ScopeKey,
        slot: &mut Option<ScopedPermission>,
        snapshot: Arc<PermissionsFile>,
        roots: &[PathBuf],
        preset: Option<String>,
    ) -> anyhow::Result<()> {
        if let Some(a) = slot
            && Arc::ptr_eq(&a.snapshot, &snapshot)
            && a.preset == preset
            && a.roots == roots
        {
            return Ok(());
        }
        let policy = self.mode.compile(&snapshot, preset.as_deref(), roots)?;
        if let ScopeKey::Project(project) = key {
            let mut rem = self.remembered.lock().await;
            self.publish_remembered(&mut rem, &snapshot, &project.to_string(), roots)
                .await?;
        }
        let plane = match slot {
            Some(a) => {
                a.plane.replace_policy(policy);
                a.plane.clone()
            }
            None => self.global.with_policy(policy),
        };
        *slot = Some(ScopedPermission {
            snapshot,
            roots: roots.to_vec(),
            preset,
            plane,
        });
        Ok(())
    }
}

impl ProjectScopeRefresh {
    #[cfg(test)]
    fn path_updates(&self) -> u64 {
        self.changes
            .path_updates
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[must_use]
    pub fn new(installed: Arc<InstalledBundleRefresh>) -> Self {
        Self {
            installed,
            plugins: ProjectPluginSettings::default(),
            permissions: None,
            changes: FileChanges::new(),
            #[cfg(target_os = "macos")]
            watch_generation: Default::default(),
            watched_scopes: Mutex::new(HashMap::new()),
            scopes: Mutex::new(HashMap::new()),
            config_plugins: None,
        }
    }
    pub(crate) fn with_config_plugins(
        mut self,
        reconciler: Arc<RuntimeReconciler>,
        pure: bool,
    ) -> Result<Self, CoreError> {
        let config_file = self.installed.config_file().to_path_buf();
        let applied = tokio::sync::Mutex::new(read_plugin_config(&config_file)?);
        self.config_plugins = Some(ConfigPlugins {
            reconciler,
            applied,
            config_file,
            pure,
        });
        Ok(self)
    }
    pub(crate) fn with_project_plugins(mut self, settings: ProjectPluginSettings) -> Self {
        self.plugins = settings;
        self
    }
    pub(crate) fn with_permissions(mut self, permissions: Option<RuntimePermissions>) -> Self {
        self.permissions = permissions;
        self
    }
    pub fn installed(&self) -> &Arc<InstalledBundleRefresh> {
        &self.installed
    }
    /// Bind the settings editor to this application's launch profile and live policy.
    pub fn user_settings(&self) -> SettingsContext {
        SettingsContext::for_application(
            self.installed.config_file().to_owned(),
            self.installed.profile().to_owned(),
            self.permissions.as_ref().map(|p| &p.store),
        )
    }
    fn global_paths(&self) -> Vec<(PathBuf, WatchPath)> {
        let cfg = self.installed.config_file();
        let mut global = vec![
            (cfg.to_owned(), WatchPath::File),
            (cfg.with_file_name("profiles"), WatchPath::Tree),
            (super::config::user_bundle_config_root(cfg), WatchPath::Tree),
        ];
        global.extend(
            self.installed
                .registry_files()
                .iter()
                .cloned()
                .map(|p| (p, WatchPath::File)),
        );
        if let Ok(p) = path_for_config(cfg) {
            global.push((p, WatchPath::File));
        }
        if let Some(p) = &self.permissions {
            global.push((p.store.path().to_owned(), WatchPath::File));
        }
        if let Ok(p) = crate::app::config::models_path(cfg) {
            global.push((p, WatchPath::File));
        }
        global
    }
    pub fn watch_global(&self) {
        let watched = lock_unpoison(&self.watched_scopes);
        self.changes.set_paths(
            self.global_paths()
                .into_iter()
                .chain(watched.values().flatten().cloned()),
        );
    }
    pub fn subscribe_notify(&self) -> Arc<tokio::sync::Notify> {
        self.changes.subscribe_notify()
    }
    pub(crate) fn permissions_snapshot(&self) -> anyhow::Result<Arc<PermissionsFile>> {
        match &self.permissions {
            Some(p) => Ok(p.refresh()),
            None => Ok(
                PermissionsStore::open(path_for_config(self.installed.config_file())?)?.snapshot(),
            ),
        }
    }
    pub(crate) fn validate_scope_trust(
        &self,
        workdir: &Path,
        roots: &[PathBuf],
    ) -> Result<(), CoreError> {
        if workdir.as_os_str().is_empty() && roots.is_empty() {
            return Ok(());
        }
        let snap = self.permissions_snapshot().map_err(inv_err)?;
        for path in std::iter::once(workdir).chain(roots.iter().map(PathBuf::as_path)) {
            let blocked = !path.as_os_str().is_empty()
                && crate::app::config::permissions_file::path_is_blocked(&snap, path)
                    .map_err(inv_err)?;
            if blocked {
                return Err(CoreError::Invalid(format!(
                    "project trust is set to none in permissions.toml for directory {}",
                    path.display()
                )));
            }
        }
        Ok(())
    }
    fn scope_state(&self, key: &ScopeKey) -> Arc<tokio::sync::Mutex<ProjectSources>> {
        lock_unpoison(&self.scopes)
            .entry(key.clone())
            .or_default()
            .clone()
    }
    fn collect(&self, runtime: &RuntimeRegistry) {
        let live = runtime.scope_keys();
        self.installed.source_cache().collect(&live);
        lock_unpoison(&self.scopes).retain(|k, v| live.contains(k) || Arc::strong_count(v) > 1);
    }
    pub async fn refresh_permission_slots(&self) -> anyhow::Result<bool> {
        let Some(permissions) = &self.permissions else {
            return Ok(false);
        };
        let before = lock_unpoison(&permissions.published).clone();
        let after = permissions.refresh_global().await?;
        let scopes: Vec<_> = lock_unpoison(&self.scopes)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (key, scope) in scopes {
            let mut src = scope.lock().await;
            let Some(slot) = &src.policy else { continue };
            let (roots, preset) = (slot.roots.clone(), slot.preset.clone());
            let snap = lock_unpoison(&permissions.published).clone();
            permissions
                .update_scope(&key, &mut src.policy, snap, &roots, preset)
                .await?;
        }
        Ok(!Arc::ptr_eq(&before, &after))
    }
    pub async fn refresh_config_mcp(
        &self,
        old: &super::control::McpMap,
        new: &super::control::McpMap,
    ) -> Result<(), CoreError> {
        let Some(cfg) = &self.config_plugins else {
            return Ok(());
        };
        let inv = |e: ReconcileError| CoreError::Invalid(e.to_string());
        let plan = cfg.reconciler.replace_config_mcp(old, new).map_err(inv)?;
        cfg.reconciler
            .reconcile_plan(plan, tokio_util::sync::CancellationToken::new())
            .await
            .map_err(inv)?;
        Ok(())
    }
    async fn refresh_global(
        &self,
        runtime: &RuntimeRegistry,
        explicit: bool,
    ) -> Result<bool, CoreError> {
        let inst = async {
            if explicit {
                self.installed.refresh_explicit(runtime).await
            } else {
                self.installed.refresh_watched(runtime).await
            }
        };
        let Some(cfg) = &self.config_plugins else {
            return inst.await;
        };
        if cfg.pure {
            return Ok(false);
        }
        let before = runtime.effective_manifest().generation;
        let a = inst.await;
        let b = Self::refresh_config_plugins(cfg, explicit).await;
        a?;
        b?;
        Ok(runtime.effective_manifest().generation != before)
    }
    async fn refresh_config_plugins(
        config: &ConfigPlugins,
        explicit: bool,
    ) -> Result<(), CoreError> {
        let mut applied = config.applied.lock().await;
        let loaded = match read_plugin_config(&config.config_file) {
            Ok(next) if !explicit && *applied == next => return Ok(()),
            Ok(next) => {
                *applied = next.clone();
                next.as_deref()
                    .map_or_else(|| Ok(Vec::new()), crate::app::config::parse_plugin_config)
                    .map_err(|e| CoreError::Invalid(format!("load plugin config: {e:#}")))
            }
            Err(e) => Err(e),
        };
        let (specs, cfg_err) = match loaded {
            Ok(s) => (Some(s), None),
            Err(e) if explicit => (None, Some(e)),
            Err(e) => return Err(e),
        };
        let inv = |e: ReconcileError| CoreError::Invalid(e.to_string());
        let plan = config
            .reconciler
            .replace_plugins(specs, explicit)
            .map_err(inv)?;
        let res = config
            .reconciler
            .reconcile_plan(plan, tokio_util::sync::CancellationToken::new())
            .await;
        if let Some(e) = cfg_err {
            return Err(e);
        }
        res.map_err(inv)
    }
    async fn refresh_project(
        &self,
        runtime: &RuntimeRegistry,
        key: ScopeKey,
        all_roots: &[PathBuf],
        explicit: bool,
    ) -> Result<bool, CoreError> {
        let state_arc = self.scope_state(&key);
        let mut guard = state_arc.lock().await;
        let state = &mut *guard;
        let snap = match &self.permissions {
            Some(p) => p.refresh_global().await,
            None => self.permissions_snapshot(),
        }
        .map_err(inv_err)?;
        let trust = runtime_roots_trust(&snap, all_roots);
        if trust.has_blocked {
            if let Some(p) = &self.permissions
                && let Some(active) = &state.policy
            {
                let preset = active.preset.clone();
                p.update_scope(&key, &mut state.policy, snap, all_roots, preset)
                    .await
                    .map_err(inv_err)?;
            }
            runtime.drop_scope(&key);
            *state = ProjectSources::default();
            return Err(CoreError::Invalid(
                "project trust is set to none in permissions.toml; run `hya trust <path> limited|all` to allow opening".into(),
            ));
        }
        let skill_roots = trust.trusted_all_roots;
        let prev_overlay = runtime.scope_overlay(&key);
        if state.skill_roots.iter().any(|r| !skill_roots.contains(r)) {
            runtime.drop_scope(&key);
        }
        let roots = if matches!(key, ScopeKey::Project(_)) {
            skill_roots.as_slice()
        } else {
            &[]
        };
        let base_err = if !roots.is_empty() && self.installed.base_catalogs().revision == 0 {
            self.installed.refresh_if_changed(runtime).await.err()
        } else {
            None
        };
        let base = self.installed.base_catalogs();
        let base_err = match (base.revision, base_err) {
            (0, Some(e)) if !roots.is_empty() => return Err(e),
            (_, e) => e,
        };
        let bundles_enabled = !self.installed.builtin_selection().is_bare();
        let input_gen = self.changes.generation();
        let scan = explicit
            || state.bundle_inputs.is_none()
            || state.roots != roots
            || input_gen.is_none()
            || state.bundle_input_generation != input_gen;
        let cached_bundles = if !bundles_enabled {
            Some([0; 32])
        } else if scan {
            None
        } else {
            state.bundle_inputs
        };
        let inputs = if roots.is_empty() {
            let mut h = sha2::Sha256::new();
            h.update(base.revision.to_le_bytes());
            ScopeInputs {
                fingerprint: h.finalize().into(),
                bundle_inputs: [0; 32],
                permission_preset: self.permissions.as_ref().and_then(|p| p.preset.clone()),
                plugins: BTreeMap::new(),
                inline: BTreeMap::new(),
            }
        } else {
            ScopeInputs::scan(
                &base,
                roots.to_vec(),
                self.plugins.enabled(),
                self.installed.config_file().to_path_buf(),
                cached_bundles,
                snap.clone(),
            )
            .await?
        };
        if let Some(p) = &self.permissions {
            p.update_scope(
                &key,
                &mut state.policy,
                snap,
                all_roots,
                inputs.permission_preset,
            )
            .await
            .map_err(inv_err)?;
        }
        let skill_roots_changed = state.skill_roots != skill_roots;
        state.bundle_inputs = Some(inputs.bundle_inputs);
        state.bundle_input_generation = input_gen;
        if !explicit
            && !skill_roots_changed
            && state.attempted == Some(inputs.fingerprint)
            && runtime.scope_overlay(&key).is_some()
        {
            return Ok(false);
        }
        let fp_changed = state.attempted != Some(inputs.fingerprint);
        let cfg_changed = state.inline != inputs.inline;
        state.attempted = Some(inputs.fingerprint);
        state.inline = inputs.inline;
        let mut changed = skill_roots_changed
            || runtime.scope_overlay(&key).is_none()
            || state.base_revision != base.revision
            || state.roots != roots
            || (roots.is_empty() && fp_changed);
        let retained_plugins = prev_overlay.map_or_else(Vec::new, |o| o.plugin_sources.clone());
        let (plugin_sources, plugin_errors, plugins_changed) =
            crate::plugin::child_io::io_tasks::scope(
                self.installed.io_tasks(),
                state.plugins.refresh(
                    roots,
                    &self.plugins,
                    inputs.plugins,
                    &retained_plugins,
                    explicit,
                ),
            )
            .await;
        let mut errors: Vec<_> = plugin_errors
            .into_iter()
            .map(|e| (key.to_string(), e))
            .collect();
        let base_start = errors.len();
        if let Some(e) = base_err {
            match e {
                CoreError::BundleRefresh(f) => errors.extend(f),
                CoreError::BundleRuntime { bundle_id, source } => {
                    errors.push((bundle_id, source.to_string()))
                }
                other => errors.push((key.to_string(), other.to_string())),
            }
        }
        let base_end = errors.len();
        changed |= plugins_changed;
        let dirs = if !bundles_enabled {
            Vec::new()
        } else if scan {
            project_bundle_dirs(roots, &state.bundles, &mut errors)
        } else {
            roots
                .iter()
                .flat_map(|r| {
                    let d = root_bundles_dir(r);
                    state
                        .bundles
                        .keys()
                        .filter(move |p| p.starts_with(&d))
                        .cloned()
                })
                .collect()
        };
        let present: BTreeSet<_> = dirs.iter().cloned().collect();
        state.bundles.retain(|d, r| {
            let keep = present.contains(d);
            changed |= !keep && r.published.is_some();
            keep
        });
        let mut ids = BTreeSet::new();
        let mut namespaces = BTreeSet::new();
        for dir in &dirs {
            let rec = state.bundles.entry(dir.clone()).or_default();
            let identity = if scan && bundle_manifests_are_local(dir) {
                crate::bundle::prepare::read_bundle_identity(dir).ok()
            } else {
                rec.published.as_ref().map(|p| {
                    let b = p.catalog.bundle();
                    (b.identity().id.clone(), b.namespace().to_string())
                })
            };
            let declared = identity.as_ref().map(|(i, n)| (i.as_str(), n.as_str()));
            let retained = rec.published.as_ref().map(|p| {
                let b = p.catalog.bundle();
                (b.identity().id.as_str(), b.namespace())
            });
            let source_id = declared
                .or(retained)
                .map_or_else(|| dir.display().to_string(), |(i, _)| i.to_string());
            if let Some((i, ns)) = declared.or(retained)
                && (ids.contains(i) || namespaces.contains(ns))
            {
                changed |= rec.published.take().is_some();
                *rec = BundleRecord::default();
                continue;
            }
            let enabled = rec
                .published
                .as_ref()
                .map(|p| self.project_enabled(&base.profile_overrides, &p.catalog));
            let enabled_changed = rec.enabled != enabled;
            rec.enabled = enabled;
            if enabled == Some(false)
                && let Some(p) = &mut rec.published
                && p.enabled
            {
                p.enabled = false;
                p.sources.clear();
                changed = true;
            }
            let digest = scan.then(|| bundle_input_digest(dir));
            let attempted = digest
                .as_ref()
                .map_or(rec.attempted, |d| d.as_ref().ok().copied());
            let need_prep = cfg_changed
                || enabled_changed
                || (scan && (rec.attempted != attempted || rec.attempted.is_none()))
                || (explicit && rec.error.is_some());
            if need_prep {
                rec.attempted = attempted;
                let res = match digest {
                    Some(Err(e)) => Err(e),
                    _ => {
                        self.prepare_bundle(dir, &base.profile_overrides, &state.inline)
                            .await
                    }
                };
                match res {
                    Ok(b) => {
                        rec.enabled = Some(b.enabled);
                        changed = true;
                        rec.published = Some(b);
                        rec.error = None;
                    }
                    Err(e) => rec.error = Some(e.to_string()),
                }
            }
            if let Some(e) = &rec.error
                && !base.profile_overrides.disabled.contains(&source_id)
            {
                errors.push((source_id, format!("project bundle {}: {e}", dir.display())));
            }
            if let Some(p) = &rec.published
                && p.enabled
            {
                let b = p.catalog.bundle();
                ids.insert(b.identity().id.clone());
                namespaces.insert(b.namespace().to_string());
            }
        }
        if !changed {
            errors.extend(state.unsatisfied.iter().cloned());
        }
        state.diagnostics = errors[..base_start]
            .iter()
            .chain(&errors[base_end..])
            .map(|(_, m)| m.clone())
            .collect();
        if !changed {
            return if errors.is_empty() {
                Ok(false)
            } else {
                Err(CoreError::BundleRefresh(errors))
            };
        }
        let has_proj = !roots.is_empty()
            && dirs.iter().any(|d| {
                state.bundles[d]
                    .published
                    .as_ref()
                    .is_some_and(|b| b.enabled)
            });
        let (catalog, bundle_sources, project_bundle_dirs, sources) = if !has_proj {
            state.unsatisfied.clear();
            (
                runtime.base_catalog(),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
            )
        } else {
            let proj_iter = dirs.iter().filter_map(|d| {
                state.bundles[d]
                    .published
                    .as_ref()
                    .map(|b| (&b.catalog, b.enabled))
            });
            let (bundles, proj_cats, unsat) = compose_scope_catalog(
                proj_iter,
                base.installed.iter().map(Arc::as_ref),
                self.installed.profile(),
                &base.profile_overrides,
                self.installed.builtin_selection(),
            )?;
            state
                .diagnostics
                .extend(unsat.iter().map(|(_, m)| m.clone()));
            errors.extend(unsat.iter().cloned());
            state.unsatisfied = unsat;
            let ids: BTreeSet<_> = bundles
                .bundles()
                .iter()
                .map(|b| b.identity().id.clone())
                .collect();
            let mut pb_dirs = BTreeMap::new();
            let mut srcs = BTreeMap::new();
            for dir in &dirs {
                let Some(p) = state.bundles[dir].published.as_ref() else {
                    continue;
                };
                if !proj_cats.iter().any(|c| std::ptr::eq(*c, &p.catalog)) {
                    continue;
                }
                pb_dirs.insert(p.catalog.bundle().identity().id.clone(), dir.clone());
                srcs.extend(p.sources.clone());
            }
            let mut b_srcs: Vec<_> = srcs.values().map(|c| c.source.clone()).collect();
            b_srcs.extend(runtime.published_bundle_sources().into_iter().filter(|s| {
                !s.is_stateful()
                    && ids.contains(s.id().configured_id())
                    && !pb_dirs.contains_key(s.id().configured_id())
            }));
            let cat = Arc::new(
                crate::engine::AgentCatalog::new(Arc::new(bundles)).map_err(CoreError::bundle)?,
            );
            (cat, b_srcs, pb_dirs, srcs)
        };
        let overlay = ScopeOverlay {
            catalog,
            bundle_sources,
            plugin_sources,
            bundle_models: BTreeMap::new(),
            bundle_efforts: BTreeMap::new(),
            project_bundle_dirs,
            fingerprint: inputs.fingerprint,
            trusted_skill_roots: Some(skill_roots.clone()),
            permission: state.policy.as_ref().map(|p| p.plane.clone()),
        };
        if !has_proj {
            runtime.publish_scope_inheriting_base(key.clone(), overlay)
        } else {
            runtime.publish_scope(key.clone(), overlay)
        }
        .map_err(CoreError::runtime_refresh)?;
        self.installed
            .source_cache()
            .commit_scope(key, sources, &runtime.scope_keys());
        state.base_revision = base.revision;
        state.roots = roots.to_vec();
        state.skill_roots = skill_roots;
        if errors.is_empty() {
            Ok(true)
        } else {
            Err(CoreError::BundleRefresh(errors))
        }
    }
    async fn refresh_catalog_scope(
        &self,
        runtime: &RuntimeRegistry,
        scope: &CatalogScope,
        explicit: bool,
    ) -> Result<bool, CoreError> {
        self.collect(runtime);
        if scope.roots().iter().all(|r| r.as_os_str().is_empty()) {
            if let Some(p) = &self.permissions {
                p.refresh_global().await.map_err(inv_err)?;
            }
            return Ok(false);
        }
        let key = scope.key();
        match self
            .refresh_project(runtime, key.clone(), scope.roots(), explicit)
            .await
        {
            Err(e) if runtime.scope_overlay(&key).is_none() => match e {
                CoreError::Invalid(_) => Err(e),
                other => Err(CoreError::Invalid(format!(
                    "cannot bind catalog scope {key}: {other}"
                ))),
            },
            res => res,
        }
    }
    // An evaluated project must never supply or shadow the offline-run
    // package. Check before composing sources, which can spawn a process.
    fn project_enabled(
        &self,
        overrides: &BundleProfileOverrides,
        catalog: &PreparedCatalog,
    ) -> bool {
        catalog.bundle().identity().id != super::oneshot::BUNDLE
            && overrides.allows_bundle(self.installed.profile(), catalog.bundle())
    }

    async fn prepare_bundle(
        &self,
        dir: &Path,
        overrides: &BundleProfileOverrides,
        inline: &BTreeMap<String, toml::Table>,
    ) -> Result<PublishedBundle, CoreError> {
        let catalog =
            prepare_project_bundle_dir(dir).map_err(|e| CoreError::Invalid(e.to_string()))?;
        let id = catalog.bundle().identity().id.clone();
        let enabled = self.project_enabled(overrides, &catalog);
        let mut published = PublishedBundle {
            enabled,
            catalog,
            sources: BTreeMap::new(),
        };
        if !enabled {
            return Ok(published);
        }
        let resolver = BundleConfigResolver::new(
            self.installed.config_file().to_path_buf(),
            BTreeMap::from([(id, dir.to_path_buf())]),
        )
        .with_inline(inline);
        published.sources = crate::plugin::child_io::io_tasks::scope(
            self.installed.io_tasks(),
            compose(
                &[&published.catalog],
                &[],
                &BTreeSet::new(),
                &resolver,
                self.installed.source_cache(),
                self.installed.host_reads(),
                self.installed.host_runtime(),
            ),
        )
        .await?
        .sources;
        Ok(published)
    }
}

impl ScopeInputs {
    async fn scan(
        base: &BaseCatalogs,
        roots: Vec<PathBuf>,
        plugins_enabled: bool,
        config_file: PathBuf,
        cached_bundles: Option<[u8; 32]>,
        permissions: Arc<PermissionsFile>,
    ) -> Result<Self, CoreError> {
        let rev = base.revision;
        tokio::task::spawn_blocking(move || {
            let mut ph = sha2::Sha256::new();
            ph.update(b"hya-project-plugins-v1\0");
            let report =
                crate::app::config::load_existing_layers(&config_file, &roots).map_err(inv_err)?;
            report
                .validate_project_permission_preset(&permissions)
                .map_err(inv_err)?;
            let inline = report.settings.file.bundles.inline;
            let permission_preset = report.settings.file.permission_preset;
            let plugins = if plugins_enabled {
                report.settings.file.plugins
            } else {
                BTreeMap::new()
            };
            if plugins_enabled {
                for (id, e) in &plugins {
                    ph.update(id.as_bytes());
                    ph.update([
                        e.enabled.map(u8::from).unwrap_or(2),
                        u8::from(e.declares_process()),
                    ]);
                    ph.update(
                        serde_json::to_vec(&e.config)
                            .map_err(|e| CoreError::Invalid(e.to_string()))?,
                    );
                    ph.update(b"\0");
                }
                for r in &roots {
                    ph.update(b"root\0");
                    ph.update(r.as_os_str().as_encoded_bytes());
                    crate::app::plugins::project_plugins_digest(r, &mut ph);
                }
            }
            let p_dig: [u8; 32] = ph.finalize().into();
            let mut h = sha2::Sha256::new();
            h.update(b"hya-project-scope-v1\0");
            h.update(rev.to_le_bytes());
            let bundle_inputs = cached_bundles.unwrap_or_else(|| {
                let mut d = sha2::Sha256::new();
                project_roots_digest(&roots, &mut d);
                d.finalize().into()
            });
            h.update(bundle_inputs);
            h.update(p_dig);
            h.update(serde_json::to_vec(&inline).map_err(|e| CoreError::Invalid(e.to_string()))?);
            Ok(Self {
                fingerprint: h.finalize().into(),
                bundle_inputs,
                permission_preset,
                plugins,
                inline,
            })
        })
        .await
        .map_err(|e| CoreError::Invalid(format!("scan Project roots: {e}")))?
    }
}

fn claim_bundle(
    id: &str,
    ns: &str,
    disabled: &BTreeSet<String>,
    ids: &mut BTreeSet<String>,
    nss: &mut BTreeSet<String>,
) -> bool {
    if disabled.contains(id) {
        return true;
    }
    if ids.contains(id) || nss.contains(ns) {
        return false;
    }
    ids.insert(id.into());
    nss.insert(ns.into());
    true
}

fn compose_scope_catalog<'a>(
    project: impl Iterator<Item = (&'a PreparedCatalog, bool)>,
    installed: impl Iterator<Item = &'a PreparedCatalog>,
    profile: &str,
    overrides: &BundleProfileOverrides,
    selection: &BuiltinBundleSelection,
) -> Result<(BundleCatalog, Vec<&'a PreparedCatalog>, Unsatisfied), CoreError> {
    let (installed, off) = partition_catalog_selection(installed, selection, profile, overrides);
    let mut blocked = PrerequisiteFailures::default();
    let req = |c: &'a PreparedCatalog| bundle_requirements(c.bundle());
    blocked.add_disabled(off, req);
    let (installed, _) = retain_satisfied(installed, &mut blocked);
    let (project, off): (Vec<_>, Vec<_>) = project
        .filter(|_| !selection.is_bare())
        .partition(|(_, enabled)| *enabled);
    blocked.add_disabled(off.into_iter().map(|(c, _)| c), req);
    let (mut ids, mut nss) = (BTreeSet::new(), BTreeSet::new());
    let mut claim = |c: &&PreparedCatalog| {
        let b = c.bundle();
        let id = &b.identity().id;
        claim_bundle(id, b.namespace(), &overrides.disabled, &mut ids, &mut nss)
    };
    let proj: Vec<_> = project
        .into_iter()
        .map(|(c, _)| c)
        .filter(&mut claim)
        .collect();
    let inst = installed.into_iter().filter(&mut claim);
    let (cats, unsat) = retain_satisfied(proj.iter().copied().chain(inst).collect(), &mut blocked);
    let proj_cats = cats
        .iter()
        .copied()
        .filter(|c| proj.iter().any(|p| std::ptr::eq(*p, *c)))
        .collect();
    Ok((
        BundleCatalog::from_verified_catalogs(&cats).map_err(CoreError::bundle)?,
        proj_cats,
        unsat,
    ))
}

fn project_bundle_dirs(
    roots: &[PathBuf],
    retained: &BTreeMap<PathBuf, BundleRecord>,
    errors: &mut Vec<(String, String)>,
) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for root in roots {
        let directory = root_bundles_dir(root);
        let paths = contained_bundle_root(root).and_then(|c| match c {
            None => Ok(Vec::new()),
            Some(c) => std::fs::read_dir(c)?
                .filter_map(|e| match e {
                    Ok(e) => match e.file_type() {
                        Ok(t) if t.is_dir() => Some(Ok(e.path())),
                        Ok(_) => None,
                        Err(e) => Some(Err(e)),
                    },
                    Err(e) => Some(Err(e)),
                })
                .collect::<Result<Vec<_>, _>>(),
        });
        match paths {
            Ok(mut p) => {
                p.sort_unstable();
                dirs.extend(p);
            }
            Err(e) => {
                errors.push((
                    directory.display().to_string(),
                    format!("read {}: {e}", directory.display()),
                ));
                dirs.extend(
                    retained
                        .keys()
                        .filter(|d| d.starts_with(&directory))
                        .cloned(),
                );
            }
        }
    }
    dirs
}

fn bundle_input_digest(dir: &Path) -> Result<[u8; 32], CoreError> {
    let mut h = sha2::Sha256::new();
    h.update(
        directory_digest(dir)
            .map_err(|e| CoreError::Invalid(e.to_string()))?
            .to_le_bytes(),
    );
    match std::fs::read(dir.join(crate::app::bundle_config::BUNDLE_CONFIG_FILE_NAME)) {
        Ok(b) => h.update(b),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(CoreError::Invalid(e.to_string())),
    }
    Ok(h.finalize().into())
}

fn read_plugin_config(path: &Path) -> Result<Option<String>, CoreError> {
    let report = crate::app::config::load_existing_layers(path, &[])
        .map_err(|e| CoreError::Invalid(format!("load plugin config: {e:#}")))?;
    toml::to_string(&report.table)
        .map(Some)
        .map_err(|e| CoreError::Invalid(format!("serialize plugin config: {e}")))
}

fn inv_err(e: anyhow::Error) -> CoreError {
    CoreError::Invalid(format!("{e:#}"))
}

impl RuntimeCatalogRefresh for ProjectScopeRefresh {
    fn input_generation(&self) -> Option<u64> {
        self.changes.generation()
    }
    fn invalidate_inputs(&self) {
        self.changes.invalidate();
    }
    fn detach_scope(&self, key: &ScopeKey) -> Option<Box<dyn Send>> {
        let r = lock_unpoison(&self.scopes).remove(key);
        lock_unpoison(&self.watched_scopes).remove(key);
        let s = self.installed.source_cache().detach_scope(key);
        (r.is_some() || !s.is_empty()).then(|| Box::new((r, s)) as Box<dyn Send>)
    }
    fn watch_scope(&self, runtime: &RuntimeRegistry, scope: &CatalogScope, workdir: &Path) {
        let trusted = self
            .permissions_snapshot()
            .map(|s| runtime_roots_trust(&s, scope.roots()).trusted_all_roots)
            .unwrap_or_default();
        let skills =
            if crate::engine::catalog_scope::trusted_workdir(workdir, scope.roots(), &trusted) {
                crate::engine::skill_catalog::skill_dirs_for(workdir, &trusted)
            } else if let Some(r) = trusted.first() {
                crate::engine::skill_catalog::skill_dirs_for(r, &trusted)
            } else {
                crate::engine::skill_catalog::skill_dirs(&[])
            };
        let mut paths: Vec<_> = skills.into_iter().map(|p| (p, WatchPath::Tree)).collect();
        for root in scope.project_roots().iter().filter(|r| trusted.contains(r)) {
            paths.extend([
                (root_bundles_dir(root), WatchPath::Tree),
                (
                    crate::app::plugins::root_plugins_dir(root),
                    WatchPath::PluginTree,
                ),
                (root.join(".hya/config.toml"), WatchPath::File),
                (root.join(".hya/config.local.toml"), WatchPath::File),
            ]);
        }
        let mut desired = Vec::with_capacity(paths.len());
        for path in paths {
            if !desired.contains(&path) {
                desired.push(path);
            }
        }
        let (live, key) = (runtime.scope_keys(), scope.key());
        let mut watched = lock_unpoison(&self.watched_scopes);
        let before = watched.len();
        watched.retain(|k, _| live.contains(k) || *k == key);
        let changed = watched.get(&key) != Some(&desired);
        // Re-resolve FSEvents destinations after a watched link is replaced.
        #[cfg(target_os = "macos")]
        let changed = self.changes.generation().is_some_and(|generation| {
            self.watch_generation
                .swap(generation, std::sync::atomic::Ordering::Relaxed)
                != generation
        }) || changed;
        if changed {
            watched.insert(key, desired);
        }
        if changed || watched.len() != before {
            self.changes.set_paths(
                self.global_paths()
                    .into_iter()
                    .chain(watched.values().flatten().cloned()),
            );
        }
    }
    fn enforces_project_trust(&self) -> bool {
        true
    }
    fn validate_scope_trust(&self, workdir: &Path, roots: &[PathBuf]) -> Result<(), CoreError> {
        ProjectScopeRefresh::validate_scope_trust(self, workdir, roots)
    }
    fn validate_additional_root_trust(&self, root: &Path) -> Result<(), CoreError> {
        crate::app::config::preflight_trust_at(self.installed.config_file(), root, None)
            .map_err(|e| CoreError::ProjectUntrusted(e.to_string()))
    }
    fn refresh_if_changed<'a>(
        &'a self,
        r: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(self.refresh_global(r, false))
    }
    fn refresh_explicit<'a>(
        &'a self,
        r: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(self.refresh_global(r, true))
    }
    fn refresh_scope<'a>(
        &'a self,
        r: &'a RuntimeRegistry,
        s: &'a CatalogScope,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(self.refresh_catalog_scope(r, s, false))
    }
    fn refresh_scope_explicit<'a>(
        &'a self,
        r: &'a RuntimeRegistry,
        s: &'a CatalogScope,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(self.refresh_catalog_scope(r, s, true))
    }
    fn diagnostics<'a>(&'a self, scope: &'a CatalogScope) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut lines = self.installed.diagnostics();
            if let Some(e) = self.permissions.as_ref().and_then(|p| p.load_error()) {
                lines.push(format!(
                    "permissions.toml invalid; enforcing last valid policy: {e}"
                ));
            }
            if matches!(scope, CatalogScope::Project { .. }) {
                lines.extend(
                    self.scope_state(&scope.key())
                        .lock()
                        .await
                        .diagnostics
                        .iter()
                        .cloned(),
                );
            }
            lines
        })
    }
}

#[test]
fn unchanged_scope_watches_preserve_input_generation() -> anyhow::Result<()> {
    use crate::engine::AgentCatalog;
    use crate::tool::ToolRegistry;
    // Watch a fresh scope without generating filesystem events during setup.
    // FSEvents can deliver a fixture's earlier mkdir/config writes after watch().
    let dir = &std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let runtime = RuntimeRegistry::new(
        ToolRegistry::default(),
        Arc::new(AgentCatalog::new(Arc::new(BundleCatalog::default()))?),
    );
    let refresh = ProjectScopeRefresh::new(Arc::new(
        InstalledBundleRefresh::new(crate::app::InstalledSource::default())
            .with_config_file(dir.join("config.toml")),
    ));
    for scope in [
        CatalogScope::Global,
        CatalogScope::Directory(dir.to_owned()),
    ] {
        refresh.watch_scope(&runtime, &scope, dir);
        let generation = refresh.input_generation();
        let updates = refresh.path_updates();
        assert!(updates > 0);
        for _ in 0..10 {
            refresh.watch_scope(&runtime, &scope, dir);
            assert_eq!(refresh.path_updates(), updates);
            assert_eq!(refresh.input_generation(), generation);
        }
        // A real invalidation must still be observed. On macOS this re-resolves
        // symlink destinations exactly once, even when the logical paths are unchanged.
        refresh.invalidate_inputs();
        let invalidated = refresh.input_generation();
        assert_ne!(invalidated, generation);
        refresh.watch_scope(&runtime, &scope, dir);
        let expected = updates + u64::from(cfg!(target_os = "macos"));
        assert_eq!(refresh.path_updates(), expected);
        refresh.watch_scope(&runtime, &scope, dir);
        assert_eq!(refresh.path_updates(), expected);
        assert_eq!(refresh.input_generation(), invalidated);
    }
    Ok(())
}
