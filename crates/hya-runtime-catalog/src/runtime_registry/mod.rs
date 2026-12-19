use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, Weak,
    atomic::{AtomicU64, Ordering},
};

use arc_swap::ArcSwap;

use crate::bundle::{
    BundleCatalog, BundleCatalogEntry, BundleError as BE, ExportKind, PreparedResource,
    PreparedRuntimeKind, ResourceView,
};
use crate::provider::ReasoningEffort;
use crate::tool::{
    DuplicateName, NamedTool, PermissionPlane, PostWriteNormalizer, PostWritePlane, ResolvedTool,
    SkillCatalogEntry, SkillCatalogOrigin, SkillDiscovery, SkillPlane, Tool, ToolCtx, ToolError,
    ToolNamespace, ToolPermission, ToolRegistry, ToolRegistrySnapshot, ToolResultPolicy,
    ToolViewFlags, ToolViewInject,
    effects::EffectSelector,
    handle::{
        DynamicUriHandler, SchemeBinding, SchemeDispatch, SchemeHandler, SchemeReadTool,
        SchemeRegistry, SchemeWriteTool, UriSchemaPlane,
    },
    host_runtime::{
        BinaryDriverReport, BinaryDriverRequest, DriverReport, DriverRequest, HostError,
        NativeDriver,
    },
    rewrite::Rewriter,
};
use crate::{
    agent_catalog::{AgentCatalog, AgentDefinition, AgentOrigin},
    bundle_apis::{BundleApiProvider, PublishedBundleApis, SourceApi, SourceApis},
    catalog_scope::{CatalogScope, ScopeCache, ScopeKey, ScopePin},
    hooks::{HookChain, HookEntry, NativeHook},
    permission_mode::{PublishedPermissionMode, RuntimePermissionMode},
};
use futures::future::BoxFuture;
use hya_domain::domain::{ConfigGeneration, ModelRef, SessionId, ToolName, ToolSchema};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::watch;

mod bus_binding;
mod directory;
use RuntimeRefreshError as RRE;
use directory::SnapshotDirectory;

type RefRes<T> = Result<T, RuntimeRefreshError>;
type BRes<T> = Result<T, BE>;
type SMap = BTreeMap<String, String>;
type CMap = BTreeMap<String, Cand>;
type SharedSkillDiscover = Arc<dyn Fn(Option<&Path>, &[PathBuf]) -> SkillDiscovery + Send + Sync>;
type ConfigureTools = Arc<dyn Fn(&ToolRegistry) -> RefRes<()> + Send + Sync>;
type ModelCfg = Arc<AgentModelConfiguration>;
type SelectedEntry = Arc<(AgentResourcePolicy, [CMap; 3], [BTreeSet<String>; 3])>;
struct SessionEntry {
    sources: Vec<RuntimeSource>,
    composed: Option<(ConfigGeneration, ScopeKey, Arc<RuntimeSnapshot>)>,
    lease: Option<Arc<()>>,
}

impl SessionEntry {
    fn new(sources: Vec<RuntimeSource>, lease: Option<Arc<()>>) -> Option<Self> {
        (!sources.is_empty()).then_some(Self {
            sources,
            composed: None,
            lease,
        })
    }
}

/// Owns only this registration. Closing an old stream cannot detach a newer
/// editor, and a client that keeps a stream open cannot keep the engine alive.
#[must_use]
pub struct SessionSourceLease {
    registry: Weak<RuntimeRegistry>,
    session: SessionId,
    token: Arc<()>,
}

impl Drop for SessionSourceLease {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.replace_session_sources(self.session, None, Some(&self.token));
        }
    }
}

const KIND: [&str; 3] = ["tool", "skill", "mcp"];

macro_rules! setters {
    ($($fn:ident($f:ident: $t:ty)),* $(,)?) => {
        $(pub fn $fn(mut self, v: $t) -> Self { self.$f = v; self })*
    };
}
macro_rules! getters {
    ($($v:vis $n:ident -> &$r:ty : $($f:ident).+;)*) => {
        $($v fn $n(&self) -> &$r { &self.$($f).+ })*
    };
    (val $($v:vis $n:ident -> $r:ty : $($f:ident).+;)*) => {
        $($v fn $n(&self) -> $r { self.$($f).+ })*
    };
    (deref $($v:vis $n:ident -> Option<&$r:ty> : $($f:ident).+;)*) => {
        $($v fn $n(&self) -> Option<&$r> { self.$($f).+.as_deref() })*
    };
}
macro_rules! enc {
    ($e:ident; $($t:literal => $m:ident($($a:expr),*)),* $(,)?) => {
        $($e.tag($t); $e.$m($($a),*);)*
    };
}

pub use crate::agent_catalog::AgentModelConfiguration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeEffectiveManifest {
    pub generation: ConfigGeneration,
    pub sources: BTreeMap<RuntimeSourceId, RuntimeSourceManifest>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeEffectiveSchemes {
    pub generation: ConfigGeneration,
    pub schemes: BTreeMap<String, SchemeBinding>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RuntimeSourceKind {
    Bundle,
    Mcp,
    Plugin,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RuntimeSourceId {
    kind: RuntimeSourceKind,
    configured_id: String,
}
#[derive(Clone)]
pub struct RuntimeSourceExport {
    declared_id: String,
    canonical_name: String,
    aliases: Vec<String>,
    tool: Arc<dyn Tool>,
    permission: ToolPermission,
    effects: Option<EffectSelector>,
    code_only: bool,
    namespace: Option<Arc<ToolNamespace>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleCommandTemplate {
    pub name: String,
    pub description: String,
    pub template: String,
    pub hints: Vec<String>,
    pub subtask: Option<bool>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceSchema {
    pub scheme: String,
    pub canonical_tool: String,
    pub writable: bool,
}
#[derive(Clone, PartialEq, Eq)]
pub struct RuntimeSourceSkill {
    stable_id: String,
    local_id: String,
    aliases: Vec<String>,
    digest: String,
    content: String,
    entry: SkillCatalogEntry,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeSourceManifest {
    pub id: RuntimeSourceId,
    pub declaration_digest: [u8; 32],
    pub exports: Vec<String>,
    pub skills: Vec<String>,
    pub skill_entries: Vec<SkillCatalogEntry>,
    pub resources: Arc<BTreeMap<String, Value>>,
}
#[derive(Clone)]
pub struct RuntimeSource {
    id: RuntimeSourceId,
    project_plugin: bool,
    declaration_digest: [u8; 32],
    owner: Arc<dyn RuntimeSourceOwner>,
    exports: Vec<RuntimeSourceExport>,
    skills: Vec<RuntimeSourceSkill>,
    resources: Arc<BTreeMap<String, Value>>,
    schemas: Vec<SourceSchema>,
    hooks: Arc<[HookEntry]>,
    native_hooks: Arc<[HookEntry]>,
    // A source and all its clones share one immutable validation result.
    offers: Result<Arc<[crate::hya_bus::Offer]>, &'static str>,
    bus_instance: u64,
    rewriters: Vec<Arc<dyn Rewriter>>,
    normalizers: Vec<Arc<dyn PostWriteNormalizer>>,
    uri_handlers: Vec<(String, Arc<dyn DynamicUriHandler>)>,
    stateful: bool,
    commands: Vec<BundleCommandTemplate>,
    apis: Option<Arc<SourceApis>>,
    permission_modes: Vec<RuntimePermissionMode>,
}
#[derive(Clone)]
pub struct ScopeOverlay {
    pub catalog: Arc<AgentCatalog>,
    pub bundle_sources: Vec<RuntimeSource>,
    pub plugin_sources: Vec<RuntimeSource>,
    pub bundle_models: BTreeMap<String, BTreeMap<String, ModelRef>>,
    pub bundle_efforts: BTreeMap<String, BTreeMap<String, crate::provider::ReasoningEffort>>,
    pub project_bundle_dirs: BTreeMap<String, PathBuf>,
    pub fingerprint: [u8; 32],
    pub trusted_skill_roots: Option<Vec<PathBuf>>,
    pub permission: Option<crate::tool::PermissionPlane>,
}
impl ScopeOverlay {
    pub fn new(catalog: Arc<AgentCatalog>) -> Self {
        Self {
            catalog,
            bundle_sources: Vec::new(),
            plugin_sources: Vec::new(),
            bundle_models: BTreeMap::new(),
            bundle_efforts: BTreeMap::new(),
            project_bundle_dirs: BTreeMap::new(),
            fingerprint: [0; 32],
            trusted_skill_roots: None,
            permission: None,
        }
    }
}
pub struct RuntimeCandidate {
    catalog: Arc<AgentCatalog>,
    discover_skills: Option<SharedSkillDiscover>,
    configure_tools: Option<ConfigureTools>,
    tools: ToolRegistry,
    skills: BTreeMap<PathBuf, Arc<Vec<SkillCatalogEntry>>>,
    sources: BTreeMap<RuntimeSourceId, RuntimeSource>,
    masks: SMap,
    schemes: BTreeMap<String, SchemeBinding>,
}
#[derive(Clone)]
/// Immutable base catalog. Only the registry may derive and publish a new generation.
pub struct RuntimeSnapshot {
    generation: ConfigGeneration,
    catalog: Arc<AgentCatalog>,
    base_tools: ToolRegistrySnapshot,
    basic_tools: ToolRegistrySnapshot,
    configure_tools: Option<ConfigureTools>,
    source_tools: ToolRegistrySnapshot,
    tools: ToolRegistrySnapshot,
    skills: BTreeMap<PathBuf, Arc<Vec<SkillCatalogEntry>>>,
    sources: BTreeMap<RuntimeSourceId, RuntimeSource>,
    global_plugin_hooks: Option<Arc<HookChain>>,
    directory: Arc<SnapshotDirectory>,
    masks: Arc<SMap>,
    schemes: Arc<BTreeMap<String, SchemeBinding>>,
    rewriters: Vec<Arc<dyn Rewriter>>,
    post_write: PostWritePlane,
    uri_plane: UriSchemaPlane,
    uri_schemes: Arc<SMap>,
    native_hooks: Option<Arc<HookChain>>,
    stateful_hooks: Option<Arc<HookChain>>,
}

impl RuntimeSnapshot {
    /// Start a catalog from exactly the supplied tools and agents.
    #[must_use]
    pub fn initial(tools: ToolRegistrySnapshot, catalog: Arc<AgentCatalog>) -> Self {
        Self {
            generation: ConfigGeneration::INITIAL,
            catalog,
            base_tools: tools.clone(),
            basic_tools: tools.clone(),
            configure_tools: None,
            source_tools: tools.clone(),
            tools,
            skills: BTreeMap::new(),
            sources: BTreeMap::new(),
            global_plugin_hooks: None,
            directory: Arc::default(),
            masks: Arc::default(),
            schemes: Arc::default(),
            rewriters: Vec::new(),
            post_write: PostWritePlane::default(),
            uri_plane: UriSchemaPlane::default(),
            uri_schemes: Arc::default(),
            native_hooks: None,
            stateful_hooks: None,
        }
    }
    pub fn generation(&self) -> ConfigGeneration {
        self.generation
    }
    pub fn agent_catalog(&self) -> &AgentCatalog {
        &self.catalog
    }
    pub fn bundle_catalog(&self) -> &BundleCatalog {
        self.catalog.bundles()
    }
    pub fn tools(&self) -> &ToolRegistrySnapshot {
        &self.tools
    }
    pub fn published_bundle_apis(&self) -> Vec<PublishedBundleApis> {
        snap_published_apis(self)
    }
    pub fn published_permission_modes(&self) -> Vec<PublishedPermissionMode> {
        snap_permission_modes(self)
    }
    pub fn bundle_commands(&self) -> Vec<BundleCommandTemplate> {
        self.sources
            .values()
            .flat_map(|s| s.commands.iter().cloned())
            .collect()
    }
    #[allow(dead_code)]
    pub fn push_services(&self) -> Vec<Arc<dyn crate::PushService>> {
        self.sources
            .values()
            .flat_map(|s| s.owner.push_services())
            .collect()
    }
    pub fn stateful_hooks(&self) -> Option<Arc<HookChain>> {
        self.stateful_hooks.clone()
    }
}

/// Owns the active base catalog. Scope authorization, per-session overlays and
/// publication ordering always stay with the engine. The publisher has one writer.
/// Implementations must not call back into the registry during validation or publication.
pub trait CatalogPublisher: Send + Sync {
    /// Return the last published snapshot (the same Arc until the next publication).
    fn load(&self) -> Arc<RuntimeSnapshot>;
    /// Reject a candidate before any host preparation is committed.
    fn validate(&self, _candidate: &RuntimeSnapshot) -> Result<(), RuntimeRefreshError> {
        Ok(())
    }
    /// Atomically replace the active snapshot. All fallible work must finish in validate.
    fn publish(&self, snapshot: Arc<RuntimeSnapshot>);
}

impl CatalogPublisher for ArcSwap<RuntimeSnapshot> {
    fn load(&self) -> Arc<RuntimeSnapshot> {
        self.load_full()
    }
    fn publish(&self, snapshot: Arc<RuntimeSnapshot>) {
        self.store(snapshot);
    }
}

/// Reuse a live registry or give an engine its own catalog publisher.
pub trait RuntimeInput {
    fn attach(self) -> Arc<RuntimeRegistry>;
}
impl RuntimeInput for Arc<RuntimeRegistry> {
    fn attach(self) -> Arc<RuntimeRegistry> {
        self
    }
}
impl<C: CatalogPublisher + 'static> RuntimeInput for C {
    fn attach(self) -> Arc<RuntimeRegistry> {
        Arc::new(RuntimeRegistry::with_publisher(self))
    }
}

pub type SnapshotObserver = dyn Fn(&RuntimeRegistry) + Send + Sync;

pub struct RuntimeRegistry {
    publication: Mutex<ConfigGeneration>,
    binding_revision: AtomicU64,
    publisher: Box<dyn CatalogPublisher>,
    publish_observers: Mutex<Vec<Weak<SnapshotObserver>>>,
    plugin_hook_generation: AtomicU64,
    scopes: Mutex<HashMap<ScopeKey, ScopeEntry>>,
    scope_cache: Arc<ScopeCache>,
    agent_model_preferences: watch::Sender<Arc<BTreeMap<String, ModelRef>>>,
    agent_model_configuration: watch::Sender<ModelCfg>,
    agent_effort_configuration: watch::Sender<Arc<BTreeMap<String, ReasoningEffort>>>,
    pure_skills: bool,
    discover_skills: SharedSkillDiscover,
    builtin_skills: Arc<dyn Fn() -> Vec<SkillCatalogEntry> + Send + Sync>,
    session_sources: Mutex<SessionSourceCache>,
    source_owners: Mutex<Vec<Weak<dyn RuntimeSourceOwner>>>,
    known_bundle_tools: ArcSwap<BTreeSet<String>>,
}
#[derive(Default)]
struct SessionSourceCache {
    entries: HashMap<SessionId, SessionEntry>,
    by_scope: HashMap<ScopeKey, BTreeSet<SessionId>>,
}
struct ScopeEntry {
    overlay: Arc<ScopeOverlay>,
    inherits_base_catalog: bool,
    bundles: Arc<ScopedBundles>,
    base_generation: ConfigGeneration,
    snapshot: Option<Arc<RuntimeSnapshot>>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AgentToolPlane {
    Full,
    InternalPublic,
}
#[derive(Clone, Debug)]
pub struct AgentResourcePolicy {
    agent_id: String,
    bundle_id: Option<String>,
    plane: AgentToolPlane,
    resource_view: Arc<ResourceView>,
    advertise: BTreeSet<String>,
    spawn_rights: bool,
    selected_bundle_tool_ids: Arc<Vec<String>>,
    selected_bundle_skill_ids: Arc<Vec<String>>,
    canonical_hook_ids: Arc<[String]>,
    /// Tools the sessions that spawned this agent were refused. See
    /// [`TurnBinding::withheld_tools`].
    inherited_denials: Option<Arc<BTreeSet<String>>>,
}
#[derive(Clone)]
pub struct BoundAgentHook {
    pub dispatcher: HookEntry,
    pub source: Arc<dyn NativeHook>,
    pub hook_ids: Option<Arc<[String]>>,
}
#[derive(PartialEq, Eq)]
pub enum BundleSourceIdentity {
    Runtime([u8; 32]),
    Prepared(String),
}
#[derive(Clone)]
pub struct TurnBinding {
    snapshot: Arc<RuntimeSnapshot>,
    agent_model_preferences: Arc<BTreeMap<String, ModelRef>>,
    agent_model_configuration: ModelCfg,
    session_agent_models: Option<Arc<BTreeMap<String, ModelRef>>>,
    place: Arc<Place>,
}
/// Copied once when an overlay is published. Bindings can keep its bundle
/// settings without retaining the overlay's sources and runtime owners.
struct ScopedBundles {
    dirs: BTreeMap<String, PathBuf>,
    efforts: BTreeMap<String, BTreeMap<String, ReasoningEffort>>,
}
struct Place {
    binding_revision: u64,
    workdir: PathBuf,
    permission: Option<PermissionPlane>,
    trusted_skill_roots: Option<Vec<PathBuf>>,
    scope: CatalogScope,
    bundles: Option<Arc<ScopedBundles>>,
    known_bundle_tools: Arc<BTreeSet<String>>,
    selections: Mutex<BTreeMap<String, SelectedEntry>>,
    scope_pin: Option<ScopePin>,
    skills_suppressed: bool,
}
pub struct CompiledResourceView {
    tools: BTreeMap<String, ResolvedTool>,
    schemas: Vec<ToolSchema>,
    advertise: BTreeSet<String>,
    undeniable: BTreeSet<String>,
    skills: Arc<Vec<SkillCatalogEntry>>,
    skill_facade_selected: bool,
}
#[derive(Clone)]
struct Cand {
    short: String,
    qual: String,
    aliases: Vec<String>,
    local: bool,
    kind: CandKind,
}
#[derive(Clone)]
enum CandKind {
    Local,
    Skill(SkillCatalogEntry),
    Tool(ResolvedTool, ToolViewFlags),
    Mcp(ResolvedTool),
}
#[derive(Clone, Debug, Error)]
pub enum RuntimeRefreshError {
    #[error(transparent)]
    DuplicateTool(#[from] DuplicateName),
    #[error("contributed source names rejected:\n{0}")]
    NamingConflicts(String),
    #[error("contributed source schemas rejected:\n{0}")]
    SchemaConflicts(String),
    #[error("configuration generation exhausted")]
    GenerationExhausted,
    #[error("invalid runtime candidate: {0}")]
    InvalidCandidate(String),
    #[error("catalog scope {scope} did not compose: {source}")]
    ScopeCompose {
        scope: String,
        #[source]
        source: Box<RuntimeRefreshError>,
    },
}

pub use super::source::RuntimeSourceOwner;

impl RuntimeSourceId {
    getters!(val pub kind -> RuntimeSourceKind : kind;);
    getters!(pub configured_id -> &str : configured_id;);
    pub fn new(kind: RuntimeSourceKind, id: impl Into<String>) -> Self {
        Self {
            kind,
            configured_id: id.into(),
        }
    }
    pub fn bundle(id: impl Into<String>) -> Self {
        Self::new(RuntimeSourceKind::Bundle, id)
    }
    pub fn mcp(id: impl Into<String>) -> Self {
        Self::new(RuntimeSourceKind::Mcp, id)
    }
    pub fn plugin(id: impl Into<String>) -> Self {
        Self::new(RuntimeSourceKind::Plugin, id)
    }
}
impl std::fmt::Display for RuntimeSourceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let k = match self.kind {
            RuntimeSourceKind::Bundle => "bundle",
            RuntimeSourceKind::Mcp => "mcp",
            RuntimeSourceKind::Plugin => "plugin",
        };
        write!(f, "{k}:{}", self.configured_id)
    }
}
impl RuntimeSourceExport {
    setters!(
        with_code_only(code_only: bool),
        with_namespace(namespace: Option<Arc<ToolNamespace>>),
        with_effect_selector(effects: Option<EffectSelector>)
    );
    pub fn tool(
        declared_id: impl Into<String>,
        canonical_name: impl Into<String>,
        aliases: Vec<String>,
        tool: Arc<dyn Tool>,
        permission: ToolPermission,
    ) -> Self {
        Self {
            declared_id: declared_id.into(),
            canonical_name: canonical_name.into(),
            aliases,
            tool,
            permission,
            effects: None,
            code_only: false,
            namespace: None,
        }
    }
    fn resolved_tool(&self) -> ResolvedTool {
        ResolvedTool::new(self.tool.clone(), self.permission)
            .with_effect_selector(self.effects.clone())
            .with_code_only(self.code_only)
            .with_namespace(self.namespace.clone())
    }
    fn matches(&self, o: &Self) -> bool {
        let a = (
            &self.declared_id,
            &self.canonical_name,
            &self.aliases,
            self.permission,
            &self.effects,
            self.code_only,
            &self.namespace,
        );
        let b = (
            &o.declared_id,
            &o.canonical_name,
            &o.aliases,
            o.permission,
            &o.effects,
            o.code_only,
            &o.namespace,
        );
        a == b && Arc::ptr_eq(&self.tool, &o.tool)
    }
}
impl RuntimeSourceSkill {
    getters! {
        pub stable_id -> &str : stable_id;
        pub local_id -> &str : local_id;
        pub digest -> &str : digest;
        pub content -> &str : content;
        pub entry -> &SkillCatalogEntry : entry;
    }
    pub fn new(
        stable_id: impl Into<String>,
        local_id: impl Into<String>,
        aliases: Vec<String>,
        digest: impl Into<String>,
        content: impl Into<String>,
        entry: SkillCatalogEntry,
    ) -> Self {
        Self {
            stable_id: stable_id.into(),
            local_id: local_id.into(),
            aliases,
            digest: digest.into(),
            content: content.into(),
            entry,
        }
    }
}
impl RuntimeSource {
    setters!(
        with_bus_instance(bus_instance: u64),
        with_commands(commands: Vec<BundleCommandTemplate>),
        with_stateful(stateful: bool),
        with_skills(skills: Vec<RuntimeSourceSkill>),
        with_schemas(schemas: Vec<SourceSchema>)
    );
    getters!(val pub is_stateful -> bool : stateful;);
    getters!(val pub declaration_digest -> [u8; 32] : declaration_digest;);
    getters! {
        pub id -> &RuntimeSourceId : id;
        pub permission_modes -> &[RuntimePermissionMode] : permission_modes;
    }
    pub fn apis(&self) -> Option<&SourceApis> {
        self.apis.as_deref()
    }
    pub fn new(
        id: RuntimeSourceId,
        declaration_digest: [u8; 32],
        owner: Arc<dyn RuntimeSourceOwner>,
        exports: Vec<RuntimeSourceExport>,
    ) -> Self {
        Self {
            id,
            declaration_digest,
            owner,
            exports,
            project_plugin: false,
            stateful: false,
            skills: Vec::new(),
            resources: Arc::default(),
            schemas: Vec::new(),
            hooks: Arc::default(),
            native_hooks: Arc::default(),
            offers: Ok(Arc::default()),
            bus_instance: 0,
            rewriters: Vec::new(),
            normalizers: Vec::new(),
            uri_handlers: Vec::new(),
            commands: Vec::new(),
            apis: None,
            permission_modes: Vec::new(),
        }
    }
    pub fn with_resources(mut self, resources: BTreeMap<String, Value>) -> Self {
        self.resources = Arc::new(resources);
        self
    }
    pub fn with_hooks(mut self, hook: Arc<dyn NativeHook>) -> Self {
        self.hooks =
            Arc::new([HookEntry::retaining(hook, Arc::clone(&self.owner)).with_live_events()]);
        self
    }
    pub fn with_permission_modes(mut self, mut modes: Vec<RuntimePermissionMode>) -> Self {
        modes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        self.permission_modes = modes;
        self
    }
    pub fn with_apis(
        mut self,
        mut apis: Vec<SourceApi>,
        provider: Arc<dyn BundleApiProvider>,
    ) -> Self {
        apis.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        self.apis = (!apis.is_empty()).then(|| {
            Arc::new(SourceApis {
                apis,
                provider,
                _owner: Some(Arc::clone(&self.owner)),
            })
        });
        self
    }
    pub fn with_native_integrations(
        mut self,
        hooks: Vec<HookEntry>,
        rewriters: Vec<Arc<dyn Rewriter>>,
        normalizers: Vec<Arc<dyn PostWriteNormalizer>>,
        uri_handlers: Vec<(String, Arc<dyn DynamicUriHandler>)>,
    ) -> Self {
        self.native_hooks = hooks
            .into_iter()
            .map(|e| e.retain_owner(Arc::clone(&self.owner)))
            .collect();
        (self.rewriters, self.normalizers, self.uri_handlers) =
            (rewriters, normalizers, uri_handlers);
        self
    }
}

impl RuntimeCandidate {
    pub fn replace_catalog(&mut self, catalog: Arc<AgentCatalog>) {
        self.catalog = catalog;
    }
    pub fn register_tool(&mut self, tool: Arc<dyn Tool>) -> RefRes<()> {
        self.register_tool_with_permission(tool, ToolPermission::Tool)
    }
    pub fn register_tool_with_permission(
        &mut self,
        tool: Arc<dyn Tool>,
        p: ToolPermission,
    ) -> RefRes<()> {
        self.tools.register_with_permission(tool, p)?;
        Ok(())
    }
    pub fn remove_tool(&mut self, name: &str) {
        if self.tools.resolve(name).is_some() {
            self.tools.remove(name);
        }
    }
    pub fn refresh_skills(&mut self, w: &Path) {
        if let Some(d) = &self.discover_skills {
            self.replace_skills(w, d(Some(w), &[]).skills);
        }
    }
    fn from_snapshot(s: &RuntimeSnapshot) -> Self {
        Self {
            catalog: Arc::clone(&s.catalog),
            discover_skills: None,
            configure_tools: s.configure_tools.clone(),
            tools: ToolRegistry::from_snapshot(&s.source_tools),
            skills: s.skills.clone(),
            sources: s.sources.clone(),
            masks: s.masks.as_ref().clone(),
            schemes: s.schemes.as_ref().clone(),
        }
    }
    fn replace_skills(&mut self, w: &Path, skills: Vec<SkillCatalogEntry>) {
        if self.skills.get(w).map_or(&[][..], |s| s.as_slice()) == skills {
            return;
        }
        if skills.is_empty() {
            self.skills.remove(w);
        } else {
            self.skills.insert(w.to_path_buf(), Arc::new(skills));
        }
    }
    pub fn replace_sources_of_kind(
        &mut self,
        kind: RuntimeSourceKind,
        sources: Vec<RuntimeSource>,
    ) -> RefRes<()> {
        if let Some(s) = sources.iter().find(|s| s.id.kind != kind) {
            return Err(inv(format!("source {} not of kind {kind:?}", s.id)));
        }
        let rem: BTreeSet<_> = self
            .sources
            .keys()
            .filter(|id| id.kind == kind)
            .cloned()
            .collect();
        self.remove_sources(&rem);
        self.upsert_sources(sources)
    }
    pub fn remove_sources(&mut self, removed: &BTreeSet<RuntimeSourceId>) {
        for id in removed {
            if let Some(s) = self.sources.remove(id) {
                s.exports.iter().for_each(|e| {
                    self.tools.remove(&e.canonical_name);
                });
            }
        }
        self.masks = self.adjudicate_names(&[]).1;
        self.schemes = self.adjudicate_schemes(&[]).1;
    }
    fn logically_matches(&self, s: &RuntimeSnapshot) -> bool {
        self.catalog.bundles().bundles() == s.catalog.bundles().bundles()
            && self.tools.logically_matches(&s.source_tools)
            && self.skills == s.skills
            && self.sources.len() == s.sources.len()
            && self.sources.iter().all(|(id, a)| {
                s.sources.get(id).is_some_and(|b| {
                    a.declaration_digest == b.declaration_digest
                        && a.bus_instance == b.bus_instance
                        && a.same_bus(b)
                        && a.stateful == b.stateful
                        && a.commands == b.commands
                        && Arc::ptr_eq(&a.owner, &b.owner)
                        && a.resources == b.resources
                        && a.permission_modes == b.permission_modes
                        && a.schemas == b.schemas
                        && a.skills == b.skills
                        && a.hooks.len() == b.hooks.len()
                        && a.hooks
                            .iter()
                            .zip(b.hooks.iter())
                            .all(|(x, y)| Arc::ptr_eq(x.hook(), y.hook()))
                        && match (&a.apis, &b.apis) {
                            (Some(x), Some(y)) => {
                                x.apis == y.apis && Arc::ptr_eq(&x.provider, &y.provider)
                            }
                            (None, None) => true,
                            _ => false,
                        }
                        && a.exports.len() == b.exports.len()
                        && a.exports.iter().zip(&b.exports).all(|(x, y)| x.matches(y))
                })
            })
    }
    fn into_snapshot(
        self,
        generation: ConfigGeneration,
        base_tools: ToolRegistrySnapshot,
    ) -> RefRes<RuntimeSnapshot> {
        let Self {
            catalog,
            tools,
            skills,
            configure_tools,
            sources,
            masks,
            schemes,
            ..
        } = self;
        let (source_tools, same) = (tools.snapshot(), tools.logically_matches(&base_tools));
        let basic = ToolRegistry::from_snapshot(&base_tools);
        let (mut rewriters, mut norms, mut hooks, mut shooks) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut uri_schemes, mut uri_plane) = (BTreeMap::new(), UriSchemaPlane::default());
        for src in sources.values() {
            hooks.extend(src.native_hooks.iter().cloned());
            if src.stateful {
                shooks.extend(src.native_hooks.iter().cloned());
            }
            rewriters.extend(src.rewriters.iter().cloned());
            norms.extend(src.normalizers.iter().cloned());
            for (desc, h) in &src.uri_handlers {
                uri_schemes.insert(h.scheme().to_owned(), desc.clone());
                uri_plane = uri_plane
                    .with_uri_handler(Arc::clone(h))
                    .map_err(|e| inv(e.to_string()))?;
            }
        }
        let apply = |reg: &ToolRegistry| -> RefRes<()> {
            for src in sources.values() {
                src.owner.register_native_tools(reg).map_err(inv)?;
            }
            if let Some(cfg) = &configure_tools {
                cfg(reg)?;
            }
            Ok(())
        };
        apply(&tools)?;
        if !same {
            apply(&basic)?;
        }
        let tools = tools.snapshot();
        let basic_tools = if same {
            tools.clone()
        } else {
            basic.snapshot()
        };
        Ok(RuntimeSnapshot {
            directory: Arc::new(SnapshotDirectory::build(
                &catalog,
                sources.values().filter_map(RuntimeSource::directory_slot),
            )),
            generation,
            catalog,
            base_tools,
            basic_tools,
            configure_tools,
            source_tools,
            tools,
            skills,
            sources,
            global_plugin_hooks: None,
            masks: Arc::new(masks),
            schemes: Arc::new(schemes),
            rewriters,
            post_write: PostWritePlane::new(norms),
            uri_plane,
            uri_schemes: Arc::new(uri_schemes),
            native_hooks: (!hooks.is_empty()).then(|| Arc::new(HookChain::new(hooks))),
            stateful_hooks: (!shooks.is_empty()).then(|| Arc::new(HookChain::new(shooks))),
        })
    }
    pub fn upsert_sources(&mut self, sources: Vec<RuntimeSource>) -> RefRes<()> {
        let mut ids = BTreeSet::new();
        for s in &sources {
            s.validate_bus()?;
            if !ids.insert(&s.id) {
                return Err(inv(format!("duplicate runtime source {}", s.id)));
            }
        }
        let ((nc, masks), (sc, schemes)) = (
            self.adjudicate_names(&sources),
            self.adjudicate_schemes(&sources),
        );
        if !nc.is_empty() {
            return Err(RRE::NamingConflicts(nc.join("\n")));
        }
        if !sc.is_empty() {
            return Err(RRE::SchemaConflicts(sc.join("\n")));
        }
        (self.masks, self.schemes) = (masks, schemes);
        for s in &sources {
            if let Some(prev) = self.sources.remove(&s.id) {
                prev.exports.iter().for_each(|e| {
                    self.tools.remove(&e.canonical_name);
                });
            }
        }
        for s in sources {
            let (mut decl, mut sks) = (BTreeSet::new(), BTreeSet::new());
            for ex in &s.exports {
                if !decl.insert(ex.declared_id.as_str()) {
                    return Err(inv(format!(
                        "duplicate export {} for source {}",
                        ex.declared_id, s.id
                    )));
                }
                if ex.tool.name() != ex.canonical_name {
                    return Err(inv(format!(
                        "export {} canonical {} != tool {}",
                        ex.declared_id,
                        ex.canonical_name,
                        ex.tool.name()
                    )));
                }
                let aliases: Vec<_> = ex
                    .aliases
                    .iter()
                    .filter(|a| !self.masks.contains_key(a.as_str()))
                    .cloned()
                    .collect();
                self.tools.register_resolved(
                    ex.resolved_tool(),
                    &aliases,
                    Some(dispatch_id(&s, ex)),
                )?;
            }
            for sk in &s.skills {
                if !sks.insert(sk.stable_id.as_str()) {
                    return Err(inv(format!(
                        "duplicate Skill {} for source {}",
                        sk.stable_id, s.id
                    )));
                }
                if sk.local_id.is_empty() || sk.entry.name != sk.local_id {
                    return Err(inv(format!(
                        "Skill {} local id mismatch for {}",
                        sk.stable_id, s.id
                    )));
                }
                let owned = match s.id.kind {
                    RuntimeSourceKind::Bundle => {
                        sk.stable_id
                            == format!("bundle:{}/skill/{}", s.id.configured_id, sk.local_id)
                    }
                    _ => !sk.stable_id.starts_with("bundle:"),
                };
                if !owned {
                    return Err(inv(format!(
                        "Skill {} ownership mismatch for {}",
                        sk.stable_id, s.id
                    )));
                }
            }
            self.sources.insert(s.id.clone(), s);
        }
        Ok(())
    }
    fn adjudicate_names(&self, incoming: &[RuntimeSource]) -> (Vec<String>, SMap) {
        const RESERVED: [&str; 3] = ["mcp", "harness", "builtin"];
        const BUILTIN: &str = "built-in";
        let valid = |t: &str| {
            !t.is_empty()
                && t.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        };
        let tools = self.tools.snapshot();
        let replaced: BTreeSet<_> = incoming.iter().map(|s| &s.id).collect();
        let (mut errs, mut owners, mut rep) = (Vec::new(), SMap::new(), BTreeSet::new());
        let mut claims: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        for (id, src) in &self.sources {
            if replaced.contains(id) {
                rep.extend(src.exports.iter().map(|e| e.canonical_name.as_str()));
                continue;
            }
            let lbl = id.to_string();
            for ex in &src.exports {
                owners.insert(ex.canonical_name.clone(), lbl.clone());
                for a in &ex.aliases {
                    claims
                        .entry(a.clone())
                        .or_default()
                        .push((lbl.clone(), ex.canonical_name.clone()));
                }
            }
        }
        for src in incoming {
            let lbl = src.id.to_string();
            for ex in &src.exports {
                let (n, segs) = (
                    ex.canonical_name.as_str(),
                    ex.canonical_name.split("__").collect::<Vec<_>>(),
                );
                let ok = match src.id.kind {
                    RuntimeSourceKind::Mcp => {
                        segs.len() == 3 && segs[0] == "mcp" && valid(segs[1]) && valid(segs[2])
                    }
                    _ => {
                        segs.len() >= 2
                            && segs.iter().all(|s| valid(s))
                            && !RESERVED.contains(&segs[0])
                    }
                };
                if !ok {
                    let msg = if src.id.kind == RuntimeSourceKind::Mcp {
                        format!(
                            "source {lbl}: MCP tool name `{n}` must be `mcp__<server>__<local>` with valid tokens"
                        )
                    } else {
                        format!(
                            "source {lbl}: tool name `{n}` must be qualified as `namespace__local` with a non-reserved namespace token"
                        )
                    };
                    errs.push(msg);
                    continue;
                }
                if let Some(o) = owners.get(n) {
                    errs.push(format!(
                        "source {lbl}: canonical `{n}` already provided by {o}"
                    ));
                    continue;
                }
                owners.insert(n.into(), lbl.clone());
                for a in &ex.aliases {
                    if tools.is_protected(a) {
                        errs.push(format!(
                            "source {lbl}: protected tool `{a}` cannot be masked"
                        ));
                    } else if owners.get(a).is_some_and(|o| o == &lbl) {
                        errs.push(format!(
                            "source {lbl}: alias `{a}` collides with own canonical"
                        ));
                    } else {
                        let cs = claims.entry(a.clone()).or_default();
                        if cs.iter().any(|(o, _)| o == &lbl) {
                            errs.push(format!("source {lbl}: duplicate alias `{a}`"));
                        } else {
                            cs.push((lbl.clone(), ex.canonical_name.clone()));
                        }
                    }
                }
            }
        }
        let tnames: BTreeSet<_> = tools
            .canonical_tools()
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        let mut masks = SMap::new();
        for (name, mut cs) in claims {
            if let Some(o) = owners.get(&name) {
                cs.push((o.clone(), name.clone()));
            } else if !rep.contains(name.as_str()) && tnames.contains(&name) {
                cs.push((BUILTIN.into(), name.clone()));
            }
            if cs.len() >= 2 {
                cs.sort_unstable_by_key(|(l, _)| (u8::from(l != BUILTIN), l.clone()));
                if let Some((_, w)) = cs.last() {
                    masks.insert(name, w.clone());
                }
            }
        }
        (errs, masks)
    }
    fn adjudicate_schemes(
        &self,
        incoming: &[RuntimeSource],
    ) -> (Vec<String>, BTreeMap<String, SchemeBinding>) {
        let rep: BTreeSet<_> = incoming.iter().map(|s| &s.id).collect();
        let (mut errs, mut claims) = (
            Vec::new(),
            BTreeMap::<String, Vec<(String, SchemeBinding)>>::new(),
        );
        let live = self
            .sources
            .iter()
            .filter(|(id, _)| !rep.contains(*id))
            .map(|(_, s)| s)
            .chain(incoming);
        for src in live {
            let (lbl, mut seen) = (src.id.to_string(), BTreeSet::new());
            for sc in &src.schemas {
                let s = sc.scheme.as_str();
                if SchemeRegistry::is_internal_scheme(s) {
                    errs.push(format!("source {lbl}: internal scheme `{s}` reserved"));
                } else if !SchemeRegistry::is_valid_scheme_token(s) {
                    errs.push(format!("source {lbl}: invalid scheme `{s}`"));
                } else if src.id.kind != RuntimeSourceKind::Bundle
                    && src
                        .exports
                        .iter()
                        .all(|e| e.canonical_name != sc.canonical_tool)
                {
                    errs.push(format!(
                        "source {lbl}: schema `{s}` claims unexported tool `{}`",
                        sc.canonical_tool
                    ));
                } else if !seen.insert(s) {
                    errs.push(format!("source {lbl}: duplicate scheme `{s}`"));
                } else {
                    claims.entry(s.into()).or_default().push((
                        lbl.clone(),
                        SchemeBinding::new(lbl.clone(), sc.canonical_tool.clone(), sc.writable),
                    ));
                }
            }
        }
        let schemes = claims
            .into_iter()
            .filter_map(|(k, mut cs)| {
                cs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                cs.pop().map(|(_, b)| (k, b))
            })
            .collect();
        (errs, schemes)
    }
}

impl SessionSourceCache {
    fn unlink(&mut self, scope: &ScopeKey, s: SessionId) {
        if let Some(set) = self.by_scope.get_mut(scope) {
            set.remove(&s);
            if set.is_empty() {
                self.by_scope.remove(scope);
            }
        }
    }
}

impl RuntimeRegistry {
    pub fn new(tools: ToolRegistry, catalog: Arc<AgentCatalog>) -> Self {
        Self::from_snapshot(tools.snapshot(), catalog)
    }
    /// Preserve the caller's tool selection. Hosts install any defaults before binding.
    pub fn from_snapshot(tools: ToolRegistrySnapshot, catalog: Arc<AgentCatalog>) -> Self {
        Self::with_publisher(ArcSwap::from_pointee(RuntimeSnapshot::initial(
            tools, catalog,
        )))
    }

    pub fn with_publisher(publisher: impl CatalogPublisher + 'static) -> Self {
        let initial = publisher.load();
        let generation = initial.generation;
        let registry = Self {
            publication: Mutex::new(generation),
            binding_revision: AtomicU64::new(0),
            plugin_hook_generation: AtomicU64::new(generation.get()),
            scopes: Mutex::default(),
            scope_cache: Arc::default(),
            publisher: Box::new(publisher),
            publish_observers: Mutex::default(),
            agent_model_preferences: watch::Sender::new(Arc::default()),
            agent_model_configuration: watch::Sender::new(Arc::default()),
            agent_effort_configuration: watch::Sender::new(Arc::default()),
            pure_skills: false,
            discover_skills: Arc::new(|_, _| SkillDiscovery::default()),
            builtin_skills: Arc::new(Vec::new),
            session_sources: Mutex::default(),
            source_owners: Mutex::default(),
            known_bundle_tools: ArcSwap::from_pointee(BTreeSet::new()),
        };
        registry.remember_owners(initial.sources.values());
        registry
    }
    // Holding a registry must never extend the lifetime of a detached engine.
    pub fn observe_publications(
        &self,
        initial: &Arc<RuntimeSnapshot>,
        observer: impl Fn(&Self) + Send + Sync + 'static,
    ) -> Arc<SnapshotObserver> {
        let observer: Arc<SnapshotObserver> = Arc::new(observer);
        {
            let mut listeners = lock(&self.publish_observers);
            listeners.retain(|w| w.strong_count() != 0);
            listeners.push(Arc::downgrade(&observer));
        }
        // Close the gap between constructing the first generation and subscribing.
        if !Arc::ptr_eq(initial, &self.active_snapshot()) {
            observer(self);
        }
        observer
    }
    fn notify_publish_observers(&self) {
        let observers: Vec<_> = lock(&self.publish_observers)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for observer in observers {
            observer(self);
        }
    }
    pub fn active_snapshot(&self) -> Arc<RuntimeSnapshot> {
        self.publisher.load()
    }
    pub fn known_bundle_tools_snapshot(&self) -> Arc<BTreeSet<String>> {
        self.known_bundle_tools.load_full()
    }
    pub fn with_pure_skills(mut self, pure: bool) -> Self {
        self.pure_skills = pure;
        self
    }
    pub fn with_skill_discovery(
        mut self,
        discover: fn(Option<&Path>, &[PathBuf]) -> SkillDiscovery,
        builtin: fn() -> Vec<SkillCatalogEntry>,
    ) -> Self {
        (self.discover_skills, self.builtin_skills) = (Arc::new(discover), Arc::new(builtin));
        self
    }
    pub fn with_tool_configuration(
        self,
        configure: impl Fn(&ToolRegistry) -> RefRes<()> + Send + Sync + 'static,
    ) -> RefRes<Self> {
        let mut snap = self.active().as_ref().clone();
        let tools = ToolRegistry::from_snapshot(&snap.base_tools);
        configure(&tools)?;
        snap.tools = tools.snapshot();
        snap.basic_tools = snap.tools.clone();
        snap.configure_tools = Some(Arc::new(configure));
        self.publisher.validate(&snap)?;
        self.publisher.publish(Arc::new(snap));
        Ok(self)
    }
    pub fn discover_skills(&self, w: Option<&Path>, rs: &[PathBuf]) -> SkillDiscovery {
        (self.discover_skills)(w, rs)
    }
    pub fn bind_turn(&self, w: &Path) -> RefRes<TurnBinding> {
        self.bind_unmanaged(CatalogScope::Directory(w.to_path_buf()), w)
    }
    pub fn bind_scoped(&self, s: &CatalogScope, w: &Path) -> RefRes<TurnBinding> {
        self.bind_unmanaged(s.clone(), w)
    }
    fn bind_unmanaged(&self, scope: CatalogScope, w: &Path) -> RefRes<TurnBinding> {
        let pin = self.pin_catalog_scope(scope.key());
        self.bind_inner(
            scope,
            w,
            false,
            true,
            None::<fn() -> Vec<SkillCatalogEntry>>,
            pin,
        )
    }
    pub fn bind_scoped_with_skills(
        &self,
        s: &CatalogScope,
        w: &Path,
        d: impl FnOnce() -> Vec<SkillCatalogEntry>,
    ) -> RefRes<TurnBinding> {
        self.bind_inner(
            s.clone(),
            w,
            false,
            true,
            Some(d),
            self.pin_catalog_scope(s.key()),
        )
    }
    pub fn bind_for_engine(
        &self,
        s: &CatalogScope,
        w: &Path,
        managed: bool,
        pin: Option<ScopePin>,
        skills: bool,
    ) -> RefRes<TurnBinding> {
        self.bind_inner(
            s.clone(),
            w,
            managed,
            skills,
            None::<fn() -> Vec<SkillCatalogEntry>>,
            pin,
        )
    }
    pub fn publish_scope(&self, k: ScopeKey, o: ScopeOverlay) -> RefRes<ConfigGeneration> {
        self.publish_scope_inner(k, o, false)
    }
    pub fn publish_scope_inheriting_base(
        &self,
        k: ScopeKey,
        o: ScopeOverlay,
    ) -> RefRes<ConfigGeneration> {
        self.publish_scope_inner(k, o, true)
    }
    pub fn drop_scope(&self, k: &ScopeKey) {
        drop(self.detach_scope(k));
    }
    pub fn scope_overlay(&self, k: &ScopeKey) -> Option<Arc<ScopeOverlay>> {
        lock(&self.scopes).get(k).map(|e| Arc::clone(&e.overlay))
    }
    pub fn set_catalog_scope_cache_config(
        &self,
        config: crate::catalog_scope::CatalogScopeCacheConfig,
    ) {
        self.scope_cache.set_config(config);
    }
    pub fn scope_cache(&self) -> &Arc<ScopeCache> {
        &self.scope_cache
    }
    pub fn pin_catalog_scope(&self, k: ScopeKey) -> Option<ScopePin> {
        (k != ScopeKey::Global)
            .then(|| self.scope_cache.pin(k, &self.scope_cache.admit()))
            .flatten()
    }
    pub fn publish_agent_effort_configuration(&self, e: BTreeMap<String, ReasoningEffort>) {
        self.agent_effort_configuration.send_replace(Arc::new(e));
    }
    pub fn agent_effort_configuration(&self) -> Arc<BTreeMap<String, ReasoningEffort>> {
        Arc::clone(&self.agent_effort_configuration.borrow())
    }
    pub fn tool_schemas(&self) -> Vec<ToolSchema> {
        self.active().tools.schemas()
    }
    pub fn set_known_bundle_tools(&self, ts: BTreeSet<String>) {
        self.known_bundle_tools.store(Arc::new(ts));
    }
    pub fn bundle_apis(&self, bid: &str) -> Option<SourceApis> {
        snap_bundle_apis(&self.active(), bid)
    }
    pub fn published_bundle_apis(&self) -> Vec<PublishedBundleApis> {
        snap_published_apis(&self.active())
    }
    pub fn published_permission_modes(&self) -> Vec<PublishedPermissionMode> {
        snap_permission_modes(&self.active())
    }
    pub fn publication_generation(&self) -> ConfigGeneration {
        *lock(&self.publication)
    }
    pub fn base_catalog(&self) -> Arc<AgentCatalog> {
        Arc::clone(&self.active().catalog)
    }
    pub fn global_plugin_hooks(&self) -> Vec<HookEntry> {
        self.global_plugin_chain()
            .map_or_else(Vec::new, |h| h.entries().to_vec())
    }
    pub fn native_hook_chain(&self, stateful: bool) -> Option<Arc<HookChain>> {
        let a = self.active();
        if stateful {
            a.stateful_hooks.clone()
        } else {
            a.native_hooks.clone()
        }
    }
    #[allow(dead_code)]
    pub fn push_services(&self) -> Vec<Arc<dyn crate::PushService>> {
        self.active()
            .sources
            .values()
            .flat_map(|s| s.owner.push_services())
            .collect()
    }
    pub fn plugin_hook_generation(&self) -> u64 {
        self.plugin_hook_generation.load(Ordering::Acquire)
    }
    fn active(&self) -> Arc<RuntimeSnapshot> {
        self.publisher.load()
    }
    pub fn scheme_chain(&self, sc: &str) -> Vec<(String, String)> {
        snap_scheme_chain(&self.active(), sc)
    }
    pub fn binding_revision(&self) -> u64 {
        self.binding_revision.load(Ordering::Acquire)
    }
    pub(crate) fn invalidate_bindings(&self) {
        self.binding_revision.fetch_add(1, Ordering::Release);
    }
    pub fn scope_keys(&self) -> Vec<ScopeKey> {
        let mut ks: Vec<_> = lock(&self.scopes).keys().cloned().collect();
        ks.sort_unstable();
        ks
    }
    pub fn publish_agent_model_preferences(&self, p: BTreeMap<String, ModelRef>) {
        let _p = lock(&self.publication);
        self.agent_model_preferences.send_replace(Arc::new(p));
        self.invalidate_bindings();
    }
    pub fn publish_agent_model_configuration(&self, c: AgentModelConfiguration) {
        let _p = lock(&self.publication);
        self.agent_model_configuration.send_replace(Arc::new(c));
        self.invalidate_bindings();
    }
    pub fn refresh(
        &self,
        build: impl FnOnce(&mut RuntimeCandidate) -> RefRes<()>,
    ) -> RefRes<ConfigGeneration> {
        self.refresh_prepared(build, || Ok(()))
    }
    pub fn published_bundle_sources(&self) -> Vec<RuntimeSource> {
        self.active()
            .sources
            .values()
            .filter(|s| s.id.kind == RuntimeSourceKind::Bundle)
            .cloned()
            .collect()
    }
    pub fn declares_native_hook(&self, point: &str) -> bool {
        self.active()
            .sources
            .values()
            .flat_map(|s| s.native_hooks.iter())
            .any(|e| e.hook().declared_points().iter().any(|p| p == point))
    }
    pub fn effective_schemes(&self) -> RuntimeEffectiveSchemes {
        let a = self.active();
        RuntimeEffectiveSchemes {
            generation: a.generation,
            schemes: a.schemes.as_ref().clone(),
        }
    }
    fn compose_binding(&self, b: &mut TurnBinding, cand: RuntimeCandidate) -> RefRes<()> {
        let g = next_gen(&mut lock(&self.publication))?;
        b.snapshot = Arc::new(cand.into_snapshot(g, b.snapshot.base_tools.clone())?);
        Ok(())
    }
    pub fn set_session_sources(&self, session: SessionId, sources: Vec<RuntimeSource>) {
        self.replace_session_sources(session, SessionEntry::new(sources, None), None);
    }
    pub fn lease_session_sources(
        self: &Arc<Self>,
        session: SessionId,
        sources: Vec<RuntimeSource>,
    ) -> SessionSourceLease {
        let token = Arc::new(());
        self.replace_session_sources(
            session,
            SessionEntry::new(sources, Some(token.clone())),
            None,
        );
        SessionSourceLease {
            registry: Arc::downgrade(self),
            session,
            token,
        }
    }
    fn replace_session_sources(
        &self,
        session: SessionId,
        next: Option<SessionEntry>,
        expected: Option<&Arc<()>>,
    ) {
        let mut cache = lock(&self.session_sources);
        if let Some(token) = expected
            && !cache
                .entries
                .get(&session)
                .and_then(|e| e.lease.as_ref())
                .is_some_and(|owner| Arc::ptr_eq(owner, token))
        {
            return;
        }
        let old = cache.entries.remove(&session);
        if let Some((_, scope, _)) = old.as_ref().and_then(|e| e.composed.as_ref()) {
            cache.unlink(scope, session);
        }
        if let Some(entry) = next {
            cache.entries.insert(session, entry);
        } else if old.is_none() {
            return;
        }
        self.invalidate_bindings();
        // Dropping a source may invoke a peer's shutdown code.
        drop(cache);
        drop(old);
    }
    fn remember_owners<'a>(&self, sources: impl Iterator<Item = &'a RuntimeSource>) {
        let mut os = lock(&self.source_owners);
        os.retain(|o| o.strong_count() > 0);
        // Keep the first registration order for shutdown. A live weak
        // reference keeps its allocation address unique for this pass.
        let mut seen: HashSet<_> = os.iter().map(|w| w.as_ptr().cast::<()>()).collect();
        for source in sources {
            if seen.insert(Arc::as_ptr(&source.owner).cast::<()>()) {
                os.push(Arc::downgrade(&source.owner));
            }
        }
    }
    pub async fn shutdown_sources(&self) {
        let os: Vec<_> = lock(&self.source_owners)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for o in os {
            o.shutdown().await;
        }
    }
    pub fn detach_scope(&self, key: &ScopeKey) -> impl Send + use<> {
        let removed = {
            let _p = lock(&self.publication);
            let r = lock(&self.scopes).remove(key);
            if r.is_some() {
                self.invalidate_bindings();
            }
            r
        };
        let mut c = lock(&self.session_sources);
        let ret: Vec<_> = c
            .by_scope
            .remove(key)
            .into_iter()
            .flatten()
            .filter_map(|s| c.entries.get_mut(&s)?.composed.take())
            .collect();
        (removed, ret)
    }
    pub fn refresh_prepared(
        &self,
        build: impl FnOnce(&mut RuntimeCandidate) -> RefRes<()>,
        before_pub: impl FnOnce() -> RefRes<()>,
    ) -> RefRes<ConfigGeneration> {
        let (mut g, cur) = (lock(&self.publication), self.active());
        let mut cand = RuntimeCandidate::from_snapshot(&cur);
        if !self.pure_skills {
            cand.discover_skills = Some(Arc::clone(&self.discover_skills));
        }
        build(&mut cand)?;
        if cand.logically_matches(&cur) {
            return Ok(cur.generation);
        }
        let mut retired = Vec::new();
        let snap = self.publish_candidate(&mut g, &cur, cand, &mut retired, before_pub)?;
        drop((g, retired));
        Ok(snap.generation)
    }
    pub fn publish_catalog(&self, catalog: Arc<AgentCatalog>) -> RefRes<ConfigGeneration> {
        let (mut g, cur) = (lock(&self.publication), self.active());
        if cur.catalog.bundles().bundles() == catalog.bundles().bundles() {
            return Ok(cur.generation);
        }
        let next = g.checked_next().ok_or(RRE::GenerationExhausted)?;
        let mut snap = (*cur).clone();
        (snap.generation, snap.catalog) = (next, catalog);
        snap.directory = Arc::new(SnapshotDirectory::build(
            &snap.catalog,
            snap.sources
                .values()
                .filter_map(RuntimeSource::directory_slot),
        ));
        self.publisher.validate(&snap)?;
        let snap = Arc::new(snap);
        *g = next;
        self.publisher.publish(Arc::clone(&snap));
        let retired: Vec<_> = lock(&self.scopes)
            .values_mut()
            .filter_map(|e| e.snapshot.take())
            .collect();
        self.invalidate_bindings();
        drop((g, retired));
        self.notify_publish_observers();
        Ok(next)
    }
    pub fn bind_session_sources(&self, s: SessionId, mut b: TurnBinding) -> RefRes<TurnBinding> {
        let mut c = lock(&self.session_sources);
        let Some(SessionEntry {
            sources, composed, ..
        }) = c.entries.get_mut(&s)
        else {
            return Ok(b);
        };
        let (base, scope) = (b.snapshot.generation, b.scope().key());
        if let Some((g, sc, snap)) = composed
            && *g == base
            && *sc == scope
        {
            b.snapshot = Arc::clone(snap);
            return Ok(b);
        }
        let mut cand = RuntimeCandidate::from_snapshot(&b.snapshot);
        cand.upsert_sources(sources.clone())?;
        self.compose_binding(&mut b, cand)?;
        let prev = composed.replace((base, scope.clone(), Arc::clone(&b.snapshot)));
        if let Some((_, ps, _)) = &prev
            && *ps != scope
        {
            c.unlink(ps, s);
        }
        c.by_scope.entry(scope).or_default().insert(s);
        drop((c, prev));
        Ok(b)
    }
    fn bind_inner(
        &self,
        scope: CatalogScope,
        w: &Path,
        managed: bool,
        skills: bool,
        discover: Option<impl FnOnce() -> Vec<SkillCatalogEntry>>,
        pin: Option<ScopePin>,
    ) -> RefRes<TurnBinding> {
        let supplied = if skills && self.pure_skills {
            Some((self.builtin_skills)())
        } else {
            discover.map(|f| f())
        };
        let fallback;
        let key = match pin.as_ref() {
            Some(pin) if scope.matches_key(pin.key()) => pin.key(),
            _ => {
                fallback = scope.key();
                &fallback
            }
        };
        let (mut last_gen, overlay, discovered) = loop {
            let before = self.scope_overlay(key);
            let br = before
                .as_ref()
                .and_then(|o| o.trusted_skill_roots.as_deref());
            if managed && scope.roots().iter().any(|r| !r.as_os_str().is_empty()) && br.is_none() {
                return Err(inv(format!(
                    "catalog scope {key} has no active authorization overlay"
                )));
            }
            let disc = (skills && supplied.is_none()).then(|| {
                let dir = (!w.as_os_str().is_empty()).then_some(w);
                let (dir, rs) = match br {
                    Some(rs) => (
                        dir.filter(|d| crate::catalog_scope::trusted_workdir(d, scope.roots(), rs))
                            .or_else(|| rs.first().map(PathBuf::as_path)),
                        rs,
                    ),
                    None if managed => (None, &[] as &[PathBuf]),
                    None => (dir, scope.project_roots()),
                };
                self.discover_skills(dir, rs).skills
            });
            let (g, cur) = (lock(&self.publication), self.scope_overlay(key));
            let cr = cur.as_ref().and_then(|o| o.trusted_skill_roots.as_deref());
            if br.is_some() && cr.is_none() {
                return Err(inv(format!(
                    "catalog scope {key} was invalidated during binding"
                )));
            }
            if !skills || supplied.is_some() || br == cr {
                break (g, cur, supplied.or(disc).unwrap_or_default());
            }
        };
        let (mut base, prefs, mut cfg, mut retired) = (
            self.active(),
            self.agent_model_preferences.borrow().clone(),
            self.agent_model_configuration.borrow().clone(),
            Vec::new(),
        );
        // A skill-less bind must not overwrite the shared workdir skill list.
        if skills && base.skills.get(w).map_or(&[][..], |s| s.as_slice()) != discovered {
            let mut cand = RuntimeCandidate::from_snapshot(&base);
            cand.replace_skills(w, discovered);
            base = self.publish_candidate(&mut last_gen, &base, cand, &mut retired, || Ok(()))?;
        }
        let (mut scopes, mut replaced) = (lock(&self.scopes), None);
        let (snap, bundles) = match scopes.get_mut(key) {
            None => (base, None),
            Some(e) => {
                let s = match &e.snapshot {
                    Some(s) if e.base_generation == base.generation => Arc::clone(s),
                    _ => {
                        let c = compose_scope(
                            &mut last_gen,
                            &base,
                            &e.overlay,
                            e.inherits_base_catalog,
                            key,
                        )?;
                        replaced = e.snapshot.replace(Arc::clone(&c));
                        e.base_generation = base.generation;
                        c
                    }
                };
                cfg = overlay_model_cfg(cfg, &e.overlay);
                (s, Some(Arc::clone(&e.bundles)))
            }
        };
        let rev = self.binding_revision();
        drop((scopes, last_gen, retired, replaced));
        Ok(TurnBinding {
            snapshot: snap,
            agent_model_preferences: prefs,
            agent_model_configuration: cfg,
            session_agent_models: None,
            place: Arc::new(Place {
                binding_revision: rev,
                workdir: w.to_path_buf(),
                permission: overlay.as_ref().and_then(|o| o.permission.clone()),
                trusted_skill_roots: overlay
                    .and_then(|o| o.trusted_skill_roots.clone())
                    .or_else(|| managed.then(Vec::new)),
                scope,
                bundles,
                known_bundle_tools: self.known_bundle_tools.load_full(),
                selections: Mutex::default(),
                scope_pin: pin,
                skills_suppressed: !skills,
            }),
        })
    }
    fn publish_scope_inner(
        &self,
        key: ScopeKey,
        overlay: ScopeOverlay,
        inherits: bool,
    ) -> RefRes<ConfigGeneration> {
        let (mut g, base) = (lock(&self.publication), self.active());
        let snap = compose_scope(&mut g, &base, &overlay, inherits, &key)?;
        self.remember_owners(snap.sources.values());
        let out = snap.generation;
        let entry = ScopeEntry {
            bundles: Arc::new(ScopedBundles {
                dirs: overlay.project_bundle_dirs.clone(),
                efforts: overlay.bundle_efforts.clone(),
            }),
            overlay: Arc::new(overlay),
            inherits_base_catalog: inherits,
            base_generation: base.generation,
            snapshot: Some(snap),
        };
        let prev = lock(&self.scopes).insert(key, entry);
        self.invalidate_bindings();
        drop((g, prev));
        self.notify_publish_observers();
        Ok(out)
    }
    pub fn effective_manifest(&self) -> RuntimeEffectiveManifest {
        let a = self.active();
        let mut sources = BTreeMap::new();
        for (id, s) in &a.sources {
            let mut exports: Vec<_> = s.exports.iter().map(|e| e.canonical_name.clone()).collect();
            if let Some(nt) = s.owner.native_tools() {
                exports.extend(nt.canonical_tools().into_iter().map(|(n, _)| n));
            }
            sources.insert(
                id.clone(),
                RuntimeSourceManifest {
                    id: id.clone(),
                    declaration_digest: s.declaration_digest,
                    exports,
                    skills: s.skills.iter().map(|k| k.stable_id.clone()).collect(),
                    skill_entries: s.skills.iter().map(|k| k.entry.clone()).collect(),
                    resources: Arc::clone(&s.resources),
                },
            );
        }
        RuntimeEffectiveManifest {
            generation: a.generation,
            sources,
        }
    }
    pub fn native_driver(&self, qualified: &str) -> Option<Arc<dyn NativeDriver>> {
        let ((bundle, name), a) = (qualified.split_once(':')?, self.active());
        let owner = &a.sources.get(&RuntimeSourceId::bundle(bundle))?.owner;
        let d = Arc::clone(owner.drivers().iter().find(|d| d.name() == name)?);
        struct Bound {
            d: Arc<dyn NativeDriver>,
            _o: Arc<dyn RuntimeSourceOwner>,
        }
        impl NativeDriver for Bound {
            fn name(&self) -> &str {
                self.d.name()
            }
            fn run<'a>(
                &'a self,
                r: DriverRequest,
                c: tokio_util::sync::CancellationToken,
            ) -> BoxFuture<'a, Result<DriverReport, HostError>> {
                Box::pin(async move { self.d.run(r, c).await })
            }
            fn run_binary(
                &self,
                request: BinaryDriverRequest,
                cancel: tokio_util::sync::CancellationToken,
            ) -> BoxFuture<'_, Result<BinaryDriverReport, HostError>> {
                self.d.run_binary(request, cancel)
            }
        }
        Some(Arc::new(Bound {
            d,
            _o: Arc::clone(owner),
        }))
    }
    fn publish_candidate(
        &self,
        last_gen: &mut ConfigGeneration,
        cur: &RuntimeSnapshot,
        cand: RuntimeCandidate,
        retired: &mut Vec<Arc<RuntimeSnapshot>>,
        before_pub: impl FnOnce() -> RefRes<()>,
    ) -> RefRes<Arc<RuntimeSnapshot>> {
        let ghooks: Vec<_> = cand
            .sources
            .values()
            .filter(|s| s.id.kind == RuntimeSourceKind::Plugin)
            .flat_map(|s| s.hooks.iter().cloned())
            .collect();
        let next = last_gen.checked_next().ok_or(RRE::GenerationExhausted)?;
        let mut snap = cand.into_snapshot(next, cur.base_tools.clone())?;
        snap.global_plugin_hooks = (!ghooks.is_empty()).then(|| Arc::new(HookChain::new(ghooks)));
        let snap = Arc::new(snap);
        {
            self.publisher.validate(&snap)?;
            before_pub()?;
            *last_gen = next;
            self.publisher.publish(Arc::clone(&snap));
            self.plugin_hook_generation
                .store(snap.generation.get(), Ordering::Release);
        }
        self.remember_owners(snap.sources.values());
        retired.extend(
            lock(&self.scopes)
                .values_mut()
                .filter_map(|e| e.snapshot.take()),
        );
        self.invalidate_bindings();
        self.notify_publish_observers();
        Ok(snap)
    }
    pub fn bundles_outdated(&self, key: &ScopeKey, pin: &BundleSelection) -> bool {
        let (_p, scopes) = (lock(&self.publication), lock(&self.scopes));
        if let Some(e) = scopes.get(key).filter(|e| !e.inherits_base_catalog) {
            !pin.matches(
                e.overlay.catalog.bundles(),
                |id| {
                    e.overlay
                        .bundle_sources
                        .iter()
                        .find(|s| s.id.configured_id == id)
                },
                false,
            )
        } else {
            let base = self.active();
            !pin.matches(
                base.catalog.bundles(),
                |id| base.sources.get(&RuntimeSourceId::bundle(id)),
                false,
            )
        }
    }
    pub fn bind_bundle_selection(
        &self,
        mut b: TurnBinding,
        sel: &BundleSelection,
        sl: bool,
    ) -> RefRes<TurnBinding> {
        let cur = &b.snapshot;
        let src = |id: &str| b.snapshot.sources.get(&RuntimeSourceId::bundle(id));
        let keep = |id: &str| sl && src(id).is_some_and(RuntimeSource::is_stateful);
        let unchanged = sel.matches(cur.catalog.bundles(), src, sl)
            && sel.0.iter().all(|(id, e)| {
                e.allowed_in(&b)
                    && (keep(id)
                        || e.1.as_ref().is_none_or(|r| {
                            src(id).is_some_and(|n| Arc::ptr_eq(&r.owner, &n.owner))
                        }))
            });
        if unchanged {
            return Ok(b);
        }
        let chosen: BTreeMap<&str, &SelectedBundle> = sel
            .0
            .iter()
            .filter(|(id, e)| !keep(id) && e.allowed_in(&b))
            .map(|(id, e)| (id.as_str(), e))
            .collect();
        let (mut entries, mut seen) = (Vec::new(), BTreeSet::new());
        for entry in cur.catalog.bundles().entries() {
            let id = &entry.bundle().identity().id;
            if keep(id) {
                entries.push(entry);
            } else if let Some((id, ret)) = chosen.get_key_value(id.as_str()) {
                let pick = if ret.matches(src(id), entry.bundle().digest()) {
                    entry
                } else {
                    ret.0.clone().restrict_trust(&entry)
                };
                entries.push(pick);
                seen.insert(*id);
            }
        }
        entries.extend(
            chosen
                .iter()
                .filter(|(id, _)| !seen.contains(*id))
                .map(|(_, e)| e.0.clone()),
        );
        let cat = BundleCatalog::from_entries(entries)
            .and_then(|c| AgentCatalog::new(Arc::new(c)))
            .map_err(|e| inv(format!("selected session bundles: {e}")))?;
        let mut cand = RuntimeCandidate::from_snapshot(cur);
        cand.replace_catalog(Arc::new(cat));
        let rem: BTreeSet<_> = cur
            .sources
            .keys()
            .filter(|id| id.kind == RuntimeSourceKind::Bundle && !keep(&id.configured_id))
            .cloned()
            .collect();
        cand.remove_sources(&rem);
        cand.upsert_sources(chosen.values().filter_map(|e| e.1.clone()).collect())?;
        self.compose_binding(&mut b, cand)?;
        Ok(b)
    }
    pub fn global_plugin_chain(&self) -> Option<Arc<HookChain>> {
        #[cfg(test)]
        crate::hooks::publish_counts::PLUGIN_LOCKS.with(|n| n.set(n.get() + 1));
        self.active().global_plugin_hooks.clone()
    }
}

impl AgentToolPlane {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::InternalPublic => "internal-public",
        }
    }
}
impl AgentResourcePolicy {
    getters! {
        pub selected_bundle_tool_ids -> &[String] : selected_bundle_tool_ids;
        pub selected_bundle_skill_ids -> &[String] : selected_bundle_skill_ids;
        pub canonical_hook_ids -> &[String] : canonical_hook_ids;
    }
    getters!(deref pub bundle_id -> Option<&str> : bundle_id;);
    fn namespace(&self) -> &str {
        self.resource_view
            .namespace
            .as_deref()
            .or(self.bundle_id.as_deref())
            .unwrap_or("harness")
    }
    fn scope_label(&self) -> &str {
        self.bundle_id.as_deref().unwrap_or("builtin")
    }
    /// Refuse this agent the tools its spawning sessions were refused. An
    /// empty set leaves the policy as it is.
    #[must_use]
    pub fn with_inherited_denials(mut self, denials: BTreeSet<String>) -> Self {
        if !denials.is_empty() {
            match &mut self.inherited_denials {
                Some(existing) => Arc::make_mut(existing).extend(denials),
                None => self.inherited_denials = Some(Arc::new(denials)),
            }
        }
        self
    }
    pub fn has_inherited_denials(&self) -> bool {
        self.inherited_denials.is_some()
    }
}
#[derive(Default)]
pub struct BundleSelection(BTreeMap<String, SelectedBundle>);
struct SelectedBundle(BundleCatalogEntry, Option<RuntimeSource>, Option<PathBuf>);
impl SelectedBundle {
    fn matches(&self, src: Option<&RuntimeSource>, digest: &str) -> bool {
        match (&self.1, src) {
            (Some(a), Some(b)) => a.declaration_digest == b.declaration_digest,
            (None, None) => self.0.bundle().digest() == digest,
            _ => false,
        }
    }
    fn allowed_in(&self, b: &TurnBinding) -> bool {
        self.2.as_ref().is_none_or(|d| b.allows_bundle_dir(d))
    }
}
impl BundleSelection {
    pub fn retains_hook(&self, hook: &Arc<dyn NativeHook>) -> bool {
        self.0
            .values()
            .filter_map(|b| b.1.as_ref())
            .any(|s| s.hooks.iter().any(|e| Arc::ptr_eq(e.hook(), hook)))
    }
    fn matches<'a>(
        &self,
        cat: &BundleCatalog,
        src: impl Fn(&str) -> Option<&'a RuntimeSource>,
        sl: bool,
    ) -> bool {
        let mut rem = self.0.len();
        for b in cat.bundles() {
            let (id, s) = (&b.identity().id, src(&b.identity().id));
            if sl && s.is_some_and(RuntimeSource::is_stateful) {
                rem -= usize::from(self.0.contains_key(id));
                continue;
            }
            if !self.0.get(id).is_some_and(|e| e.matches(s, b.digest())) {
                return false;
            }
            rem -= 1;
        }
        rem == 0
    }
}

impl TurnBinding {
    fn allows_bundle_dir(&self, dir: &Path) -> bool {
        self.scope()
            .project_roots()
            .iter()
            .any(|root| dir.starts_with(root))
            && self
                .trusted_skill_roots()
                .is_none_or(|roots| roots.iter().any(|root| dir.starts_with(root)))
    }

    pub fn drivers_named<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = (&'a str, &'a dyn NativeDriver)> {
        self.snapshot
            .sources
            .iter()
            .filter_map(move |(id, source)| {
                let driver = source.owner.drivers().iter().find(|d| d.name() == name)?;
                Some((id.configured_id.as_str(), driver.as_ref()))
            })
    }

    getters! {
        pub rewriters -> &[Arc<dyn Rewriter>] : snapshot.rewriters;
        pub post_write -> &PostWritePlane : snapshot.post_write;
        pub uri_plane -> &UriSchemaPlane : snapshot.uri_plane;
        pub workdir -> &Path : place.workdir;
        pub scope -> &CatalogScope : place.scope;
        pub agent_catalog -> &AgentCatalog : snapshot.catalog;
        pub masks -> &SMap : snapshot.masks;
        pub schemes -> &BTreeMap<String, SchemeBinding> : snapshot.schemes;
        pub tools -> &ToolRegistrySnapshot : snapshot.tools;
    }
    getters!(val
        pub binding_revision -> u64 : place.binding_revision;
        pub generation -> ConfigGeneration : snapshot.generation;
    );
    getters!(deref pub trusted_skill_roots -> Option<&[PathBuf]> : place.trusted_skill_roots;);
    #[allow(dead_code)]
    pub(crate) fn snapshot_arc(&self) -> Arc<RuntimeSnapshot> {
        Arc::clone(&self.snapshot)
    }
    pub fn project_bundle_dirs(&self) -> &BTreeMap<String, PathBuf> {
        static EMPTY: BTreeMap<String, PathBuf> = BTreeMap::new();
        self.place.bundles.as_ref().map_or(&EMPTY, |b| &b.dirs)
    }
    pub fn with_workdir(&self, workdir: PathBuf) -> Self {
        if self.place.workdir == workdir {
            return self.clone();
        }
        Self {
            snapshot: Arc::clone(&self.snapshot),
            agent_model_preferences: Arc::clone(&self.agent_model_preferences),
            agent_model_configuration: Arc::clone(&self.agent_model_configuration),
            session_agent_models: self.session_agent_models.clone(),
            place: Arc::new(Place {
                binding_revision: self.place.binding_revision,
                workdir,
                permission: self.place.permission.clone(),
                trusted_skill_roots: self.place.trusted_skill_roots.clone(),
                scope: self.place.scope.clone(),
                bundles: self.place.bundles.clone(),
                known_bundle_tools: Arc::clone(&self.place.known_bundle_tools),
                selections: Mutex::default(),
                scope_pin: self.place.scope_pin.clone(),
                skills_suppressed: self.place.skills_suppressed,
            }),
        }
    }
    pub fn scope_pin(&self) -> Option<ScopePin> {
        self.place.scope_pin.clone()
    }
    pub fn scoped_permission(&self) -> Option<&PermissionPlane> {
        self.place.permission.as_ref()
    }
    pub fn agent_model_preference(&self, id: &str) -> Option<&ModelRef> {
        self.agent_model_preferences.get(id)
    }
    pub fn session_agent_model(&self, id: &str) -> Option<&ModelRef> {
        self.session_agent_models.as_ref()?.get(id)
    }
    pub fn bundle_catalog(&self) -> &BundleCatalog {
        self.snapshot.catalog.bundles()
    }
    pub fn scheme_chain(&self, sc: &str) -> Vec<(String, String)> {
        snap_scheme_chain(&self.snapshot, sc)
    }
    pub fn tool_schemas(&self) -> Vec<ToolSchema> {
        self.snapshot.tools.schemas()
    }
    pub fn resolve_tool(&self, n: &str) -> Option<ResolvedTool> {
        self.snapshot.tools.resolve(n)
    }
    pub fn bundle_apis(&self, bid: &str) -> Option<SourceApis> {
        snap_bundle_apis(&self.snapshot, bid)
    }
    pub fn published_bundle_apis(&self) -> Vec<PublishedBundleApis> {
        snap_published_apis(&self.snapshot)
    }
    pub fn published_permission_modes(&self) -> Vec<PublishedPermissionMode> {
        snap_permission_modes(&self.snapshot)
    }
    pub fn bundle_hooks(&self, bid: &str) -> Option<HookEntry> {
        self.bundle_hook_entries(bid).first().cloned()
    }
    pub fn with_session_agent_models(mut self, m: BTreeMap<String, ModelRef>) -> Self {
        self.session_agent_models = (!m.is_empty()).then(|| Arc::new(m));
        self
    }
    pub fn with_agent_model_configuration(mut self, c: AgentModelConfiguration) -> Self {
        self.agent_model_configuration = Arc::new(c);
        self
    }
    pub fn bundle_commands(&self) -> Vec<BundleCommandTemplate> {
        self.snapshot
            .sources
            .values()
            .flat_map(|s| s.commands.iter().cloned())
            .collect()
    }
    pub fn resolve_agent(&self, id: &str) -> Option<AgentDefinition<'_>> {
        self.snapshot
            .catalog
            .resolve(id)
            .map(|d| self.overlay_model(d))
    }
    pub fn resolve_spawn(&self, c: &str, r: &str) -> BRes<AgentDefinition<'_>> {
        Ok(self.overlay_model(self.snapshot.catalog.resolve_spawn(c, r)?))
    }
    pub fn resolve_agent_run(&self, c: &str, r: &str) -> BRes<AgentDefinition<'_>> {
        Ok(self.overlay_model(self.snapshot.catalog.resolve_agent_run(c, r)?))
    }
    pub fn spawnable_agents(&self, c: &str) -> BRes<Vec<AgentDefinition<'_>>> {
        Ok(self
            .snapshot
            .catalog
            .spawnable(c)?
            .into_iter()
            .map(|d| self.overlay_model(d))
            .collect())
    }
    pub fn skills(&self) -> &[SkillCatalogEntry] {
        if self.place.skills_suppressed {
            return &[];
        }
        self.snapshot
            .skills
            .get(&self.place.workdir)
            .map_or(&[], |s| s.as_slice())
    }
    pub fn bundle_hooks_for_agent(&self, id: &str) -> Vec<HookEntry> {
        self.bound_hooks_for_agent(id)
            .into_iter()
            .map(|h| h.dispatcher)
            .collect()
    }
    pub fn compile_agent_resources(
        &self,
        p: &AgentResourcePolicy,
    ) -> BRes<Arc<CompiledResourceView>> {
        self.compile_agent_resources_with_sidecar_tools(p, &[])
    }
    pub fn native_hooks(&self) -> impl Iterator<Item = &HookEntry> {
        self.snapshot
            .sources
            .values()
            .flat_map(|s| s.native_hooks.iter())
    }
    pub fn global_plugin_hooks(&self) -> Vec<HookEntry> {
        self.snapshot
            .sources
            .values()
            .filter(|s| s.id.kind == RuntimeSourceKind::Plugin && !s.project_plugin)
            .flat_map(|s| s.hooks.iter().cloned())
            .collect()
    }
    pub fn bundle_skill_content(&self, bid: &str, local: &str) -> Option<&str> {
        let b = self
            .bundle_catalog()
            .bundles()
            .iter()
            .find(|b| b.identity().id == bid)?;
        b.skills()
            .iter()
            .find(|s| s.local_id == local)
            .map(|s| s.content.as_str())
    }
    pub fn sidecar_hook_view(
        &self,
        id: &str,
        hook: Arc<dyn NativeHook>,
    ) -> BRes<Option<HookEntry>> {
        let p = self.agent_resource_policy(id)?;
        Ok((!p.canonical_hook_ids.is_empty())
            .then(|| HookEntry::scoped(hook, &p.canonical_hook_ids).with_live_events()))
    }
    pub fn agent_model_file_origin(&self, id: &str) -> Option<AgentOrigin<'_>> {
        let d = self.snapshot.catalog.resolve(id)?;
        Some(
            if self
                .agent_model_configuration
                .builtin
                .contains_key(d.stable_id)
            {
                AgentOrigin::Builtin
            } else {
                d.origin
            },
        )
    }
    pub fn project_agent_effort(&self, id: &str) -> Option<Option<ReasoningEffort>> {
        let def = self.agent_catalog().resolve(id)?;
        let bid = def.origin.bundle_id()?;
        let bundles = self.place.bundles.as_ref()?;
        bundles
            .dirs
            .contains_key(bid)
            .then(|| bundles.efforts.get(bid).and_then(|m| m.get(id)).copied())
    }
    fn is_native_bundle(&self, bid: &str) -> bool {
        self.bundle_catalog().bundles().iter().any(|b| {
            b.identity().id == bid
                && b.runtime()
                    .is_some_and(|r| r.kind == PreparedRuntimeKind::Native)
        })
    }
    fn is_agentless_bundle(&self, bid: &str) -> bool {
        self.snapshot.directory.agentless(bid)
    }
    fn installed_stateful_hooks(&self) -> impl Iterator<Item = &HookEntry> {
        let pdirs = self.project_bundle_dirs();
        self.snapshot
            .sources
            .values()
            .filter(|s| s.stateful && !pdirs.contains_key(&s.id.configured_id))
            .flat_map(|s| s.native_hooks.iter())
    }
    pub fn stateful_native_hook_chain(&self) -> Option<Arc<HookChain>> {
        if self.project_bundle_dirs().is_empty() {
            return self.snapshot.stateful_hooks.clone();
        }
        let hs: Vec<_> = self.installed_stateful_hooks().cloned().collect();
        (!hs.is_empty()).then(|| Arc::new(HookChain::new(hs)))
    }
    pub fn configured_agent_model(&self, id: &str) -> Option<&ModelRef> {
        let (def, cfg) = (
            self.snapshot.catalog.resolve(id)?,
            &self.agent_model_configuration,
        );
        match self.agent_model_file_origin(id)? {
            AgentOrigin::Builtin => cfg.builtin.get(def.stable_id),
            AgentOrigin::Bundle { bundle_id } => cfg.bundles.get(bundle_id)?.get(def.stable_id),
        }
    }
    pub fn bundle_hook_entries(&self, bid: &str) -> &[HookEntry] {
        self.snapshot.directory.hooks(bid)
    }
    pub fn scope_hooks_for_agent(&self, agent: &str) -> Vec<BoundAgentHook> {
        let excluded: HashSet<_> = self
            .global_plugin_hooks()
            .iter()
            .chain(self.installed_stateful_hooks())
            .map(HookEntry::identity)
            .collect();
        let mut out = self.bound_hooks_for_agent(agent);
        out.retain(|h| !excluded.contains(&Arc::as_ptr(&h.source).cast::<()>()));
        out
    }
    pub fn has_selected_bundle_sidecar_capability(&self, sid: &str) -> BRes<bool> {
        let p = self.agent_resource_policy(sid)?;
        Ok(p.bundle_id.as_deref().is_some_and(|id| {
            !self.is_native_bundle(id)
                && self.bundle_hook_entries(id).is_empty()
                && (!p.selected_bundle_tool_ids.is_empty() || !p.canonical_hook_ids.is_empty())
        }))
    }
    fn overlay_model<'a>(&self, d: AgentDefinition<'a>) -> AgentDefinition<'a> {
        let Some(m) = self
            .session_agent_model(d.stable_id)
            .or_else(|| self.configured_agent_model(d.stable_id))
        else {
            return d;
        };
        let mut p = d.model_policy.into_owned();
        p.model = Some(m.as_str().into());
        AgentDefinition {
            model_policy: std::borrow::Cow::Owned(p),
            ..d
        }
    }
    pub fn permission_mode_hooks(&self, bid: &str, mode: &str) -> Option<Arc<HookChain>> {
        let src = self.snapshot.sources.get(&RuntimeSourceId::bundle(bid))?;
        if !src.permission_modes.iter().any(|m| m.id == mode) {
            return None;
        }
        let hs = if src.native_hooks.is_empty() {
            src.hooks.to_vec()
        } else {
            let p = [format!("{bid}/hook/permission.approve")];
            src.native_hooks
                .iter()
                .cloned()
                .map(|e| e.restrict(&p))
                .collect()
        };
        (!hs.is_empty()).then(|| Arc::new(HookChain::new(hs)))
    }
    pub fn bundle_selection(&self, stateless: bool) -> BundleSelection {
        let mut map = BTreeMap::new();
        for entry in self.bundle_catalog().entries() {
            let id = entry.bundle().identity().id.clone();
            let src = self.snapshot.sources.get(&RuntimeSourceId::bundle(&id));
            if stateless && src.is_some_and(RuntimeSource::is_stateful) {
                continue;
            }
            map.insert(
                id.clone(),
                SelectedBundle(
                    entry,
                    src.cloned(),
                    self.project_bundle_dirs().get(&id).cloned(),
                ),
            );
        }
        BundleSelection(map)
    }
    pub fn sidecar_source_identity(&self, agent: &str) -> Option<(String, BundleSourceIdentity)> {
        let def = self.resolve_agent(agent)?;
        let id = def.origin.bundle_id()?;
        let ident = match self.snapshot.sources.get(&RuntimeSourceId::bundle(id)) {
            Some(s) => BundleSourceIdentity::Runtime(s.declaration_digest),
            None => {
                let b = self
                    .bundle_catalog()
                    .bundles()
                    .iter()
                    .find(|b| b.identity().id == id)?;
                BundleSourceIdentity::Prepared(b.digest().to_owned())
            }
        };
        Some((id.to_owned(), ident))
    }
    fn with_scheme_dispatch(
        &self,
        tools: BTreeMap<String, ResolvedTool>,
    ) -> BTreeMap<String, ResolvedTool> {
        let mut hs = BTreeMap::new();
        for (sc, b) in self.snapshot.schemes.iter() {
            if let Some(r) = tools.values().find(|r| r.tool.name() == b.canonical_tool()) {
                hs.insert(
                    sc.clone(),
                    SchemeHandler::new(b.clone(), Arc::clone(&r.tool)),
                );
            }
        }
        if hs.is_empty() {
            return tools;
        }
        let d = SchemeDispatch::new(hs);
        tools
            .into_iter()
            .map(|(n, mut r)| {
                r.tool = match r.tool.name() {
                    "read" => Arc::new(SchemeReadTool::new(Arc::clone(&r.tool), d.clone())),
                    "write" => Arc::new(SchemeWriteTool::new(Arc::clone(&r.tool), d.clone())),
                    _ => r.tool,
                };
                (n, r)
            })
            .collect()
    }
    pub(crate) fn bound_hooks_for_agent(&self, id: &str) -> Vec<BoundAgentHook> {
        let Some(agent) = self.resolve_agent(id) else {
            return Vec::new();
        };
        let owner = agent.origin.bundle_id();
        let sources = self.snapshot.sources.values();
        let plugins = |project| {
            sources.clone().filter(move |s| {
                s.id.kind == RuntimeSourceKind::Plugin && s.project_plugin == project
            })
        };
        let global: HashSet<_> = plugins(false)
            .flat_map(|s| s.hooks.iter().map(HookEntry::identity))
            .collect();
        let bundles = sources.clone().filter(|s| {
            s.id.kind == RuntimeSourceKind::Bundle
                && owner != Some(s.id.configured_id())
                && self.is_agentless_bundle(s.id.configured_id())
        });
        let ph = plugins(false)
            .chain(bundles)
            .chain(plugins(true))
            .flat_map(|s| s.hooks.iter().cloned());
        let mut hooks: Vec<_> = self
            .native_hooks()
            .cloned()
            .chain(ph)
            .map(|e| {
                let source = Arc::clone(e.hook());
                let dispatcher = if global.contains(&e.identity()) {
                    e.without_events()
                } else {
                    e
                };
                BoundAgentHook {
                    dispatcher,
                    source,
                    hook_ids: None,
                }
            })
            .collect();
        if let Some(bid) = owner
            && let Ok(p) = self.agent_resource_policy(id)
            && !p.canonical_hook_ids.is_empty()
            && let Some(src) = self.snapshot.sources.get(&RuntimeSourceId::bundle(bid))
        {
            for e in src.hooks.iter() {
                let ids = Arc::clone(&p.canonical_hook_ids);
                hooks.push(BoundAgentHook {
                    source: Arc::clone(e.hook()),
                    dispatcher: e.clone().restrict(&ids),
                    hook_ids: Some(ids),
                });
            }
        }
        hooks
    }
    pub fn agent_resource_policy(&self, sid: &str) -> BRes<AgentResourcePolicy> {
        let mut cache = lock(&self.place.selections);
        if let Some(s) = cache.get(sid) {
            return Ok(s.0.clone());
        }
        let (def, bc) = (self.snapshot.catalog.require(sid)?, self.bundle_catalog());
        let bundle_id = def.origin.bundle_id().map(str::to_string);
        let (plane, view, hooks, adv) = match bundle_id.as_deref() {
            None => (
                AgentToolPlane::Full,
                ResourceView::default(),
                Vec::new(),
                Vec::new(),
            ),
            Some(id) => {
                let (bid, a) = bc
                    .resolve_agent_entry(sid)
                    .ok_or_else(|| BE::UnknownAgentId {
                        agent_id: format!("{id}/{sid}"),
                    })?;
                let plane = if bc.grants_full_tool_plane(bid) {
                    AgentToolPlane::Full
                } else {
                    AgentToolPlane::InternalPublic
                };
                (
                    plane,
                    a.resource_view.clone(),
                    a.hook_refs.clone(),
                    a.advertise.clone(),
                )
            }
        };
        let mut policy = AgentResourcePolicy {
            agent_id: sid.into(),
            bundle_id,
            plane,
            resource_view: Arc::new(view),
            advertise: adv.into_iter().collect(),
            spawn_rights: self
                .snapshot
                .catalog
                .spawnable(sid)
                .is_ok_and(|a| !a.is_empty()),
            selected_bundle_tool_ids: Arc::default(),
            selected_bundle_skill_ids: Arc::default(),
            canonical_hook_ids: Arc::from(hooks),
            inherited_denials: None,
        };
        let (by_kind, ids) = self.select_resources(&policy)?;
        let loc = |k: usize| {
            Arc::new(
                ids[k]
                    .iter()
                    .filter(|id| by_kind[k].get(*id).is_some_and(|c| c.local))
                    .cloned()
                    .collect(),
            )
        };
        (
            policy.selected_bundle_tool_ids,
            policy.selected_bundle_skill_ids,
        ) = (loc(0), loc(1));
        cache.insert(sid.into(), Arc::new((policy.clone(), by_kind, ids)));
        Ok(policy)
    }
    pub fn compile_agent_resources_with_sidecar_tools(
        &self,
        policy: &AgentResourcePolicy,
        sidecar_tools: &[ResolvedTool],
    ) -> BRes<Arc<CompiledResourceView>> {
        let (bid, ns, mut sidecars) = (policy.scope_label(), policy.namespace(), BTreeMap::new());
        for r in sidecar_tools {
            let n = r.tool.name().to_string();
            if sidecars.insert(n.clone(), r.clone()).is_some() {
                return Err(coll(bid, n));
            }
        }
        let cached = lock(&self.place.selections)
            .get(&policy.agent_id)
            .filter(|s| Arc::ptr_eq(&s.0.resource_view, &policy.resource_view))
            .cloned();
        let fresh;
        let (by_kind, ids) = match cached.as_deref() {
            Some(s) => (&s.1, &s.2),
            None => {
                fresh = self.select_resources(policy)?;
                (&fresh.0, &fresh.1)
            }
        };
        // 1. The agent's own view, as if nothing were inherited: every error
        // of its own manifest surfaces here, whoever spawned it.
        let mut valias: [SMap; 3] = Default::default();
        for (alias, target) in &policy.resource_view.aliases {
            let (k, canon) = resolve_ref(policy, target, by_kind)?;
            if !ids[k].contains(&canon) {
                return Err(unknown_ref(bid, KIND[k], target));
            }
            valias[k].insert(alias.clone(), canon);
        }
        let (mut pm0, mut mtools) = assign_kind(bid, ns, 0, by_kind, &ids[0], &valias[0], Some(2))?;
        let (pm1, _) = assign_kind(bid, ns, 1, by_kind, &ids[1], &valias[1], None)?;
        let (mut pm2, mut mmcps) = assign_kind(bid, ns, 2, by_kind, &ids[2], &valias[2], Some(0))?;
        if let Some(dup) = pm0.keys().find(|n| pm2.contains_key(*n)) {
            return Err(coll(bid, dup.clone()));
        }
        let mut skill_facade = ids[0].contains("harness:tool/skill");
        if !skill_facade
            && pm1
                .values()
                .any(|id| by_kind[1].get(id).is_some_and(|c| !c.local))
        {
            return Err(invalid(
                bid,
                "selected harness skills require the skill tool facade",
            ));
        }
        let (srcs, mut tools, mut undeniable, mut mcp_exp) = (
            &self.snapshot.sources,
            BTreeMap::new(),
            BTreeSet::new(),
            BTreeMap::new(),
        );
        for (k, pmap) in [(0, &pm0), (2, &pm2)] {
            for (pname, cid) in pmap {
                let c = by_kind[k]
                    .get(cid)
                    .ok_or_else(|| unknown_ref(bid, KIND[k], cid))?;
                match &c.kind {
                    CandKind::Local if k == 0 => {
                        let proc_t = self.bundle_local_tool(cid).map(|(_, mut r)| {
                            r.tool = Arc::new(NamedTool::new(cid.clone(), r.tool));
                            r
                        });
                        let resolved = sidecars.get(cid).cloned().or(proc_t).ok_or_else(|| {
                            BE::UnsupportedBundleFeature {
                                bundle_id: bid.into(),
                                feature: "resources.tools".into(),
                            }
                        })?;
                        tools.insert(pname.clone(), resolved);
                    }
                    CandKind::Local => {
                        let (o, srv) = cid
                            .strip_prefix("bundle:")
                            .and_then(|s| s.split_once("/mcp/"))
                            .ok_or_else(|| unknown_ref(bid, "mcp", cid))?;
                        let src = srcs.get(&RuntimeSourceId::bundle(o)).ok_or_else(|| {
                            BE::UnsupportedBundleFeature {
                                bundle_id: bid.into(),
                                feature: "resources.mcp".into(),
                            }
                        })?;
                        let (pfx, mut exp) = (format!("mcp/{srv}/"), BTreeSet::new());
                        for ex in src
                            .exports
                            .iter()
                            .filter(|e| e.permission == ToolPermission::Mcp)
                        {
                            let Some(local) = ex.declared_id.strip_prefix(&pfx) else {
                                continue;
                            };
                            let name = format!("{pname}__{local}");
                            if tools.contains_key(&name) {
                                return Err(coll(bid, name));
                            }
                            tools.insert(name.clone(), ex.resolved_tool());
                            exp.insert(name);
                        }
                        mcp_exp.insert(pname.clone(), exp);
                    }
                    CandKind::Tool(res, view) => {
                        if view.undeniable {
                            undeniable.insert(pname.clone());
                        }
                        tools.insert(pname.clone(), res.clone());
                    }
                    CandKind::Mcp(res) => {
                        if tools.contains_key(pname) {
                            return Err(coll(bid, pname.clone()));
                        }
                        tools.insert(pname.clone(), res.clone());
                    }
                    CandKind::Skill(_) => return Err(unknown_ref(bid, KIND[k], cid)),
                }
            }
        }
        for (srv, exp) in &mcp_exp {
            if mmcps.remove(srv) {
                for n in exp {
                    if !is_model_name(n) {
                        return Err(invalid(
                            bid,
                            format!("expanded MCP tool `{n}` needs a shorter alias"),
                        ));
                    }
                    mmcps.insert(n.clone());
                }
            }
        }
        let mut skills = Vec::new();
        for (pname, cid) in &pm1 {
            let Some(Cand {
                kind: CandKind::Skill(entry),
                ..
            }) = by_kind[1].get(cid)
            else {
                return Err(unknown_ref(bid, "skill", cid));
            };
            let mut e = entry.clone();
            e.name = pname.clone();
            skills.push(e);
        }
        // A view without file read gets a `read` that serves only the
        // registered URI schemes.
        let uri_read = |pm0: &SMap, tools: &BTreeMap<String, ResolvedTool>| match by_kind[0]
            .get("harness:tool/read")
        {
            Some(Cand {
                kind: CandKind::Tool(res, _),
                ..
            }) if !self.snapshot.uri_schemes.is_empty()
                && !pm0.values().any(|id| id == "harness:tool/read")
                && !tools.contains_key("read") =>
            {
                Some(res)
            }
            _ => None,
        };
        let own_uri_read = uri_read(&pm0, &tools).is_some();
        if let Some(n) = policy
            .advertise
            .iter()
            .find(|n| !tools.contains_key(*n) && !(own_uri_read && *n == "read"))
        {
            return Err(invalid(
                bid,
                format!(
                    "agent `{}` advertise: tool `{n}` not in view",
                    policy.agent_id
                ),
            ));
        }
        // 2. Take away what the sessions above refused, which cannot fail: a
        // tool matched by every key a spawner may have refused it under and
        // every name it answers to here, with all its public spellings; an
        // MCP server by its id, with the tools it expands to. The advertise
        // list stays: a name not in the view filters nothing.
        if let Some(denied) = policy.inherited_denials.as_deref() {
            let refused: BTreeSet<String> = pm0
                .iter()
                .filter(|(name, id)| {
                    let c = &by_kind[0][id.as_str()];
                    !c.view().undeniable
                        && (denied.contains(*name)
                            || self
                                .refusal_keys(id, c, true)
                                .iter()
                                .any(|k| denied.contains(k)))
                })
                .map(|(_, id)| id.clone())
                .collect();
            pm0.retain(|name, id| {
                let keep = !refused.contains(id);
                if !keep {
                    tools.remove(name);
                    mtools.remove(name);
                }
                keep
            });
            pm2.retain(|name, id| {
                let keep = !denied.contains(id);
                if !keep {
                    let exp = mcp_exp.remove(name).unwrap_or_default();
                    for n in exp.iter().chain([name]) {
                        tools.remove(n);
                        mmcps.remove(n);
                    }
                }
                keep
            });
            if refused.contains("harness:tool/skill") {
                skill_facade = false;
                skills.retain(|e| by_kind[1][&pm1[&e.name]].local);
            }
        }
        // 3. What depends on the whole view follows from what is left.
        let mut schemas = Vec::new();
        for n in mtools.iter().chain(&mmcps) {
            let mut s = tools
                .get(n)
                .ok_or_else(|| unknown_ref(bid, "tool", n))?
                .tool
                .schema();
            s.name = ToolName::new(n.clone());
            schemas.push(s);
        }
        let mut tools = self.with_scheme_dispatch(tools);
        if let Some(res) = uri_read(&pm0, &tools) {
            let ur: Arc<dyn Tool> = Arc::new(UriReadTool(
                Arc::clone(&res.tool),
                Arc::clone(&self.snapshot.uri_schemes),
            ));
            schemas.push(ur.schema());
            let mut r = res.clone();
            r.tool = ur;
            tools.insert("read".into(), r);
        }
        Ok(Arc::new(CompiledResourceView {
            tools,
            schemas,
            advertise: policy.advertise.clone(),
            undeniable,
            skills: Arc::new(skills),
            skill_facade_selected: skill_facade,
        }))
    }
    /// The tools and MCP servers an agent spawned as `child` by this
    /// agent is refused: those withheld from the sessions that spawned this
    /// agent, those its `deny` names, and, unless its `can_spawn` names
    /// `child`, every other one it could have been given and was not.
    /// Naming an agent in `can_spawn` hands it the view of its own policy.
    /// Tools the harness injects for coordination are governed by spawn
    /// rights and count only when `deny` names them. Anything this agent
    /// could not have been offered at all, such as a tool private to the
    /// child's own bundle, never counts.
    ///
    /// The set holds keys that do not depend on this agent's plane: each
    /// tool's id and the harness id of the tool it runs, and, for a tool
    /// `deny` names, the names it goes by. The child's compile refuses
    /// every tool of its own that matches a key.
    pub fn withheld_tools(
        &self,
        policy: &AgentResourcePolicy,
        child: &str,
    ) -> BRes<BTreeSet<String>> {
        let cached = lock(&self.place.selections)
            .get(&policy.agent_id)
            .filter(|s| Arc::ptr_eq(&s.0.resource_view, &policy.resource_view))
            .cloned();
        let fresh;
        let (by_kind, ids) = match cached.as_deref() {
            Some(s) => (&s.1, &s.2),
            None => {
                fresh = self.select_resources(policy)?;
                (&fresh.0, &fresh.1)
            }
        };
        let mut withheld: BTreeSet<String> = policy
            .inherited_denials
            .as_deref()
            .cloned()
            .unwrap_or_default();
        // The selection accepted every `deny` entry, so one that does not
        // resolve names a bundle-declared harness tool outside this agent's
        // plane: withhold its name.
        for r in &policy.resource_view.deny {
            match resolve_ref(policy, r, by_kind) {
                Ok((0, id)) => withheld.extend(self.refusal_keys(&id, &by_kind[0][&id], true)),
                Ok((2, id)) => {
                    withheld.insert(id);
                }
                Ok(_) => {}
                Err(_) => withheld.extend(r.strip_prefix("harness:tool/").map(str::to_owned)),
            }
        }
        if self
            .snapshot
            .catalog
            .names_in_can_spawn(&policy.agent_id, child)
        {
            return Ok(withheld);
        }
        // One executable can have several ids: leaving one out refuses
        // nothing when this agent holds the tool under another.
        let held: BTreeSet<String> = ids[0]
            .iter()
            .flat_map(|id| self.refusal_keys(id, &by_kind[0][id], false))
            .collect();
        for (id, c) in &by_kind[0] {
            if !ids[0].contains(id) && c.view().inject.is_none() {
                let keys = self.refusal_keys(id, c, false);
                if !keys.iter().any(|k| held.contains(k)) {
                    withheld.extend(keys);
                }
            }
        }
        withheld.extend(
            by_kind[2]
                .keys()
                .filter(|id| !ids[2].contains(*id))
                .cloned(),
        );
        Ok(withheld)
    }
    /// The keys a tool candidate is refused under: its id and the harness id
    /// of the tool it runs, which a bundle-local id shares with the harness
    /// id of the same tool, and with `names` every name it is selected by,
    /// including the local id its bundle declares.
    fn refusal_keys(&self, id: &str, c: &Cand, names: bool) -> Vec<String> {
        let canon = match c.kind {
            CandKind::Local => self.bundle_local_tool(id).map(|(n, _)| n),
            _ => id.strip_prefix("harness:tool/").map(str::to_owned),
        };
        let mut keys = vec![id.to_owned()];
        if names {
            keys.push(c.short.clone());
            keys.extend(c.aliases.iter().cloned());
            keys.extend(
                self.snapshot
                    .sources
                    .values()
                    .flat_map(|s| &s.exports)
                    .filter(|e| {
                        canon.as_deref() == Some(e.canonical_name.as_str())
                            && e.permission != ToolPermission::Mcp
                    })
                    .map(|e| e.declared_id.clone()),
            );
        }
        keys.extend(canon.map(|n| format!("harness:tool/{n}")));
        keys
    }
    /// The tool a bundle-local id `bundle:<owner>/tool/<local>` runs, with
    /// the name the harness registers it under.
    fn bundle_local_tool(&self, cid: &str) -> Option<(String, ResolvedTool)> {
        let (o, l) = cid.strip_prefix("bundle:")?.split_once("/tool/")?;
        let s = self.snapshot.sources.get(&RuntimeSourceId::bundle(o))?;
        match s
            .exports
            .iter()
            .find(|e| e.declared_id == l && e.permission != ToolPermission::Mcp)
        {
            Some(e) => Some((e.canonical_name.clone(), e.resolved_tool())),
            None => {
                let r = s.owner.native_tools()?.resolve(l)?;
                Some((r.tool.name().to_owned(), r))
            }
        }
    }
    fn select_resources(
        &self,
        policy: &AgentResourcePolicy,
    ) -> BRes<([CMap; 3], [BTreeSet<String>; 3])> {
        let (bundles, srcs, masks) = (
            self.bundle_catalog(),
            &self.snapshot.sources,
            &self.snapshot.masks,
        );
        let mut by_kind: [CMap; 3] = Default::default();
        if let Some(bid) = policy.bundle_id.as_deref() {
            let bres = |k| {
                bundles
                    .bundle_resources(bid, k)
                    .ok_or_else(|| unknown_ref(bid, "bundle namespace", bid))
            };
            if !self.is_native_bundle(bid) {
                for r in bres(ExportKind::Tool)? {
                    Cand::insert_local(&mut by_kind[0], r);
                }
            }
            for r in &policy.resource_view.allow {
                if r.starts_with("bundle:") && ref_kind(r) == Some(0) && !by_kind[0].contains_key(r)
                {
                    let (owner, res) = bundles.resolve_resource_entry(bid, ExportKind::Tool, r)?;
                    if owner != bid {
                        return Err(BE::ResourceNotInPlane {
                            bundle_id: bid.into(),
                            reference: r.clone(),
                            plane: policy.plane.as_str().into(),
                        });
                    }
                    Cand::insert_local(&mut by_kind[0], res);
                }
            }
            let sk_res = bres(ExportKind::Skill)?;
            if !sk_res.is_empty() {
                let src = srcs.get(&RuntimeSourceId::bundle(bid)).ok_or_else(|| {
                    invalid(bid, "prepared Skill contributions were not published")
                })?;
                let prep: BTreeMap<_, _> =
                    sk_res.iter().map(|r| (r.stable_id.as_str(), r)).collect();
                if prep.len() != src.skills.len() {
                    return Err(invalid(
                        bid,
                        "published Skill contributions do not match prepared resources",
                    ));
                }
                for sk in &src.skills {
                    let r = prep.get(sk.stable_id.as_str()).ok_or_else(|| {
                        invalid(
                            bid,
                            format!("published Skill `{}` not prepared", sk.stable_id),
                        )
                    })?;
                    if (r.local_id.as_str(), r.digest.as_str(), &r.aliases)
                        != (sk.local_id.as_str(), sk.digest.as_str(), &sk.aliases)
                    {
                        return Err(invalid(
                            bid,
                            format!(
                                "published Skill `{}` differs from prepared bytes",
                                sk.stable_id
                            ),
                        ));
                    }
                    Cand::insert(
                        &mut by_kind[1],
                        sk.local_id.clone(),
                        sk.stable_id.clone(),
                        sk.aliases.clone(),
                        true,
                        CandKind::Skill(sk.entry.clone()),
                    );
                }
            }
            for r in bres(ExportKind::Mcp)? {
                Cand::insert_local(&mut by_kind[2], r);
            }
        }
        let hsrc = |s: &RuntimeSource| {
            s.id.kind != RuntimeSourceKind::Bundle || self.is_agentless_bundle(&s.id.configured_id)
        };
        let snap = match policy.plane {
            AgentToolPlane::InternalPublic => &self.snapshot.basic_tools,
            AgentToolPlane::Full => &self.snapshot.tools,
        };
        let winners: HashMap<&str, &str> = masks
            .iter()
            .filter(|(b, w)| b != w)
            .map(|(b, w)| (w.as_str(), b.as_str()))
            .collect();
        let mut excl = BTreeSet::new();
        for s in srcs.values() {
            let h = hsrc(s);
            for e in &s.exports {
                if e.permission == ToolPermission::Mcp || !h {
                    excl.insert(e.canonical_name.as_str());
                }
            }
        }
        let ents = snap.canonical_tools();
        let pool: BTreeSet<_> = ents.iter().map(|(n, _)| n.clone()).collect();
        for (name, mut res) in ents {
            if excl.contains(name.as_str())
                || masks
                    .get(name.as_str())
                    .is_some_and(|w| w != &name && pool.contains(w))
            {
                continue;
            }
            let short = match winners.get(name.as_str()) {
                Some(&bare) => {
                    res.tool = Arc::new(NamedTool::new(bare.to_owned(), res.tool));
                    bare.to_owned()
                }
                None => name.clone(),
            };
            let kind = CandKind::Tool(res, snap.view_flags(&name));
            Cand::insert(
                &mut by_kind[0],
                short,
                format!("harness:tool/{name}"),
                snap.aliases_for_canonical(&name),
                false,
                kind,
            );
        }
        if policy.plane == AgentToolPlane::Full {
            for e in self.skills() {
                Cand::insert(
                    &mut by_kind[1],
                    e.name.clone(),
                    format!("harness:skill/{}", e.name),
                    Vec::new(),
                    false,
                    CandKind::Skill(e.clone()),
                );
            }
            for s in srcs.values() {
                let al = s.id.kind == RuntimeSourceKind::Bundle
                    && self.is_agentless_bundle(&s.id.configured_id);
                if s.id.kind == RuntimeSourceKind::Plugin || al {
                    for sk in s
                        .skills
                        .iter()
                        .filter(|sk| al || !sk.stable_id.starts_with("bundle:"))
                    {
                        Cand::insert(
                            &mut by_kind[1],
                            sk.local_id.clone(),
                            sk.stable_id.clone(),
                            sk.aliases.clone(),
                            false,
                            CandKind::Skill(sk.entry.clone()),
                        );
                    }
                }
            }
            for ex in srcs
                .values()
                .filter(|s| hsrc(s))
                .flat_map(|s| &s.exports)
                .filter(|e| e.permission == ToolPermission::Mcp)
            {
                let mut aliases: Vec<_> = ex
                    .aliases
                    .iter()
                    .filter(|a| {
                        masks
                            .get(a.as_str())
                            .is_none_or(|w| w == &ex.canonical_name)
                    })
                    .cloned()
                    .collect();
                let mut res = ex.resolved_tool();
                let short = match winners.get(ex.canonical_name.as_str()) {
                    Some(&bare) => {
                        aliases.retain(|a| a != bare);
                        res.tool = Arc::new(NamedTool::new(bare.to_owned(), res.tool));
                        bare.to_owned()
                    }
                    None => ex.canonical_name.clone(),
                };
                Cand::insert(
                    &mut by_kind[2],
                    short,
                    format!("harness:mcp/{}", ex.canonical_name),
                    aliases,
                    false,
                    CandKind::Mcp(res),
                );
            }
        }
        let (bid, view) = (policy.scope_label(), &policy.resource_view);
        // Harness skills that only `harness:skill/*` selects.
        let mut wildcard_harness_skills = BTreeSet::new();
        let mut sel: [BTreeSet<String>; 3] = if view.allow.is_empty() {
            std::array::from_fn(|k| by_kind[k].keys().cloned().collect())
        } else {
            let mut allow: [BTreeSet<String>; 3] = Default::default();
            let mut all_skills = false;
            for r in &view.allow {
                if r == ALL_SKILLS {
                    all_skills = true;
                    continue;
                }
                let (k, c) = match resolve_ref(policy, r, &by_kind) {
                    Ok(h) => h,
                    // No such tool here, for one because the bundle that
                    // provides it is not installed: there is nothing to
                    // allow. Unlike a `deny`, skipping it grants nothing.
                    Err(BE::UnknownResourceReference { .. }) if r.starts_with("harness:tool/") => {
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                allow[k].insert(c);
            }
            if all_skills {
                wildcard_harness_skills = by_kind[1]
                    .iter()
                    .filter(|(id, c)| !c.local && !allow[1].contains(*id))
                    .map(|(id, _)| id.clone())
                    .collect();
                allow[1].extend(by_kind[1].keys().cloned());
            }
            allow
        };
        let mut inj = Vec::new();
        for (id, c) in &by_kind[0] {
            let want = !sel[0].contains(id)
                && match c.view().inject {
                    Some(ToolViewInject::Always) => true,
                    Some(ToolViewInject::SpawnRights) => policy.spawn_rights,
                    None => false,
                };
            if !want || view.aliases.contains_key(c.short.as_str()) {
                continue;
            }
            let claimed = [0, 2].into_iter().any(|k| {
                sel[k]
                    .iter()
                    .filter_map(|x| by_kind[k].get(x))
                    .any(|x| x.short == c.short || x.aliases.iter().any(|a| a == &c.short))
            });
            if !claimed {
                inj.push(id.clone());
            }
        }
        sel[0].extend(inj);
        for r in &view.deny {
            let (k, c) = match resolve_ref(policy, r, &by_kind) {
                Ok(h) => h,
                Err(BE::UnknownResourceReference { .. })
                    if r.strip_prefix("harness:tool/").is_some_and(|n| {
                        self.place.known_bundle_tools.contains(n)
                            || bundles
                                .bundles()
                                .iter()
                                .any(|b| b.tools().iter().any(|t| t.local_id == n))
                    }) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            };
            if k == 0
                && let Some(cand) = by_kind[0].get(&c).filter(|x| x.view().undeniable)
            {
                return Err(invalid(
                    bid,
                    format!(
                        "resource_view.deny `{r}` removes `{}`, which is `view.undeniable`",
                        cand.short
                    ),
                ));
            }
            sel[k].remove(&c);
        }
        // Harness skills are served by the skill tool. Without it the
        // wildcard selects only the agent's own skills.
        if !sel[0].contains("harness:tool/skill") {
            sel[1].retain(|id| !wildcard_harness_skills.contains(id));
        }
        if !policy.spawn_rights {
            sel[0].retain(|id| {
                by_kind[0]
                    .get(id)
                    .is_none_or(|c| c.view().inject != Some(ToolViewInject::SpawnRights))
            });
        }
        Ok((by_kind, sel))
    }
    pub fn semantic_fingerprint_v1(&self, permission: &PermissionPlane) -> Option<[u8; 32]> {
        let cat = self.snapshot.catalog.semantic_identity_v1()?;
        let perm = permission.semantic_identity_v1()?;
        let mut e = Enc::new(b"hya.core.runtime-semantic-fingerprint/v2");
        enc!(e; 1 => bytes(&cat), 2 => count(0));
        e.tag(3);
        e.tools(&self.snapshot.basic_tools)?;
        e.tag(4);
        e.tools(&self.snapshot.tools)?;
        e.tag(5);
        e.skills(self.skills())?;
        enc!(e; 6 => count(self.snapshot.sources.len()));
        for (id, src) in &self.snapshot.sources {
            enc!(e; 1 => kind(id.kind), 2 => str(&id.configured_id), 3 => bytes(&src.declaration_digest), 4 => map(&src.resources, Enc::json), 5 => count(src.skills.len()));
            for sk in &src.skills {
                enc!(e; 1 => str(&sk.stable_id), 2 => str(&sk.local_id), 3 => strs(sk.aliases.clone()), 4 => str(&sk.digest), 5 => str(&sk.content));
                e.tag(6);
                e.skills(std::slice::from_ref(&sk.entry))?;
            }
            enc!(e; 6 => count(src.exports.len()));
            for ex in &src.exports {
                let exp = dispatch_id(src, ex);
                if self
                    .snapshot
                    .tools
                    .dispatch_identity_v1(&ex.canonical_name)?
                    != exp
                {
                    return None;
                }
                enc!(e; 1 => str(&ex.declared_id), 2 => str(&ex.canonical_name), 3 => perm(ex.permission), 4 => strs(ex.aliases.clone()), 5 => bytes(&exp));
            }
        }
        enc!(e; 7 => bytes(&perm));
        let cfg = &self.agent_model_configuration;
        if !cfg.builtin.is_empty() || cfg.bundles.values().any(|m| !m.is_empty()) {
            e.tag(8);
            enc!(e; 1 => map(&cfg.builtin, Enc::model), 2 => count(cfg.bundles.len()));
            for (bid, ms) in &cfg.bundles {
                e.str(bid);
                e.map(ms, Enc::model);
            }
        }
        if let Some(models) = &self.session_agent_models {
            enc!(e; 9 => map(models, Enc::model));
        }
        Some(Sha256::digest(e.0).into())
    }
}

impl CompiledResourceView {
    pub fn visitor(tools: Vec<ResolvedTool>) -> Self {
        let tools: BTreeMap<_, _> = tools
            .into_iter()
            .map(|r| (r.tool.name().to_owned(), r))
            .collect();
        Self {
            schemas: tools.values().map(|r| r.tool.schema()).collect(),
            tools,
            advertise: BTreeSet::new(),
            undeniable: BTreeSet::new(),
            skills: Arc::default(),
            skill_facade_selected: false,
        }
    }
    getters!(pub skills -> &[SkillCatalogEntry] : skills;);
    pub fn advertises(&self, n: &str) -> bool {
        self.advertise.is_empty() || self.advertise.contains(n) || self.undeniable.contains(n)
    }
    pub fn tool_schemas(&self) -> Vec<ToolSchema> {
        self.schemas.clone()
    }
    pub fn has_tool_permission(&self, p: ToolPermission) -> bool {
        self.tools.values().any(|r| r.permission == p)
    }
    pub fn resolve_tool(&self, n: &str) -> Option<ResolvedTool> {
        self.tools.get(n).cloned()
    }
    pub fn skill_plane(&self) -> SkillPlane {
        SkillPlane::from_snapshot(self.skills.clone())
    }
    pub fn directory_skills_prompt_section(&self) -> Option<String> {
        skill_index(
            "Skills found at session start; use the skill tool to load a current skill:",
            self.skills
                .iter()
                .filter(|e| e.origin != SkillCatalogOrigin::Virtual && !e.disable_model_invocation),
        )
    }
    pub fn skills_prompt_section(&self) -> Option<String> {
        let sks: Vec<_> = self
            .skills
            .iter()
            .filter(|e| !e.disable_model_invocation)
            .cloned()
            .collect();
        if sks.is_empty() {
            return None;
        }
        if self.skill_facade_selected {
            return skill_index(
                "These skills are available on demand; read the named SKILL.md when relevant:",
                sks.iter()
                    .filter(|e| e.origin == SkillCatalogOrigin::Virtual),
            );
        }
        let mut s = "The following skills are embedded in full because no skill tool is available:"
            .to_string();
        for (e, sp) in group_skills(&sks) {
            let _ = write!(
                s,
                "\n\n## {}\n{}\n\n{}",
                fmt_sp(&sp),
                e.description,
                e.content
            );
        }
        Some(s)
    }
}

impl Cand {
    fn view(&self) -> ToolViewFlags {
        match self.kind {
            CandKind::Tool(_, v) => v,
            _ => ToolViewFlags::default(),
        }
    }
    fn insert(
        m: &mut CMap,
        short: String,
        qual: String,
        aliases: Vec<String>,
        local: bool,
        kind: CandKind,
    ) {
        m.insert(
            qual.clone(),
            Cand {
                short,
                qual,
                aliases,
                local,
                kind,
            },
        );
    }
    fn insert_local(m: &mut CMap, r: &PreparedResource) {
        Self::insert(
            m,
            r.local_id.clone(),
            r.stable_id.clone(),
            r.aliases.clone(),
            true,
            CandKind::Local,
        );
    }
}

struct UriReadTool(Arc<dyn Tool>, Arc<SMap>);
impl UriReadTool {
    fn list(&self) -> String {
        self.1
            .keys()
            .map(|s| format!("`{s}://`"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}
impl Tool for UriReadTool {
    fn name(&self) -> &str {
        "read"
    }
    fn result_policy(&self) -> ToolResultPolicy {
        self.0.result_policy()
    }
    fn schema(&self) -> ToolSchema {
        let mut desc = "Read a URI resource. This agent has no file access: `path` must use one of these schemes.".to_string();
        for (sc, about) in self.1.iter() {
            let _ = write!(desc, "\n- `{sc}://`: {about}");
        }
        ToolSchema {
            name: ToolName::new("read"),
            description: desc,
            output_schema: None,
            input_schema: json!({
                "type": "object", "additionalProperties": false,
                "properties": {"path": {"type": "string", "description": format!("A URI with one of {}", self.list())}},
                "required": ["path"]
            }),
        }
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            let path = input
                .get("path")
                .or_else(|| input.get("filePath"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            if !path
                .split_once("://")
                .is_some_and(|(s, _)| self.1.contains_key(s))
            {
                return Err(ToolError::Input(format!(
                    "`{path}` is not a URI this agent can read: its `read` serves only {} and has no file access",
                    self.list()
                )));
            }
            self.0.execute(ctx, json!({ "path": path })).await
        })
    }
}

struct Enc(Vec<u8>);
impl Enc {
    fn new(domain: &[u8]) -> Self {
        let mut e = Self(Vec::new());
        e.bytes(domain);
        e
    }
    fn tag(&mut self, t: u8) {
        self.0.push(t);
    }
    fn count(&mut self, n: usize) {
        self.0.extend_from_slice(&(n as u64).to_be_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.count(b.len());
        self.0.extend_from_slice(b);
    }
    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }
    fn model(&mut self, m: &ModelRef) {
        self.str(m.as_str());
    }
    fn strs(&mut self, mut xs: Vec<String>) {
        xs.sort();
        self.count(xs.len());
        for x in xs {
            self.str(&x);
        }
    }
    fn map<V>(&mut self, m: &BTreeMap<String, V>, f: impl Fn(&mut Self, &V)) {
        self.count(m.len());
        for (k, v) in m {
            self.str(k);
            f(self, v);
        }
    }
    fn opt<T>(&mut self, v: Option<T>, f: impl FnOnce(&mut Self, T)) {
        match v {
            None => self.tag(0),
            Some(x) => {
                self.tag(1);
                f(self, x);
            }
        }
    }
    fn perm(&mut self, p: ToolPermission) {
        self.tag(match p {
            ToolPermission::ReadOnly => 0,
            ToolPermission::Task => 1,
            ToolPermission::Tool => 2,
            ToolPermission::Command => 3,
            ToolPermission::Mcp => 4,
        });
    }
    fn kind(&mut self, k: RuntimeSourceKind) {
        self.tag(match k {
            RuntimeSourceKind::Mcp => 0,
            RuntimeSourceKind::Plugin => 1,
            RuntimeSourceKind::Bundle => 2,
        });
    }
    fn json(&mut self, v: &Value) {
        match v {
            Value::Null => self.tag(0),
            Value::Bool(b) => {
                self.tag(1);
                self.tag(u8::from(*b));
            }
            Value::Number(n) => {
                self.tag(2);
                self.str(&n.to_string());
            }
            Value::String(s) => {
                self.tag(3);
                self.str(s);
            }
            Value::Array(xs) => {
                self.tag(4);
                self.count(xs.len());
                for x in xs {
                    self.json(x);
                }
            }
            Value::Object(m) => {
                self.tag(5);
                let mut es: Vec<_> = m.iter().collect();
                es.sort_by(|a, b| a.0.cmp(b.0));
                self.count(es.len());
                for (k, x) in es {
                    self.str(k);
                    self.json(x);
                }
            }
        }
    }
    fn tools(&mut self, snap: &ToolRegistrySnapshot) -> Option<()> {
        let mut ts = snap.canonical_tools();
        ts.sort_by(|a, b| a.0.cmp(&b.0));
        self.count(ts.len());
        for (name, res) in ts {
            let (s, di) = (res.tool.schema(), snap.dispatch_identity_v1(&name)?);
            enc!(self;
                1 => str(&name), 2 => perm(res.permission), 3 => str(s.name.as_str()),
                4 => str(&s.description), 5 => json(&s.input_schema),
                6 => opt(s.output_schema.as_ref(), Self::json),
                7 => bytes(&di), 8 => strs(snap.aliases_for_canonical(&name))
            );
        }
        Some(())
    }
    fn skills(&mut self, skills: &[SkillCatalogEntry]) -> Option<()> {
        self.count(skills.len());
        for s in skills {
            let (p, d, dig): (_, _, [u8; 32]) = (
                s.path.to_str()?,
                s.dir.to_str()?,
                Sha256::digest(s.content.as_bytes()).into(),
            );
            enc!(self;
                1 => str(&s.name), 2 => str(&s.description), 3 => bytes(&dig),
                4 => strs(s.allowed_tools.clone()), 5 => opt(s.model.as_deref(), Self::str),
                6 => str(p), 7 => str(d)
            );
        }
        Some(())
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
fn inv(msg: impl Into<String>) -> RRE {
    RRE::InvalidCandidate(msg.into())
}
fn next_gen(last: &mut ConfigGeneration) -> RefRes<ConfigGeneration> {
    let n = last.checked_next().ok_or(RRE::GenerationExhausted)?;
    *last = n;
    Ok(n)
}
fn unknown_ref(bid: &str, kind: &str, r: &str) -> BE {
    BE::UnknownResourceReference {
        bundle_id: bid.into(),
        kind: kind.into(),
        reference: r.into(),
    }
}
fn invalid(bid: &str, detail: impl Into<String>) -> BE {
    BE::InvalidManifest {
        source_name: bid.into(),
        detail: detail.into(),
    }
}
fn coll(bid: &str, name: String) -> BE {
    BE::NamespaceCollision {
        bundle_id: bid.into(),
        name,
    }
}
fn is_model_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
fn snap_scheme_chain(snap: &RuntimeSnapshot, scheme: &str) -> Vec<(String, String)> {
    snap.sources
        .values()
        .filter_map(|s| {
            s.schemas
                .iter()
                .find(|c| c.scheme == scheme)
                .map(|c| (s.id.to_string(), c.canonical_tool.clone()))
        })
        .collect()
}
fn snap_bundle_apis(snap: &RuntimeSnapshot, bid: &str) -> Option<SourceApis> {
    snap.directory.apis(bid)
}
fn snap_published_apis(snap: &RuntimeSnapshot) -> Vec<PublishedBundleApis> {
    let active = &snap.directory;
    snap.sources
        .iter()
        .filter(|(id, _)| {
            id.kind == RuntimeSourceKind::Bundle && active.contains(id.configured_id())
        })
        .filter_map(|(id, s)| {
            s.apis.as_ref().map(|a| PublishedBundleApis {
                bundle: id.configured_id().into(),
                apis: a.apis.clone(),
            })
        })
        .collect()
}
fn snap_permission_modes(snap: &RuntimeSnapshot) -> Vec<PublishedPermissionMode> {
    let active = &snap.directory;
    snap.sources
        .iter()
        .filter(|(id, _)| {
            id.kind == RuntimeSourceKind::Bundle && active.contains(id.configured_id())
        })
        .flat_map(|(id, s)| {
            let b = id.configured_id();
            s.permission_modes
                .iter()
                .map(move |m| PublishedPermissionMode {
                    id: format!("{b}/{}", m.id),
                    title: m.title.clone(),
                    description: m.description.clone(),
                    source: b.into(),
                })
        })
        .collect()
}
fn dispatch_id(src: &RuntimeSource, ex: &RuntimeSourceExport) -> [u8; 32] {
    let mut e = Enc::new(b"hya.core.runtime-source-dispatch/v1");
    enc!(e;
        1 => kind(src.id.kind), 2 => str(&src.id.configured_id), 3 => bytes(&src.declaration_digest),
        4 => map(&src.resources, Enc::json), 5 => str(&ex.declared_id), 6 => str(&ex.canonical_name)
    );
    Sha256::digest(e.0).into()
}
fn fmt_sp(sp: &[String]) -> String {
    match sp {
        [] => String::new(),
        [only] => only.clone(),
        [first, rest @ ..] => format!("{first} (also: {})", rest.join(", ")),
    }
}
fn skill_index<'a>(
    header: &str,
    skills: impl IntoIterator<Item = &'a SkillCatalogEntry>,
) -> Option<String> {
    let gs = group_skills(skills);
    (!gs.is_empty()).then(|| {
        let mut s = header.to_string();
        for (e, sp) in gs {
            let _ = write!(s, "\n- {}: {}", fmt_sp(&sp), e.description);
        }
        s
    })
}
/// `resource_view.allow` entry that selects every skill in the agent's plane.
const ALL_SKILLS: &str = "harness:skill/*";
fn ref_kind(r: &str) -> Option<usize> {
    let k = if let Some(rest) = r.strip_prefix("harness:") {
        rest.split_once('/')?.0
    } else {
        let mut p = r.strip_prefix("bundle:")?.rsplitn(3, '/');
        let (l, k, b) = (p.next()?, p.next()?, p.next()?);
        if l.is_empty() || k.is_empty() || b.is_empty() {
            return None;
        }
        k
    };
    match k {
        "tool" => Some(0),
        "skill" => Some(1),
        "mcp" => Some(2),
        _ => None,
    }
}
fn resolve_ref(
    policy: &AgentResourcePolicy,
    r: &str,
    by_kind: &[CMap; 3],
) -> BRes<(usize, String)> {
    let bid = policy.scope_label();
    if r.starts_with("harness:") || r.starts_with("bundle:") {
        let k = ref_kind(r).ok_or_else(|| unknown_ref(bid, "resource", r))?;
        if r.starts_with("harness:") && policy.plane == AgentToolPlane::InternalPublic && k != 0 {
            return Err(BE::ResourceNotInPlane {
                bundle_id: bid.into(),
                reference: r.into(),
                plane: policy.plane.as_str().into(),
            });
        }
        if by_kind[k].contains_key(r) {
            return Ok((k, r.into()));
        }
        // `harness:tool/<name>` also means the tool that answers to the name
        // here, such as an export that takes over a builtin's name.
        return r
            .strip_prefix("harness:tool/")
            .and_then(|n| {
                by_kind[0].iter().find(|(id, c)| {
                    id.starts_with("harness:tool/")
                        && (c.short == n || c.aliases.iter().any(|a| a == n))
                })
            })
            .map(|(id, _)| (0, id.clone()))
            .ok_or_else(|| unknown_ref(bid, KIND[k], r));
    }
    let hits: Vec<_> = by_kind
        .iter()
        .enumerate()
        .flat_map(|(k, m)| {
            m.iter()
                .filter(|(_, c)| c.short == r)
                .map(move |(id, _)| (k, id.clone()))
        })
        .collect();
    match hits.as_slice() {
        [] => Err(unknown_ref(bid, "resource", r)),
        [hit] => Ok(hit.clone()),
        _ => Err(coll(bid, r.into())),
    }
}
fn compose_scope(
    last_gen: &mut ConfigGeneration,
    base: &RuntimeSnapshot,
    ov: &ScopeOverlay,
    inherits: bool,
    key: &ScopeKey,
) -> RefRes<Arc<RuntimeSnapshot>> {
    let fail = |e| RRE::ScopeCompose {
        scope: key.to_string(),
        source: Box::new(e),
    };
    if let Some(s) = ov
        .plugin_sources
        .iter()
        .find(|s| s.id.kind != RuntimeSourceKind::Plugin)
    {
        return Err(fail(inv(format!("scope plugin {} not Plugin", s.id))));
    }
    let mut cand = RuntimeCandidate::from_snapshot(base);
    if !inherits {
        let (mut sources, bbs) = (ov.bundle_sources.clone(), base.catalog.bundles().bundles());
        for b in ov.catalog.bundles().bundles() {
            let id = RuntimeSourceId::bundle(&b.identity().id);
            let cid = id.configured_id();
            if sources.iter().all(|s| s.id != id)
                && !ov.project_bundle_dirs.contains_key(cid)
                && bbs
                    .iter()
                    .any(|i| i.identity().id == cid && i.digest() == b.digest())
                && let Some(src) = base.sources.get(&id).filter(|s| s.stateful)
            {
                sources.push(src.clone());
            }
        }
        cand.replace_catalog(Arc::clone(&ov.catalog));
        cand.replace_sources_of_kind(RuntimeSourceKind::Bundle, sources)
            .map_err(fail)?;
    }
    let plugins: Vec<_> = ov
        .plugin_sources
        .iter()
        .filter(|s| !base.sources.contains_key(&s.id))
        .cloned()
        .map(|mut s| {
            s.project_plugin = true;
            s
        })
        .collect();
    if !plugins.is_empty() {
        cand.upsert_sources(plugins).map_err(fail)?;
    }
    let g = next_gen(last_gen).map_err(fail)?;
    Ok(Arc::new(
        cand.into_snapshot(g, base.base_tools.clone())
            .map_err(fail)?,
    ))
}
fn overlay_model_cfg(base: ModelCfg, ov: &ScopeOverlay) -> ModelCfg {
    if ov.bundle_models.is_empty()
        && !ov
            .project_bundle_dirs
            .keys()
            .any(|id| base.bundles.contains_key(id))
    {
        return base;
    }
    let mut cfg = base.as_ref().clone();
    ov.project_bundle_dirs.keys().for_each(|id| {
        cfg.bundles.remove(id);
    });
    for (id, ms) in &ov.bundle_models {
        if ms.is_empty() {
            cfg.bundles.remove(id);
        } else {
            cfg.bundles.insert(id.clone(), ms.clone());
        }
    }
    Arc::new(cfg)
}
fn group_skills<'a>(
    skills: impl IntoIterator<Item = &'a SkillCatalogEntry>,
) -> Vec<(SkillCatalogEntry, Vec<String>)> {
    let mut gs: BTreeMap<String, (SkillCatalogEntry, BTreeSet<String>)> = BTreeMap::new();
    for s in skills {
        gs.entry(s.path.to_string_lossy().into_owned())
            .or_insert_with(|| (s.clone(), BTreeSet::new()))
            .1
            .insert(s.name.clone());
    }
    let mut out: Vec<_> = gs
        .into_values()
        .map(|(mut e, ns)| {
            let mut sp: Vec<_> = ns.iter().filter(|n| !n.contains(':')).cloned().collect();
            sp.extend(ns.into_iter().filter(|n| n.contains(':')));
            if let Some(p) = sp.first() {
                e.name = p.clone();
            }
            (e, sp)
        })
        .collect();
    out.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    out
}
fn assign_kind(
    bid: &str,
    ns: &str,
    k: usize,
    by_kind: &[CMap; 3],
    sel: &BTreeSet<String>,
    valias: &SMap,
    sib: Option<usize>,
) -> BRes<(SMap, BTreeSet<String>)> {
    let cands = &by_kind[k];
    let get = |id: &str| cands.get(id).ok_or_else(|| unknown_ref(bid, KIND[k], id));
    let mut owners: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for id in sel {
        owners.entry(&get(id)?.short).or_default().push(id);
    }
    let mut reserved: BTreeSet<String> = BTreeSet::new();
    for c in cands.values() {
        reserved.insert(c.short.clone());
        reserved.insert(c.qual.clone());
        if c.local {
            reserved.insert(format!("bundle:{ns}/{}/{}", KIND[k], c.short));
        }
    }
    if let Some(sk) = sib {
        for c in by_kind[sk].values() {
            reserved.insert(c.short.clone());
            reserved.insert(c.qual.clone());
        }
    }
    let (mut short_map, mut public) = (SMap::new(), SMap::new());
    for id in sel {
        let c = get(id)?;
        let os = owners.get(c.short.as_str()).map_or(&[][..], Vec::as_slice);
        let gets = if os.len() == 1 {
            true
        } else {
            let loc = os
                .iter()
                .filter(|o| cands.get(**o).is_some_and(|x| x.local))
                .count();
            if loc > 1 || os.len() - loc > 1 {
                return Err(coll(bid, c.short.clone()));
            }
            c.local
        };
        if gets {
            short_map.insert(id.clone(), c.short.clone());
            if public.insert(c.short.clone(), id.clone()).is_some() {
                return Err(coll(bid, c.short.clone()));
            }
        }
        let qp = if c.local {
            format!("bundle:{ns}/{}/{}", KIND[k], c.short)
        } else {
            c.qual.clone()
        };
        if public
            .insert(qp.clone(), id.clone())
            .is_some_and(|e| e != *id)
        {
            return Err(coll(bid, qp));
        }
    }
    for (alias, canon) in valias {
        if !sel.contains(canon) {
            return Err(unknown_ref(bid, KIND[k], canon));
        }
        if reserved.contains(alias)
            || cands.values().any(|c| c.aliases.iter().any(|a| a == alias))
            || public.get(alias).is_some_and(|id| id != canon)
        {
            return Err(BE::AliasCollision {
                bundle_id: bid.into(),
                name: alias.clone(),
            });
        }
        if let Some(s) = short_map.get(canon)
            && public.get(s).is_some_and(|id| id == canon)
        {
            public.remove(s);
        }
        public.insert(alias.clone(), canon.clone());
        reserved.insert(alias.clone());
    }
    let explicit: BTreeSet<_> = valias.values().collect();
    for id in sel.iter().filter(|id| !explicit.contains(id)) {
        for a in &get(id)?.aliases {
            if let Some(e) = public.get(a) {
                if e != id {
                    return Err(BE::AliasCollision {
                        bundle_id: bid.into(),
                        name: a.clone(),
                    });
                }
            } else {
                public.insert(a.clone(), id.clone());
            }
        }
    }
    if k == 1 {
        return Ok((public, BTreeSet::new()));
    }
    let (mut names, mut covered) = (BTreeSet::new(), BTreeSet::new());
    for (pn, cid) in &public {
        let exp = valias.get(pn) == Some(cid);
        if pn != &get(cid)?.short && !exp {
            continue;
        }
        if !is_model_name(pn) {
            if exp {
                return Err(invalid(
                    bid,
                    format!("model-facing {} name `{pn}` is invalid", KIND[k]),
                ));
            }
            continue;
        }
        if crate::tool::is_reserved_kernel_tool(pn) {
            return Err(invalid(
                bid,
                format!(
                    "{} name `{pn}` is reserved for the kernel's own tool",
                    KIND[k]
                ),
            ));
        }
        names.insert(pn.clone());
        covered.insert(cid.as_str());
    }
    if let Some(cid) = public.values().find(|id| !covered.contains(id.as_str())) {
        return Err(invalid(
            bid,
            format!(
                "selected {} `{cid}` has no provider-safe schema name",
                KIND[k]
            ),
        ));
    }
    Ok((public, names))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    struct StubTool(&'static str);
    impl Tool for StubTool {
        fn name(&self) -> &str {
            self.0
        }
        fn schema(&self) -> ToolSchema {
            crate::fixtures::tool(self.0, String::new(), json!({}))
        }
        fn execute<'a>(
            &'a self,
            _c: &'a ToolCtx,
            input: Value,
        ) -> BoxFuture<'a, Result<Value, ToolError>> {
            Box::pin(async move { Ok(input.get("path").cloned().unwrap_or(Value::Null)) })
        }
    }

    fn registry() -> RuntimeRegistry {
        let tools = crate::test_support::standard_with_stand_ins(&["read", "edit"]);
        let cat = Arc::new(
            AgentCatalog::new(Arc::new(BundleCatalog::from_entries([]).unwrap())).unwrap(),
        );
        let reg = RuntimeRegistry::new(tools, cat);
        reg.set_known_bundle_tools(crate::test_support::first_party_declared_tools());
        reg
    }

    #[test]
    fn session_source_leases_observe_replacement_and_are_local_to_a_registry() {
        let registry = || {
            let catalog =
                AgentCatalog::new(Arc::new(BundleCatalog::from_entries([]).unwrap())).unwrap();
            Arc::new(RuntimeRegistry::new(
                ToolRegistry::default(),
                Arc::new(catalog),
            ))
        };
        let sources = || {
            vec![RuntimeSource::new(
                RuntimeSourceId::new(RuntimeSourceKind::Mcp, "editor"),
                [0; 32],
                Arc::new(()),
                vec![],
            )]
        };
        let session = SessionId::new();
        let (a, b) = (registry(), registry());
        let bound =
            |reg: &RuntimeRegistry| lock(&reg.session_sources).entries.contains_key(&session);
        let first = a.lease_session_sources(session, sources());
        let other = b.lease_session_sources(session, sources());
        let second = a.lease_session_sources(session, sources());
        drop(first);
        assert!(bound(&a));
        drop(other);
        assert!(!bound(&b));
        assert!(bound(&a));
        let empty = a.lease_session_sources(session, vec![]);
        assert!(!bound(&a));
        let current = a.lease_session_sources(session, sources());
        drop((second, empty));
        assert!(bound(&a));
        drop(current);
        assert!(!bound(&a));
        let pending = a.lease_session_sources(session, sources());
        let weak = Arc::downgrade(&a);
        drop(a);
        assert!(weak.upgrade().is_none());
        drop(pending);
    }

    #[test]
    fn empty_registry_does_not_enable_executable_tools() {
        let catalog = Arc::new(
            AgentCatalog::new(Arc::new(BundleCatalog::from_entries([]).unwrap())).unwrap(),
        );
        let registry = RuntimeRegistry::new(ToolRegistry::default(), catalog);
        let bound = registry.bind_turn(Path::new("/synthetic")).unwrap();
        for name in ["bash", "job", "skill"] {
            assert!(bound.tools().resolve(name).is_none(), "implicit {name}");
        }
    }

    #[test]
    fn a_pin_for_another_scope_never_selects_its_settings_or_authority() {
        let registry = registry();
        let other = CatalogScope::Directory("/other".into());
        let requested = CatalogScope::Directory("/requested".into());
        let mut overlay = ScopeOverlay::new(registry.base_catalog());
        overlay.trusted_skill_roots = Some(vec![]);
        overlay
            .project_bundle_dirs
            .insert("test/demo".into(), "/other/demo".into());
        registry.publish_scope(other.key(), overlay).unwrap();
        let pin = registry.pin_catalog_scope(other.key());
        let work = Path::new("/requested/sub");
        assert!(
            registry
                .bind_for_engine(&requested, work, true, pin.clone(), false)
                .is_err()
        );
        let b = registry
            .bind_for_engine(&requested, work, false, pin, false)
            .unwrap();
        assert_eq!(b.scope(), &requested);
        assert_eq!(b.workdir(), work);
        assert!(b.project_bundle_dirs().is_empty());
        assert!(b.trusted_skill_roots().is_none());
        assert_eq!(b.scope_pin().unwrap().key(), &other.key());
    }

    #[test]
    fn scope_settings_are_shared_per_publication_and_stable_after_replacement() {
        let r = registry();
        let w = Path::new("/area");
        let scope = CatalogScope::Directory(w.into());
        let publish = |dir: &str| {
            let mut overlay = ScopeOverlay::new(r.base_catalog());
            overlay
                .project_bundle_dirs
                .insert("test/demo".into(), dir.into());
            r.publish_scope(scope.key(), overlay).unwrap();
        };
        publish("/v1");
        let first = r.bind_turn(w).unwrap();
        let second = r.bind_scoped(&scope, w).unwrap();
        assert!(std::ptr::eq(
            first.project_bundle_dirs(),
            second.project_bundle_dirs()
        ));
        let moved = first.with_workdir("/area/sub".into());
        assert_eq!(moved.scope(), &scope);
        assert_eq!(moved.scope_pin().unwrap().key(), &scope.key());
        assert_eq!(moved.workdir(), Path::new("/area/sub"));
        publish("/v2");
        assert_eq!(
            r.bind_turn(w).unwrap().project_bundle_dirs()["test/demo"],
            Path::new("/v2")
        );
        assert_eq!(moved.project_bundle_dirs()["test/demo"], Path::new("/v1"));
    }

    #[test]
    fn clearing_session_models_restores_the_unmodified_fingerprint() {
        let bound = registry().bind_turn(Path::new("/work")).unwrap();
        let permission = PermissionPlane::new(crate::tool::PermissionPolicy::default()).0;
        let before = bound.semantic_fingerprint_v1(&permission).unwrap();
        let overlaid = bound.clone().with_session_agent_models(BTreeMap::from([(
            crate::BARE_AGENT_ID.into(),
            ModelRef::new("test/model"),
        )]));
        assert_ne!(Some(before), overlaid.semantic_fingerprint_v1(&permission));
        assert!(bound.session_agent_model(crate::BARE_AGENT_ID).is_none());
        let cleared = overlaid.with_session_agent_models(BTreeMap::new());
        assert!(cleared.session_agent_model(crate::BARE_AGENT_ID).is_none());
        assert_eq!(Some(before), cleared.semantic_fingerprint_v1(&permission));
    }

    #[test]
    fn skillless_bind_keeps_the_workdir_skills_published() {
        let r = registry();
        let w = Path::new("/synthetic");
        let s = CatalogScope::Directory(w.into());
        let skill = SkillCatalogEntry {
            name: "example".into(),
            description: String::new(),
            content: String::new(),
            allowed_tools: vec![],
            model: None,
            path: w.join("SKILL.md"),
            dir: w.into(),
            origin: SkillCatalogOrigin::Filesystem,
            disable_model_invocation: false,
        };
        let b = r.bind_scoped_with_skills(&s, w, || vec![skill]).unwrap();
        assert_eq!(b.skills().len(), 1);
        let before = (r.publication_generation(), r.binding_revision());
        let metadata = r.bind_for_engine(&s, w, false, None, false).unwrap();
        assert!(metadata.skills().is_empty());
        assert_eq!(before, (r.publication_generation(), r.binding_revision()));
        assert_eq!(r.active().skills.get(w).map(|s| s.len()), Some(1));
    }

    #[test]
    fn source_masking_protected_names_and_schemes() {
        let reg = registry();
        let src_a = RuntimeSource::new(
            RuntimeSourceId::plugin("alpha"),
            [1; 32],
            Arc::new(()),
            vec![RuntimeSourceExport::tool(
                "e",
                "alpha__edit",
                vec!["edit".into()],
                Arc::new(StubTool("alpha__edit")),
                ToolPermission::Tool,
            )],
        )
        .with_schemas(vec![SourceSchema {
            scheme: "db".into(),
            canonical_tool: "alpha__edit".into(),
            writable: false,
        }]);
        let src_b = RuntimeSource::new(
            RuntimeSourceId::plugin("beta"),
            [2; 32],
            Arc::new(()),
            vec![RuntimeSourceExport::tool(
                "e",
                "beta__edit",
                vec!["edit".into()],
                Arc::new(StubTool("beta__edit")),
                ToolPermission::Tool,
            )],
        )
        .with_schemas(vec![SourceSchema {
            scheme: "db".into(),
            canonical_tool: "beta__edit".into(),
            writable: true,
        }]);
        reg.refresh(|c| c.upsert_sources(vec![src_a, src_b]))
            .unwrap();
        let b = reg.bind_turn(Path::new(".")).unwrap();
        assert_eq!(
            b.masks().get("edit").map(String::as_str),
            Some("beta__edit")
        );
        assert_eq!(
            b.schemes()
                .get("db")
                .map(|s| (s.canonical_tool(), s.writable())),
            Some(("beta__edit", true))
        );
        assert_eq!(b.scheme_chain("db").len(), 2);
        let bad = RuntimeSource::new(
            RuntimeSourceId::plugin("gamma"),
            [3; 32],
            Arc::new(()),
            vec![RuntimeSourceExport::tool(
                "r",
                "gamma__read",
                vec!["read".into()],
                Arc::new(StubTool("gamma__read")),
                ToolPermission::ReadOnly,
            )],
        );
        assert!(matches!(
            reg.refresh(|c| c.upsert_sources(vec![bad])),
            Err(RuntimeRefreshError::NamingConflicts(_))
        ));
    }

    #[test]
    fn compile_view_and_semantic_fingerprint_are_deterministic() {
        let reg = registry();
        let perm = PermissionPlane::new(crate::tool::PermissionPolicy::default()).0;
        let b1 = reg.bind_turn(Path::new(".")).unwrap();
        let p = b1.agent_resource_policy(crate::BARE_AGENT_ID).unwrap();
        let view = b1.compile_agent_resources(&p).unwrap();
        assert!(view.resolve_tool("read").is_some() && view.resolve_tool("edit").is_some());
        let fp1 = b1.semantic_fingerprint_v1(&perm);
        assert!(fp1.is_some());
        assert_eq!(
            fp1,
            reg.bind_turn(Path::new("."))
                .unwrap()
                .semantic_fingerprint_v1(&perm)
        );
        reg.publish_agent_model_configuration(AgentModelConfiguration {
            builtin: BTreeMap::from([(crate::BARE_AGENT_ID.into(), ModelRef::new("p/m"))]),
            bundles: BTreeMap::new(),
        });
        assert_ne!(
            fp1,
            reg.bind_turn(Path::new("."))
                .unwrap()
                .semantic_fingerprint_v1(&perm)
        );
    }

    #[tokio::test]
    async fn uri_read_tool_restricts_to_registered_schemes() {
        let tool = UriReadTool(
            Arc::new(StubTool("read")),
            Arc::new(BTreeMap::from([("doc".into(), "docs".into())])),
        );
        assert!(tool.schema().description.contains("- `doc://`: docs"));
        let ctx = ToolCtx::new(
            std::env::temp_dir(),
            PermissionPlane::new(crate::tool::PermissionPolicy::default()).0,
            tokio_util::sync::CancellationToken::new(),
        );
        assert_eq!(
            tool.execute(&ctx, json!({"path": " doc://a/b "}))
                .await
                .unwrap(),
            "doc://a/b"
        );
        assert!(matches!(
            tool.execute(&ctx, json!({"path": "/etc/passwd"})).await,
            Err(ToolError::Input(_))
        ));
    }
}
