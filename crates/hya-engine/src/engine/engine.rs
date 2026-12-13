#[cfg(test)]
mod additional_roots_tests;
mod admission;
pub(crate) mod bundle_sessions;
mod events;
mod host_runtime;
mod nested_tools;
mod permissions;
#[cfg(test)]
pub(crate) mod read_in_code_tests;
mod restore;
mod roots;
#[cfg(test)]
mod round_rebind_tests;
mod scope_binding;
mod scoped_grants;
mod session_hooks;
#[cfg(test)]
mod session_instructions_tests;
mod session_state;
mod shell;
mod stream_governor;
mod stream_round;
mod summary;
mod tool_completion;
mod tool_error;
mod turn;
mod turn_end;
mod turn_gate;
mod workspace;

use crate::core_kernel::{
    CoreError,
    kernel::{
        file_snapshot::{BatchBlobBudget, verify_restore_snapshot},
        request::{is_marker, usage_in_current_context},
        round::CompleteText,
    },
};
use crate::engine::{
    AgentEffortSource, AgentResourcePolicy, CategoryRegistry, EffectiveEffort, GenerationId,
    HookChain, RuntimeConfigUpdate, RuntimeGeneration, RuntimeRegistry, SessionGenerationInfo,
    SessionRebindError, TurnBinding, agent_catalog::AgentDefinition, agent_effort, bus::EventBus,
    hooks::NativeTextCompleteInput, resolve_effort, runtime_registry::CompiledResourceView,
    sidecar::SidecarEnvironment, tokens::TokenAccounting,
};
use crate::provider::{
    CompletionRequest, ProviderCatalogSnapshot, ProviderError, ProviderRouter, ReasoningEffort,
};
use crate::store::SessionStore;
use crate::tool::{
    AgentDef, InteractionPlane, PermissionPlane, ResolvedTool, ToolError, handle::ArtifactPlane,
};
use arc_swap::ArcSwap;
use futures::{StreamExt as _, future::BoxFuture};
use hya_native_v3_wire::domain::{
    AgentName, Envelope, Event, FileRestore, FileState, FinishCause, FinishReason, Message,
    MessageId, MessageProjection, ModelRef, OwnerRunId, Part, PartId, PartProjection, Projection,
    Role, SessionId, ToolCallId,
};
use restore::{RestorePath, selected_changes};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub(crate) use session_state::projection_workdir;
use session_state::session_workdir;
pub use {
    host_runtime::StoreHostAdapter,
    permissions::StepApprovalBatch,
    scope_binding::{BundleRefresh, CatalogScopeCacheConfig, RuntimeCatalogRefresh},
    scoped_grants::{SessionGrantChange, SessionGrantChangeKind},
    session_state::{CreateSession, MAX_SESSION_INSTRUCTIONS_BYTES},
    shell::{ClaimedUserTool, ShellTurnOutcome},
    stream_governor::{DepthAdmissionMetrics, StreamGovernorPolicy},
    turn::{
        DrivenTurn, DrivenTurnAdmission, DrivenTurnEnd, ExplicitModelRoute,
        ExplicitModelRouteCandidate, ExplicitTurnRoute, FencedSidecars,
    },
    turn_end::{DRAIN_DEADLINE, TurnDrainReport},
    turn_gate::{AdmittedTurn, TurnLease, TurnOutcome, TurnOutcomeWatch},
};

async fn authorize_tool_call(
    r: &ResolvedTool,
    input: &Value,
    perm: &permissions::ToolPermission,
    msg: MessageId,
    call: ToolCallId,
    own: bool,
) -> Result<(PermissionPlane, u64), ToolError> {
    let inv = r.invocation(input)?;
    let call = Arc::new(crate::tool::PermissionToolCall {
        call_id: call,
        tool: r.tool.name().into(),
        input: input.clone(),
    });
    loop {
        let (g, plane) = perm.view();
        let mut plane = plane.for_tool_call(msg, call.clone());
        if own {
            plane = plane.approving_own_call();
        }
        let auth = plane.authorize(&inv).await?;
        if perm.generation() == g {
            return Ok((perm.follow_approval(auth, g), g));
        }
    }
}

#[derive(Clone)]
pub(crate) struct CodeTool {
    pub(crate) name: Arc<str>,
    pub(crate) exclusive: bool,
}
#[derive(Clone, Debug, Default)]
pub struct SideCallOptions {
    pub system: Option<String>,
    pub model: Option<ModelRef>,
    pub reasoning: Option<ReasoningEffort>,
}
#[derive(Clone)]
pub struct AgentSpec {
    pub name: AgentName,
    pub model: ModelRef,
    pub system_prompt: String,
    pub workdir: PathBuf,
    pub reasoning: Option<ReasoningEffort>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ModelProbeReply {
    pub text: String,
    pub finish: Option<FinishReason>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevertOutcome {
    pub message: MessageId,
    pub files: Vec<FileRestore>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkAt {
    Head,
    Message(MessageId),
    UntilSeq(u64),
}
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ForkError {
    #[error("message not found: {0}")]
    MessageNotFound(MessageId),
    #[error("message {0} is not a user message")]
    NotUserMessage(MessageId),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevertTarget {
    LastUserMessage,
    Message(MessageId),
}
#[derive(Debug, thiserror::Error)]
pub enum RevertError {
    #[error("session not found")]
    SessionNotFound,
    #[error("session busy")]
    Busy,
    #[error("nothing to revert: the transcript has no user message")]
    NothingToRevert,
    #[error("message not found: {0}")]
    MessageNotFound(MessageId),
    #[error("message {0} is not a user message")]
    NotUserMessage(MessageId),
    #[error("message {0} is already reverted")]
    AlreadyReverted(MessageId),
    #[error("no revert to undo")]
    NoRevertPending,
    #[error("workspace restore refused: {0}")]
    Workspace(CoreError),
    #[error(transparent)]
    Core(#[from] CoreError),
}
impl From<crate::store::StoreError> for RevertError {
    fn from(e: crate::store::StoreError) -> Self {
        Self::Core(CoreError::Store(e))
    }
}

pub struct ProviderSnapshot {
    generation: u64,
    router: Arc<ProviderRouter>,
    catalog: Arc<ProviderCatalogSnapshot>,
}
impl ProviderSnapshot {
    pub fn router(&self) -> &ProviderRouter {
        &self.router
    }
    pub fn catalog(&self) -> &ProviderCatalogSnapshot {
        &self.catalog
    }
    pub(crate) fn router_arc(&self) -> &Arc<ProviderRouter> {
        &self.router
    }
    pub(crate) fn catalog_arc(&self) -> &Arc<ProviderCatalogSnapshot> {
        &self.catalog
    }
}
#[derive(Clone)]
struct ProviderSnapshots(Arc<ArcSwap<ProviderSnapshot>>);
impl ProviderSnapshots {
    fn new(router: Arc<ProviderRouter>) -> Self {
        let catalog = router.catalog_snapshot_arc().unwrap_or_else(|| {
            Arc::new(ProviderCatalogSnapshot::build(
                router.catalog(),
                Vec::new(),
                None,
            ))
        });
        Self(Arc::new(ArcSwap::from_pointee(ProviderSnapshot {
            generation: 0,
            router,
            catalog,
        })))
    }
    fn snapshot(&self) -> Arc<ProviderSnapshot> {
        self.0.load_full()
    }
}
#[derive(Default)]
struct TurnEffortFallback {
    agent_list: Option<BTreeMap<String, ReasoningEffort>>,
    agent_pref: Option<(String, Option<ReasoningEffort>)>,
    model_prefs: HashMap<String, Option<ReasoningEffort>>,
    warned: bool,
}

async fn cached_pref<T: Clone, Fut: Future<Output = Result<T, crate::store::StoreError>>>(
    timeout: Duration,
    op: &'static str,
    turn: Option<(SessionId, &mut TurnEffortFallback)>,
    read: impl FnOnce() -> Fut,
    get: impl FnOnce(&TurnEffortFallback) -> Option<&T>,
    put: impl FnOnce(&mut TurnEffortFallback, &T),
) -> Result<T, CoreError> {
    let Some((session, fb)) = turn else {
        return Ok(read().await?);
    };
    match tokio::time::timeout(timeout, read())
        .await
        .map_err(|_| crate::store::StoreError::StorageTimeout {
            operation: op,
            timeout,
        })
        .and_then(|r| r)
    {
        Ok(v) => {
            put(fb, &v);
            Ok(v)
        }
        Err(e) => {
            let Some(prev) = get(fb).filter(|_| e.is_storage_fault()).cloned() else {
                return Err(e.into());
            };
            if !fb.warned {
                fb.warned = true;
                tracing::warn!(%session, op, "effort preference store unavailable; reusing last read value for turn: {e}");
            }
            Ok(prev)
        }
    }
}

#[derive(Clone)]
pub struct SessionEngine {
    workspace_watches: crate::core_kernel::kernel::WorkspaceWatches,
    store: SessionStore,
    pure_context: bool,
    providers: ProviderSnapshots,
    generation_seq: Arc<AtomicU64>,
    generation: Arc<ArcSwap<RuntimeGeneration>>,
    model_fallbacks: HashMap<ModelRef, Vec<ModelRef>>,
    global_reasoning: Option<ReasoningEffort>,
    code_tool: Option<CodeTool>,
    model_categories: Arc<CategoryRegistry>,
    runtime: Arc<RuntimeRegistry>,
    catalog_refresh: Option<Arc<dyn RuntimeCatalogRefresh>>,
    scope_invalidations: Arc<scope_binding::ScopeInvalidations>,
    permission: PermissionPlane,
    session_permissions: Arc<permissions::SessionPermissions>,
    interaction: InteractionPlane,
    service_leases: Arc<crate::engine::service_activity::ServiceActivity>,
    artifacts: ArtifactPlane,
    bus: EventBus,
    token_accounting: TokenAccounting,
    hooks: Arc<HookChain>,
    session_bundle_hooks: Arc<session_hooks::SessionHookMap>,
    transient_state: host_runtime::TransientState,
    staged_events: host_runtime::StagedEvents,
    tool_completion: Arc<std::sync::Mutex<HashMap<SessionId, Arc<tokio::sync::Mutex<()>>>>>,
    sidecar_environment: Option<Arc<dyn SidecarEnvironment>>,
    fenced_sidecars: Arc<FencedSidecars>,
    runtime_owner: OwnerRunId,
    turn_gate: Arc<turn_gate::TurnGate>,
    stream_governor: Arc<stream_governor::StreamGovernor>,
    permission_mode_revisions: permissions::ModeRevisions,
    round_retry_waits: &'static [Duration],
    event_observers: Arc<events::EventObserverDispatcher>,
    job_sink: Arc<std::sync::OnceLock<Arc<dyn crate::tool::jobs::JobSink>>>,
}

macro_rules! getters {
    ($($vis:vis fn $fn:ident(&$self:ident $(, $a:ident: $t:ty)*) $(-> $ret:ty)? { $($body:tt)* })*) => {
        $($vis fn $fn(&$self $(, $a: $t)*) $(-> $ret)? { $($body)* })*
    };
}

macro_rules! setters {
    ($($fn:ident($field:ident: $ty:ty) $(=> $wrap:expr)?;)*) => {$(pub fn $fn(mut self, $field: $ty) -> Self { self.$field = setters!(@v $field $(, $wrap)?); self })*};
    (@v $v:ident) => { $v }; (@v $v:ident, $wrap:expr) => { ($wrap)($v) };
}

impl SessionEngine {
    /// Combine the supplied session fold with the folds of all of its descendants.
    pub async fn session_total_cost(
        &self,
        projection: &hya_native_v3_wire::domain::Projection,
    ) -> Result<hya_native_v3_wire::domain::CostTotal, CoreError> {
        let mut cost = projection.session.cost;
        if let Some(root) = projection.session.id {
            let mut visited = std::collections::HashSet::from([root]);
            let mut children = self.store.list_child_sessions(root).await?;
            while let Some(child) = children.pop() {
                if visited.insert(child) {
                    cost.merge(self.store.read_projection_shared(child).await?.session.cost);
                    children.extend(self.store.list_child_sessions(child).await?);
                }
            }
        }
        Ok(cost)
    }

    pub fn new(
        store: SessionStore,
        providers: Arc<ProviderRouter>,
        runtime: Arc<RuntimeRegistry>,
        permission: PermissionPlane,
        bus: EventBus,
    ) -> Self {
        let ((interaction, _rx), session_permissions) = (
            InteractionPlane::new(),
            Arc::<permissions::SessionPermissions>::default(),
        );
        let turn_gate = Arc::new(turn_gate::TurnGate::new(
            store.clone(),
            Arc::clone(&session_permissions.grants),
            bus.clone(),
        ));
        let providers = ProviderSnapshots::new(providers);
        let hooks = Arc::new(HookChain::default());
        let model_categories = Arc::new(CategoryRegistry::default());
        let generation_seq = Arc::new(AtomicU64::new(1));
        let generation = Arc::new(ArcSwap::from_pointee(RuntimeGeneration {
            id: 1,
            snapshot: runtime.active_snapshot(),
            providers: providers.snapshot(),
            reducers: store.current_reducer_registry(),
            model_fallbacks: Arc::default(),
            global_reasoning: None,
            compact_max_context: crate::tool::rewrite::DEFAULT_COMPACT_MAX_CONTEXT,
            bundle_session_idle: Duration::from_secs(bundle_sessions::DEFAULT_IDLE_SECS),
            code_tool: None,
            model_categories: Arc::clone(&model_categories),
            known_bundle_tools: runtime.known_bundle_tools_snapshot(),
            base_hooks: Arc::clone(&hooks),
        }));
        {
            let gen_swap = Arc::clone(&generation);
            let gen_seq = Arc::clone(&generation_seq);
            let store_obs = store.clone();
            let rt_weak = Arc::downgrade(&runtime);
            runtime.add_publish_observer(Arc::new(move |snap| {
                let next_id = gen_seq.fetch_add(1, Ordering::AcqRel) + 1;
                let reducers = store_obs.current_reducer_registry();
                let known_tools = rt_weak.upgrade().map(|r| r.known_bundle_tools_snapshot());
                gen_swap.rcu(|cur| {
                    Arc::new(RuntimeGeneration {
                        id: next_id,
                        snapshot: Arc::clone(&snap),
                        providers: Arc::clone(&cur.providers),
                        reducers: reducers.clone(),
                        model_fallbacks: Arc::clone(&cur.model_fallbacks),
                        global_reasoning: cur.global_reasoning,
                        compact_max_context: cur.compact_max_context,
                        bundle_session_idle: cur.bundle_session_idle,
                        code_tool: cur.code_tool.clone(),
                        model_categories: Arc::clone(&cur.model_categories),
                        known_bundle_tools: known_tools
                            .clone()
                            .unwrap_or_else(|| Arc::clone(&cur.known_bundle_tools)),
                        base_hooks: Arc::clone(&cur.base_hooks),
                    })
                });
            }));
        }
        Self {
            workspace_watches: Default::default(),
            store,
            providers,
            generation_seq,
            generation,
            pure_context: false,
            global_reasoning: None,
            code_tool: None,
            model_fallbacks: HashMap::new(),
            model_categories,
            runtime,
            catalog_refresh: None,
            scope_invalidations: Arc::new(scope_binding::ScopeInvalidations::new()),
            permission,
            session_permissions,
            interaction,
            service_leases: Arc::default(),
            artifacts: ArtifactPlane,
            bus,
            token_accounting: TokenAccounting::default(),
            hooks,
            session_bundle_hooks: Arc::default(),
            transient_state: Arc::default(),
            staged_events: Arc::default(),
            tool_completion: Arc::default(),
            sidecar_environment: None,
            fenced_sidecars: Arc::default(),
            runtime_owner: OwnerRunId::new(),
            turn_gate,
            stream_governor: Arc::default(),
            permission_mode_revisions: Default::default(),
            round_retry_waits: &crate::core_kernel::kernel::ROUND_RETRY_WAITS,
            event_observers: Arc::new(events::EventObserverDispatcher::new()),
            job_sink: Arc::default(),
        }
    }
    /// Attach the sink background `bash` jobs use to record their events
    /// and wake idle sessions. The first attachment wins.
    pub fn attach_job_sink(&self, sink: Arc<dyn crate::tool::jobs::JobSink>) {
        let _ = self.job_sink.set(sink);
    }
    pub fn job_sink(&self) -> Option<Arc<dyn crate::tool::jobs::JobSink>> {
        self.job_sink.get().cloned()
    }
    setters! {
        with_runtime_owner(runtime_owner: OwnerRunId); with_pure_context(pure_context: bool);
        with_sidecar_environment(sidecar_environment: Arc<dyn SidecarEnvironment>) => Some; with_fenced_sidecars(fenced_sidecars: Arc<FencedSidecars>);
        with_catalog_refresh(catalog_refresh: Arc<dyn RuntimeCatalogRefresh>) => Some; with_interaction(interaction: InteractionPlane);
        with_token_accounting(token_accounting: TokenAccounting); with_round_retry_waits(round_retry_waits: &'static [Duration]);
    }
    fn sync_builder_generation(&self) {
        self.generation.rcu(|cur| {
            Arc::new(RuntimeGeneration {
                id: cur.id,
                snapshot: Arc::clone(&cur.snapshot),
                providers: Arc::clone(&cur.providers),
                reducers: cur.reducers.clone(),
                model_fallbacks: Arc::new(self.model_fallbacks.clone()),
                global_reasoning: self.global_reasoning,
                compact_max_context: cur.compact_max_context,
                bundle_session_idle: cur.bundle_session_idle,
                code_tool: self.code_tool.clone(),
                model_categories: Arc::clone(&self.model_categories),
                known_bundle_tools: Arc::clone(&cur.known_bundle_tools),
                base_hooks: Arc::clone(&self.hooks),
            })
        });
    }
    pub fn with_model_categories(mut self, model_categories: Arc<CategoryRegistry>) -> Self {
        self.model_categories = model_categories;
        self.sync_builder_generation();
        self
    }
    pub fn with_global_reasoning(mut self, global_reasoning: Option<ReasoningEffort>) -> Self {
        self.global_reasoning = global_reasoning;
        self.sync_builder_generation();
        self
    }
    pub fn with_compact_max_context(self, compact_max_context: u32) -> Self {
        self.generation.rcu(|cur| {
            Arc::new(RuntimeGeneration {
                compact_max_context,
                ..cur.as_ref().clone()
            })
        });
        self
    }
    pub fn with_hook_chain(mut self, hooks: HookChain) -> Self {
        self.hooks = Arc::new(hooks);
        self.sync_builder_generation();
        self
    }
    /// Wait-free read of the current published runtime generation ID.
    #[must_use]
    pub fn current_generation_id(&self) -> GenerationId {
        self.generation.load().id
    }
    /// Wait-free snapshot of the current published [`RuntimeGeneration`].
    #[must_use]
    pub fn current_generation(&self) -> Arc<RuntimeGeneration> {
        self.generation.load_full()
    }
    /// Return generation isolation metadata for `session` (resolving child
    /// sessions to their root tree).
    #[must_use]
    pub fn session_generation_info(&self, session: SessionId) -> SessionGenerationInfo {
        let latest_generation = self.current_generation_id();
        match self.turn_gate.bundle_sessions.generation_state(session) {
            Some((runtime_generation, reload_pending)) => SessionGenerationInfo {
                runtime_generation,
                latest_generation,
                reload_pending,
            },
            None => SessionGenerationInfo {
                runtime_generation: latest_generation,
                latest_generation,
                reload_pending: false,
            },
        }
    }
    /// Return the [`RuntimeGeneration`] pinned to `session`'s root tree, if pinned.
    #[must_use]
    pub fn pinned_generation(&self, session: SessionId) -> Option<Arc<RuntimeGeneration>> {
        let root = self
            .turn_gate
            .bundle_sessions
            .known_root(session)
            .unwrap_or(session);
        self.turn_gate.bundle_sessions.pinned_generation(root)
    }
    /// Resolve the active [`RuntimeGeneration`] for `session`, falling back to
    /// the current published generation if unpinned or `None`.
    #[must_use]
    pub fn generation_for_session(&self, session: Option<SessionId>) -> Arc<RuntimeGeneration> {
        session
            .and_then(|s| self.pinned_generation(s))
            .unwrap_or_else(|| self.current_generation())
    }
    /// Rebind `session`'s root tree to the latest [`RuntimeGeneration`] if idle
    /// (`active_work == 0`); if busy, marks `reload_pending` and returns
    /// [`SessionRebindError::Busy`].
    pub fn rebind_session_generation(
        &self,
        session: SessionId,
    ) -> Result<(u64, u64), SessionRebindError> {
        let latest = self.current_generation();
        let (prev, new_id, members) = self
            .turn_gate
            .bundle_sessions
            .rebind_generation(session, Arc::clone(&latest))
            .ok_or(SessionRebindError::Busy)?;
        for member in members {
            self.store.pin_session_reducers(member, latest.reducers());
        }
        Ok((prev, new_id))
    }
    /// Mark `session`'s root tree to rotate to the latest [`RuntimeGeneration`]
    /// on its next turn start once idle.
    pub fn mark_rebind_on_next_start(&self, session: SessionId) {
        self.turn_gate
            .bundle_sessions
            .mark_rebind_on_next_start(session);
    }
    /// Root session IDs whose pinned generation currently has active work
    /// (turns, subagents, service leases, or scoped API work).
    #[must_use]
    pub fn pinned_active_roots(&self) -> HashSet<SessionId> {
        self.turn_gate.bundle_sessions.active_roots()
    }
    /// Wait-free lookup of the [`ProviderRouter`] belonging to `session`'s
    /// pinned generation (or the latest published generation when `None` or unpinned).
    #[must_use]
    pub fn provider_router_for_session(&self, session: Option<SessionId>) -> Arc<ProviderRouter> {
        Arc::clone(self.generation_for_session(session).provider_router())
    }
    /// Atomically publish updated runtime configuration fields into a new
    /// [`RuntimeGeneration`] without disturbing pinned sessions.
    pub fn publish_config_update(&self, update: RuntimeConfigUpdate) -> GenerationId {
        let next_id = self.generation_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let fallbacks = update.model_fallbacks.map(|f| {
            Arc::new(
                f.into_iter()
                    .filter(|(p, c)| c.first() == Some(p))
                    .collect::<HashMap<_, _>>(),
            )
        });
        let code_tool = update.code_tool.map(|t| {
            t.map(|(n, exclusive)| CodeTool {
                name: Arc::from(n),
                exclusive,
            })
        });
        self.generation.rcu(|cur| {
            Arc::new(RuntimeGeneration {
                id: next_id,
                snapshot: Arc::clone(&cur.snapshot),
                providers: Arc::clone(&cur.providers),
                reducers: cur.reducers.clone(),
                model_fallbacks: fallbacks
                    .clone()
                    .unwrap_or_else(|| Arc::clone(&cur.model_fallbacks)),
                global_reasoning: update.global_reasoning.unwrap_or(cur.global_reasoning),
                compact_max_context: update
                    .compact_max_context
                    .unwrap_or(cur.compact_max_context),
                bundle_session_idle: update
                    .bundle_session_idle
                    .unwrap_or(cur.bundle_session_idle),
                code_tool: code_tool.clone().unwrap_or_else(|| cur.code_tool.clone()),
                model_categories: update
                    .model_categories
                    .clone()
                    .unwrap_or_else(|| Arc::clone(&cur.model_categories)),
                known_bundle_tools: Arc::clone(&cur.known_bundle_tools),
                base_hooks: update
                    .base_hooks
                    .clone()
                    .unwrap_or_else(|| Arc::clone(&cur.base_hooks)),
            })
        });
        next_id
    }
    /// Publish a new [`crate::store::ReducerRegistry`] into both the store
    /// (without evicting pinned sessions) and a new [`RuntimeGeneration`].
    pub fn publish_reducers(&self, reducers: crate::store::ReducerRegistry) -> GenerationId {
        self.store.set_reducer_registry(&reducers);
        let next_id = self.generation_seq.fetch_add(1, Ordering::AcqRel) + 1;
        self.generation.rcu(|cur| {
            Arc::new(RuntimeGeneration {
                id: next_id,
                snapshot: Arc::clone(&cur.snapshot),
                providers: Arc::clone(&cur.providers),
                reducers: reducers.clone(),
                model_fallbacks: Arc::clone(&cur.model_fallbacks),
                global_reasoning: cur.global_reasoning,
                compact_max_context: cur.compact_max_context,
                bundle_session_idle: cur.bundle_session_idle,
                code_tool: cur.code_tool.clone(),
                model_categories: Arc::clone(&cur.model_categories),
                known_bundle_tools: Arc::clone(&cur.known_bundle_tools),
                base_hooks: Arc::clone(&cur.base_hooks),
            })
        });
        next_id
    }
    getters! {
        pub fn set_session_mcp_sources(&self, s: SessionId, src: Vec<crate::engine::RuntimeSource>) { self.runtime.set_session_sources(s, src); }
        pub fn runtime_owner(&self) -> OwnerRunId { self.runtime_owner }
        pub fn is_pure_context(&self) -> bool { self.pure_context }
        pub fn process_hooks(&self) -> &Arc<HookChain> { &self.hooks }
        pub fn bus(&self) -> &EventBus { &self.bus }
        pub fn store(&self) -> &SessionStore { &self.store }
        pub fn permission_plane(&self) -> &PermissionPlane { &self.permission }
        pub fn provider_snapshot(&self) -> Arc<ProviderSnapshot> { self.providers.snapshot() }
        pub fn provider_catalog_snapshot(&self) -> Arc<ProviderCatalogSnapshot> { Arc::clone(&self.provider_snapshot().catalog) }
        pub fn provider_router(&self) -> Arc<ProviderRouter> { Arc::clone(&self.provider_snapshot().router) }
        pub fn get_transient_state(&self, b: &str, s: SessionId, k: &str) -> Option<Value> { host_runtime::get_transient(&self.transient_state, b, s, k) }
        pub fn set_transient_state(&self, b: &str, s: SessionId, k: &str, v: Option<Value>) { host_runtime::set_transient(&self.transient_state, b, s, k, v); }
        pub fn subscribe_transient_state(&self, b: &str, s: SessionId, k: &str) -> tokio::sync::watch::Receiver<Option<Value>> { host_runtime::subscribe_transient(&self.transient_state, b, s, k) }
        pub fn stage_extension_event(&self, d: SessionId, t: SessionId, b: &str, k: &str, p: Value, cb: Option<Box<dyn FnOnce() + Send>>) -> Result<(), crate::tool::host_runtime::HostError> { host_runtime::stage_event(&self.staged_events, d, t, b, k, p, cb) }
        pub(crate) fn has_native_service_work(&self, s: SessionId) -> bool { self.service_leases.contains(s) }
        pub fn has_active_service_work(&self, s: SessionId) -> bool { self.admitted_scope_work(s) || self.has_native_service_work(s) }
        pub fn observe_session_activity(&self, o: &Arc<crate::engine::SessionActivityObserver>) { self.service_leases.observe(o, || self.turn_gate.observe_activity(o)); }
        pub fn agent_spec_for_binding(&self, b: &TurnBinding, base: &AgentSpec, id: &str) -> Result<AgentSpec, CoreError> { agent_from_definition(base, id, b) }
        pub fn agent_roster_for_binding(&self, b: &TurnBinding, caller: &str) -> Result<Arc<[AgentDef]>, CoreError> { agent_roster(b, caller) }
        pub fn agent_resource_policy_for_binding(&self, b: &TurnBinding, id: &str) -> Result<AgentResourcePolicy, CoreError> { b.agent_resource_policy(id).map_err(CoreError::bundle) }
    }
    pub fn with_model_fallbacks(mut self, f: HashMap<ModelRef, Vec<ModelRef>>) -> Self {
        self.model_fallbacks = f
            .into_iter()
            .filter(|(p, c)| c.first() == Some(p))
            .collect();
        self.sync_builder_generation();
        self
    }
    pub fn with_code_tool(mut self, tool: Option<String>, exclusive: bool) -> Self {
        self.code_tool = tool.map(|n| CodeTool {
            name: Arc::from(n),
            exclusive,
        });
        self.sync_builder_generation();
        self
    }
    pub fn with_hooks(mut self, h: Arc<dyn crate::tool::host_runtime::NativeHook>) -> Self {
        Arc::make_mut(&mut self.hooks).push(crate::engine::hooks::HookEntry::new(h));
        self.sync_builder_generation();
        self
    }
    pub fn with_hook_list(self, h: Vec<Arc<dyn crate::tool::host_runtime::NativeHook>>) -> Self {
        self.with_hook_chain(HookChain::of_hooks(h))
    }
    pub fn with_catalog_scope_cache(self, cfg: CatalogScopeCacheConfig) -> Self {
        self.set_catalog_scope_cache_config(cfg);
        self
    }
    pub fn capture_event_stager(
        &self,
        s: SessionId,
    ) -> Option<
        impl Fn(
            Event,
            crate::tool::tool_host::OnCommit,
        ) -> Result<(), crate::tool::host_runtime::HostError>
        + Send
        + Sync
        + use<>,
    > {
        let (key, staged) = (
            host_runtime::ACTIVE_STAGED_CALL_KEY
                .try_with(|&k| k)
                .ok()
                .filter(|k| k.0 == s)?,
            Arc::clone(&self.staged_events),
        );
        Some(move |ev, cb| host_runtime::stage_for_call(&staged, key, ev, cb))
    }
    pub async fn acquire_service_lease(
        &self,
        s: SessionId,
    ) -> Result<crate::engine::ServiceLease, CoreError> {
        self.bundle_root(s).await?;
        Ok(self
            .service_leases
            .acquire(self.bus.clone(), s)
            .with_bundle_work(self.turn_gate.bundle_sessions.start(s, false)))
    }
    pub async fn active_sessions(&self) -> (Vec<SessionId>, bool) {
        let mut active = self.admitted_scope_sessions();
        active.extend(self.service_leases.sessions());
        active.extend(self.turn_gate.active_sessions());
        (active.into_iter().collect(), true)
    }
    pub async fn cancel_service_work(&self, s: SessionId) -> bool {
        let mut c = self.cancel_admitted_scope_work(s);
        let services = self
            .generation_for_session(Some(s))
            .snapshot
            .push_services();
        for r in futures::future::join_all(
            services
                .into_iter()
                .map(|svc| async move { svc.cancel_session(s).await }),
        )
        .await
        {
            match r {
                Ok(v) => c |= v,
                Err(error) => {
                    tracing::warn!(session = %s, %error, "native service cancellation failed")
                }
            }
        }
        c
    }
    pub async fn wait_service_work_idle(&self, s: SessionId) -> Result<(), CoreError> {
        self.wait_admitted_scope_work(s).await;
        let services = self
            .generation_for_session(Some(s))
            .snapshot
            .push_services();
        for svc in services {
            svc.wait_session_idle(s)
                .await
                .map_err(|e| CoreError::Invalid(e.to_string()))?;
        }
        self.service_leases.wait_idle(s).await;
        Ok(())
    }
    pub async fn agent_call_options(
        &self,
        s: SessionId,
        agent: &str,
    ) -> Result<Option<SideCallOptions>, CoreError> {
        let proj = self.store.read_projection_shared(s).await?;
        let wd = projection_workdir(&proj)
            .ok_or_else(|| CoreError::Invalid(format!("session has no workdir: {s}")))?;
        drop(proj);
        let gen_ = self.generation_for_session(Some(s));
        let router = Arc::clone(gen_.provider_router());
        let b = match self.active_turn_binding(s) {
            Some(b) => b,
            None => {
                self.bind_session_runtime_with_router(s, &wd, &router)
                    .await?
            }
        };
        Ok(b.resolve_agent(agent).map(|def| {
            side_call_options_from_definition(
                &def,
                gen_.model_categories(),
                b.agent_model_preference(def.stable_id),
                &|m| router.resolve(m).is_some(),
            )
        }))
    }
    fn configured_agent_effort(
        &self,
        id: &str,
        b: Option<&TurnBinding>,
    ) -> Option<ReasoningEffort> {
        b.and_then(|b| b.project_agent_effort(id).flatten())
            .or_else(|| self.runtime.agent_effort_configuration().get(id).copied())
    }
    pub async fn agent_effort(
        &self,
        id: &str,
        authored: Option<ReasoningEffort>,
        b: Option<&TurnBinding>,
    ) -> Result<Option<(ReasoningEffort, AgentEffortSource)>, CoreError> {
        self.agent_effort_with(id, authored, b, None).await
    }
    async fn agent_effort_with(
        &self,
        id: &str,
        authored: Option<ReasoningEffort>,
        b: Option<&TurnBinding>,
        turn: Option<(SessionId, &mut TurnEffortFallback)>,
    ) -> Result<Option<(ReasoningEffort, AgentEffortSource)>, CoreError> {
        let store = &self.store;
        let pref = cached_pref(
            store.read_timeout(),
            "get_agent_effort_preference",
            turn,
            || async {
                Ok(store
                    .get_agent_effort_preference(id)
                    .await?
                    .and_then(|r| ReasoningEffort::parse(&r.effort)))
            },
            |fb| {
                fb.agent_pref
                    .as_ref()
                    .and_then(|(k, v)| (k == id).then_some(v))
            },
            |fb, &v| match &mut fb.agent_pref {
                Some((k, p)) if k == id => *p = v,
                slot => *slot = Some((id.to_string(), v)),
            },
        )
        .await?;
        Ok(agent_effort(
            pref,
            self.configured_agent_effort(id, b),
            authored,
        ))
    }
    pub async fn annotate_agent_efforts(
        &self,
        agents: Arc<[AgentDef]>,
        b: Option<&TurnBinding>,
    ) -> Result<Arc<[AgentDef]>, CoreError> {
        self.annotate_agent_efforts_with(agents, b, None).await
    }
    async fn annotate_agent_efforts_with(
        &self,
        agents: Arc<[AgentDef]>,
        b: Option<&TurnBinding>,
        turn: Option<(SessionId, &mut TurnEffortFallback)>,
    ) -> Result<Arc<[AgentDef]>, CoreError> {
        let store = &self.store;
        let prefs = cached_pref(
            store.read_timeout(),
            "list_agent_effort_preferences",
            turn,
            || async {
                Ok(store
                    .list_agent_effort_preferences()
                    .await?
                    .into_iter()
                    .filter_map(|r| Some((r.agent_id, ReasoningEffort::parse(&r.effort)?)))
                    .collect())
            },
            |fb| fb.agent_list.as_ref(),
            |fb, v: &BTreeMap<String, ReasoningEffort>| fb.agent_list = Some(v.clone()),
        )
        .await?;
        let cfg_map = self.runtime.agent_effort_configuration();
        if prefs.is_empty() && cfg_map.is_empty() && b.is_none() {
            return Ok(agents);
        }
        Ok(agents
            .iter()
            .map(|a| {
                let (mut a, cfg) = (
                    a.clone(),
                    b.and_then(|b| b.project_agent_effort(&a.name).flatten())
                        .or_else(|| cfg_map.get(&a.name).copied()),
                );
                if let Some((e, src)) = agent_effort(
                    prefs.get(&a.name).copied(),
                    cfg,
                    a.effort.as_deref().and_then(ReasoningEffort::parse),
                ) {
                    a.effort = Some(e.as_str().to_string());
                    a.effort_source = Some(
                        match src {
                            AgentEffortSource::Preference => "preference",
                            AgentEffortSource::Configured => "configured",
                            AgentEffortSource::Authored => "authored",
                        }
                        .to_string(),
                    );
                }
                a
            })
            .collect::<Vec<_>>()
            .into())
    }
    pub async fn effective_effort(
        &self,
        model: &ModelRef,
        id: Option<&str>,
        authored: Option<ReasoningEffort>,
        b: Option<&TurnBinding>,
    ) -> Result<EffectiveEffort, CoreError> {
        self.effective_effort_with(
            self.provider_router().reasoning_default(model),
            model,
            id,
            authored,
            b,
            None,
        )
        .await
    }
    pub fn effective_effort_with_preferences(
        &self,
        model: &ModelRef,
        id: Option<&str>,
        authored: Option<ReasoningEffort>,
        b: Option<&TurnBinding>,
        agent_prefs: &BTreeMap<String, ReasoningEffort>,
        model_prefs: &BTreeMap<(String, String), ReasoningEffort>,
    ) -> EffectiveEffort {
        let agent = id.map_or(authored, |id| {
            agent_effort(
                agent_prefs.get(id).copied(),
                self.configured_agent_effort(id, b),
                authored,
            )
            .map(|(e, _)| e)
        });
        let base = model
            .as_str()
            .rsplit_once('#')
            .map_or(model.as_str(), |(x, _)| x);
        let pref = base
            .split_once('/')
            .and_then(|(p, m)| model_prefs.get(&(p.to_owned(), m.to_owned())).copied());
        let cur_gen = self.current_generation();
        resolve_effort(
            model,
            agent,
            pref,
            cur_gen.provider_router().reasoning_default(model),
            cur_gen.global_reasoning,
            None,
        )
    }
    async fn effective_effort_with(
        &self,
        default: Option<ReasoningEffort>,
        model: &ModelRef,
        id: Option<&str>,
        authored: Option<ReasoningEffort>,
        b: Option<&TurnBinding>,
        mut turn: Option<(SessionId, &mut TurnEffortFallback)>,
    ) -> Result<EffectiveEffort, CoreError> {
        let agent = match id {
            Some(id) => self
                .agent_effort_with(
                    id,
                    authored,
                    b,
                    turn.as_mut().map(|(s, fb)| (*s, &mut **fb)),
                )
                .await?
                .map(|(e, _)| e),
            None => authored,
        };
        let base = model
            .as_str()
            .rsplit_once('#')
            .map_or(model.as_str(), |(x, _)| x);
        let turn_session = turn.as_ref().map(|(s, _)| *s);
        let global_reasoning = self.generation_for_session(turn_session).global_reasoning;
        let pref = match base.split_once('/') {
            Some((p, m)) => {
                let store = &self.store;
                cached_pref(
                    store.read_timeout(),
                    "get_model_effort_preference",
                    turn,
                    || async {
                        Ok(store
                            .get_model_effort_preference(p, m)
                            .await?
                            .and_then(|r| ReasoningEffort::parse(&r.effort)))
                    },
                    |fb| fb.model_prefs.get(base),
                    |fb, &v| {
                        fb.model_prefs.insert(base.to_string(), v);
                    },
                )
                .await?
            }
            None => None,
        };
        Ok(resolve_effort(
            model,
            agent,
            pref,
            default,
            global_reasoning,
            None,
        ))
    }
    pub fn publish_provider_catalog(
        &self,
        providers: Arc<ProviderRouter>,
        catalog: Arc<ProviderCatalogSnapshot>,
    ) {
        self.providers.0.rcu(|cur| {
            Arc::new(ProviderSnapshot {
                generation: cur.generation + 1,
                router: Arc::clone(&providers),
                catalog: Arc::clone(&catalog),
            })
        });
        let latest_providers = self.providers.snapshot();
        let next_id = self.generation_seq.fetch_add(1, Ordering::AcqRel) + 1;
        self.generation.rcu(|cur| {
            Arc::new(RuntimeGeneration {
                id: next_id,
                snapshot: Arc::clone(&cur.snapshot),
                providers: Arc::clone(&latest_providers),
                reducers: cur.reducers.clone(),
                model_fallbacks: Arc::clone(&cur.model_fallbacks),
                global_reasoning: cur.global_reasoning,
                compact_max_context: cur.compact_max_context,
                bundle_session_idle: cur.bundle_session_idle,
                code_tool: cur.code_tool.clone(),
                model_categories: Arc::clone(&cur.model_categories),
                known_bundle_tools: Arc::clone(&cur.known_bundle_tools),
                base_hooks: Arc::clone(&cur.base_hooks),
            })
        });
    }
    pub async fn probe_model(
        &self,
        model: &ModelRef,
        max_output_tokens: u32,
    ) -> Result<ModelProbeReply, ProviderError> {
        let req = CompletionRequest {
            model: model.clone(),
            system: None,
            messages: vec![Message::User {
                id: MessageId::new(),
                parts: vec![Part::Text {
                    id: PartId::new(),
                    text: "hi".into(),
                }],
            }],
            tools: Vec::new(),
            temperature: None,
            max_output_tokens: Some(max_output_tokens.max(1)),
            reasoning: None,
            headers: Default::default(),
            account_selector: None,
            skip_transient_retry: false,
        };
        let _permit = self
            .admit_unbound_stream(&tokio_util::sync::CancellationToken::new())
            .await
            .map_err(|e| ProviderError::Http(e.to_string()))?;
        let (mut stream, mut reply) = (
            self.provider_router()
                .stream(req, SessionId::new(), MessageId::new())
                .await?,
            ModelProbeReply::default(),
        );
        while let Some(item) = stream.next().await {
            match item? {
                Event::TextDelta { delta, .. } => reply.text.push_str(&delta),
                Event::MessageFinished { finish, .. } => reply.finish = Some(finish),
                _ => {}
            }
        }
        if reply.finish == Some(FinishReason::Error) {
            return Err(ProviderError::Http(
                "provider finished the probe with an error".into(),
            ));
        }
        Ok(reply)
    }
    pub async fn inject_restart_prompt(
        &self,
        s: SessionId,
    ) -> Result<Option<MessageId>, CoreError> {
        let suffix: String = match self.session_hook_dispatcher(s) {
            Some(h) => h
                .session_restore(s)
                .await
                .iter()
                .map(|t| format!("\n\n{t}"))
                .collect(),
            None => String::new(),
        };
        let Some((prompt, envs)) = self
            .store
            .take_restart_resume_with_suffix(
                s,
                self.runtime_owner,
                (!suffix.is_empty()).then_some(suffix.as_str()),
            )
            .await?
        else {
            return Ok(None);
        };
        self.emit_committed(envs).await;
        Ok(Some(prompt))
    }
    pub async fn notify_runtime_restored(&self) -> Result<(), CoreError> {
        let (g, n) = (self.global_hooks(), self.runtime.native_hook_chain(false));
        HookChain::concat([Some(&g), n.as_deref()].into_iter().flatten())
            .runtime_restored()
            .await
            .map_err(|e| CoreError::Tool(Arc::new(e.into())))
    }
    pub async fn stop_for_restart(&self, deadline: Duration) -> Result<TurnDrainReport, CoreError> {
        Ok(self.drain_turns(FinishCause::Shutdown, deadline).await)
    }
    pub async fn record_session_forked(
        &self,
        target: SessionId,
        source: SessionId,
        before: Option<MessageId>,
    ) -> Result<(), CoreError> {
        self.emit(
            target,
            Event::SessionForked {
                session: target,
                source,
                before_message: before,
            },
        )
        .await
    }
    pub async fn copy_messages_to_session(
        &self,
        target: SessionId,
        source: &Projection,
        before: Option<MessageId>,
    ) -> Result<(), CoreError> {
        if let Some(text) = &source.session.initial_context {
            self.emit(
                target,
                Event::InitialContextRecorded {
                    session: target,
                    text: text.clone(),
                },
            )
            .await?;
        }
        let messages = &source.session.messages;
        let end = before
            .and_then(|id| messages.iter().position(|msg| msg.id == id))
            .unwrap_or(messages.len());
        let messages = &messages[..end];
        let marker = messages.iter().rfind(|msg| is_marker(msg));
        let mut resends_folded = false;
        for msg in messages {
            if is_marker(msg) {
                resends_folded = false;
            } else if msg.folded_parts > 0 {
                resends_folded = true;
            }
            self.copy_message(target, source.session.id, msg, marker, resends_folded)
                .await?;
        }
        Ok(())
    }
    async fn copy_message(
        &self,
        session: SessionId,
        from: Option<SessionId>,
        src: &MessageProjection,
        marker: Option<&MessageProjection>,
        resends_folded: bool,
    ) -> Result<(), CoreError> {
        if let Some(from) = from {
            for att in crate::engine::attachments::recorded_attachments(&src.files) {
                if let Some(b) = self.store.file_blob(from, &att.blob).await? {
                    self.store.put_file_blob(session, &att.blob, &b).await?;
                }
            }
        }
        let message = MessageId::new();
        let mut events = vec![Event::MessageStarted {
            session,
            message,
            role: src.role,
            agent: src.agent.clone(),
            model: src.served_model().cloned(),
        }];
        if let Some(generation) = src.config_generation {
            events.push(Event::TurnBindingRecorded {
                session,
                message,
                generation,
                system_sha256: String::new(),
                tools_sha256: String::new(),
            });
        }
        if !src.files.is_empty() || !src.agents.is_empty() {
            events.push(Event::UserPromptContextRecorded {
                session,
                message,
                files: src.files.clone(),
                agents: src.agents.clone(),
            });
        }
        for p in &src.parts {
            let part = PartId::new();
            match p {
                PartProjection::Text { text, .. } => events.extend([
                    Event::TextStart {
                        session,
                        message,
                        part,
                    },
                    Event::TextDelta {
                        session,
                        message,
                        part,
                        delta: text.clone(),
                    },
                    Event::TextEnd {
                        session,
                        message,
                        part,
                    },
                ]),
                PartProjection::Reasoning {
                    text,
                    reason,
                    provider_data,
                    ..
                } => events.extend([
                    Event::ReasoningStart {
                        session,
                        message,
                        part,
                        reason: reason.clone(),
                    },
                    Event::ReasoningDelta {
                        session,
                        message,
                        part,
                        delta: text.clone(),
                    },
                    Event::ReasoningEnd {
                        session,
                        message,
                        part,
                        provider_data: provider_data.clone(),
                    },
                ]),
                PartProjection::Tool {
                    call, name, state, ..
                } => events.extend([
                    Event::ToolInputStart {
                        session,
                        message,
                        part,
                        call: *call,
                        name: name.clone(),
                    },
                    Event::ToolPartUpdated {
                        session,
                        message,
                        part,
                        state: state.clone(),
                    },
                ]),
            }
        }
        if let Some(finish) = src.finish {
            let tokens = match src.role {
                // Resent parts invalidate all later usage anchors in this context window.
                Role::Assistant if resends_folded || !usage_in_current_context(src, marker) => None,
                Role::Assistant => {
                    // Preserve the context anchor without recording new provider usage.
                    src.usage
                        .as_ref()
                        .map(|usage| usage.last_round)
                        .or_else(|| src.tokens.filter(|_| marker.is_none_or(|m| src.id > m.id)))
                }
                _ => src.tokens,
            };
            events.push(Event::MessageFinished {
                session,
                message,
                role: src.role,
                finish,
                tokens,
                cause: None,
            });
        }
        self.emit_batch_for_actor(None, session, events).await
    }
    async fn prepare_revert(
        &self,
        session: SessionId,
    ) -> Result<(TurnLease, Arc<Projection>), RevertError> {
        self.ensure_external_turn_allowed(session).await?;
        let lease = self.turn_gate.try_acquire(session).map_err(|e| match e {
            CoreError::TurnAlreadyActive { .. } | CoreError::Cancelled => RevertError::Busy,
            other => RevertError::Core(other),
        })?;
        let proj = self.store.read_projection_shared(session).await?;
        if proj.session.id.is_none() {
            return Err(RevertError::SessionNotFound);
        }
        Ok((lease, proj))
    }
    pub async fn revert_session(
        &self,
        session: SessionId,
        target: RevertTarget,
    ) -> Result<RevertOutcome, RevertError> {
        let (lease, proj) = self.prepare_revert(session).await?;
        let msgs = &proj.session.messages;
        let idx = match target {
            RevertTarget::LastUserMessage => msgs
                .iter()
                .rposition(|m| m.role == Role::User)
                .ok_or(RevertError::NothingToRevert)?,
            RevertTarget::Message(id) => match msgs.iter().position(|m| m.id == id) {
                Some(i) if msgs[i].role == Role::User => i,
                Some(_) => return Err(RevertError::NotUserMessage(id)),
                None => {
                    return Err(
                        if proj
                            .session
                            .revert
                            .as_ref()
                            .is_some_and(|r| r.hidden.iter().any(|m| m.id == id))
                        {
                            RevertError::AlreadyReverted(id)
                        } else {
                            RevertError::MessageNotFound(id)
                        },
                    );
                }
            },
        };
        let message = msgs[idx].id;
        let targets: Vec<_> = selected_changes(
            msgs[idx..]
                .iter()
                .chain(proj.session.revert.iter().flat_map(|r| &r.hidden)),
        )
        .map(|r| {
            (
                RestorePath {
                    name: r.path.clone(),
                    pinned: r.pinned,
                },
                r.before.clone(),
                r.observed,
            )
        })
        .collect();
        // Save every current file before writing any, so a failed snapshot changes nothing.
        let mut budget = BatchBlobBudget::load(&self.store, session).await?;
        let mut snapshots = Vec::with_capacity(targets.len());
        for (path, _, _) in &targets {
            snapshots.push(match path.destination() {
                Ok(_) => {
                    budget
                        .snapshot_path(&self.store, session, path.path())
                        .await?
                }
                Err(reason) => FileState::Omitted { size: 0, reason },
            });
        }
        let revision = self
            .restore_workspace(&lease, &proj, &msgs[idx..], Some(&mut snapshots))
            .await
            .map_err(RevertError::Workspace)?;
        let mut files = Vec::with_capacity(targets.len());
        for ((path, restored, observed), saved) in targets.into_iter().zip(snapshots) {
            files.push(
                if revision.is_some()
                    && restored.restorable()
                    && path.verify(&restored).await.is_ok()
                {
                    FileRestore {
                        path: path.name,
                        pinned: path.pinned,
                        restored,
                        saved,
                        observed,
                        error: None,
                    }
                } else {
                    self.restore_file(session, path, restored, saved, observed)
                        .await
                },
            );
        }
        let mut events = Vec::from_iter(revision);
        events.push(Event::SessionReverted {
            session,
            message,
            files: files.clone(),
        });
        self.emit_batch_for_actor(None, session, events).await?;
        Ok(RevertOutcome { message, files })
    }
    pub async fn unrevert_session(
        &self,
        session: SessionId,
    ) -> Result<Vec<FileRestore>, RevertError> {
        let (lease, proj) = self.prepare_revert(session).await?;
        let revert = proj
            .session
            .revert
            .clone()
            .ok_or(RevertError::NoRevertPending)?;
        let revision = self
            .restore_workspace(&lease, &proj, &revert.hidden, None)
            .await
            .map_err(RevertError::Workspace)?;
        let mut files = Vec::with_capacity(revert.files.len());
        let target = |file: &FileRestore| RestorePath {
            pinned: file.pinned,
            name: file.path.clone(),
        };
        for f in revert.files {
            if f.error.is_none()
                && f.restored.restorable()
                && (revision.is_some() || !f.saved.restorable())
            {
                let path = target(&f);
                let result = match &f.saved {
                    FileState::Omitted { size, .. } => match path.destination() {
                        Err(reason) => Err(reason),
                        Ok(p)
                            if revision.is_some()
                                && tokio::fs::metadata(&p)
                                    .await
                                    .is_ok_and(|m| m.is_file() && m.len() == *size) =>
                        {
                            Ok(())
                        }
                        Ok(_) => Err("workspace did not restore the saved file".into()),
                    },
                    saved => path.verify(saved).await,
                };
                // Only fall back to local redo when we have the saved bytes.
                if result.is_ok() || !f.saved.restorable() {
                    files.push(FileRestore {
                        restored: f.saved,
                        saved: f.restored,
                        error: result.err(),
                        ..f
                    });
                    continue;
                }
            }
            files.push(if f.can_redo() {
                self.restore_file(session, target(&f), f.saved, f.restored, f.observed)
                    .await
            } else {
                let error = if f.error.is_none() && !f.restored.restorable() && f.saved.restorable()
                {
                    target(&f).verify(&f.saved).await.err()
                } else {
                    f.error
                };
                FileRestore {
                    restored: f.saved,
                    saved: f.restored,
                    error,
                    ..f
                }
            });
        }
        let mut events = Vec::from_iter(revision);
        events.push(Event::SessionUnreverted {
            session,
            files: files.clone(),
        });
        self.emit_batch_for_actor(None, session, events).await?;
        Ok(files)
    }
    async fn restore_file(
        &self,
        session: SessionId,
        target: RestorePath,
        restored: FileState,
        saved: FileState,
        observed: bool,
    ) -> FileRestore {
        let error = match (&saved, restored.restorable()) {
            // A revert would lose content that redo could not bring back.
            (FileState::Omitted { reason, .. }, true) => Some(format!(
                "current content could not be saved ({reason}); file left unchanged"
            )),
            (_, true) if restored == saved => target.verify(&saved).await.err(),
            (_, true) => target
                .write_state(&self.store, session, &restored, &saved)
                .await
                .err(),
            _ => None,
        };
        FileRestore {
            path: target.name,
            pinned: target.pinned,
            restored,
            saved,
            observed,
            error,
        }
    }
}

impl CompleteText for SessionEngine {
    fn complete<'a>(
        &'a self,
        session: SessionId,
        message: MessageId,
        part: PartId,
        text: String,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            let (hooks, orig) = (self.active_hook_dispatcher(session)?, text.clone());
            let text = hooks
                .text_complete(NativeTextCompleteInput {
                    session,
                    message,
                    part,
                    text,
                })
                .await;
            (text != orig).then_some(text)
        })
    }
}
pub fn fork_cut(
    envs: &[Envelope],
    proj: &Projection,
    at: ForkAt,
) -> Result<Option<MessageId>, ForkError> {
    let msgs = &proj.session.messages;
    match at {
        ForkAt::Head => Ok(None),
        ForkAt::Message(id) => match msgs.iter().find(|m| m.id == id) {
            Some(m) if m.role == Role::User => Ok(Some(id)),
            Some(_) => Err(ForkError::NotUserMessage(id)),
            None => Err(ForkError::MessageNotFound(id)),
        },
        ForkAt::UntilSeq(seq) => {
            let after: BTreeSet<MessageId> = envs
                .iter()
                .filter(|e| e.seq.0 > seq)
                .filter_map(|e| match &e.event {
                    Event::MessageStarted { message, .. } => Some(*message),
                    _ => None,
                })
                .collect();
            Ok(msgs.iter().find(|m| after.contains(&m.id)).map(|m| m.id))
        }
    }
}
pub(crate) fn effective_agent_for_binding_with_sidecar_tools(
    agent: &AgentSpec,
    id: &str,
    b: &TurnBinding,
    guidance: Option<&str>,
    sidecar: &[ResolvedTool],
) -> Result<(AgentSpec, Arc<CompiledResourceView>), CoreError> {
    let (eff, policy) = (
        agent_with_guidance_layer(agent_from_definition(agent, id, b)?, guidance),
        b.agent_resource_policy(id).map_err(CoreError::bundle)?,
    );
    let res = if sidecar.is_empty() {
        b.compile_agent_resources(&policy)
    } else {
        b.compile_agent_resources_with_sidecar_tools(&policy, sidecar)
    }
    .map_err(CoreError::bundle)?;
    Ok((agent_with_bound_skills(eff, res.as_ref()), res))
}
fn agent_from_definition(
    agent: &AgentSpec,
    id: &str,
    b: &TurnBinding,
) -> Result<AgentSpec, CoreError> {
    let def = b
        .resolve_agent(id)
        .ok_or_else(|| CoreError::AgentDefinitionMissing {
            agent_id: id.to_string(),
        })?;
    let mut eff = agent.clone();
    eff.name = AgentName::new(def.stable_id);
    eff.workdir = b.workdir().to_path_buf();
    if let Some(p) = def.prompt {
        eff.system_prompt = p.to_string();
    }
    if let Some(r) = def
        .model_policy
        .reasoning
        .as_deref()
        .and_then(ReasoningEffort::parse)
    {
        eff.reasoning = Some(r);
    }
    Ok(eff)
}
fn append_section(mut agent: AgentSpec, extra: Option<&str>) -> AgentSpec {
    let Some(extra) = extra.map(str::trim).filter(|t| !t.is_empty()) else {
        return agent;
    };
    let base = agent.system_prompt.trim_end();
    agent.system_prompt = if base.is_empty() {
        extra.to_string()
    } else {
        format!("{base}\n\n{extra}")
    };
    agent
}
pub(crate) fn agent_with_guidance_layer(agent: AgentSpec, g: Option<&str>) -> AgentSpec {
    append_section(agent, g)
}
pub(crate) fn agent_with_bound_skills(eff: AgentSpec, res: &CompiledResourceView) -> AgentSpec {
    append_section(eff, res.skills_prompt_section().as_deref())
}
fn agent_roster(b: &TurnBinding, caller: &str) -> Result<Arc<[AgentDef]>, CoreError> {
    Ok(b.spawnable_agents(caller)
        .map_err(CoreError::bundle)?
        .iter()
        .map(|a| {
            let authored = a.model_policy.reasoning.clone();
            AgentDef {
                name: a.stable_id.to_string(),
                description: a.description.map(str::to_string),
                category: a.model_policy.category.clone(),
                mode: a.selector_mode().to_string(),
                effort_source: authored.as_ref().map(|_| "authored".to_string()),
                effort: authored,
            }
        })
        .collect::<Vec<_>>()
        .into())
}
pub(crate) fn side_call_options_from_definition(
    def: &AgentDefinition<'_>,
    categories: &CategoryRegistry,
    pref: Option<&ModelRef>,
    is_servable: &dyn Fn(&ModelRef) -> bool,
) -> SideCallOptions {
    SideCallOptions {
        system: def.prompt.map(str::to_string),
        model: crate::engine::category::resolve_configured_agent_model(
            &def.model_policy,
            categories,
            is_servable,
        )
        .or_else(|| {
            crate::engine::category::eligible_agent_model_preference(def, pref, is_servable)
                .cloned()
        }),
        reasoning: def
            .model_policy
            .reasoning
            .as_deref()
            .and_then(ReasoningEffort::parse),
    }
}
