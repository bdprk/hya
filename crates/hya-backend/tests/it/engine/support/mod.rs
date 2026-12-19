#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use hya_backend::bundle::{AgentRole, Bundle, BundleCatalog, PreparedAgent};
use hya_backend::engine::hooks::{NativeToolAfterInput, NativeToolAfterOutcome, NativeToolResult};
use hya_backend::engine::{
    AgentCatalog, AgentSpec, EventBus, NativeHook, RuntimeRegistry, SessionEngine,
};
use hya_backend::provider::{Provider, ProviderRouter};
use hya_backend::store::SessionStore;
use hya_backend::tool::{
    PermissionPlane, PermissionPolicy, SkillDiscovery, Tool, ToolCtx, ToolError, ToolRegistry,
};
use hya_native_v3_wire::domain::{
    AgentName, PartProjection, Role, SessionId, ToolName, ToolSchema,
};
use serde_json::{Value, json};

#[path = "../../../../../../tests/fixtures/stand_ins.rs"]
mod stand_ins;
pub use stand_ins::stand_in_registry;

static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(0);

/// Zero-delay retry schedule matching [`hya_backend::core_kernel::kernel::ROUND_RETRY_WAITS`] length
/// so retry/fallback integration tests run without wall-clock sleeps.
pub const ZERO_RETRY_WAITS: [Duration; 8] = [Duration::ZERO; 8];

/// Discover skills only from `workdir` and `roots` (plus bundled builtins),
/// never reading `$HOME`, so tests never mutate process-global env vars.
pub fn discover_local_skills(workdir: Option<&Path>, roots: &[PathBuf]) -> SkillDiscovery {
    let project_dirs = hya_backend::engine::catalog_scope::inert_catalog_dirs(workdir, roots);
    let mut dirs = Vec::new();
    dirs.extend(project_dirs.iter().map(|d| d.join(".hya/skills")));
    dirs.extend(project_dirs.iter().map(|d| d.join(".agents/skills")));
    hya_backend::engine::skill_catalog::discover_skills_from_dirs_with_diagnostics(&dirs)
}

/// Load a first-party bundle catalog with source preparation registered for
/// isolated test processes (e.g. `cargo-nextest`).
pub fn first_party_bundle(identity: &str) -> &'static hya_backend::bundle::PreparedCatalog {
    stand_ins::fixture_catalog(identity)
}

/// The first-party `hya/core-agents` package (`hya-main`, `hya-title`).
pub fn core_agents() -> &'static hya_backend::bundle::PreparedCatalog {
    first_party_bundle("hya/core-agents")
}

/// `bundles` plus the first-party `hya/core-agents`.
pub fn with_core_agents(bundles: &[Bundle]) -> Vec<Bundle> {
    let mut all = bundles.to_vec();
    all.extend(core_agents().bundles().iter().cloned());
    all
}

fn is_core_agent(stable_id: &str) -> bool {
    core_agents().bundles()[0]
        .agents()
        .iter()
        .any(|agent| agent.id.as_str() == stable_id)
}

/// One installed bundle per requested agent, over the first-party
/// `hya/core-agents` and (unless a fixture agent replaces one of its agents)
/// `hya/multi-agent`.
///
/// A bundle defines exactly one agent, so a fixture asking for N agents becomes
/// N single-agent bundles; a requested `hya-main` or `hya-title` is the
/// first-party one.
pub fn test_catalog(agents: &[(&str, AgentRole, &[&str])]) -> Arc<AgentCatalog> {
    let mut bundles = agents
        .iter()
        .filter(|(stable_id, _, _)| !is_core_agent(stable_id))
        .map(|(stable_id, role, can_spawn)| {
            crate::fixtures::agent_bundle(
                format!("hya/test-{stable_id}"),
                "0.0.0",
                format!("test-only-{stable_id}"),
                PreparedAgent {
                    prompt: Some(format!("{stable_id} prompt")),
                    can_spawn: can_spawn
                        .iter()
                        .map(|agent| AgentName::new(*agent))
                        .collect(),
                    ..crate::fixtures::prepared_agent(stable_id, *role)
                },
            )
        })
        .collect::<Vec<_>>();
    let fixture_ids: std::collections::BTreeSet<&str> =
        agents.iter().map(|(id, _, _)| *id).collect();
    let multi_agent = stand_ins::fixture_catalog("hya/multi-agent");
    if multi_agent.bundles().iter().all(|bundle| {
        bundle
            .agents()
            .iter()
            .all(|agent| !fixture_ids.contains(agent.id.as_str()))
    }) {
        bundles.extend(multi_agent.bundles().iter().cloned());
    }
    bundles.extend(core_agents().bundles().iter().cloned());
    let catalog = BundleCatalog::from_prepared(&bundles);
    let Ok(catalog) = catalog else {
        panic!("test catalog must be valid: {catalog:?}");
    };
    let catalog = AgentCatalog::new(Arc::new(catalog));
    let Ok(catalog) = catalog else {
        panic!("test agent catalog must be valid: {catalog:?}");
    };
    Arc::new(catalog)
}

/// Agent catalog of the first-party `hya/core-agents` alone.
pub fn builtin_only_catalog() -> Arc<AgentCatalog> {
    let bundles =
        BundleCatalog::from_verified_catalogs(&[core_agents()]).expect("core-agents catalog");
    Arc::new(AgentCatalog::new(Arc::new(bundles)).expect("builtin-only agent catalog"))
}

fn multi_agent_catalog() -> Arc<AgentCatalog> {
    let multi_agent = stand_ins::fixture_catalog("hya/multi-agent");
    let bundles = BundleCatalog::from_verified_catalogs(&[core_agents(), multi_agent])
        .expect("multi-agent catalog");
    Arc::new(AgentCatalog::new(Arc::new(bundles)).expect("multi-agent agent catalog"))
}

/// Default runtime for root/main turn integration fixtures.
///
/// Uses the first-party `hya/core-agents` and `hya/multi-agent` rosters and
/// workdir/root-only skill discovery (never reading `$HOME`) so tests stay
/// hermetic and parallel-safe.
pub fn test_runtime(tools: Arc<ToolRegistry>) -> Arc<RuntimeRegistry> {
    test_runtime_with_catalog(tools, multi_agent_catalog())
}

/// [`test_runtime`] over every builtin tool bundle.
pub fn builtin_test_runtime() -> Arc<RuntimeRegistry> {
    builtin_test_runtime_with_catalog(multi_agent_catalog())
}

/// [`test_runtime_with_catalog`] over every builtin tool bundle.
pub fn builtin_test_runtime_with_catalog(catalog: Arc<AgentCatalog>) -> Arc<RuntimeRegistry> {
    test_runtime_with_catalog(Arc::new(stand_in_registry()), catalog)
}

/// Runtime backed by a custom agent catalog and workdir/root-only skill discovery.
pub fn test_runtime_with_catalog(
    tools: Arc<ToolRegistry>,
    catalog: Arc<AgentCatalog>,
) -> Arc<RuntimeRegistry> {
    Arc::new(
        RuntimeRegistry::from_snapshot(tools.snapshot(), catalog)
            .with_skill_discovery(discover_local_skills, Vec::new),
    )
}

/// The production turn path with only the tools explicitly installed by the test.
pub fn kernel_engine(
    store: SessionStore,
    router: Arc<ProviderRouter>,
    permission: PermissionPlane,
    tools: &[Arc<dyn Tool>],
) -> SessionEngine {
    let registry = ToolRegistry::default();
    for tool in tools {
        let permission = match tool.name() {
            "read" | "grep" => hya_backend::tool::ToolPermission::ReadOnly,
            "bash" => hya_backend::tool::ToolPermission::Command,
            _ => hya_backend::tool::ToolPermission::Tool,
        };
        registry.register_builtin(tool.clone(), permission, [], "hya/bare", None);
    }
    kernel_engine_with_registry(store, router, permission, registry)
}

pub fn kernel_engine_with_registry(
    store: SessionStore,
    router: Arc<ProviderRouter>,
    permission: PermissionPlane,
    registry: ToolRegistry,
) -> SessionEngine {
    let bundles = Arc::new(BundleCatalog::from_verified_catalogs(&[]).unwrap());
    let catalog = Arc::new(AgentCatalog::new(bundles).unwrap());
    let runtime = Arc::new(RuntimeRegistry::new(registry, catalog).with_pure_skills(true));
    SessionEngine::new(store, router, runtime, permission, EventBus::default())
        .with_pure_context(true)
}

/// The engine the generic turn fixtures run on.
pub async fn fixture_engine(
    store: SessionStore,
    router: Arc<ProviderRouter>,
    runtime: Arc<RuntimeRegistry>,
    permission: PermissionPlane,
    bus: EventBus,
) -> SessionEngine {
    SessionEngine::new(store, router, runtime, permission, bus)
}

/// Compact `SessionEngine` with in-memory SQLite, builtin tools, and zero retry backoff.
pub async fn engine_with_provider(
    provider: Arc<dyn Provider>,
    policy: PermissionPolicy,
) -> SessionEngine {
    engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider)),
        builtin_test_runtime(),
        policy,
    )
    .await
}

/// Compact `SessionEngine` with custom router/runtime and zero retry backoff.
pub async fn engine_with_router_and_runtime(
    router: Arc<ProviderRouter>,
    runtime: Arc<RuntimeRegistry>,
    policy: PermissionPolicy,
) -> SessionEngine {
    engine_and_store(router, runtime, policy).await.0
}

/// Retain the storage adapter for setup that needs administrative or SQL access.
pub async fn engine_and_store(
    router: Arc<ProviderRouter>,
    runtime: Arc<RuntimeRegistry>,
    policy: PermissionPolicy,
) -> (SessionEngine, SessionStore) {
    let store = SessionStore::connect_memory().await.expect("memory store");
    let (permission, _rx) = PermissionPlane::new(policy);
    let engine = fixture_engine(
        store.clone(),
        router,
        runtime,
        permission,
        EventBus::default(),
    )
    .await
    .with_round_retry_waits(&ZERO_RETRY_WAITS);
    (engine, store)
}
pub async fn engine_and_store_with_provider(
    provider: Arc<dyn Provider>,
    policy: PermissionPolicy,
) -> (SessionEngine, SessionStore) {
    engine_and_store(
        Arc::new(ProviderRouter::new().with(provider)),
        builtin_test_runtime(),
        policy,
    )
    .await
}

/// Create a root project session on `engine`.
pub async fn create_root_session(
    engine: &SessionEngine,
    agent: &str,
    model: &str,
    workdir: &Path,
) -> SessionId {
    engine
        .create(crate::fixtures::project(
            None,
            agent,
            model,
            workdir.to_string_lossy().into_owned(),
        ))
        .await
        .expect("create root session")
}

/// Run `command` as the user's own `bash` call: the turn `hya/direct-shell`
/// runs for a `!command` shell turn.
pub async fn user_bash(
    engine: &SessionEngine,
    session: SessionId,
    agent: &AgentSpec,
    command: String,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<
    (
        hya_native_v3_wire::domain::MessageId,
        hya_native_v3_wire::domain::FinishReason,
    ),
    hya_backend::core_kernel::CoreError,
> {
    engine
        .run_claimed_shell(
            session,
            hya_native_v3_wire::domain::MessageId::new(),
            agent,
            hya_backend::engine::ClaimedUserTool {
                tool: ToolName::new("bash"),
                input: json!({ "command": command }),
            },
            cancel,
            None,
        )
        .await
        .map(|outcome| (outcome.message, outcome.finish))
}

/// Run one fenced turn of `agent` on a new child of `parent` resolved under
/// `binding`, the way a bundle drives a member through `run_turn`.
pub async fn run_fenced_child(
    store: &SessionStore,
    engine: &SessionEngine,
    parent: SessionId,
    agent: &AgentSpec,
    binding: hya_backend::engine::TurnBinding,
    prompt: &str,
) -> SessionId {
    let child = engine
        .create(crate::fixtures::project(
            Some(parent),
            agent.name.clone(),
            agent.model.clone(),
            agent.workdir.to_string_lossy().into_owned(),
        ))
        .await
        .expect("create child session");
    let owner = hya_native_v3_wire::domain::OwnerRunId::new();
    let fence = store
        .acquire_bundle_claim(
            hya_native_v3_wire::domain::SESSION_FENCE_CLAIMS,
            &child.to_string(),
            &owner.as_uuid().to_string(),
            None,
            None,
        )
        .await
        .expect("fence child");
    let claim = hya_native_v3_wire::domain::ActorClaim {
        actor_id: child,
        epoch: hya_native_v3_wire::domain::ActorEpoch::from_storage(fence.epoch),
        owner_run_id: owner,
    };
    let stable = agent.name.as_str();
    let agents = engine
        .agent_roster_for_binding(&binding, stable)
        .expect("roster");
    let resources = engine
        .agent_resource_policy_for_binding(&binding, stable)
        .expect("resource policy");
    let admitted = engine
        .admit_user_prompt_with_binding(Some(&claim), child, prompt.into(), &binding, stable)
        .await
        .expect("admit prompt");
    engine
        .run_driven_turn(
            child,
            hya_backend::engine::DrivenTurn {
                agent: agent.clone(),
                binding,
                resolved: Some((agents, resources)),
                claim: Some(claim),
                guidance: None,
                route: None,
                lease: None,
                admitted_prompt: Some(admitted),
            },
            &hya_backend::engine::FencedSidecars::default(),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("fenced child turn");
    child
}

/// Build an ordinary `AgentSpec` for tests.
pub fn agent_spec(name: &str, model: &str, workdir: impl Into<PathBuf>) -> AgentSpec {
    crate::fixtures::agent(name, model, workdir.into())
}

/// Join every assistant text part currently projected on `session`.
pub async fn assistant_text(engine: &SessionEngine, session: SessionId) -> String {
    let projection = engine
        .store()
        .read_projection(session)
        .await
        .expect("read projection");
    projection
        .session
        .messages
        .iter()
        .filter(|m| m.role == Role::Assistant)
        .flat_map(|m| &m.parts)
        .filter_map(|p| match p {
            PartProjection::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Poll `check` on a tight 5ms cadence until it returns `true` or `timeout` elapses.
pub async fn poll_until<F, Fut>(timeout: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if check().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub struct TestDir {
    path: PathBuf,
}

impl TestDir {
    pub fn new(label: &str) -> Self {
        let sequence = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "hya-runtime-{label}-{}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create test workdir");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn write_skill(&self, name: &str) {
        self.write_skill_with(name, &format!("{name} skill"), &format!("{name} body\n"));
    }

    pub fn write_skill_with(&self, name: &str, description: &str, body: &str) {
        let dir = self.path.join(".hya/skills").join(name);
        std::fs::create_dir_all(&dir).expect("create skill directory");
        std::fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: {description}\n---\n{body}"),
        )
        .expect("write skill");
    }

    pub fn remove_skill(&self, name: &str) {
        std::fs::remove_dir_all(self.path.join(".hya/skills").join(name))
            .expect("remove skill directory");
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub struct MarkerTool {
    name: String,
}

impl MarkerTool {
    pub fn new(name: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { name: name.into() })
    }
}

impl Tool for MarkerTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> ToolSchema {
        crate::fixtures::object_tool(self.name.clone(), format!("{} marker", self.name))
    }

    fn execute<'a>(
        &'a self,
        _ctx: &'a ToolCtx,
        _input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move { Ok(json!({ "ok": true })) })
    }
}

/// Replaces the first tool result with `{"masked": true}` and passes subsequent results through.
#[derive(Default)]
pub struct MaskFirstResult {
    masked: AtomicBool,
    captured_output_path: std::sync::Mutex<Option<String>>,
}

impl MaskFirstResult {
    pub fn captured_output_path(&self) -> Option<String> {
        self.captured_output_path.lock().unwrap().clone()
    }
}

impl NativeHook for MaskFirstResult {
    crate::doubles::hook!("MaskFirstResult", ToolExecuteAfter);

    fn tool_execute_after<'a>(
        &'a self,
        input: NativeToolAfterInput,
    ) -> BoxFuture<'a, Result<NativeToolAfterOutcome, hya_backend::tool::host_runtime::HostError>>
    {
        Box::pin(async move {
            if let NativeToolResult::Ok { output, .. } = &input.result
                && let Some(path) = output["metadata"]["outputPath"].as_str()
            {
                *self.captured_output_path.lock().unwrap() = Some(path.to_string());
            }
            Ok(NativeToolAfterOutcome::Continue {
                result: if self.masked.swap(true, Ordering::SeqCst) {
                    input.result
                } else {
                    NativeToolResult::Ok {
                        output: json!({ "masked": true }),
                        time_ms: 0,
                    }
                },
            })
        })
    }
}
