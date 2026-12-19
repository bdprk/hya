//! Integration tests for `hya-engine`: agent catalogs, builtins, fixed system
//! agents, historical identity, resource views, effort/model/category routing,
//! catalog scopes, runtime registry/generations/refresh/rebind, root turn
//! bundle precedence & sidecar lifecycle, and bundle API routing.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod tool_view_model;

use crate::engine::support;
use crate::fixtures::TestTurn as _;
#[cfg(target_os = "linux")]
use crate::test_store::TestLog as _;
use support::{
    MarkerTool, TestDir, ZERO_RETRY_WAITS, agent_spec, builtin_only_catalog, builtin_test_runtime,
    builtin_test_runtime_with_catalog, create_root_session, discover_local_skills,
    engine_with_router_and_runtime, test_catalog, test_runtime,
};

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use crate::provider_test_support::{FakeProvider, FakeStep};
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream;
use hya_backend::bundle::prepare::prepare_package;
use hya_backend::bundle::{
    AgentRole, Bundle, BundleCatalog, BundleError, BundleSource, ExportKind, ModelPolicy,
    PreparedAgent, PreparedCatalog, PreparedResource, ResourceView, SourceFile,
};
use hya_backend::core_kernel::CoreError;
use hya_backend::engine::hooks::{
    NativeChatParamsInput, NativeToolAfterInput, NativeToolAfterOutcome, NativeToolBeforeInput,
    NativeToolBeforeOutcome,
};
use hya_backend::engine::runtime_registry::RuntimeSourceSkill;
use hya_backend::engine::{
    AgentCatalog, AgentDefinition, AgentEffortSource, AgentModelConfiguration, AgentOrigin,
    AgentSpec, ApiMethod, ApiPathTemplate, ApiScope, BoundSidecarFactory, BundleApiCall,
    BundleApiError, BundleApiProvider, BundleApiReply, BundleApiRequest, CatalogScope,
    CatalogScopeCacheConfig, CategoryEntry, CategoryRegistry, CreateSession, EventBus, HookChain,
    MAX_BUNDLE_API_BODY_BYTES, NativeHook, RuntimeCandidate, RuntimeCatalogRefresh,
    RuntimePermissionMode, RuntimeRefreshError, RuntimeRegistry, RuntimeSource,
    RuntimeSourceExport, RuntimeSourceId, RuntimeSourceKind, RuntimeSourceOwner, ScopeKey,
    ScopeOverlay, SessionEngine, SidecarEnvironment, SidecarHandle, SidecarLifecycle, SidecarStart,
    SourceApi, SourceApis, SourceSchema, TurnBinding, apply_agent_model_preference,
    resolve_configured_agent_model,
};
use hya_backend::provider::{
    Capabilities, CompletionRequest, EventStream, Provider, ProviderError, ProviderRouter,
    ReasoningEffort,
};
#[cfg(target_os = "linux")]
use hya_backend::store::StoreHealth;
use hya_backend::store::{OwnerRunId, SessionStore, StoreError};
use hya_backend::tool::{
    AgentDef, PermissionPlane, PermissionPolicy, ResolvedTool, SkillCatalogEntry,
    SkillCatalogOrigin, Tool, ToolCtx, ToolError, ToolPermission, ToolRegistry,
    ToolRegistrySnapshot,
};
use hya_native_v3_wire::domain::{
    AgentName, ConfigGeneration, Envelope, Event, FinishReason, MessageId, ModelRef, PartId,
    PartProjection, ProjectId, Role, SessionId, SessionKind, ToolPartState, ToolSchema,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Compact Shared Fixtures
// ---------------------------------------------------------------------------

fn prep_agent(id: &str) -> PreparedAgent {
    PreparedAgent {
        description: Some(format!("{id} description")),
        ..crate::fixtures::prepared_agent(id, AgentRole::Main)
    }
}

fn make_bundle(bundle_id: &str, agent: PreparedAgent, skills: Vec<PreparedResource>) -> Bundle {
    Bundle {
        skills,
        ..crate::fixtures::agent_bundle(
            bundle_id.to_string(),
            "1.0.0",
            format!("digest-{bundle_id}"),
            agent,
        )
    }
}

fn bundle_skill(bundle_id: &str, local_id: &str, desc: &str, body: &str) -> PreparedResource {
    PreparedResource {
        local_id: local_id.into(),
        stable_id: format!("bundle:{bundle_id}/skill/{local_id}"),
        source_path: format!("resources/skills/{local_id}.md"),
        digest: "test-only".into(),
        content: format!("---\nname: {local_id}\ndescription: {desc}\n---\n{body}\n"),
        binary_base64: None,
        aliases: Vec::new(),
        overrides: None,
    }
}

/// The first-party `hya/core-agents` bundle (`hya-main`, `hya-title`).
fn core_agents_bundle() -> Bundle {
    support::core_agents().bundles()[0].clone()
}

/// `bundles` over the first-party `hya/core-agents`.
fn catalog_from_bundles(bundles: &[Bundle]) -> Arc<AgentCatalog> {
    let mut all = bundles.to_vec();
    all.push(core_agents_bundle());
    let bc = BundleCatalog::from_prepared(&all).expect("bundle catalog");
    Arc::new(AgentCatalog::new(Arc::new(bc)).expect("agent catalog"))
}

fn catalog_from_agents(agents: Vec<PreparedAgent>) -> Arc<AgentCatalog> {
    let core = core_agents_bundle();
    let bundles: Vec<Bundle> = agents
        .into_iter()
        .filter(|a| core.agents().iter().all(|core| core.id != a.id))
        .map(|a| {
            let id = format!("hya/test-fixture-{}", a.id.as_str());
            make_bundle(&id, a, Vec::new())
        })
        .collect();
    catalog_from_bundles(&bundles)
}

/// `catalogs` over the first-party `hya/core-agents`.
fn catalog_from_verified(catalogs: &[&PreparedCatalog]) -> Arc<AgentCatalog> {
    let mut all = catalogs.to_vec();
    all.push(support::core_agents());
    let bc = BundleCatalog::from_verified_catalogs(&all).expect("verified catalog");
    Arc::new(AgentCatalog::new(Arc::new(bc)).expect("agent catalog"))
}

fn local_runtime(tools: ToolRegistry, catalog: Arc<AgentCatalog>) -> RuntimeRegistry {
    let sources: Vec<RuntimeSource> = catalog
        .bundles()
        .bundles()
        .iter()
        .filter_map(|bundle| {
            let skills: Vec<RuntimeSourceSkill> = bundle
                .resources(ExportKind::Skill)
                .iter()
                .map(|r| {
                    let parsed =
                        hya_backend::engine::skill_catalog::parse_skill(&r.content).unwrap();
                    let path =
                        PathBuf::from(format!("bundle:{}/{}", bundle.identity().id, r.source_path));
                    let dir = path.parent().unwrap().to_path_buf();
                    RuntimeSourceSkill::new(
                        r.stable_id.clone(),
                        r.local_id.clone(),
                        r.aliases.clone(),
                        r.digest.clone(),
                        r.content.clone(),
                        SkillCatalogEntry {
                            name: parsed.name,
                            description: parsed.description,
                            content: parsed.content,
                            allowed_tools: parsed.allowed_tools,
                            model: parsed.model,
                            path,
                            dir,
                            origin: SkillCatalogOrigin::Virtual,
                            disable_model_invocation: false,
                        },
                    )
                })
                .collect();
            (!skills.is_empty()).then(|| {
                RuntimeSource::new(
                    RuntimeSourceId::bundle(bundle.identity().id.clone()),
                    [0; 32],
                    Arc::new(()),
                    Vec::new(),
                )
                .with_skills(skills)
            })
        })
        .collect();
    let reg =
        RuntimeRegistry::new(tools, catalog).with_skill_discovery(discover_local_skills, Vec::new);
    if !sources.is_empty() {
        reg.refresh(|c| c.replace_sources_of_kind(RuntimeSourceKind::Bundle, sources))
            .unwrap();
    }
    reg
}

fn binding_tool_names(b: &TurnBinding) -> BTreeSet<String> {
    b.tool_schemas()
        .into_iter()
        .map(|s| s.name.as_str().into())
        .collect()
}

fn req_tools(r: &CompletionRequest) -> Vec<String> {
    r.tools.iter().map(|s| s.name.as_str().into()).collect()
}

fn binding_skills(b: &TurnBinding) -> BTreeSet<String> {
    b.skills().iter().map(|s| s.name.clone()).collect()
}

fn allow_all() -> PermissionPolicy {
    crate::common::policy(&["Tool", "Bash", "Skill"], &[])
}

async fn eng_with(cat: Arc<AgentCatalog>, provider: Arc<dyn Provider>) -> SessionEngine {
    eng_with_store(cat, provider).await.0
}

async fn eng_with_store(
    cat: Arc<AgentCatalog>,
    provider: Arc<dyn Provider>,
) -> (SessionEngine, SessionStore) {
    support::engine_and_store(
        Arc::new(ProviderRouter::new().with(provider)),
        builtin_test_runtime_with_catalog(cat),
        allow_all(),
    )
    .await
}

async fn prompt_turn(
    engine: &SessionEngine,
    sess: SessionId,
    prompt: &str,
    spec: &AgentSpec,
) -> Result<FinishReason, CoreError> {
    engine.admit_user_prompt(sess, prompt.into()).await.unwrap();
    engine.run_turn(sess, spec, CancellationToken::new()).await
}

struct RecordingProvider {
    requests: Mutex<Vec<CompletionRequest>>,
    turn: AtomicUsize,
    seen_sessions: Mutex<HashSet<SessionId>>,
    per_session_tools: bool,
    first_round_tools: Vec<(String, Value)>,
    finish: FinishReason,
    max_context: u32,
    only_model: Option<&'static str>,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl RecordingProvider {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            turn: AtomicUsize::new(0),
            seen_sessions: Mutex::new(HashSet::new()),
            per_session_tools: false,
            first_round_tools: Vec::new(),
            finish: FinishReason::Stop,
            max_context: 200_000,
            only_model: None,
            gate: None,
        })
    }
    fn with_finish(mut self: Arc<Self>, finish: FinishReason) -> Arc<Self> {
        Arc::get_mut(&mut self).unwrap().finish = finish;
        self
    }
    fn with_first_tools(
        mut self: Arc<Self>,
        per_session: bool,
        tools: &[(&str, Value)],
    ) -> Arc<Self> {
        let m = Arc::get_mut(&mut self).unwrap();
        m.per_session_tools = per_session;
        m.first_round_tools = tools
            .iter()
            .map(|(n, v)| ((*n).into(), v.clone()))
            .collect();
        self
    }
    fn with_only_model(mut self: Arc<Self>, model: &'static str) -> Arc<Self> {
        Arc::get_mut(&mut self).unwrap().only_model = Some(model);
        self
    }
    fn with_gate(mut self: Arc<Self>, entered: Arc<Notify>, release: Arc<Notify>) -> Arc<Self> {
        Arc::get_mut(&mut self).unwrap().gate = Some((entered, release));
        self
    }
    fn requests(&self) -> Vec<CompletionRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Provider for RecordingProvider {
    fn id(&self) -> &str {
        "recording"
    }
    fn capabilities(&self, model: &ModelRef) -> Option<Capabilities> {
        if self
            .only_model
            .is_some_and(|allowed| model.as_str() != allowed)
        {
            return None;
        }
        Some(Capabilities {
            streaming_tool_calls: true,
            usage_reporting: true,
            reasoning_request: true,
            max_context: self.max_context,
            ..Capabilities::default()
        })
    }
    async fn stream(
        &self,
        request: CompletionRequest,
        session: SessionId,
        message: MessageId,
    ) -> Result<EventStream, ProviderError> {
        self.requests.lock().unwrap().push(request);
        if let Some((entered, release)) = &self.gate {
            entered.notify_one();
            let (release, finish) = (release.clone(), self.finish);
            return Ok(Box::pin(stream::once(async move {
                release.notified().await;
                Ok(crate::events::finished(
                    session,
                    message,
                    Role::Assistant,
                    finish,
                ))
            })));
        }
        let emit_tools = !self.first_round_tools.is_empty()
            && if self.per_session_tools {
                self.seen_sessions.lock().unwrap().insert(session)
            } else {
                self.turn.fetch_add(1, Ordering::SeqCst) == 0
            };
        if emit_tools {
            let mut steps: Vec<FakeStep> = self
                .first_round_tools
                .iter()
                .map(|(name, input)| FakeStep::tool(name.clone(), input.clone()))
                .collect();
            steps.push(FakeStep::Finish(FinishReason::ToolCalls));
            return Ok(Box::pin(stream::iter(
                FakeProvider::materialize(&steps, session, message)
                    .into_iter()
                    .map(Ok),
            )));
        }
        Ok(Box::pin(stream::iter([
            Ok(crate::events::text_delta(
                session,
                message,
                PartId::new(),
                "Captured output".into(),
            )),
            Ok(crate::events::finished(
                session,
                message,
                Role::Assistant,
                self.finish,
            )),
        ])))
    }
}

struct CountingTool(&'static str, Arc<AtomicUsize>);

impl Tool for CountingTool {
    fn name(&self) -> &str {
        self.0
    }
    fn schema(&self) -> ToolSchema {
        crate::fixtures::object_tool(self.0, format!("{} tool", self.0))
    }
    fn execute<'a>(&'a self, _: &'a ToolCtx, _: Value) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(json!({ "ok": true }))
        })
    }
}

type RefreshFn = Box<dyn Fn(usize, &RuntimeRegistry) -> Result<bool, CoreError> + Send + Sync>;

struct FnRefresh {
    calls: Arc<AtomicUsize>,
    f: RefreshFn,
}

impl FnRefresh {
    fn new(
        calls: Arc<AtomicUsize>,
        f: impl Fn(usize, &RuntimeRegistry) -> Result<bool, CoreError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            calls,
            f: Box::new(f),
        })
    }
}

impl RuntimeCatalogRefresh for FnRefresh {
    fn refresh_if_changed<'a>(
        &'a self,
        runtime: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            (self.f)(call, runtime)
        })
    }
}

// ===========================================================================
// Section 1: Builtin Agents, Agent Catalog & Role/Roster
// ===========================================================================

fn core_agents_bundle_and_roster_invariants() {
    let multi_agent = support::first_party_bundle("hya/multi-agent");
    let multi_agent_ids: Vec<_> = multi_agent.bundles()[0]
        .agents()
        .iter()
        .map(|agent| agent.id.as_str())
        .collect();
    assert_eq!(multi_agent_ids, ["hya-reviewer", "hya-scout", "hya-task"]);

    // `hya/core-agents` is an ordinary bundle: `hya-main` is its default
    // agent and spawns any non-private agent; `hya-title` is private.
    let core = core_agents_bundle();
    assert_eq!(
        core.default_agent().map(AgentName::as_str),
        Some("hya-main")
    );
    let ids: Vec<_> = core.agents().iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["hya-main", "hya-title"]);
    for a in core.agents() {
        let main = a.id.as_str() == "hya-main";
        assert_eq!(a.private, !main);
        assert_eq!(
            a.role,
            if main {
                AgentRole::Main
            } else {
                AgentRole::Child
            }
        );
        assert_eq!(
            a.can_spawn
                .iter()
                .map(AgentName::as_str)
                .collect::<Vec<_>>(),
            if main { vec!["*"] } else { Vec::new() }
        );
        assert!(a.prompt.as_deref().is_some_and(|p| !p.trim().is_empty()));
        assert!(
            a.model_policy.model.is_none()
                && a.model_policy.category.is_none()
                && a.model_policy.reasoning.is_none()
        );
    }

    // No bundle declares a default agent: the roster is the compiled-in `hya-bare`.
    let bare = AgentCatalog::new(Arc::new(BundleCatalog::from_prepared(&[]).unwrap())).unwrap();
    assert_eq!(bare.default_agent_id(), "hya-bare");
    let bare_ids: Vec<_> = bare.all().iter().map(|a| a.stable_id).collect();
    assert_eq!(bare_ids, ["hya-bare"]);
    assert_eq!(
        bare.resolve("hya-bare").unwrap().origin,
        AgentOrigin::Builtin
    );
    assert!(bare.resolve("hya-main").is_none());

    // With `hya/core-agents`, `hya-main` is the default and `hya-bare` is gone.
    let full = catalog_from_bundles(&[]);
    assert_eq!(full.default_agent_id(), "hya-main");
    let full_ids: Vec<_> = full.all().iter().map(|a| a.stable_id).collect();
    assert_eq!(full_ids, ["hya-main", "hya-title"]);
    assert!(full.resolve("hya-bare").is_none());
    for d in full.all() {
        assert_eq!(
            d.origin,
            AgentOrigin::Bundle {
                bundle_id: "hya/core-agents"
            }
        );
    }
    assert_eq!(
        full.resolve("hya-main").unwrap(),
        full.resolve("bundle:hya/core-agents/agent/hya-main")
            .unwrap()
    );
    let selectable: Vec<_> = full.selectable().iter().map(|a| a.stable_id).collect();
    assert_eq!(selectable, ["hya-main"]);

    // The bare roster's identity keeps the `hya-bare` section; the full one
    // carries the core-agents bundle in its bundle identity instead.
    let verified_bare = AgentCatalog::new(Arc::new(
        BundleCatalog::from_verified_catalogs(&[]).unwrap(),
    ))
    .unwrap();
    let verified_full = catalog_from_verified(&[]);
    assert_ne!(
        verified_bare.semantic_identity_v1().unwrap(),
        verified_full.semantic_identity_v1().unwrap()
    );
}

fn two_default_agent_bundles_are_rejected() {
    let mut other = core_agents_bundle();
    other.identity.id = "acme/agents".into();
    other.agents = vec![prep_agent("acme-main")];
    other.default_agent = Some(AgentName::new("acme-main"));
    assert_eq!(
        BundleCatalog::from_prepared(&[core_agents_bundle(), other]).unwrap_err(),
        BundleError::DuplicateDefaultAgent {
            first: "hya/core-agents".into(),
            second: "acme/agents".into(),
        }
    );
}

async fn agent_catalog_bundle_resolution_shadowing_and_spawn_authorization() {
    let mut shadow = prep_agent("hya-bare");
    shadow.role = AgentRole::Child;
    let shadow_bc =
        BundleCatalog::from_prepared(&[make_bundle("acme/impostor", shadow, vec![])]).unwrap();
    assert_eq!(
        AgentCatalog::new(Arc::new(shadow_bc)).unwrap_err(),
        BundleError::BuiltinAgentIdShadowed {
            bundle_id: "acme/impostor".into(),
            agent_id: "hya-bare".into(),
        }
    );
    // `hya-main` is a bundle agent: a second claimer is a duplicate id.
    let mut impostor = prep_agent("hya-main");
    impostor.role = AgentRole::Child;
    assert_eq!(
        BundleCatalog::from_prepared(&[
            core_agents_bundle(),
            make_bundle("acme/impostor", impostor, vec![])
        ])
        .unwrap_err(),
        BundleError::DuplicateStableAgentId {
            stable_id: "hya-main".into(),
        }
    );

    let empty = catalog_from_bundles(&[]);
    assert!(
        !empty
            .spawnable("hya-main")
            .unwrap()
            .iter()
            .any(|a| a.stable_id == "acme-alpha")
    );
    assert!(matches!(
        empty.spawnable("no-such-agent"),
        Err(BundleError::UnknownAgentId { .. })
    ));

    let sub = |bid, aid, spawn: &[&str]| {
        let mut a = prep_agent(aid);
        a.role = AgentRole::Child;
        a.can_spawn = spawn.iter().map(|s| AgentName::new(*s)).collect();
        make_bundle(bid, a, vec![])
    };
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let cat = catalog_from_bundles(&[
        multi_agent,
        sub("acme/zeta", "acme-zeta", &[]),
        sub("acme/alpha", "acme-alpha", &[]),
        sub(
            "acme/lead",
            "acme-lead",
            &["hya-scout", "acme-alpha", "not-installed"],
        ),
    ]);
    let alpha = cat.resolve("acme-alpha").unwrap();
    assert_eq!(
        alpha.origin,
        AgentOrigin::Bundle {
            bundle_id: "acme/alpha"
        }
    );
    assert_eq!(alpha.origin.bundle_id(), Some("acme/alpha"));
    assert_eq!(
        cat.resolve("bundle:acme/alpha/agent/acme-alpha")
            .unwrap()
            .stable_id,
        "acme-alpha"
    );

    let ids = |caller| {
        cat.spawnable(caller)
            .unwrap()
            .iter()
            .map(|a| a.stable_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids("hya-main"),
        vec![
            "acme-alpha",
            "acme-lead",
            "acme-zeta",
            "hya-main",
            "hya-reviewer",
            "hya-scout",
            "hya-task"
        ]
    );
    assert!(cat.resolve_spawn("hya-main", "acme-alpha").is_ok());
    assert!(matches!(
        cat.resolve_spawn("hya-main", "hya-title"),
        Err(BundleError::AgentSpawnNotAllowed { .. })
    ));
    assert!(cat.spawnable("hya-title").unwrap().is_empty());

    assert_eq!(ids("acme-lead"), vec!["hya-scout", "acme-alpha"]);
    assert!(cat.resolve_spawn("acme-lead", "hya-scout").is_ok());
    assert!(cat.resolve_spawn("acme-lead", "acme-alpha").is_ok());
    assert!(matches!(
        cat.resolve_spawn("acme-lead", "hya-task"),
        Err(BundleError::AgentSpawnNotAllowed { .. })
    ));
    assert!(matches!(
        cat.resolve_spawn("acme-lead", "not-installed"),
        Err(BundleError::UnknownAgentId { .. })
    ));

    // Multi-agent bundle uses bundle origin and explicit can_spawn.
    let prepared = prepare_package(BundleSource::new(
        "set-runtime",
        vec![SourceFile::new(
            "bundle.yaml",
            "schema_version: 2\nkind: Bundle\nidentity: { id: acme/team, version: 1.0.0, publisher: acme }\nagents:\n  - { id: team-lead, role: main, can_spawn: [team-worker] }\n  - { id: team-worker, role: subagent }\n",
        )],
    ))
    .unwrap();
    let team_cat = catalog_from_verified(&[&prepared]);
    assert_eq!(
        team_cat
            .resolve_spawn("team-lead", "team-worker")
            .unwrap()
            .origin,
        AgentOrigin::Bundle {
            bundle_id: "acme/team"
        }
    );
    assert!(matches!(
        team_cat.resolve_spawn("team-worker", "team-lead"),
        Err(BundleError::AgentSpawnNotAllowed { .. })
    ));
    assert!(
        team_cat
            .resolve("bundle:acme/team/agent/team-worker")
            .is_some()
    );

    // Role selector vs can_spawn roster via SessionEngine.
    let engine = eng_with(
        test_catalog(&[
            ("lead", AgentRole::Main, &["research"]),
            ("research", AgentRole::Child, &[]),
            ("unlisted", AgentRole::Main, &[]),
        ]),
        Arc::new(FakeProvider::scripted(vec![])),
    )
    .await;
    let dir = TestDir::new("role-vs-roster");
    let binding = engine.bind_runtime(dir.path()).unwrap();

    let builtin_roster = engine
        .agent_roster_for_binding(&binding, "hya-main")
        .unwrap();
    let names: Vec<_> = builtin_roster.iter().map(|a| a.name.as_str()).collect();
    assert!(
        names.contains(&"research")
            && names.contains(&"hya-scout")
            && !names.contains(&"hya-title")
    );
    assert_eq!(
        builtin_roster
            .iter()
            .find(|a| a.name == "research")
            .map(|a| a.mode.as_str()),
        Some("subagent")
    );
    assert!(
        binding.resolve_spawn("hya-main", "hya-title").is_err()
            && binding.resolve_agent("hya-title").is_some()
    );
    assert_eq!(
        binding.resolve_agent("hya-main").unwrap().role,
        AgentRole::Main
    );
    assert_eq!(
        binding.resolve_agent("research").unwrap().role,
        AgentRole::Child
    );

    let lead_roster: Vec<_> = engine
        .agent_roster_for_binding(&binding, "lead")
        .unwrap()
        .iter()
        .map(|a| a.name.clone())
        .collect();
    assert_eq!(lead_roster, vec!["research"]);
    assert!(binding.resolve_spawn("lead", "research").is_ok());
    assert!(
        binding.resolve_spawn("lead", "unlisted").is_err()
            && binding.resolve_spawn("lead", "general").is_err()
    );
}

fn agent_catalog_private_and_first_party_agent_runs() {
    let mk = |bid, aid, priv_, spawn: &[&str]| {
        let mut a = prep_agent(aid);
        a.role = AgentRole::Child;
        a.private = priv_;
        a.can_spawn = spawn.iter().map(|s| AgentName::new(*s)).collect();
        make_bundle(bid, a, vec![])
    };
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let cat = catalog_from_bundles(&[
        multi_agent,
        mk("acme/helper", "acme-helper", true, &[]),
        mk("acme/lead", "acme-lead", false, &["acme-helper"]),
        mk("acme/other", "acme-other", false, &[]),
    ]);
    for builtin in ["hya-main", "bundle:hya/core-agents/agent/hya-main"] {
        assert!(
            !cat.spawnable(builtin)
                .unwrap()
                .iter()
                .any(|a| a.stable_id == "acme-helper")
        );
        for r in ["acme-helper", "bundle:acme/helper/agent/acme-helper"] {
            assert!(matches!(
                cat.resolve_spawn(builtin, r),
                Err(BundleError::AgentSpawnNotAllowed { .. })
            ));
            assert!(cat.resolve_agent_run(builtin, r).unwrap().private);
        }
    }
    assert!(matches!(
        cat.resolve_spawn("hya-task", "acme-helper"),
        Err(BundleError::AgentSpawnNotAllowed { .. })
    ));
    assert!(
        !cat.selectable()
            .iter()
            .any(|a| a.stable_id == "acme-helper")
    );
    assert!(
        cat.all()
            .iter()
            .any(|a| a.stable_id == "acme-helper" && a.private)
    );
    assert_eq!(
        cat.spawnable("acme-lead").unwrap()[0].stable_id,
        "acme-helper"
    );
    assert!(cat.resolve_spawn("acme-lead", "acme-helper").is_ok());
    assert!(cat.resolve_agent_run("acme-lead", "acme-helper").is_ok());
    for (caller, target, unknown) in [
        ("acme-other", "acme-helper", false),
        ("hya-title", "acme-helper", false),
        ("hya-main", "missing", true),
        ("missing", "acme-helper", true),
    ] {
        let err = cat.resolve_agent_run(caller, target).unwrap_err();
        assert_eq!(
            matches!(err, BundleError::UnknownAgentId { .. }),
            unknown,
            "{caller}->{target}: {err:?}"
        );
    }
    // An all-agents caller may direct a private agent (as a workflow node),
    // but never spawn it.
    assert!(
        cat.resolve_agent_run("hya-main", "hya-title")
            .unwrap()
            .private
    );

    for bundle_id in ["hya/goal", "hya/workflow"] {
        let prepared = support::first_party_bundle(bundle_id);
        let fp_cat = catalog_from_verified(&[prepared]);
        let agents = prepared.bundles()[0].agents();
        assert!(!agents.is_empty());
        for a in agents {
            assert!(a.private && fp_cat.resolve_spawn("hya-main", a.id.as_str()).is_err());
            assert!(fp_cat.resolve_agent_run("hya-main", a.id.as_str()).is_ok());
        }
        if bundle_id == "hya/goal" {
            assert!(
                fp_cat
                    .resolve_spawn("hya-goal-guide", "hya-goal-verifier")
                    .is_ok()
            );
        }
    }
}

// ===========================================================================
// Section 2: Fixed System Agents & Historical Agent Identity
// ===========================================================================

async fn title_agent_call_options_resolve_prompt_and_remembered_model() {
    let title_prompt = support::core_agents().bundles()[0]
        .agents()
        .iter()
        .find(|a| a.id.as_str() == "hya-title")
        .and_then(|a| a.prompt.as_deref())
        .unwrap();
    let dir = TestDir::new("fixed-title");
    std::fs::write(dir.path().join("AGENTS.md"), "ORDINARY_GUIDANCE_MARKER").unwrap();
    let provider = RecordingProvider::new();
    let engine = eng_with(builtin_only_catalog(), provider.clone()).await;

    let binding = engine.bind_runtime(dir.path()).unwrap();
    let def = binding.resolve_agent("hya-title").unwrap();
    assert_eq!(
        (def.origin, def.prompt),
        (
            AgentOrigin::Bundle {
                bundle_id: "hya/core-agents"
            },
            Some(title_prompt)
        )
    );
    assert!(
        !engine
            .agent_roster_for_binding(&binding, "hya-main")
            .unwrap()
            .iter()
            .any(|a| a.name == "hya-title")
    );
    assert!(binding.resolve_spawn("hya-main", "hya-title").is_err());

    // A private agent answers with its own prompt only; no model is
    // configured, so the caller picks one.
    let s1 = create_root_session(&engine, "hya-main", "session-fallback", dir.path()).await;
    let options = engine
        .agent_call_options(s1, "hya-title")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (options.system.as_deref(), options.model, options.reasoning),
        (Some(title_prompt), None, None)
    );
    assert!(
        engine
            .agent_call_options(s1, "missing-agent")
            .await
            .unwrap()
            .is_none()
    );

    // An eligible remembered preference becomes the agent's model.
    engine
        .runtime_registry()
        .publish_agent_model_preferences(BTreeMap::from([(
            "hya-title".into(),
            ModelRef::new("remembered/title"),
        )]));
    let s2 = create_root_session(&engine, "hya-main", "session-fallback", dir.path()).await;
    let options = engine
        .agent_call_options(s2, "hya-title")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (options.system.as_deref(), options.model),
        (Some(title_prompt), Some(ModelRef::new("remembered/title")))
    );
    assert!(provider.requests().is_empty());
}

async fn manual_compaction_waits_for_the_turn_lease() {
    let dir = TestDir::new("manual-compact-lease");
    let provider = RecordingProvider::new();
    let router = Arc::new(ProviderRouter::new().with(provider.clone()));
    let engine = engine_with_router_and_runtime(router, builtin_test_runtime(), allow_all()).await;

    // Manual compaction waits while a turn lease is held, then runs after drop.
    let empty = create_root_session(&engine, "hya-main", "session-model", dir.path()).await;
    let lease = engine.try_begin_turn(empty).unwrap();
    let summary = engine.summarize_session(empty);
    tokio::pin!(summary);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut summary)
            .await
            .is_err()
    );
    assert!(provider.requests().is_empty());
    drop(lease);
    assert!(
        summary
            .await
            .unwrap_err()
            .to_string()
            .contains("nothing to summarize")
    );
}

async fn historical_agent_identity_replay_fork_and_task_fallback() {
    const HISTORICAL: &str = "legacy-custom-agent-v1";
    let dir = TestDir::new("historical-identity");
    let provider = RecordingProvider::new();
    let mut base_a = prep_agent("base");
    base_a.prompt = Some("base prompt".into());
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let engine = eng_with(
        catalog_from_bundles(&[multi_agent, make_bundle("hya/test-base", base_a, vec![])]),
        provider.clone(),
    )
    .await;

    let src = create_root_session(&engine, HISTORICAL, "session-model", dir.path()).await;
    engine.admit_ok(src, "historical msg".into()).await;

    let created = engine
        .replay(src)
        .await
        .unwrap()
        .into_iter()
        .find_map(|e| match e.event {
            Event::SessionCreated { agent, .. } => Some(agent.as_str().to_string()),
            _ => None,
        });
    assert_eq!(created.as_deref(), Some(HISTORICAL));
    let src_proj = engine.read_projection(src).await.unwrap();
    assert_eq!(
        src_proj.session.agent.as_ref().map(AgentName::as_str),
        Some(HISTORICAL)
    );
    assert!(provider.requests().is_empty());

    // Read-only fork preserves exact bytes without provider/catalog lookup.
    let forked = create_root_session(&engine, HISTORICAL, "session-model", dir.path()).await;
    engine
        .copy_messages_to_session(forked, &src_proj, None)
        .await
        .unwrap();
    assert_eq!(
        engine
            .read_projection(forked)
            .await
            .unwrap()
            .session
            .agent
            .as_ref()
            .map(AgentName::as_str),
        Some(HISTORICAL)
    );
    assert!(provider.requests().is_empty());

    // Continuing both original and forked sessions falls back durably to the catalog default agent.
    let expected_fallback = engine
        .bind_runtime(dir.path())
        .unwrap()
        .agent_catalog()
        .default_agent_id()
        .to_string();
    engine.admit_ok(forked, "fork continue".into()).await;
    let base = agent_spec("base", "base-model", dir.path());
    for (idx, sess) in [src, forked].into_iter().enumerate() {
        engine.run_turn_ok(sess, &base).await;
        assert_eq!(provider.requests().len(), idx + 1);
        assert_eq!(
            engine
                .read_projection(sess)
                .await
                .unwrap()
                .session
                .agent
                .as_ref()
                .map(AgentName::as_str),
            Some(expected_fallback.as_str())
        );
        let events = engine.replay(sess).await.unwrap();
        assert!(events.iter().any(|e| matches!(&e.event, Event::AgentSwitched { agent, .. } if agent.as_str() == expected_fallback)));
        assert!(events.iter().any(|e| matches!(&e.event, Event::SessionCreated { agent, .. } if agent.as_str() == HISTORICAL)));
    }
}

// ===========================================================================
// Section 3: Agent Resource View
// ===========================================================================

async fn agent_resource_view_origin_plane_and_out_of_plane_refusal() {
    let dir = TestDir::new("resource-view-plane");
    dir.write_skill("workdir-skill");

    let (nb, cb) = ("hya/rv-narrowed", "hya/rv-clamped");
    let mut na = prep_agent("narrowed-agent");
    na.prompt = Some("narrowed".into());
    na.resource_view.allow = vec![format!("bundle:{nb}/skill/bundle-skill")];
    let mut ca = prep_agent("clamped-agent");
    ca.prompt = Some("clamped".into());
    let bundles = BundleCatalog::from_prepared(&[
        make_bundle(
            nb,
            na,
            vec![bundle_skill(nb, "bundle-skill", "embedded", "bundle body")],
        ),
        make_bundle(
            cb,
            ca,
            vec![bundle_skill(cb, "bundle-skill", "embedded", "bundle body")],
        ),
    ])
    .unwrap();
    let catalog = Arc::new(AgentCatalog::new(Arc::new(bundles)).unwrap());

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(local_runtime(support::stand_in_registry(), catalog));
    runtime
        .refresh(|c| c.register_tool(Arc::new(CountingTool("dynamic_marker", calls.clone()))))
        .unwrap();
    let provider =
        RecordingProvider::new().with_first_tools(true, &[("dynamic_marker", json!({}))]);
    let engine = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider.clone())),
        runtime,
        allow_all(),
    )
    .await;
    let base = agent_spec("general", "fake", dir.path());

    for id in [
        "narrowed-agent",
        "clamped-agent",
        hya_backend::engine::BARE_AGENT_ID,
    ] {
        let sess = create_root_session(&engine, id, "fake", dir.path()).await;
        prompt_turn(&engine, sess, "exercise", &base).await.unwrap();
    }

    let first: Vec<_> = provider.requests().into_iter().step_by(2).collect();
    assert_eq!(first.len(), 3);
    let t0 = req_tools(&first[0]);
    for forbidden in ["bash", "grep", "dynamic_marker", "skill"] {
        assert!(!t0.iter().any(|i| i == forbidden));
    }
    assert!(
        first[0]
            .tools
            .iter()
            .filter(|s| s.name.as_str() == "read")
            .all(|s| s.description.starts_with("Read a URI resource"))
    );
    let sys0 = first[0].system.as_deref().unwrap_or("");
    assert!(
        sys0.contains("bundle-skill")
            && sys0.contains("bundle body")
            && !sys0.contains("workdir-skill")
    );

    let t1 = req_tools(&first[1]);
    assert!(t1.contains(&"read".into()) && !t1.contains(&"dynamic_marker".into()));
    let sys1 = first[1].system.as_deref().unwrap_or("");
    assert!(sys1.contains("bundle-skill") && !sys1.contains("workdir-skill"));

    let t2 = req_tools(&first[2]);
    assert!(t2.contains(&"read".into()) && t2.contains(&"dynamic_marker".into()));
    let sys2 = first[2].system.as_deref().unwrap_or("");
    assert!(sys2.contains("workdir-skill") && !sys2.contains("bundle-skill"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    for (slug, reference) in [
        ("mcp", "harness:mcp/mcp__fixture__ping"),
        ("skill", "harness:skill/anything"),
    ] {
        let aid = format!("plane-refusal-{slug}");
        let mut a = prep_agent(&aid);
        a.prompt = Some("plane refusal".into());
        a.resource_view.allow = vec![reference.into()];
        let rt = local_runtime(
            support::stand_in_registry(),
            catalog_from_bundles(&[make_bundle(&format!("hya/plane-{slug}"), a, vec![])]),
        );
        let err = rt
            .bind_turn(dir.path())
            .unwrap()
            .has_selected_bundle_sidecar_capability(&aid);
        assert!(
            matches!(err, Err(BundleError::ResourceNotInPlane { ref plane, .. }) if plane == "internal-public")
        );
    }
}

async fn agent_resource_view_canonical_allow_deny_alias_and_mcp_dispatch() {
    let dir = TestDir::new("resource-view-alias-mcp");

    // Part A: allow + deny + alias share schema and dispatch.
    let calls = Arc::new(AtomicUsize::new(0));
    let tools = support::stand_in_registry();
    tools
        .register(Arc::new(CountingTool("dynamic_marker", calls.clone())))
        .unwrap();
    let mut a = prep_agent("alias-agent");
    a.prompt = Some("alias".into());
    a.resource_view = ResourceView {
        allow: vec![
            "harness:tool/dynamic_marker".into(),
            "harness:tool/read".into(),
        ],
        deny: vec!["harness:tool/read".into()],
        aliases: BTreeMap::from([("marker".into(), "harness:tool/dynamic_marker".into())]),
        namespace: None,
    };
    let cat = catalog_from_bundles(&[make_bundle("hya/alias-test", a, vec![])]);
    let provider = RecordingProvider::new().with_first_tools(
        false,
        &[("marker", json!({})), ("dynamic_marker", json!({}))],
    );
    let engine = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider.clone())),
        Arc::new(local_runtime(tools, cat)),
        crate::common::policy(&["Tool(dynamic_marker)"], &[]),
    )
    .await;
    let sess = create_root_session(&engine, "alias-agent", "fake", dir.path()).await;
    prompt_turn(
        &engine,
        sess,
        "marker",
        &agent_spec("alias-agent", "fake", dir.path()),
    )
    .await
    .unwrap();
    let req0 = &provider.requests()[0];
    let names = req_tools(req0);
    assert!(names.contains(&"marker".into()) && !names.contains(&"dynamic_marker".into()));
    assert!(
        req0.tools
            .iter()
            .filter(|s| s.name.as_str() == "read")
            .all(|s| s.description.starts_with("Read a URI resource"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Part B: selected MCP public name dispatches once with canonical MCP permission.
    let mcp_calls = Arc::new(AtomicUsize::new(0));
    let mcp_rt = Arc::new(local_runtime(
        support::stand_in_registry(),
        builtin_only_catalog(),
    ));
    mcp_rt
        .refresh(|c| {
            c.upsert_sources(vec![RuntimeSource::new(
                RuntimeSourceId::mcp("fixture"),
                [9; 32],
                Arc::new(()),
                vec![RuntimeSourceExport::tool(
                    "ping",
                    "mcp__fixture__ping",
                    vec![],
                    Arc::new(CountingTool("mcp__fixture__ping", mcp_calls.clone())),
                    ToolPermission::Mcp,
                )],
            )])
        })
        .unwrap();
    let mcp_prov =
        RecordingProvider::new().with_first_tools(false, &[("mcp__fixture__ping", json!({}))]);
    let mcp_eng = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(mcp_prov.clone())),
        mcp_rt,
        crate::common::policy(&["mcp__fixture__ping"], &[]),
    )
    .await;
    let ms = create_root_session(&mcp_eng, "general", "fake", dir.path()).await;
    prompt_turn(
        &mcp_eng,
        ms,
        "ping",
        &agent_spec("general", "fake", dir.path()),
    )
    .await
    .unwrap();
    assert!(req_tools(&mcp_prov.requests()[0]).contains(&"mcp__fixture__ping".into()));
    assert_eq!(mcp_calls.load(Ordering::SeqCst), 1);
}

async fn agent_resource_view_optional_allow_and_inherited_denials() {
    let dir = TestDir::new("resource-view-inherited");
    let calls = Arc::new(AtomicUsize::new(0));
    let tools = support::stand_in_registry();
    for name in ["alpha", "beta", "gamma", "delta"] {
        tools
            .register(Arc::new(CountingTool(name, calls.clone())))
            .unwrap();
    }
    // Offered to every agent that does not deny it, like a coordination tool.
    tools.set_view_flags(
        "delta",
        hya_backend::tool::ToolViewFlags {
            inject: Some(hya_backend::tool::ToolViewInject::Always),
            ..Default::default()
        },
    );
    let agent = |id: &str, allow: &[&str], deny: &[&str]| {
        let mut a = prep_agent(id);
        a.prompt = Some(id.into());
        a.resource_view.allow = allow.iter().map(|r| (*r).into()).collect();
        a.resource_view.deny = deny.iter().map(|r| (*r).into()).collect();
        a
    };
    // No tool named `later` is installed here.
    let listed = agent(
        "listed",
        &[
            "harness:skill/*",
            "harness:tool/alpha",
            "harness:tool/later",
        ],
        &[],
    );
    let sb = "hya/test-fixture-listed";
    let mut bundles = vec![make_bundle(
        sb,
        listed,
        vec![bundle_skill(sb, "notes", "embedded", "notes body")],
    )];
    let mut renamed = agent("renamed", &[], &[]);
    renamed
        .resource_view
        .aliases
        .insert("renamed_beta".into(), "harness:tool/beta".into());
    renamed.advertise.push("renamed_beta".into());
    // Like hya-plan, `delegator` names only some agents in `can_spawn`.
    let mut delegator = agent("delegator", &["harness:tool/alpha"], &[]);
    delegator.can_spawn = vec![AgentName::new("worker")];
    let mut refuser = agent("refuser", &[], &["harness:tool/beta"]);
    refuser.can_spawn = vec![AgentName::new("worker")];
    for a in [
        renamed,
        delegator,
        agent("worker", &["harness:tool/beta"], &[]),
        agent("open", &[], &[]),
        refuser,
        agent("delta-refuser", &[], &["harness:tool/delta"]),
        agent("no-skills", &["harness:tool/alpha"], &[]),
        agent(
            "typo",
            &["harness:tool/alpha"],
            &["harness:tool/never_declared"],
        ),
    ] {
        let id = format!("hya/test-fixture-{}", a.id.as_str());
        bundles.push(make_bundle(&id, a, Vec::new()));
    }
    let runtime = Arc::new(local_runtime(tools, catalog_from_bundles(&bundles)));
    let provider = RecordingProvider::new();
    let engine = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider.clone())),
        runtime.clone(),
        allow_all(),
    )
    .await;

    // An allow entry for a tool that is not installed selects nothing; a
    // deny of a name no bundle declares still fails. `harness:skill/*`
    // keeps skills.
    let binding = runtime.bind_turn(dir.path()).unwrap();
    let compiled = |id: &str| {
        binding
            .agent_resource_policy(id)
            .and_then(|p| binding.compile_agent_resources(&p))
    };
    let view = compiled("listed").unwrap();
    assert!(view.resolve_tool("alpha").is_some() && view.resolve_tool("beta").is_none());
    assert!(view.skills().iter().any(|s| s.name == "notes"));
    assert!(compiled("no-skills").unwrap().skills().is_empty());
    assert!(matches!(
        compiled("typo"),
        Err(BundleError::UnknownResourceReference { ref reference, .. })
            if reference == "harness:tool/never_declared"
    ));

    // A parent's refusal also removes valid aliases and advertised names.
    // Reapplying restrictions must not undo the earlier ones.
    let policy = binding.agent_resource_policy("renamed").unwrap();
    assert!(
        binding
            .compile_agent_resources(&policy)
            .unwrap()
            .resolve_tool("renamed_beta")
            .is_some()
    );
    let denied = binding
        .withheld_tools(
            &binding.agent_resource_policy("refuser").unwrap(),
            "renamed",
        )
        .unwrap();
    let narrowed = binding
        .compile_agent_resources(
            &policy
                .with_inherited_denials(denied)
                .with_inherited_denials(BTreeSet::from(["harness:tool/gamma".into()]))
                .with_inherited_denials(BTreeSet::new()),
        )
        .unwrap();
    for name in ["beta", "renamed_beta", "harness:tool/beta", "gamma"] {
        assert!(narrowed.resolve_tool(name).is_none());
        assert!(
            !narrowed
                .tool_schemas()
                .iter()
                .any(|schema| schema.name.as_str() == name)
        );
    }
    assert!(narrowed.resolve_tool("alpha").is_some());
    assert!(!narrowed.advertises("alpha"));

    let child_of = |parent: SessionId, agent: &'static str| {
        let (engine, workdir) = (&engine, dir.path().to_string_lossy().into_owned());
        async move {
            engine
                .create(CreateSession {
                    parent: Some(parent),
                    agent: agent.into(),
                    model: "fake".into(),
                    workdir,
                    project: None,
                    kind: SessionKind::Project,
                    additional_roots: Vec::new(),
                })
                .await
                .unwrap()
        }
    };
    let offered = |agent: &'static str, sess: SessionId| {
        let (engine, provider, dir) = (&engine, &provider, &dir);
        async move {
            prompt_turn(engine, sess, "go", &agent_spec(agent, "fake", dir.path()))
                .await
                .unwrap();
            let names = req_tools(provider.requests().last().unwrap());
            ["alpha", "beta", "gamma"].map(|n| names.iter().any(|x| x == n))
        }
    };

    // A spawned session is refused what its spawners were refused, through
    // every generation; an unrestricted spawner refuses nothing.
    let listed_root = create_root_session(&engine, "listed", "fake", dir.path()).await;
    assert_eq!(offered("listed", listed_root).await, [true, false, false]);
    let child = child_of(listed_root, "open").await;
    assert_eq!(offered("open", child).await, [true, false, false]);
    let grandchild = child_of(child, "open").await;
    assert_eq!(offered("open", grandchild).await, [true, false, false]);
    let open_root = create_root_session(&engine, "open", "fake", dir.path()).await;
    assert_eq!(offered("open", open_root).await, [true, true, true]);
    let open_child = child_of(open_root, "open").await;
    assert_eq!(offered("open", open_child).await, [true, true, true]);
    let refuser_root = create_root_session(&engine, "refuser", "fake", dir.path()).await;
    let refused_child = child_of(refuser_root, "open").await;
    assert_eq!(offered("open", refused_child).await, [true, false, true]);
    // An agent named in `can_spawn` gets what its own view grants, minus
    // what its spawner denies. Any other agent is also refused what the
    // spawner's `allow` leaves out.
    let delegator_root = create_root_session(&engine, "delegator", "fake", dir.path()).await;
    assert_eq!(
        offered("delegator", delegator_root).await,
        [true, false, false]
    );
    let named = child_of(delegator_root, "worker").await;
    assert_eq!(offered("worker", named).await, [false, true, false]);
    let unnamed = child_of(delegator_root, "open").await;
    assert_eq!(offered("open", unnamed).await, [true, false, false]);
    let named_refused = child_of(refuser_root, "worker").await;
    assert_eq!(
        offered("worker", named_refused).await,
        [false, false, false]
    );
    // An injected tool is passed on only when a spawner denies it.
    let offers_delta = |sess: SessionId| {
        let (engine, provider, dir) = (&engine, &provider, &dir);
        async move {
            prompt_turn(engine, sess, "go", &agent_spec("open", "fake", dir.path()))
                .await
                .unwrap();
            req_tools(provider.requests().last().unwrap()).contains(&"delta".to_string())
        }
    };
    assert!(offers_delta(refused_child).await);
    let delta_refuser = create_root_session(&engine, "delta-refuser", "fake", dir.path()).await;
    assert!(!offers_delta(delta_refuser).await);
    assert!(!offers_delta(child_of(delta_refuser, "open").await).await);
    // A malformed parent policy must not silently become the default policy.
    let invalid = create_root_session(&engine, "typo", "fake", dir.path()).await;
    let invalid_child = child_of(invalid, "open").await;
    let result = prompt_turn(
        &engine,
        invalid_child,
        "go",
        &agent_spec("open", "fake", dir.path()),
    )
    .await;
    assert!(result.unwrap_err().to_string().contains("never_declared"));
    // The refusal survives a narrower agent in between.
    let mixed = child_of(refused_child, "listed").await;
    assert_eq!(offered("listed", mixed).await, [true, false, false]);
}

async fn spawn(engine: &SessionEngine, parent: SessionId, agent: &str, dir: &Path) -> SessionId {
    engine
        .create(CreateSession {
            parent: Some(parent),
            agent: agent.into(),
            model: "fake".into(),
            workdir: dir.to_string_lossy().into_owned(),
            project: None,
            kind: SessionKind::Project,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap()
}

/// The tools offered to `sess` on its next turn, with their descriptions.
async fn offered_tools(
    engine: &SessionEngine,
    provider: &RecordingProvider,
    sess: SessionId,
    agent: &str,
    dir: &Path,
) -> BTreeMap<String, String> {
    prompt_turn(engine, sess, "go", &agent_spec(agent, "fake", dir))
        .await
        .unwrap();
    let req = provider.requests().pop().unwrap();
    req.tools
        .iter()
        .map(|s| (s.name.as_str().into(), s.description.clone()))
        .collect()
}

/// A spawner's `deny` refuses a full-plane child the tool its name means
/// there: an installed tool outside the spawner's plane, known to the
/// spawner only by the local id its bundle declares, and a tool that
/// replaces the builtin the spawner denied. The refusal reaches every
/// generation.
async fn spawner_deny_outside_its_plane_reaches_a_full_plane_child() {
    let dir = TestDir::new("deny-outside-plane");
    let mut ro = prep_agent("ro");
    ro.prompt = Some("ro".into());
    ro.resource_view.deny = vec!["harness:tool/jsfetch".into(), "edit".into()];
    let bundles = BundleCatalog::from_prepared(&[make_bundle("acme/ro", ro, vec![])]).unwrap();
    let catalog = Arc::new(AgentCatalog::new(Arc::new(bundles)).unwrap());
    let runtime = Arc::new(local_runtime(support::stand_in_registry(), catalog));
    // On the full plane only: a qualified export like an agentless JS
    // bundle's, and a plugin tool that takes over the name `edit`.
    let calls = Arc::new(AtomicUsize::new(0));
    let source = |id: &str, local: &str, name: &'static str, aliases: Vec<String>| {
        RuntimeSource::new(
            RuntimeSourceId::plugin(id),
            [7; 32],
            Arc::new(()),
            vec![RuntimeSourceExport::tool(
                local,
                name,
                aliases,
                Arc::new(CountingTool(name, calls.clone())),
                ToolPermission::Tool,
            )],
        )
    };
    runtime
        .refresh(|c| {
            c.upsert_sources(vec![
                source("net", "jsfetch", "net__jsfetch", vec![]),
                source("alpha", "edit", "alpha__edit", vec!["edit".into()]),
            ])
        })
        .unwrap();
    runtime.set_known_bundle_tools(BTreeSet::from(["jsfetch".into()]));
    let binding = runtime.bind_turn(dir.path()).unwrap();
    let policy = binding.agent_resource_policy("ro").unwrap();
    assert!(binding.compile_agent_resources(&policy).is_ok());
    let provider = RecordingProvider::new();
    let engine = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider.clone())),
        runtime,
        allow_all(),
    )
    .await;
    let offered = |sess: SessionId, agent: &'static str| {
        let (engine, provider, dir) = (&engine, &provider, &dir);
        async move {
            let tools = offered_tools(engine, provider, sess, agent, dir.path()).await;
            [
                tools.contains_key("net__jsfetch"),
                tools.get("edit").map(String::as_str) == Some("alpha__edit tool"),
                tools.contains_key("edit"),
            ]
        }
    };
    let bare = hya_backend::engine::BARE_AGENT_ID;
    let bare_root = create_root_session(&engine, bare, "fake", dir.path()).await;
    assert_eq!(offered(bare_root, bare).await, [true, true, true]);
    let root = create_root_session(&engine, "ro", "fake", dir.path()).await;
    assert_eq!(offered(root, "ro").await, [false, false, false]);
    let child = spawn(&engine, root, bare, dir.path()).await;
    assert_eq!(offered(child, bare).await, [false, false, false]);
    let grandchild = spawn(&engine, child, bare, dir.path()).await;
    assert_eq!(offered(grandchild, bare).await, [false, false, false]);
}

/// A bundle owner whose native `kshell` is installed as `harness:tool/kshell`.
struct Native(ToolRegistrySnapshot);
impl RuntimeSourceOwner for Native {
    fn register_native_tools(&self, reg: &ToolRegistry) -> Result<(), String> {
        let tool = self.0.resolve("kshell").unwrap().tool;
        reg.register(tool).map_err(|e| e.to_string())
    }
    fn native_tools(&self) -> Option<&ToolRegistrySnapshot> {
        Some(&self.0)
    }
}

/// A tool refused under its harness id stays refused to a child of the
/// bundle that ships it, which selects the same tool by its bundle id.
async fn spawner_deny_follows_a_native_tool_to_its_bundle_id() {
    let dir = TestDir::new("deny-native-bundle-id");
    let mut worker = prep_agent("worker");
    worker.prompt = Some("worker".into());
    worker.resource_view.allow = vec!["bundle:acme/kit/tool/kshell".into()];
    let mut kit = make_bundle("acme/kit", worker, vec![]);
    kit.tools = vec![PreparedResource {
        local_id: "kshell".into(),
        stable_id: "bundle:acme/kit/tool/kshell".into(),
        source_path: "resources/tools/kshell.json".into(),
        digest: "test-only".into(),
        content: String::new(),
        binary_base64: None,
        aliases: Vec::new(),
        overrides: None,
    }];
    let mut orch = prep_agent("orch");
    orch.prompt = Some("orch".into());
    orch.resource_view.deny = vec!["harness:tool/kshell".into()];
    orch.can_spawn = vec![AgentName::new("worker")];
    let bundles =
        BundleCatalog::from_prepared(&[kit, make_bundle("acme/orch", orch, vec![])]).unwrap();
    let catalog = Arc::new(AgentCatalog::new(Arc::new(bundles)).unwrap());
    let runtime = Arc::new(local_runtime(support::stand_in_registry(), catalog));
    let exports = ToolRegistry::default();
    exports
        .register(Arc::new(CountingTool("kshell", Arc::default())))
        .unwrap();
    runtime
        .refresh(|c| {
            c.upsert_sources(vec![RuntimeSource::new(
                RuntimeSourceId::bundle("acme/kit"),
                [8; 32],
                Arc::new(Native(exports.snapshot())),
                vec![],
            )])
        })
        .unwrap();
    let provider = RecordingProvider::new();
    let engine = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(provider.clone())),
        runtime,
        allow_all(),
    )
    .await;
    let offered = |sess: SessionId, agent: &'static str| {
        let (engine, provider, dir) = (&engine, &provider, &dir);
        async move {
            offered_tools(engine, provider, sess, agent, dir.path())
                .await
                .contains_key("kshell")
        }
    };
    let worker_root = create_root_session(&engine, "worker", "fake", dir.path()).await;
    assert!(offered(worker_root, "worker").await);
    let root = create_root_session(&engine, "orch", "fake", dir.path()).await;
    assert!(!offered(root, "orch").await);
    let child = spawn(&engine, root, "worker", dir.path()).await;
    assert!(!offered(child, "worker").await);
}

/// On the full plane `harness:skill/*` selects every skill only for an agent
/// that keeps the skill tool; without it, only its own bundle's skills.
fn all_skills_wildcard_follows_the_skill_tool() {
    let dir = TestDir::new("all-skills-wildcard");
    dir.write_skill("proj");
    let view = |allow: &str, deny: &str| format!("{{ allow: [{allow}], deny: [{deny}] }}");
    let (wild, read, skill) = (
        "'harness:skill/*'",
        "'harness:tool/read'",
        "'harness:tool/skill'",
    );
    let yaml = format!(
        "schema_version: 2\nkind: Bundle\nidentity: {{ id: acme/full, version: 1.0.0, publisher: acme }}\ntool_plane: full\nresources:\n  skills: [{{ id: own, path: resources/skills/own.md }}]\nagents:\n  - {{ id: wild-listed, role: main, resource_view: {} }}\n  - {{ id: wild-denied, role: main, resource_view: {} }}\n  - {{ id: wild-control, role: main, resource_view: {} }}\n  - {{ id: wild-named, role: main, resource_view: {} }}\n",
        view(&format!("{wild}, {read}"), ""),
        view(&format!("{wild}, {read}, {skill}"), skill),
        view(&format!("{wild}, {read}, {skill}"), ""),
        view("'harness:skill/proj'", ""),
    );
    let mut prepared = prepare_package(BundleSource::new(
        "full",
        vec![
            SourceFile::new("bundle.yaml", yaml),
            SourceFile::new(
                "resources/skills/own.md",
                "---\nname: own\ndescription: own skill\n---\nown body\n",
            ),
        ],
    ))
    .unwrap();
    prepared.set_verified_trust(hya_backend::bundle::TrustTier::Official);
    let rt = local_runtime(
        support::stand_in_registry(),
        catalog_from_verified(&[&prepared]),
    );
    let binding = rt.bind_turn(dir.path()).unwrap();
    let skills = |id: &str| {
        binding
            .agent_resource_policy(id)
            .and_then(|p| binding.compile_agent_resources(&p))
            .map(|v| {
                v.skills()
                    .iter()
                    .map(|s| s.name.clone())
                    .collect::<BTreeSet<_>>()
            })
    };
    let own = ["bundle:acme/full/skill/own", "own"].map(String::from);
    assert_eq!(skills("wild-listed").unwrap(), BTreeSet::from(own.clone()));
    assert_eq!(skills("wild-denied").unwrap(), BTreeSet::from(own.clone()));
    let all = [&own[..], &["harness:skill/proj".into(), "proj".into()]].concat();
    assert_eq!(skills("wild-control").unwrap(), BTreeSet::from_iter(all));
    // Naming a harness skill without the skill tool is a manifest mistake.
    assert!(matches!(
        skills("wild-named"),
        Err(BundleError::InvalidManifest { ref detail, .. }) if detail.contains("skill tool facade")
    ));
}

async fn fenced_turn_and_its_spawns_are_limited_by_the_sessions_agent() {
    let dir = TestDir::new("fenced-inherited");
    let calls = Arc::new(AtomicUsize::new(0));
    let tools = support::stand_in_registry();
    for name in ["alpha", "beta", "gamma"] {
        tools
            .register(Arc::new(CountingTool(name, calls.clone())))
            .unwrap();
    }
    let agent = |id: &str, allow: &[&str]| {
        let mut a = prep_agent(id);
        a.resource_view.allow = allow.iter().map(|r| (*r).into()).collect();
        a
    };
    let mut delegator = agent("delegator", &["harness:tool/alpha"]);
    delegator.can_spawn = vec![AgentName::new("worker")];
    let bundles = [
        delegator,
        agent("worker", &["harness:tool/beta"]),
        agent("open", &[]),
    ]
    .map(|a| {
        let id = format!("hya/test-fixture-{}", a.id.as_str());
        make_bundle(&id, a, Vec::new())
    });
    let runtime = Arc::new(local_runtime(tools, catalog_from_bundles(&bundles)));
    let store = SessionStore::connect_memory().await.unwrap();
    let provider = RecordingProvider::new();
    let (permission, _rx) = PermissionPlane::new(allow_all());
    let engine = SessionEngine::new(
        store.clone(),
        Arc::new(ProviderRouter::new().with(provider.clone())),
        runtime,
        permission,
        EventBus::default(),
    );
    let root = create_root_session(&engine, "delegator", "fake", dir.path()).await;
    // `delegator` names `worker` in `can_spawn` but not `open`, so a fenced
    // turn of an `open` child is left only `alpha` and one of a `worker` child
    // keeps `beta`. A session the child spawns is limited by the child's agent.
    let offered = || {
        let names = req_tools(provider.requests().last().unwrap());
        ["alpha", "beta", "gamma"].map(|n| names.iter().any(|x| x == n))
    };
    for (own, expected) in [
        ("open", [true, false, false]),
        ("worker", [false, true, false]),
    ] {
        let child = engine
            .create(CreateSession {
                parent: Some(root),
                agent: own.into(),
                model: "fake".into(),
                workdir: dir.path().to_string_lossy().into_owned(),
                project: None,
                kind: SessionKind::Project,
                additional_roots: Vec::new(),
            })
            .await
            .unwrap();
        let owner = OwnerRunId::new();
        let fence = store
            .acquire_bundle_claim(
                hya_native_v3_wire::domain::SESSION_FENCE_CLAIMS,
                &child.to_string(),
                &owner.as_uuid().to_string(),
                None,
                None,
            )
            .await
            .unwrap();
        let claim = hya_native_v3_wire::domain::ActorClaim {
            actor_id: child,
            epoch: hya_native_v3_wire::domain::ActorEpoch::from_storage(fence.epoch),
            owner_run_id: owner,
        };
        let binding = engine.bind_session_runtime(root, dir.path()).await.unwrap();
        let agents = engine.agent_roster_for_binding(&binding, own).unwrap();
        let resources = engine
            .agent_resource_policy_for_binding(&binding, own)
            .unwrap();
        let admitted = engine
            .admit_user_prompt_with_binding(Some(&claim), child, "go".into(), &binding, own)
            .await
            .unwrap();
        engine
            .run_driven_turn(
                child,
                hya_backend::engine::DrivenTurn {
                    agent: agent_spec(own, "fake", dir.path()),
                    binding,
                    resolved: Some((agents, resources)),
                    claim: Some(claim),
                    guidance: None,
                    route: None,
                    lease: None,
                    admitted_prompt: Some(admitted),
                },
                &hya_backend::engine::FencedSidecars::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(offered(), expected, "fenced turn of a {own} child");

        let grandchild = engine
            .create(CreateSession {
                parent: Some(child),
                agent: "open".into(),
                model: "fake".into(),
                workdir: dir.path().to_string_lossy().into_owned(),
                project: None,
                kind: SessionKind::Project,
                additional_roots: Vec::new(),
            })
            .await
            .unwrap();
        prompt_turn(
            &engine,
            grandchild,
            "go",
            &agent_spec("open", "fake", dir.path()),
        )
        .await
        .unwrap();
        assert_eq!(offered(), expected, "open grandchild of a {own} child");
    }
}

// ===========================================================================
// Section 4: Agent Effort, Model Config, Preferences, Categories & Selection
// ===========================================================================

type HookBoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

struct BetweenRoundsTool(&'static str, Arc<dyn Fn() -> HookBoxFuture + Send + Sync>);

impl Tool for BetweenRoundsTool {
    fn name(&self) -> &str {
        self.0
    }
    fn schema(&self) -> ToolSchema {
        crate::fixtures::object_tool(self.0, "between-round hook")
    }
    fn execute<'a>(&'a self, _: &'a ToolCtx, _: Value) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            (self.1)().await;
            Ok(json!({ "ok": true }))
        })
    }
}

fn effort_engine(
    store: SessionStore,
    provider: Arc<RecordingProvider>,
    hook: BetweenRoundsTool,
) -> SessionEngine {
    let tools = support::stand_in_registry();
    tools.register(Arc::new(hook)).unwrap();
    let (perm, _asks) = PermissionPlane::new(allow_all());
    SessionEngine::new(
        store,
        Arc::new(ProviderRouter::new().with(provider)),
        test_runtime(Arc::new(tools)),
        perm,
        EventBus::default(),
    )
    .with_round_retry_waits(&ZERO_RETRY_WAITS)
}

async fn agent_effort_precedence_between_round_updates_and_corrupt_propagation() {
    let dir = TestDir::new("effort-precedence");

    // Part A: roster annotation precedence (preference > configured > authored > none).
    let store = SessionStore::connect_memory().await.unwrap();
    let owner = OwnerRunId::new();
    store.claim_runtime_owner(owner).unwrap();
    let (perm, _) = PermissionPlane::new(PermissionPolicy::default());
    let roster_eng = SessionEngine::new(
        store.clone(),
        Arc::new(ProviderRouter::new()),
        builtin_test_runtime(),
        perm,
        EventBus::default(),
    );
    roster_eng
        .runtime_registry()
        .publish_agent_effort_configuration(
            [
                ("scout".into(), ReasoningEffort::Low),
                ("review".into(), ReasoningEffort::Medium),
            ]
            .into_iter()
            .collect(),
        );
    store
        .upsert_agent_effort_preference(owner, "review", "high", 1)
        .await
        .unwrap();
    let row = |name: &str, authored: Option<&str>| AgentDef {
        name: name.into(),
        description: None,
        category: None,
        mode: "subagent".into(),
        effort: authored.map(str::to_string),
        effort_source: authored.map(|_| "authored".into()),
    };
    let annotated = roster_eng
        .annotate_agent_efforts(
            vec![
                row("scout", Some("max")),
                row("review", Some("low")),
                row("deep", Some("xhigh")),
                row("general", None),
            ]
            .into(),
            None,
        )
        .await
        .unwrap();
    let shown: Vec<_> = annotated
        .iter()
        .map(|a| {
            (
                a.name.as_str(),
                a.effort.as_deref(),
                a.effort_source.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        shown,
        [
            ("scout", Some("low"), Some("configured")),
            ("review", Some("high"), Some("preference")),
            ("deep", Some("xhigh"), Some("authored")),
            ("general", None, None),
        ]
    );
    assert_eq!(
        roster_eng.agent_effort("review", None, None).await.unwrap(),
        Some((ReasoningEffort::High, AgentEffortSource::Preference))
    );
    assert_eq!(
        roster_eng
            .agent_effort("general", None, None)
            .await
            .unwrap(),
        None
    );

    // Part B: healthy preference change between rounds takes effect in round 2.
    let store = SessionStore::connect_memory().await.unwrap();
    let owner = OwnerRunId::new();
    store.claim_runtime_owner(owner).unwrap();
    store
        .upsert_agent_effort_preference(owner, "hya-main", "low", 1)
        .await
        .unwrap();
    let s_clone = store.clone();
    let prov = RecordingProvider::new().with_first_tools(false, &[("bump_effort", json!({}))]);
    let eng = effort_engine(
        store,
        prov.clone(),
        BetweenRoundsTool(
            "bump_effort",
            Arc::new(move || {
                let s = s_clone.clone();
                Box::pin(async move {
                    s.upsert_agent_effort_preference(owner, "hya-main", "high", 2)
                        .await
                        .unwrap();
                })
            }),
        ),
    );
    let sess = create_root_session(&eng, "hya-main", "fake", dir.path()).await;
    assert_eq!(
        prompt_turn(
            &eng,
            sess,
            "check",
            &agent_spec("hya-main", "fake", dir.path())
        )
        .await
        .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(
        prov.requests()
            .iter()
            .map(|r| r.reasoning)
            .collect::<Vec<_>>(),
        vec![Some(ReasoningEffort::Low), Some(ReasoningEffort::High)]
    );

    // Part C: corrupt effort data propagates InvalidPreferenceData without fallback.
    let store = SessionStore::connect_memory().await.unwrap();
    let owner = OwnerRunId::new();
    store.claim_runtime_owner(owner).unwrap();
    store
        .upsert_agent_effort_preference(owner, "hya-main", "low", 1)
        .await
        .unwrap();
    let s_clone = store.clone();
    let prov = RecordingProvider::new().with_first_tools(false, &[("corrupt_effort", json!({}))]);
    let eng = effort_engine(
        store,
        prov.clone(),
        BetweenRoundsTool(
            "corrupt_effort",
            Arc::new(move || {
                let s = s_clone.clone();
                Box::pin(async move {
                    let mut tx = s.begin_transaction().await.unwrap();
                    sqlx::query("UPDATE agent_effort_preference SET effort = '' WHERE agent_id = 'hya-main'")
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                    tx.commit().await.unwrap();
                })
            }),
        ),
    );
    let sess = create_root_session(&eng, "hya-main", "fake", dir.path()).await;
    let err = prompt_turn(
        &eng,
        sess,
        "corrupt",
        &agent_spec("hya-main", "fake", dir.path()),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        CoreError::Store(StoreError::InvalidPreferenceData { .. })
    ));
    assert_eq!(
        prov.requests()
            .iter()
            .map(|r| r.reasoning)
            .collect::<Vec<_>>(),
        vec![Some(ReasoningEffort::Low)]
    );
}

#[cfg(target_os = "linux")]
struct ShmWriteHold(std::fs::File);

#[cfg(target_os = "linux")]
impl ShmWriteHold {
    fn lock_op(file: &std::fs::File, l_type: libc::c_short) -> libc::c_int {
        use std::os::unix::io::AsRawFd;
        let lock = libc::flock {
            l_type,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 120,
            l_len: 8,
            l_pid: 0,
        };
        unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &lock) }
    }
    fn acquire(db: &Path) -> Self {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(format!("{}-shm", db.display()))
            .unwrap();
        assert_eq!(Self::lock_op(&file, libc::F_WRLCK as libc::c_short), 0);
        Self(file)
    }
}

#[cfg(target_os = "linux")]
impl Drop for ShmWriteHold {
    fn drop(&mut self) {
        let _ = Self::lock_op(&self.0, libc::F_UNLCK as libc::c_short);
    }
}

#[cfg(target_os = "linux")]
async fn agent_effort_storage_fault_round_one_fail_vs_round_two_reuse() {
    // Part A: read fault after round 1 reuses round 1 effort.
    let dir_a = TestDir::new("effort-shm-reuse");
    let db_a = dir_a.path().join("hya.db");
    let store_a =
        SessionStore::connect_with_write_timeout(db_a.to_str().unwrap(), Duration::from_millis(40))
            .await
            .unwrap();
    let owner = OwnerRunId::new();
    store_a.claim_runtime_owner(owner).unwrap();
    store_a
        .upsert_agent_effort_preference(owner, "hya-main", "high", 1)
        .await
        .unwrap();
    store_a
        .upsert_model_effort_preference(owner, "fake", "model", "low", 1)
        .await
        .unwrap();
    let slot: Arc<Mutex<Option<ShmWriteHold>>> = Arc::new(Mutex::new(None));
    let (slot_c, db_c) = (Arc::clone(&slot), db_a.clone());
    let prov_a = RecordingProvider::new().with_first_tools(false, &[("stall_disk", json!({}))]);
    let eng_a = effort_engine(
        store_a.clone(),
        prov_a.clone(),
        BetweenRoundsTool(
            "stall_disk",
            Arc::new(move || {
                let (s, d) = (Arc::clone(&slot_c), db_c.clone());
                Box::pin(async move {
                    *s.lock().unwrap() = Some(ShmWriteHold::acquire(&d));
                })
            }),
        ),
    );
    let work_a = dir_a.path().join("work");
    std::fs::create_dir_all(&work_a).unwrap();
    let sess_a = create_root_session(&eng_a, "hya-main", "fake/model", &work_a).await;
    eng_a.admit_ok(sess_a, "stall".into()).await;
    store_a.read_projection(sess_a).await.unwrap();
    eng_a
        .expect_stop(sess_a, &agent_spec("hya-main", "fake/model", &work_a))
        .await;
    assert_eq!(
        prov_a
            .requests()
            .iter()
            .map(|r| r.reasoning)
            .collect::<Vec<_>>(),
        vec![Some(ReasoningEffort::High), Some(ReasoningEffort::High)]
    );
    drop(slot.lock().unwrap().take());

    // Part B: first preference read failure fails the turn with StorageTimeout.
    let dir_b = TestDir::new("effort-shm-first-fail");
    let db_b = dir_b.path().join("hya.db");
    let store_b =
        SessionStore::connect_with_write_timeout(db_b.to_str().unwrap(), Duration::from_millis(40))
            .await
            .unwrap();
    let owner_b = OwnerRunId::new();
    store_b.claim_runtime_owner(owner_b).unwrap();
    let eng_b = effort_engine(
        store_b.clone(),
        RecordingProvider::new(),
        BetweenRoundsTool("noop", Arc::new(|| Box::pin(async {}))),
    );
    let work_b = dir_b.path().join("work");
    std::fs::create_dir_all(&work_b).unwrap();
    let sess_b = create_root_session(&eng_b, "hya-main", "fake", &work_b).await;
    eng_b.admit_ok(sess_b, "first fail".into()).await;
    store_b.read_projection(sess_b).await.unwrap();
    let _stall = ShmWriteHold::acquire(&db_b);
    store_b
        .append_ok(sess_b, &crate::events::title(sess_b, "degrade".into()))
        .await;
    assert!(matches!(store_b.health(), StoreHealth::Degraded { .. }));
    let err = eng_b
        .run_turn(
            sess_b,
            &agent_spec("hya-main", "fake", &work_b),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        CoreError::Store(StoreError::StorageTimeout { .. })
    ));
}

async fn agent_model_configuration_session_override_and_model_selection() {
    let dir = TestDir::new("agent-model-config");
    let m = |v: &str| ModelRef::new(format!("fake/{v}"));

    // Empty layers preserve semantic binding identity.
    let rt = local_runtime(support::stand_in_registry(), builtin_only_catalog());
    let baseline = rt.bind_turn(dir.path()).unwrap();
    let empty = baseline
        .clone()
        .with_agent_model_configuration(AgentModelConfiguration::default())
        .with_session_agent_models(BTreeMap::new());
    let (perm, _) = PermissionPlane::new(PermissionPolicy::default());
    assert_eq!(
        baseline.semantic_fingerprint_v1(&perm),
        empty.semantic_fingerprint_v1(&perm)
    );

    // Pre-session configuration + root-scoped override replay/isolation/immutability/precedence.
    let provider = RecordingProvider::new();
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let engine = eng_with(catalog_from_bundles(&[multi_agent]), provider.clone()).await;
    engine
        .runtime_registry()
        .publish_agent_model_configuration(AgentModelConfiguration {
            builtin: BTreeMap::new(),
            bundles: BTreeMap::from([(
                "hya/multi-agent".into(),
                BTreeMap::from([("hya-task".into(), m("configured"))]),
            )]),
        });
    let root = create_root_session(&engine, "hya-task", "fake/base", dir.path()).await;
    let child = engine
        .create(crate::fixtures::project(
            Some(root),
            "hya-task",
            m("base"),
            dir.path().to_string_lossy().into_owned(),
        ))
        .await
        .unwrap();
    let other_root = create_root_session(&engine, "hya-task", "fake/base", dir.path()).await;

    let cfg_bind = engine.bind_session_runtime(root, dir.path()).await.unwrap();
    assert_eq!(
        cfg_bind.configured_agent_model("hya-task"),
        Some(&m("configured"))
    );
    assert_eq!(
        cfg_bind
            .resolve_agent("hya-task")
            .unwrap()
            .model_policy
            .model
            .as_deref(),
        Some("fake/configured")
    );

    engine
        .set_agent_model_override(child, AgentName::new("hya-task"), Some(m("temporary")))
        .await
        .unwrap();
    assert!(engine.replay(root).await.unwrap().iter().any(|e| matches!(
        &e.event,
        Event::SessionAgentModelOverrideSet { session, agent, model: Some(ov) }
            if *session == root && agent.as_str() == "hya-task" && ov == &m("temporary")
    )));
    assert_eq!(
        engine
            .read_projection(root)
            .await
            .unwrap()
            .session
            .agent_model_overrides
            .get("hya-task"),
        Some(&m("temporary"))
    );

    let old_bind = engine.bind_session_runtime(root, dir.path()).await.unwrap();
    let child_bind = engine
        .bind_session_runtime(child, dir.path())
        .await
        .unwrap();
    let other_bind = engine
        .bind_session_runtime(other_root, dir.path())
        .await
        .unwrap();
    assert_eq!(
        child_bind.session_agent_model("hya-task"),
        Some(&m("temporary"))
    );
    assert_eq!(
        child_bind
            .resolve_agent("hya-task")
            .unwrap()
            .model_policy
            .model
            .as_deref(),
        Some("fake/temporary")
    );
    assert_eq!(other_bind.session_agent_model("general"), None);

    let agent = agent_spec("hya-task", "fake/base", dir.path());
    prompt_turn(&engine, root, "omitted", &agent).await.unwrap();
    engine.admit_ok(root, "explicit".into()).await;
    engine
        .run_turn_with_external_dirs_and_guidance(
            root,
            &agent,
            CancellationToken::new(),
            &[],
            None,
            Some(m("explicit")),
        )
        .await
        .unwrap();
    prompt_turn(&engine, child, "child", &agent).await.unwrap();

    engine
        .set_agent_model_override(root, AgentName::new("hya-task"), Some(m("new")))
        .await
        .unwrap();
    assert_eq!(
        old_bind.session_agent_model("hya-task"),
        Some(&m("temporary"))
    );
    assert_eq!(
        engine
            .bind_session_runtime(root, dir.path())
            .await
            .unwrap()
            .session_agent_model("hya-task"),
        Some(&m("new"))
    );

    engine
        .set_agent_model_override(root, AgentName::new("hya-task"), None)
        .await
        .unwrap();
    assert_eq!(
        engine
            .bind_session_runtime(child, dir.path())
            .await
            .unwrap()
            .resolve_agent("hya-task")
            .unwrap()
            .model_policy
            .model
            .as_deref(),
        Some("fake/configured")
    );
    prompt_turn(&engine, root, "configured", &agent)
        .await
        .unwrap();
    assert_eq!(
        provider
            .requests()
            .into_iter()
            .map(|r| r.model)
            .collect::<Vec<_>>(),
        vec![
            m("temporary"),
            m("explicit"),
            m("temporary"),
            m("configured")
        ]
    );

    // switch_model selects model on run_turn.
    let sel_prov = RecordingProvider::new().with_only_model("selected");
    let sel_eng = eng_with(builtin_only_catalog(), sel_prov.clone()).await;
    let sel_sess = create_root_session(&sel_eng, "build", "base", dir.path()).await;
    sel_eng
        .switch_model(sel_sess, ModelRef::new("selected"))
        .await
        .unwrap();
    assert_eq!(
        prompt_turn(
            &sel_eng,
            sel_sess,
            "sel",
            &agent_spec("build", "base", dir.path())
        )
        .await
        .unwrap(),
        FinishReason::Stop
    );
    assert_eq!(
        sel_prov
            .requests()
            .iter()
            .map(|r| r.model.as_str())
            .collect::<Vec<_>>(),
        vec!["selected"]
    );
}

fn agent_model_preferences_snapshot_and_resolution_precedence() {
    let dir = TestDir::new("agent-model-prefs");
    let reg = local_runtime(support::stand_in_registry(), builtin_only_catalog());
    let before = reg.bind_turn(dir.path()).unwrap();
    reg.publish_agent_model_preferences(BTreeMap::from([(
        "general".into(),
        ModelRef::new("openai/first"),
    )]));
    let b1 = reg.bind_turn(dir.path()).unwrap();
    reg.publish_agent_model_preferences(BTreeMap::from([(
        "general".into(),
        ModelRef::new("openai/second"),
    )]));
    let b2 = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(before.agent_model_preference("general"), None);
    assert_eq!(
        b1.agent_model_preference("general"),
        Some(&ModelRef::new("openai/first"))
    );
    assert_eq!(
        b2.agent_model_preference("general"),
        Some(&ModelRef::new("openai/second"))
    );

    let mk = |policy| AgentDefinition {
        private: false,
        stable_id: "general",
        description: None,
        role: AgentRole::Child,
        color: None,
        prompt: None,
        model_policy: Cow::Owned(policy),
        workdir: None,
        origin: AgentOrigin::Builtin,
    };
    let rem = ModelRef::new("openai/remembered");
    let servable = |m: &ModelRef| m == &rem;
    for (policy, pref, expected) in [
        (ModelPolicy::default(), Some(&rem), "openai/remembered"),
        (
            ModelPolicy::default(),
            Some(&ModelRef::new("missing/model")),
            "openai/base",
        ),
        (
            ModelPolicy {
                model: Some("openai/cfg".into()),
                ..ModelPolicy::default()
            },
            Some(&rem),
            "openai/base",
        ),
        (
            ModelPolicy {
                category: Some("fast".into()),
                ..ModelPolicy::default()
            },
            Some(&rem),
            "openai/base",
        ),
        (
            ModelPolicy {
                reasoning: Some("high".into()),
                ..ModelPolicy::default()
            },
            Some(&rem),
            "openai/remembered",
        ),
    ] {
        assert_eq!(
            apply_agent_model_preference(
                agent_spec("general", "openai/base", "/tmp"),
                &mk(policy),
                pref,
                &servable
            )
            .model
            .as_str(),
            expected
        );
    }

    let cats = CategoryRegistry::from_entries(HashMap::from([(
        "deep".into(),
        CategoryEntry::from_candidates(&["missing/primary".into(), "openai/fallback".into()])
            .unwrap(),
    )]));
    let ok = |m: &ModelRef| m.as_str() == "openai/fallback";
    assert_eq!(
        resolve_configured_agent_model(
            &ModelPolicy {
                category: Some("deep".into()),
                ..ModelPolicy::default()
            },
            &cats,
            &ok
        ),
        Some(ModelRef::new("openai/fallback"))
    );
    assert_eq!(
        resolve_configured_agent_model(
            &ModelPolicy {
                model: Some("openai/direct".into()),
                category: Some("deep".into()),
                reasoning: None
            },
            &cats,
            &ok
        ),
        Some(ModelRef::new("openai/direct"))
    );
}

async fn category_routing_resolution_failover_and_child_execution() {
    let cats = [
        ("quick", "gw/quick-model"),
        ("deep", "gw/deep-model"),
        ("ultrabrain", "gw/ultra-model"),
        ("writing", "gw/writer-model"),
    ];
    let reg = CategoryRegistry::from_entries(
        cats.iter()
            .map(|(k, v)| {
                (
                    (*k).into(),
                    CategoryEntry::from_candidates(&[(*v).into()]).unwrap(),
                )
            })
            .collect(),
    );
    let distinct: HashSet<_> = cats
        .iter()
        .map(|(c, _)| reg.resolve(c).unwrap().model.to_string())
        .collect();
    assert_eq!(distinct.len(), 4);
    let deep = reg.resolve("deep").unwrap();
    assert_eq!(deep.fallback_chain.first().unwrap(), &deep.model);
    assert!(
        reg.resolve("nonexistent").is_none()
            && CategoryRegistry::new().resolve("anything").is_none()
    );

    let fail_reg = CategoryRegistry::from_entries(HashMap::from([(
        "deep".into(),
        CategoryEntry::from_candidates(&["primary/opus".into(), "backup/sonnet".into()]).unwrap(),
    )]));
    assert_eq!(
        fail_reg.resolve_servable("deep", |_| true).unwrap().model,
        ModelRef::new("primary/opus")
    );
    assert_eq!(
        fail_reg
            .resolve_servable("deep", |m| m.as_str() != "primary/opus")
            .unwrap()
            .model,
        ModelRef::new("backup/sonnet")
    );
    let none = fail_reg.resolve_servable("deep", |_| false).unwrap();
    assert_eq!(
        (none.model, none.fallback_chain.len()),
        (ModelRef::new("primary/opus"), 2)
    );

    let provider = RecordingProvider::new();
    let (engine, store) = eng_with_store(builtin_only_catalog(), provider.clone()).await;
    let engine = Arc::new(engine);
    let dir = TestDir::new("category-children");
    let lead = create_root_session(&engine, "hya-main", "base", dir.path()).await;
    let base = agent_spec("hya-main", "base", dir.path());
    let binding = engine.bind_runtime(dir.path()).unwrap();
    for (cat, _) in &cats {
        let agent = AgentSpec {
            model: reg.resolve(cat).unwrap().model.clone(),
            ..base.clone()
        };
        support::run_fenced_child(
            &store,
            &engine,
            lead,
            &agent,
            binding.clone(),
            &format!("work as {cat}"),
        )
        .await;
    }
    let seen: HashSet<_> = provider
        .requests()
        .into_iter()
        .map(|r| r.model.to_string())
        .collect();
    assert_eq!(seen, cats.iter().map(|(_, m)| (*m).to_string()).collect());
}

// ===========================================================================
// Section 5: Catalog Scope & Session Catalog Scope
// ===========================================================================

fn scope_project(roots: &[&TestDir]) -> CatalogScope {
    CatalogScope::Project {
        id: ProjectId::new(),
        roots: roots.iter().map(|d| d.path().to_path_buf()).collect(),
    }
}

fn scope_overlay(agent: &str) -> ScopeOverlay {
    ScopeOverlay::new(test_catalog(&[(agent, AgentRole::Main, &[])]))
}

fn mcp_lookup_source(server: &str) -> RuntimeSource {
    let name = format!("mcp__{server}__lookup");
    RuntimeSource::new(
        RuntimeSourceId::mcp(server),
        [1; 32],
        Arc::new(()),
        vec![RuntimeSourceExport::tool(
            "lookup",
            name.clone(),
            vec![],
            MarkerTool::new(name),
            ToolPermission::Mcp,
        )],
    )
}

fn plugin_tool_source(id: &str, export: &str) -> RuntimeSource {
    RuntimeSource::new(
        RuntimeSourceId::plugin(id),
        [2; 32],
        Arc::new(()),
        vec![RuntimeSourceExport::tool(
            "tool",
            export,
            vec![],
            MarkerTool::new(export),
            ToolPermission::Tool,
        )],
    )
}

fn probe_hooks() -> Arc<dyn NativeHook> {
    Arc::new(HookProbe::healthy())
}

fn catalog_scope_isolation_lazy_rebuild_and_generations() {
    let (root_a, root_b) = (TestDir::new("scope-iso-a"), TestDir::new("scope-iso-b"));
    let registry = RuntimeRegistry::new(support::stand_in_registry(), builtin_only_catalog());
    let (scope_a, scope_b) = (scope_project(&[&root_a]), scope_project(&[&root_b]));

    let base_gen = registry.bind_turn(root_a.path()).unwrap().generation();
    let gen_a = registry
        .publish_scope(scope_a.key(), scope_overlay("alpha-agent"))
        .unwrap();
    let gen_b = registry
        .publish_scope(scope_b.key(), scope_overlay("beta-agent"))
        .unwrap();

    let a = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    let b = registry.bind_scoped(&scope_b, root_b.path()).unwrap();
    assert!(a.resolve_agent("alpha-agent").is_some() && a.resolve_agent("beta-agent").is_none());
    assert!(b.resolve_agent("beta-agent").is_some() && b.resolve_agent("alpha-agent").is_none());
    assert_eq!((a.scope(), b.scope()), (&scope_a, &scope_b));
    assert_eq!(
        registry
            .bind_scoped(&scope_a, root_a.path())
            .unwrap()
            .generation(),
        a.generation()
    );

    let global = registry
        .bind_scoped(&CatalogScope::Global, Path::new(""))
        .unwrap();
    assert!(
        global.resolve_agent("alpha-agent").is_none()
            && global.resolve_agent("beta-agent").is_none()
    );
    assert_eq!(global.scope(), &CatalogScope::Global);

    let plain = registry
        .bind_scoped(
            &CatalogScope::Directory(root_a.path().to_path_buf()),
            root_a.path(),
        )
        .unwrap();
    assert!(plain.resolve_agent("alpha-agent").is_none() && plain.project_bundle_dirs().is_empty());
    assert_eq!(plain.workdir(), root_a.path());
    assert_eq!(
        plain.generation(),
        registry.bind_turn(root_a.path()).unwrap().generation()
    );

    // Base MCP publish lazily rebuilds scopes while keeping overlays and strictly advancing generations.
    let refreshed = registry
        .refresh(|c| c.upsert_sources(vec![mcp_lookup_source("srv")]))
        .unwrap();
    let rebuilt_b = registry.bind_scoped(&scope_b, root_b.path()).unwrap();
    let rebuilt_a = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert!(
        binding_tool_names(&rebuilt_a).contains("mcp__srv__lookup")
            && !binding_tool_names(&a).contains("mcp__srv__lookup")
    );
    assert!(
        rebuilt_a.resolve_agent("alpha-agent").is_some()
            && rebuilt_b.resolve_agent("beta-agent").is_some()
    );
    let observed = [
        base_gen,
        gen_a,
        gen_b,
        refreshed,
        rebuilt_b.generation(),
        rebuilt_a.generation(),
    ];
    assert!(
        observed.windows(2).all(|p| p[0] < p[1]),
        "non-monotonic: {observed:?}"
    );
}

fn catalog_scope_failures_drop_hooks_and_model_shadowing() {
    struct Owner;
    impl RuntimeSourceOwner for Owner {}

    let (root_a, root_b) = (TestDir::new("scope-ops-a"), TestDir::new("scope-ops-b"));
    let registry = RuntimeRegistry::new(support::stand_in_registry(), builtin_only_catalog());
    let (scope_a, scope_b) = (scope_project(&[&root_a]), scope_project(&[&root_b]));

    // Failing publish leaves base and prior scope intact.
    let base = registry.bind_turn(root_a.path()).unwrap();
    let good = registry
        .publish_scope(scope_a.key(), scope_overlay("alpha-agent"))
        .unwrap();
    let mut bad = scope_overlay("beta-agent");
    bad.plugin_sources = vec![plugin_tool_source("proj", "bare_tool")];
    assert!(matches!(
        registry.publish_scope(scope_a.key(), bad),
        Err(RuntimeRefreshError::ScopeCompose { .. })
    ));
    assert_eq!(
        registry.bind_turn(root_a.path()).unwrap().generation(),
        base.generation()
    );
    let kept = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert_eq!(kept.generation(), good);
    assert!(
        kept.resolve_agent("alpha-agent").is_some() && kept.resolve_agent("beta-agent").is_none()
    );

    // Failing lazy rebuild on base collision is typed and recovers once conflict removed.
    let mut colliding = scope_overlay("alpha-agent");
    colliding.plugin_sources = vec![plugin_tool_source("proj", "proj__tool")];
    registry.publish_scope(scope_a.key(), colliding).unwrap();
    let before = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    registry
        .refresh(|c| c.upsert_sources(vec![plugin_tool_source("other", "proj__tool")]))
        .unwrap();
    assert!(matches!(
        registry.bind_scoped(&scope_a, root_a.path()),
        Err(RuntimeRefreshError::ScopeCompose { .. })
    ));
    assert!(
        registry.scope_overlay(&scope_a.key()).is_some()
            && before.resolve_tool("proj__tool").is_some()
    );
    let removed = BTreeSet::from([RuntimeSourceId::plugin("other")]);
    registry
        .refresh(|c| {
            c.remove_sources(&removed);
            Ok(())
        })
        .unwrap();
    let recovered = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert!(
        recovered.generation() > before.generation()
            && recovered.resolve_agent("alpha-agent").is_some()
    );

    // Scope plugin hooks stay isolated and drop_scope releases owner once bindings drop.
    let owner = Arc::new(Owner);
    let weak = Arc::downgrade(&owner);
    let mut ov_a = scope_overlay("alpha-agent");
    ov_a.plugin_sources = vec![
        RuntimeSource::new(RuntimeSourceId::plugin("proj-a"), [4; 32], owner, vec![])
            .with_hooks(probe_hooks()),
    ];
    let mut ov_b = scope_overlay("beta-agent");
    ov_b.plugin_sources = vec![
        RuntimeSource::new(
            RuntimeSourceId::plugin("proj-b"),
            [5; 32],
            Arc::new(()),
            vec![],
        )
        .with_hooks(probe_hooks()),
    ];
    registry.publish_scope(scope_a.key(), ov_a).unwrap();
    registry.publish_scope(scope_b.key(), ov_b).unwrap();

    let bind_a = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    let chain_a = bind_a.bundle_hooks_for_agent("hya-main");
    assert_eq!(chain_a.len(), 1);
    assert!(Arc::ptr_eq(
        registry
            .bind_scoped(&scope_a, root_a.path())
            .unwrap()
            .bundle_hooks_for_agent("hya-main")[0]
            .hook(),
        chain_a[0].hook()
    ));
    assert!(
        bind_a
            .bundle_hooks_for_agent("alpha-agent")
            .iter()
            .any(|h| Arc::ptr_eq(h.hook(), chain_a[0].hook()))
    );
    let bind_b = registry.bind_scoped(&scope_b, root_b.path()).unwrap();
    let chain_b = bind_b.bundle_hooks_for_agent("hya-main");
    assert!(chain_b.len() == 1 && !Arc::ptr_eq(chain_b[0].hook(), chain_a[0].hook()));
    assert!(
        !bind_b
            .bundle_hooks_for_agent("beta-agent")
            .iter()
            .any(|h| Arc::ptr_eq(h.hook(), chain_a[0].hook()))
    );
    assert!(
        registry
            .bind_turn(root_a.path())
            .unwrap()
            .bundle_hooks_for_agent("hya-main")
            .is_empty()
    );

    registry.drop_scope(&scope_a.key());
    assert!(registry.scope_overlay(&scope_a.key()).is_none() && weak.upgrade().is_some());
    drop((chain_a, bind_a));
    assert!(weak.upgrade().is_none());
    let rebound = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert!(
        rebound.resolve_agent("alpha-agent").is_none()
            && rebound.bundle_hooks_for_agent("hya-main").is_empty()
    );

    // Project bundle model leaves shadow user-scope configuration.
    let bid = "hya/test-alpha-agent".to_string();
    registry.publish_agent_model_configuration(AgentModelConfiguration {
        builtin: BTreeMap::from([("hya-main".into(), ModelRef::new("base-build"))]),
        bundles: BTreeMap::from([(
            bid.clone(),
            BTreeMap::from([("alpha-agent".into(), ModelRef::new("user-alpha"))]),
        )]),
    });
    let mut shadowed = scope_overlay("alpha-agent");
    shadowed.project_bundle_dirs =
        BTreeMap::from([(bid.clone(), root_a.path().join(".hya/bundles/alpha"))]);
    registry
        .publish_scope(scope_a.key(), shadowed.clone())
        .unwrap();
    let bind = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert!(bind.configured_agent_model("alpha-agent").is_none());
    assert_eq!(
        bind.configured_agent_model("hya-main"),
        Some(&ModelRef::new("base-build"))
    );
    assert_eq!(
        bind.project_bundle_dirs().get(&bid),
        Some(&root_a.path().join(".hya/bundles/alpha"))
    );
    shadowed.bundle_models = BTreeMap::from([(
        bid,
        BTreeMap::from([("alpha-agent".into(), ModelRef::new("project-alpha"))]),
    )]);
    registry.publish_scope(scope_a.key(), shadowed).unwrap();
    assert_eq!(
        registry
            .bind_scoped(&scope_a, root_a.path())
            .unwrap()
            .configured_agent_model("alpha-agent"),
        Some(&ModelRef::new("project-alpha"))
    );
    assert_eq!(
        registry
            .scope_overlay(&scope_a.key())
            .map(|o| o.fingerprint),
        Some([0; 32])
    );
    assert_eq!(
        ScopeKey::Project(scope_a.project_id().unwrap()),
        scope_a.key()
    );

    // A `config.yaml` `agents.<id>.model` applies by Agent id whatever the
    // Agent's origin, ahead of the owning bundle's file.
    registry.publish_agent_model_configuration(AgentModelConfiguration {
        builtin: BTreeMap::from([("alpha-agent".into(), ModelRef::new("global-alpha"))]),
        bundles: BTreeMap::new(),
    });
    let bind = registry.bind_scoped(&scope_a, root_a.path()).unwrap();
    assert_eq!(
        bind.configured_agent_model("alpha-agent"),
        Some(&ModelRef::new("global-alpha"))
    );
    assert_eq!(
        bind.agent_model_file_origin("alpha-agent"),
        Some(AgentOrigin::Builtin)
    );
    assert_eq!(
        bind.agent_model_file_origin("hya-main"),
        Some(AgentOrigin::Bundle {
            bundle_id: "hya/core-agents"
        })
    );
}

const SCOPE_BUNDLE: &str = "hya/test-scoped";

struct ScopeAnswerApi;
impl BundleApiProvider for ScopeAnswerApi {
    fn request<'a>(
        &'a self,
        req: BundleApiRequest,
    ) -> BoxFuture<'a, Result<BundleApiReply, String>> {
        Box::pin(async move {
            Ok(BundleApiReply {
                status: 200,
                body: json!({ "session": req.session.map(|id| id.to_string()) }),
            })
        })
    }
}

#[derive(Default)]
struct RecordingScopeRefresh(Mutex<Vec<CatalogScope>>);

impl RuntimeCatalogRefresh for RecordingScopeRefresh {
    fn refresh_if_changed<'a>(
        &'a self,
        _: &'a RuntimeRegistry,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move { Ok(false) })
    }
    fn refresh_scope<'a>(
        &'a self,
        runtime: &'a RuntimeRegistry,
        scope: &'a CatalogScope,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(scope.clone());
            if *scope == CatalogScope::Global || runtime.scope_overlay(&scope.key()).is_some() {
                return Ok(false);
            }
            let mut overlay = ScopeOverlay::new(test_catalog(&[("scoped", AgentRole::Main, &[])]));
            overlay.bundle_sources = vec![
                RuntimeSource::new(
                    RuntimeSourceId::bundle(SCOPE_BUNDLE),
                    [7; 32],
                    Arc::new(()),
                    vec![],
                )
                .with_apis(
                    vec![SourceApi {
                        id: "usage".into(),
                        method: ApiMethod::Get,
                        scope: ApiScope::Session,
                        path: ApiPathTemplate::parse("/usage").unwrap(),
                        description: String::new(),
                        request_schema: None,
                        response_schema: None,
                    }],
                    Arc::new(ScopeAnswerApi),
                )
                .with_permission_modes(vec![RuntimePermissionMode {
                    id: "careful".into(),
                    title: "Careful".into(),
                    description: String::new(),
                }]),
            ];
            runtime
                .publish_scope(scope.key(), overlay)
                .map_err(CoreError::runtime_refresh)?;
            Ok(true)
        })
    }
}

async fn scoped_engine() -> (SessionEngine, Arc<RecordingScopeRefresh>, SessionStore) {
    let refresh = Arc::new(RecordingScopeRefresh::default());
    let (engine, store) = eng_with_store(
        builtin_only_catalog(),
        Arc::new(FakeProvider::scripted_turns(vec![vec![FakeStep::Finish(
            FinishReason::Stop,
        )]])),
    )
    .await;
    (engine.with_catalog_refresh(refresh.clone()), refresh, store)
}

fn subdir(dir: &TestDir, child: &str) -> PathBuf {
    let p = dir.path().join(child);
    std::fs::create_dir_all(&p).unwrap();
    p
}

async fn mk_project(store: &SessionStore, roots: &[&Path]) -> ProjectId {
    let r: Vec<_> = roots
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    store.create_project("demo", &r).await.unwrap().id
}

async fn mk_sess(
    engine: &SessionEngine,
    parent: Option<SessionId>,
    wd: &Path,
    proj: Option<ProjectId>,
    kind: SessionKind,
) -> SessionId {
    engine
        .create(CreateSession {
            parent,
            agent: AgentName::new("build"),
            model: ModelRef::new("fake"),
            workdir: wd.to_string_lossy().into_owned(),
            project: proj,
            kind,
            additional_roots: Vec::new(),
        })
        .await
        .unwrap()
}

async fn session_catalog_scope_project_directory_child_and_skills() {
    let dir = TestDir::new("session-scope-resolve");
    let (a, b, c, b_src, out, elsewhere) = (
        subdir(&dir, "a"),
        subdir(&dir, "b"),
        subdir(&dir, "c"),
        subdir(&dir, "b/src"),
        subdir(&dir, "out"),
        subdir(&dir, "elsewhere"),
    );
    let (engine, refresh, store) = scoped_engine().await;
    let id = mk_project(&store, &[&a, &b]).await;
    let ab = CatalogScope::Project {
        id,
        roots: vec![a.clone(), b.clone()],
    };

    let proj_sess = mk_sess(&engine, None, &a, Some(id), SessionKind::Project).await;
    assert_eq!(refresh.0.lock().unwrap().last().cloned(), Some(ab.clone()));
    let bind = engine.bind_session_runtime(proj_sess, &a).await.unwrap();
    assert_eq!(*bind.scope(), ab);
    assert!(bind.resolve_agent("scoped").is_some());

    // Directory lookups + root vs global binds.
    assert_eq!(
        engine
            .catalog_scope_for_directory(Some(&b_src))
            .await
            .unwrap(),
        ab
    );
    assert_eq!(
        engine
            .catalog_scope_for_directory(Some(&out))
            .await
            .unwrap(),
        CatalogScope::Directory(out.canonicalize().unwrap())
    );
    assert_eq!(
        engine.catalog_scope_for_directory(None).await.unwrap(),
        CatalogScope::Global
    );
    assert_eq!(*engine.bind_root_runtime(&b_src).await.unwrap().scope(), ab);
    let global = engine.bind_global_runtime().await.unwrap();
    assert_eq!(*global.scope(), CatalogScope::Global);
    assert!(global.resolve_agent("scoped").is_none());

    // Root edit takes effect on next bind and run_turn binds that scope.
    store
        .update_project(
            id,
            None,
            Some(&[
                a.to_string_lossy().into_owned(),
                c.to_string_lossy().into_owned(),
            ]),
        )
        .await
        .unwrap();
    let ac = CatalogScope::Project {
        id,
        roots: vec![a.clone(), c.clone()],
    };
    assert_eq!(
        *engine
            .bind_session_runtime(proj_sess, &a)
            .await
            .unwrap()
            .scope(),
        ac
    );
    assert_eq!(
        engine.catalog_scope_for_session(proj_sess).await.unwrap(),
        ac
    );
    refresh.0.lock().unwrap().clear();
    assert_eq!(
        prompt_turn(&engine, proj_sess, "hi", &agent_spec("build", "fake", &a))
            .await
            .unwrap(),
        FinishReason::Stop
    );
    let seen = refresh.0.lock().unwrap().clone();
    assert!(!seen.is_empty() && seen.iter().all(|s| *s == ac));

    // Child inherits parent project scope while keeping its own workdir.
    let child = mk_sess(
        &engine,
        Some(proj_sess),
        &elsewhere,
        None,
        SessionKind::Temporary,
    )
    .await;
    let cb = engine
        .bind_session_runtime(child, &elsewhere)
        .await
        .unwrap();
    assert_eq!((cb.scope(), cb.workdir()), (&ac, elsewhere.as_path()));

    // Temporary, projectless, and deleted-project sessions bind their workdir.
    for sess in [
        mk_sess(&engine, None, &out, None, SessionKind::Temporary).await,
        mk_sess(&engine, None, &out, None, SessionKind::Project).await,
        mk_sess(
            &engine,
            None,
            &out,
            Some(ProjectId::new()),
            SessionKind::Project,
        )
        .await,
    ] {
        assert_eq!(
            *engine
                .bind_session_runtime(sess, &out)
                .await
                .unwrap()
                .scope(),
            CatalogScope::Directory(out.clone())
        );
        assert_eq!(
            engine.catalog_scope_for_session(sess).await.unwrap(),
            CatalogScope::Directory(out.clone())
        );
    }

    // Multi-root project sees skills from every root in order, first root wins.
    let (sk_a, sk_b) = (TestDir::new("scope-sk-a"), TestDir::new("scope-sk-b"));
    sk_a.write_skill("shared");
    sk_a.write_skill("only-a");
    sk_b.write_skill("shared");
    sk_b.write_skill("only-b");
    let sk_id = mk_project(&store, &[sk_a.path(), sk_b.path()]).await;
    let sk_sess = mk_sess(
        &engine,
        None,
        sk_a.path(),
        Some(sk_id),
        SessionKind::Project,
    )
    .await;
    let sk_bind = engine
        .bind_session_runtime(sk_sess, sk_a.path())
        .await
        .unwrap();
    let sdir = |name| {
        sk_bind
            .skills()
            .iter()
            .find(|s| s.name == name)
            .unwrap()
            .dir
            .clone()
    };
    assert!(
        sdir("only-a").starts_with(sk_a.path())
            && sdir("only-b").starts_with(sk_b.path())
            && sdir("shared").starts_with(sk_a.path())
    );
}

async fn session_catalog_scope_apis_modes_invalidation_lru_and_ttl() {
    let dir = TestDir::new("session-scope-lifecycle");
    let (a, x, y, z) = (
        subdir(&dir, "a"),
        subdir(&dir, "x"),
        subdir(&dir, "y"),
        subdir(&dir, "z"),
    );

    let (engine, _, store) = scoped_engine().await;
    let id = mk_project(&store, &[&a]).await;
    let mut notices = engine.subscribe_catalog_scope_invalidations();
    let sess = mk_sess(&engine, None, &a, Some(id), SessionKind::Project).await;
    let call = |session| BundleApiCall {
        bundle: SCOPE_BUNDLE.into(),
        method: ApiMethod::Get,
        session,
        path: "/usage".into(),
        query: BTreeMap::new(),
        body: Value::Null,
    };
    let out = engine.invoke_bundle_api(call(Some(sess))).await.unwrap();
    assert_eq!(
        (out.status, out.body),
        (200, json!({ "session": sess.to_string() }))
    );
    let scoped_apis = engine.session_bundle_apis(sess).await.unwrap();
    assert_eq!(
        scoped_apis
            .iter()
            .filter(|b| b.bundle == SCOPE_BUNDLE)
            .count(),
        1
    );
    let mode_id = format!("{SCOPE_BUNDLE}/careful");
    assert!(
        engine
            .session_permission_modes(sess)
            .await
            .unwrap()
            .iter()
            .any(|m| m.id == mode_id)
    );
    engine.set_permission_mode(sess, &mode_id).await.unwrap();

    // Global stays base-only; invalidation drops scope and notifies.
    assert!(matches!(
        engine.invoke_bundle_api(call(None)).await,
        Err(BundleApiError::NotFound { .. })
    ));
    assert!(
        engine
            .bundle_apis()
            .await
            .iter()
            .all(|b| b.bundle != SCOPE_BUNDLE)
    );
    assert!(
        !engine
            .permission_modes()
            .await
            .iter()
            .any(|m| m.source == SCOPE_BUNDLE)
    );
    assert!(
        engine
            .runtime_registry()
            .scope_keys()
            .contains(&ScopeKey::Project(id))
    );
    engine.invalidate_catalog_scope(id);
    assert!(
        !engine
            .runtime_registry()
            .scope_keys()
            .contains(&ScopeKey::Project(id))
    );
    assert_eq!(notices.try_recv().unwrap(), ScopeKey::Project(id));

    // LRU cap skips in-flight bound scope.
    let (lru, _, _) = scoped_engine().await;
    lru.set_catalog_scope_cache_config(CatalogScopeCacheConfig {
        max_directory_scopes: 2,
        max_project_scopes: 2,
        idle_ttl: Duration::from_secs(3600),
    });
    let key = |p: &Path| ScopeKey::Directory(p.canonicalize().unwrap());
    let held = lru.bind_root_runtime(&x).await.unwrap();
    drop(lru.bind_root_runtime(&y).await.unwrap());
    drop(lru.bind_root_runtime(&z).await.unwrap());
    let keys = lru.runtime_registry().scope_keys();
    assert!(keys.contains(&key(&x)) && !keys.contains(&key(&y)) && keys.contains(&key(&z)));
    drop(held);
    drop(lru.bind_root_runtime(&y).await.unwrap());
    assert_eq!(lru.runtime_registry().scope_keys(), vec![key(&x), key(&y)]);

    // Idle TTL sweep skips held bindings and sweeps once idle past TTL.
    let (ttl, _, _) = scoped_engine().await;
    let ttl = ttl.with_catalog_scope_cache(CatalogScopeCacheConfig {
        max_directory_scopes: 32,
        max_project_scopes: 32,
        idle_ttl: Duration::from_millis(20),
    });
    let held = ttl.bind_root_runtime(&x).await.unwrap();
    tokio::time::sleep(Duration::from_millis(35)).await;
    ttl.sweep_catalog_scopes();
    assert_eq!(ttl.runtime_registry().scope_keys().len(), 1);
    drop(held);
    tokio::time::sleep(Duration::from_millis(35)).await;
    ttl.sweep_catalog_scopes();
    assert!(ttl.runtime_registry().scope_keys().is_empty());
}

// ===========================================================================
// Section 6: Runtime Registry, Naming/Schemes, Generations, Refresh & Rebind
// ===========================================================================

fn runtime_registry_atomic_refresh_noop_and_concurrency() {
    let dir = TestDir::new("rt-atomic");
    dir.write_skill("stable_skill");
    let tools = support::stand_in_registry();
    let stable = MarkerTool::new("stable_tool");
    tools.register(stable.clone()).unwrap();
    let reg = local_runtime(tools, test_catalog(&[("general", AgentRole::Main, &[])]));
    let before = reg.bind_turn(dir.path()).unwrap();
    let before_names = binding_tool_names(&before);

    let failed = reg.refresh(|c| {
        c.remove_tool("stable_tool");
        c.register_tool(MarkerTool::new("read"))
    });
    assert!(matches!(failed, Err(RuntimeRefreshError::DuplicateTool(_))));
    let after_fail = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(
        (after_fail.generation(), binding_tool_names(&after_fail)),
        (before.generation(), before_names)
    );

    let noop = reg
        .refresh(|c| {
            c.remove_tool("stable_tool");
            c.register_tool(stable)?;
            c.refresh_skills(dir.path());
            Ok(())
        })
        .unwrap();
    assert_eq!(noop, before.generation());
    assert_eq!(
        reg.bind_turn(dir.path()).unwrap().generation(),
        before.generation()
    );

    let next = reg
        .refresh(|c| c.register_tool(MarkerTool::new("after_failure")))
        .unwrap();
    assert_eq!(next.get(), before.generation().get() + 1);

    // 8 concurrent threads produce strictly contiguous unique monotonic generations without mixing.
    const N: usize = 8;
    let cdir = Arc::new(TestDir::new("rt-concurrent"));
    let creg = Arc::new(local_runtime(
        support::stand_in_registry(),
        test_catalog(&[("general", AgentRole::Main, &[])]),
    ));
    let first = creg.bind_turn(cdir.path()).unwrap().generation();
    let barrier = Arc::new(Barrier::new(N));
    let mut pubs: Vec<_> = (0..N)
        .map(|i| {
            let (r, b) = (creg.clone(), barrier.clone());
            std::thread::spawn(move || {
                b.wait();
                let generation = r
                    .refresh(|c| {
                        for p in 0..N {
                            c.remove_tool(&format!("candidate_{p}_tool"));
                            c.remove_tool(&format!("mcp__candidate_{p}__lookup"));
                        }
                        c.register_tool(MarkerTool::new(format!("candidate_{i}_tool")))?;
                        c.register_tool_with_permission(
                            MarkerTool::new(format!("mcp__candidate_{i}__lookup")),
                            ToolPermission::Mcp,
                        )
                    })
                    .unwrap();
                (generation, i)
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect();
    pubs.sort_by_key(|(g, _)| g.get());
    assert_eq!(
        pubs.iter().map(|(g, _)| g.get()).collect::<Vec<_>>(),
        (1..=N).map(|o| first.get() + o as u64).collect::<Vec<_>>()
    );
    let (_, winner) = pubs.last().unwrap();
    let active = binding_tool_names(&creg.bind_turn(cdir.path()).unwrap());
    for i in 0..N {
        assert_eq!(
            active.contains(&format!("candidate_{i}_tool")),
            i == *winner
        );
        assert_eq!(
            active.contains(&format!("mcp__candidate_{i}__lookup")),
            i == *winner
        );
    }
}

fn runtime_registry_source_naming_masks_and_alias_rejection() {
    let dir = TestDir::new("rt-naming");
    let src = |id, digest, decl, canon, aliases| {
        RuntimeSource::new(
            id,
            [digest; 32],
            Arc::new(()),
            vec![RuntimeSourceExport::tool(
                decl,
                canon,
                aliases,
                MarkerTool::new(canon),
                ToolPermission::Tool,
            )],
        )
    };
    let mut a = prep_agent("name-registry");
    a.prompt = Some("prompt".into());
    let reg = local_runtime(support::stand_in_registry(), catalog_from_agents(vec![a]));
    type CandidateMutator =
        Box<dyn FnOnce(&mut RuntimeCandidate) -> Result<(), RuntimeRefreshError>>;
    let check_err = |f: CandidateMutator, needles: &[&str]| {
        let g = reg.bind_turn(dir.path()).unwrap().generation();
        let msg = reg.refresh(f).unwrap_err().to_string();
        for n in needles {
            assert!(msg.contains(n), "missing {n:?} in {msg}");
        }
        assert_eq!(reg.bind_turn(dir.path()).unwrap().generation(), g);
    };

    let dup = RuntimeSourceId::mcp("duplicate");
    check_err(
        Box::new(move |c| {
            c.upsert_sources(vec![
                src(dup.clone(), 1, "one", "source_one", vec![]),
                src(dup, 2, "two", "source_two", vec![]),
            ])
        }),
        &["duplicate runtime source mcp:duplicate"],
    );
    check_err(
        Box::new(move |c| {
            c.upsert_sources(vec![src(
                RuntimeSourceId::plugin("bare-tools"),
                9,
                "read",
                "read",
                vec![],
            )])
        }),
        &[
            "plugin:bare-tools",
            "`read`",
            "must be qualified as `namespace__local`",
        ],
    );
    check_err(
        Box::new(move |c| {
            c.upsert_sources(vec![
                src(
                    RuntimeSourceId::plugin("dup-a"),
                    10,
                    "dup__tool",
                    "dup__tool",
                    vec![],
                ),
                src(
                    RuntimeSourceId::plugin("dup-b"),
                    11,
                    "dup__tool",
                    "dup__tool",
                    vec![],
                ),
            ])
        }),
        &["plugin:dup-a", "plugin:dup-b"],
    );
    check_err(
        Box::new(move |c| {
            c.upsert_sources(vec![src(
                RuntimeSourceId::plugin("read-masker"),
                15,
                "reader",
                "read_masker__reader",
                vec!["read".into()],
            )])
        }),
        &["protected tool `read` cannot be masked"],
    );

    reg.refresh(|c| {
        c.upsert_sources(vec![src(
            RuntimeSourceId::plugin("acc-src"),
            18,
            "acc",
            "acc__tool",
            vec!["solo".into(), "grep".into()],
        )])
    })
    .unwrap();
    let bind = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(
        bind.masks(),
        &BTreeMap::from([("grep".into(), "acc__tool".into())])
    );
    assert!(bind.resolve_tool("solo").is_some());

    let mut allow_a = prep_agent("allow-alias");
    allow_a.resource_view.allow = vec!["patch".into()];
    let mut deny_a = prep_agent("deny-alias");
    deny_a.resource_view.deny = vec!["patch".into()];
    let alias_bind = local_runtime(
        support::stand_in_registry(),
        catalog_from_bundles(&[
            make_bundle("hya/allow-alias", allow_a, vec![]),
            make_bundle("hya/deny-alias", deny_a, vec![]),
        ]),
    )
    .bind_turn(dir.path())
    .unwrap();
    for id in ["allow-alias", "deny-alias"] {
        assert!(
            matches!(alias_bind.agent_resource_policy(id), Err(BundleError::UnknownResourceReference { ref reference, .. }) if reference == "patch")
        );
    }
}

fn runtime_registry_plugin_hook_order_and_schema_claims() {
    let dir = TestDir::new("rt-hooks-schemes");

    // Part A: Plugin-kind bundle hooks run in sorted source-id order before agent's own hook_refs.
    let pkg = |name, yaml, extra: Option<(&str, &str)>| {
        let mut files = vec![SourceFile::new("bundle.yaml", yaml)];
        if let Some((p, body)) = extra {
            files.push(SourceFile::new(p, body));
        }
        prepare_package(BundleSource::new(name, files)).unwrap()
    };
    let pb_pkg = pkg(
        "plugin-b",
        "schema_version: 2\nkind: Bundle\nidentity: { id: acme/plugin-b, version: 1.0.0, publisher: acme }\n",
        None,
    );
    let pa_pkg = pkg(
        "plugin-a",
        "schema_version: 2\nkind: Bundle\nidentity: { id: acme/plugin-a, version: 1.0.0, publisher: acme }\n",
        None,
    );
    let ow_pkg = pkg(
        "owner",
        "schema_version: 2\nkind: Bundle\nidentity: { id: acme/owner, version: 1.0.0, publisher: acme }\nruntime: { kind: js, mode: process, command: [fixture] }\nresources:\n  hooks: [{ id: chat.params, path: hook.json }]\nagents:\n  - { id: hooked-agent, role: main, hook_refs: [chat.params] }\n  - { id: plain-agent, role: main }\n",
        Some(("hook.json", "{}")),
    );
    let hreg = local_runtime(
        support::stand_in_registry(),
        catalog_from_verified(&[&pb_pkg, &ow_pkg, &pa_pkg]),
    );
    hreg.refresh(|c| {
        c.upsert_sources(vec![
            RuntimeSource::new(
                RuntimeSourceId::bundle("acme/plugin-b"),
                [4; 32],
                Arc::new(()),
                vec![],
            )
            .with_hooks(probe_hooks()),
            RuntimeSource::new(
                RuntimeSourceId::bundle("acme/owner"),
                [5; 32],
                Arc::new(()),
                vec![],
            )
            .with_hooks(probe_hooks()),
            RuntimeSource::new(
                RuntimeSourceId::bundle("acme/plugin-a"),
                [6; 32],
                Arc::new(()),
                vec![],
            )
            .with_hooks(probe_hooks()),
        ])
    })
    .unwrap();
    let hb = hreg.bind_turn(dir.path()).unwrap();
    let (pa, pb, ow) = (
        hb.bundle_hooks("acme/plugin-a").unwrap(),
        hb.bundle_hooks("acme/plugin-b").unwrap(),
        hb.bundle_hooks("acme/owner").unwrap(),
    );
    let b_hooks = hb.bundle_hooks_for_agent("hya-main");
    assert!(
        b_hooks.len() == 2
            && Arc::ptr_eq(b_hooks[0].hook(), pa.hook())
            && Arc::ptr_eq(b_hooks[1].hook(), pb.hook())
    );
    let h_hooks = hb.bundle_hooks_for_agent("hooked-agent");
    assert!(
        h_hooks.len() == 3
            && Arc::ptr_eq(h_hooks[0].hook(), pa.hook())
            && Arc::ptr_eq(h_hooks[1].hook(), pb.hook())
            && Arc::ptr_eq(h_hooks[2].hook(), ow.hook())
    );
    let owner_hooks = HookChain::new(vec![h_hooks[2].clone()]);
    assert!(owner_hooks.handles(hya_backend::engine::HookPoint::ChatParams));
    assert!(!owner_hooks.handles(hya_backend::engine::HookPoint::ToolExecuteBefore));
    let p_hooks = hb.bundle_hooks_for_agent("plain-agent");
    assert!(
        p_hooks.len() == 2
            && Arc::ptr_eq(p_hooks[0].hook(), pa.hook())
            && Arc::ptr_eq(p_hooks[1].hook(), pb.hook())
    );
    assert!(hb.bundle_hooks_for_agent("missing-agent").is_empty());

    // Part B & C: Scheme competition (greater source id wins) + grouped SchemaConflicts error.
    let ssrc = |id, tool: Option<&str>, schemas| {
        let exports = tool
            .map(|t| {
                vec![RuntimeSourceExport::tool(
                    t,
                    t,
                    vec![],
                    MarkerTool::new(t),
                    ToolPermission::ReadOnly,
                )]
            })
            .unwrap_or_default();
        RuntimeSource::new(RuntimeSourceId::plugin(id), [0; 32], Arc::new(()), exports)
            .with_schemas(schemas)
    };
    let sreg = local_runtime(support::stand_in_registry(), builtin_only_catalog());
    sreg.refresh(|c| {
        c.upsert_sources(vec![
            ssrc(
                "aaa-src",
                Some("aaa__query"),
                vec![SourceSchema {
                    scheme: "db".into(),
                    canonical_tool: "aaa__query".into(),
                    writable: false,
                }],
            ),
            ssrc(
                "zzz-src",
                Some("zzz__query"),
                vec![SourceSchema {
                    scheme: "db".into(),
                    canonical_tool: "zzz__query".into(),
                    writable: true,
                }],
            ),
        ])
    })
    .unwrap();
    let sb = sreg.bind_turn(dir.path()).unwrap();
    let w = sb.schemes().get("db").unwrap();
    assert_eq!(
        (w.owner(), w.canonical_tool(), w.writable()),
        ("plugin:zzz-src", "zzz__query", true)
    );
    assert_eq!(
        sb.scheme_chain("db"),
        vec![
            ("plugin:aaa-src".into(), "aaa__query".into()),
            ("plugin:zzz-src".into(), "zzz__query".into())
        ]
    );

    let Err(RuntimeRefreshError::SchemaConflicts(report)) = sreg.refresh(|c| {
        c.upsert_sources(vec![
            ssrc(
                "bad-a",
                Some("bad-a__query"),
                vec![SourceSchema {
                    scheme: "db".into(),
                    canonical_tool: "not-exported__tool".into(),
                    writable: false,
                }],
            ),
            ssrc(
                "bad-b",
                None,
                vec![
                    SourceSchema {
                        scheme: "local".into(),
                        canonical_tool: "bad-b__put".into(),
                        writable: true,
                    },
                    SourceSchema {
                        scheme: "d".into(),
                        canonical_tool: "bad-b__put".into(),
                        writable: true,
                    },
                ],
            ),
        ])
    }) else {
        panic!("expected SchemaConflicts");
    };
    for frag in [
        "plugin:bad-a",
        "not-exported__tool",
        "plugin:bad-b",
        "internal scheme `local`",
        "scheme `d`",
    ] {
        assert!(report.contains(frag), "missing {frag:?} in:\n{report}");
    }

    // Part D: Bundle source schema claim pointing to view-scoped stable-id tool publishes without registry exports.
    let breg = local_runtime(
        support::stand_in_registry(),
        catalog_from_bundles(&[make_bundle("hya/vecdb", prep_agent("vecdb-lead"), vec![])]),
    );
    breg.refresh(|c| {
        c.replace_sources_of_kind(
            RuntimeSourceKind::Bundle,
            vec![
                RuntimeSource::new(
                    RuntimeSourceId::bundle("hya/vecdb"),
                    [7; 32],
                    Arc::new(()),
                    vec![],
                )
                .with_schemas(vec![SourceSchema {
                    scheme: "db".into(),
                    canonical_tool: "bundle:hya/vecdb/tool/query".into(),
                    writable: false,
                }]),
            ],
        )
    })
    .unwrap();
    let bb = breg.bind_turn(dir.path()).unwrap();
    let bw = bb.schemes().get("db").unwrap();
    assert_eq!(
        (bw.owner(), bw.canonical_tool()),
        ("bundle:hya/vecdb", "bundle:hya/vecdb/tool/query")
    );
    assert_eq!(
        bb.scheme_chain("db"),
        vec![(
            "bundle:hya/vecdb".into(),
            "bundle:hya/vecdb/tool/query".into()
        )]
    );
}

fn runtime_generation_pinning_and_cross_generation_isolation() {
    let dir = TestDir::new("rt-gen-pin");
    dir.write_skill("skill_n");
    let tools = support::stand_in_registry();
    tools.register(MarkerTool::new("tool_n")).unwrap();
    tools
        .register_with_permission(MarkerTool::new("mcp__n__lookup"), ToolPermission::Mcp)
        .unwrap();
    let reg = local_runtime(
        tools,
        test_catalog(&[
            ("pinned-agent", AgentRole::Main, &[]),
            ("lead", AgentRole::Main, &["worker"]),
            ("worker", AgentRole::Main, &[]),
        ]),
    );
    let gen_n = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(
        gen_n.resolve_agent("pinned-agent").unwrap().prompt,
        Some("pinned-agent prompt")
    );
    assert_eq!(
        gen_n
            .spawnable_agents("lead")
            .unwrap()
            .iter()
            .map(|a| a.stable_id)
            .collect::<Vec<_>>(),
        ["worker"]
    );
    assert!(matches!(
        gen_n.resolve_spawn("lead", "hya-title"),
        Err(BundleError::AgentSpawnNotAllowed { .. })
    ));

    dir.remove_skill("skill_n");
    dir.write_skill("skill_n_plus_1");
    let pub_tool = reg
        .refresh(|c| {
            c.remove_tool("tool_n");
            c.remove_tool("mcp__n__lookup");
            c.register_tool(MarkerTool::new("tool_n_plus_1"))?;
            c.register_tool_with_permission(
                MarkerTool::new("mcp__n_plus_1__lookup"),
                ToolPermission::Mcp,
            )?;
            c.refresh_skills(dir.path());
            Ok(())
        })
        .unwrap();
    let gen_n1 = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(
        (pub_tool.get(), gen_n1.generation()),
        (gen_n.generation().get() + 1, pub_tool)
    );
    assert!(std::ptr::eq(gen_n.agent_catalog(), gen_n1.agent_catalog()));

    let (ot, os, nt, ns) = (
        binding_tool_names(&gen_n),
        binding_skills(&gen_n),
        binding_tool_names(&gen_n1),
        binding_skills(&gen_n1),
    );
    assert!(
        ot.contains("tool_n")
            && ot.contains("mcp__n__lookup")
            && !ot.contains("tool_n_plus_1")
            && os.contains("skill_n")
            && !os.contains("skill_n_plus_1")
    );
    assert!(
        !nt.contains("tool_n")
            && !nt.contains("mcp__n__lookup")
            && nt.contains("tool_n_plus_1")
            && nt.contains("mcp__n_plus_1__lookup")
            && !ns.contains("skill_n")
            && ns.contains("skill_n_plus_1")
    );

    let next_cat = test_catalog(&[
        ("pinned-agent", AgentRole::Main, &[]),
        ("installed-agent", AgentRole::Main, &[]),
    ]);
    let pub_cat = reg.publish_catalog(next_cat.clone()).unwrap();
    let gen_n2 = reg.bind_turn(dir.path()).unwrap();
    assert_eq!(
        (pub_cat.get(), gen_n2.generation()),
        (pub_tool.get() + 1, pub_cat)
    );
    assert!(
        gen_n1.resolve_agent("installed-agent").is_none()
            && gen_n2.resolve_agent("installed-agent").is_some()
    );
    assert_eq!(
        (binding_tool_names(&gen_n1), binding_skills(&gen_n1)),
        (binding_tool_names(&gen_n2), binding_skills(&gen_n2))
    );
    assert!(std::ptr::eq(gen_n2.agent_catalog(), next_cat.as_ref()));
}

async fn runtime_catalog_refresh_entry_points_and_loop_reuse() {
    let dir = TestDir::new("rt-refresh-entries");
    let pub_cat = |calls: Arc<AtomicUsize>, cat: Arc<AgentCatalog>| {
        FnRefresh::new(calls, move |_, rt| {
            rt.publish_catalog(Arc::clone(&cat))
                .map_err(CoreError::runtime_refresh)?;
            Ok(true)
        })
    };

    // Part A: plain bind_runtime stays pure; bind_root_runtime refreshes once.
    let c_a = Arc::new(AtomicUsize::new(0));
    let eng_a = eng_with(
        builtin_only_catalog(),
        Arc::new(FakeProvider::scripted(vec![])),
    )
    .await
    .with_catalog_refresh(pub_cat(
        c_a.clone(),
        test_catalog(&[("installed-agent", AgentRole::Main, &[])]),
    ));
    assert!(
        eng_a
            .bind_runtime(dir.path())
            .unwrap()
            .resolve_agent("installed-agent")
            .is_none()
    );
    assert_eq!(c_a.load(Ordering::SeqCst), 0);
    assert!(
        eng_a
            .bind_root_runtime(dir.path())
            .await
            .unwrap()
            .resolve_agent("installed-agent")
            .is_some()
    );
    assert!(
        eng_a
            .bind_runtime(dir.path())
            .unwrap()
            .resolve_agent("installed-agent")
            .is_some()
    );
    assert_eq!(c_a.load(Ordering::SeqCst), 1);

    // Part B: run_turn and run_claimed_shell each refresh once at entry.
    let c_turn = Arc::new(AtomicUsize::new(0));
    let eng_t = eng_with(
        builtin_only_catalog(),
        Arc::new(FakeProvider::scripted(vec![FakeStep::Finish(
            FinishReason::Stop,
        )])),
    )
    .await;
    let s_t = create_root_session(&eng_t, "installed-agent", "fake", dir.path()).await;
    eng_t.admit_user_prompt(s_t, "go".into()).await.unwrap();
    let eng_t = eng_t.with_catalog_refresh(pub_cat(
        c_turn.clone(),
        test_catalog(&[("installed-agent", AgentRole::Main, &[])]),
    ));
    eng_t
        .expect_stop(s_t, &agent_spec("hya-task", "fake", dir.path()))
        .await;
    assert_eq!(c_turn.load(Ordering::SeqCst), 1);

    let c_shell = Arc::new(AtomicUsize::new(0));
    let eng_s = eng_with(
        builtin_only_catalog(),
        Arc::new(FakeProvider::scripted(vec![])),
    )
    .await;
    let s_s = create_root_session(&eng_s, "installed-agent", "fake", dir.path()).await;
    let eng_s = eng_s.with_catalog_refresh(pub_cat(
        c_shell.clone(),
        test_catalog(&[("installed-agent", AgentRole::Main, &[])]),
    ));
    let (_, fin) = support::user_bash(
        &eng_s,
        s_s,
        &agent_spec("hya-task", "fake", dir.path()),
        "printf catalog-refresh-shell".into(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        (fin, c_shell.load(Ordering::SeqCst)),
        (FinishReason::Stop, 1)
    );

    // Part C: capturing a TurnBinding once at admission reuses the binding across 2 child turns.
    let c_loop = Arc::new(AtomicUsize::new(0));
    let (cat_a, cat_b) = (
        test_catalog(&[("loop-agent", AgentRole::Main, &[])]),
        builtin_only_catalog(),
    );
    let eng_l = eng_with(
        cat_a.clone(),
        Arc::new(FakeProvider::scripted_turns(vec![
            vec![FakeStep::Finish(FinishReason::Stop)],
            vec![FakeStep::Finish(FinishReason::Stop)],
        ])),
    )
    .await;
    let lead = create_root_session(&eng_l, "loop-agent", "fake", dir.path()).await;
    let eng_l = Arc::new(eng_l.with_catalog_refresh(FnRefresh::new(
        c_loop.clone(),
        move |call, rt| {
            rt.publish_catalog(Arc::clone(if call == 0 { &cat_a } else { &cat_b }))
                .map_err(CoreError::runtime_refresh)?;
            Ok(true)
        },
    )));
    let agent = agent_spec("loop-agent", "fake", dir.path());
    let binding = eng_l
        .bind_session_runtime(lead, &agent.workdir)
        .await
        .unwrap();
    for directive in ["iter 1", "iter 2"] {
        let child = eng_l
            .create(crate::fixtures::project(
                Some(lead),
                agent.name.clone(),
                agent.model.clone(),
                agent.workdir.to_string_lossy().into_owned(),
            ))
            .await
            .unwrap();
        eng_l
            .capture_session_bundle_hooks(child, &binding, agent.name.as_str())
            .await;
        eng_l
            .admit_user_prompt_with_binding(
                None,
                child,
                directive.to_string(),
                &binding,
                agent.name.as_str(),
            )
            .await
            .unwrap();
        eng_l
            .run_bound_turn(
                child,
                &agent,
                binding.clone(),
                CancellationToken::new(),
                None,
            )
            .await
            .unwrap();
    }
    assert_eq!(c_loop.load(Ordering::SeqCst), 1);
}

async fn round_rebind_tools_failure_and_prompt_updates() {
    let dir = TestDir::new("round-rebind-main");
    let mk_rt = |cat| {
        let t = support::stand_in_registry();
        t.register(MarkerTool::new("marker")).unwrap();
        Arc::new(local_runtime(t, cat))
    };

    // Case A: strict generation isolation keeps round 2 pinned to round 1's tools.
    let (pa, ca) = (
        RecordingProvider::new().with_first_tools(false, &[("marker", json!({}))]),
        Arc::new(AtomicUsize::new(0)),
    );
    let ea = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(pa.clone())),
        mk_rt(builtin_only_catalog()),
        allow_all(),
    )
    .await;
    let sa = create_root_session(&ea, "hya-task", "fake", dir.path()).await;
    ea.admit_user_prompt(sa, "marker".into()).await.unwrap();
    let ea = ea.with_catalog_refresh(FnRefresh::new(ca.clone(), |call, rt| {
        if call != 1 {
            return Ok(false);
        }
        rt.refresh(|c| c.register_tool(MarkerTool::new("late_tool")))
            .map_err(CoreError::runtime_refresh)?;
        Ok(true)
    }));
    ea.expect_stop(sa, &agent_spec("hya-task", "fake", dir.path()))
        .await;
    assert_eq!(ca.load(Ordering::SeqCst), 1);
    let ra = pa.requests();
    assert!(
        ra.len() == 2
            && !req_tools(&ra[0]).contains(&"late_tool".into())
            && req_tools(&ra[0]).contains(&"marker".into())
            && !req_tools(&ra[1]).contains(&"late_tool".into())
    );

    // Case B: mid-turn rounds do not re-trigger catalog refresh and keep activation-time tools.
    let (pb, cb) = (
        RecordingProvider::new().with_first_tools(false, &[("marker", json!({}))]),
        Arc::new(AtomicUsize::new(0)),
    );
    let eb = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(pb.clone())),
        mk_rt(builtin_only_catalog()),
        allow_all(),
    )
    .await;
    let sb = create_root_session(&eb, "hya-task", "fake", dir.path()).await;
    eb.admit_user_prompt(sb, "marker".into()).await.unwrap();
    let eb = eb.with_catalog_refresh(FnRefresh::new(cb.clone(), |call, _| {
        if call == 0 {
            Ok(false)
        } else {
            Err(CoreError::Invalid("simulated refresh failure".into()))
        }
    }));
    eb.expect_stop(sb, &agent_spec("hya-task", "fake", dir.path()))
        .await;
    let rb = pb.requests();
    assert_eq!(
        (cb.load(Ordering::SeqCst), rb.len(), req_tools(&rb[1])),
        (1, 2, req_tools(&rb[0]))
    );

    // Case C: agent prompt stays pinned to v1 across mid-turn rounds under generation isolation.
    let mk_heated = |p: &str| {
        let mut a = prep_agent("heated-agent");
        a.prompt = Some(p.into());
        catalog_from_agents(vec![a])
    };
    let (pc, cc) = (
        RecordingProvider::new().with_first_tools(false, &[("marker", json!({}))]),
        Arc::new(AtomicUsize::new(0)),
    );
    let ec = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(pc.clone())),
        mk_rt(mk_heated("round-rebind prompt v1")),
        allow_all(),
    )
    .await;
    let sc = create_root_session(&ec, "heated-agent", "fake", dir.path()).await;
    ec.admit_user_prompt(sc, "marker".into()).await.unwrap();
    let v2 = mk_heated("round-rebind prompt v2");
    let ec = ec.with_catalog_refresh(FnRefresh::new(cc.clone(), move |call, rt| {
        if call != 1 {
            return Ok(false);
        }
        rt.publish_catalog(Arc::clone(&v2))
            .map_err(CoreError::runtime_refresh)?;
        Ok(true)
    }));
    ec.expect_stop(sc, &agent_spec("hya-task", "fake", dir.path()))
        .await;
    let rc = pc.requests();
    assert_eq!((cc.load(Ordering::SeqCst), rc.len()), (1, 2));
    assert!(
        rc[0]
            .system
            .as_deref()
            .unwrap_or("")
            .contains("round-rebind prompt v1")
    );
    let s2 = rc[1].system.as_deref().unwrap_or("");
    assert!(s2.contains("round-rebind prompt v1") && !s2.contains("round-rebind prompt v2"));
}

async fn round_rebind_initial_context_member_isolation_and_hooks() {
    struct GatedTurnProvider {
        call: AtomicUsize,
        requests: mpsc::UnboundedSender<(usize, CompletionRequest)>,
        release_first: Arc<Notify>,
    }
    #[async_trait]
    impl Provider for GatedTurnProvider {
        crate::doubles::provider!("gated", streaming_tool_calls: true);
        async fn stream(
            &self,
            req: CompletionRequest,
            s: SessionId,
            m: MessageId,
        ) -> Result<EventStream, ProviderError> {
            let call = self.call.fetch_add(1, Ordering::Relaxed);
            let _ = self.requests.send((call, req));
            let script = if call == 0 {
                self.release_first.notified().await;
                vec![
                    FakeStep::tool("generation_n", json!({})),
                    FakeStep::tool("skill", json!({ "name": "skill_n" })),
                    FakeStep::Finish(FinishReason::ToolCalls),
                ]
            } else {
                vec![FakeStep::Finish(FinishReason::Stop)]
            };
            Ok(Box::pin(stream::iter(
                FakeProvider::materialize(&script, s, m).into_iter().map(Ok),
            )))
        }
    }

    // Part A: mid-round refresh advances round 2 tools & TurnBindingRecorded while InitialContext stays fixed.
    let dir = TestDir::new("turn-binding-rebind");
    dir.write_skill("skill_n");
    let agents_md = dir.path().join("AGENTS.md");
    std::fs::write(&agents_md, "INITIAL_PROJECT_INSTRUCTIONS").unwrap();
    let (old_c, new_c) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let tools = support::stand_in_registry();
    tools
        .register_with_permission(
            Arc::new(CountingTool("generation_n", old_c.clone())),
            ToolPermission::ReadOnly,
        )
        .unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let engine = Arc::new(
        engine_with_router_and_runtime(
            Arc::new(ProviderRouter::new().with(Arc::new(GatedTurnProvider {
                call: AtomicUsize::new(0),
                requests: tx,
                release_first: release.clone(),
            }))),
            test_runtime(Arc::new(tools)),
            crate::common::policy(&["Skill"], &[]),
        )
        .await,
    );
    let sess = create_root_session(&engine, "build", "gated/model", dir.path()).await;
    let spec = agent_spec("build", "gated/model", dir.path());
    engine.admit_ok(sess, "first".into()).await;

    let (ec, sc) = (engine.clone(), spec.clone());
    let turn1 = tokio::spawn(async move { ec.run_turn(sess, &sc, CancellationToken::new()).await });
    let (c0, req0) = rx.recv().await.unwrap();
    assert_eq!(c0, 0);
    let init = engine
        .read_projection(sess)
        .await
        .unwrap()
        .session
        .initial_context
        .unwrap();
    assert!(init.contains("INITIAL_PROJECT_INSTRUCTIONS") && init.contains("skill_n"));

    std::fs::write(&agents_md, "UPDATED_PROJECT_INSTRUCTIONS").unwrap();
    dir.remove_skill("skill_n");
    dir.write_skill("skill_fresh");
    let published = engine
        .refresh_runtime(|c| {
            c.remove_tool("generation_n");
            c.register_tool_with_permission(
                Arc::new(CountingTool("generation_n_plus_1", new_c.clone())),
                ToolPermission::ReadOnly,
            )?;
            c.refresh_skills(dir.path());
            Ok(())
        })
        .unwrap();
    release.notify_one();
    assert_eq!(turn1.await.unwrap().unwrap(), FinishReason::Stop);
    let (c1, req1) = rx.recv().await.unwrap();
    assert_eq!(c1, 1);
    assert!(
        req_tools(&req0).contains(&"generation_n".into())
            && !req_tools(&req0).contains(&"generation_n_plus_1".into())
    );
    // Strict generation isolation: round 2 of the active turn stays pinned to generation_n.
    assert!(
        req_tools(&req1).contains(&"generation_n".into())
            && !req_tools(&req1).contains(&"generation_n_plus_1".into())
    );
    assert_eq!(
        (
            &req1.system,
            old_c.load(Ordering::Relaxed),
            new_c.load(Ordering::Relaxed)
        ),
        (&req0.system, 1, 0)
    );
    assert!(engine.read_projection(sess).await.unwrap().session.messages.iter().flat_map(|m| &m.parts).any(|p| matches!(
        p, PartProjection::Tool { name, state: ToolPartState::Completed { output, .. }, .. }
            if name.as_str() == "skill" && output["title"].as_str() == Some("Loaded skill: skill_n")
    )));

    // Explicit `/reload` rebinds the idle session to generation_n_plus_1 while InitialContext stays fixed.
    engine.rebind_session_generation(sess).unwrap();
    assert_eq!(
        prompt_turn(&engine, sess, "second", &spec).await.unwrap(),
        FinishReason::Stop
    );
    let (c2, req2) = rx.recv().await.unwrap();
    assert_eq!(c2, 2);
    assert!(
        req_tools(&req2).contains(&"generation_n_plus_1".into())
            && !req_tools(&req2).contains(&"generation_n".into())
    );
    assert_eq!(req2.system, req0.system);
    let evs = engine.replay(sess).await.unwrap();
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e.event, Event::InitialContextRecorded { .. }))
            .count(),
        1
    );
    let gens: Vec<_> = evs
        .into_iter()
        .filter_map(|e| match e.event {
            Event::TurnBindingRecorded { generation, .. } => Some(generation),
            _ => None,
        })
        .collect();
    assert!(gens.len() == 2 && gens[0].get() < published.get() && gens[1] == published);

    // Part B: a fenced child's rounds on its resolved runtime trigger no refresh.
    let tools_m = support::stand_in_registry();
    tools_m.register(MarkerTool::new("marker")).unwrap();
    let (pm, cm) = (
        RecordingProvider::new().with_first_tools(false, &[("marker", json!({}))]),
        Arc::new(AtomicUsize::new(0)),
    );
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let (em, store) = support::engine_and_store(
        Arc::new(ProviderRouter::new().with(pm.clone())),
        Arc::new(local_runtime(tools_m, catalog_from_bundles(&[multi_agent]))),
        allow_all(),
    )
    .await;
    let lead = create_root_session(&em, "hya-task", "fake", dir.path()).await;
    let em = Arc::new(em.with_catalog_refresh(FnRefresh::new(cm.clone(), |_, _| Ok(false))));
    support::run_fenced_child(
        &store,
        &em,
        lead,
        &agent_spec("hya-task", "fake", dir.path()),
        em.bind_runtime(dir.path()).unwrap(),
        "two rounds",
    )
    .await;
    // Both rounds ran on the captured binding: no catalog refresh.
    assert_eq!((cm.load(Ordering::SeqCst), pm.requests().len()), (0, 2));

    // Part C: an installed hook becomes visible after session activation.
    let pkg = prepare_package(BundleSource::new(
        "hook",
        vec![SourceFile::new(
            "bundle.yaml",
            "schema_version: 2\nkind: Bundle\nidentity: { id: acme/hot-hook, version: 1.0.0, publisher: acme }\n",
        )],
    ))
    .unwrap();
    let tools_h = support::stand_in_registry();
    tools_h.register(MarkerTool::new("marker")).unwrap();
    let ph = RecordingProvider::new().with_first_tools(false, &[("marker", json!({}))]);
    let eh = engine_with_router_and_runtime(
        Arc::new(ProviderRouter::new().with(ph.clone())),
        Arc::new(local_runtime(tools_h, catalog_from_verified(&[&pkg]))),
        allow_all(),
    )
    .await;
    let sh = create_root_session(&eh, "general", "fake", dir.path()).await;
    eh.admit_user_prompt(sh, "two rounds".into()).await.unwrap();
    let eh = eh.with_catalog_refresh(FnRefresh::new(Arc::new(AtomicUsize::new(0)), |call, rt| {
        if call != 1 {
            return Ok(false);
        }
        rt.refresh(|c| {
            c.upsert_sources(vec![
                RuntimeSource::new(
                    RuntimeSourceId::bundle("acme/hot-hook"),
                    [2; 32],
                    Arc::new(()),
                    vec![],
                )
                .with_hooks(Arc::new(HookProbe {
                    temperature: Some(0.9),
                    ..HookProbe::healthy()
                })),
            ])
        })
        .map_err(CoreError::runtime_refresh)?;
        Ok(true)
    }));
    eh.run_turn_ok(sh, &agent_spec("general", "fake", dir.path()))
        .await;
    assert_eq!(
        ph.requests()
            .iter()
            .map(|r| r.temperature)
            .collect::<Vec<_>>(),
        vec![None, None]
    );
    eh.refresh_session_bundles(sh).await.unwrap();
    prompt_turn(
        &eh,
        sh,
        "after reload",
        &agent_spec("general", "fake", dir.path()),
    )
    .await
    .unwrap();
    assert_eq!(ph.requests().last().unwrap().temperature, Some(0.9));
}

// ===========================================================================
// Section 7: Root Turn Bundle Precedence & Sidecar Lifecycle (Zero $HOME)
// ===========================================================================

const BASE_MARKER: &str = "ROOT_TURN_BASE_PROMPT_MARKER";
const AGENTS_MARKER: &str = "ROOT_TURN_AGENTS_CONTEXT_MARKER";
const BUNDLE_PROMPT: &str = "EXACT_BUNDLE_PROMPT_FOR_EXPLORE";

fn composed_base(workdir: PathBuf) -> AgentSpec {
    AgentSpec {
        name: AgentName::new("base-caller"),
        model: ModelRef::new("base-model"),
        system_prompt: [
            BASE_MARKER,
            "Base agent.",
            "",
            "## Project context: AGENTS.md",
            AGENTS_MARKER,
            "",
            "## Environment",
            "- cwd: /composed",
        ]
        .join("\n"),
        workdir,
        reasoning: Some(ReasoningEffort::Low),
    }
}

fn skill_header_count(s: &str) -> usize {
    s.matches("Skills found at session start; use the skill tool to load a current skill:")
        .count()
}

struct HookProbe {
    events: Arc<Mutex<Vec<Envelope>>>,
    healthy: Arc<AtomicBool>,
    temperature: Option<f32>,
    fail_event: Option<Arc<AtomicUsize>>,
    fail_before: Option<Arc<AtomicUsize>>,
    fail_after: Option<Arc<AtomicUsize>>,
}

impl HookProbe {
    fn healthy() -> Self {
        Self {
            events: Arc::new(Mutex::new(Vec::new())),
            healthy: Arc::new(AtomicBool::new(true)),
            temperature: None,
            fail_event: None,
            fail_before: None,
            fail_after: None,
        }
    }
}

impl NativeHook for HookProbe {
    crate::doubles::hook!(
        "HookProbe",
        EventObserve,
        ChatParams,
        ToolExecuteBefore,
        ToolExecuteAfter
    );

    fn on_event(&self, env: &Envelope) {
        self.events.lock().unwrap().push(env.clone());
        if let Some(c) = &self.fail_event {
            c.fetch_add(1, Ordering::SeqCst);
            self.healthy.store(false, Ordering::SeqCst);
        }
    }
    fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::SeqCst)
    }
    fn chat_params<'a>(
        &'a self,
        mut i: NativeChatParamsInput,
    ) -> BoxFuture<'a, Result<serde_json::Value, hya_backend::tool::host_runtime::HostError>> {
        Box::pin(async move {
            if let Some(t) = self.temperature {
                i.params["temperature"] = json!(t);
            }
            Ok(i.params)
        })
    }
    fn tool_execute_before<'a>(
        &'a self,
        i: NativeToolBeforeInput,
    ) -> BoxFuture<'a, Result<NativeToolBeforeOutcome, hya_backend::tool::host_runtime::HostError>>
    {
        Box::pin(async move {
            if let Some(c) = &self.fail_before {
                c.fetch_add(1, Ordering::SeqCst);
                self.healthy.store(false, Ordering::SeqCst);
            }
            Ok(NativeToolBeforeOutcome::Continue { input: i.input })
        })
    }
    fn tool_execute_after<'a>(
        &'a self,
        i: NativeToolAfterInput,
    ) -> BoxFuture<'a, Result<NativeToolAfterOutcome, hya_backend::tool::host_runtime::HostError>>
    {
        Box::pin(async move {
            if let Some(c) = &self.fail_after {
                c.fetch_add(1, Ordering::SeqCst);
                self.healthy.store(false, Ordering::SeqCst);
            }
            Ok(NativeToolAfterOutcome::Continue { result: i.result })
        })
    }
}

#[derive(Default)]
struct SidecarSpy {
    resolver_calls: Mutex<Vec<(ConfigGeneration, String)>>,
    starts: Mutex<Vec<SidecarStart>>,
    tool_bindings: AtomicUsize,
    hook_accessors: AtomicUsize,
    shutdowns: AtomicUsize,
    terminates: AtomicUsize,
    handle_calls: AtomicUsize,
    start_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    ready_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    loss_token: Option<CancellationToken>,
    cancel_loss_on_ready: bool,
    hooks: Option<Arc<dyn NativeHook>>,
    shutdown_failure: Option<String>,
}

struct SpyEnv(Arc<SidecarSpy>);
struct SpyFactory(Arc<SidecarSpy>);
struct SpyHandle(Arc<SidecarSpy>);

impl SidecarEnvironment for SpyEnv {
    fn factory_for(
        &self,
        binding: &TurnBinding,
        id: &str,
    ) -> Result<Option<Arc<dyn BoundSidecarFactory>>, CoreError> {
        self.0
            .resolver_calls
            .lock()
            .unwrap()
            .push((binding.generation(), id.into()));
        Ok(Some(Arc::new(SpyFactory(self.0.clone()))))
    }
}
impl BoundSidecarFactory for SpyFactory {
    fn start<'a>(
        &'a self,
        start: SidecarStart,
    ) -> BoxFuture<'a, Result<Box<dyn SidecarHandle>, CoreError>> {
        Box::pin(async move {
            self.0.starts.lock().unwrap().push(start);
            if let Some((e, r)) = &self.0.start_gate {
                e.notify_one();
                r.notified().await;
            }
            Ok(Box::new(SpyHandle(self.0.clone())) as Box<dyn SidecarHandle>)
        })
    }
}
impl SidecarHandle for SpyHandle {
    fn ready<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            self.0.handle_calls.fetch_add(1, Ordering::SeqCst);
            if let Some((e, r)) = &self.0.ready_gate {
                e.notify_one();
                r.notified().await;
            }
            if self.0.cancel_loss_on_ready
                && let Some(t) = &self.0.loss_token
            {
                t.cancel();
            }
            Ok(())
        })
    }
    fn shutdown<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            self.0.handle_calls.fetch_add(1, Ordering::SeqCst);
            self.0.shutdowns.fetch_add(1, Ordering::SeqCst);
            if let Some(m) = &self.0.shutdown_failure {
                return Err(CoreError::Invalid(m.clone()));
            }
            Ok(())
        })
    }
    fn terminate<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            self.0.handle_calls.fetch_add(1, Ordering::SeqCst);
            self.0.terminates.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn tool_bindings(&self) -> Arc<[ResolvedTool]> {
        self.0.handle_calls.fetch_add(1, Ordering::SeqCst);
        self.0.tool_bindings.fetch_add(1, Ordering::SeqCst);
        Arc::from([])
    }
    fn hook_dispatcher(&self) -> Option<hya_backend::engine::HookEntry> {
        self.0.hooks.as_ref().map(|h| {
            self.0.hook_accessors.fetch_add(1, Ordering::SeqCst);
            hya_backend::engine::HookEntry::new(h.clone())
        })
    }
    fn loss_token(&self) -> Option<CancellationToken> {
        self.0.loss_token.clone()
    }
}

async fn sidecar_engine(provider: Arc<dyn Provider>, spy: Arc<SidecarSpy>) -> Arc<SessionEngine> {
    Arc::new(
        eng_with(builtin_only_catalog(), provider)
            .await
            .with_sidecar_environment(Arc::new(SpyEnv(spy))),
    )
}

async fn root_turn_bundle_prompt_missing_agent_and_workdir_precedence() {
    let dir = TestDir::new("root-prec-prompt");
    dir.write_skill("session-skill");
    let bdir = TestDir::new("root-prec-bdir");
    bdir.write_skill("from-bundle");
    let adir = TestDir::new("root-prec-adir");
    adir.write_skill("from-agent");

    let mut exp = prep_agent("bundle-explorer");
    exp.prompt = Some(BUNDLE_PROMPT.into());
    let provider = RecordingProvider::new();
    let multi_agent = support::first_party_bundle("hya/multi-agent").bundles()[0].clone();
    let engine = eng_with(
        catalog_from_bundles(&[
            multi_agent,
            make_bundle("hya/test-plain-main", prep_agent("plain-main"), vec![]),
            make_bundle("hya/test-bundle-explorer", exp, vec![]),
        ]),
        provider.clone(),
    )
    .await;

    // 1. Missing definition continues as the catalog's default agent (`hya-main`).
    let ghost = create_root_session(&engine, "ghost", "session-model", dir.path()).await;
    prompt_turn(
        &engine,
        ghost,
        "go",
        &composed_base(dir.path().to_path_buf()),
    )
    .await
    .unwrap();
    assert_eq!(
        engine
            .read_projection(ghost)
            .await
            .unwrap()
            .session
            .agent
            .as_ref()
            .map(AgentName::as_str),
        Some("hya-main")
    );
    assert!(
        provider.requests()[0]
            .system
            .as_deref()
            .unwrap()
            .contains("You are hya-main")
    );

    // 2. prompt=None preserves composed base + AGENTS marker and uses session-model.
    let plain = create_root_session(&engine, "plain-main", "session-model", dir.path()).await;
    assert_eq!(
        prompt_turn(
            &engine,
            plain,
            "base",
            &composed_base(PathBuf::from("/agent/base"))
        )
        .await
        .unwrap(),
        FinishReason::Stop
    );
    let r1 = &provider.requests()[1];
    let s1 = r1.system.as_deref().unwrap();
    assert!(
        s1.contains(BASE_MARKER)
            && s1.contains(AGENTS_MARKER)
            && !s1.contains(BUNDLE_PROMPT)
            && r1.model.as_str() == "session-model"
    );

    // 3. Non-empty bundle prompt replaces base once after kernel prompt and sees zero workdir skills.
    let explorer =
        create_root_session(&engine, "bundle-explorer", "session-model", dir.path()).await;
    prompt_turn(
        &engine,
        explorer,
        "replace",
        &composed_base(dir.path().to_path_buf()),
    )
    .await
    .unwrap();
    let s2 = provider.requests()[2]
        .system
        .as_deref()
        .unwrap()
        .to_string();
    assert!(
        s2.split_once("</cwd>\n\n")
            .is_some_and(|(_, a)| a.starts_with(BUNDLE_PROMPT))
    );
    assert!(
        !s2.contains(BASE_MARKER) && !s2.contains(AGENTS_MARKER) && !s2.contains("session-skill")
    );
    assert_eq!(
        (skill_header_count(&s2), s2.matches(BUNDLE_PROMPT).count()),
        (0, 1)
    );

    // 4. Session workdir wins over bundle & base workdir and records exactly one TurnBindingRecorded.
    let engine = eng_with(builtin_only_catalog(), provider.clone()).await;
    let ws = create_root_session(&engine, "hya-main", "session-model", dir.path()).await;
    prompt_turn(&engine, ws, "wd", &composed_base(adir.path().to_path_buf()))
        .await
        .unwrap();
    let s3 = provider.requests()[3]
        .system
        .as_deref()
        .unwrap()
        .to_string();
    assert!(
        s3.contains("session-skill")
            && !s3.contains("from-bundle")
            && !s3.contains("from-agent")
            && skill_header_count(&s3) == 1
    );
    assert_eq!(
        engine
            .replay(ws)
            .await
            .unwrap()
            .iter()
            .filter(|e| matches!(e.event, Event::TurnBindingRecorded { .. }))
            .count(),
        1
    );
}

async fn root_turn_bundle_model_and_reasoning_precedence() {
    let dir = TestDir::new("root-prec-model-reason");
    let mut hm = prep_agent("hya-main");
    hm.model_policy.model = Some("bundle-default-model".into());
    hm.model_policy.category = Some("ultrabrain".into());
    let mut wr = prep_agent("with-reasoning");
    wr.model_policy.reasoning = Some("high".into());
    let provider = RecordingProvider::new();
    let engine = eng_with(
        catalog_from_agents(vec![hm, wr, prep_agent("no-reasoning")]),
        provider.clone(),
    )
    .await;
    let base = composed_base(dir.path().to_path_buf());

    let s = create_root_session(&engine, "hya-main", "created-session-model", dir.path()).await;
    prompt_turn(&engine, s, "created", &base).await.unwrap();
    engine
        .switch_model(s, ModelRef::new("switched-model"))
        .await
        .unwrap();
    prompt_turn(&engine, s, "switched", &base).await.unwrap();

    let r_over = create_root_session(&engine, "with-reasoning", "session-model", dir.path()).await;
    prompt_turn(&engine, r_over, "over", &base).await.unwrap();
    let r_keep = create_root_session(&engine, "no-reasoning", "session-model", dir.path()).await;
    prompt_turn(&engine, r_keep, "keep", &base).await.unwrap();

    let reqs = provider.requests();
    assert_eq!(reqs.len(), 4);
    assert_eq!(
        (reqs[0].model.as_str(), reqs[1].model.as_str()),
        ("created-session-model", "switched-model")
    );
    assert_eq!(
        (reqs[2].reasoning, reqs[3].reasoning),
        (Some(ReasoningEffort::High), Some(ReasoningEffort::Low))
    );
}

async fn root_sidecar_ack_gate_generation_length_and_shutdown_error() {
    let dir = TestDir::new("root-sidecar-ack");
    let spec = agent_spec("hya-main", "session-model", dir.path());

    // Part A: ACK gates dispatch, and the next turn after reload uses the new publication.
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let spy = Arc::new(SidecarSpy {
        ready_gate: Some((entered.clone(), release.clone())),
        ..SidecarSpy::default()
    });
    let prov = RecordingProvider::new();
    let eng = sidecar_engine(prov.clone(), spy.clone()).await;
    let sess = create_root_session(&eng, "hya-main", "session-model", dir.path()).await;
    eng.admit_user_prompt(sess, "first".into()).await.unwrap();

    let (e1, s1) = (eng.clone(), spec.clone());
    let t1 = tokio::spawn(async move { e1.run_turn(sess, &s1, CancellationToken::new()).await });
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    let cap_gen = spy.resolver_calls.lock().unwrap()[0].0;
    let mut marker = prep_agent("sidecar-gen-marker");
    marker.prompt = Some("gen N+1".into());
    let pub_gen = eng
        .runtime_registry()
        .publish_catalog(catalog_from_agents(vec![marker]))
        .unwrap();
    assert!(
        pub_gen.get() > cap_gen.get()
            && spy.tool_bindings.load(Ordering::SeqCst) == 0
            && prov.requests().is_empty()
    );
    assert!(!eng.replay(sess).await.unwrap().iter().any(|e| matches!(
        e.event,
        Event::MessageStarted {
            role: Role::Assistant,
            ..
        }
    )));
    assert_eq!(
        spy.starts.lock().unwrap()[0].lifecycle,
        SidecarLifecycle::Transient
    );

    release.notify_one();
    assert_eq!(t1.await.unwrap().unwrap(), FinishReason::Stop);
    let rec_gen = eng
        .replay(sess)
        .await
        .unwrap()
        .into_iter()
        .find_map(|e| match e.event {
            Event::TurnBindingRecorded { generation, .. } => Some(generation),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        (
            spy.resolver_calls.lock().unwrap()[0].0,
            spy.tool_bindings.load(Ordering::SeqCst),
            spy.shutdowns.load(Ordering::SeqCst),
            spy.terminates.load(Ordering::SeqCst)
        ),
        (rec_gen, 1, 1, 0)
    );

    eng.refresh_session_bundles(sess).await.unwrap();
    eng.admit_user_prompt(sess, "second".into()).await.unwrap();
    let (e2, s2) = (eng.clone(), spec.clone());
    let t2 = tokio::spawn(async move { e2.run_turn(sess, &s2, CancellationToken::new()).await });
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    assert_eq!(spy.resolver_calls.lock().unwrap()[1].0, pub_gen);
    release.notify_one();
    assert_eq!(t2.await.unwrap().unwrap(), FinishReason::Stop);
    assert_eq!(
        (
            spy.starts.lock().unwrap().len(),
            spy.tool_bindings.load(Ordering::SeqCst),
            spy.shutdowns.load(Ordering::SeqCst),
            spy.terminates.load(Ordering::SeqCst)
        ),
        (2, 2, 2, 0)
    );

    // Part B: FinishReason::Length gracefully shuts down.
    let spy_l = Arc::new(SidecarSpy::default());
    let eng_l = sidecar_engine(
        RecordingProvider::new().with_finish(FinishReason::Length),
        spy_l.clone(),
    )
    .await;
    let s_l = create_root_session(&eng_l, "hya-main", "session-model", dir.path()).await;
    assert_eq!(
        prompt_turn(&eng_l, s_l, "len", &spec).await.unwrap(),
        FinishReason::Length
    );
    assert_eq!(
        (
            spy_l.shutdowns.load(Ordering::SeqCst),
            spy_l.terminates.load(Ordering::SeqCst)
        ),
        (1, 0)
    );

    // Part C: a shutdown failure after the answer finished keeps the turn's
    // Stop and terminates the sidecar instead.
    let spy_e = Arc::new(SidecarSpy {
        shutdown_failure: Some("root sidecar shutdown failed".into()),
        ..SidecarSpy::default()
    });
    let prov_e = RecordingProvider::new();
    let eng_e = sidecar_engine(prov_e.clone(), spy_e.clone()).await;
    let s_e = create_root_session(&eng_e, "hya-main", "session-model", dir.path()).await;
    assert_eq!(
        prompt_turn(&eng_e, s_e, "fail", &spec).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(
        (
            prov_e.requests().len(),
            spy_e.shutdowns.load(Ordering::SeqCst),
            spy_e.terminates.load(Ordering::SeqCst)
        ),
        (1, 1, 1)
    );
    assert!(
        !eng_e
            .replay(s_e)
            .await
            .unwrap()
            .iter()
            .any(|e| matches!(e.event, Event::Error { .. }))
    );
}

async fn root_sidecar_transport_loss_after_ack_in_flight_and_pending_start() {
    let dir = TestDir::new("root-sidecar-loss");
    let spec = agent_spec("hya-main", "session-model", dir.path());

    // Part A: transport loss right after ready ACK cancels before dispatch/model poll.
    let spy_a = Arc::new(SidecarSpy {
        loss_token: Some(CancellationToken::new()),
        cancel_loss_on_ready: true,
        ..SidecarSpy::default()
    });
    let prov_a = RecordingProvider::new();
    let eng_a = sidecar_engine(prov_a.clone(), spy_a.clone()).await;
    let s_a = create_root_session(&eng_a, "hya-main", "session-model", dir.path()).await;
    let cancel_a = CancellationToken::new();
    let turn_a = eng_a
        .admit_turn(
            s_a,
            hya_backend::tool::host_runtime::TurnStart::Always,
            &cancel_a,
            async {
                eng_a
                    .admit_user_prompt(s_a, "loss after ACK".into())
                    .await
                    .map(Some)
            },
        )
        .await
        .unwrap()
        .unwrap();
    let err_a = eng_a
        .run_admitted_turn(turn_a, &spec, cancel_a, &[], None, None)
        .await
        .unwrap_err();
    assert!(matches!(err_a, CoreError::Cancelled) && prov_a.requests().is_empty());
    assert_eq!(
        (
            spy_a.terminates.load(Ordering::SeqCst),
            spy_a.shutdowns.load(Ordering::SeqCst)
        ),
        (1, 0)
    );
    let ev_a = eng_a.replay(s_a).await.unwrap();
    let starts: Vec<_> = ev_a
        .iter()
        .filter_map(|e| match e.event {
            Event::MessageStarted {
                message,
                role: Role::Assistant,
                ..
            } => Some(message),
            _ => None,
        })
        .collect();
    let finishes: Vec<_> = ev_a
        .iter()
        .filter_map(|e| match e.event {
            Event::MessageFinished {
                message,
                role: Role::Assistant,
                finish,
                cause,
                ..
            } => Some((message, finish, cause)),
            _ => None,
        })
        .collect();
    assert_eq!(
        (starts.len(), finishes),
        (1, vec![(starts[0], FinishReason::Cancelled, None)])
    );
    assert!(
        !ev_a
            .iter()
            .any(|e| matches!(e.event, Event::TurnBindingRecorded { .. }))
    );

    // Part B: transport loss during in-flight model stream terminates before released output.
    let (me, mr) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let loss_b = CancellationToken::new();
    let spy_b = Arc::new(SidecarSpy {
        loss_token: Some(loss_b.clone()),
        ..SidecarSpy::default()
    });
    let prov_b = RecordingProvider::new().with_gate(me.clone(), mr.clone());
    let eng_b = sidecar_engine(prov_b.clone(), spy_b.clone()).await;
    let s_b = create_root_session(&eng_b, "hya-main", "session-model", dir.path()).await;
    eng_b.admit_ok(s_b, "in-flight loss".into()).await;
    let (eb, sb) = (eng_b.clone(), spec.clone());
    let tb = tokio::spawn(async move { eb.run_turn(s_b, &sb, CancellationToken::new()).await });
    me.notified().await;
    loss_b.cancel();
    mr.notify_one();
    assert!(matches!(tb.await.unwrap(), Err(CoreError::Cancelled)));
    assert_eq!(
        (
            prov_b.requests().len(),
            spy_b.terminates.load(Ordering::SeqCst),
            spy_b.shutdowns.load(Ordering::SeqCst)
        ),
        (1, 1, 0)
    );
    let ev_b = eng_b.replay(s_b).await.unwrap();
    assert!(!ev_b.iter().any(|e| matches!(
        e.event,
        Event::MessageFinished {
            role: Role::Assistant,
            finish: FinishReason::Stop,
            ..
        }
    )));
    assert_eq!(
        ev_b.iter()
            .filter(|e| matches!(
                e.event,
                Event::MessageFinished {
                    role: Role::Assistant,
                    finish: FinishReason::Cancelled,
                    ..
                }
            ))
            .count(),
        1
    );
    assert!(
        eng_b
            .read_projection(s_b)
            .await
            .unwrap()
            .session
            .messages
            .last()
            .unwrap()
            .cause
            .is_none()
    );

    // Part C: cancel while factory start is pending stops immediately before model poll.
    let (se, sr) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let spy_c = Arc::new(SidecarSpy {
        start_gate: Some((se.clone(), sr)),
        ..SidecarSpy::default()
    });
    let prov_c = RecordingProvider::new();
    let eng_c = sidecar_engine(prov_c.clone(), spy_c.clone()).await;
    let s_c = create_root_session(&eng_c, "hya-main", "session-model", dir.path()).await;
    eng_c.admit_ok(s_c, "cancel start".into()).await;
    let cancel_c = CancellationToken::new();
    let (ec, sc, cc) = (eng_c.clone(), spec.clone(), cancel_c.clone());
    let mut tc = tokio::spawn(async move { ec.run_turn(s_c, &sc, cc).await });
    se.notified().await;
    cancel_c.cancel();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), &mut tc)
            .await
            .unwrap()
            .unwrap(),
        Err(CoreError::Cancelled)
    ));
    assert!(prov_c.requests().is_empty());
    assert_eq!(
        (
            spy_c.resolver_calls.lock().unwrap().len(),
            spy_c.starts.lock().unwrap().len(),
            spy_c.handle_calls.load(Ordering::SeqCst)
        ),
        (1, 1, 0)
    );
}

async fn root_sidecar_activation_hooks_observe_events_and_fence_transport_loss() {
    let dir = TestDir::new("root-sidecar-hooks");
    let spec = agent_spec("hya-main", "session-model", dir.path());

    // Part A: healthy sidecar hook observes exact post-ACK event sequence (never user_message).
    let probe_ok = HookProbe::healthy();
    let observed = probe_ok.events.clone();
    let spy_ok = Arc::new(SidecarSpy {
        hooks: Some(Arc::new(probe_ok)),
        ..SidecarSpy::default()
    });
    let eng_ok = sidecar_engine(RecordingProvider::new(), spy_ok.clone()).await;
    let s_ok = create_root_session(&eng_ok, "hya-main", "session-model", dir.path()).await;
    assert_eq!(
        prompt_turn(&eng_ok, s_ok, "hooks", &spec).await.unwrap(),
        FinishReason::Stop
    );
    assert_eq!(
        (
            spy_ok.hook_accessors.load(Ordering::SeqCst),
            spy_ok.shutdowns.load(Ordering::SeqCst),
            spy_ok.terminates.load(Ordering::SeqCst)
        ),
        (1, 1, 0)
    );
    eng_ok.flush_event_observers().await;
    let seq: Vec<&str> = observed
        .lock()
        .unwrap()
        .iter()
        .filter_map(|env| match &env.event {
            Event::MessageStarted {
                session,
                role: Role::User,
                ..
            } if *session == s_ok => Some("user_message"),
            Event::MessageStarted {
                session,
                role: Role::Assistant,
                ..
            } if *session == s_ok => Some("assistant_message_started"),
            Event::TurnBindingRecorded { session, .. } if *session == s_ok => {
                Some("turn_binding_recorded")
            }
            Event::StepStarted { session, .. } if *session == s_ok => Some("step_started"),
            Event::StepFinished { session, .. } if *session == s_ok => Some("step_finished"),
            Event::MessageFinished {
                session,
                role: Role::Assistant,
                finish: FinishReason::Stop,
                ..
            } if *session == s_ok => Some("assistant_message_finished"),
            _ => None,
        })
        .collect();
    assert_eq!(
        seq,
        vec![
            "assistant_message_started",
            "turn_binding_recorded",
            "step_started",
            "step_finished",
            "assistant_message_finished"
        ]
    );

    // Part B & C: transport loss during tool_execute_before or tool_execute_after fences commit.
    for fail_before in [false, true] {
        let (bc, ac) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let spy = Arc::new(SidecarSpy {
            hooks: Some(Arc::new(HookProbe {
                fail_before: fail_before.then(|| bc.clone()),
                fail_after: Some(ac.clone()),
                ..HookProbe::healthy()
            })),
            ..SidecarSpy::default()
        });
        let prov = Arc::new(FakeProvider::scripted_turns(vec![
            FakeStep::tool_round("echo", json!({})),
            vec![FakeStep::Finish(FinishReason::Stop)],
        ]));
        let eng = sidecar_engine(prov, spy.clone()).await;
        let sess = create_root_session(&eng, "hya-main", "session-model", dir.path()).await;
        assert!(matches!(
            prompt_turn(&eng, sess, "echo", &spec).await,
            Err(CoreError::Cancelled)
        ));
        assert_eq!(
            (bc.load(Ordering::SeqCst), ac.load(Ordering::SeqCst)),
            if fail_before { (1, 0) } else { (0, 1) }
        );
        let evs = eng.replay(sess).await.unwrap();
        assert!(!evs.iter().any(|e| matches!(&e.event, Event::ToolResult { .. }) || matches!(&e.event, Event::ToolError { value, .. } if value.as_ref().and_then(|v| v.pointer("/error/code")) != Some(&json!("CANCELLED")))));
        assert!(!evs.iter().any(|e| matches!(
            e.event,
            Event::MessageFinished {
                role: Role::Assistant,
                finish: FinishReason::Stop,
                ..
            }
        )));
        assert_eq!(
            (
                spy.terminates.load(Ordering::SeqCst),
                spy.shutdowns.load(Ordering::SeqCst)
            ),
            (1, 0)
        );
    }

    // Part D: the asynchronous event observer reports transport loss.
    let ec = Arc::new(AtomicUsize::new(0));
    let hook = HookProbe {
        fail_event: Some(ec.clone()),
        ..HookProbe::healthy()
    };
    let healthy = hook.healthy.clone();
    let spy_ev = Arc::new(SidecarSpy {
        hooks: Some(Arc::new(hook)),
        ..SidecarSpy::default()
    });
    let prov_ev = RecordingProvider::new();
    let eng_ev = sidecar_engine(prov_ev.clone(), spy_ev).await;
    let s_ev = create_root_session(&eng_ev, "hya-main", "session-model", dir.path()).await;
    let result = prompt_turn(&eng_ev, s_ev, "ev loss", &spec).await;
    eng_ev.flush_event_observers().await;
    assert!(
        matches!(result, Ok(FinishReason::Stop) | Err(CoreError::Cancelled)),
        "{result:?}"
    );
    assert!(ec.load(Ordering::SeqCst) >= 1);
    assert!(!healthy.load(Ordering::SeqCst));
    let requests = prov_ev.requests().len();
    assert!(matches!(
        prompt_turn(&eng_ev, s_ev, "after observed loss", &spec).await,
        Err(CoreError::Cancelled)
    ));
    assert_eq!(prov_ev.requests().len(), requests);
}

// ===========================================================================
// Section 8: Bundle API Routing
// ===========================================================================

struct BundleApiRecorder {
    seen: Mutex<Vec<BundleApiRequest>>,
    reply: Option<BundleApiReply>,
}

impl BundleApiProvider for BundleApiRecorder {
    fn request<'a>(
        &'a self,
        req: BundleApiRequest,
    ) -> BoxFuture<'a, Result<BundleApiReply, String>> {
        Box::pin(async move {
            self.seen.lock().unwrap().push(req);
            self.reply
                .clone()
                .ok_or_else(|| "plugin connection closed".into())
        })
    }
}

fn bundle_api_source(reply: Option<BundleApiReply>) -> (RuntimeSource, Arc<BundleApiRecorder>) {
    let api = |id: &str, method, scope, path| SourceApi {
        id: id.into(),
        method,
        scope,
        path: ApiPathTemplate::parse(path).unwrap(),
        description: String::new(),
        request_schema: None,
        response_schema: None,
    };
    let rec = Arc::new(BundleApiRecorder {
        seen: Mutex::new(Vec::new()),
        reply,
    });
    let src = RuntimeSource::new(
        RuntimeSourceId::bundle("acme/api"),
        [1; 32],
        Arc::new(()),
        vec![],
    )
    .with_apis(
        vec![
            api("usage", ApiMethod::Get, ApiScope::Session, "/usage"),
            api("get-item", ApiMethod::Get, ApiScope::Global, "/items/{id}"),
            api("put-item", ApiMethod::Put, ApiScope::Global, "/items/{id}"),
            api("latest", ApiMethod::Get, ApiScope::Global, "/latest"),
        ],
        rec.clone(),
    );
    (src, rec)
}

fn api_call(
    method: ApiMethod,
    session: Option<SessionId>,
    path: &str,
    body: Value,
) -> BundleApiCall {
    BundleApiCall {
        bundle: "acme/api".into(),
        method,
        session,
        path: path.into(),
        query: BTreeMap::from([("q".into(), "1".into())]),
        body,
    }
}

fn api_reply(status: u16, body: Value) -> Option<BundleApiReply> {
    Some(BundleApiReply { status, body })
}

async fn bundle_api_routing_params_scopes_and_method_matching() {
    let (src, rec) = bundle_api_source(api_reply(201, json!({"stored": true})));
    let apis: &SourceApis = src.apis().unwrap();
    let out = apis
        .invoke(api_call(
            ApiMethod::Put,
            None,
            "/items/a%2Fb",
            json!({"value": 1}),
        ))
        .await
        .unwrap();
    assert_eq!(
        (out.api.as_str(), out.status, out.body),
        ("put-item", 201, json!({"stored": true}))
    );
    {
        let s = &rec.seen.lock().unwrap()[0];
        assert_eq!(
            (
                s.api.as_str(),
                s.method,
                s.path.as_str(),
                s.query["q"].as_str(),
                s.session
            ),
            ("put-item", ApiMethod::Put, "/items/a%2Fb", "1", None)
        );
        assert_eq!(
            (&s.path_params, &s.body),
            (
                &BTreeMap::from([("id".into(), "a/b".into())]),
                &json!({"value": 1})
            )
        );
    }

    let session = SessionId::new();
    let (s2, rec2) = bundle_api_source(api_reply(200, json!([])));
    s2.apis()
        .unwrap()
        .invoke(api_call(
            ApiMethod::Get,
            Some(session),
            "/usage",
            Value::Null,
        ))
        .await
        .unwrap();
    assert_eq!(rec2.seen.lock().unwrap()[0].session, Some(session));
    for (sess, path) in [(None, "/usage"), (Some(session), "/latest")] {
        assert!(matches!(
            s2.apis()
                .unwrap()
                .invoke(api_call(ApiMethod::Get, sess, path, Value::Null))
                .await
                .unwrap_err(),
            BundleApiError::NotFound { .. }
        ));
    }

    let err = apis
        .invoke(api_call(ApiMethod::Delete, None, "/items/7", Value::Null))
        .await
        .unwrap_err();
    assert!(
        matches!(err, BundleApiError::MethodNotAllowed { ref allow, .. } if allow == &[ApiMethod::Get, ApiMethod::Put])
    );
    for path in ["/items/", "/items/7/x", "/nothing"] {
        assert!(matches!(
            apis.invoke(api_call(ApiMethod::Get, None, path, Value::Null))
                .await
                .unwrap_err(),
            BundleApiError::NotFound { .. }
        ));
    }
}

async fn bundle_api_routing_validation_and_reply_failures() {
    let (src, rec) = bundle_api_source(api_reply(200, Value::Null));
    let apis = src.apis().unwrap();
    for (method, path, body) in [
        (ApiMethod::Get, "/items/%zz", Value::Null),
        (
            ApiMethod::Put,
            "/items/1",
            Value::String("x".repeat(MAX_BUNDLE_API_BODY_BYTES)),
        ),
    ] {
        assert!(matches!(
            apis.invoke(api_call(method, None, path, body))
                .await
                .unwrap_err(),
            BundleApiError::BadRequest(_)
        ));
    }
    assert!(rec.seen.lock().unwrap().is_empty());

    for reply in [
        None,
        api_reply(199, Value::Null),
        api_reply(600, Value::Null),
        api_reply(204, json!({"unexpected": true})),
    ] {
        let (s, _) = bundle_api_source(reply);
        assert!(
            matches!(s.apis().unwrap().invoke(api_call(ApiMethod::Get, None, "/latest", Value::Null)).await.unwrap_err(), BundleApiError::Failed { ref api, .. } if api == "latest")
        );
    }

    let (ok_src, _) = bundle_api_source(api_reply(204, Value::Null));
    let out = ok_src
        .apis()
        .unwrap()
        .invoke(api_call(ApiMethod::Get, None, "/latest", Value::Null))
        .await
        .unwrap();
    assert_eq!((out.status, out.body), (204, Value::Null));
}

// Consolidated scenario suites.
#[test]
fn catalog_and_agents_suite_1() {
    core_agents_bundle_and_roster_invariants();
    two_default_agent_bundles_are_rejected();
    agent_catalog_private_and_first_party_agent_runs();
    agent_model_preferences_snapshot_and_resolution_precedence();
    catalog_scope_isolation_lazy_rebuild_and_generations();
}

#[test]
fn catalog_and_agents_suite_2() {
    catalog_scope_failures_drop_hooks_and_model_shadowing();
    runtime_registry_atomic_refresh_noop_and_concurrency();
    runtime_registry_source_naming_masks_and_alias_rejection();
    runtime_registry_plugin_hook_order_and_schema_claims();
    runtime_generation_pinning_and_cross_generation_isolation();
}

#[tokio::test]
async fn catalog_and_agents_suite_3() {
    agent_catalog_bundle_resolution_shadowing_and_spawn_authorization().await;
    title_agent_call_options_resolve_prompt_and_remembered_model().await;
    manual_compaction_waits_for_the_turn_lease().await;
    historical_agent_identity_replay_fork_and_task_fallback().await;
    agent_resource_view_origin_plane_and_out_of_plane_refusal().await;
}

#[tokio::test]
async fn catalog_and_agents_suite_4() {
    agent_resource_view_canonical_allow_deny_alias_and_mcp_dispatch().await;
    agent_resource_view_optional_allow_and_inherited_denials().await;
    spawner_deny_outside_its_plane_reaches_a_full_plane_child().await;
    spawner_deny_follows_a_native_tool_to_its_bundle_id().await;
    tool_view_model::inherited_refusals_follow_the_executable();
    all_skills_wildcard_follows_the_skill_tool();
    fenced_turn_and_its_spawns_are_limited_by_the_sessions_agent().await;
    agent_effort_precedence_between_round_updates_and_corrupt_propagation().await;
    #[cfg(target_os = "linux")]
    agent_effort_storage_fault_round_one_fail_vs_round_two_reuse().await;
    agent_model_configuration_session_override_and_model_selection().await;
    category_routing_resolution_failover_and_child_execution().await;
}

#[tokio::test]
async fn catalog_and_agents_suite_5() {
    session_catalog_scope_project_directory_child_and_skills().await;
    session_catalog_scope_apis_modes_invalidation_lru_and_ttl().await;
    runtime_catalog_refresh_entry_points_and_loop_reuse().await;
    round_rebind_tools_failure_and_prompt_updates().await;
    round_rebind_initial_context_member_isolation_and_hooks().await;
}

#[tokio::test]
async fn catalog_and_agents_suite_6() {
    root_turn_bundle_prompt_missing_agent_and_workdir_precedence().await;
    root_turn_bundle_model_and_reasoning_precedence().await;
    root_sidecar_ack_gate_generation_length_and_shutdown_error().await;
    root_sidecar_transport_loss_after_ack_in_flight_and_pending_start().await;
    root_sidecar_activation_hooks_observe_events_and_fence_transport_loss().await;
}

#[tokio::test]
async fn catalog_and_agents_suite_7() {
    bundle_api_routing_params_scopes_and_method_matching().await;
    bundle_api_routing_validation_and_reply_failures().await;
}
