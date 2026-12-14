//! App-layer [`HostRuntime`] implementation for native bundles.

use crate::server::pending::{
    InteractionSnapshot, PendingEvent, PermissionReply, PermissionRequestView, PermissionRequests,
    QuestionRequestView, QuestionRequests,
};
use hya_native_v3_wire::domain::projection::INTERACTION_STARTERS_KEY;
use hya_native_v3_wire::{wire::PermissionDecision, wire::host as h};

use std::collections::BTreeSet;
use std::fmt::Display;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll};

use crate::bundle::{Bundle, PreparedAgent};
use crate::core_kernel::CoreError;
use crate::engine::{
    AgentSpec, BundleApiCall, BundleApiError, CategoryRegistry, CreateSession, DrivenTurn,
    DrivenTurnAdmission, DrivenTurnEnd, ExplicitModelRoute, ExplicitModelRouteCandidate,
    ExplicitTurnRoute, FencedSidecars, HookChain, SessionEngine, SidecarEnvironment as _,
    StoreHostAdapter, TurnBinding, apply_agent_model_preference, resolve_configured_agent_model,
};
use crate::provider::{CompletionRequest, ReasoningEffort};
use crate::store::SessionStore;
use crate::tool::{AgentDef, host_runtime::*};
use futures::{StreamExt as _, future::BoxFuture};
use hya_native_v3_wire::domain::{
    ActorClaim, AgentName, Envelope, Event, EventSeq, FinishCause, FinishReason, Message,
    MessageId, ModelRef, OwnerRunId, PartProjection, ProjectChanges, ProjectId, Projection, Role,
    SessionId, SessionKind, TurnId,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::app::bundle_runtime::sidecar::environment::BundleSidecarEnvironment;

type ModelRx = mpsc::Receiver<Result<ModelStreamChunk, HostError>>;

fn bad(m: impl Into<String>) -> HostError {
    HostError::InvalidInput(m.into())
}
fn unavail(e: impl Display) -> HostError {
    HostError::Unavailable(e.to_string())
}
fn denied(e: impl Display) -> HostError {
    HostError::PermissionDenied(e.to_string())
}
fn map_core(e: CoreError) -> HostError {
    match e {
        CoreError::Cancelled => HostError::Cancelled,
        CoreError::Invalid(m) => HostError::InvalidInput(m),
        CoreError::Store(err) => HostError::Storage(err.to_string()),
        CoreError::TurnAlreadyActive { .. } => unavail(e),
        CoreError::Tool(err) if matches!(&*err, crate::tool::ToolError::Overloaded(_)) => {
            unavail(err)
        }
        other => HostError::Internal(other.to_string()),
    }
}
fn map_turn(e: CoreError) -> HostError {
    match e {
        CoreError::Store(crate::store::StoreError::StaleBundleClaim { .. }) => {
            HostError::StaleClaim(e.to_string())
        }
        other => map_core(other),
    }
}

pub(crate) struct AppHostRuntime {
    storage: StoreHostAdapter,
    config_file: PathBuf,
    runtime_context: Option<HostRuntimeContext>,
    auth_file: Option<PathBuf>,
    models_file: Option<PathBuf>,
    default_agent: AgentSpec,
    categories: Arc<CategoryRegistry>,
    tokio_handle: tokio::runtime::Handle,
    engine: OnceLock<Weak<SessionEngine>>,
    interactions: OnceLock<InteractionQueues>,
    sidecar_environment: OnceLock<Arc<BundleSidecarEnvironment>>,
    provider_kinds: OnceLock<Arc<arc_swap::ArcSwap<crate::app::provider_kinds::ProviderKinds>>>,
    #[cfg(unix)]
    governor: crate::app::native_v3::governor::Control,
    #[cfg(test)]
    declared_hooks: std::sync::RwLock<BTreeSet<String>>,
    pub(crate) fenced_sidecars: Arc<FencedSidecars>,
}

struct InteractionQueues {
    permissions: PermissionRequests,
    questions: QuestionRequests,
    control: Option<Arc<dyn crate::server::PermissionsControl>>,
    catalog_updates: tokio::sync::broadcast::Sender<Value>,
    metadata_epoch: Arc<std::sync::atomic::AtomicU64>,
    drain_client: Arc<std::sync::Mutex<Option<Arc<crate::daemon_handoff::DrainClient>>>>,
}

fn permission_interaction(v: PermissionRequestView) -> Option<h::PendingInteraction> {
    Some(h::PendingInteraction {
        id: v.id,
        session: v.session?.to_string(),
        kind: Some(h::pending_interaction::Kind::Permission(
            h::PendingPermission {
                action: v.action,
                resource: v.resource,
                always: v.always,
                tool: v.tool.as_ref().map(|t| t.name.clone()),
                tool_input_json: v.tool.map(|t| t.input.to_string()),
                follower_count: v.follower_count,
                group_json: v.group.map(|g| json!(g).to_string()),
            },
        )),
    })
}

fn question_interaction(v: QuestionRequestView) -> h::PendingInteraction {
    h::PendingInteraction {
        id: v.id,
        session: v.session.to_string(),
        kind: Some(h::pending_interaction::Kind::Question(h::PendingQuestion {
            questions_json: json!(v.questions).to_string(),
        })),
    }
}

fn interaction_observation(snapshot: InteractionSnapshot) -> Option<(SessionId, Value)> {
    match snapshot {
        InteractionSnapshot::Permission(p) => {
            let p = *p;
            let session = p.session?;
            let mut payload = json!({
                "id": p.id, "session": session, "type": "permission",
                "action": p.action, "resource": p.resource, "always": p.always,
                "follower_count": p.follower_count,
            });
            if let Some(tool) = p.tool {
                payload["tool"] = json!(tool.name);
                payload["input"] = tool.input;
            }
            if let Some(group) = p.group {
                payload["group"] = json!(group);
            }
            Some((session, payload))
        }
        InteractionSnapshot::Question(q) => Some((
            q.session,
            json!({
                "id": q.id, "session": q.session, "type": "question",
                "questions": q.questions, "follower_count": 0,
            }),
        )),
    }
}

struct HostContextFuture<F> {
    handle: tokio::runtime::Handle,
    future: std::mem::ManuallyDrop<F>,
}
impl<F: Future> Future for HostContextFuture<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        let _g = this.handle.enter();
        unsafe { Pin::new_unchecked(&mut *this.future) }.poll(cx)
    }
}
impl<F> Drop for HostContextFuture<F> {
    fn drop(&mut self) {
        let _g = self.handle.enter();
        unsafe { std::mem::ManuallyDrop::drop(&mut self.future) };
    }
}

fn empty_outcome(session: SessionId, turn_id: Option<TurnId>) -> TurnOutcome {
    TurnOutcome {
        session,
        turn_id,
        message_id: None,
        finish_reason: None,
        output_text: String::new(),
        error: None,
        route_outcomes: Vec::new(),
    }
}

async fn extract_turn_outcome(
    engine: &SessionEngine,
    session: SessionId,
    turn_id: Option<TurnId>,
    message: MessageId,
    result: Result<DrivenTurnEnd, CoreError>,
) -> Result<TurnOutcome, HostError> {
    let end = match result {
        Err(CoreError::Cancelled) if turn_id.is_some() => {
            DrivenTurnEnd::Finished(FinishReason::Cancelled)
        }
        other => other.map_err(map_turn)?,
    };
    let finish = match end {
        DrivenTurnEnd::Skipped => return Ok(empty_outcome(session, turn_id)),
        DrivenTurnEnd::SidecarLost => return Err(unavail(SIDECAR_LOST)),
        DrivenTurnEnd::SidecarLostStopFailed(e) => {
            return Err(unavail(format!(
                "{SIDECAR_LOST}; sidecar did not stop: {e}"
            )));
        }
        DrivenTurnEnd::Finished(finish) => finish,
    };
    let proj = engine
        .read_projection_shared(session)
        .await
        .map_err(map_core)?;
    let Some(msg) = proj
        .session
        .messages
        .iter()
        .rev()
        .find(|m| m.id == message && m.role == Role::Assistant)
    else {
        return Ok(TurnOutcome {
            finish_reason: Some(finish),
            ..empty_outcome(session, turn_id)
        });
    };
    let output_text = msg
        .parts
        .iter()
        .filter_map(|p| match p {
            PartProjection::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    Ok(TurnOutcome {
        session,
        turn_id,
        message_id: Some(msg.id),
        finish_reason: msg.finish,
        output_text,
        error: None,
        route_outcomes: Vec::new(),
    })
}

fn lease_fence(lease: &BundleClaimLease) -> Option<ActorClaim> {
    if lease.bundle != hya_native_v3_wire::domain::SESSION_FENCE_CLAIMS {
        return None;
    }
    Some(ActorClaim {
        actor_id: lease.resource_key.parse().ok()?,
        epoch: hya_native_v3_wire::domain::ActorEpoch::from_storage(lease.epoch),
        owner_run_id: serde_json::from_value(Value::String(lease.owner_id.clone())).ok()?,
    })
}

async fn open_model_rx(
    engine: &SessionEngine,
    default_model: &ModelRef,
    req: ModelCallRequest,
    cancel: CancellationToken,
) -> Result<(ModelRef, ModelRx), HostError> {
    if cancel.is_cancelled() {
        return Err(HostError::Cancelled);
    }
    if req.json_schema.is_some() {
        return Err(HostError::InvalidInput(
            "json_schema is not supported by the host model plane".into(),
        ));
    }
    let reasoning =
        match req.reasoning_effort.as_deref().map(str::trim) {
            None | Some("") => None,
            Some(r) => Some(ReasoningEffort::parse(r).ok_or_else(|| {
                HostError::InvalidInput(format!("invalid reasoning effort `{r}`"))
            })?),
        };
    let permit = engine.admit_unbound_stream(&cancel).await?;
    let model = req.model.unwrap_or_else(|| default_model.clone());
    let comp = CompletionRequest {
        model: model.clone(),
        system: req.system,
        messages: req.messages,
        tools: req.tools,
        temperature: req.temperature,
        max_output_tokens: req.max_tokens,
        reasoning,
        headers: Default::default(),
        account_selector: None,
        skip_transient_retry: false,
    };
    let router = engine.provider_router();
    let mut stream = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(HostError::Cancelled),
        res = router.stream(comp, SessionId::new(), MessageId::new()) => res.map_err(unavail)?,
    };
    let (tx, rx) = mpsc::channel(32);
    tokio::spawn(async move {
        let pump = async {
            while let Some(item) = stream.next().await {
                let (c1, c2) = match item {
                    Ok(Event::TextDelta { delta, .. }) => {
                        (Some(ModelStreamChunk::TextDelta(delta)), None)
                    }
                    Ok(Event::ReasoningDelta { delta, .. }) => {
                        (Some(ModelStreamChunk::ReasoningDelta(delta)), None)
                    }
                    Ok(Event::ToolCallRequested {
                        call, name, input, ..
                    }) => (
                        Some(ModelStreamChunk::ToolCall(ModelToolCall {
                            id: call,
                            name,
                            arguments: input,
                        })),
                        None,
                    ),
                    Ok(Event::UsageRecorded { tokens, .. }) => {
                        (Some(ModelStreamChunk::Usage(tokens)), None)
                    }
                    Ok(Event::MessageFinished { finish, tokens, .. }) => (
                        tokens.map(ModelStreamChunk::Usage),
                        Some(ModelStreamChunk::Finished(finish)),
                    ),
                    Ok(_) => continue,
                    Err(e) => {
                        let _ = tx.send(Err(unavail(e))).await;
                        break;
                    }
                };
                for c in [c1, c2].into_iter().flatten() {
                    if tx.send(Ok(c)).await.is_err() {
                        return;
                    }
                }
            }
        };
        let cancelled = tokio::select! { biased; () = tx.closed() => false, () = cancel.cancelled() => true, () = pump => false };
        drop((stream, permit));
        if cancelled {
            let _ = tx.send(Err(HostError::Cancelled)).await;
        }
    });
    Ok((model, rx))
}

impl AppHostRuntime {
    // Native title/summarizer bundles report usage after a host-model call.
    // Their event names the model returned by that call. Price the side call
    // before it enters the log, not when rebuilding projections.
    fn price_side_call(router: &crate::provider::ProviderRouter, event: &mut Event) {
        if let Event::UsageRecorded {
            model,
            purpose:
                hya_native_v3_wire::domain::UsagePurpose::Title
                | hya_native_v3_wire::domain::UsagePurpose::Compaction,
            tokens,
            cost,
            ..
        } = event
        {
            *cost = router
                .route(model)
                .and_then(|route| route.capabilities().cost)
                .and_then(|price| price.usd_for(*tokens));
        }
    }

    pub(crate) fn attach_interactions(self: &Arc<Self>, state: &crate::server::AppState) {
        let st = &**state;
        let _ = self.interactions.set(InteractionQueues {
            permissions: st.permission_requests.clone(),
            questions: st.question_requests.clone(),
            control: st.permissions_control.clone(),
            catalog_updates: st.catalog_updates.clone(),
            metadata_epoch: st.metadata_epoch.clone(),
            drain_client: Arc::clone(&st.drain_client),
        });
        for mut rx in [
            st.permission_requests.subscribe(),
            st.question_requests.subscribe(),
        ] {
            let host = Arc::downgrade(self);
            state.handlers.spawn(async move {
                use tokio::sync::broadcast::error::RecvError;
                loop {
                    let (point, snapshot) = match rx.recv().await {
                        Ok(PendingEvent::PermissionRequested(v)) => (
                            "interaction.requested",
                            InteractionSnapshot::Permission(Box::new(v)),
                        ),
                        Ok(PendingEvent::QuestionRequested(v)) => {
                            ("interaction.requested", InteractionSnapshot::Question(v))
                        }
                        Ok(PendingEvent::Resolved {
                            snapshot: Some(v), ..
                        }) => ("interaction.resolved", v),
                        Ok(_) => continue,
                        Err(RecvError::Lagged(dropped)) => {
                            tracing::warn!(dropped, "interaction observation receiver lagged");
                            continue;
                        }
                        Err(RecvError::Closed) => break,
                    };
                    let Some(host) = host.upgrade() else {
                        break;
                    };
                    if let Some((session, payload)) = interaction_observation(snapshot)
                        && let Ok(engine) = host.engine()
                    {
                        engine
                            .observe_pending_interaction(session, point, &payload)
                            .await;
                    }
                }
            });
        }
    }

    pub(super) async fn interaction_scope(
        &self,
        bundle: &str,
        session: SessionId,
    ) -> Option<Option<AgentName>> {
        let engine = self.engine().ok()?;
        let mut seen = std::collections::HashSet::new();
        let mut current = Some(session);
        let mut active_agent = None;
        while let Some(id) = current.filter(|id| seen.insert(*id)) {
            let meta = self.session_metadata(id).await.ok().flatten()?;
            if id == session {
                active_agent.clone_from(&meta.agent);
            }
            if meta
                .metadata
                .get(INTERACTION_STARTERS_KEY)
                .and_then(Value::as_array)
                .is_some_and(|starters| starters.iter().any(|b| b.as_str() == Some(bundle)))
            {
                return Some(active_agent);
            }
            if let Some(agent) = meta.agent.as_ref()
                && let Ok(binding) = engine.acquire_session_catalog(id).await
                && binding
                    .resolve_agent(agent.as_str())
                    .is_some_and(|d| d.origin.bundle_id() == Some(bundle))
            {
                return Some(active_agent);
            }
            current = meta.parent;
        }
        None
    }

    pub fn new(
        store: SessionStore,
        owner_run_id: OwnerRunId,
        config_file: PathBuf,
        #[cfg(test)] _router: Arc<crate::provider::ProviderRouter>,
        default_agent: AgentSpec,
        categories: Arc<CategoryRegistry>,
    ) -> Self {
        Self {
            storage: StoreHostAdapter::new(store, owner_run_id),
            config_file,
            runtime_context: None,
            auth_file: None,
            models_file: None,
            default_agent,
            categories,
            tokio_handle: tokio::runtime::Handle::current(),
            engine: OnceLock::new(),
            interactions: OnceLock::new(),
            sidecar_environment: OnceLock::new(),
            provider_kinds: OnceLock::new(),
            #[cfg(unix)]
            governor: crate::app::native_v3::governor::Control::new(Default::default(), false),
            #[cfg(test)]
            declared_hooks: Default::default(),
            fenced_sidecars: Arc::default(),
        }
    }

    pub(crate) fn with_runtime_context(mut self, context: HostRuntimeContext) -> Self {
        self.runtime_context = Some(context);
        self
    }

    pub(crate) fn attach_provider_kinds(
        &self,
        kinds: Arc<arc_swap::ArcSwap<crate::app::provider_kinds::ProviderKinds>>,
    ) {
        let _ = self.provider_kinds.set(kinds);
    }

    #[cfg(test)]
    pub(crate) fn with_provider_kinds(
        self,
        kinds: Arc<crate::app::provider_kinds::ProviderKinds>,
    ) -> Self {
        let _ = self
            .provider_kinds
            .set(Arc::new(arc_swap::ArcSwap::from(kinds)));
        self
    }

    #[cfg(unix)]
    pub(crate) fn with_governor(
        mut self,
        policy: crate::engine::StreamGovernorPolicy,
        ov: bool,
    ) -> Self {
        self.governor = crate::app::native_v3::governor::Control::new(policy, ov);
        self
    }
    #[cfg(unix)]
    pub(crate) fn governor(&self) -> &crate::app::native_v3::governor::Control {
        &self.governor
    }
    #[cfg(test)]
    pub(crate) fn with_account_files(mut self, auth_file: PathBuf, models_file: PathBuf) -> Self {
        self.auth_file = Some(auth_file);
        self.models_file = Some(models_file);
        self
    }
    #[cfg(all(test, unix))]
    pub(crate) fn declare_native_v3_hook_points(&self, pts: &[String]) {
        self.declared_hooks
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(pts.iter().cloned());
    }
    #[cfg(unix)]
    pub(crate) fn subscribe_native_events(
        &self,
        interest: Arc<dyn Fn(&Envelope) -> bool + Send + Sync>,
    ) -> Result<broadcast::Receiver<Envelope>, HostError> {
        Ok(self.engine()?.bus().subscribe_filtered(interest))
    }
    pub(crate) fn attach_engine(&self, engine: &Arc<SessionEngine>) {
        let _ = self.engine.set(Arc::downgrade(engine));
    }
    pub(crate) fn attach_sidecar_environment(&self, sidecar: Arc<BundleSidecarEnvironment>) {
        let _ = self.sidecar_environment.set(sidecar);
    }
    pub(crate) fn driver(&self, name: &str) -> Option<Arc<dyn NativeDriver>> {
        self.engine().ok()?.runtime_registry().native_driver(name)
    }
    pub(crate) fn engine(&self) -> Result<Arc<SessionEngine>, HostError> {
        self.engine
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| unavail("session engine is not attached"))
    }
    fn on_host<F: Future>(&self, future: F) -> HostContextFuture<F> {
        let obs = self
            .engine
            .get()
            .and_then(Weak::upgrade)
            .is_some_and(|e| e.in_event_observer_context());
        let handle = if obs {
            tokio::runtime::Handle::current()
        } else {
            self.tokio_handle.clone()
        };
        HostContextFuture {
            handle,
            future: std::mem::ManuallyDrop::new(future),
        }
    }
    fn pin_proj(&self, session: SessionId) -> Option<crate::store::ProjectionPinGuard> {
        self.engine()
            .ok()
            .filter(|e| e.has_active_service_work(session))
            .map(|e| e.store().pin_projection(session))
    }
    async fn publish_and_close_archived(&self, appended: &[Envelope]) {
        if let Ok(e) = self.engine() {
            e.publish_envelopes(appended.to_vec());
        }
        for env in appended {
            if let Event::SessionArchived { session, .. } = &env.event {
                crate::tool::jobs::stop_archived(*session);
                self.fenced_sidecars.close_session(*session).await;
            }
        }
    }
    fn is_declared_hook(&self, engine: &SessionEngine, point: &str) -> bool {
        #[cfg(test)]
        if self
            .declared_hooks
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(point)
        {
            return true;
        }
        engine.runtime_registry().declares_native_hook(point)
    }

    async fn declared_hook_chain(
        &self,
        session: Option<SessionId>,
        point: &str,
    ) -> Result<HookChain, HostError> {
        self.on_host(async move {
            let engine = self.engine()?;
            let (wd, agent) = match session {
                Some(id) => {
                    let s = &self.read_projection(id).await?.session;
                    let wd = s
                        .workdir
                        .as_deref()
                        .filter(|w| !w.is_empty())
                        .map_or_else(|| self.default_agent.workdir.clone(), PathBuf::from);
                    let ag = s.agent.as_ref().map_or_else(
                        || self.default_agent.name.as_str().to_owned(),
                        |a| a.as_str().to_owned(),
                    );
                    (wd, ag)
                }
                None => (
                    self.default_agent.workdir.clone(),
                    self.default_agent.name.as_str().to_owned(),
                ),
            };
            let b = match session {
                Some(s) => engine.bind_session_runtime(s, &wd).await,
                None => engine.bind_root_runtime(&wd).await,
            }
            .map_err(map_core)?;
            let owner = point.split_once(':').map(|(o, _)| o);
            let is_owner = b
                .resolve_agent(&agent)
                .is_some_and(|a| a.origin.bundle_id() == owner);
            let sel = b.bundle_hooks_for_agent(if is_owner {
                crate::engine::MAIN_AGENT_ID
            } else {
                &agent
            });
            let agless: Vec<_> = b
                .bundle_catalog()
                .bundles()
                .iter()
                .filter(|x| x.agents().is_empty() && Some(x.identity().id.as_str()) != owner)
                .flat_map(|x| b.bundle_hook_entries(&x.identity().id).iter().cloned())
                .collect();
            let mut entries = engine.process_hooks().entries().to_vec();
            for e in b
                .native_hooks()
                .cloned()
                .chain(b.global_plugin_hooks())
                .chain(agless)
                .chain(sel)
                .chain(
                    owner
                        .into_iter()
                        .flat_map(|o| b.bundle_hook_entries(o).iter().cloned()),
                )
            {
                if !entries.iter().any(|x| Arc::ptr_eq(x.hook(), e.hook())) {
                    entries.push(e);
                }
            }
            let hooks = HookChain::new(entries);
            if !hooks.declares(point) && !self.is_declared_hook(&engine, point) {
                return Err(bad(format!(
                    "no loaded bundle declares hook point `{point}`"
                )));
            }
            Ok(hooks)
        })
        .await
    }

    async fn session_workdir_strict(&self, session: SessionId) -> Result<PathBuf, HostError> {
        let p = self.read_projection(session).await?;
        match (p.session.id, p.session.workdir.as_deref()) {
            (Some(_), Some(wd)) => Ok(PathBuf::from(wd)),
            _ => Err(HostError::NotFound(format!(
                "Session `{session}` was not found"
            ))),
        }
    }

    fn resolve_member(
        &self,
        e: &SessionEngine,
        b: &TurnBinding,
        wd: &Path,
        caller: Option<&AgentName>,
        agent: &AgentName,
        route: Option<&ResolvedModelRoute>,
    ) -> Result<
        (
            AgentSpec,
            Arc<[AgentDef]>,
            crate::engine::AgentResourcePolicy,
        ),
        HostError,
    > {
        let def = match caller {
            Some(c) => b
                .resolve_agent_run(c.as_str(), agent.as_str())
                .map_err(denied)?,
            None => b
                .resolve_agent(agent.as_str())
                .ok_or_else(|| denied(format!("unknown agent `{}`", agent.as_str())))?,
        };
        let mut base = self.default_agent.clone();
        base.workdir = wd.to_path_buf();
        let mut spec = e
            .agent_spec_for_binding(b, &base, def.stable_id)
            .map_err(map_core)?;
        let prov = e.provider_snapshot();
        let servable = |m: &ModelRef| prov.router().resolve(m).is_some();
        spec = apply_agent_model_preference(
            spec,
            &def,
            b.agent_model_preference(def.stable_id),
            &servable,
        );
        if let Some(m) =
            resolve_configured_agent_model(&def.model_policy, &self.categories, &servable)
        {
            if m != spec.model && def.model_policy.reasoning.is_none() {
                spec.reasoning = None;
            }
            spec.model = m;
        }
        if let Some(sel) = route.and_then(ResolvedModelRoute::selected) {
            spec.model = sel.model.clone();
            spec.reasoning = ReasoningEffort::parse(&sel.reasoning);
        }
        let roster = e
            .agent_roster_for_binding(b, def.stable_id)
            .map_err(map_core)?;
        let res = e
            .agent_resource_policy_for_binding(b, def.stable_id)
            .map_err(map_core)?;
        if let Some(env) = self.sidecar_environment.get() {
            env.factory_for(b, def.stable_id).map_err(map_core)?;
        }
        Ok((spec, roster, res))
    }

    async fn spawn_session_inner(
        &self,
        req: TurnSpawnRequest,
        starter: Option<&str>,
        started: Option<TurnStarted>,
        cancel: CancellationToken,
    ) -> Result<TurnOutcome, HostError> {
        if cancel.is_cancelled() {
            return Err(HostError::Cancelled);
        }
        let engine = self.engine()?;
        let pm = match req.parent {
            Some(p) => self.session_metadata(p).await.ok().flatten(),
            None => None,
        };
        let wd = req
            .workdir
            .or_else(|| {
                pm.as_ref()
                    .and_then(|m| m.workdir.as_ref())
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| self.default_agent.workdir.clone());
        let model = req
            .model
            .or_else(|| pm.as_ref().and_then(|m| m.model.clone()))
            .unwrap_or_else(|| self.default_agent.model.clone());
        let child = engine
            .create_with_options(
                None,
                CreateSession {
                    parent: req.parent,
                    agent: req.agent.clone(),
                    model: model.clone(),
                    workdir: wd.to_string_lossy().into_owned(),
                    project: None,
                    kind: SessionKind::Project,
                    additional_roots: Vec::new(),
                },
                req.metadata,
                false,
                starter,
            )
            .await
            .map_err(map_core)?;
        // If this process is a draining Tier 2 predecessor, immediately pin the newly
        // spawned subagent session so its turns & events stay isolated in this generation.
        if let Some(dc) = self
            .interactions
            .get()
            .and_then(|q| q.drain_client.lock().ok().and_then(|g| g.clone()))
        {
            dc.pin_sessions(vec![child]).await;
        }
        let lease = engine.try_begin_turn(child).map_err(map_turn)?;
        let turn_id = lease.turn_id();
        if let Some(started) = started {
            started(child, turn_id).await?;
        }
        let b = engine
            .bind_session_runtime(req.parent.unwrap_or(child), &wd)
            .await
            .map_err(map_core)?;
        engine
            .capture_session_bundle_hooks(child, &b, req.agent.as_str())
            .await;
        engine
            .admit_user_prompt_with_binding(None, child, req.prompt, &b, req.agent.as_str())
            .await
            .map_err(map_core)?;
        let spec = AgentSpec {
            name: req.agent,
            model,
            system_prompt: self.default_agent.system_prompt.clone(),
            workdir: wd,
            reasoning: self.default_agent.reasoning,
        };
        let turn = DrivenTurn {
            agent: spec,
            binding: b,
            resolved: None,
            claim: None,
            guidance: None,
            route: None,
            lease: Some(lease),
            admitted_prompt: None,
        };
        let message = MessageId::new();
        let result = engine
            .run_driven_turn_with_admission(
                child,
                turn,
                &self.fenced_sidecars,
                None,
                cancel,
                message,
            )
            .await;
        extract_turn_outcome(&engine, child, Some(turn_id), message, result).await
    }

    async fn run_turn_inner(
        &self,
        req: TurnStartRequest,
        starter: Option<&str>,
        admission: Option<Arc<dyn TurnAdmission>>,
        started: Option<TurnStarted>,
        cancel: CancellationToken,
    ) -> Result<TurnOutcome, HostError> {
        if cancel.is_cancelled() {
            return Err(HostError::Cancelled);
        }
        let (engine, session) = (self.engine()?, req.session);
        let meta = self.session_metadata(session).await?;
        let wd = meta
            .as_ref()
            .and_then(|m| m.workdir.as_deref())
            .filter(|w| !w.is_empty())
            .map_or_else(|| self.default_agent.workdir.clone(), PathBuf::from);
        let agent = req
            .agent
            .or_else(|| meta.as_ref().and_then(|m| m.agent.clone()))
            .unwrap_or_else(|| self.default_agent.name.clone());
        let (fenced, has_adm) = (req.actor_claim.is_some(), admission.is_some());
        let lease = match req.start {
            TurnStart::Always => engine
                .begin_turn(session, &cancel)
                .await
                .map_err(map_turn)?,
            TurnStart::IfIdle => match engine.try_begin_session_turn(session).await {
                Ok(l) => Some(l),
                Err(CoreError::Cancelled) if !fenced && req.prompt.is_none() => None,
                Err(CoreError::TurnAlreadyActive { .. }) => {
                    return Err(HostError::Conflict(format!(
                        "session `{session}` has an active turn"
                    )));
                }
                Err(e) => return Err(map_turn(e)),
            },
        };
        if lease.is_none() && (fenced || req.prompt.is_some() || cancel.is_cancelled()) {
            return Err(HostError::Cancelled);
        }
        let turn_id = lease.as_ref().map(|lease| lease.turn_id());
        if let (Some(started), Some(turn_id)) = (started, turn_id) {
            started(session, turn_id).await?;
        }
        let (binding, spec, resolved) = if fenced {
            let parent = meta.as_ref().and_then(|m| m.parent).ok_or_else(|| {
                bad(format!(
                    "fenced turn on `{session}`, which has no parent session"
                ))
            })?;
            let lr = lease.as_ref().ok_or(HostError::Cancelled)?;
            let pb = engine
                .prepare_fenced_turn_runtime(lr, parent, &wd)
                .await
                .map_err(map_core)?;
            let (mut s, r, p) =
                self.resolve_member(&engine, &pb, &wd, None, &agent, req.route.as_ref())?;
            if let Some(sys) = req.system_override {
                s.system_prompt = sys;
            }
            if let Some(m) = req.model {
                s.model = m;
            }
            (pb, s, Some((r, p)))
        } else {
            let b = match &lease {
                Some(l) => engine.prepare_turn_runtime(l).await,
                None => engine.bind_session_runtime(session, &wd).await,
            }
            .map_err(map_core)?;
            let model = req
                .model
                .or_else(|| meta.as_ref().and_then(|m| m.model.clone()))
                .unwrap_or_else(|| self.default_agent.model.clone());
            let sys = req
                .system_override
                .unwrap_or_else(|| self.default_agent.system_prompt.clone());
            (
                b,
                AgentSpec {
                    name: agent.clone(),
                    model,
                    system_prompt: sys,
                    workdir: wd,
                    reasoning: self.default_agent.reasoning,
                },
                None,
            )
        };
        let admitted_prompt = if let Some(prompt) = req.prompt {
            let id = engine
                .admit_user_prompt_with_binding(
                    req.actor_claim.as_ref(),
                    session,
                    prompt,
                    &binding,
                    agent.as_str(),
                )
                .await
                .map_err(map_turn)?;
            fenced.then_some(id)
        } else if fenced || has_adm {
            None
        } else {
            let p = engine
                .read_projection_shared(session)
                .await
                .map_err(map_core)?;
            p.session
                .messages
                .last()
                .filter(|m| m.role == Role::User)
                .map(|m| m.id)
        };
        let adm_err: Arc<Mutex<Option<HostError>>> = Arc::default();
        let starter = starter
            .filter(|bundle| {
                meta.as_ref().is_none_or(|m| {
                    !m.metadata
                        .get(INTERACTION_STARTERS_KEY)
                        .and_then(Value::as_array)
                        .is_some_and(|ids| ids.iter().any(|id| id.as_str() == Some(*bundle)))
                })
            })
            .map(str::to_owned);
        if admission.is_none()
            && lease.is_some()
            && let Some(bundle) = &starter
        {
            engine
                .emit_for_actor(
                    req.actor_claim.as_ref(),
                    session,
                    Event::InteractionStarterRecorded {
                        session,
                        bundle: bundle.clone(),
                    },
                )
                .await
                .map_err(map_core)?;
        }
        let driven_adm = admission.map(|adm| {
            let slot = Arc::clone(&adm_err);
            let engine = engine.clone();
            let claim = req.actor_claim;
            let cb: DrivenTurnAdmission = Box::new(move |cancel| {
                Box::pin(async move {
                    let prompt = adm.admit(turn_id, cancel.clone()).await.map_err(|e| {
                        if cancel.is_cancelled() && matches!(e, HostError::Cancelled) {
                            return CoreError::Cancelled;
                        }
                        let m = e.to_string();
                        *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(e);
                        CoreError::Invalid(m)
                    })?;
                    if prompt.is_some()
                        && let Some(bundle) = starter
                    {
                        engine
                            .emit_for_actor(
                                claim.as_ref(),
                                session,
                                Event::InteractionStarterRecorded { session, bundle },
                            )
                            .await?;
                    }
                    Ok(prompt)
                })
            });
            cb
        });
        let route = req.route.as_ref().map(|r| {
            ExplicitTurnRoute::new(ExplicitModelRoute {
                candidates: r
                    .candidates
                    .iter()
                    .map(|c| ExplicitModelRouteCandidate {
                        model: c.model.clone(),
                        reasoning: ReasoningEffort::parse(&c.reasoning)
                            .unwrap_or(ReasoningEffort::Off),
                    })
                    .collect(),
                selected_index: r.selected_index,
            })
        });
        let turn = DrivenTurn {
            agent: spec,
            binding,
            resolved,
            claim: req.actor_claim,
            guidance: req.guidance.map(Arc::from),
            route: route.clone(),
            lease,
            admitted_prompt,
        };
        let message = MessageId::new();
        let result = engine
            .run_driven_turn_with_admission(
                session,
                turn,
                &self.fenced_sidecars,
                driven_adm,
                cancel,
                message,
            )
            .await;
        if result.is_err()
            && let Some(err) = adm_err
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        {
            return Err(err);
        }
        let mut out = extract_turn_outcome(&engine, session, turn_id, message, result).await?;
        out.route_outcomes = route
            .as_ref()
            .map_or_else(Vec::new, ExplicitTurnRoute::outcomes);
        Ok(out)
    }

    async fn invoke_api_with_offers(
        &self,
        c: BundleApiInvocation,
    ) -> Result<(BundleApiResult, Vec<Event>), HostError> {
        self.on_host(async move {
            let call = BundleApiCall {
                bundle: c.bundle,
                method: c.method,
                session: c.session,
                path: c.path,
                query: c.query,
                body: c.body,
            };
            let out = self
                .engine()?
                .invoke_bundle_api(call)
                .await
                .map_err(|e| match e {
                    BundleApiError::NotFound { .. } | BundleApiError::SessionNotFound(_) => {
                        HostError::NotFound(e.to_string())
                    }
                    BundleApiError::BadRequest(m) => bad(m),
                    BundleApiError::MethodNotAllowed { .. } => bad(e.to_string()),
                    BundleApiError::Failed { .. } | BundleApiError::Core(_) => {
                        HostError::Internal(e.to_string())
                    }
                })?;
            Ok((
                BundleApiResult {
                    status: out.status,
                    body: out.body,
                },
                out.prepared_events,
            ))
        })
        .await
    }
}

macro_rules! host_storage {
    ($($fn_name:ident ( $($arg:ident : $ty:ty),* ) -> $ret:ty => ($($call:expr),*);)*) => {
        $(fn $fn_name<'a>(&'a self, $($arg: $ty),*) -> BoxFuture<'a, Result<$ret, HostError>> {
            Box::pin(async move {
                $(let $arg = $arg.to_owned();)*
                self.on_host(async move { self.storage.$fn_name($($call),*).await }).await
            })
        })*
    };
}

macro_rules! host_on {
    ($self:ident; $($fn_name:ident ( $($arg:ident : $ty:ty),* ) -> $ret:ty { $($body:tt)* })*) => {
        $(fn $fn_name<'a>(&'a $self, $($arg: $ty),*) -> BoxFuture<'a, Result<$ret, HostError>> {
            Box::pin(async move { $self.on_host(async move { $($body)* }).await })
        })*
    };
}

macro_rules! host_async {
    ($self:ident; $($fn_name:ident ( $($arg:ident : $ty:ty),* ) -> $ret:ty { $($body:tt)* })*) => {
        $(fn $fn_name<'a>(&'a $self, $($arg: $ty),*) -> BoxFuture<'a, Result<$ret, HostError>> {
            Box::pin(async move { $($body)* })
        })*
    };
}

impl HostRuntime for AppHostRuntime {
    host_storage! {
        session_exists(s: SessionId) -> bool => (s);
        read_events(s: SessionId, a: Option<EventSeq>, l: Option<usize>) -> Vec<Envelope> => (s, a, l);
        session_metadata(s: SessionId) -> Option<SessionSummaryMeta> => (s);
        project_changes(p: ProjectId, t: i64, l: usize, x: Option<SessionId>) -> ProjectChanges => (p, t, l, x);
        find_sessions_with_extension(b: &'a str, k: &'a str) -> Vec<SessionId> => (&b, &k);
        allowed_workspace_roots() -> Vec<PathBuf> => ();
        get_state(b: &'a str, s: &'a str, k: &'a str) -> Option<BundleStateEntry> => (&b, &s, &k);
        put_state(b: &'a str, s: &'a str, k: &'a str, v: Value, ev: Option<u64>) -> BundleStateEntry => (&b, &s, &k, v, ev);
        acquire_claim(r: BundleClaimRequest) -> BundleClaimLease => (r);
        renew_claim(l: &'a BundleClaimLease, t: u64) -> BundleClaimLease => (&l, t);
        read_claim(b: &'a str, k: &'a str) -> Option<BundleClaimLease> => (&b, &k);
        list_claims(b: &'a str) -> Vec<BundleClaimLease> => (&b);
    }

    fn runtime_owner_id(&self) -> Option<OwnerRunId> {
        Some(self.storage.runtime_owner())
    }
    fn drain_cause(&self) -> Option<FinishCause> {
        self.engine().ok()?.drain_cause()
    }
    fn subscribe(&self) -> Result<broadcast::Receiver<Envelope>, HostError> {
        Ok(self.engine()?.bus().subscribe())
    }
    fn get_transient_state(
        &self,
        b: &str,
        s: SessionId,
        k: &str,
    ) -> Result<Option<Value>, HostError> {
        Ok(self.engine()?.get_transient_state(b, s, k))
    }
    fn set_transient_state(
        &self,
        b: &str,
        s: SessionId,
        k: &str,
        v: Option<Value>,
    ) -> Result<(), HostError> {
        self.engine()?.set_transient_state(b, s, k, v);
        Ok(())
    }
    fn subscribe_transient_state(
        &self,
        b: &str,
        s: SessionId,
        k: &str,
    ) -> Result<watch::Receiver<Option<Value>>, HostError> {
        Ok(self.engine()?.subscribe_transient_state(b, s, k))
    }

    host_on! { self;
        read_projection(session: SessionId) -> Arc<Projection> { let _p = self.pin_proj(session); self.storage.read_projection(session).await }
        append_events(session: SessionId, claim: Option<ActorClaim>, events: Vec<Event>) -> Vec<Envelope> {
            let _p = self.pin_proj(session);
            let mut events = events;
            if let Ok(engine) = self.engine() {
                let router = engine.provider_router_for_session(Some(session));
                for event in &mut events { Self::price_side_call(&router, event); }
            }
            let app = self.storage.append_events(session, claim, events).await?;
            self.publish_and_close_archived(&app).await;
            Ok(app)
        }
        append_batch(batch: AppendBatch) -> AppendedBatch {
            let fences: Vec<_> = batch.release.iter().filter_map(lease_fence).collect();
            let mut batch = batch;
            if let Ok(engine) = self.engine() {
                for (sid, event) in &mut batch.events {
                    let router = engine.provider_router_for_session(Some(*sid));
                    Self::price_side_call(&router, event);
                }
            }
            let app = self.storage.append_batch(batch).await?;
            self.publish_and_close_archived(&app.envelopes).await;
            for f in &fences { self.fenced_sidecars.release(f).await; }
            Ok(app)
        }
        release_claim(lease: &'a BundleClaimLease) -> () {
            self.storage.release_claim(lease).await?;
            if let Some(f) = lease_fence(lease) { self.fenced_sidecars.release(&f).await; }
            Ok(())
        }
        run_turn(req: TurnStartRequest, cancel: CancellationToken) -> TurnOutcome { self.run_turn_inner(req, None, None, None, cancel).await }
        run_turn_with_admission(req: TurnStartRequest, adm: Arc<dyn TurnAdmission>, cancel: CancellationToken) -> TurnOutcome { self.run_turn_inner(req, None, Some(adm), None, cancel).await }
        stop_fenced_sidecar(claim: ActorClaim) -> () { self.fenced_sidecars.release_checked(&claim).await.map_err(map_core) }
        spawn_session_and_run(req: TurnSpawnRequest, cancel: CancellationToken) -> TurnOutcome { self.spawn_session_inner(req, None, None, cancel).await }
        spawn_bundle_session_and_run(bundle: &'a str, req: TurnSpawnRequest, started: Option<TurnStarted>, cancel: CancellationToken) -> TurnOutcome { self.spawn_session_inner(req, Some(bundle), started, cancel).await }
        run_bundle_turn(bundle: &'a str, req: TurnStartRequest, adm: Option<Arc<dyn TurnAdmission>>, started: Option<TurnStarted>, cancel: CancellationToken) -> TurnOutcome { self.run_turn_inner(req, Some(bundle), adm, started, cancel).await }
        list_interactions(bundle: &'a str, session: Option<SessionId>) -> Vec<h::PendingInteraction> {
            let Some(queues) = self.interactions.get() else { return Ok(Vec::new()); };
            let all = queues.permissions.list().await.into_iter().filter_map(permission_interaction)
                .chain(queues.questions.list().await.into_iter().map(question_interaction));
            let mut visible = Vec::new();
            let mut scopes = std::collections::HashMap::new();
            for interaction in all {
                let Ok(id) = interaction.session.parse() else { continue; };
                if session.is_some_and(|s| s != id) { continue; }
                let allowed = match scopes.get(&id) { Some(allowed) => *allowed, None => {
                    let allowed = self.interaction_scope(bundle, id).await.is_some();
                    scopes.insert(id, allowed);
                    allowed
                } };
                if allowed { visible.push(interaction); }
            }
            Ok(visible)
        }
        respond_interaction(bundle: &'a str, request: h::RespondInteractionRequest) -> () {
            use h::respond_interaction_request::Reply;
            let queues = self.interactions.get().ok_or_else(|| HostError::Unavailable("pending interactions unavailable".into()))?;
            let not_found = || HostError::NotFound("pending interaction".into());
            let reply = request.reply.ok_or_else(|| bad("missing interaction reply"))?;
            let session = match reply {
                Reply::Permission(_) => queues.permissions.session_for(&request.id).await,
                Reply::Question(_) => queues.questions.session_for(&request.id).await,
            }.ok_or_else(not_found)?;
            self.interaction_scope(bundle, session).await.ok_or_else(not_found)?;
            let taken = match reply {
                Reply::Permission(p) => {
                    let reply = match PermissionDecision::try_from(p.decision) {
                        Ok(PermissionDecision::AllowOnce) => PermissionReply::Once,
                        Ok(PermissionDecision::AllowAlways) => PermissionReply::Always,
                        Ok(PermissionDecision::Reject) => PermissionReply::Reject,
                        _ => return Err(bad("expected once, always or reject")),
                    };
                    let taken = queues.permissions.reply(session, &request.id, reply, p.feedback, queues.control.as_deref()).await
                        .map_err(|e| bad(e.message))?;
                    if taken && matches!(reply, PermissionReply::Always) && queues.control.is_some() {
                        queues.metadata_epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        crate::server::publish_catalog_updated(&queues.catalog_updates, None);
                    }
                    Ok(taken)
                }
                Reply::Question(q) if q.rejected => {
                    if !q.answers.is_empty() { return Err(bad("a rejected question cannot contain answers")); }
                    queues.questions.reject(session, &request.id).await
                }
                Reply::Question(q) => queues.questions.reply(session, &request.id, q.answers.into_iter().map(|a| a.labels).collect()).await,
            }.map_err(|e| bad(e.message))?;
            if !taken { return Err(not_found()); }
            Ok(())
        }
        user_text(session: SessionId, text: String) -> String { self.engine()?.user_text_for(session, text).await.map_err(map_core) }
        complete(req: ModelCallRequest, cancel: CancellationToken) -> ModelCallResponse {
            let (model, mut rx) = open_model_rx(&*self.engine()?, &self.default_agent.model, req, cancel).await?;
            let (mut text, mut reasoning, mut tool_calls, mut finish_reason, mut usage) = (String::new(), String::new(), Vec::new(), FinishReason::Stop, None);
            while let Some(c) = rx.recv().await {
                match c? {
                    ModelStreamChunk::TextDelta(d) => text.push_str(&d),
                    ModelStreamChunk::ReasoningDelta(d) => reasoning.push_str(&d),
                    ModelStreamChunk::ToolCall(t) => tool_calls.push(t),
                    ModelStreamChunk::Usage(u) => usage = Some(u),
                    ModelStreamChunk::Finished(f) => finish_reason = f,
                }
            }
            Ok(ModelCallResponse { model, text, reasoning: (!reasoning.is_empty()).then_some(reasoning), tool_calls, finish_reason, usage })
        }
        stream(req: ModelCallRequest, cancel: CancellationToken) -> ModelRx {
            Ok(open_model_rx(&*self.engine()?, &self.default_agent.model, req, cancel).await?.1)
        }
        model_catalog() -> ModelCatalogSnapshot {
            let p = self.engine()?.provider_snapshot();
            let (cat, router) = (p.catalog(), p.router());
            let models = cat.models().iter().map(|r| ModelCatalogEntry {
                provider_id: r.provider_id.clone(), model_id: r.model_id.clone(),
                servable: router.resolve(&ModelRef::new(format!("{}/{}", r.provider_id, r.model_id))).is_some(),
                reasoning_variants: r.reasoning_variants.clone(),
            }).collect();
            Ok(ModelCatalogSnapshot {
                default_model: self.default_agent.model.clone(),
                providers: cat.providers().iter().map(|s| s.provider_id.clone()).collect(),
                models, categories: self.categories.resolution_candidates().into_iter().collect(),
            })
        }
        get_agent(name: &'a AgentName, session: Option<SessionId>) -> Option<PreparedAgent> {
            let b = match session {
                Some(s) => self.engine()?.bind_session_runtime(s, &self.session_workdir_strict(s).await?).await.map_err(map_core)?,
                None => self.engine()?.bind_root_runtime(&self.default_agent.workdir).await.map_err(map_core)?,
            };
            Ok(b.bundle_catalog().resolve_agent(name.as_str()).cloned())
        }
        bundle_config(bundle_id: &'a str) -> Value {
            let project = if let Some(engine) = self.engine.get().and_then(Weak::upgrade) {
                let wd = &self.default_agent.workdir;
                let scope = engine.catalog_scope_for_directory(Some(wd)).await.map_err(map_core)?;
                engine.validate_scope_trust(wd, scope.roots()).map_err(map_core)?;
                engine.runtime_registry().scope_overlay(&scope.key()).map_or_else(Default::default, |o| o.project_bundle_dirs.clone())
            } else { Default::default() };
            crate::app::bundle_config::BundleConfigResolver::new(self.config_file.clone(), project).read(bundle_id).map_err(|e| bad(format!("{e:#}")))
        }
        resolve_scope_catalog(session: Option<SessionId>, directory: Option<&'a Path>) -> ScopeCatalogSnapshot {
            let engine = self.engine()?;
            let (workdir, binding) = match (session, directory) {
                (Some(s), _) => { let wd = self.session_workdir_strict(s).await?; let b = engine.bind_session_runtime(s, &wd).await.map_err(map_core)?; (wd, b) }
                (None, Some(d)) => (d.to_path_buf(), engine.bind_root_runtime(d).await.map_err(map_core)?),
                (None, None) => (PathBuf::new(), engine.bind_global_runtime().await.map_err(map_core)?),
            };
            let roots = binding.trusted_skill_roots().unwrap_or_default();
            let trusted = crate::engine::catalog_scope::trusted_workdir(&workdir, binding.scope().roots(), roots).then_some(workdir.as_path());
            let project_roots = crate::engine::catalog_scope::inert_catalog_dirs(trusted, roots).into_iter().map(Path::to_path_buf).collect();
            let bundles = binding.bundle_catalog().bundles().iter()
                .filter(|b| !b.agents().is_empty() || !b.extensions().is_empty())
                .map(|b| crate::bundle::without_binary_payloads(b)).collect();
            let base_fp = engine.runtime_semantic_fingerprint_v1(&binding).ok_or_else(|| unavail("runtime semantic fingerprint is unavailable"))?;
            let prov = engine.provider_snapshot();
            let mut h = Sha256::new();
            h.update(base_fp);
            let mut ids: BTreeSet<String> = binding.agent_catalog().spawnable(binding.agent_catalog().default_agent_id()).unwrap_or_default().into_iter().map(|d| d.stable_id.to_string()).collect();
            ids.extend(binding.bundle_catalog().bundles().iter().flat_map(|b| b.agents()).map(|a| a.id.as_str().to_string()));
            for id in &ids {
                if let Some(d) = binding.resolve_agent(id) && d.model_policy.model.is_none() && d.model_policy.category.is_none()
                    && let Some(m) = binding.agent_model_preference(d.stable_id).filter(|m| prov.router().resolve(m).is_some())
                {
                    h.update(d.stable_id.as_bytes()); h.update(b"="); h.update(m.as_str().as_bytes()); h.update(b"\0");
                }
            }
            let runtime_fingerprint = h.finalize().iter().fold(String::with_capacity(64), |mut s, b| { use std::fmt::Write as _; let _ = write!(s, "{b:02x}"); s });
            let diagnostics = engine.catalog_diagnostics(binding.scope()).await;
            Ok(ScopeCatalogSnapshot { workdir, project_roots, bundles, runtime_fingerprint, diagnostics })
        }
        agent_call_options(session: SessionId, agent: &'a AgentName) -> Option<AgentCallOptions> {
            let opt = self.engine()?.agent_call_options(session, agent.as_str()).await.map_err(map_core)?;
            Ok(opt.map(|o| AgentCallOptions { system: o.system, model: o.model, reasoning: o.reasoning.map(|e| e.as_str().into()) }))
        }
        authorize_agent_run(session: SessionId, caller: &'a AgentName, agent: &'a AgentName) -> () {
            let engine = self.engine()?;
            if let Some(m) = self.session_metadata(session).await? && let Some(bound) = m.agent && bound != *caller {
                return Err(denied(format!("caller `{caller}` does not match session `{session}` agent `{bound}`")));
            }
            let wd = self.session_workdir_strict(session).await?;
            let b = match engine.active_turn_binding(session) { Some(p) => p, None => engine.bind_session_runtime(session, &wd).await.map_err(map_core)? };
            self.resolve_member(&engine, &b, &wd, Some(caller), agent, None)?;
            Ok(())
        }
        authorize_permission(action: crate::tool::Action, resource: crate::tool::Resource, tool: Option<&'a str>, read_only: bool) -> () {
            let engine = self.engine()?;
            let fb = if read_only { crate::tool::Mode::Allow } else { crate::tool::Mode::Ask };
            let inv = tool.map(|n| crate::tool::Invocation::tool(n, fb));
            let binding = match &resource { crate::tool::Resource::Path(p) => Some(engine.bind_root_runtime(Path::new(p)).await.map_err(denied)?), _ => None };
            let plane = binding.as_ref().and_then(|b| b.scoped_permission()).unwrap_or_else(|| engine.permission_plane());
            let plane = match &binding { Some(b) => plane.with_permission_workdir(b.workdir().to_path_buf()), None => plane.clone() };
            plane.check_non_interactive(action, &resource, inv.as_ref()).await.map_err(denied)
        }
        invoke_hook(session: Option<SessionId>, point: &'a str, input: Value) -> Option<Value> {
            Ok(self.declared_hook_chain(session, point).await?.invoke_declared_in(session, point, input).await)
        }
    }

    host_async! { self;
        append_extension_event(session: SessionId, bundle: &'a str, kind: &'a str, payload: Value, claim: Option<ActorClaim>) -> Envelope {
            let ev = Event::Extension { session, bundle: bundle.into(), kind: kind.into(), payload };
            self.append_events(session, claim, vec![ev]).await?.pop().ok_or_else(|| HostError::Internal("append_extension_event produced no envelope".into()))
        }
        cancel_turn(session: SessionId, reason: Option<String>, turn_id: Option<String>) -> bool {
            if turn_id.as_ref().is_some_and(|id| id.trim().is_empty()) {
                return Err(bad("turn_id must not be blank"));
            }
            let cause = reason.map_or(FinishCause::UserCancel, |r| serde_json::from_value(Value::String(r)).unwrap_or(FinishCause::Other));
            let engine = self.engine()?;
            Ok(match turn_id.as_deref() {
                Some(id) => engine.cancel_turn_with_id(session, cause, id),
                None => engine.cancel_turn(session, cause),
            })
        }
        turn_status(session: SessionId) -> TurnStatus { Ok(self.engine()?.active_turn_id(session).map_or(TurnStatus::Idle, TurnStatus::Running)) }
        compact_window(_model: &'a ModelRef, _messages: &'a [Message]) -> Option<String> { Ok(None) }
        resolve_model_route(entries: &'a [ModelRouteEntry]) -> ResolvedModelRoute {
            if entries.is_empty() { return Err(bad("explicit model route must declare at least one candidate")); }
            let router = self.engine()?.provider_router();
            let (mut seen, mut candidates, mut selected_index) = (BTreeSet::new(), Vec::with_capacity(entries.len()), None);
            for e in entries {
                let ms = e.model.as_str().trim();
                if ms.is_empty() { return Err(bad("model candidate id must not be empty")); }
                let req = e.reasoning.as_deref().map(|r| ReasoningEffort::parse(r).ok_or_else(|| bad(format!("invalid reasoning effort `{r}`")))).transpose()?;
                let prov = router.resolve(&e.model);
                if let Some(eff) = req && eff != ReasoningEffort::Off
                    && let Some(ref p) = prov && p.capabilities(&e.model).is_some_and(|c| !c.reasoning_request)
                {
                    return Err(bad(format!("model `{}` does not support explicit reasoning effort `{}`", e.model, eff.as_str())));
                }
                let reasoning = req.or_else(|| router.reasoning_default(&e.model)).unwrap_or(ReasoningEffort::Off).as_str().to_string();
                if !seen.insert((ms.to_string(), reasoning.clone())) { return Err(bad(format!("duplicate model route candidate `{ms}` with reasoning `{reasoning}`"))); }
                if selected_index.is_none() && prov.is_some() { selected_index = Some(candidates.len()); }
                candidates.push(ResolvedModelRouteCandidate { model: e.model.clone(), reasoning });
            }
            let selected_index = selected_index.ok_or_else(|| bad("no candidate in explicit model route is currently servable"))?;
            Ok(ResolvedModelRoute { candidates, selected_index })
        }
        publish_extension(session: SessionId, bundle: &'a str, kind: &'a str, payload: Value) -> () {
            let _ = self.append_extension_event(session, bundle, kind, payload, None).await?; Ok(())
        }
        get_bundle(id: &'a str) -> Option<Bundle> {
            let Ok(b) = self.on_host(async move { self.engine()?.bind_root_runtime(&self.default_agent.workdir).await.map_err(map_core) }).await else { return Ok(None); };
            Ok(b.bundle_catalog().bundles().iter().find(|x| x.identity().id == id).map(|b| crate::bundle::without_binary_payloads(b)))
        }
        runtime_context() -> Option<HostRuntimeContext> {
            if self.engine().ok().is_some_and(|e| e.is_pure_context()) { return Ok(None); }
            Ok(self.runtime_context.clone())
        }
        global_config() -> Value {
            if self.engine().ok().is_some_and(|e| e.is_pure_context()) { return Ok(Value::Null); }
            self.on_host(async move {
                let Ok(raw) = tokio::fs::read_to_string(&self.config_file).await else { return Ok(Value::Null); };
                if raw.trim().is_empty() { return Ok(Value::Null); }
                Ok(toml::from_str::<toml::Table>(&raw).ok().and_then(|v| serde_json::to_value(v).ok()).unwrap_or(Value::Null))
            }).await
        }
        has_bundle(bundle_id: &'a str) -> bool { Ok(self.get_bundle(bundle_id).await?.is_some()) }
        invoke_bundle_api(call: BundleApiInvocation) -> BundleApiResult { self.invoke_api_with_offers(call).await.map(|(r, _)| r) }
        has_hook(session: Option<SessionId>, point: &'a str) -> bool { Ok(self.declared_hook_chain(session, point).await?.declares(point)) }
        list_provider_accounts(provider: Option<&'a str>) -> Vec<(String, Vec<ProviderAccountCandidate>)> {
            let auth_file = self.auth_file.clone();
            let models_file = self.models_file.clone();
            let filter = provider.map(str::to_owned);
            self.on_host(async move {
                crate::app::config::merged_provider_accounts(
                    auth_file.as_deref(),
                    models_file.as_deref(),
                    filter.as_deref(),
                )
                .map_err(|e| bad(e.to_string()))
            })
            .await
        }
        set_active_provider_account(provider: &'a str, account_ref: &'a str) -> ProviderAccountCandidate {
            let auth_file = self.auth_file.clone();
            let models_file = self.models_file.clone();
            let provider = provider.to_owned();
            let account_ref = account_ref.to_owned();
            self.on_host(async move {
                crate::app::auth::validate_provider_id(&provider)
                    .map_err(|e| bad(e.to_string()))?;
                if account_ref.trim().starts_with("cfg:") {
                    return Err(bad(
                        "declarative models.toml accounts cannot be set as active in auth.json",
                    ));
                }
                let path = auth_file
                    .clone()
                    .or_else(crate::app::auth::auth_file_path)
                    .ok_or_else(|| unavail(crate::app::auth::MISSING_DATA_DIR))?;
                let store = crate::app::auth::JsonFileCredentialStore::new(path);
                let id = store.activate_by_ref(&provider, &account_ref).map_err(|e| {
                    match e.kind() {
                        std::io::ErrorKind::NotFound => HostError::NotFound(e.to_string()),
                        std::io::ErrorKind::PermissionDenied => {
                            HostError::PermissionDenied(e.to_string())
                        }
                        std::io::ErrorKind::InvalidInput => HostError::InvalidInput(e.to_string()),
                        _ => HostError::Storage(e.to_string()),
                    }
                })?;
                let groups = crate::app::config::merged_provider_accounts(
                    auth_file.as_deref(),
                    models_file.as_deref(),
                    Some(&provider),
                )
                .map_err(|e| HostError::Storage(e.to_string()))?;
                let id_str = id.to_string();
                groups
                    .into_iter()
                    .flat_map(|(_, accs)| accs)
                    .find(|a| a.account_id == id_str)
                    .ok_or_else(|| HostError::NotFound(format!("account {id} not found")))
            })
            .await
        }
        probe_provider_account(provider: &'a str, account_ref: &'a str) -> ProviderAccountProbeResult {
            let auth_file = self.auth_file.clone();
            let models_file = self.models_file.clone();
            let kinds = self
                .provider_kinds
                .get()
                .map(|s| s.load_full())
                .unwrap_or_else(|| Arc::new(crate::app::provider_kinds::ProviderKinds::core()));
            let provider = provider.to_owned();
            let account_ref = account_ref.to_owned();
            self.on_host(async move {
                use crate::provider::{RequestHeader, RequestPurpose};
                let target = crate::app::config::resolve_probe_target(
                    &kinds,
                    auth_file.as_deref(),
                    models_file.as_deref(),
                    &provider,
                    &account_ref,
                )
                .await?;
                crate::app::config::require_endpoint(&kinds, &target.provider_id, &target.kind, &target.base_url).map_err(bad)?;
                let pr = kinds.protocol(&target.kind).cloned().ok_or_else(|| {
                    HostError::Unavailable(format!(
                        "provider kind `{}` is unavailable for probing",
                        target.kind
                    ))
                })?;

                // Route through process provider discovery when backed by a process provider
                // (e.g., Anthropic sends x-api-key + anthropic-version with redirects blocked).
                if let Some(pk) = kinds.process_provider(pr.kind()) {
                    let probe_timeout = std::time::Duration::from_secs(10);
                    let started = std::time::Instant::now();
                    let outcome = tokio::time::timeout(
                        probe_timeout,
                        pk.call_models(
                            &target.provider_id,
                            Some(&target.kind),
                            &target.base_url,
                            target.credential,
                            &target.headers,
                            target.proxy.as_deref(),
                            probe_timeout,
                        ),
                    )
                    .await;
                    let latency_ms = started.elapsed().as_millis() as u64;
                    return Ok(map_process_probe_outcome(outcome, latency_ms));
                }

                // Route through native ABI v3 HostProtocol catalog_request or built-in Protocol
                // catalog auth headers (never hardcode generic Bearer).
                let (probe_url, headers) = if let Some(codec) = kinds.host_codec(pr.kind()) {
                    crate::provider::http::host_codec::probe_request(
                        codec.as_ref(),
                        &target.base_url,
                        target.credential.as_ref(),
                        &target.headers,
                    )
                    .await
                    .map_err(|_| bad("failed to build provider catalog probe request"))?
                } else {
                    let url_str = pr.models_url(&target.base_url).map_err(|_| {
                        bad("provider protocol does not support model-list probing")
                    })?;
                    let probe_url =
                        reqwest::Url::parse(&url_str).map_err(|_| bad("invalid probe URL"))?;
                    let mut headers = reqwest::header::HeaderMap::new();
                    headers.insert(
                        reqwest::header::ACCEPT,
                        reqwest::header::HeaderValue::from_static("application/json"),
                    );
                    let mut ah =
                        pr.auth_headers(target.credential.as_ref(), RequestPurpose::Catalog, None);
                    ah.extend(
                        target
                            .headers
                            .iter()
                            .map(|(k, v)| RequestHeader::new(k.clone(), v.clone(), true)),
                    );
                    crate::provider::http::insert_headers(&mut headers, ah)
                        .map_err(|_| bad("invalid account probe headers"))?;
                    (probe_url, headers)
                };

                let client = crate::provider::apply_proxy(
                    reqwest::Client::builder()
                        .redirect(reqwest::redirect::Policy::none())
                        .connect_timeout(std::time::Duration::from_secs(5))
                        .timeout(std::time::Duration::from_secs(10)),
                    target.proxy.as_deref(),
                )
                .map_err(HostError::Internal)?
                .build()
                .map_err(|e| HostError::Internal(e.to_string()))?;
                let started = std::time::Instant::now();
                match client.get(probe_url).headers(headers).send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        let latency_ms = started.elapsed().as_millis() as u64;
                        let code = u32::from(status.as_u16());
                        let ok = status.is_success();
                        Ok(ProviderAccountProbeResult {
                            ok,
                            http_status: Some(code),
                            latency_ms,
                            error: (!ok).then(|| format!("HTTP {code}")),
                        })
                    }
                    Err(e) => {
                        let latency_ms = started.elapsed().as_millis() as u64;
                        let msg = if e.is_timeout() {
                            "probe timed out".to_owned()
                        } else if e.is_connect() {
                            "connection failed".to_owned()
                        } else {
                            "transport error".to_owned()
                        };
                        Ok(ProviderAccountProbeResult {
                            ok: false,
                            http_status: None,
                            latency_ms,
                            error: Some(msg),
                        })
                    }
                }
            })
            .await
        }
    }
}

#[cfg(unix)]
impl crate::tool_loader::PreparedApi for AppHostRuntime {
    fn invoke<'a>(
        &'a self,
        call: BundleApiInvocation,
    ) -> BoxFuture<'a, Result<crate::tool_loader::PreparedApiReply, HostError>> {
        Box::pin(self.invoke_api_with_offers(call))
    }
}

fn map_process_probe_outcome(
    outcome: Result<
        Result<crate::plugin::messages::ProviderModelsResult, crate::provider::CatalogFailure>,
        tokio::time::error::Elapsed,
    >,
    latency_ms: u64,
) -> ProviderAccountProbeResult {
    use crate::plugin::messages::{ProviderAuthWire, ProviderCatalogErrorKindWire};
    use crate::provider::CatalogFailure;

    match outcome {
        Err(_) | Ok(Err(CatalogFailure::Timeout)) => ProviderAccountProbeResult {
            ok: false,
            http_status: None,
            latency_ms,
            error: Some("probe timed out".to_owned()),
        },
        Ok(Err(CatalogFailure::HttpStatus { status })) => ProviderAccountProbeResult {
            ok: false,
            http_status: Some(u32::from(status)),
            latency_ms,
            error: Some(format!("HTTP {status}")),
        },
        Ok(Err(CatalogFailure::InvalidUrl | CatalogFailure::UnsafeUrl)) => {
            ProviderAccountProbeResult {
                ok: false,
                http_status: None,
                latency_ms,
                error: Some("unsafe probe URL".to_owned()),
            }
        }
        Ok(Err(CatalogFailure::Redirect)) => ProviderAccountProbeResult {
            ok: false,
            http_status: None,
            latency_ms,
            error: Some("redirect blocked".to_owned()),
        },
        Ok(Err(
            CatalogFailure::Transport
            | CatalogFailure::Decode
            | CatalogFailure::Schema
            | CatalogFailure::BodyTooLarge
            | CatalogFailure::PaginationLimit,
        )) => ProviderAccountProbeResult {
            ok: false,
            http_status: None,
            latency_ms,
            error: Some("transport error".to_owned()),
        },
        Ok(Ok(res)) => {
            if let Some(err) = res.error {
                return match err.kind {
                    ProviderCatalogErrorKindWire::HttpStatus => {
                        let status = err.status.unwrap_or(500);
                        ProviderAccountProbeResult {
                            ok: false,
                            http_status: Some(u32::from(status)),
                            latency_ms,
                            error: Some(format!("HTTP {status}")),
                        }
                    }
                    ProviderCatalogErrorKindWire::Timeout => ProviderAccountProbeResult {
                        ok: false,
                        http_status: None,
                        latency_ms,
                        error: Some("probe timed out".to_owned()),
                    },
                    ProviderCatalogErrorKindWire::InvalidUrl => ProviderAccountProbeResult {
                        ok: false,
                        http_status: None,
                        latency_ms,
                        error: Some("unsafe probe URL".to_owned()),
                    },
                    ProviderCatalogErrorKindWire::Transport
                    | ProviderCatalogErrorKindWire::Decode
                    | ProviderCatalogErrorKindWire::Schema => ProviderAccountProbeResult {
                        ok: false,
                        http_status: None,
                        latency_ms,
                        error: Some("transport error".to_owned()),
                    },
                };
            }
            match res.auth {
                ProviderAuthWire::Credentialed | ProviderAuthWire::Unauthenticated => {
                    ProviderAccountProbeResult {
                        ok: true,
                        http_status: Some(200),
                        latency_ms,
                        error: None,
                    }
                }
                ProviderAuthWire::AuthRejected => ProviderAccountProbeResult {
                    ok: false,
                    http_status: Some(401),
                    latency_ms,
                    error: Some("HTTP 401".to_owned()),
                },
                ProviderAuthWire::AuthRequired => ProviderAccountProbeResult {
                    ok: false,
                    http_status: Some(401),
                    latency_ms,
                    error: Some("authentication required".to_owned()),
                },
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::engine::{AgentCatalog, EventBus, RuntimeRegistry};
    use crate::provider::ProviderRouter;
    use crate::provider_test_support::{FakeProvider, FakeStep};
    use crate::tool::{PermissionPlane, PermissionPolicy, ToolRegistry};

    #[tokio::test]
    async fn host_runtime_config_catalog_and_model_handoff() {
        let dir = std::env::temp_dir().join(format!("hya-app-host-runtime-{}", SessionId::new()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let config_file = dir.join("config.toml");
        tokio::fs::write(
            &config_file,
            "schema_version = 3\n[references.docs]\npath = \"./docs\"\n",
        )
        .await
        .unwrap();
        let prepared = crate::bundle::prepare::prepare_package(crate::bundle::BundleSource::new(
            "native",
            vec![
                crate::bundle::SourceFile::new(
                    "bundle.yaml",
                    "kind: Bundle\nschema_version: 2\nidentity: { id: test/native, version: 1.0.0, publisher: test }\nruntime: { kind: native, abi_version: 3, library: native/library.so }\n",
                ),
                crate::bundle::SourceFile::new("native/library.so", vec![0x7f, b'E', b'L', b'F']),
            ],
        ))
        .unwrap();
        let mut expected = prepared.bundles()[0].clone();
        for r in &mut expected.extensions {
            r.binary_base64 = None;
        }
        let store = SessionStore::connect_memory().await.unwrap();
        let router = Arc::new(
            ProviderRouter::new().with(Arc::new(FakeProvider::scripted(vec![FakeStep::Text(
                "handoff".into(),
            )]))),
        );
        let build = |pure: bool| {
            let agent = AgentSpec {
                name: AgentName::new(crate::engine::BARE_AGENT_ID),
                model: ModelRef::new("fake"),
                system_prompt: String::new(),
                workdir: dir.clone(),
                reasoning: None,
            };
            let host = Arc::new(
                AppHostRuntime::new(
                    store.clone(),
                    OwnerRunId::new(),
                    config_file.clone(),
                    Arc::clone(&router),
                    agent,
                    Arc::new(CategoryRegistry::default()),
                )
                .with_runtime_context(HostRuntimeContext {
                    profile: "default".into(),
                    config_file: config_file.clone(),
                    config_dir: dir.clone(),
                    state_dir: dir.join("state"),
                    profile_state_dir: dir.join("state"),
                    process_kind: HostProcessKind::Cli,
                }),
            );
            let cat = crate::bundle::BundleCatalog::from_verified_catalogs(&[&prepared]).unwrap();
            let engine = Arc::new(
                SessionEngine::new(
                    store.clone(),
                    Arc::clone(&router),
                    Arc::new(RuntimeRegistry::from_snapshot(
                        ToolRegistry::default().snapshot(),
                        Arc::new(AgentCatalog::new(Arc::new(cat)).unwrap()),
                    )),
                    PermissionPlane::new(PermissionPolicy::default()).0,
                    EventBus::default(),
                )
                .with_pure_context(pure),
            );
            host.attach_engine(&engine);
            (host, engine)
        };
        let (host, engine) = build(false);
        assert_eq!(
            host.global_config().await.unwrap()["references"]["docs"]["path"],
            "./docs"
        );
        assert_eq!(
            host.get_bundle("test/native").await.unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            host.resolve_scope_catalog(None, Some(&dir))
                .await
                .unwrap()
                .bundles,
            [expected]
        );
        let req = ModelCallRequest {
            model: None,
            system: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            reasoning_effort: None,
            json_schema: None,
            purpose: None,
        };
        assert_eq!(
            host.complete(req.clone(), CancellationToken::new())
                .await
                .unwrap()
                .text,
            "handoff"
        );
        let mut stream = host.stream(req, CancellationToken::new()).await.unwrap();
        while let Some(c) = stream.recv().await {
            c.unwrap();
        }
        assert_eq!(
            engine.stream_governor_metrics().map(|t| t.streams.admitted),
            [0, 2, 0]
        );
        let (pure_host, _pe) = build(true);
        assert_eq!(pure_host.global_config().await.unwrap(), Value::Null);
        assert!(host.runtime_context().await.unwrap().is_some());
        assert!(pure_host.runtime_context().await.unwrap().is_none());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn model_call_rejects_json_schema_and_unknown_reasoning_effort() {
        let dir = std::env::temp_dir().join(format!("hya-model-call-{}", SessionId::new()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let fake = Arc::new(FakeProvider::scripted(vec![FakeStep::Text("ok".into())]));
        let router = Arc::new(ProviderRouter::new().with(fake.clone()));
        let agent = AgentSpec {
            name: AgentName::new(crate::engine::BARE_AGENT_ID),
            model: ModelRef::new("fake"),
            system_prompt: String::new(),
            workdir: dir.clone(),
            reasoning: None,
        };
        let host = Arc::new(AppHostRuntime::new(
            store.clone(),
            OwnerRunId::new(),
            dir.join("config.toml"),
            Arc::clone(&router),
            agent,
            Arc::new(CategoryRegistry::default()),
        ));
        let cat = crate::bundle::BundleCatalog::from_verified_catalogs(&[]).unwrap();
        let engine = Arc::new(SessionEngine::new(
            store.clone(),
            Arc::clone(&router),
            Arc::new(RuntimeRegistry::from_snapshot(
                ToolRegistry::default().snapshot(),
                Arc::new(AgentCatalog::new(Arc::new(cat)).unwrap()),
            )),
            PermissionPlane::new(PermissionPolicy::default()).0,
            EventBus::default(),
        ));
        host.attach_engine(&engine);
        let req = ModelCallRequest {
            model: None,
            system: None,
            messages: Vec::new(),
            tools: Vec::new(),
            temperature: None,
            max_tokens: None,
            reasoning_effort: None,
            json_schema: None,
            purpose: Some(hya_native_v3_wire::domain::UsagePurpose::Title),
        };
        let schema = ModelCallRequest {
            json_schema: Some(serde_json::json!({"type": "object"})),
            ..req.clone()
        };
        let bogus = ModelCallRequest {
            reasoning_effort: Some("bogus".into()),
            ..req.clone()
        };
        for bad in [schema, bogus] {
            let res = host.complete(bad, CancellationToken::new()).await;
            assert!(
                matches!(res, Err(HostError::InvalidInput(_))),
                "{:?}",
                res.map(|r| r.text)
            );
        }
        assert!(fake.requests().is_empty());
        let res = host.complete(req, CancellationToken::new()).await.unwrap();
        assert_eq!(res.text, "ok");
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[tokio::test]
    async fn probe_account_uses_real_provider_protocol_auth_headers_not_generic_bearer() {
        use crate::app::auth::{
            AuthCredential, JsonFileCredentialStore, SaveAccountMode, SaveAccountOptions,
        };
        use crate::provider::{
            CatalogFailure, CompletionRequest, Decoder, Protocol, ProviderError, ProviderKindEntry,
            ReasoningEffort, RequestHeader, RequestPurpose, RouteCredential,
        };
        use http_body_util::Full;
        use hyper::{Response, server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;
        use std::collections::BTreeMap;
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        struct AnthropicLikeProtocol;
        impl Protocol for AnthropicLikeProtocol {
            fn kind(&self) -> &'static str {
                "anthropic-probe-test"
            }
            fn description(&self) -> &'static str {
                "Anthropic-style x-api-key protocol"
            }
            fn models_url(&self, base: &str) -> Result<String, CatalogFailure> {
                Ok(format!("{}/models", base.trim_end_matches('/')))
            }
            fn auth_headers(
                &self,
                cred: Option<&RouteCredential>,
                _purpose: RequestPurpose,
                _model: Option<&str>,
            ) -> Vec<RequestHeader> {
                let mut h = vec![RequestHeader::new("anthropic-version", "2023-06-01", false)];
                if let Some(c) = cred {
                    h.push(RequestHeader::new("x-api-key", c.token(), true));
                }
                h
            }
            fn encode(&self, _: &CompletionRequest) -> Result<Value, ProviderError> {
                Err(ProviderError::Http("unused".into()))
            }
            fn decoder(
                &self,
                _: SessionId,
                _: MessageId,
                _: Option<ReasoningEffort>,
            ) -> Box<dyn Decoder> {
                unreachable!()
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<(
            String,
            Option<String>,
            Option<String>,
            Option<String>,
        )>::new()));
        let seen_srv = seen.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let seen = seen_srv.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                                let seen = seen.clone();
                                async move {
                                    let hdr = |name: &str| {
                                        req.headers()
                                            .get(name)
                                            .and_then(|v| v.to_str().ok())
                                            .map(str::to_owned)
                                    };
                                    seen.lock().unwrap().push((
                                        req.uri().path().to_owned(),
                                        hdr("authorization"),
                                        hdr("x-api-key"),
                                        hdr("anthropic-version"),
                                    ));
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(200)
                                            .body(Full::new(hyper::body::Bytes::from_static(
                                                br#"{"data":[]}"#,
                                            )))
                                            .unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let auth_path = dir.path().join("auth.json");
        let models_path = dir.path().join("models.toml");
        let base_url = format!("http://127.0.0.1:{}/v1", addr.port());
        std::fs::write(
            &models_path,
            format!(
                "schema_version = 1\n[providers.anthropic-custom]\nkind = \"anthropic-probe-test\"\nbase_url = \"{base_url}\"\n"
            ),
        )
        .unwrap();
        JsonFileCredentialStore::new(auth_path.clone())
            .save_account(
                "anthropic-custom",
                &AuthCredential::Api {
                    token: "sk-ant-key-123".into(),
                },
                SaveAccountOptions {
                    mode: SaveAccountMode::InsertNew,
                    label: Some("main".into()),
                    base_url: None,
                    headers: BTreeMap::new(),
                },
            )
            .unwrap();

        let mut kinds = crate::app::provider_kinds::ProviderKinds::core();
        kinds
            .register(
                "test",
                ProviderKindEntry {
                    protocol: Arc::new(AnthropicLikeProtocol),
                    auth_flow: None,
                },
            )
            .unwrap();

        let store = SessionStore::connect_memory().await.unwrap();
        let router = Arc::new(ProviderRouter::new());
        let agent = AgentSpec {
            name: AgentName::new("build"),
            model: ModelRef::new("fake"),
            workdir: dir.path().to_path_buf(),
            system_prompt: String::new(),
            reasoning: None,
        };
        let host = AppHostRuntime::new(
            store,
            OwnerRunId::new(),
            dir.path().join("config.toml"),
            router,
            agent,
            Arc::new(CategoryRegistry::default()),
        )
        .with_account_files(auth_path, models_path)
        .with_provider_kinds(Arc::new(kinds));

        let res = host
            .probe_provider_account("anthropic-custom", "main")
            .await
            .unwrap();
        srv.abort();
        assert!(res.ok, "probe failed: {:?}", res.error);
        assert_eq!(res.http_status, Some(200));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![(
                "/v1/models".into(),
                None, // MUST NOT send Authorization: Bearer
                Some("sk-ant-key-123".into()),
                Some("2023-06-01".into()),
            )]
        );
    }

    #[tokio::test]
    async fn probe_account_process_provider_transport_error_with_auth_required_is_not_http_401() {
        use crate::app::auth::{
            AuthCredential, JsonFileCredentialStore, SaveAccountMode, SaveAccountOptions,
        };
        use crate::app::installed_bundle_refresh::ActiveBundles;
        use crate::app::provider_kinds::load_from_active;
        use crate::bundle::{BundleSource, SourceFile, prepare::prepare_package};
        use std::collections::BTreeMap;

        const PROBE_MOCK_PY: &str = r#"import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocol_version": 1,
            "plugin": {"id": "mock-probe-prov", "version": "0.1.0", "kind": "bun"},
            "tools": [],
            "hooks": [],
            "providers": [{
                "kind": "mock-probe-proc",
                "endpoint": "none",
                "aliases": [],
                "description": "Mock probe error provider",
                "prompt_cache": False,
                "tool_images": False,
                "min_output_tokens": 1,
                "reasoning_replay": "none",
                "reasoning_variant_labels": [],
                "supports_subscription_auth": True
            }]
        }})
    elif method == "shutdown":
        send({"jsonrpc": "2.0", "id": mid, "result": {}})
        break
    elif method == "provider/models":
        mode = (params.get("headers") or {}).get("x-test-mode", "")
        if mode == "transport":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "transport", "message": "claude executable not found"}
            }})
        elif mode == "timeout":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": [],
                "error": {"kind": "timeout", "message": "probe timed out"}
            }})
        elif mode == "http_403":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_rejected",
                "models": [],
                "error": {"kind": "http_status", "status": 403, "message": "forbidden"}
            }})
        elif mode == "auth_required_only":
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "auth_required",
                "models": []
            }})
        else:
            send({"jsonrpc": "2.0", "id": mid, "result": {
                "auth": "credentialed",
                "models": [{"id": "claude-ok"}]
            }})
"#;

        let prepared = prepare_package(BundleSource::new(
            "mock-probe-prov",
            vec![
                SourceFile::new(
                    "bundle.yaml",
                    r#"kind: Bundle
schema_version: 2
identity:
  id: test/provider-probe-err
  version: 0.1.0
  publisher: test
namespace: mock-probe-prov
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
                SourceFile::new("dist/main.py", PROBE_MOCK_PY.as_bytes()),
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
        let kinds = load_from_active(&active).await.unwrap();

        let dir = tempfile::tempdir().unwrap();
        let auth_path = dir.path().join("auth.json");
        let models_path = dir.path().join("models.toml");
        std::fs::write(
            &models_path,
            "schema_version = 1\n[providers.anthropic-proc]\nkind = \"mock-probe-proc\"\nbase_url = \"https://api.anthropic.com/v1\"\n",
        )
        .unwrap();
        let cred_store = JsonFileCredentialStore::new(auth_path.clone());
        for (label, mode) in [
            ("transport", "transport"),
            ("timeout", "timeout"),
            ("forbidden", "http_403"),
            ("unauth", "auth_required_only"),
            ("healthy", "ok"),
        ] {
            cred_store
                .save_account(
                    "anthropic-proc",
                    &AuthCredential::Api {
                        token: format!("sk-ant-{label}"),
                    },
                    SaveAccountOptions {
                        mode: SaveAccountMode::InsertNew,
                        label: Some(label.into()),
                        base_url: None,
                        headers: BTreeMap::from([("x-test-mode".into(), mode.into())]),
                    },
                )
                .unwrap();
        }

        let store = SessionStore::connect_memory().await.unwrap();
        let router = Arc::new(ProviderRouter::new());
        let agent = AgentSpec {
            name: AgentName::new("build"),
            model: ModelRef::new("fake"),
            workdir: dir.path().to_path_buf(),
            system_prompt: String::new(),
            reasoning: None,
        };
        let host = AppHostRuntime::new(
            store,
            OwnerRunId::new(),
            dir.path().join("config.toml"),
            router,
            agent,
            Arc::new(CategoryRegistry::default()),
        )
        .with_account_files(auth_path, models_path.clone())
        .with_provider_kinds(kinds);

        // Transport failure alongside auth_required MUST NOT report HTTP 401.
        let transport = host
            .probe_provider_account("anthropic-proc", "transport")
            .await
            .unwrap();
        assert!(!transport.ok);
        assert_eq!(transport.http_status, None);
        assert_eq!(transport.error.as_deref(), Some("transport error"));

        // Timeout alongside auth_required MUST NOT report HTTP 401.
        let timed_out = host
            .probe_provider_account("anthropic-proc", "timeout")
            .await
            .unwrap();
        assert!(!timed_out.ok);
        assert_eq!(timed_out.http_status, None);
        assert_eq!(timed_out.error.as_deref(), Some("probe timed out"));

        // HTTP 403 alongside auth_rejected MUST preserve exact HTTP 403 status.
        let forbidden = host
            .probe_provider_account("anthropic-proc", "forbidden")
            .await
            .unwrap();
        assert!(!forbidden.ok);
        assert_eq!(forbidden.http_status, Some(403));
        assert_eq!(forbidden.error.as_deref(), Some("HTTP 403"));

        // Pure auth_required with no overriding local error still maps to HTTP 401.
        let unauth = host
            .probe_provider_account("anthropic-proc", "unauth")
            .await
            .unwrap();
        assert!(!unauth.ok);
        assert_eq!(unauth.http_status, Some(401));
        assert_eq!(unauth.error.as_deref(), Some("authentication required"));

        // A process provider that needs no endpoint still probes its account.
        std::fs::write(
            &models_path,
            "schema_version = 1\n[providers.anthropic-proc]\nkind = 'mock-probe-proc'\n",
        )
        .unwrap();
        let healthy = host
            .probe_provider_account("anthropic-proc", "healthy")
            .await
            .unwrap();
        assert!(healthy.ok);
        assert_eq!(healthy.http_status, Some(200));
        assert_eq!(healthy.error, None);
    }
}
