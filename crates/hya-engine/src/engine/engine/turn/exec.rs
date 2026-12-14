use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::ops::Deref;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt as _};
use hya_native_v3_wire::domain::event::FileStamp;
use hya_native_v3_wire::domain::permission::{
    PermissionAttribution, PermissionBatch, PermissionGrantRef, PermissionGroup,
    PermissionOrdinalRun, PermissionOutcome as AuditOutcome, PermissionSource, ToolAuthorization,
};
use hya_native_v3_wire::domain::{
    ActorClaim, Event, MessageId, SessionId, ToolCallId, ToolName, ToolPartState, ToolSchema,
};
use serde_json::Value;
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedSemaphorePermit};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::super::permissions::{LiveParentRoots, ToolPermission};
use super::super::roots::SessionWorkspace;
use super::super::tool_completion::{StagedEventsGuard, ToolHookContext, lock};
use super::super::tool_error::{tool_error_message_value, tool_error_value};
use super::super::{AgentSpec, SessionEngine};
use super::messages::hidden_behind;
use crate::core_kernel::CoreError;
use crate::core_kernel::kernel::file_snapshot::{BatchBlobBudget, FileCapture, observation};
use crate::core_kernel::kernel::tools::blocking_mutation::track;
use crate::core_kernel::kernel::tools::process_group::with_shell_job_context;
use crate::core_kernel::kernel::{ToolCall, ToolFileCheckpoint, WorkspaceWatches};
use crate::core_kernel::output_cap::{cap_tool_output_spilling, cap_tool_output_with_policy};
use crate::engine::TurnBinding;
use crate::engine::hooks::{
    HookChain, HookPoint, ToolVisibilityOutcome, TurnHookGrants, activation_hook_for,
};
use crate::engine::runtime_registry::CompiledResourceView;
use crate::engine::store_bridge::{SessionStoreExt as _, ToolResultBatch};
use crate::tool::effects::{
    Candidate, EffectClass, EffectQuery, Exclusivity, ReportedEffects, ResourceKey,
    ToolCallEffects, WriteTracking,
};
use crate::tool::permission_batch::{
    ApprovalGroupKey, BatchInvocation, CallApproval, CallConsent, GrantId, GroupedAsk,
    ParkedApproval,
};
use crate::tool::{
    Action, AgentDef, Invocation, NestedToolPlane, Notices, PermissionError, PermissionPlane,
    PermissionToolCall, ProjectScope, ResolvedTool, Resource, ToolCtx, ToolError, ToolOperation,
    ToolResultPolicy, deadline, path as tpath, project_scope, tool_host as th,
};

#[derive(Clone)]
pub(crate) struct TurnContext {
    pub(crate) engine: SessionEngine,
    pub(crate) session: SessionId,
    pub(crate) message: MessageId,
    pub(crate) binding: TurnBinding,
    pub(crate) resources: Arc<CompiledResourceView>,
    pub(crate) agents: Arc<[AgentDef]>,
    pub(crate) agent: AgentSpec,
    pub(crate) external_dirs: Arc<[PathBuf]>,
    pub(crate) workspace: SessionWorkspace,
    pub(crate) actor_claim: Option<ActorClaim>,
    pub(crate) guidance: Option<Arc<str>>,
    pub(crate) cancel: CancellationToken,
    pub(crate) depth: u32,
}

impl TurnContext {
    pub(crate) fn wd(&self) -> &Path {
        self.binding.workdir()
    }

    pub(crate) fn claim(&self) -> Option<&ActorClaim> {
        self.actor_claim.as_ref()
    }

    pub(crate) async fn validate(&self) -> Result<(), CoreError> {
        self.engine.validate_actor_claim(self.claim()).await
    }

    pub(crate) async fn emit_batch(&self, evs: Vec<Event>) -> Result<(), CoreError> {
        self.engine
            .emit_batch_for_actor(self.claim(), self.session, evs)
            .await
    }

    pub(crate) async fn commit_durable(&self, evs: Vec<Event>) -> Result<(), CoreError> {
        let envs = self
            .engine
            .store
            .commit_durable(self.claim(), self.session, evs)
            .await?;
        self.engine.emit_committed(envs).await;
        Ok(())
    }

    pub(crate) async fn perm(
        &self,
        act: Option<&Arc<HookChain>>,
    ) -> Result<ToolPermission, CoreError> {
        self.engine
            .tool_call_permission(
                &self.binding,
                self.session,
                &self.agent.name,
                &self.external_dirs,
                &self.workspace,
                act,
            )
            .await
    }

    pub(crate) fn hook_ctx<'b>(
        &self,
        call: ToolCallId,
        tool: &'b str,
        effect: Option<EffectClass>,
    ) -> ToolHookContext<'b> {
        ToolHookContext {
            session: self.session,
            message: self.message,
            call,
            tool,
            effect,
        }
    }

    pub(crate) fn effects(
        &self,
        r: &ResolvedTool,
        input: &Value,
        rep: Option<&ReportedEffects>,
    ) -> ToolCallEffects {
        call_effects(&self.binding, r, input, rep)
    }
}

struct OwnedArtifact {
    path: PathBuf,
    output_path: String,
    remove_parent: bool,
    #[cfg(unix)]
    dev_ino: (u64, u64),
}

struct BashArtifactGuard {
    bash: bool,
    artifact: Option<OwnedArtifact>,
}

impl BashArtifactGuard {
    async fn capture(tool: &str, output: Option<&Value>, wd: &Path) -> Self {
        let bash = matches!(tool, "bash" | "shell");
        let out = output.filter(|_| bash);
        let output_path = out
            .and_then(|o| o["metadata"]["outputPath"].as_str())
            .map(str::to_owned);
        let artifact = match output_path {
            Some(path) => {
                let wd = wd.to_path_buf();
                tokio::task::spawn_blocking(move || validate_artifact_path(path, &wd))
                    .await
                    .ok()
                    .flatten()
            }
            None => None,
        };
        Self { bash, artifact }
    }

    fn retained_by(&self, o: &Value) -> bool {
        self.artifact
            .as_ref()
            .is_some_and(|a| o["metadata"]["outputPath"].as_str() == Some(a.output_path.as_str()))
    }

    fn remove_unowned_path(&self, o: &mut Value) {
        if self.bash
            && !self.retained_by(o)
            && let Some(Value::Object(m)) = o.get_mut("metadata")
        {
            m.remove("outputPath");
        }
    }

    async fn discard(&mut self) -> Result<(), CoreError> {
        let Some(a) = self.artifact.take() else {
            return Ok(());
        };
        let res = tokio::task::spawn_blocking(move || remove_artifact(&a))
            .await
            .map_err(|e| ToolError::Other(format!("artifact cleanup task failed: {e}")))?;
        match res {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(ToolError::Io(e).into()),
        }
    }

    fn disarm(&mut self) {
        self.artifact = None;
    }
}

impl Drop for BashArtifactGuard {
    fn drop(&mut self) {
        if let Some(a) = self.artifact.take() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    let _ = remove_artifact(&a);
                });
            } else {
                let _ = remove_artifact(&a);
            }
        }
    }
}

fn validate_artifact_path(output_path: String, wd: &Path) -> Option<OwnedArtifact> {
    let p = Path::new(&output_path);
    let (name, parent) = (
        p.is_absolute().then(|| p.file_name()?.to_str())??,
        p.parent()?,
    );
    let meta = std::fs::symlink_metadata(p).ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    #[cfg(unix)]
    if meta.nlink() != 1 {
        return None;
    }
    let is_tmp = name == "output"
        && parent
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("hya-bash-"));
    let remove_parent = if is_tmp {
        let pm = std::fs::symlink_metadata(parent).ok()?;
        #[cfg(unix)]
        let mode_ok = pm.mode() & 0o077 == 0;
        #[cfg(not(unix))]
        let mode_ok = true;
        if !pm.file_type().is_dir()
            || !mode_ok
            || std::fs::canonicalize(parent.parent()?).ok()?
                != std::fs::canonicalize(std::env::temp_dir()).ok()?
        {
            return None;
        }
        true
    } else if name.starts_with("tool_") && name.ends_with(".txt") {
        #[cfg(unix)]
        let mode_ok = meta.mode() & 0o077 == 0;
        #[cfg(not(unix))]
        let mode_ok = true;
        if !mode_ok
            || std::fs::canonicalize(parent).ok()?
                != std::fs::canonicalize(wd.join(".hya/tool-output")).ok()?
        {
            return None;
        }
        false
    } else {
        return None;
    };
    Some(OwnedArtifact {
        path: p.to_path_buf(),
        output_path,
        remove_parent,
        #[cfg(unix)]
        dev_ino: (meta.dev(), meta.ino()),
    })
}

fn remove_artifact(a: &OwnedArtifact) -> io::Result<()> {
    let meta = std::fs::symlink_metadata(&a.path)?;
    if !meta.file_type().is_file() {
        return Err(io::Error::other(
            "Bash output artifact is no longer a regular file",
        ));
    }
    #[cfg(unix)]
    if (meta.dev(), meta.ino()) != a.dev_ino {
        return Err(io::Error::other(
            "Bash output artifact identity changed before cleanup",
        ));
    }
    std::fs::remove_file(&a.path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("remove unpublished Bash output artifact: {e}"),
        )
    })?;
    if a.remove_parent
        && let Some(p) = a.path.parent()
    {
        let _ = std::fs::remove_dir(p);
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct AuditDecision {
    generation: u64,
    outcome: AuditOutcome,
    source: PermissionSource,
    rules: Vec<String>,
    groups: Vec<String>,
    grants: Vec<PermissionGrantRef>,
}

impl AuditDecision {
    fn new(
        generation: u64,
        approval: Option<&CallApproval>,
        perm: Option<&ToolPermission>,
        outcome: AuditOutcome,
    ) -> Self {
        let mut rules: Vec<_> = approval
            .into_iter()
            .flat_map(CallApproval::rule_ids)
            .map(|(t, s)| format!("{t}:{s}"))
            .collect();
        rules.sort_unstable();
        rules.dedup();
        let grants = match (approval, perm) {
            (Some(a), Some(p)) => p.grant_audit_refs(a.grants()),
            _ => Vec::new(),
        };
        let source = if !grants.is_empty() {
            PermissionSource::User
        } else if !rules.is_empty() {
            PermissionSource::Rule
        } else {
            PermissionSource::Mode
        };
        Self {
            generation,
            outcome,
            source,
            rules,
            groups: Vec::new(),
            grants,
        }
    }

    fn authorization(&self) -> ToolAuthorization {
        ToolAuthorization {
            snapshot_generation: self.generation,
            outcome: self.outcome,
            source: self.source,
            rule_ids: self.rules.clone(),
            grants: self.grants.clone(),
        }
    }
}

fn empty_batch(
    generation: u64,
    step: u32,
    first_call: ToolCallId,
    groups: Vec<PermissionGroup>,
    settled: bool,
    closes_step: bool,
) -> PermissionBatch {
    PermissionBatch {
        snapshot_generation: generation,
        step,
        first_call,
        settled,
        closes_step,
        allowed_count: 0,
        denied_count: 0,
        pending_count: 0,
        denied_calls: Vec::new(),
        attribution: Vec::new(),
        groups,
        closed_groups: Vec::new(),
    }
}

struct BatchAudit {
    order: Vec<ToolCallId>,
    initial: HashMap<ToolCallId, AuditDecision>,
    actual: HashMap<ToolCallId, AuditDecision>,
    groups: HashMap<ApprovalGroupKey, String>,
}

impl BatchAudit {
    fn for_order(order: Vec<ToolCallId>) -> Self {
        Self {
            order,
            initial: HashMap::new(),
            actual: HashMap::new(),
            groups: HashMap::new(),
        }
    }

    fn new_groups(&mut self, asks: &[GroupedAsk]) -> Vec<PermissionGroup> {
        let mut out = Vec::new();
        for ask in asks {
            self.groups.entry(ask.key.clone()).or_insert_with(|| {
                let key = ask.key.id();
                out.push(PermissionGroup {
                    key: key.clone(),
                    pattern: ask.key.pattern.clone(),
                });
                key
            });
        }
        out
    }

    fn event(
        &self,
        tc: &TurnContext,
        step: u32,
        generation: u64,
        groups: Vec<PermissionGroup>,
        settled: bool,
        closes_step: bool,
    ) -> Event {
        let mut batch = empty_batch(
            generation,
            step,
            self.order[0],
            groups,
            settled,
            closes_step,
        );
        if settled {
            batch.closed_groups.extend(self.groups.values().cloned());
            batch.closed_groups.sort_unstable();
        }
        let mut by_auth = HashMap::new();
        for (ord, id) in self.order.iter().enumerate() {
            let init = self.initial.get(id);
            let Some(dec) = (if settled {
                self.actual.get(id).filter(|a| init != Some(*a))
            } else {
                init
            }) else {
                continue;
            };
            match dec.outcome {
                AuditOutcome::Allowed => batch.allowed_count += 1,
                AuditOutcome::Denied => batch.denied_count += 1,
                AuditOutcome::Pending => batch.pending_count += 1,
            }
            let next = batch.attribution.len();
            let idx = *by_auth.entry(dec).or_insert(next);
            if idx == next {
                batch.attribution.push(PermissionAttribution {
                    start: ord,
                    count: 1,
                    stride: None,
                    additional_runs: Vec::new(),
                    bitset_b64: None,
                    outcome: dec.outcome,
                    groups: dec.groups.clone(),
                    rule_ids: dec.rules.clone(),
                    grants: dec.grants.clone(),
                    source: Some(dec.source),
                    generation: (dec.generation != generation).then_some(dec.generation),
                });
            } else {
                let a = &mut batch.attribution[idx];
                match a.additional_runs.last_mut() {
                    Some(r) if r.start + r.count == ord => r.count += 1,
                    None if a.start + a.count == ord => a.count += 1,
                    _ => a.additional_runs.push(PermissionOrdinalRun {
                        start: ord,
                        count: 1,
                        stride: 1,
                    }),
                }
            }
        }
        batch.denied_calls.extend(
            batch
                .attribution
                .iter()
                .filter(|r| {
                    r.outcome == AuditOutcome::Denied
                        && r.count == 1
                        && r.additional_runs.is_empty()
                })
                .map(|r| self.order[r.start]),
        );
        Event::PermissionBatchDecided {
            session: tc.session,
            message: tc.message,
            batch: Box::new(batch),
        }
    }

    fn changed(&self) -> bool {
        !self.groups.is_empty()
            || self
                .actual
                .iter()
                .any(|(id, a)| self.initial.get(id) != Some(a))
    }
}

#[derive(Clone, Copy)]
pub(super) struct GateCtx<'a> {
    pub(super) tc: &'a Arc<TurnContext>,
    pub(super) parent_session: Option<SessionId>,
    pub(super) offered: &'a [ToolSchema],
    pub(super) own_call: bool,
}

impl Deref for GateCtx<'_> {
    type Target = TurnContext;
    fn deref(&self) -> &TurnContext {
        self.tc
    }
}

#[derive(Default)]
pub(super) struct ToolState {
    pub(super) done: bool,
    pub(super) overloaded: bool,
    pub(super) shell_jobs: TaskTracker,
    pub(super) defer_notices: bool,
    pub(super) last_outcome: (bool, Option<String>),
    hook_grants: TurnHookGrants,
    step_lifetime: Option<super::super::scoped_grants::GrantLifetime>,
    step_number: u32,
    mixed_audit: Option<BatchAudit>,
}

pub(super) struct TurnToolGate<'a> {
    pub(super) ctx: GateCtx<'a>,
    pub(super) state: &'a mut ToolState,
}

#[derive(Clone)]
struct PathFence {
    fs_gen: u64,
    revs: Vec<(PathBuf, Option<(u64, u64)>)>,
}

impl PathFence {
    fn new(dec: &CallApproval, wd: &Path, w: &WorkspaceWatches, fs_gen: u64) -> Self {
        let revs = dec
            .watched_paths(wd)
            .map(|p| (p.clone(), w.path_revision(&p)))
            .collect();
        Self { fs_gen, revs }
    }

    fn current(&self, w: &WorkspaceWatches, fs_gen: u64) -> bool {
        self.revs.is_empty()
            || (self.fs_gen == fs_gen && self.revs.iter().all(|(p, r)| w.path_revision(p) == *r))
    }
}

#[derive(Default)]
struct StepEnv {
    permission: Option<ToolPermission>,
    generation: u64,
    fs_gen: AtomicU64,
    act_hooks: Option<Arc<HookChain>>,
    tool_hooks: Option<Arc<HookChain>>,
}

struct PreparedCall {
    input: Value,
    tool: Result<(ResolvedTool, Invocation), ToolError>,
    effects: Option<ToolCallEffects>,
    reported: Option<Arc<ReportedEffects>>,
    approval: Option<(u64, CallApproval, PathFence)>,
}

struct DeferredApproval {
    asks: Vec<GroupedAsk>,
    wait: ParkedApproval,
    consent: CallConsent,
    generation: u64,
}

struct Slot {
    call: ToolCall,
    prepared: Result<PreparedCall, String>,
    consent: Option<Result<CallConsent, PermissionError>>,
}

impl Slot {
    fn effects(&self) -> Option<&ToolCallEffects> {
        self.prepared.as_ref().ok()?.effects.as_ref()
    }
}

struct RunningFootprint {
    original: Option<ToolCallEffects>,
    current: Option<ToolCallEffects>,
    input: Option<(ResolvedTool, Value, Option<Arc<ReportedEffects>>)>,
}

enum Progress<'a> {
    Done(DoneCall<'a>),
    Parked(Box<(ToolCall, PreparedCall, DeferredApproval)>),
}

enum DoneCall<'a> {
    Blocked(ToolCall, String),
    Ran(Box<RanCall<'a>>),
}

struct RanCall<'a> {
    call: ToolCall,
    result: Result<Value, ToolError>,
    policy: ToolResultPolicy,
    notices: Notices,
    ends_turn: bool,
    overloaded: bool,
    act_hooks: Option<Arc<HookChain>>,
    after_hooks: Option<Arc<HookChain>>,
    input_for_after: Option<Value>,
    effect: Option<EffectClass>,
    par_rep: Option<Result<Value, ToolError>>,
    capture: FileCapture,
    artifact: BashArtifactGuard,
    staged: StagedEventsGuard<'a>,
    stamps: BTreeMap<String, FileStamp>,
    time_ms: u64,
    actual: Option<AuditDecision>,
}

struct AuthGrant {
    plane: PermissionPlane,
    gen_id: u64,
    paths: Option<PathFence>,
    grants: Vec<GrantId>,
    parent_roots: Option<LiveParentRoots>,
}

fn batch_inv<'a>(
    call: ToolCallId,
    r: &'a ResolvedTool,
    inv: &'a Invocation,
    own: bool,
    input: &'a Value,
) -> BatchInvocation<'a> {
    BatchInvocation {
        call,
        invocation: inv,
        tool: r.tool.name(),
        permission: r.permission,
        own_call: own,
        input: Some(input),
    }
}

impl StepEnv {
    fn perm(&self) -> &ToolPermission {
        self.permission
            .as_ref()
            .unwrap_or_else(|| unreachable!("resolved call has a permission view"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn authorize(
        &self,
        ctx: GateCtx<'_>,
        call_id: ToolCallId,
        resolved: &ResolvedTool,
        inv: &Invocation,
        input: &Value,
        prepared: &mut Option<(u64, CallApproval, PathFence)>,
        consent: &mut CallConsent,
        deferred: &mut Option<DeferredApproval>,
        audit: &mut Option<AuditDecision>,
    ) -> Result<AuthGrant, ToolError> {
        let call = batch_inv(call_id, resolved, inv, ctx.own_call, input);
        let tool_call = Arc::new(PermissionToolCall {
            call_id,
            tool: resolved.tool.name().into(),
            input: input.clone(),
        });
        let (perm, wd, w) = (self.perm(), ctx.wd(), &ctx.engine.workspace_watches);
        let run = async {
            loop {
                let (gen_id, plane, snap) = perm.step_view();
                let mut plane = plane.for_tool_call(ctx.message, tool_call.clone());
                if call.own_call {
                    plane = plane.approving_own_call();
                }
                let fs_gen = self.fs_gen.load(Ordering::Relaxed);
                let cached = match prepared.as_ref() {
                    Some(r) if gen_id == r.0 && r.2.current(w, fs_gen) => r,
                    _ => {
                        let dec = snap
                            .decide_step(std::slice::from_ref(&call), wd)
                            .into_iter()
                            .next()
                            .unwrap_or_else(|| unreachable!("one decision"))
                            .1;
                        prepared.insert((gen_id, dec.clone(), PathFence::new(&dec, wd, w, fs_gen)))
                    }
                };
                let (mut dec, paths) = (cached.1.clone(), cached.2.clone());
                let parent_roots = perm.live_parent_roots().await;
                perm.apply_grants(call.call, &mut dec, parent_roots.as_ref());
                let mut ev =
                    AuditDecision::new(gen_id, Some(&dec), Some(perm), AuditOutcome::Denied);
                if !consent.is_empty() && ev.grants.is_empty() {
                    ev.source = PermissionSource::User;
                }
                *audit = Some(ev);
                let mut grants: Vec<_> = dec.grants().collect();
                grants.sort_unstable_by_key(|id| id.0);
                grants.dedup();
                if !call.own_call {
                    let (asks, wait, accepted) = dec
                        .park_with_consent(&plane, std::mem::take(consent))
                        .await?;
                    if !wait.is_empty() {
                        *deferred = Some(DeferredApproval {
                            asks,
                            wait,
                            consent: accepted,
                            generation: gen_id,
                        });
                        return Err(ToolError::Cancelled);
                    }
                    *consent = accepted;
                }
                let model = plane.invocation_model();
                if let Some(plane) = perm
                    .approve_step_call(
                        &mut dec,
                        plane,
                        call.invocation,
                        model,
                        gen_id,
                        consent,
                        !call.own_call,
                    )
                    .await?
                    && perm.generation() == gen_id
                {
                    if let Some(e) = audit {
                        e.outcome = AuditOutcome::Allowed;
                    }
                    return Ok(AuthGrant {
                        plane,
                        gen_id,
                        paths: Some(paths),
                        grants,
                        parent_roots,
                    });
                }
            }
        };
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(ToolError::Cancelled),
            r = run => r,
        }
    }
}

struct CommitAcc {
    results: Vec<ToolResultBatch>,
    artifacts: Vec<Box<dyn FnOnce() + Send>>,
    callbacks: Vec<Box<dyn FnOnce() + Send>>,
    has_staged: bool,
    budget: BatchBlobBudget,
    cp_file: Option<ToolFileCheckpoint>,
    outcome: (bool, Option<String>),
    failure: Option<CoreError>,
}

impl CommitAcc {
    fn new(cap: usize) -> Self {
        Self {
            results: Vec::with_capacity(cap),
            artifacts: Vec::new(),
            callbacks: Vec::new(),
            has_staged: false,
            budget: BatchBlobBudget::default(),
            cp_file: None,
            outcome: (false, None),
            failure: None,
        }
    }

    async fn publish(
        &mut self,
        tc: &TurnContext,
        comp: OwnedMutexGuard<()>,
    ) -> Result<(), CoreError> {
        tc.engine
            .publish_tool_results(
                tc.claim(),
                tc.session,
                std::mem::take(&mut self.results),
                std::mem::take(&mut self.artifacts),
                std::mem::take(&mut self.callbacks),
                comp,
            )
            .await?;
        (self.has_staged, self.budget, self.cp_file) = (false, BatchBlobBudget::default(), None);
        Ok(())
    }
}

impl TurnToolGate<'_> {
    pub(super) fn begin_step(&mut self, step: u32, mixed_order: Option<Vec<ToolCallId>>) {
        self.state.step_number = step;
        self.state.mixed_audit = mixed_order.map(BatchAudit::for_order);
        self.state.step_lifetime = Some(
            self.ctx
                .engine
                .session_permissions
                .grants
                .begin_step(self.ctx.session),
        );
    }

    pub(super) async fn end_step(&mut self) -> Result<(), CoreError> {
        let cp = self
            .ctx
            .engine
            .flush_permission_budget(self.ctx.session, self.ctx.claim())
            .await;
        self.state.step_lifetime = None;
        cp
    }

    async fn prepare(
        &self,
        calls: &[ToolCall],
        events: &mut Vec<Event>,
    ) -> Result<(StepEnv, HashMap<ToolCallId, Result<PreparedCall, String>>), CoreError> {
        let ctx = self.ctx;
        ctx.validate().await?;
        let act_hooks = activation_hook_for(ctx.session);
        let tool_hooks = ctx.engine.active_hook_dispatcher(ctx.session);
        let inputs = if let Some(hooks) = tool_hooks
            .as_ref()
            .filter(|h| h.handles(HookPoint::ToolExecuteBefore))
        {
            let (mut out, mut wave) = (Vec::with_capacity(calls.len()), Vec::new());
            let cap = ctx
                .engine
                .stream_governor
                .step_tool_capacity(ctx.depth, false);
            for c in calls {
                let ef = hooks
                    .needs_before_effects(&c.name, calls.len() > 1)
                    .then(|| {
                        ctx.resources
                            .resolve_tool(&c.name)
                            .map(|t| ctx.effects(&t, &c.input, None))
                    })
                    .flatten();
                if wave.len() == cap
                    || wave
                        .iter()
                        .any(|(_, p): &(&ToolCall, Option<ToolCallEffects>)| {
                            ToolCallEffects::waits_for_earlier(p.as_ref(), ef.as_ref())
                        })
                {
                    out.extend(self.intercept_wave(hooks, &act_hooks, &wave).await?);
                    wave.clear();
                }
                wave.push((c, ef));
            }
            out.extend(self.intercept_wave(hooks, &act_hooks, &wave).await?);
            out
        } else {
            if ctx.cancel.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            calls.iter().map(|c| (c, Ok(c.input.clone()))).collect()
        };
        events.extend(inputs.iter().filter_map(|(c, i)| {
            let input = i.as_ref().ok()?;
            (!ctx.own_call && *input != c.input).then(|| Event::ToolPartUpdated {
                session: ctx.session,
                message: ctx.message,
                part: c.part,
                state: ToolPartState::Running {
                    input: input.clone(),
                },
            })
        }));
        let mut prepared = HashMap::with_capacity(calls.len());
        for (c, inp) in inputs {
            prepared.insert(
                c.call,
                inp.map(|input| {
                    let tool = self.resolve_tool(c, &input);
                    let effects = tool
                        .as_ref()
                        .ok()
                        .map(|(r, _)| ctx.effects(r, &input, None));
                    PreparedCall {
                        input,
                        tool,
                        effects,
                        reported: None,
                        approval: None,
                    }
                }),
            );
        }
        let mut queries =
            BTreeMap::<usize, (Arc<dyn EffectQuery>, Vec<(ToolCallId, Candidate<'_>)>)>::new();
        for c in calls {
            if let Ok(p) = &prepared[&c.call]
                && let Ok((r, _)) = &p.tool
                && let Some(q) = &r.effect_query
            {
                let raw = (p.input == c.input)
                    .then_some(c.raw_input.as_deref())
                    .flatten();
                queries
                    .entry(Arc::as_ptr(q).cast::<()>() as usize)
                    .or_insert_with(|| (q.clone(), Vec::new()))
                    .1
                    .push((
                        c.call,
                        Candidate {
                            input: &p.input,
                            raw,
                        },
                    ));
            }
        }
        let wd = ctx.wd();
        let reported = tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => return Err(CoreError::Cancelled),
            r = futures::future::join_all(queries.into_values().map(|(q, g)| async move {
                let (ids, cands): (Vec<_>, Vec<_>) = g.into_iter().unzip();
                (ids, q.query(wd, &cands).await)
            })) => r,
        };
        for (ids, res) in reported {
            match res {
                Ok(efs) => {
                    for (id, ef) in ids.into_iter().zip(efs) {
                        if let Some(Ok(p)) = prepared.get_mut(&id)
                            && let Ok((r, _)) = &p.tool
                        {
                            p.effects = Some(ctx.effects(r, &p.input, Some(&ef)));
                            p.reported = Some(Arc::new(ef));
                        }
                    }
                }
                Err(e) => {
                    let msg = format!("v3 tool effects query: {e}");
                    for id in ids {
                        if let Some(slot) = prepared.get_mut(&id) {
                            *slot = Err(msg.clone());
                        }
                    }
                }
            }
        }
        let batch: Vec<_> = calls
            .iter()
            .filter_map(|c| {
                let p = prepared[&c.call].as_ref().ok()?;
                let (r, inv) = p.tool.as_ref().ok()?;
                Some(batch_inv(c.call, r, inv, ctx.own_call, &p.input))
            })
            .collect();
        let mut env = StepEnv {
            act_hooks,
            tool_hooks,
            ..StepEnv::default()
        };
        if !batch.is_empty() {
            let perm = ctx.perm(env.act_hooks.as_ref()).await?;
            let (gen_id, _, snap) = perm.step_view();
            for (call, appr) in snap.decide_step(&batch, wd) {
                if let Some(Ok(p)) = prepared.get_mut(&call) {
                    let pf = PathFence::new(&appr, wd, &ctx.engine.workspace_watches, 0);
                    p.approval = Some((gen_id, appr, pf));
                }
            }
            (env.permission, env.generation) = (Some(perm), gen_id);
        }
        Ok((env, prepared))
    }

    async fn intercept_wave<'a>(
        &self,
        hooks: &HookChain,
        act: &Option<Arc<HookChain>>,
        wave: &[(&'a ToolCall, Option<ToolCallEffects>)],
    ) -> Result<Vec<(&'a ToolCall, Result<Value, String>)>, CoreError> {
        let wd = self.ctx.wd();
        let futs = futures::future::join_all(wave.iter().map(|(c, ef)| async move {
            let hc = self
                .ctx
                .hook_ctx(c.call, &c.name, ef.as_ref().map(|e| e.effect_class));
            (
                *c,
                hc.before(hooks, c.input.clone(), &self.state.hook_grants, wd)
                    .await,
            )
        }));
        let out = tokio::select! {
            biased;
            () = self.ctx.cancel.cancelled() => return Err(CoreError::Cancelled),
            r = futs => r,
        };
        if act.as_ref().is_some_and(|h| !h.is_healthy()) {
            return Err(CoreError::Cancelled);
        }
        Ok(out)
    }

    fn resolve_tool(
        &self,
        c: &ToolCall,
        input: &Value,
    ) -> Result<(ResolvedTool, Invocation), ToolError> {
        let r = self
            .ctx
            .resources
            .resolve_tool(&c.name)
            .ok_or_else(|| ToolError::Other(format!("unknown tool: {}", c.name)))?;
        if !self.ctx.own_call
            && let Some(code) = hidden_behind(
                self.ctx.offered,
                self.ctx
                    .engine
                    .generation_for_session(Some(self.ctx.session))
                    .code_tool
                    .as_ref(),
                &c.name,
                r.is_code_only(),
            )
        {
            return Err(ToolError::Other(format!(
                "`{}` is not offered here: call it from a `{code}` program",
                c.name
            )));
        }
        Ok((r.clone(), r.invocation(input)?))
    }

    pub(super) async fn execute_step(
        &mut self,
        calls: Vec<ToolCall>,
        mut before: Vec<Event>,
        last_batch: bool,
    ) -> Result<(), CoreError> {
        let ctx = self.ctx;
        let (env, mut prepared) = match self.prepare(&calls, &mut before).await {
            Ok(v) => v,
            Err(e) => {
                if !before.is_empty() {
                    ctx.emit_batch(before).await?;
                }
                return Err(e);
            }
        };
        let mut audit = BatchAudit::for_order(calls.iter().map(|c| c.call).collect());
        let mixed = self.state.mixed_audit.is_some();
        if let Some(m) = &self.state.mixed_audit {
            audit.groups.clone_from(&m.groups);
        }
        let mut slots: Vec<_> = calls
            .into_iter()
            .map(|call| {
                Some(Slot {
                    prepared: prepared
                        .remove(&call.call)
                        .unwrap_or_else(|| unreachable!("prepared call")),
                    call,
                    consent: Some(Ok(CallConsent::default())),
                })
            })
            .collect();
        let finished = ctx.cancel.child_token();
        let _finish = finished.clone().drop_guard();
        let (mut parked, mut asks, mut groups) = (FuturesUnordered::new(), Vec::new(), Vec::new());
        if !ctx.own_call
            && let Some(perm) = &env.permission
        {
            let (plane, parent_roots) = (perm.plane(), perm.live_parent_roots().await);
            for (idx, slot) in slots.iter_mut().enumerate() {
                let slot = slot
                    .as_mut()
                    .unwrap_or_else(|| unreachable!("undispatched call"));
                let Some((prep, (resolved, _), appr)) = slot
                    .prepared
                    .as_ref()
                    .ok()
                    .and_then(|p| Some((p, p.tool.as_ref().ok()?, p.approval.as_ref()?)))
                else {
                    continue;
                };
                let mut dec = appr.1.clone();
                perm.apply_grants(slot.call.call, &mut dec, parent_roots.as_ref());
                let cp = plane.for_tool_call(
                    ctx.message,
                    Arc::new(PermissionToolCall {
                        call_id: slot.call.call,
                        tool: resolved.tool.name().into(),
                        input: prep.input.clone(),
                    }),
                );
                let res = tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => break,
                    r = dec.park(&cp) => r,
                };
                if let Ok((p, _, _)) = &res {
                    groups.append(&mut audit.new_groups(p));
                }
                let outcome = match &res {
                    Err(_) => AuditOutcome::Denied,
                    Ok((_, w, _)) if !w.is_empty() => AuditOutcome::Pending,
                    Ok(_) if dec.is_denied() => AuditOutcome::Denied,
                    Ok(_) => AuditOutcome::Allowed,
                };
                let mut ev = AuditDecision::new(env.generation, Some(&dec), Some(perm), outcome);
                if let Ok((p, _, _)) = &res {
                    ev.groups
                        .extend(p.iter().map(|a| audit.groups[&a.key].clone()));
                    ev.groups.sort_unstable();
                    ev.groups.dedup();
                }
                audit.initial.insert(slot.call.call, ev);
                match res {
                    Ok((_, w, c)) if w.is_empty() => slot.consent = Some(Ok(c)),
                    Ok((p, w, c)) => {
                        asks.extend(p);
                        slot.consent = None;
                        parked.push(wait_for_approval(idx, w, c));
                    }
                    Err(e) => slot.consent = Some(Err(e)),
                }
            }
        }
        let gen_id = env.generation;
        if !ctx.own_call && ((!mixed && !audit.initial.is_empty()) || !groups.is_empty()) {
            before.push(audit.event(&ctx, self.state.step_number, gen_id, groups, false, false));
        }
        if !before.is_empty() {
            ctx.commit_durable(before).await?;
        }
        if !asks.is_empty() {
            let p = env.perm();
            ctx.engine
                .publish_step_approvals(p, &p.plane(), gen_id, asks, finished.clone())
                .await;
        }
        let hashline = slots.iter().flatten().any(|s| {
            s.prepared
                .as_ref()
                .ok()
                .and_then(|p| p.tool.as_ref().ok())
                .is_some_and(|(t, _)| t.is_hashline_reader())
        });
        let cap = ctx
            .engine
            .stream_governor
            .step_tool_capacity(ctx.depth, hashline);
        let (jobs, cancel) = (self.state.shell_jobs.clone(), ctx.cancel.clone());
        let mut pending: BTreeSet<_> = (0..slots.len()).collect();
        let mut running = FuturesUnordered::new();
        let subs = Arc::new(th::Batch::default());
        let mut r_ef = BTreeMap::<usize, RunningFootprint>::new();
        let mut ready = Vec::with_capacity(cap);
        let (mut failure, mut seen_gen) = (None, Some(0));
        while !pending.is_empty() {
            let generation = env.fs_gen.load(Ordering::Relaxed);
            if Some(generation) != seen_gen {
                // Earlier mutations can change the resolution of a queued path.
                for slot in slots.iter_mut().flatten() {
                    if let Ok(p) = &mut slot.prepared
                        && let Ok((r, _)) = &p.tool
                    {
                        let ef = ctx.effects(r, &p.input, p.reported.as_deref());
                        if p.effects.as_ref() != Some(&ef) {
                            p.approval = None;
                        }
                        p.effects = Some(ef);
                    }
                }
                for fp in r_ef.values_mut() {
                    if let Some((r, i, rep)) = &fp.input {
                        let c = ctx.effects(r, i, rep.as_deref());
                        fp.current = (fp.original.as_ref() != Some(&c)).then_some(c);
                    }
                }
                seen_gen = Some(generation);
            }
            if failure.is_none() && !cancel.is_cancelled() && !self.state.done {
                // A later disjoint call may have started while an earlier
                // call waited for approval. Check every running destination.
                let mut dependencies = Vec::new();
                for fp in r_ef.values() {
                    dependencies.push(fp.original.clone());
                    if let Some(c) = &fp.current {
                        dependencies.push(Some(c.clone()));
                    }
                }
                for &idx in &pending {
                    if r_ef.len() == cap {
                        break;
                    }
                    let Some(slot) = &slots[idx] else { continue };
                    let ef = slot.effects();
                    let blocked = slot.consent.is_none()
                        || (slot.consent.as_ref().is_some_and(Result::is_ok)
                            && dependencies
                                .iter()
                                .any(|p| ToolCallEffects::waits_for_earlier(p.as_ref(), ef)));
                    if blocked {
                        dependencies.push(ef.cloned());
                        continue;
                    }
                    let slot = slots[idx]
                        .take()
                        .unwrap_or_else(|| unreachable!("ready call"));
                    dependencies.push(slot.effects().cloned());
                    let input = slot.prepared.as_ref().ok().and_then(|p| {
                        let (r, _) = p.tool.as_ref().ok()?;
                        (r.has_declared_effects() || p.reported.is_some())
                            .then(|| (r.clone(), p.input.clone(), p.reported.clone()))
                    });
                    r_ef.insert(
                        idx,
                        RunningFootprint {
                            original: slot.effects().cloned(),
                            current: None,
                            input,
                        },
                    );
                    let defer = self.state.defer_notices || self.state.done;
                    let grants = self.state.hook_grants.clone();
                    let (env_ref, jobs_ref) = (&env, &jobs);
                    running.push(Box::pin(async move {
                        (
                            idx,
                            Self::call_body(ctx, defer, grants, slot, env_ref, jobs_ref).await,
                        )
                    }) as BoxFuture<'_, _>);
                }
            }
            if ready.is_empty() {
                if running.is_empty()
                    && (parked.is_empty() || cancel.is_cancelled() || self.state.done)
                {
                    break;
                }
                tokio::select! {
                    biased;
                    Some(r) = poll_running(&subs, &mut running) => ready.push(r),
                    Some((idx, consent)) = parked.next(), if !cancel.is_cancelled() && !self.state.done => {
                        let slot = slots[idx].as_mut().unwrap_or_else(|| unreachable!("parked call"));
                        if let Ok(p) = &mut slot.prepared {
                            p.approval = None;
                            seen_gen = None;
                        }
                        slot.consent = Some(consent);
                        continue;
                    }
                    () = ctx.cancel.cancelled(), if running.is_empty() => break,
                    else => break,
                }
            }
            while let Some(Some(r)) = poll_running(&subs, &mut running).now_or_never() {
                ready.push(r);
            }
            ready.sort_unstable_by_key(|(i, _)| *i);
            let (mut done_calls, mut approvals) = (Vec::with_capacity(ready.len()), Vec::new());
            for (idx, res) in ready.drain(..) {
                r_ef.remove(&idx);
                match res {
                    Ok(Progress::Done(call)) => {
                        pending.remove(&idx);
                        done_calls.push(call);
                    }
                    Ok(Progress::Parked(parked_call)) => {
                        let (call, prep, appr) = *parked_call;
                        approvals.push((call.call, appr.generation, appr.asks));
                        parked.push(wait_for_approval(idx, appr.wait, appr.consent));
                        slots[idx] = Some(Slot {
                            call,
                            prepared: Ok(prep),
                            consent: None,
                        });
                    }
                    Err(e) => {
                        pending.remove(&idx);
                        failure.get_or_insert(e);
                        cancel.cancel();
                    }
                }
            }
            if !done_calls.is_empty() {
                let aud = (!ctx.own_call).then_some(&mut audit);
                let cp = last_batch && pending.is_empty();
                match drive_while(
                    &subs,
                    Self::commit_calls(ctx, self.state, done_calls, aud, cp),
                    &mut running,
                    &mut ready,
                )
                .await
                {
                    Ok(o) => self.state.last_outcome = o,
                    Err(e) => {
                        failure.get_or_insert(e);
                        cancel.cancel();
                    }
                }
            }
            for (call, g, asks) in approvals {
                let grps = audit.new_groups(&asks);
                if !grps.is_empty() {
                    let mut batch =
                        empty_batch(g, self.state.step_number, call, grps, false, false);
                    batch.pending_count = 1;
                    let ev = Event::PermissionBatchDecided {
                        session: ctx.session,
                        message: ctx.message,
                        batch: Box::new(batch),
                    };
                    if let Err(e) = drive_while(
                        &subs,
                        ctx.commit_durable(vec![ev]),
                        &mut running,
                        &mut ready,
                    )
                    .await
                    {
                        failure.get_or_insert(e);
                        cancel.cancel();
                        break;
                    }
                }
                let (p, pl) = (env.perm(), env.perm().plane());
                drive_while(
                    &subs,
                    ctx.engine
                        .publish_step_approvals(p, &pl, g, asks, finished.clone()),
                    &mut running,
                    &mut ready,
                )
                .await;
            }
        }
        if ctx.own_call {
            return failure.map_or(Ok(()), Err);
        }
        let last_batch = last_batch || self.state.done || ctx.cancel.is_cancelled();
        if let Some(m) = &mut self.state.mixed_audit {
            m.actual.extend(audit.initial);
            m.actual.extend(audit.actual);
            m.groups = audit.groups;
            if !last_batch {
                return failure.map_or(Ok(()), Err);
            }
            audit = self
                .state
                .mixed_audit
                .take()
                .unwrap_or_else(|| unreachable!("mixed step"));
        }
        ctx.engine
            .flush_permission_budget(ctx.session, ctx.claim())
            .await?;
        let ledger = &ctx.engine.session_permissions.grants;
        let step_end = if last_batch {
            Some(ledger.mutation_for(ctx.session).lock_owned().await)
        } else {
            None
        };
        let closes_step = last_batch && ledger.has_step_grant(ctx.session);
        if last_batch {
            self.state.step_lifetime = None;
        }
        if closes_step || audit.changed() {
            let ev = audit.event(
                &ctx,
                self.state.step_number,
                gen_id,
                Vec::new(),
                true,
                closes_step,
            );
            let envs = ctx
                .engine
                .store
                .commit_durable(ctx.claim(), ctx.session, vec![ev])
                .await?;
            drop(step_end);
            ctx.engine.emit_committed(envs).await;
        }
        failure.map_or(Ok(()), Err)
    }

    async fn call_body<'a>(
        ctx: GateCtx<'a>,
        defer_notices: bool,
        hook_grants: TurnHookGrants,
        Slot {
            mut call,
            prepared,
            consent,
        }: Slot,
        env: &StepEnv,
        jobs: &TaskTracker,
    ) -> Result<Progress<'a>, CoreError> {
        let consent = consent.unwrap_or_else(|| unreachable!("ready call has consent"));
        ctx.validate().await?;
        let (act_hooks, disp) = (&env.act_hooks, &env.tool_hooks);
        let before_hooks = disp
            .as_ref()
            .filter(|h| h.handles(HookPoint::ToolExecuteBefore));
        let tool_hooks = disp
            .as_ref()
            .filter(|h| h.handles(HookPoint::ToolExecuteAfter))
            .cloned();
        let PreparedCall {
            input,
            tool,
            effects,
            reported,
            mut approval,
        } = match prepared {
            Ok(p) => p,
            Err(r) => return Ok(Progress::Done(DoneCall::Blocked(call, r))),
        };
        if call.raw_input.is_some() && call.input != input {
            call.raw_input = None;
        }
        call.input = input;
        if ctx.own_call {
            ctx.commit_durable(vec![Event::ToolCallRequested {
                session: ctx.session,
                message: ctx.message,
                part: call.part,
                call: call.call,
                name: ToolName::new(call.name.as_str()),
                input: call.input.clone(),
                provider_data: None,
            }])
            .await?;
        }
        let effect = effects.as_ref().map(|e| e.effect_class);
        let mut after_hooks = tool_hooks
            .as_deref()
            .filter(|h| h.has_tool_after(&call.name, effect));
        let mut input_for_after = after_hooks.map(|_| call.input.clone());
        let staged = ctx.tc.engine.open_staged_events(ctx.session, call.call);
        let started = std::time::Instant::now();
        let execution = ExecutionContext {
            raw_input: call.raw_input.clone(),
            ..ExecutionContext::default()
        };
        let nested_stamps = Arc::new(Mutex::new(BTreeMap::new()));
        let nested_overload = Arc::new(AtomicBool::new(false));
        let mut fcap = FileCapture::default();
        let (mut ends_turn, mut notices, mut ran_mutating) = (false, Notices::Allowed, false);
        let (mut deferred, mut actual) = (None, None);
        let (mut result, mut policy) = (Err(ToolError::Cancelled), ToolResultPolicy::Default);
        if let Ok((resolved, inv)) = &tool {
            policy = resolved.tool.result_policy();
            let (mut consent, rejected) = match consent {
                Ok(c) => (c, None),
                Err(e) => (CallConsent::default(), Some(e)),
            };
            let auth = if let Some(e) = rejected {
                Err(ToolError::Permission(e))
            } else {
                env.authorize(
                    ctx,
                    call.call,
                    resolved,
                    inv,
                    &call.input,
                    &mut approval,
                    &mut consent,
                    &mut deferred,
                    &mut actual,
                )
                .await
            };
            result = match auth {
                Err(e) => Err(e),
                Ok(mut auth) => {
                    let mut tctx = ToolCtx {
                        workdir: ctx.wd().to_path_buf(),
                        roots: ctx.workspace.roots.clone(),
                        cancel: ctx.cancel.clone(),
                        session: Some(ctx.session),
                        operation: ToolOperation::from_tool_call(call.call)
                            .with_actor_claim(ctx.actor_claim),
                        permission: auth.plane.clone(),
                        interaction: ctx.engine.interaction.for_session(ctx.session),
                        skills: ctx.resources.skill_plane(),
                        artifacts: ctx.engine.artifacts,
                        schemas: ctx.binding.uri_plane().clone(),
                        nested: NestedToolPlane::disconnected(),
                        parent_session: ctx.parent_session,
                        agents: Some(ctx.agents.clone()),
                        post_write: (!ctx.binding.post_write().is_empty())
                            .then(|| ctx.binding.post_write().clone()),
                        guidance: ctx.guidance.clone(),
                        jobs: ctx.engine.job_sink(),
                    };
                    let vis = if ctx.own_call {
                        ToolVisibilityOutcome::Preserve
                    } else {
                        ctx.engine
                            .tool_visibility_outcome(
                                ctx.session,
                                Some(&ctx.agent.name),
                                &ctx.resources,
                                ctx.depth,
                            )
                            .await
                    };
                    let leaf = Arc::new(std::sync::Mutex::new(None));
                    tctx.nested = NestedToolPlane::new(Arc::new(
                        super::super::nested_tools::TurnNestedTools {
                            tc: Arc::clone(ctx.tc),
                            calls: Default::default(),
                            overloaded: nested_overload.clone(),
                            leaf: Arc::downgrade(&leaf),
                            activation_hooks: act_hooks.clone(),
                            before_hooks: before_hooks.cloned(),
                            after_hooks: tool_hooks.clone(),
                            hook_grants: hook_grants.clone(),
                            shell_jobs: jobs.clone(),
                            caller: resolved.tool.name().to_string(),
                            stamps: Arc::clone(&nested_stamps),
                            base: tctx.clone(),
                            visibility: vis,
                        },
                    ));
                    let perm = env.perm();
                    let mut stale = false;
                    let r = loop {
                        let fs_g = env.fs_gen.load(Ordering::Relaxed);
                        if stale
                            || auth
                                .paths
                                .as_ref()
                                .is_some_and(|p| !p.current(&ctx.engine.workspace_watches, fs_g))
                        {
                            ctx.validate().await?;
                            match env
                                .authorize(
                                    ctx,
                                    call.call,
                                    resolved,
                                    inv,
                                    &call.input,
                                    &mut approval,
                                    &mut consent,
                                    &mut deferred,
                                    &mut actual,
                                )
                                .await
                            {
                                Ok(next) => {
                                    tctx.permission = next.plane.clone();
                                    (auth, stale) = (next, false);
                                    continue;
                                }
                                Err(e) => {
                                    fcap = FileCapture::default();
                                    break Err(e);
                                }
                            }
                        }
                        let (slot, cap, queried) = match prepare_capture(
                            &ctx.binding,
                            resolved,
                            &call.input,
                            &tctx,
                            reported.as_deref(),
                        )
                        .await
                        {
                            Ok(v) => v,
                            Err(e) => break Err(e),
                        };
                        let fs_g = env.fs_gen.load(Ordering::Relaxed);
                        if auth
                            .paths
                            .as_ref()
                            .is_some_and(|p| !p.current(&ctx.engine.workspace_watches, fs_g))
                        {
                            stale = true;
                            continue;
                        }
                        let run_in = call.input.clone();
                        let disp = perm
                            .dispatch_granted(
                                &ctx.engine,
                                ctx.claim(),
                                auth.gen_id,
                                &auth.grants,
                                auth.parent_roots.as_ref(),
                                async {
                                    if ctx.cancel.is_cancelled() {
                                        return Err(ToolError::Cancelled);
                                    }
                                    *lock(&leaf) = ctx
                                        .engine
                                        .stream_governor
                                        .acquire_leaf(resolved, ctx.session, ctx.depth, &ctx.cancel)
                                        .await?;
                                    fcap = cap;
                                    // Opaque and session-control calls can change path resolution too.
                                    ran_mutating = effects.as_ref().is_some_and(|e| {
                                        e.effect_class != EffectClass::ReadOnly
                                            || e.exclusivity == Exclusivity::Exclusive
                                            || !e.write_set.is_empty()
                                    });
                                    let body = staged.scope(execute_body(
                                        &ctx,
                                        perm,
                                        resolved,
                                        &tctx,
                                        run_in,
                                        queried.as_ref().or(effects.as_ref()),
                                        jobs,
                                        &execution,
                                        slot,
                                    ));
                                    let r = body.await;
                                    lock(&leaf).take();
                                    r
                                },
                            )
                            .await?;
                        if let Some(r) = disp {
                            break r;
                        }
                        (approval, stale) = (None, true);
                    };
                    ends_turn = r.is_ok() && resolved.tool.ends_turn();
                    if let Ok(o) = &r {
                        notices = execution
                            .notices
                            .get()
                            .copied()
                            .unwrap_or_else(|| resolved.tool.notices(o));
                    }
                    r
                }
            };
        }
        if let Some(def) = deferred {
            let prep = PreparedCall {
                input: call.input.clone(),
                tool,
                effects,
                reported,
                approval: None,
            };
            return Ok(Progress::Parked(Box::new((call, prep, def))));
        }
        let result = match tool {
            Err(e) if !ctx.cancel.is_cancelled() => Err(e),
            _ => result,
        };
        execution.finish_capture(&mut fcap, effects.as_ref()).await;
        let overloaded = matches!(&result, Err(ToolError::Overloaded(_)))
            || nested_overload.load(Ordering::Relaxed);
        if ran_mutating {
            env.fs_gen.fetch_add(1, Ordering::Relaxed);
        }
        let artifact =
            BashArtifactGuard::capture(call.name.as_str(), result.as_ref().ok(), ctx.wd()).await;
        let time_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let may_notify =
            !(ctx.own_call || ends_turn || notices != Notices::Allowed || defer_notices);
        let hc = ctx.hook_ctx(call.call, &call.name, effect);
        let par_rep = hc
            .after_parallel(
                &mut after_hooks,
                &mut input_for_after,
                &result,
                time_ms,
                may_notify,
                &ctx.cancel,
            )
            .await;
        let after_hooks = after_hooks.and_then(|_| tool_hooks.clone());
        let stamps = std::mem::take(&mut *nested_stamps.lock().await);
        Ok(Progress::Done(DoneCall::Ran(Box::new(RanCall {
            call,
            result,
            policy,
            notices,
            ends_turn,
            overloaded,
            act_hooks: act_hooks.clone(),
            after_hooks,
            input_for_after,
            effect,
            par_rep,
            capture: fcap,
            artifact,
            staged,
            stamps,
            time_ms,
            actual,
        }))))
    }

    async fn commit_calls(
        ctx: GateCtx<'_>,
        state: &mut ToolState,
        calls: Vec<DoneCall<'_>>,
        mut audit: Option<&mut BatchAudit>,
        checkpoint: bool,
    ) -> Result<(bool, Option<String>), CoreError> {
        ctx.validate().await?;
        // Calls that ran commit their results even after a stop; the other
        // holders of this lock are bounded by the turn's cancellation.
        let uncancelled = CancellationToken::new();
        let mut comp = ctx
            .engine
            .lock_tool_completion(ctx.session, &uncancelled)
            .await?;
        let mut acc = CommitAcc::new(calls.len());
        for call in calls {
            if acc.has_staged && matches!(&call, DoneCall::Ran(c) if c.after_hooks.is_some()) {
                acc.publish(&ctx, comp).await?;
                comp = ctx
                    .engine
                    .lock_tool_completion(ctx.session, &uncancelled)
                    .await?;
            }
            match call {
                DoneCall::Blocked(tc, reason) => {
                    let msg = format!("blocked by plugin: {reason}");
                    let val = tool_error_message_value("blocked", &msg);
                    let ev = tc.error_event(ctx.session, ctx.message, msg.clone(), Some(val));
                    acc.results.push(ToolResultBatch {
                        blobs: Vec::new(),
                        events: vec![ev],
                        staged: Vec::new(),
                    });
                    acc.outcome = (false, Some(msg));
                }
                DoneCall::Ran(c) => {
                    if let Err(e) =
                        Self::finish_call(ctx, state, *c, audit.as_deref_mut(), &mut acc).await
                    {
                        acc.failure.get_or_insert(e);
                    }
                }
            }
        }
        if checkpoint
            && !ctx.cancel.is_cancelled()
            && let Some(result) = acc.results.last_mut()
            && let Some(cp) = ctx.engine.permission_budget_checkpoint(ctx.session).await
        {
            result.staged.extend(cp.events);
            acc.artifacts.push(cp.on_commit);
        }
        acc.publish(&ctx, comp).await?;
        acc.failure.map_or(Ok(acc.outcome), Err)
    }

    async fn finish_call(
        ctx: GateCtx<'_>,
        state: &mut ToolState,
        mut r: RanCall<'_>,
        audit: Option<&mut BatchAudit>,
        acc: &mut CommitAcc,
    ) -> Result<(), CoreError> {
        let (mut own_audit, mut final_auth) = (None, None);
        if let Some(audit) = audit {
            if let Some(ev) = r.actual {
                if state.mixed_audit.is_some() || audit.initial.get(&r.call.call) != Some(&ev) {
                    final_auth = Some(Box::new(ev.authorization()));
                }
                audit.actual.insert(r.call.call, ev);
            } else if matches!(r.result, Err(ToolError::Permission(_)))
                && let Some(init) = audit.initial.get(&r.call.call)
                && init.outcome == AuditOutcome::Pending
            {
                let mut d = init.clone();
                (d.outcome, d.source) = (AuditOutcome::Denied, PermissionSource::User);
                d.groups.clear();
                final_auth = Some(Box::new(d.authorization()));
                audit.actual.insert(r.call.call, d);
            }
        } else if ctx.own_call
            && let Some(ev) = r.actual
        {
            let g = ev.generation;
            let a = BatchAudit {
                order: vec![r.call.call],
                initial: HashMap::from([(r.call.call, ev)]),
                actual: HashMap::new(),
                groups: HashMap::new(),
            };
            own_audit = Some(a.event(&ctx, state.step_number, g, Vec::new(), false, false));
        }
        state.overloaded |= r.overloaded;
        let hc = ctx.hook_ctx(r.call.call, &r.call.name, r.effect);
        let rep = match (r.after_hooks.as_deref(), r.input_for_after) {
            (Some(h), Some(i)) => {
                let n = !(ctx.own_call
                    || r.ends_turn
                    || r.notices != Notices::Allowed
                    || state.done
                    || state.defer_notices);
                hc.after(h, Some(&r.staged), i, &r.result, r.time_ms, n, &ctx.cancel)
                    .await
            }
            _ => r.par_rep,
        };
        let staged_ok = r.result.is_ok();
        if r.after_hooks.is_some() {
            acc.cp_file = None;
        }
        let (blobs, changed, stamps) = Box::pin(r.capture.finish_in_wave(
            &ctx.engine.store,
            ctx.session,
            ctx.message,
            Some(r.call.call),
            r.result.as_ref().ok(),
            (&ctx.engine.workspace_watches, ctx.wd()),
            &mut acc.budget,
            &mut acc.cp_file,
        ))
        .await?;
        let mut events: Vec<_> = changed.into_iter().chain(own_audit).collect();
        let replaced = rep.is_some();
        let mut result = rep.unwrap_or(r.result);
        if r.act_hooks.as_ref().is_some_and(|h| !h.is_healthy()) {
            acc.results.push(ToolResultBatch {
                blobs,
                events,
                staged: Vec::new(),
            });
            acc.outcome = (false, None);
            acc.failure.get_or_insert(CoreError::Cancelled);
            return Ok(());
        }
        if let Ok(o) = &mut result {
            r.artifact.remove_unowned_path(o);
        }
        r.stamps
            .extend(stamps.into_iter().map(|f| (f.path.clone(), f)));
        let withheld = r.notices != Notices::Allowed;
        state.defer_notices |= r.notices == Notices::NotInRound || (withheld && replaced);
        let result = match result {
            Ok(o) if ctx.own_call => Ok(cap_tool_output_with_policy(o, r.policy)),
            Ok(o) => {
                let may_spill = o
                    .get("output")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.len() > 16 * 1024)
                    || o.as_str().is_some_and(|s| s.len() > 16 * 1024);
                let store = ctx.engine.artifacts.store(ctx.wd());
                if may_spill {
                    let policy = r.policy;
                    let name = r.call.name.clone();
                    let capped = tokio::task::spawn_blocking(move || {
                        cap_tool_output_spilling(o, policy, &store, name.as_str())
                    })
                    .await
                    .map_err(|e| {
                        CoreError::Tool(Arc::new(ToolError::Other(format!(
                            "tool output spill task failed: {e}"
                        ))))
                    })?;
                    Ok(capped)
                } else {
                    Ok(cap_tool_output_spilling(
                        o,
                        r.policy,
                        &store,
                        r.call.name.as_str(),
                    ))
                }
            }
            Err(e) => Err(e),
        };
        let retains = result.as_ref().is_ok_and(|o| r.artifact.retained_by(o));
        let cleanup_err = if retains {
            None
        } else {
            r.artifact.discard().await.err()
        };
        let ok = result.is_ok() && cleanup_err.is_none();
        let err_text = result.as_ref().err().map(ToString::to_string);
        state.done |= r.ends_turn && ok;
        let mut event = match (cleanup_err.as_ref(), result) {
            (Some(e), _) => r.call.error_event(
                ctx.session,
                ctx.message,
                e.to_string(),
                match e {
                    CoreError::Tool(t) => Some(tool_error_value(t)),
                    _ => None,
                },
            ),
            (None, Ok(mut o)) => {
                if !state.done
                    && let Some(n) = crate::tool::jobs::hub().take_notices(ctx.session).await
                {
                    append_steer_notice(&mut o, &format!("\n\n{n}"));
                }
                if !state.done
                    && let Some(dl) = deadline::current()
                {
                    if let Some(st) = dl.take_notice(ctx.session) {
                        let dtool = super::delivery_tool(&ctx.resources, ctx.offered);
                        append_steer_notice(&mut o, &format!("\n\n{}", dl.notice(st, dtool)));
                    } else if let Some(clk) = dl.take_clock(ctx.session) {
                        append_steer_notice(&mut o, &format!("\n\n{clk}"));
                    }
                }
                r.call.result_event(ctx.session, ctx.message, o, r.time_ms)
            }
            (None, Err(e)) => r.call.error_event(
                ctx.session,
                ctx.message,
                e.to_string(),
                Some(tool_error_value(&e)),
            ),
        };
        let staged = if staged_ok && ok && !(withheld && replaced) && !ctx.cancel.is_cancelled() {
            r.staged.take()
        } else {
            drop(r.staged);
            Vec::new()
        };
        match &mut event {
            Event::ToolResult { authorization, .. } | Event::ToolError { authorization, .. } => {
                *authorization = final_auth;
            }
            _ => unreachable!(),
        }
        events.push(event);
        events.extend(observation(
            ctx.session,
            false,
            r.stamps.into_values().collect(),
        ));
        let mut batch = ToolResultBatch {
            blobs,
            events,
            staged: Vec::new(),
        };
        acc.has_staged |= !staged.is_empty();
        for s in staged {
            batch.staged.push(s.event);
            acc.callbacks.extend(s.on_commit);
        }
        if retains {
            acc.artifacts.push(Box::new(move || r.artifact.disarm()));
        }
        acc.results.push(batch);
        acc.outcome = (ok, err_text);
        if acc.failure.is_none() {
            acc.failure = cleanup_err;
        }
        Ok(())
    }
}

async fn wait_for_approval(
    idx: usize,
    wait: ParkedApproval,
    consent: CallConsent,
) -> (usize, Result<CallConsent, PermissionError>) {
    let res = match deadline::current() {
        Some(run) => {
            let dl = tokio::time::Instant::now() + run.remaining().saturating_sub(run.grace());
            wait.wait_until(consent, dl).await
        }
        None => wait.wait(consent).await,
    };
    (idx, res)
}

async fn poll_running<T>(
    sub: &Arc<th::Batch>,
    running: &mut FuturesUnordered<impl Future<Output = T>>,
) -> Option<T> {
    use futures::Stream as _;
    std::future::poll_fn(|cx| sub.poll(|| std::pin::Pin::new(&mut *running).poll_next(cx))).await
}

async fn drive_while<T, O>(
    sub: &Arc<th::Batch>,
    work: impl Future<Output = O>,
    running: &mut FuturesUnordered<impl Future<Output = T>>,
    completed: &mut Vec<T>,
) -> O {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            r = &mut work => return r,
            Some(r) = poll_running(sub, running) => completed.push(r),
        }
    }
}

pub(crate) async fn prepare_capture(
    binding: &TurnBinding,
    resolved: &ResolvedTool,
    input: &Value,
    ctx: &ToolCtx,
    reported: Option<&ReportedEffects>,
) -> Result<
    (
        Option<OwnedSemaphorePermit>,
        FileCapture,
        Option<ToolCallEffects>,
    ),
    ToolError,
> {
    let slot = th::acquire_bundle_slot(resolved.bundle_slots.as_ref(), &ctx.cancel).await?;
    // A link may have moved while the call waited for approval or a bundle slot.
    // Use the same current targets for the snapshot and the tool's reservations.
    let queried = reported.map(|rep| call_effects(binding, resolved, input, Some(rep)));
    let mut cap = FileCapture::before_with_effects(
        resolved.tool.name(),
        input,
        &ctx.workdir,
        queried.as_ref(),
    )
    .await;
    if let Some(effects) = &queried {
        capture_reported_writes(&mut cap, ctx, effects).await;
    }
    Ok((slot, cap, queried))
}

fn call_effects(
    b: &TurnBinding,
    r: &ResolvedTool,
    input: &Value,
    reported: Option<&ReportedEffects>,
) -> ToolCallEffects {
    let dec = r.call_effects(input, b.workdir());
    let mut ef = match reported {
        None => dec,
        Some(rep) => {
            let mut eff = rep.resolve(b.workdir());
            if r.has_declared_effects() {
                eff.read_set.extend(dec.read_set);
                eff.write_set.extend(dec.write_set);
                eff.barrier |= dec.barrier;
                if dec.exclusivity == Exclusivity::Exclusive {
                    eff.exclusivity = Exclusivity::Exclusive;
                }
            }
            if r.permission == crate::tool::ToolPermission::Task {
                (eff.barrier, eff.exclusivity) = (true, Exclusivity::Exclusive);
            }
            eff.write_tracking = r.tool.write_tracking(&eff);
            eff
        }
    };
    if r.tool.ends_turn() {
        (ef.barrier, ef.exclusivity) = (true, Exclusivity::Exclusive);
    }
    // A normalizer can restore the original bytes before a concurrent process
    // writes. Reading the file afterward cannot identify which call changed it.
    if ef.write_tracking == WriteTracking::Changed
        && r.tool.name() == "edit"
        && !b.post_write().is_empty()
    {
        ef.write_tracking = WriteTracking::Opened;
    }
    ef
}

#[derive(Default)]
pub(crate) struct ExecutionContext {
    raw_input: Option<Arc<str>>,
    pub(crate) notices: Arc<OnceLock<Notices>>,
    secondary: Arc<Mutex<FileCapture>>,
    written: Arc<std::sync::Mutex<th::WrittenFiles>>,
}

impl ExecutionContext {
    pub(crate) async fn finish_capture(
        &self,
        cap: &mut FileCapture,
        effects: Option<&ToolCallEffects>,
    ) {
        cap.merge_writes(std::mem::take(&mut *self.secondary.lock().await));
        if effects.is_some_and(|ef| ef.write_tracking != WriteTracking::Untracked) {
            cap.retain_writes(std::mem::take(&mut *lock(&self.written)));
        }
    }
}

fn resolved_writes<'a>(wd: &'a Path, targets: &'a [String]) -> impl Iterator<Item = PathBuf> + 'a {
    targets
        .iter()
        .filter(|t| !t.contains("://"))
        .filter_map(|t| project_scope::resolve_path(&tpath::resolve_file(wd, t)).ok())
}

async fn capture_reported_writes(cap: &mut FileCapture, ctx: &ToolCtx, effects: &ToolCallEffects) {
    if effects.write_set.is_empty() {
        return;
    }
    let ws = ProjectScope::for_ctx(ctx);
    for target in &effects.write_set {
        let ResourceKey::Path(resource) = target else {
            continue;
        };
        let path = resource.path();
        let res = Resource::Path(path.to_string_lossy().into_owned());
        if ws.contains(path)
            && ctx
                .permission
                .check_non_interactive(Action::Edit, &res, None)
                .await
                .is_ok()
        {
            cap.add_paths([path.to_path_buf()]).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_body(
    tc: &TurnContext,
    perm: &ToolPermission,
    resolved: &ResolvedTool,
    ctx: &ToolCtx,
    input: Value,
    effects: Option<&ToolCallEffects>,
    jobs: &TaskTracker,
    exec: &ExecutionContext,
    slot: Option<OwnedSemaphorePermit>,
) -> Result<Value, ToolError> {
    let body = perm.execute_tool(resolved.tool.as_ref(), ctx, input);
    if resolved.tool.name() == "bash" {
        return with_shell_job_context(jobs.clone(), body).await;
    }
    let mutations = TaskTracker::new();
    let stager = ctx
        .session
        .and_then(|s| tc.engine.capture_event_stager(s))
        .map(|st| Arc::new(move |ev, c| st(ev, c).map_err(|e| e.to_string())) as Arc<th::Stage>);
    let (wd, writes) = (ctx.workdir.clone(), effects.map(|e| e.write_set.clone()));
    let extend: Arc<th::Extend> = {
        let (wd, secondary) = (wd.clone(), exec.secondary.clone());
        Arc::new(move |targets, write| {
            let (wd, secondary) = (wd.clone(), secondary.clone());
            Box::pin(async move {
                if write {
                    secondary
                        .lock()
                        .await
                        .add_paths(resolved_writes(&wd, &targets))
                        .await;
                }
                Ok(())
            })
        })
    };
    let meta = th::Metadata {
        raw_input: exec.raw_input.clone(),
        notices: exec.notices.clone(),
        written: exec.written.clone(),
        bundle_slot: std::sync::Mutex::new(slot),
        extend,
        message: tc.message,
        depth: tc.depth,
        stager,
        tasks: mutations.clone(),
        reserve: Arc::new(move |p| {
            let target = ResourceKey::for_path(&wd, p.to_str()?)?;
            writes
                .as_ref()?
                .iter()
                .any(|key| key.covers_file(&target))
                .then(|| Arc::new(()) as Arc<dyn Send + Sync>)
        }),
    };
    let run = th::CONTEXT.scope(meta, track(mutations.clone(), body));
    let r = tokio::select! { biased; () = ctx.cancel.cancelled() => Err(ToolError::Cancelled), r = run => r };
    mutations.close();
    mutations.wait().await;
    r
}

fn append_steer_notice(output: &mut Value, notice: &str) {
    let Value::Object(obj) = output else {
        *output =
            serde_json::json!({ "result": std::mem::take(output), "steer": notice.trim_start() });
        return;
    };
    let (k, v) = match (obj.get("output"), obj.get("steer")) {
        (Some(Value::String(t)), _) => ("output", format!("{t}{notice}")),
        (_, Some(Value::String(t))) => ("steer", format!("{t}{notice}")),
        _ => ("steer", notice.trim_start().to_string()),
    };
    obj.insert(k.to_string(), Value::String(v));
}
