use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::future::BoxFuture;
use hya_native_v3_wire::domain::event::FileStamp;
use hya_native_v3_wire::domain::{
    AgentName, FinishReason, ModelRef, PartProjection, Role, SessionKind, ToolCallId, ToolSchema,
};
use serde_json::Value;
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::stream_governor::Permit;
use super::tool_completion::lock;
use super::turn::tool_gate::{ExecutionContext, TurnContext, execute_body, prepare_capture};
use super::{AgentSpec, CreateSession, authorize_tool_call};
use crate::core_kernel::CoreError;
use crate::engine::category::{apply_agent_model_preference, resolve_configured_agent_model};
use crate::engine::hooks::{HookChain, ToolVisibilityOutcome, TurnHookGrants};
use crate::engine::store_bridge::ToolResultBatch;
use crate::provider::ReasoningEffort;
use crate::tool::effects::{Candidate, EffectClass, Exclusivity, ToolCallEffects};
use crate::tool::{
    Action, NestedAgentRunOutcome, NestedAgentRunRequest, NestedTools, Notices, PermissionToolCall,
    Resource, ToolCtx, ToolError, ToolNamespace, ToolOperation, ToolPermission,
};

type ResolveEffects = Box<dyn Fn() -> ToolCallEffects + Send + Sync>;

#[derive(Default)]
pub(super) struct NestedCalls {
    queue: std::sync::Mutex<NestedQueue>,
    changed: Notify,
}

#[derive(Default)]
struct NestedQueue {
    calls: Vec<PendingCall>,
    path_generation: u64,
    active_mutations: usize,
}

struct PendingCall {
    id: ToolCallId,
    prepared: Option<PreparedEffects>,
    started: Option<ToolCallEffects>,
}

struct PreparedEffects {
    resolve: ResolveEffects,
    effects: ToolCallEffects,
    generation: u64,
}

impl PreparedEffects {
    fn current(&mut self, generation: u64, mutation_in_progress: bool) -> &ToolCallEffects {
        if self.generation != generation || mutation_in_progress {
            self.effects = (self.resolve)();
            self.generation = generation;
        }
        &self.effects
    }
}

fn may_mutate(effects: &ToolCallEffects) -> bool {
    effects.effect_class != EffectClass::ReadOnly
        || effects.exclusivity == Exclusivity::Exclusive
        || !effects.write_set.is_empty()
}

struct NestedCall<'a> {
    calls: &'a NestedCalls,
    id: ToolCallId,
}

impl NestedCalls {
    fn enqueue(&self, id: ToolCallId) -> NestedCall<'_> {
        lock(&self.queue).calls.push(PendingCall {
            id,
            prepared: None,
            started: None,
        });
        NestedCall { calls: self, id }
    }
}

impl NestedCall<'_> {
    fn prepare(&self, resolve: ResolveEffects) {
        let calls = self.calls;
        {
            let mut queue = lock(&calls.queue);
            let prepared = PreparedEffects {
                effects: resolve(),
                resolve,
                generation: queue.path_generation,
            };
            let call = queue
                .calls
                .iter_mut()
                .find(|call| call.id == self.id)
                .unwrap_or_else(|| unreachable!("queued nested call"));
            call.prepared = Some(prepared);
        }
        calls.changed.notify_waiters();
    }

    async fn admit(&self, cancel: &CancellationToken) -> Result<ToolCallEffects, ToolError> {
        let calls = self.calls;
        // Approval can outlive a change to any of the queued paths.
        let mut refresh = true;
        loop {
            let changed = calls.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if cancel.is_cancelled() {
                return Err(ToolError::Cancelled);
            }
            {
                let mut queue = lock(&calls.queue);
                let generation = queue.path_generation;
                let refresh_paths = refresh || queue.active_mutations != 0;
                refresh = false;
                let idx = queue
                    .calls
                    .iter()
                    .position(|call| call.id == self.id)
                    .unwrap_or_else(|| unreachable!("queued nested call"));
                let (earlier, rest) = queue.calls.split_at_mut(idx);
                let (call, later) = rest.split_first_mut().unwrap_or_else(|| unreachable!());
                let effects = call
                    .prepared
                    .as_mut()
                    .unwrap_or_else(|| unreachable!("prepared nested call"))
                    .current(generation, refresh_paths);
                // A later call may already be running after we waited for
                // approval. Compare both original and refreshed destinations.
                let running = later.iter_mut().filter(|entry| entry.started.is_some());
                if !earlier.iter_mut().chain(running).any(|entry| {
                    let current = entry
                        .prepared
                        .as_mut()
                        .map(|prepared| prepared.current(generation, refresh_paths));
                    ToolCallEffects::waits_for_earlier(current, Some(effects))
                        || entry.started.as_ref().is_some_and(|started| {
                            ToolCallEffects::waits_for_earlier(Some(started), Some(effects))
                        })
                }) {
                    let effects = effects.clone();
                    call.started = Some(effects.clone());
                    queue.active_mutations += usize::from(may_mutate(&effects));
                    return Ok(effects);
                }
            }
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(ToolError::Cancelled),
                () = changed => {}
            }
        }
    }
}

impl NestedQueue {
    fn release(&mut self, id: ToolCallId) -> usize {
        let idx = self
            .calls
            .iter()
            .position(|call| call.id == id)
            .unwrap_or_else(|| unreachable!("queued nested call"));
        if self.calls[idx]
            .started
            .take()
            .as_ref()
            .is_some_and(may_mutate)
        {
            self.active_mutations -= 1;
            self.path_generation += 1;
        }
        idx
    }
}

impl Drop for NestedCall<'_> {
    fn drop(&mut self) {
        {
            let mut queue = lock(&self.calls.queue);
            let idx = queue.release(self.id);
            queue.calls.remove(idx);
        }
        self.calls.changed.notify_waiters();
    }
}

pub(super) struct TurnNestedTools {
    pub(super) tc: Arc<TurnContext>,
    pub(super) calls: NestedCalls,
    pub(super) overloaded: Arc<AtomicBool>,
    pub(super) leaf: Weak<std::sync::Mutex<Option<Permit>>>,
    pub(super) activation_hooks: Option<Arc<HookChain>>,
    pub(super) before_hooks: Option<Arc<HookChain>>,
    pub(super) after_hooks: Option<Arc<HookChain>>,
    pub(super) hook_grants: TurnHookGrants,
    pub(super) shell_jobs: TaskTracker,
    pub(super) caller: String,
    pub(super) stamps: Arc<Mutex<BTreeMap<String, FileStamp>>>,
    pub(super) base: ToolCtx,
    pub(super) visibility: ToolVisibilityOutcome,
}

impl Deref for TurnNestedTools {
    type Target = TurnContext;
    fn deref(&self) -> &TurnContext {
        &self.tc
    }
}

impl TurnNestedTools {
    fn release_leaf(&self) {
        if let Some(leaf) = self.leaf.upgrade() {
            lock(&leaf).take();
        }
    }

    async fn call_inner(&self, name: &str, input: Value) -> Result<Value, ToolError> {
        let resolved = self
            .resources
            .resolve_tool(name)
            .ok_or_else(|| ToolError::Other(format!("unknown tool: {name}")))?;
        if resolved.tool.name() == self.caller {
            return Err(ToolError::Input(format!(
                "tool `{name}` cannot call itself"
            )));
        }
        self.release_leaf();
        let call = ToolCallId::new();
        let nested_call = self.calls.enqueue(call);
        let mut hctx = self.hook_ctx(
            call,
            name,
            self.before_hooks
                .as_ref()
                .filter(|h| h.needs_before_effects(name, false))
                .map(|_| self.effects(&resolved, &input, None).effect_class),
        );
        let input = if let Some(hooks) = &self.before_hooks {
            self.validate().await.map_err(core_err)?;
            let rw = tokio::select! {
                biased;
                () = self.base.cancel.cancelled() => return Err(ToolError::Cancelled),
                r = hctx.before(hooks, input, &self.hook_grants, self.wd()) => r,
            };
            if self
                .activation_hooks
                .as_ref()
                .is_some_and(|h| !h.is_healthy())
            {
                return Err(ToolError::Cancelled);
            }
            rw.map_err(|r| ToolError::Other(format!("blocked by plugin: {r}")))?
        } else {
            input
        };
        let reported = if let Some(q) = &resolved.effect_query {
            let cands = [Candidate {
                input: &input,
                raw: None,
            }];
            tokio::select! {
                biased;
                () = self.base.cancel.cancelled() => return Err(ToolError::Cancelled),
                r = q.query(self.wd(), &cands) => r?.pop(),
            }
        } else {
            None
        };
        let input = Arc::new(input);
        let reported = reported.map(Arc::new);
        nested_call.prepare(Box::new({
            let (tc, resolved, input, reported) = (
                self.tc.clone(),
                resolved.clone(),
                input.clone(),
                reported.clone(),
            );
            move || tc.effects(&resolved, &input, reported.as_deref())
        }));
        let perm = self
            .perm(self.activation_hooks.as_ref())
            .await
            .map_err(core_err)?;
        let (authorized, mut gen_id) =
            authorize_tool_call(&resolved, &input, &perm, self.message, call, false).await?;
        let mut ctx = ToolCtx {
            permission: authorized,
            operation: ToolOperation::from_tool_call(call).with_actor_claim(self.actor_claim),
            ..self.base.clone()
        };
        let mut ef = nested_call.admit(&self.base.cancel).await?;
        hctx.effect = self.after_hooks.as_ref().map(|_| ef.effect_class);
        let mut after_hooks = self
            .after_hooks
            .as_deref()
            .filter(|h| h.has_tool_after(name, hctx.effect));
        let mut after_in = after_hooks.map(|_| (*input).clone());
        let staged_guard = self.engine.open_staged_events(self.session, call);
        let started = std::time::Instant::now();
        let exec = ExecutionContext::default();
        let (result, mut capture) = loop {
            let (slot, cap, queried) =
                prepare_capture(&self.binding, &resolved, &input, &ctx, reported.as_deref())
                    .await?;
            self.validate().await.map_err(core_err)?;
            let run_in = (*input).clone();
            if let Some(r) = perm
                .dispatch(gen_id, async {
                    let _p = self.engine.stream_governor.leaf(
                        &resolved,
                        self.session,
                        self.depth,
                        true,
                    )?;
                    staged_guard
                        .scope(execute_body(
                            &self.tc,
                            &perm,
                            &resolved,
                            &ctx,
                            run_in,
                            Some(queried.as_ref().unwrap_or(&ef)),
                            &self.shell_jobs,
                            &exec,
                            slot,
                        ))
                        .await
                })
                .await
            {
                break (r, cap);
            }
            lock(&self.calls.queue).release(call);
            self.calls.changed.notify_waiters();
            (ctx.permission, gen_id) =
                authorize_tool_call(&resolved, &input, &perm, self.message, call, false).await?;
            ef = nested_call.admit(&self.base.cancel).await?;
        };
        exec.finish_capture(&mut capture, Some(&ef)).await;
        if matches!(&result, Err(ToolError::Overloaded(_))) {
            self.overloaded.store(true, Ordering::Relaxed);
        }
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let par_rep = hctx
            .after_parallel(
                &mut after_hooks,
                &mut after_in,
                &result,
                ms,
                false,
                &ctx.cancel,
            )
            .await;
        let comp = self
            .engine
            .lock_tool_completion(self.session, &ctx.cancel)
            .await
            .map_err(core_err)?;
        let notices = exec.notices.get().copied().unwrap_or_else(|| {
            result
                .as_ref()
                .map_or(Notices::Allowed, |o| resolved.tool.notices(o))
        });
        let rep = match (after_hooks, after_in) {
            (Some(h), Some(i)) => {
                hctx.after(h, Some(&staged_guard), i, &result, ms, false, &ctx.cancel)
                    .await
            }
            _ => par_rep,
        };
        let (blobs, changed, stamps) = Box::pin(capture.finish(
            &self.engine.store,
            self.session,
            self.message,
            self.base.operation.source_tool_call_id(),
            result.as_ref().ok(),
            (&self.engine.workspace_watches, self.wd()),
        ))
        .await
        .map_err(core_err)?;
        let events: Vec<_> = changed.into_iter().collect();
        let cancelled = ctx.cancel.is_cancelled()
            || self
                .activation_hooks
                .as_ref()
                .is_some_and(|h| !h.is_healthy());
        let staged_ok = result.is_ok() && notices == Notices::Allowed && !cancelled;
        let result = if cancelled {
            Err(ToolError::Cancelled)
        } else {
            rep.unwrap_or(result)
        };
        let staged = if staged_ok && result.is_ok() {
            staged_guard.take()
        } else {
            drop(staged_guard);
            Vec::new()
        };
        if !events.is_empty() || !staged.is_empty() {
            let batch = ToolResultBatch {
                blobs,
                events,
                staged: Vec::new(),
            };
            self.engine
                .emit_tool_result_with_staged(self.claim(), self.session, batch, staged, None, comp)
                .await
                .map_err(core_err)?;
        } else {
            drop(comp);
        }
        self.stamps
            .lock()
            .await
            .extend(stamps.into_iter().map(|f| (f.path.clone(), f)));
        result
    }

    async fn run_agent_inner(
        &self,
        req: NestedAgentRunRequest,
    ) -> Result<NestedAgentRunOutcome, ToolError> {
        if !self.resources.has_tool_permission(ToolPermission::Task) {
            return Err(ToolError::Other(
                "child agent execution is not enabled for this agent".into(),
            ));
        }
        let target = non_empty(&req.agent)
            .ok_or_else(|| ToolError::Input("agent must be a non-empty string".into()))?;
        if non_empty(&req.prompt).is_none() {
            return Err(ToolError::Input("prompt must be a non-empty string".into()));
        }
        let def = self
            .binding
            .resolve_spawn(self.agent.name.as_str(), target)
            .map_err(|e| ToolError::Other(e.to_string()))?;
        let sid = def.stable_id.to_owned();
        // The run request, not the caller's input: one call can start several runs.
        let call = PermissionToolCall {
            call_id: self.base.operation.source_tool_call_id(),
            tool: self.caller.clone(),
            input: serde_json::to_value(&req).map_err(|e| ToolError::Other(e.to_string()))?,
        };
        self.perm(self.activation_hooks.as_ref())
            .await
            .map_err(core_err)?
            .plane()
            .for_tool_call(self.message, Arc::new(call))
            .assert(Action::Task, Resource::Agent(sid.clone()))
            .await?;
        self.validate().await.map_err(core_err)?;
        let parent_proj = self
            .engine
            .read_projection_shared(self.session)
            .await
            .map_err(core_err)?;
        let workdir = self.wd().to_path_buf();
        let base = AgentSpec {
            name: AgentName::new(&sid),
            model: parent_proj
                .session
                .model
                .clone()
                .unwrap_or_else(|| ModelRef::new("hya/offline")),
            system_prompt: String::new(),
            workdir: workdir.clone(),
            reasoning: None,
        };
        let mut spec = self
            .engine
            .agent_spec_for_binding(&self.binding, &base, &sid)
            .map_err(core_err)?;
        let gen_ = self.engine.generation_for_session(Some(self.session));
        let servable = |m: &ModelRef| gen_.provider_router().resolve(m).is_some();
        spec = apply_agent_model_preference(
            spec,
            &def,
            self.binding.agent_model_preference(&sid),
            &servable,
        );
        if let Some(m) =
            resolve_configured_agent_model(&def.model_policy, gen_.model_categories(), &servable)
        {
            if m != spec.model && def.model_policy.reasoning.is_none() {
                spec.reasoning = None;
            }
            spec.model = m;
        }
        if let Some(m) = req.model.as_deref().and_then(non_empty) {
            spec.model = ModelRef::new(m);
        }
        if let Some(e) = req.effort.as_deref().and_then(non_empty) {
            spec.reasoning = Some(
                ReasoningEffort::parse(e)
                    .ok_or_else(|| ToolError::Input(format!("invalid reasoning effort `{e}`")))?,
            );
        }
        self.release_leaf();
        let child = self
            .engine
            .create(CreateSession {
                parent: Some(self.session),
                agent: AgentName::new(&sid),
                model: spec.model.clone(),
                workdir: workdir.to_string_lossy().into_owned(),
                additional_roots: Vec::new(),
                project: None,
                kind: SessionKind::Project,
            })
            .await
            .map_err(core_err)?;
        self.engine
            .capture_session_bundle_hooks(child, &self.binding, &sid)
            .await;
        self.engine
            .admit_user_prompt_with_binding(None, child, req.prompt, &self.binding, &sid)
            .await
            .map_err(core_err)?;
        let child_cancel = self.base.cancel.child_token();
        let _guard = child_cancel.clone().drop_guard();
        let (eng, bind, rc) = (
            self.engine.clone(),
            self.binding.clone(),
            child_cancel.clone(),
        );
        let handle =
            tokio::spawn(async move { eng.run_bound_turn(child, &spec, bind, rc, None).await });
        let out = |status: &str, report: String| NestedAgentRunOutcome {
            handle: child.to_string(),
            session: child.to_string(),
            status: status.into(),
            report,
        };
        let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(600).min(1800));
        let res = match tokio::time::timeout(timeout, handle).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => return Err(ToolError::Other(format!("child turn panicked: {e}"))),
            Err(_) => {
                child_cancel.cancel();
                return Ok(out("timeout", String::new()));
            }
        };
        if self.base.cancel.is_cancelled() {
            return Ok(out("cancelled", String::new()));
        }
        if let Err(e) = res {
            if matches!(&e, CoreError::Tool(t) if matches!(&**t, ToolError::Overloaded(_))) {
                self.overloaded.store(true, Ordering::Relaxed);
                return Err(core_err(e));
            }
            return Ok(out("failed", e.to_string()));
        }
        let proj = self
            .engine
            .read_projection_shared(child)
            .await
            .map_err(core_err)?;
        let (mut report, mut status) = (String::new(), "done");
        if let Some(m) = proj
            .session
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
        {
            for p in &m.parts {
                if let PartProjection::Text { text, .. } = p {
                    report.push_str(text);
                }
            }
            if let Some(e) = &m.error {
                status = "failed";
                if report.is_empty() {
                    report = e.message.clone();
                }
            } else if matches!(m.finish, Some(FinishReason::Cancelled)) {
                status = "cancelled";
            } else if matches!(m.finish, Some(FinishReason::Error)) {
                status = "failed";
            }
        }
        Ok(out(status, report))
    }
}

fn non_empty(s: &str) -> Option<&str> {
    let t = s.trim();
    (!t.is_empty()).then_some(t)
}

fn core_err(e: CoreError) -> ToolError {
    match e {
        CoreError::Cancelled => ToolError::Cancelled,
        CoreError::Tool(t) if matches!(&*t, ToolError::Overloaded(_)) => {
            ToolError::Overloaded(t.to_string())
        }
        other => ToolError::Other(other.to_string()),
    }
}

impl NestedTools for TurnNestedTools {
    fn list(&self) -> Vec<ToolSchema> {
        self.resources
            .tool_schemas()
            .into_iter()
            .filter(|s| {
                self.resources
                    .resolve_tool(s.name.as_str())
                    .is_none_or(|r| {
                        r.tool.name() != self.caller
                            && super::turn::messages::tool_visible_by_outcome(
                                s.name.as_str(),
                                r.tool.name(),
                                &self.visibility,
                            )
                    })
            })
            .collect()
    }

    fn namespaces(&self) -> Vec<ToolNamespace> {
        let mut ns = BTreeMap::new();
        for s in self.list() {
            if let Some(n) = self
                .resources
                .resolve_tool(s.name.as_str())
                .and_then(|r| r.namespace().cloned())
            {
                ns.insert(n.name.clone(), n);
            }
        }
        ns.into_values().map(|n| (*n).clone()).collect()
    }

    fn call<'a>(&'a self, name: &'a str, input: Value) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(self.call_inner(name, input))
    }

    fn workspace_state<'a>(&'a self) -> BoxFuture<'a, Result<Option<String>, ToolError>> {
        Box::pin(async move {
            let driver = super::workspace::state(&self.binding, self.session, &self.base.cancel)
                .await
                .map_err(core_err)?;
            let pending = self.stamps.lock().await.clone();
            let emit = super::stream_round::TurnEmit::new(&self.engine, self.claim(), self.session);
            let rev = self
                .engine
                .workspace_watches
                .reconcile(&self.engine.store, &emit, self.session, pending)
                .await
                .map_err(core_err)?;
            Ok(match (driver, rev) {
                (Some(driver), Some(local)) => Some(format!("{driver}:{local}")),
                (Some(driver), None) => Some(driver),
                (None, local) => local.map(|r| format!("{}:{r}", self.session)),
            })
        })
    }

    fn run_agent<'a>(
        &'a self,
        req: NestedAgentRunRequest,
    ) -> BoxFuture<'a, Result<NestedAgentRunOutcome, ToolError>> {
        Box::pin(self.run_agent_inner(req))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use futures::FutureExt as _;
    use std::path::Path;

    fn edit(path: &'static str) -> ResolveEffects {
        Box::new(move || {
            ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent).with_path(
                Path::new("."),
                Some(path),
                true,
                true,
            )
        })
    }

    #[tokio::test]
    async fn nested_edits_wait_for_overlapping_paths_only() {
        let calls = NestedCalls::default();
        let cancel = CancellationToken::new();
        let first = calls.enqueue(ToolCallId::new());
        let overlapping = calls.enqueue(ToolCallId::new());
        let disjoint = calls.enqueue(ToolCallId::new());

        first.prepare(edit("a.txt"));
        first.admit(&cancel).await.unwrap();
        overlapping.prepare(edit("a.txt"));
        let waiting = overlapping.admit(&cancel);
        tokio::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());
        disjoint.prepare(edit("b.txt"));
        disjoint.admit(&cancel).now_or_never().unwrap().unwrap();

        drop(first);
        waiting.now_or_never().unwrap().unwrap();
    }

    #[tokio::test]
    async fn nested_mutation_refreshes_paths_without_losing_started_footprints() {
        let dir = tempfile::tempdir().unwrap();
        let wd = dir.path();
        std::fs::write(wd.join("a.txt"), "").unwrap();
        std::fs::write(wd.join("b.txt"), "").unwrap();
        std::os::unix::fs::symlink("b.txt", wd.join("alias.txt")).unwrap();

        let calls = NestedCalls::default();
        let cancel = CancellationToken::new();
        let reader = calls.enqueue(ToolCallId::new());
        let shell = calls.enqueue(ToolCallId::new());
        let new_target = calls.enqueue(ToolCallId::new());
        let old_target = calls.enqueue(ToolCallId::new());

        let root = wd.to_path_buf();
        reader.prepare(Box::new(move || {
            ToolCallEffects::read_only().with_path(&root, Some("alias.txt"), true, false)
        }));
        reader.admit(&cancel).await.unwrap();
        shell.prepare(Box::new(|| {
            ToolCallEffects::new(EffectClass::ProcessExec, Exclusivity::Concurrent)
        }));
        shell.admit(&cancel).await.unwrap();
        std::os::unix::fs::symlink("a.txt", wd.join("new-alias")).unwrap();
        std::fs::rename(wd.join("new-alias"), wd.join("alias.txt")).unwrap();
        drop(shell);

        let write = |name: &'static str| -> ResolveEffects {
            let root = wd.to_path_buf();
            Box::new(move || {
                ToolCallEffects::new(EffectClass::WorkspaceWrite, Exclusivity::Concurrent)
                    .with_path(&root, Some(name), false, true)
            })
        };
        new_target.prepare(write("a.txt"));
        old_target.prepare(write("b.txt"));
        let write_new = new_target.admit(&cancel);
        let write_old = old_target.admit(&cancel);
        tokio::pin!(write_new, write_old);
        assert!(write_new.as_mut().now_or_never().is_none());
        assert!(write_old.as_mut().now_or_never().is_none());
        drop(reader);
        write_new.now_or_never().unwrap().unwrap();
        write_old.now_or_never().unwrap().unwrap();
    }

    #[tokio::test]
    async fn nested_serial_call_orders_waiting_calls_and_cancellation_releases_it() {
        let calls = NestedCalls::default();
        let cancel = CancellationToken::new();
        let first = calls.enqueue(ToolCallId::new());
        let serial = calls.enqueue(ToolCallId::new());
        let later = calls.enqueue(ToolCallId::new());
        first.prepare(edit("a.txt"));
        first.admit(&cancel).await.unwrap();

        let serial_cancel = CancellationToken::new();
        later.prepare(edit("b.txt"));
        let later_effects = later.admit(&cancel);
        tokio::pin!(later_effects);
        assert!(
            later_effects.as_mut().now_or_never().is_none(),
            "earlier unresolved call"
        );
        {
            serial.prepare(Box::new(|| {
                ToolCallEffects::for_permission(ToolPermission::Mcp)
            }));
            let serial_effects = serial.admit(&serial_cancel);
            tokio::pin!(serial_effects);
            assert!(serial_effects.as_mut().now_or_never().is_none());
            assert!(
                later_effects.as_mut().now_or_never().is_none(),
                "earlier queued barrier"
            );

            serial_cancel.cancel();
            assert!(matches!(serial_effects.await, Err(ToolError::Cancelled)));
        }
        drop(serial);
        later_effects.now_or_never().unwrap().unwrap();
    }
}
