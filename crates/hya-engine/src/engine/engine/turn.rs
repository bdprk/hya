//! Admit turns, apply activation hooks and manage the lifetime of each invocation.
use hya_domain::domain::{
    ActorClaim, AgentName, Event, FinishCause, FinishReason, MessageId, ModelRef, PartId, Role,
    SessionId, ToolCallId, ToolName,
};
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

use super::admission::AdmittedTurn;
use super::locks::lock;
use super::sidecars::{DrivenTurnEnd, FencedSidecars, SidecarHost, start_sidecar};
use super::stream_governor::StepReservation;
use super::turn_end::unstarted_answer;
use super::turn_gate::{TurnLease, scope_held_turn};
use super::{
    AgentSpec, SessionEngine,
    agents::{
        agent_roster, agent_with_bound_skills, agent_with_guidance_layer,
        effective_agent_for_binding_with_sidecar_tools,
    },
    effort::TurnEffortFallback,
};
use crate::core_kernel::{CoreError, kernel::ToolCall};
use crate::engine::bundle_hooks::restricted_sidecar_hooks;
use crate::engine::hooks::{
    HookChain, activation_hook_for, scope_activation_hooks, scope_optional_activation_hooks,
};
use crate::engine::sidecar::SidecarStart;
use crate::engine::{AgentResourcePolicy, TurnBinding};
use crate::tool::{AgentDef, ResolvedTool, deadline, host_runtime::TurnRouteFailureClass};

mod harness;
pub(super) mod messages;
mod model_selection;
pub(super) mod rewrite_host;
mod routes;
use harness::RoundStart;
use messages::binding_recorded;
use routes::core_route_failure_class;
pub use routes::{ExplicitModelRoute, ExplicitModelRouteCandidate, ExplicitTurnRoute};
mod exec;
mod invocation;
mod nested_tools;
use exec::{GateCtx, ToolState, TurnToolGate};
use invocation::TurnContext;

fn spawn_child(
    parent: &TurnContext,
    child: SessionId,
    spec: AgentSpec,
    cancel: CancellationToken,
) -> tokio::task::JoinHandle<Result<FinishReason, CoreError>> {
    let engine = parent.engine.clone();
    let binding = parent.binding.clone();
    tokio::spawn(deadline::inherit(async move {
        engine
            .run_bound_turn(child, &spec, binding, cancel, None)
            .await
    }))
}

pub type DrivenTurnAdmission = Box<
    dyn FnOnce(
            CancellationToken,
        )
            -> Pin<Box<dyn Future<Output = Result<Option<MessageId>, CoreError>> + Send>>
        + Send,
>;

pub struct DrivenTurn {
    pub agent: AgentSpec,
    pub binding: TurnBinding,
    pub resolved: Option<(Arc<[AgentDef]>, AgentResourcePolicy)>,
    pub claim: Option<ActorClaim>,
    pub guidance: Option<Arc<str>>,
    pub route: Option<ExplicitTurnRoute>,
    pub lease: Option<TurnLease>,
    pub admitted_prompt: Option<MessageId>,
}

#[derive(Clone, Debug)]
pub(in crate::engine::engine) struct UserCall {
    pub(in crate::engine::engine) message: MessageId,
    pub(in crate::engine::engine) call: ToolCallId,
    pub(in crate::engine::engine) name: ToolName,
    pub(in crate::engine::engine) input: serde_json::Value,
    pub(in crate::engine::engine) error: Arc<Mutex<Option<String>>>,
}

pub(crate) struct TurnRequestContext<'a> {
    ran_known_tool: Option<&'a mut bool>,
    cancel: CancellationToken,
    external_dirs: &'a [PathBuf],
    guidance: Option<Arc<str>>,
    actor_claim: Option<&'a ActorClaim>,
    explicit_model: Option<ModelRef>,
    explicit_route: Option<ExplicitTurnRoute>,
    lease: Option<TurnLease>,
    admitted_prompt: Option<MessageId>,
    pub(super) user_call: Option<UserCall>,
    step: Option<StepReservation>,
}

impl<'a> TurnRequestContext<'a> {
    pub(crate) fn new(
        cancel: CancellationToken,
        external_dirs: &'a [PathBuf],
        guidance: Option<Arc<str>>,
        actor_claim: Option<&'a ActorClaim>,
        explicit_route: Option<ExplicitTurnRoute>,
    ) -> Self {
        Self {
            cancel,
            external_dirs,
            guidance,
            actor_claim,
            explicit_route,
            explicit_model: None,
            ran_known_tool: None,
            lease: None,
            admitted_prompt: None,
            user_call: None,
            step: None,
        }
    }
    pub(crate) fn with_lease(mut self, l: TurnLease) -> Self {
        self.lease = Some(l);
        self
    }
    pub(crate) fn with_admitted_prompt(mut self, p: Option<MessageId>) -> Self {
        self.admitted_prompt = p;
        self
    }
}

pub(super) enum TurnActivation {
    Root,
    Bound(TurnBinding),
    Resolved {
        binding: TurnBinding,
        agents: Arc<[AgentDef]>,
        resources: AgentResourcePolicy,
        sidecar_tools: Arc<[ResolvedTool]>,
    },
}

impl SessionEngine {
    pub async fn run_turn(
        &self,
        s: SessionId,
        agent: &AgentSpec,
        c: CancellationToken,
    ) -> Result<FinishReason, CoreError> {
        self.ensure_external_turn_allowed(s).await?;
        let req = TurnRequestContext::new(c, &[], None, None, None);
        self.run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Root, req)
            .await
    }

    pub async fn run_headless_lead_turn(
        &self,
        s: SessionId,
        agent: &AgentSpec,
        c: CancellationToken,
        admitted: Option<AdmittedTurn>,
        ran_known_tool: &mut bool,
    ) -> Result<FinishReason, CoreError> {
        self.ensure_external_turn_allowed(s).await?;
        let mut req = TurnRequestContext::new(c, &[], None, None, None);
        if let Some(AdmittedTurn {
            lease,
            prompt,
            step,
        }) = admitted
        {
            req = req.with_admitted_prompt(Some(prompt)).with_lease(lease);
            req.step = step;
        }
        req.ran_known_tool = Some(ran_known_tool);
        self.run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Root, req)
            .await
    }

    pub async fn run_turn_with_external_dirs_and_guidance(
        &self,
        s: SessionId,
        agent: &AgentSpec,
        c: CancellationToken,
        external_dirs: &[PathBuf],
        guidance: Option<Arc<str>>,
        explicit_model: Option<ModelRef>,
    ) -> Result<FinishReason, CoreError> {
        self.ensure_external_turn_allowed(s).await?;
        let mut req = TurnRequestContext::new(c, external_dirs, guidance, None, None);
        req.explicit_model = explicit_model;
        self.run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Root, req)
            .await
    }

    pub async fn run_admitted_turn(
        &self,
        AdmittedTurn {
            lease,
            prompt,
            step,
        }: AdmittedTurn,
        agent: &AgentSpec,
        c: CancellationToken,
        external_dirs: &[PathBuf],
        guidance: Option<Arc<str>>,
        explicit_model: Option<ModelRef>,
    ) -> Result<FinishReason, CoreError> {
        let s = lease.session();
        if let Err(error) = self.ensure_external_turn_allowed(s).await {
            let m = MessageId::new();
            lease.set_message(m, true);
            self.fail_turn_message(None, s, m, &error).await?;
            let res = Err(error);
            lease.record_outcome(&res);
            return res;
        }
        let mut req = TurnRequestContext::new(c, external_dirs, guidance, None, None)
            .with_admitted_prompt(Some(prompt))
            .with_lease(lease);
        (req.explicit_model, req.step) = (explicit_model, step);
        self.run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Root, req)
            .await
    }

    pub async fn run_bound_turn(
        &self,
        s: SessionId,
        agent: &AgentSpec,
        binding: TurnBinding,
        c: CancellationToken,
        guidance: Option<Arc<str>>,
    ) -> Result<FinishReason, CoreError> {
        let req = TurnRequestContext::new(c, &[], guidance, None, None);
        self.run_turn_with_external_dirs_and_claim(s, agent, TurnActivation::Bound(binding), req)
            .await
    }

    pub async fn run_driven_turn(
        &self,
        s: SessionId,
        t: DrivenTurn,
        sc: &FencedSidecars,
        c: CancellationToken,
    ) -> Result<DrivenTurnEnd, CoreError> {
        self.run_driven_turn_with_admission(s, t, sc, None, c, MessageId::new())
            .await
    }

    pub async fn run_driven_turn_with_admission(
        &self,
        session: SessionId,
        turn: DrivenTurn,
        sidecars: &FencedSidecars,
        admission: Option<DrivenTurnAdmission>,
        cancel: CancellationToken,
        message: MessageId,
    ) -> Result<DrivenTurnEnd, CoreError> {
        let DrivenTurn {
            agent,
            binding,
            resolved,
            claim,
            guidance,
            route,
            mut lease,
            mut admitted_prompt,
        } = turn;
        let (Some(claim), Some((agents, resources))) = (claim, resolved) else {
            if let Some(admit) = admission {
                if lease.is_none() && self.draining().is_none() {
                    lease = self.begin_turn(session, &cancel).await?;
                    if lease.is_none() && self.draining().is_none() {
                        return Ok(DrivenTurnEnd::Finished(FinishReason::Cancelled));
                    }
                }
                let admission_cancel = lease
                    .as_ref()
                    .map_or_else(|| cancel.clone(), |lease| lease.bind_cancel(&cancel));
                match admit(admission_cancel).await? {
                    Some(p) => admitted_prompt = Some(p),
                    None => return Ok(DrivenTurnEnd::Skipped),
                }
            }
            let req = TurnRequestContext {
                lease,
                ..TurnRequestContext::new(cancel, &[], guidance, claim.as_ref(), route)
                    .with_admitted_prompt(admitted_prompt)
            };
            return self
                .run_turn_with_message(
                    session,
                    message,
                    &agent,
                    TurnActivation::Bound(binding),
                    req,
                )
                .await
                .map(DrivenTurnEnd::Finished);
        };
        let lease = match lease {
            Some(l) => l,
            None => match self.begin_turn(session, &cancel).await? {
                Some(l) => l,
                None => {
                    return self
                        .end_queued_turn(
                            session,
                            message,
                            Some(&claim),
                            admitted_prompt.is_some(),
                            &cancel,
                        )
                        .await
                        .map(DrivenTurnEnd::Finished);
                }
            },
        };
        // A fenced write under an invalid claim is rejected, so no answer is written.
        self.validate_actor_claim(Some(&claim)).await?;
        let (ap, caller_cancel) = (admitted_prompt.is_some(), cancel);
        let cancel = lease.bind_cancel(&caller_cancel);
        let host = SidecarHost {
            environment: self.sidecar_environment.as_ref(),
            claims: self.store.as_ref(),
        };
        let (tools, hooks, loss) = match host
            .ensure_fenced_sidecar(session, &binding, &agent.name, claim, sidecars, &cancel)
            .await
        {
            Ok(kept) => kept.unwrap_or_else(|| (Arc::from([]), None, None)),
            Err(e) => {
                return self
                    .end_unstarted_turn(lease, message, ap, &claim, &caller_cancel, Err(e))
                    .await
                    .map(DrivenTurnEnd::Finished);
            }
        };
        if loss.as_ref().is_some_and(CancellationToken::is_cancelled) {
            let end = sidecars.terminate_lost(claim).await;
            self.end_unstarted_turn(
                lease,
                message,
                ap,
                &claim,
                &caller_cancel,
                Ok(FinishReason::Cancelled),
            )
            .await?;
            return Ok(end);
        }
        if let Some(admit) = admission {
            match admit(cancel.clone()).await {
                Ok(Some(p)) => admitted_prompt = Some(p),
                Ok(None) => return Ok(DrivenTurnEnd::Skipped),
                Err(e) => {
                    return self
                        .end_unstarted_turn(lease, message, ap, &claim, &caller_cancel, Err(e))
                        .await
                        .map(DrivenTurnEnd::Finished);
                }
            }
        }
        let turn_cancel = cancel.child_token();
        let req = TurnRequestContext {
            lease: Some(lease),
            ..TurnRequestContext::new(turn_cancel.clone(), &[], guidance, Some(&claim), route)
                .with_admitted_prompt(admitted_prompt)
        };
        let act = TurnActivation::Resolved {
            binding,
            agents,
            resources,
            sidecar_tools: tools,
        };
        let run = self.run_turn_with_message(session, message, &agent, act, req);
        let mut run = Box::pin(async move {
            match hooks {
                Some(h) => scope_activation_hooks(session, h, run).await,
                None => run.await,
            }
        });
        let lost = async {
            match &loss {
                Some(t) => t.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let end = tokio::select! {
            biased;
            () = lost => { turn_cancel.cancel(); let _ = run.await; Ok(DrivenTurnEnd::SidecarLost) }
            out = &mut run => out.map(DrivenTurnEnd::Finished),
        };
        if matches!(end, Ok(DrivenTurnEnd::SidecarLost)) {
            return Ok(sidecars.terminate_lost(claim).await);
        }
        end
    }

    /// End a leased turn that failed before it started, answering its
    /// admitted prompt (`ap`) as the closing path of a started turn would.
    async fn end_unstarted_turn(
        &self,
        lease: TurnLease,
        message: MessageId,
        ap: bool,
        claim: &ActorClaim,
        caller_cancel: &CancellationToken,
        outcome: Result<FinishReason, CoreError>,
    ) -> Result<FinishReason, CoreError> {
        lease.set_message(message, ap);
        self.end_leased_turn(
            lease,
            message,
            Some(claim),
            caller_cancel,
            caller_cancel,
            None,
            outcome,
        )
        .await
    }

    async fn end_queued_turn(
        &self,
        s: SessionId,
        message: MessageId,
        claim: Option<&ActorClaim>,
        ap: bool,
        cancel: &CancellationToken,
    ) -> Result<FinishReason, CoreError> {
        if ap {
            let cause = if cancel.is_cancelled() {
                Some(FinishCause::UserCancel)
            } else {
                self.draining()
            };
            let evs = unstarted_answer(s, message, FinishReason::Cancelled, cause, None);
            self.emit_batch_for_actor(claim, s, evs).await?;
        }
        Ok(FinishReason::Cancelled)
    }

    pub(super) async fn run_turn_with_external_dirs_and_claim(
        &self,
        session: SessionId,
        agent: &AgentSpec,
        activation: TurnActivation,
        request: TurnRequestContext<'_>,
    ) -> Result<FinishReason, CoreError> {
        let message = request
            .user_call
            .as_ref()
            .map_or_else(MessageId::new, |c| c.message);
        self.run_turn_with_message(session, message, agent, activation, request)
            .await
    }

    async fn run_turn_with_message(
        &self,
        session: SessionId,
        message: MessageId,
        agent: &AgentSpec,
        activation: TurnActivation,
        mut request: TurnRequestContext<'_>,
    ) -> Result<FinishReason, CoreError> {
        let lease = match request.lease.take() {
            Some(l) if l.session() == session => l,
            Some(_) => {
                return Err(CoreError::Invalid(
                    "turn lease belongs to another session".into(),
                ));
            }
            None => match self.begin_turn(session, &request.cancel).await? {
                Some(l) => l,
                None => {
                    return self
                        .end_queued_turn(
                            session,
                            message,
                            request.actor_claim,
                            request.admitted_prompt.is_some(),
                            &request.cancel,
                        )
                        .await;
                }
            },
        };
        lease.set_message(message, request.admitted_prompt.is_some());
        let caller_cancel = request.cancel.clone();
        let _visitor_guard = if let Some((_, revoked)) = &self.visitor {
            let (revoked, run, done) = (
                revoked.clone(),
                caller_cancel.clone(),
                CancellationToken::new(),
            );
            let guard = done.clone().drop_guard();
            tokio::spawn(async move {
                tokio::select! {
                    () = revoked.cancelled() => run.cancel(),
                    () = done.cancelled() => {},
                }
            });
            Some(guard)
        } else {
            None
        };
        request.cancel = lease.bind_cancel(&caller_cancel);
        let (actor_claim, cancel, explicit_route) = (
            request.actor_claim,
            request.cancel.clone(),
            request.explicit_route.clone(),
        );
        let outcome = scope_held_turn(
            session,
            self.run_claimed_turn(session, message, agent, activation, &lease, request),
        )
        .await;
        self.end_leased_turn(
            lease,
            message,
            actor_claim,
            &caller_cancel,
            &cancel,
            explicit_route.as_ref(),
            outcome,
        )
        .await
    }

    /// Close the turn's message for `outcome`, finalize its route and publish
    /// the outcome, then release the lease.
    #[allow(clippy::too_many_arguments)]
    async fn end_leased_turn(
        &self,
        lease: TurnLease,
        message: MessageId,
        actor_claim: Option<&ActorClaim>,
        caller_cancel: &CancellationToken,
        cancel: &CancellationToken,
        explicit_route: Option<&ExplicitTurnRoute>,
        mut outcome: Result<FinishReason, CoreError>,
    ) -> Result<FinishReason, CoreError> {
        let session = lease.session();
        let cause = lock(&self.turn_gate.state)
            .active
            .get(&session)
            .and_then(|t| t.cause)
            .or_else(|| {
                caller_cancel
                    .is_cancelled()
                    .then_some(FinishCause::UserCancel)
            });
        if matches!(outcome, Err(CoreError::Cancelled)) && cause == Some(FinishCause::Shutdown) {
            outcome = Ok(FinishReason::Cancelled);
        }
        let outcome = async {
            match &outcome {
                Ok(FinishReason::Cancelled) | Err(CoreError::Cancelled) => {
                    self.close_turn_message(
                        actor_claim,
                        session,
                        message,
                        FinishReason::Cancelled,
                        cause,
                    )
                    .await?;
                }
                Err(e) => {
                    self.fail_turn_message(actor_claim, session, message, e)
                        .await?
                }
                Ok(_) => {}
            }
            if let Some(route) = explicit_route {
                let f = match &outcome {
                    Ok(FinishReason::Cancelled) => Some(if cancel.is_cancelled() {
                        TurnRouteFailureClass::Cancelled
                    } else {
                        TurnRouteFailureClass::Aborted
                    }),
                    Err(e) => Some(core_route_failure_class(e, cancel)),
                    Ok(_) => None,
                };
                if let Some(f) = f {
                    route.finalize(Some(f))?;
                }
            }
            outcome
        }
        .await;
        lease.record_outcome(&outcome);
        drop(lease);
        outcome
    }

    pub(crate) async fn fall_back_from_missing_agent(
        &self,
        s: SessionId,
        rec: Option<&AgentName>,
        b: &TurnBinding,
    ) -> Result<bool, CoreError> {
        let Some(rec) = rec else { return Ok(false) };
        if b.resolve_agent(rec.as_str()).is_some() {
            return Ok(false);
        }
        let fb = b.agent_catalog().default_agent_id();
        if fb == rec.as_str() || b.resolve_agent(fb).is_none() {
            return Ok(false);
        }
        tracing::warn!(session = %s, recorded_agent = %rec, %fb, "stored session agent is not in the catalog; continuing as fallback agent");
        self.emit(
            s,
            Event::AgentSwitched {
                session: s,
                agent: AgentName::new(fb),
            },
        )
        .await?;
        Ok(true)
    }

    async fn run_user_call(
        &self,
        ctx: GateCtx<'_>,
        uc: UserCall,
        step: Option<StepReservation>,
    ) -> Result<FinishReason, CoreError> {
        let _step = match self.admit_step(step, ctx.depth, &ctx.cancel).await {
            Ok(p) => p,
            Err(CoreError::Cancelled) => return Ok(FinishReason::Cancelled),
            Err(e) => return Err(e),
        };
        let part = PartId::new();
        ctx.emit_batch(vec![
            binding_recorded(
                ctx.session,
                ctx.message,
                ctx.binding.generation(),
                (String::new(), String::new()),
            ),
            Event::StepStarted {
                session: ctx.session,
                message: ctx.message,
                step: 0,
                view: None,
            },
            Event::ToolInputStart {
                session: ctx.session,
                message: ctx.message,
                part,
                call: uc.call,
                name: uc.name.clone(),
            },
        ])
        .await?;
        let mut ts = ToolState::default();
        let mut gate = TurnToolGate {
            ctx,
            state: &mut ts,
        };
        gate.begin_step(0, None);
        let tc = ToolCall {
            part,
            call: uc.call,
            name: uc.name.as_str().to_string(),
            input: uc.input,
            raw_input: None,
        };
        let res = gate.execute_step(vec![tc], Vec::new(), true).await;
        let cp = gate.end_step().await;
        if ctx.cancel.is_cancelled() {
            ts.shell_jobs.close();
            ts.shell_jobs.wait().await;
        }
        match res {
            Err(CoreError::Cancelled) if ctx.cancel.is_cancelled() => {}
            o => {
                o?;
                cp?;
            }
        }
        let finish = if ctx.cancel.is_cancelled() {
            FinishReason::Cancelled
        } else if !ts.last_outcome.0 {
            if let Some(e) = ts.last_outcome.1 {
                *lock(&uc.error) = Some(e);
            }
            FinishReason::Error
        } else {
            FinishReason::Stop
        };
        self.emit_for_actor(
            ctx.claim(),
            ctx.session,
            Event::StepFinished {
                session: ctx.session,
                message: ctx.message,
                step: 0,
                finish,
                error: None,
            },
        )
        .await?;
        if finish != FinishReason::Cancelled {
            return self
                .end_turn_message(
                    ctx.claim(),
                    ctx.session,
                    ctx.message,
                    finish,
                    None,
                    None,
                    None,
                )
                .await;
        }
        Ok(finish)
    }

    async fn run_claimed_turn(
        &self,
        session: SessionId,
        message: MessageId,
        agent: &AgentSpec,
        activation: TurnActivation,
        lease: &TurnLease,
        req: TurnRequestContext<'_>,
    ) -> Result<FinishReason, CoreError> {
        let TurnRequestContext {
            cancel,
            external_dirs,
            guidance,
            actor_claim,
            explicit_route,
            explicit_model,
            ran_known_tool,
            user_call,
            step,
            ..
        } = req;
        self.validate_actor_claim(actor_claim).await?;
        let mut proj = self.store.read_projection_core(session).await?;
        let lost: Vec<Event> = proj
            .session
            .jobs
            .values()
            .filter(|j| j.running() && !self.job_hub().owns(session, &j.id))
            .map(|j| Event::JobFinished {
                session,
                id: j.id.clone(),
                exit_code: None,
                reason: hya_domain::domain::JobEndReason::Lost,
            })
            .collect();
        if !lost.is_empty() {
            self.emit_batch_for_actor(actor_claim, session, lost)
                .await?;
            proj = self.store.read_projection_core(session).await?;
        }
        let (cat_gen, is_uc) = (self.catalog_input_generation(), user_call.is_some());
        let (binding, resolved, root_sc_tools, mut sc_handle, overlays) = match activation {
            TurnActivation::Root => {
                let b = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(FinishReason::Cancelled),
                    b = self.prepare_turn_runtime(lease) => b?,
                };
                if self
                    .fall_back_from_missing_agent(session, proj.session.agent.as_ref(), &b)
                    .await?
                {
                    proj = self.store.read_projection_core(session).await?;
                }
                let sid = proj.session.agent.as_ref().unwrap_or(&agent.name).as_str();
                let h = if is_uc || self.visitor.is_some() {
                    None
                } else {
                    start_sidecar(
                        self.sidecar_environment.as_ref(),
                        &b,
                        sid,
                        SidecarStart::transient(),
                        true,
                        &cancel,
                    )
                    .await?
                };
                let t = h
                    .as_ref()
                    .map_or_else(|| Arc::from([]), |h| h.tool_bindings());
                (b, None, t, h, self.visitor.is_none())
            }
            TurnActivation::Bound(b) => (b, None, Arc::from([]), None, false),
            TurnActivation::Resolved {
                binding,
                agents,
                resources,
                sidecar_tools,
            } => (
                binding,
                Some((agents, resources, sidecar_tools)),
                Arc::from([]),
                None,
                false,
            ),
        };
        let turn_gen = self.generation_for_session(Some(session));
        lease.set_binding(binding.clone());
        self.note_scope_binding(session, binding.scope().key());
        let _service_handoff = self.scope_service_handoff(session, &binding);
        let workspace = self
            .session_workspace(session, &proj, binding.workdir())
            .await?;
        let sc_hooks = sc_handle
            .as_ref()
            .and_then(|h| h.hook_dispatcher())
            .map(restricted_sidecar_hooks);
        let bound_agent = proj
            .session
            .agent
            .clone()
            .unwrap_or_else(|| agent.name.clone());
        let mut bound_hooks = if self.visitor.is_some() {
            Vec::new()
        } else {
            self.capture_session_bundle_hooks(session, &binding, bound_agent.as_str())
                .await;
            binding.bundle_hooks_for_agent(bound_agent.as_str())
        };
        if let Some(h) = &sc_hooks {
            bound_hooks.extend(h.entries().iter().cloned());
        }
        if !overlays
            && !bound_hooks.is_empty()
            && let Some(inh) = activation_hook_for(session)
        {
            bound_hooks.extend(inh.entries().iter().cloned());
        }
        let act_hooks = (!bound_hooks.is_empty())
            .then(|| Arc::new(HookChain::new(bound_hooks).with_scope_pin(binding.scope_pin())));
        let sc_loss = sc_handle.as_ref().and_then(|h| h.loss_token());
        let post_ack = async {
            if !is_uc {
                self.apply_turn_admission_hooks(session, bound_agent.clone(), actor_claim, &cancel)
                    .await?;
            }
            let g_text = (!is_uc).then_some(guidance.as_deref()).flatten();
            // A spawned session never holds a tool its spawners were refused.
            let inherited = self
                .inherited_tool_denials(proj.session.parent, bound_agent.as_str(), &binding)
                .await?;
            let (live_agent, agents, resources) = match resolved {
                Some((agents, policy, tools)) => {
                    let policy = policy.with_inherited_denials(inherited);
                    let res = binding
                        .compile_agent_resources_with_sidecar_tools(&policy, &tools)
                        .map_err(CoreError::bundle)?;
                    let a = agent_with_bound_skills(
                        agent_with_guidance_layer(agent.clone(), g_text),
                        res.as_ref(),
                    );
                    (a, agents, res)
                }
                None => {
                    let build = || {
                        let (a, res) = effective_agent_for_binding_with_sidecar_tools(
                            agent,
                            bound_agent.as_str(),
                            &binding,
                            g_text,
                            &root_sc_tools,
                            &inherited,
                        )?;
                        Ok((a, agent_roster(&binding, bound_agent.as_str())?, res))
                    };
                    if g_text.is_none() && root_sc_tools.is_empty() && inherited.is_empty() {
                        self.turn_caches
                            .agent(agent, bound_agent.as_str(), &binding, build)?
                    } else {
                        build()?
                    }
                }
            };
            let (agents, resources) = if let Some((tools, revoked)) = &self.visitor {
                if revoked.is_cancelled() {
                    return Ok(FinishReason::Cancelled);
                }
                (Arc::from([]), tools.clone())
            } else {
                (agents, resources)
            };
            let mut effort_fb = TurnEffortFallback::default();
            let agents = if is_uc || agents.is_empty() {
                agents
            } else {
                self.annotate_agent_efforts_with(
                    agents,
                    Some(&binding),
                    Some((session, &mut effort_fb)),
                )
                .await?
            };
            let (agent_attr, model_attr) = if is_uc {
                drop(proj);
                (None, None)
            } else {
                let m = self.requested_turn_model(
                    &turn_gen,
                    overlays.then_some(&binding),
                    bound_agent.as_str(),
                    explicit_model.as_ref(),
                    &proj,
                    &live_agent,
                );
                drop(proj);
                (Some(bound_agent), Some(m))
            };
            let before = if self.visitor.is_some() {
                Ok(None)
            } else {
                super::workspace::checkpoint(&binding, session, message, "before", &cancel).await
            };
            let guard = self.turn_gate.message_guard(session).await;
            if cancel.is_cancelled() {
                return Ok(FinishReason::Cancelled);
            }
            let mut events = vec![Event::MessageStarted {
                session,
                message,
                role: Role::Assistant,
                agent: agent_attr,
                model: model_attr,
            }];
            events.extend(before?);
            let started = self.commit_events(actor_claim, session, events).await?;
            drop(guard);
            self.emit_committed(started).await;
            let proj = self.store.read_projection_core(session).await?;
            let parent_session = proj.session.parent;
            let depth = match parent_session {
                Some(p) => self.session_lineage(p).await?.1 + 1,
                None => 0,
            };
            let tc = Arc::new(TurnContext {
                engine: self.clone(),
                spawn_child,
                session,
                message,
                binding,
                resources,
                agents,
                agent: live_agent.clone(),
                external_dirs: external_dirs.into(),
                workspace,
                actor_claim: actor_claim.copied(),
                guidance,
                cancel: cancel.clone(),
                depth,
            });
            tc.perm(activation_hook_for(session).as_ref())
                .await?
                .generation();
            let mut rounds = Box::pin(async {
                if let Some(uc) = user_call {
                    drop(proj);
                    let gctx = GateCtx {
                        tc: &tc,
                        parent_session,
                        offered: &[],
                        own_call: true,
                        preview: None,
                    };
                    return self.run_user_call(gctx, uc, step).await;
                }

                let start = RoundStart {
                    tc,
                    base_agent: &live_agent,
                    rebind: overlays.then_some((cat_gen, agent, root_sc_tools, sc_hooks)),
                    explicit_model: explicit_model.as_ref(),
                    explicit_route: explicit_route.as_ref(),
                    ran_known_tool,
                    reserved_step: step,
                    effort_fb,
                    turn_gen: &turn_gen,
                };
                self.drive_rounds(start, proj).await
            });
            match sc_loss {
                Some(loss) => tokio::select! {
                    biased;
                    () = loss.cancelled() => { cancel.cancel(); rounds.await?; Err(CoreError::Cancelled) }
                    out = &mut rounds => out,
                },
                None => rounds.await,
            }
        };
        let outcome = if overlays {
            scope_optional_activation_hooks(session, act_hooks, post_ack).await
        } else if let Some(h) = act_hooks {
            scope_activation_hooks(session, h, post_ack).await
        } else {
            post_ack.await
        };
        if let Some(mut h) = sc_handle.take() {
            if matches!(
                &outcome,
                Ok(FinishReason::Stop | FinishReason::Length | FinishReason::Refusal)
            ) {
                // The answer is already finished, so a teardown failure cannot change the outcome.
                if let Err(e) = h.shutdown().await {
                    tracing::warn!(%session, %e, "sidecar did not shut down cleanly; terminating it");
                    let _ = h.terminate().await;
                }
            } else {
                let _ = h.terminate().await;
            }
        }
        outcome
    }
}
