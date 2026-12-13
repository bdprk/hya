use std::sync::Arc;
use std::time::Duration;

use hya_native_v3_wire::domain::{
    ActorClaim, Event, FinishCause, FinishReason, MessageId, PartProjection, Role, SessionId,
    TokenUsage, ToolPartState,
};

use super::{SessionEngine, tool_completion::lock};
use crate::core_kernel::CoreError;
use crate::engine::hooks::{HeadlessRunPhase, NativeHeadlessRunInput, NativeTurnStopInput};

pub const DRAIN_DEADLINE: Duration = Duration::from_secs(5);
const MAX_ERROR_TEXT: usize = 2_000;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TurnDrainReport {
    pub cancelled: Vec<SessionId>,
    pub stragglers: Vec<SessionId>,
}

pub(crate) fn error_cause(e: &CoreError) -> Option<FinishCause> {
    matches!(e, CoreError::Provider(_)).then_some(FinishCause::ProviderError)
}

pub(crate) fn error_code(e: &CoreError) -> &'static str {
    use crate::engine::ModelFailureClass as C;
    match e {
        CoreError::ProjectUntrusted(_) => "project_untrusted",
        CoreError::Provider(p) if C::of(p) == C::Auth => "provider_auth",
        CoreError::Provider(_) => "provider_error",
        CoreError::Tool(t) if matches!(&**t, crate::tool::ToolError::Overloaded(_)) => "overloaded",
        CoreError::Tool(_) => "tool_error",
        CoreError::Store(_) => "store_error",
        CoreError::Bundle(_) => "bundle_error",
        CoreError::RuntimeRefresh(_) => "runtime_refresh_error",
        CoreError::Cancelled => "cancelled",
        CoreError::AgentDefinitionMissing { .. } => "agent_definition_missing",
        CoreError::Invalid(_) | CoreError::BundleRefresh(_) => "invalid",
        CoreError::TurnAlreadyActive { .. } => "turn_already_active",
        CoreError::BundleRuntime { source, .. } => error_code(source),
    }
}

pub(crate) fn error_text(e: &CoreError) -> String {
    let t = e.to_string();
    if t.len() <= MAX_ERROR_TEXT {
        return t;
    }
    let end = (0..=MAX_ERROR_TEXT)
        .rev()
        .find(|&i| t.is_char_boundary(i))
        .unwrap_or(0);
    format!("{}…", &t[..end])
}

pub(crate) fn unstarted_answer(
    session: SessionId,
    message: MessageId,
    finish: FinishReason,
    cause: Option<FinishCause>,
    error: Option<Event>,
) -> Vec<Event> {
    let mut evs = vec![Event::MessageStarted {
        session,
        message,
        role: Role::Assistant,
        agent: None,
        model: None,
    }];
    evs.extend(error);
    evs.push(Event::MessageFinished {
        session,
        message,
        role: Role::Assistant,
        finish,
        tokens: None,
        cause,
    });
    evs
}

impl SessionEngine {
    pub(crate) async fn fail_turn_message(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        m: MessageId,
        e: &CoreError,
    ) -> Result<(), CoreError> {
        self.end_turn_message(
            claim,
            s,
            m,
            FinishReason::Error,
            error_cause(e),
            None,
            Some(e),
        )
        .await
        .map(drop)
    }

    pub fn cancel_turn_with_id(&self, s: SessionId, c: FinishCause, turn_id: &str) -> bool {
        self.turn_gate
            .cancel_where(s, c, |t| t.turn_id.to_string() == turn_id)
    }

    pub fn cancel_turn(&self, s: SessionId, c: FinishCause) -> bool {
        let cancelled = self.turn_gate.cancel_where(s, c, |_| true);
        if c == FinishCause::UserCancel
            && self
                .turn_gate
                .bundle_sessions
                .known_root(s)
                .is_none_or(|r| r == s)
        {
            self.mark_rebind_on_next_start(s);
        }
        cancelled
    }
    pub fn cancel_user_turn(&self, s: SessionId) -> bool {
        self.cancel_turn(s, FinishCause::UserCancel)
    }
    pub fn cancel_user_turn_matching(&self, s: SessionId, m: MessageId) -> bool {
        let cancelled = self
            .turn_gate
            .cancel_where(s, FinishCause::UserCancel, |t| t.message == Some(m));
        if cancelled
            && self
                .turn_gate
                .bundle_sessions
                .known_root(s)
                .is_none_or(|r| r == s)
        {
            self.mark_rebind_on_next_start(s);
        }
        cancelled
    }

    fn active_leases(&self) -> Vec<(SessionId, u64)> {
        lock(&self.turn_gate.state)
            .active
            .iter()
            .map(|(&s, t)| (s, t.id))
            .collect()
    }

    pub async fn stop_user_turn(&self, s: SessionId) -> bool {
        self.stop_user_turn_inner(s, true, self.active_leases())
            .await
    }

    pub fn finish_user_stop(
        self: &Arc<Self>,
        s: SessionId,
    ) -> impl Future<Output = ()> + Send + 'static {
        let (leases, e) = (self.active_leases(), self.clone());
        async move {
            e.stop_user_turn_inner(s, false, leases).await;
        }
    }

    async fn stop_user_turn_inner(
        &self,
        s: SessionId,
        root: bool,
        leases: Vec<(SessionId, u64)>,
    ) -> bool {
        let mut c = match self.session_hook_dispatcher(s) {
            Some(h) => {
                h.turn_stop(NativeTurnStopInput {
                    session: s,
                    cause: FinishCause::UserCancel,
                })
                .await
            }
            None => false,
        };
        if root {
            c |= self.cancel_user_turn(s);
        }
        for (a, id) in leases {
            if a != s && self.descends_from(a, s).await {
                c |= self
                    .turn_gate
                    .cancel_where(a, FinishCause::UserCancel, |t| t.id == id);
            }
        }
        c
    }

    async fn descends_from(&self, session: SessionId, ancestor: SessionId) -> bool {
        let mut cur = session;
        for _ in 0..1024 {
            let parent = match self.store.cached_parent(cur) {
                Some(p) => Ok(p),
                None => self
                    .store
                    .read_projection_core(cur)
                    .await
                    .map(|p| p.session.parent),
            };
            match parent {
                Ok(Some(p)) if p == ancestor => return true,
                Ok(Some(p)) => cur = p,
                Ok(None) => return false,
                Err(error) => {
                    tracing::warn!(%session, %error, "user stop could not read a session's parent");
                    return false;
                }
            }
        }
        false
    }

    pub async fn headless_run_lines(
        &self,
        session: SessionId,
        phase: HeadlessRunPhase,
    ) -> Vec<String> {
        match self.session_hook_dispatcher(session) {
            Some(h) => {
                h.headless_run(NativeHeadlessRunInput { session, phase })
                    .await
            }
            None => Vec::new(),
        }
    }

    pub async fn wait_turn_idle(&self, s: SessionId, d: Duration) -> bool {
        let dl = tokio::time::Instant::now() + d;
        self.turn_gate
            .wait_until(dl, |st| !st.active.contains_key(&s))
            .await
    }
    pub fn draining(&self) -> Option<FinishCause> {
        lock(&self.turn_gate.state).draining
    }
    pub fn drain_cause(&self) -> Option<FinishCause> {
        self.draining()
    }
    pub fn begin_drain(&self, c: FinishCause) -> Vec<SessionId> {
        self.turn_gate.begin_drain(c)
    }

    pub async fn drain_turns(&self, cause: FinishCause, deadline: Duration) -> TurnDrainReport {
        let cancelled = self.turn_gate.begin_drain(cause);
        let dl = tokio::time::Instant::now() + deadline;
        if self
            .turn_gate
            .wait_until(dl, |st| st.active.is_empty())
            .await
        {
            return TurnDrainReport {
                cancelled,
                stragglers: Vec::new(),
            };
        }
        let stragglers = self.turn_gate.active_sessions();
        for &s in &stragglers {
            let msg = lock(&self.turn_gate.state)
                .active
                .get(&s)
                .and_then(|t| t.message);
            if let Some(m) = msg {
                if let Err(error) = self
                    .close_turn_message(None, s, m, FinishReason::Cancelled, Some(cause))
                    .await
                {
                    tracing::error!(session = %s, %error, "turn drain failed");
                }
            } else if let Ok(envs) = self
                .store
                .close_open_turns(s, cause, "stopped: the drain deadline passed")
                .await
            {
                self.publish_envelopes(envs);
            }
        }
        TurnDrainReport {
            cancelled,
            stragglers,
        }
    }

    pub(crate) async fn close_turn_message(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        m: MessageId,
        f: FinishReason,
        c: Option<FinishCause>,
    ) -> Result<(), CoreError> {
        self.end_turn_message(claim, s, m, f, c, None, None)
            .await
            .map(drop)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn end_turn_message(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        m: MessageId,
        finish: FinishReason,
        cause: Option<FinishCause>,
        tokens: Option<TokenUsage>,
        error: Option<&CoreError>,
    ) -> Result<FinishReason, CoreError> {
        // A cancelled turn with a driver still needs a cancelled finish. Workspace::run
        // checks the token before dispatch. Leave the message lock free during the call.
        let workspace = lock(&self.turn_gate.state)
            .active
            .get(&s)
            .filter(|t| t.message == Some(m))
            .and_then(|t| Some((t.binding.clone()?, t.cancel.clone())));
        let mut interrupted = false;
        let after = if let Some((binding, cancel)) = workspace {
            match super::workspace::checkpoint(&binding, s, m, "after", &cancel).await {
                Ok(event) => event,
                Err(CoreError::Cancelled) => {
                    interrupted = true;
                    None
                }
                Err(e) => {
                    // The turn must still finish. An unmatched start blocks restoration.
                    tracing::warn!(session = %s, "workspace checkpoint failed: {e}");
                    None
                }
            }
        } else {
            None
        };
        let guard = self.turn_gate.message_guard(s).await;
        // The driver may have waited while a cancel or drain was accepted.
        let (ap, cancelled) = {
            let state = lock(&self.turn_gate.state);
            let turn = state.active.get(&s).filter(|t| t.message == Some(m));
            (
                turn.is_some_and(|t| t.answers_prompt),
                turn.filter(|_| interrupted)
                    .map(|t| t.cause.unwrap_or(FinishCause::UserCancel)),
            )
        };
        let (finish, cause) = match cancelled {
            Some(c) if error.is_none() && finish != FinishReason::Cancelled => {
                (FinishReason::Cancelled, Some(c))
            }
            _ => (finish, cause),
        };
        let proj = self.store.read_projection_core(s).await?;
        let err_ev = error.map(|e| Event::Error {
            session: Some(s),
            code: error_code(e).to_string(),
            message: error_text(e),
            failed_message: Some(m),
        });
        let Some(entry) = proj.session.messages.iter().find(|e| e.id == m) else {
            if ap {
                let evs = unstarted_answer(s, m, finish, cause, err_ev);
                let envs = self.commit_events(claim, s, evs).await?;
                drop(guard);
                self.publish_envelopes(envs);
            }
            return Ok(finish);
        };
        if let Some(recorded) = entry.finish {
            return Ok(recorded);
        }
        let mut recorded = match err_ev {
            Some(ev) => self
                .commit_events(claim, s, vec![ev])
                .await
                .unwrap_or_else(|e| {
                    tracing::warn!(session = %s, "turn error record was not appended: {e:#}");
                    Vec::new()
                }),
            None => Vec::new(),
        };
        let (reason, code) = match finish {
            FinishReason::Error => (
                "the turn failed before this tool call finished",
                "TURN_FAILED",
            ),
            FinishReason::Refusal => ("not run: the model refused", "REFUSED"),
            _ => (
                "cancelled: the turn stopped before this tool call finished",
                "CANCELLED",
            ),
        };
        let mut evs: Vec<_> = entry
            .parts
            .iter()
            .filter_map(|p| match p {
                PartProjection::Tool {
                    id,
                    call,
                    state: ToolPartState::Pending { .. } | ToolPartState::Running { .. },
                    ..
                } => Some(Event::ToolError {
                    session: s,
                    message: m,
                    part: *id,
                    call: *call,
                    message_text: reason.to_string(),
                    value: Some(serde_json::json!({ "code": code })),
                    authorization: None,
                }),
                _ => None,
            })
            .collect();
        evs.extend(after);
        evs.push(Event::MessageFinished {
            session: s,
            message: m,
            role: Role::Assistant,
            finish,
            tokens,
            cause,
        });
        let fin = self.commit_events(claim, s, evs).await;
        drop(guard);
        match fin {
            Ok(envs) => {
                recorded.extend(envs);
                self.publish_envelopes(recorded);
                Ok(finish)
            }
            Err(e) => {
                self.publish_envelopes(recorded);
                Err(e)
            }
        }
    }
}
