use std::collections::HashMap;
use std::future::Future;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use hya_native_v3_wire::domain::context::ReasoningReplayPolicy;
use hya_native_v3_wire::domain::context_tokens::TokenAccounting;
use hya_native_v3_wire::domain::{
    ActorClaim, AgentName, ConfigGeneration, Event, FinishCause, FinishReason, MessageId, ModelRef,
    PartId, PartProjection, Projection, Role, SessionId, TokenUsage, ToolCallId, ToolName,
    ToolSchema,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::stream_governor::{Permit, Resource, StepReservation};
use super::stream_round::TurnEmit;
use super::tool_completion::lock;
use super::turn_end::unstarted_answer;
use super::turn_gate::{AdmittedTurn, TurnLease, scope_held_turn};
use super::{
    AgentSpec, SessionEngine, TurnEffortFallback, agent_roster, agent_with_bound_skills,
    agent_with_guidance_layer, effective_agent_for_binding_with_sidecar_tools, session_workdir,
};
use crate::core_kernel::CoreError;
use crate::core_kernel::kernel::request::{RenderedTranscriptCache, RequestTokenEstimate};
use crate::core_kernel::kernel::{self, Failure, Harness, Round, ToolCall, ToolGate, View};
use crate::engine::bundle_hooks::restricted_sidecar_hooks;
use crate::engine::hooks::chat_params::ChatParamsEdits;
use crate::engine::hooks::{
    ChatParamsContext, HookChain, HookPoint, ModelFailureClass, NativeModelFallbackInput,
    NativeProviderAccountSelectInput, NativeProviderAttemptError, NativeProviderAttemptObservation,
    ToolVisibilityInput, ToolVisibilityOutcome, activation_hook_for, replace_activation_hooks,
    scope_activation_hooks, scope_optional_activation_hooks,
};
use crate::engine::prompt::{
    PromptEnv, discover_context_files_async, render_environment_and_context, today,
};
use crate::engine::runtime_registry::{BundleSourceIdentity, CompiledResourceView};
use crate::engine::sidecar::{SidecarEnvironment, SidecarHandle, SidecarStart};
use crate::engine::{AgentResourcePolicy, TurnBinding};
use crate::provider::http::RequestBodyCache;
use crate::provider::router::{BatchEventStream, CompletionRequestView, ResolvedRoute};
use crate::provider::{
    Capabilities, CompletionRequest, ProviderError, ProviderRetryClass, ProviderRouter,
    ReasoningEffort,
};
use crate::tool::deadline::{self, Stage};
use crate::tool::host_runtime::{TurnRouteFailureClass, TurnRouteOutcome};
use crate::tool::rewrite::RewriteCtx;
use crate::tool::{AgentDef, ResolvedTool, ToolError};

pub(super) mod exec;
pub(super) use exec as tool_gate;
use exec::{GateCtx, ToolState, TurnContext, TurnToolGate};

const MODEL_FALLBACK_MAX_ATTEMPTS: usize = 8;
const ACCOUNT_FAILOVER_MAX_ATTEMPTS: usize = 8;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExplicitModelRouteCandidate {
    pub model: ModelRef,
    pub reasoning: ReasoningEffort,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExplicitModelRoute {
    pub candidates: Arc<[ExplicitModelRouteCandidate]>,
    pub selected_index: usize,
}

#[derive(Default)]
struct ExplicitRouteState {
    step: u32,
    candidate_index: Option<usize>,
    pending_failure: Option<TurnRouteFailureClass>,
    outcomes: Vec<TurnRouteOutcome>,
}

#[derive(Clone)]
pub struct ExplicitTurnRoute {
    route: ExplicitModelRoute,
    state: Arc<Mutex<ExplicitRouteState>>,
}

impl ExplicitTurnRoute {
    pub fn new(route: ExplicitModelRoute) -> Self {
        Self {
            route,
            state: Arc::default(),
        }
    }

    pub fn outcomes(&self) -> Vec<TurnRouteOutcome> {
        lock(&self.state).outcomes.clone()
    }

    fn begin_attempt(&self, idx: usize) {
        let mut st = lock(&self.state);
        if st.candidate_index.is_none() {
            st.pending_failure = None;
        }
        st.candidate_index = Some(idx);
    }

    fn set_selected(&self, idx: usize, pending: Option<TurnRouteFailureClass>) {
        let mut st = lock(&self.state);
        (st.candidate_index, st.pending_failure) = (Some(idx), pending);
    }

    fn finalize(&self, failure: Option<TurnRouteFailureClass>) -> Result<(), CoreError> {
        let mut st = lock(&self.state);
        let Some(idx) = st.candidate_index.take() else {
            return Ok(());
        };
        let (step, pending) = (st.step, st.pending_failure.take());
        st.step = st.step.saturating_add(1);
        let cand = self.route.candidates.get(idx).ok_or_else(|| {
            CoreError::Invalid("explicit route selected candidate is out of bounds".into())
        })?;
        st.outcomes.push(TurnRouteOutcome {
            step,
            candidate_index: u32::try_from(idx).unwrap_or(u32::MAX),
            model: cand.model.clone(),
            reasoning: cand.reasoning.as_str().to_string(),
            failure_class: failure.or(pending).unwrap_or(TurnRouteFailureClass::None),
        });
        Ok(())
    }
}

fn provider_route_failure_class(e: &ProviderError) -> TurnRouteFailureClass {
    use TurnRouteFailureClass as C;
    match e {
        ProviderError::Transport(_) => C::Transport,
        ProviderError::HttpStatus { status: 429, .. } => C::RateLimited,
        ProviderError::HttpStatus {
            status: 500..=599, ..
        } => C::Server,
        ProviderError::HttpStatus { .. }
        | ProviderError::Json(_)
        | ProviderError::Http(_)
        | ProviderError::StreamInterrupted(_) => C::Http,
        ProviderError::UnknownModel(_) => C::UnknownModel,
        ProviderError::AuthExpired { .. } => C::Auth,
        ProviderError::Incompatible(_) => C::Incompatible,
        ProviderError::Encode(_) => C::Internal,
        ProviderError::Decode(_) => C::Decode,
    }
}

fn core_route_failure_class(e: &CoreError, cancel: &CancellationToken) -> TurnRouteFailureClass {
    match e {
        CoreError::Provider(e) => provider_route_failure_class(e),
        CoreError::Cancelled if cancel.is_cancelled() => TurnRouteFailureClass::Cancelled,
        CoreError::Cancelled => TurnRouteFailureClass::Aborted,
        _ => TurnRouteFailureClass::Internal,
    }
}

fn can_advance(e: &ProviderError) -> bool {
    e.is_retryable_before_stream() || matches!(e, ProviderError::UnknownModel(_))
}

fn can_failover_account(e: &ProviderError) -> bool {
    matches!(
        e,
        ProviderError::HttpStatus { status, .. } if matches!(*status, 401 | 403 | 429 | 500..=599)
    ) || matches!(
        e,
        ProviderError::AuthExpired { .. } | ProviderError::Transport(_) | ProviderError::Http(_)
    )
}

fn provider_error_class(e: &ProviderError) -> &'static str {
    match e {
        ProviderError::HttpStatus { status: 429, .. } => "rate_limited",
        ProviderError::AuthExpired { .. }
        | ProviderError::HttpStatus {
            status: 401 | 403, ..
        } => "auth",
        ProviderError::HttpStatus { status, .. } if (500..=599).contains(status) => "server",
        ProviderError::HttpStatus { status, .. } if (400..500).contains(status) => {
            "invalid_request"
        }
        ProviderError::Transport(_) => "transport",
        ProviderError::UnknownModel(_) => "unknown_model",
        ProviderError::Incompatible(_) => "incompatible",
        ProviderError::Encode(_) => "encode",
        ProviderError::Decode(_) => "decode",
        ProviderError::StreamInterrupted(_) => "stream_interrupted",
        ProviderError::Http(_) | ProviderError::Json(_) | ProviderError::HttpStatus { .. } => {
            "http"
        }
    }
}

/// Host-generated sanitized provider error summary for hook ABI payloads.
/// Never copies raw upstream HTTP error bodies or raw transport/auth diagnostics.
fn sanitized_provider_error_summary(e: &ProviderError) -> String {
    let class = provider_error_class(e);
    match e {
        ProviderError::HttpStatus {
            status,
            retry_after,
            ..
        } => match retry_after {
            Some(d) => format!("HTTP {status} ({class}, retry_after={}s)", d.as_secs()),
            None => format!("HTTP {status} ({class})"),
        },
        ProviderError::AuthExpired { .. } => {
            format!("authentication expired or rejected ({class})")
        }
        ProviderError::Transport(_) => format!("provider transport error ({class})"),
        ProviderError::UnknownModel(_) => format!("unknown model ({class})"),
        ProviderError::Incompatible(_) => format!("incompatible provider request ({class})"),
        ProviderError::Encode(_) => format!("request encoding failed ({class})"),
        ProviderError::Decode(_) => format!("provider response decode failed ({class})"),
        ProviderError::StreamInterrupted(_) => format!("provider stream interrupted ({class})"),
        ProviderError::Http(_) => format!("provider HTTP error ({class})"),
        ProviderError::Json(_) => format!("provider JSON error ({class})"),
    }
}

fn classify_attempt_error(e: &ProviderError, attempt_id: String) -> NativeProviderAttemptError {
    let error_class = provider_error_class(e);
    let http_status = match e {
        ProviderError::HttpStatus { status, .. } => Some(u32::from(*status)),
        _ => None,
    };
    let retry_after_secs = e.retry_after().map(|d| d.as_secs());
    let message = sanitized_provider_error_summary(e);
    NativeProviderAttemptError {
        error_class: error_class.to_owned(),
        http_status,
        retry_after_secs,
        message,
        attempt_id,
    }
}

fn binding_recorded(
    session: SessionId,
    message: MessageId,
    generation: ConfigGeneration,
    (system_sha256, tools_sha256): (String, String),
) -> Event {
    Event::TurnBindingRecorded {
        session,
        message,
        generation,
        system_sha256,
        tools_sha256,
    }
}

pub(super) mod messages {
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::path::Path;

    use hya_native_v3_wire::domain::{ModelRef, Projection, Role, ToolSchema};

    pub(super) use crate::core_kernel::kernel::request::AttachmentData;
    use crate::core_kernel::kernel::request::compacted_messages;
    pub(crate) use crate::core_kernel::kernel::request::map_parts;
    use crate::core_kernel::kernel::tools::{SKILL, SKILL_PROMPT};
    use crate::engine::engine::{AgentSpec, CodeTool};
    use crate::engine::hooks::ToolVisibilityOutcome;
    use crate::engine::runtime_registry::CompiledResourceView;
    use crate::provider::ReasoningEffort;
    use crate::tool::{NAMESPACE_SEPARATOR, ToolRegistrySnapshot};

    const DECLARATION_BUDGET: usize = 12_000;

    pub(super) fn attachment_blobs(
        proj: &Projection,
    ) -> impl Iterator<Item = (String, String)> + '_ {
        compacted_messages(proj)
            .iter()
            .filter(|m| m.role == Role::User)
            .flat_map(|m| crate::engine::attachments::recorded_attachments(&m.files))
            .map(|a| (a.blob, a.mime))
    }

    pub(super) fn system_prompt(
        agent: &AgentSpec,
        wd: &Path,
        instructions: Option<&str>,
        init: Option<&str>,
        tools: &[ToolSchema],
        reg: &ToolRegistrySnapshot,
    ) -> String {
        let offered = |n: &str| tools.iter().any(|s| s.name.as_str() == n);
        let lines: Vec<_> = tools
            .iter()
            .filter_map(|s| {
                let n = s.name.as_str();
                reg.prompt_line(n)
                    .or_else(|| (n == SKILL).then_some(SKILL_PROMPT))
                    .map(|l| (n, l))
            })
            .collect();
        let kernel = crate::core_kernel::kernel::prompt::compose(
            wd,
            offered,
            &lines,
            reg.file_operations_rule(offered),
        );
        [
            Some(kernel.as_str()),
            Some(agent.system_prompt.trim_end()),
            instructions,
            init,
        ]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
    }

    pub(super) fn prompt_digests(
        system: &str,
        tools: &[ToolSchema],
    ) -> Result<(String, String), crate::core_kernel::CoreError> {
        use sha2::{Digest, Sha256};
        let t = serde_json::to_vec(tools)
            .map_err(|e| crate::core_kernel::CoreError::Invalid(format!("tool schemas: {e}")))?;
        Ok((
            format!("{:x}", Sha256::digest(system.as_bytes())),
            format!("{:x}", Sha256::digest(t)),
        ))
    }

    pub(super) fn reasoning_for_model(
        m: &ModelRef,
        fb: Option<ReasoningEffort>,
    ) -> Option<ReasoningEffort> {
        match m.as_str().rsplit_once('#') {
            Some((_, v)) => ReasoningEffort::parse(v),
            None => fb,
        }
    }

    pub(in crate::engine::engine) fn tool_visible_by_outcome(
        schema: &str,
        canon: &str,
        out: &ToolVisibilityOutcome,
    ) -> bool {
        match out {
            ToolVisibilityOutcome::Preserve => true,
            ToolVisibilityOutcome::Hide { tools } => {
                !tools.iter().any(|t| t == schema || t == canon)
            }
            ToolVisibilityOutcome::AllowOnly { tools } => {
                tools.iter().any(|t| t == schema || t == canon)
            }
        }
    }

    pub(super) fn filtered_tool_schemas(
        res: &CompiledResourceView,
        vis: &ToolVisibilityOutcome,
        code: Option<&CodeTool>,
        model: &ModelRef,
    ) -> Vec<ToolSchema> {
        let offered: Vec<_> = res
            .tool_schemas()
            .into_iter()
            .filter(|s| {
                let n = s.name.as_str();
                advertise_tool(n, model)
                    && res
                        .resolve_tool(n)
                        .is_some_and(|r| tool_visible_by_outcome(n, r.tool.name(), vis))
                    && res.advertises(n)
            })
            .collect();
        let Some(code) = code.filter(|c| offered.iter().any(|s| s.name.as_str() == &*c.name))
        else {
            return offered;
        };
        let (mut shown, mut declared, mut namespaces) = (Vec::new(), Vec::new(), BTreeMap::new());
        for s in offered {
            let n = s.name.as_str();
            match res.resolve_tool(n) {
                Some(r) if n != &*code.name && !r.tool.ends_turn() => {
                    if r.is_code_only() {
                        let ns = n.rsplit_once(NAMESPACE_SEPARATOR).map_or(n, |(ns, _)| ns);
                        namespaces.insert(
                            ns.to_owned(),
                            r.namespace().and_then(|ns| ns.description.clone()),
                        );
                    } else if code.exclusive {
                        declared.push(s);
                    } else {
                        shown.push(s);
                    }
                }
                _ => shown.push(s),
            }
        }
        if let Some(tool) = shown.iter_mut().find(|s| s.name.as_str() == &*code.name) {
            if code.exclusive {
                let (mut decls, mut undecl) = (String::new(), Vec::new());
                for s in &declared {
                    let d = crate::tool::declaration::declaration(s);
                    if undecl.is_empty() && decls.len() + d.len() <= DECLARATION_BUDGET {
                        for line in d.lines() {
                            let _ = write!(decls, "\n  {line}");
                        }
                    } else {
                        undecl.push(s.name.as_str());
                    }
                }
                let _ = write!(
                    tool.description,
                    "\n\nYou are offered no other tool. These tools exist only inside this one, as methods of the `tools` object a script calls:\n\n```ts\ndeclare const tools: {{{decls}\n}};\n```"
                );
                if !undecl.is_empty() {
                    let _ = write!(
                        tool.description,
                        "\n\nAlso callable, declared by `describeTool(name)`: {}.",
                        undecl.join(", ")
                    );
                }
            }
            if !namespaces.is_empty() {
                tool.description.push_str(
                    "\n\nScripts can also call the tools of these namespaces. Find them with `searchTools(query, { namespace })` or `ALL_TOOLS`, and read one with `describeTool(name)` or a namespace with `describeNamespace(name)`:",
                );
                for (name, desc) in &namespaces {
                    let _ = write!(tool.description, "\n- `{name}`");
                    if let Some(d) = desc {
                        let _ = write!(tool.description, ": {d}");
                    }
                }
            }
        }
        shown
    }

    pub(super) fn hidden_behind<'a>(
        offered: &[ToolSchema],
        code: Option<&'a CodeTool>,
        name: &str,
        code_only: bool,
    ) -> Option<&'a str> {
        code.filter(|c| offered.iter().any(|s| s.name.as_str() == &*c.name))
            .filter(|c| {
                (c.exclusive || code_only) && !offered.iter().any(|s| s.name.as_str() == name)
            })
            .map(|c| &*c.name)
    }

    fn advertise_tool(name: &str, model: &ModelRef) -> bool {
        if name != "apply_patch" {
            return true;
        }
        let id = model
            .as_str()
            .split_once('#')
            .map_or(model.as_str(), |(i, _)| i);
        let n = id
            .rsplit_once('/')
            .map_or(id, |(_, n)| n)
            .to_ascii_lowercase();
        n.starts_with("gpt") || n.contains("codex")
    }
}

pub(super) mod rewrite_host {
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use futures::StreamExt as _;
    use futures::future::BoxFuture;
    use hya_native_v3_wire::domain::{
        ActorClaim, Event, FinishReason, Message, MessageId, ModelRef, Part, PartId, Projection,
        SessionId,
    };
    use tokio_util::sync::CancellationToken;

    use super::super::summary::summary_messages;
    use super::super::tool_completion::lock;
    use super::super::{AgentSpec, SessionEngine};
    use super::messages::AttachmentData;
    use crate::core_kernel::{CoreError, kernel::request::projection_to_messages};
    use crate::engine::bus::CompactionProgress;
    use crate::engine::hooks::{
        NativeCompactionAfterInput, NativeCompactionBeforeInput, NativeCompactionTrigger,
    };
    use crate::provider::{
        CompletionRequest, ProviderError, ProviderRouter, router::ResolvedRoute,
    };
    use crate::tool::rewrite::{
        CompactionEnd, CompactionHooks, ModelHost, ModelWindow, SessionLog, Summary, ToolError,
        Transcript, effective_compact_window,
    };

    const SUMMARIZE_TIMEOUT: Duration = Duration::from_secs(120);

    pub(in crate::engine::engine) fn model_window(
        r: &ProviderRouter,
        m: &ModelRef,
        cap: u32,
    ) -> Option<ModelWindow> {
        r.route(m).as_deref().map(|r| resolved_window(r, cap))
    }

    pub(super) fn resolved_window(route: &ResolvedRoute, cap: u32) -> ModelWindow {
        let c = route.capabilities();
        ModelWindow {
            max_context: effective_compact_window(c.max_context, cap),
            usage_reporting: c.usage_reporting,
            reasoning_replay: route.reasoning_replay_policy(),
            sends_tool_images: route.sends_tool_images(),
        }
    }

    #[derive(Default)]
    pub(in crate::engine::engine) struct HostErrors(Mutex<Option<CoreError>>);
    impl HostErrors {
        fn record(&self, e: CoreError) -> ToolError {
            let t = ToolError::Other(e.to_string());
            *lock(&self.0) = Some(e);
            t
        }
        pub(in crate::engine::engine) fn into_error(self, e: ToolError) -> CoreError {
            self.0
                .into_inner()
                .unwrap_or_else(PoisonError::into_inner)
                .unwrap_or_else(|| e.into())
        }
    }

    pub(in crate::engine::engine) struct TurnLog<'a> {
        pub(in crate::engine::engine) engine: &'a SessionEngine,
        pub(in crate::engine::engine) actor_claim: Option<&'a ActorClaim>,
        pub(in crate::engine::engine) cancel: Option<&'a CancellationToken>,
        pub(in crate::engine::engine) errors: &'a HostErrors,
    }
    impl SessionLog for TurnLog<'_> {
        fn projection<'a>(
            &'a self,
            s: SessionId,
        ) -> BoxFuture<'a, Result<Arc<Projection>, ToolError>> {
            Box::pin(async move {
                self.engine
                    .store
                    .read_projection_shared(s)
                    .await
                    .map_err(|e| self.errors.record(e.into()))
            })
        }
        fn append<'a>(
            &'a self,
            s: SessionId,
            evs: Vec<Event>,
        ) -> BoxFuture<'a, Result<(), ToolError>> {
            Box::pin(async move {
                // A cancelled summarizer can return no summary; do not persist the
                // fallback compaction (or a bundle's staged rewrite) for that turn.
                if self.cancel.is_some_and(CancellationToken::is_cancelled) {
                    return Err(self.errors.record(CoreError::Cancelled));
                }
                self.engine
                    .emit_batch_for_actor(self.actor_claim, s, evs)
                    .await
                    .map_err(|e| self.errors.record(e))
            })
        }
    }

    /// Publishes the end frame of a compaction when dropped, so every start
    /// frame is paired even if the rewrite fails or its future is dropped.
    struct ProgressEnd<'a>(&'a SessionEngine, CompactionProgress);
    impl Drop for ProgressEnd<'_> {
        fn drop(&mut self) {
            self.0.bus.publish_compaction(CompactionProgress {
                active: false,
                ..self.1
            });
        }
    }

    impl CompactionHooks for SessionEngine {
        fn before<'a>(
            &'a self,
            session: SessionId,
            tokens: usize,
            manual: bool,
        ) -> BoxFuture<'a, CompactionEnd<'a>> {
            Box::pin(async move {
                let progress = CompactionProgress {
                    session,
                    active: true,
                    manual,
                };
                self.bus.publish_compaction(progress);
                let end: CompactionEnd<'a> = Box::new(ProgressEnd(self, progress));
                if let Some(h) = self.active_hook_dispatcher(session) {
                    h.compaction_before(NativeCompactionBeforeInput {
                        session,
                        trigger: NativeCompactionTrigger::Overflow,
                        messages_token_estimate: tokens,
                    })
                    .await;
                }
                end
            })
        }
        fn after<'a>(&'a self, session: SessionId, summary_tokens: usize) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                if let Some(h) = self.active_hook_dispatcher(session) {
                    h.compaction_after(NativeCompactionAfterInput {
                        session,
                        summary_tokens,
                    })
                    .await;
                }
            })
        }
    }

    pub(in crate::engine::engine) struct TurnModels<'a> {
        pub(in crate::engine::engine) engine: &'a SessionEngine,
        pub(in crate::engine::engine) depth: u32,
        pub(in crate::engine::engine) router: &'a ProviderRouter,
        pub(in crate::engine::engine) resolved: Option<(&'a ModelRef, Option<&'a ResolvedRoute>)>,
        pub(in crate::engine::engine) cancel: Option<&'a CancellationToken>,
        pub(in crate::engine::engine) errors: &'a HostErrors,
    }

    impl ModelHost for TurnModels<'_> {
        fn model_cost(&self, model: &ModelRef) -> Option<crate::provider::ModelCost> {
            match self.resolved {
                Some((c, r)) if c == model => r?.capabilities().cost,
                _ => self.router.route(model)?.capabilities().cost,
            }
        }

        fn compact_window<'a>(
            &'a self,
            model: &'a ModelRef,
            msgs: &'a [Message],
        ) -> BoxFuture<'a, Result<Option<String>, ToolError>> {
            Box::pin(async move {
                let win = match self.resolved {
                    Some((c, Some(r))) if c == model => r.compact(model, msgs, None).await,
                    Some((c, None)) if c == model => {
                        Err(ProviderError::UnknownModel(model.to_string()))
                    }
                    _ => self.router.compact_if_supported(model, msgs, None).await,
                }
                .map_err(|e| self.errors.record(e.into()))?;
                Ok(win.map(|w| crate::provider::format_responses_compact_system(&w.items)))
            })
        }

        fn summarize_window<'a>(
            &'a self,
            model: &'a ModelRef,
            system: &'a str,
            user: &'a str,
        ) -> BoxFuture<'a, Result<Summary, ToolError>> {
            Box::pin(async move {
                if self.cancel.is_some_and(CancellationToken::is_cancelled) {
                    return Ok((None, None));
                }
                let budget = match crate::tool::deadline::current() {
                    Some(d) => {
                        let s = d.remaining() / 4;
                        if s < Duration::from_secs(5) {
                            return Ok((None, None));
                        }
                        SUMMARIZE_TIMEOUT.min(s)
                    }
                    None => SUMMARIZE_TIMEOUT,
                };
                let req = CompletionRequest {
                    model: model.clone(),
                    system: Some(system.to_string()),
                    messages: vec![Message::User {
                        id: MessageId::new(),
                        parts: vec![Part::Text {
                            id: PartId::new(),
                            text: user.to_string(),
                        }],
                    }],
                    tools: Vec::new(),
                    temperature: None,
                    max_output_tokens: None,
                    reasoning: None,
                    headers: Default::default(),
                    account_selector: None,
                    skip_transient_retry: false,
                };
                let fb = CancellationToken::new();
                let cancel = self.cancel.unwrap_or(&fb);
                let mut tokens = None;
                let run = async {
                    let _permit = self
                        .engine
                        .admit_model_stream(self.depth, cancel)
                        .await
                        .ok()?;
                    let (sid, mid) = (SessionId::new(), MessageId::new());
                    let mut stream = match self.resolved {
                        Some((c, Some(r))) if c == model => r.stream(req, sid, mid).await.ok()?,
                        Some((c, None)) if c == model => return None,
                        _ => self.router.stream(req, sid, mid).await.ok()?,
                    };
                    let (mut parts, mut finish): (Vec<(PartId, String)>, Option<FinishReason>) =
                        (Vec::new(), None);
                    while let Some(item) = stream.next().await {
                        match item.ok()? {
                            Event::TextStart { part, .. }
                                if !parts.iter().any(|(i, _)| *i == part) =>
                            {
                                parts.push((part, String::new()))
                            }
                            Event::TextDelta { part, delta, .. } => {
                                match parts.iter_mut().find(|(i, _)| *i == part) {
                                    Some((_, b)) => b.push_str(&delta),
                                    None => parts.push((part, delta)),
                                }
                            }
                            Event::TextReplace { part, text, .. } => {
                                match parts.iter_mut().find(|(i, _)| *i == part) {
                                    Some((_, b)) => *b = text,
                                    None => parts.push((part, text)),
                                }
                            }
                            Event::ToolInputStart { .. } | Event::ToolCallRequested { .. } => {
                                return None;
                            }
                            Event::MessageFinished {
                                finish: r,
                                tokens: t,
                                ..
                            } => (finish, tokens) = (Some(r), t),
                            _ => {}
                        }
                    }
                    matches!(finish, Some(FinishReason::Stop)).then(|| {
                        let text: String = parts.into_iter().map(|(_, b)| b).collect();
                        let t = text.trim();
                        (!t.is_empty()).then(|| t.to_string())
                    })?
                };
                let text = match self.cancel {
                    Some(c) => tokio::select! {
                        biased;
                        () = c.cancelled() => None,
                        s = tokio::time::timeout(budget, run) => s.ok().flatten(),
                    },
                    None => tokio::time::timeout(budget, run).await.ok().flatten(),
                };
                Ok((text, tokens))
            })
        }
    }

    pub(in crate::engine::engine) struct TurnTranscript<'a> {
        pub(in crate::engine::engine) agent: &'a AgentSpec,
        pub(in crate::engine::engine) model: &'a ModelRef,
        pub(in crate::engine::engine) attachments: &'a AttachmentData,
    }
    impl Transcript for TurnTranscript<'_> {
        fn messages<'a>(
            &'a self,
            p: &'a Projection,
        ) -> BoxFuture<'a, Result<Vec<Message>, ToolError>> {
            Box::pin(async move {
                Ok(projection_to_messages(
                    &self.agent.name,
                    p,
                    self.model,
                    self.attachments,
                ))
            })
        }
    }

    pub(in crate::engine::engine) struct WindowTranscript;
    impl Transcript for WindowTranscript {
        fn messages<'a>(
            &'a self,
            p: &'a Projection,
        ) -> BoxFuture<'a, Result<Vec<Message>, ToolError>> {
            Box::pin(
                async move { summary_messages(p).map_err(|e| ToolError::Other(e.to_string())) },
            )
        }
    }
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DrivenTurnEnd {
    Finished(FinishReason),
    Skipped,
    SidecarLost,
    SidecarLostStopFailed(String),
}

struct FencedSidecar {
    claim: ActorClaim,
    agent: AgentName,
    source: Option<(String, BundleSourceIdentity)>,
    handle: Box<dyn SidecarHandle>,
    tools: Arc<[ResolvedTool]>,
    hooks: Option<Arc<HookChain>>,
}
type SharedSidecar = (
    Arc<[ResolvedTool]>,
    Option<Arc<HookChain>>,
    Option<CancellationToken>,
);
impl FencedSidecar {
    fn share(&self) -> SharedSidecar {
        (
            Arc::clone(&self.tools),
            self.hooks.clone(),
            self.handle.loss_token(),
        )
    }
}

enum SidecarSlot {
    Starting {
        claim: ActorClaim,
        cancel: CancellationToken,
        done: Arc<Notify>,
    },
    Ready(FencedSidecar),
}

struct StartGuard<'a> {
    sidecars: &'a FencedSidecars,
    session: SessionId,
    claim: ActorClaim,
    cancel: CancellationToken,
    done: Arc<Notify>,
    armed: bool,
}
impl Drop for StartGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        {
            let mut slots = lock(&self.sidecars.slots);
            if matches!(slots.get(&self.session), Some(SidecarSlot::Starting { claim, .. }) if *claim == self.claim)
            {
                slots.remove(&self.session);
            }
        }
        self.done.notify_waiters();
    }
}

#[derive(Default)]
pub struct FencedSidecars {
    slots: Mutex<HashMap<SessionId, SidecarSlot>>,
}

impl FencedSidecars {
    fn take_if(
        &self,
        s: SessionId,
        pred: impl FnOnce(&FencedSidecar) -> bool,
    ) -> Option<FencedSidecar> {
        let mut slots = lock(&self.slots);
        if matches!(slots.get(&s), Some(SidecarSlot::Ready(k)) if pred(k))
            && let Some(SidecarSlot::Ready(sc)) = slots.remove(&s)
        {
            Some(sc)
        } else {
            None
        }
    }

    pub async fn release_checked(&self, claim: &ActorClaim) -> Result<(), CoreError> {
        loop {
            let (wait, stop) = {
                let mut slots = lock(&self.slots);
                match slots.get(&claim.actor_id) {
                    Some(SidecarSlot::Starting {
                        claim: c,
                        cancel,
                        done,
                    }) if c == claim => {
                        let (cancel, n) = (cancel.clone(), Arc::clone(done).notified_owned());
                        drop(slots);
                        cancel.cancel();
                        (Some(n), None)
                    }
                    Some(SidecarSlot::Ready(k)) if k.claim == *claim => (
                        None,
                        match slots.remove(&claim.actor_id) {
                            Some(SidecarSlot::Ready(s)) => Some(s),
                            _ => None,
                        },
                    ),
                    _ => return Ok(()),
                }
            };
            if let Some(n) = wait {
                n.await;
            } else if let Some(mut sc) = stop {
                return sc.handle.shutdown().await.inspect_err(|e| {
                    tracing::warn!(session = %claim.actor_id, %e, "fenced sidecar did not stop")
                });
            }
        }
    }

    pub async fn release(&self, claim: &ActorClaim) {
        let _ = self.release_checked(claim).await;
    }

    pub async fn close_session(&self, s: SessionId) {
        let c = match lock(&self.slots).get(&s) {
            Some(SidecarSlot::Starting { claim, .. }) => Some(*claim),
            Some(SidecarSlot::Ready(k)) => Some(k.claim),
            None => None,
        };
        if let Some(c) = c {
            self.release(&c).await;
        }
    }

    async fn terminate_lost(&self, claim: ActorClaim) -> DrivenTurnEnd {
        if let Some(mut l) = self.take_if(claim.actor_id, |k| k.claim == claim)
            && let Err(e) = l.handle.terminate().await
        {
            tracing::warn!(session = %claim.actor_id, %e, "lost fenced sidecar did not terminate cleanly");
            return DrivenTurnEnd::SidecarLostStopFailed(e.to_string());
        }
        DrivenTurnEnd::SidecarLost
    }
}

async fn start_sidecar(
    env: Option<&Arc<dyn SidecarEnvironment>>,
    b: &TurnBinding,
    sid: &str,
    start: SidecarStart,
    check_loss: bool,
    cancel: &CancellationToken,
) -> Result<Option<Box<dyn SidecarHandle>>, CoreError> {
    let Some(factory) = env.map(|e| e.factory_for(b, sid)).transpose()?.flatten() else {
        return Ok(None);
    };
    let mut handle = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(CoreError::Cancelled),
        r = factory.start(start) => r?,
    };
    let ready = tokio::select! {
        biased;
        () = cancel.cancelled() => Err(CoreError::Cancelled),
        r = handle.ready() => r,
    };
    if let Err(e) = ready {
        let _ = handle.terminate().await;
        return Err(e);
    }
    if check_loss && handle.loss_token().is_some_and(|t| t.is_cancelled()) {
        let _ = handle.terminate().await;
        return Err(CoreError::Cancelled);
    }
    Ok(Some(handle))
}

#[derive(Clone, Debug)]
pub(in crate::engine::engine) struct UserCall {
    pub(in crate::engine::engine) message: MessageId,
    pub(in crate::engine::engine) call: ToolCallId,
    pub(in crate::engine::engine) name: ToolName,
    pub(in crate::engine::engine) input: serde_json::Value,
    pub(in crate::engine::engine) agent_override: Option<AgentName>,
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

pub(super) fn delivery_tool<'a>(
    res: &CompiledResourceView,
    offered: &'a [ToolSchema],
) -> Option<&'a str> {
    offered
        .iter()
        .map(|s| s.name.as_str())
        .find(|n| res.resolve_tool(n).is_some_and(|t| t.tool.ends_turn()))
}

struct TurnRoutes {
    router: Arc<ProviderRouter>,
    resolved: HashMap<ModelRef, Option<Arc<ResolvedRoute>>>,
}

impl TurnRoutes {
    fn new(router: Arc<ProviderRouter>) -> Self {
        Self {
            router,
            resolved: HashMap::new(),
        }
    }
    fn resolve(&mut self, model: &ModelRef) -> Option<Arc<ResolvedRoute>> {
        if let Some(r) = self.resolved.get(model) {
            return r.clone();
        }
        let r = self.router.route(model);
        self.resolved.insert(model.clone(), r.clone());
        r
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_candidate(
        &mut self,
        req: &mut CompletionRequest,
        body_cache: &mut RequestBodyCache,
        tokens: &mut RequestTokenEstimate,
        s: SessionId,
        m: MessageId,
        model: &ModelRef,
        reasoning: Option<ReasoningEffort>,
    ) -> Result<BatchEventStream, ProviderError> {
        self.stream_candidate_with_account(
            req, body_cache, tokens, s, m, model, reasoning, None, false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_candidate_with_account(
        &mut self,
        req: &mut CompletionRequest,
        body_cache: &mut RequestBodyCache,
        tokens: &mut RequestTokenEstimate,
        s: SessionId,
        m: MessageId,
        model: &ModelRef,
        reasoning: Option<ReasoningEffort>,
        account_selector: Option<String>,
        skip_transient_retry: bool,
    ) -> Result<BatchEventStream, ProviderError> {
        let mut view =
            CompletionRequestView::new(req, model, reasoning).with_body_cache(body_cache);
        if account_selector.is_some() {
            view = view.with_account_selector(account_selector);
        }
        if skip_transient_retry {
            view = view.with_skip_transient_retry(true);
        }
        let route = self
            .resolve(model)
            .ok_or_else(|| ProviderError::UnknownModel(model.to_string()))?;
        let caps = route.capabilities();
        let est = tokens.estimate(view.request(), rewrite_host::resolved_window(&route, 0));
        let req_toks = est.saturating_add(view.request().max_output_tokens.unwrap_or(0) as usize);
        if caps.max_context > 0 && req_toks > caps.max_context as usize {
            return Err(ProviderError::Incompatible(format!(
                "final request for {} exceeds context window: estimated {} input tokens + {} output tokens > {} tokens after context reduction",
                view.model(),
                est,
                view.request().max_output_tokens.unwrap_or(0),
                caps.max_context
            )));
        }
        route.stream_view(view, s, m).await
    }
}

impl SessionEngine {
    pub(in crate::engine::engine) async fn admit_model_stream(
        &self,
        d: u32,
        c: &CancellationToken,
    ) -> Result<Permit, CoreError> {
        self.stream_governor
            .admit_turn_resource(Resource::Stream, d, c)
            .await
    }

    async fn admit_step(
        &self,
        res: Option<StepReservation>,
        d: u32,
        c: &CancellationToken,
    ) -> Result<Permit, CoreError> {
        match res {
            Some(s) => self.stream_governor.redeem_step(s, c).await,
            None => {
                self.stream_governor
                    .admit_turn_resource(Resource::Step, d, c)
                    .await
            }
        }
    }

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

    async fn ensure_fenced_sidecar(
        &self,
        session: SessionId,
        binding: &TurnBinding,
        agent: &AgentSpec,
        claim: ActorClaim,
        sidecars: &FencedSidecars,
        cancel: &CancellationToken,
    ) -> Result<Option<SharedSidecar>, CoreError> {
        let source = binding.sidecar_source_identity(agent.name.as_str());
        if let Some(mut stale) = sidecars.take_if(session, |k| {
            k.claim != claim
                || k.agent != agent.name
                || k.source != source
                || !k.handle.is_healthy()
        }) {
            let _ = stale.handle.terminate().await;
        }
        if let Some(kept) = lock(&sidecars.slots).get(&session).and_then(|s| match s {
            SidecarSlot::Ready(sc) => Some(sc.share()),
            _ => None,
        }) {
            return Ok(Some(kept));
        }
        let (sc_cancel, done) = (cancel.child_token(), Arc::new(Notify::new()));
        lock(&sidecars.slots).insert(
            session,
            SidecarSlot::Starting {
                claim,
                cancel: sc_cancel.clone(),
                done: Arc::clone(&done),
            },
        );
        let mut guard = StartGuard {
            sidecars,
            session,
            claim,
            cancel: sc_cancel.clone(),
            done,
            armed: true,
        };
        let Some(handle) = start_sidecar(
            self.sidecar_environment.as_ref(),
            binding,
            agent.name.as_str(),
            SidecarStart::persistent(),
            false,
            &sc_cancel,
        )
        .await?
        else {
            drop(guard);
            return Ok(None);
        };
        let sc = FencedSidecar {
            claim,
            agent: agent.name.clone(),
            source,
            tools: handle.tool_bindings(),
            hooks: handle.hook_dispatcher().map(restricted_sidecar_hooks),
            handle,
        };
        let res = {
            guard.armed = false;
            let mut slots = lock(&sidecars.slots);
            let starting = matches!(
                slots.get(&session),
                Some(SidecarSlot::Starting { claim: c, .. }) if *c == claim
            );
            if guard.cancel.is_cancelled() || !starting {
                if starting {
                    slots.remove(&session);
                }
                Err(sc)
            } else {
                let shared = sc.share();
                slots.insert(session, SidecarSlot::Ready(sc));
                Ok(shared)
            }
        };
        guard.done.notify_waiters();
        let shared = match res {
            Ok(s) => s,
            Err(mut sc) => {
                let _ = sc.handle.terminate().await;
                return Err(CoreError::Cancelled);
            }
        };
        if let Err(e) = self.validate_actor_claim(Some(&claim)).await {
            if let Some(mut o) = sidecars.take_if(claim.actor_id, |k| k.claim == claim) {
                let _ = o.handle.terminate().await;
            }
            return Err(e);
        }
        Ok(Some(shared))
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
        let (tools, hooks, loss) = match self
            .ensure_fenced_sidecar(session, &binding, &agent, claim, sidecars, &cancel)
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
            .filter(|j| j.running() && !crate::tool::jobs::hub().owns(session, &j.id))
            .map(|j| Event::JobFinished {
                session,
                id: j.id.clone(),
                exit_code: None,
                reason: hya_native_v3_wire::domain::JobEndReason::Lost,
            })
            .collect();
        if !lost.is_empty() {
            self.emit_batch_for_actor(actor_claim, session, lost)
                .await?;
            proj = self.store.read_projection_core(session).await?;
        }
        let (cat_gen, is_uc) = (self.catalog_input_generation(), user_call.is_some());
        let user_ov = user_call.as_ref().and_then(|c| c.agent_override.clone());
        let (binding, resolved, root_sc_tools, mut sc_handle, overlays) = match activation {
            TurnActivation::Root => {
                let b = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return Ok(FinishReason::Cancelled),
                    b = self.prepare_turn_runtime(lease) => b?,
                };
                if user_ov.is_none()
                    && self
                        .fall_back_from_missing_agent(session, proj.session.agent.as_ref(), &b)
                        .await?
                {
                    proj = self.store.read_projection_core(session).await?;
                }
                let sid = user_ov
                    .as_ref()
                    .or(proj.session.agent.as_ref())
                    .unwrap_or(&agent.name)
                    .as_str();
                let h = if is_uc {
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
                (b, None, t, h, true)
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
        let router = Arc::clone(turn_gen.provider_router());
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
        let bound_agent = user_ov
            .or_else(|| proj.session.agent.clone())
            .unwrap_or_else(|| agent.name.clone());
        self.capture_session_bundle_hooks(session, &binding, bound_agent.as_str())
            .await;
        let mut bound_hooks = binding.bundle_hooks_for_agent(bound_agent.as_str());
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
            let (live_agent, agents, resources) = match resolved {
                Some((agents, policy, tools)) => {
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
                    if g_text.is_none() && root_sc_tools.is_empty() {
                        cached_bound_agent_resources(
                            &self.runtime,
                            agent,
                            bound_agent.as_str(),
                            &binding,
                        )?
                    } else {
                        let (a, res) = effective_agent_for_binding_with_sidecar_tools(
                            agent,
                            bound_agent.as_str(),
                            &binding,
                            g_text,
                            &root_sc_tools,
                        )?;
                        (a, agent_roster(&binding, bound_agent.as_str())?, res)
                    }
                }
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
            let before =
                super::workspace::checkpoint(&binding, session, message, "before", &cancel).await;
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
                    };
                    return self.run_user_call(gctx, uc, step).await;
                }
                let (mut evs, workdir) = (Vec::with_capacity(2), session_workdir(&tc.agent, &proj));
                let init_ctx = match &proj.session.initial_context {
                    Some(t) => t.clone(),
                    None => {
                        let env = PromptEnv {
                            platform: std::env::consts::OS.to_string(),
                            date: today(),
                        };
                        let files = if self.pure_context {
                            Vec::new()
                        } else {
                            discover_context_files_async(workdir.clone()).await
                        };
                        let mut text = render_environment_and_context(&env, &files);
                        if let Some(sk) = tc.resources.directory_skills_prompt_section() {
                            text.push('\n');
                            text.push_str(&sk);
                        }
                        evs.push(Event::InitialContextRecorded {
                            session,
                            text: text.clone(),
                        });
                        text
                    }
                };
                let stable_id = proj
                    .session
                    .agent
                    .as_ref()
                    .unwrap_or(&tc.agent.name)
                    .as_str()
                    .to_string();
                let model = self.requested_turn_model(
                    &turn_gen,
                    overlays.then_some(&tc.binding),
                    &stable_id,
                    explicit_model.as_ref(),
                    &proj,
                    &tc.agent,
                );
                let projected_model = proj.session.model.clone();
                let prompt_context = PromptContext {
                    initial: Some(init_ctx),
                    instructions: proj.session.instructions.clone(),
                };
                drop(proj);
                let tools = self
                    .offered_tools(session, Some(&tc.agent.name), &tc.resources, depth, &model)
                    .await;
                let system = messages::system_prompt(
                    &tc.agent,
                    &workdir,
                    prompt_context.instructions.as_deref(),
                    prompt_context.initial.as_deref(),
                    &tools,
                    tc.binding.tools(),
                );
                let prompt = RoundPrompt::new(
                    tc.binding.generation(),
                    model.clone(),
                    workdir,
                    prompt_context,
                    system,
                    tools,
                    &self.token_accounting,
                )?;
                let recorded_digests = prompt.digests.clone();
                evs.push(binding_recorded(
                    session,
                    message,
                    tc.binding.generation(),
                    recorded_digests.clone(),
                ));
                tc.emit_batch(evs).await?;
                let (emit, provider) = (
                    TurnEmit::new(self, actor_claim, session),
                    Arc::clone(&router),
                );
                let scope = kernel::Scope {
                    watches: &self.workspace_watches,
                    store: &self.store,
                    emit: &emit,
                    complete: Some(self),
                    provider: &provider,
                    session,
                    message,
                };
                let mut h = EngineHarness {
                    tc,
                    base_agent: &live_agent,
                    rebind: overlays.then_some((cat_gen, agent, root_sc_tools, sc_hooks)),
                    overlays,
                    explicit_model: explicit_model.as_ref(),
                    explicit_route: explicit_route.as_ref(),
                    ran_known_tool,
                    recorded_digests,
                    prompt,
                    transcript_changes: self.store.track_transcript(session),
                    reserved_step: step,
                    routes: TurnRoutes::new(router),
                    compact_max_context: turn_gen.compact_max_context(),
                    stable_id,
                    projected_model,
                    model,
                    effort_fb,
                    s: HarnessState {
                        parent_session,
                        ..HarnessState::default()
                    },
                };
                let out = kernel::drive(&scope, &mut h, &cancel).await;
                if cancel.is_cancelled() {
                    h.s.tool_state.shell_jobs.close();
                    h.s.tool_state.shell_jobs.wait().await;
                }
                let finish = out?;
                if finish != FinishReason::Cancelled {
                    return self
                        .end_turn_message(
                            actor_claim,
                            session,
                            message,
                            finish,
                            None,
                            h.s.total_tokens,
                            None,
                        )
                        .await;
                }
                Ok(finish)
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

    pub async fn root_turn_model_with_capabilities(
        &self,
        s: SessionId,
        agent: &AgentSpec,
    ) -> Result<(ModelRef, Option<Capabilities>), CoreError> {
        let gen_ = self.generation_for_session(Some(s));
        let router = gen_.provider_router();
        let proj = self.store.read_projection_core(s).await?;
        let binding = match self.active_turn_binding(s) {
            Some(b) => b,
            None => {
                self.bind_session_runtime_with_router(s, &session_workdir(agent, &proj), router)
                    .await?
            }
        };
        let sid = proj.session.agent.as_ref().unwrap_or(&agent.name).as_str();
        let model = self.requested_turn_model(&gen_, Some(&binding), sid, None, &proj, agent);
        Ok((model.clone(), router.capabilities(&model)))
    }

    fn requested_turn_model(
        &self,
        gen_: &crate::engine::RuntimeGeneration,
        overlays: Option<&TurnBinding>,
        sid: &str,
        explicit: Option<&ModelRef>,
        proj: &Projection,
        agent: &AgentSpec,
    ) -> ModelRef {
        let router = gen_.provider_router();
        explicit
            .cloned()
            .or_else(|| overlays?.session_agent_model(sid).cloned())
            .or_else(|| overlays?.configured_agent_model(sid).cloned())
            .or_else(|| {
                let def = overlays?.agent_catalog().resolve(sid)?;
                crate::engine::category::resolve_configured_agent_model(
                    &def.model_policy,
                    gen_.model_categories(),
                    &|c| router.resolve(c).is_some(),
                )
            })
            .or_else(|| proj.session.model.clone())
            .unwrap_or_else(|| agent.model.clone())
    }

    pub(super) async fn tool_visibility_outcome(
        &self,
        session: SessionId,
        agent: Option<&AgentName>,
        res: &CompiledResourceView,
        depth: u32,
    ) -> ToolVisibilityOutcome {
        let Some(hooks) = self.active_hook_dispatcher(session) else {
            return ToolVisibilityOutcome::Preserve;
        };
        let mut tools = Vec::new();
        for s in res.tool_schemas() {
            let c = res.resolve_tool(s.name.as_str()).map_or_else(
                || s.name.as_str().to_string(),
                |r| r.tool.name().to_string(),
            );
            if !tools.contains(&c) {
                tools.push(c);
            }
        }
        hooks
            .tool_visibility(ToolVisibilityInput {
                session,
                agent: agent.cloned(),
                candidate_tools: tools,
                interactive: self.interaction.is_available(),
                depth,
            })
            .await
    }

    async fn offered_tools(
        &self,
        s: SessionId,
        agent: Option<&AgentName>,
        res: &Arc<CompiledResourceView>,
        d: u32,
        m: &ModelRef,
    ) -> Vec<ToolSchema> {
        let vis = self.tool_visibility_outcome(s, agent, res, d).await;
        let gen_ = self.generation_for_session(Some(s));
        let code_tool = gen_.code_tool.as_ref();
        if matches!(vis, ToolVisibilityOutcome::Preserve) {
            let key = (
                Arc::as_ptr(res) as usize,
                m.as_str().to_owned(),
                code_tool.map(|c| (c.name.to_string(), c.exclusive)),
            );
            let res_weak = Arc::downgrade(res);
            if let Some(hit) = OFFERED_TOOLS_CACHE
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&key)
                .filter(|e| e.res.ptr_eq(&res_weak) && e.res.strong_count() > 0)
                .map(|e| e.tools.clone())
            {
                return hit;
            }
            let mut tools = messages::filtered_tool_schemas(res, &vis, code_tool, m);
            tools.extend([
                kernel::tools::rewrite_schema(),
                kernel::tools::todo_schema(),
            ]);
            let mut cache = OFFERED_TOOLS_CACHE
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if cache.len() >= 64 {
                cache.clear();
            }
            cache.insert(
                key,
                CachedOfferedTools {
                    res: res_weak,
                    tools: tools.clone(),
                },
            );
            return tools;
        }
        let mut tools = messages::filtered_tool_schemas(res, &vis, code_tool, m);
        tools.extend([
            kernel::tools::rewrite_schema(),
            kernel::tools::todo_schema(),
        ]);
        tools
    }
}

struct CachedOfferedTools {
    res: std::sync::Weak<CompiledResourceView>,
    tools: Vec<ToolSchema>,
}

type OfferedToolsKey = (usize, String, Option<(String, bool)>);

static OFFERED_TOOLS_CACHE: std::sync::LazyLock<
    std::sync::RwLock<HashMap<OfferedToolsKey, CachedOfferedTools>>,
> = std::sync::LazyLock::new(std::sync::RwLock::default);

struct CachedBoundAgent {
    runtime: std::sync::Weak<crate::engine::RuntimeRegistry>,
    input: AgentSpec,
    effective: AgentSpec,
    roster: Arc<[crate::tool::AgentDef]>,
    resources: Arc<CompiledResourceView>,
}

type BoundAgentKey = (
    usize,
    u64,
    u64,
    PathBuf,
    crate::engine::catalog_scope::ScopeKey,
    String,
);

static BOUND_AGENT_CACHE: std::sync::LazyLock<
    std::sync::RwLock<HashMap<BoundAgentKey, CachedBoundAgent>>,
> = std::sync::LazyLock::new(std::sync::RwLock::default);

fn same_agent_spec(a: &AgentSpec, b: &AgentSpec) -> bool {
    a.name == b.name
        && a.model == b.model
        && a.system_prompt == b.system_prompt
        && a.workdir == b.workdir
        && a.reasoning == b.reasoning
}

type BoundAgentResources = (
    AgentSpec,
    Arc<[crate::tool::AgentDef]>,
    Arc<CompiledResourceView>,
);

fn cached_bound_agent_resources(
    runtime: &Arc<crate::engine::RuntimeRegistry>,
    agent: &AgentSpec,
    bound_agent: &str,
    binding: &TurnBinding,
) -> Result<BoundAgentResources, CoreError> {
    let key = (
        Arc::as_ptr(runtime) as usize,
        binding.binding_revision(),
        binding.generation().get(),
        binding.workdir().to_path_buf(),
        binding.scope().key().clone(),
        bound_agent.to_owned(),
    );
    let rt_weak = Arc::downgrade(runtime);
    if let Some(hit) = BOUND_AGENT_CACHE
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
        .filter(|e| {
            e.runtime.ptr_eq(&rt_weak)
                && e.runtime.strong_count() > 0
                && same_agent_spec(&e.input, agent)
        })
        .map(|e| {
            (
                e.effective.clone(),
                Arc::clone(&e.roster),
                Arc::clone(&e.resources),
            )
        })
    {
        return Ok(hit);
    }
    let (eff, res) =
        effective_agent_for_binding_with_sidecar_tools(agent, bound_agent, binding, None, &[])?;
    let roster = agent_roster(binding, bound_agent)?;
    let mut cache = BOUND_AGENT_CACHE
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if cache.len() >= 64 {
        cache.clear();
    }
    cache.insert(
        key,
        CachedBoundAgent {
            runtime: rt_weak,
            input: agent.clone(),
            effective: eff.clone(),
            roster: Arc::clone(&roster),
            resources: Arc::clone(&res),
        },
    );
    Ok((eff, roster, res))
}

struct PromptContext {
    initial: Option<String>,
    // Client instruction changes apply on the next turn, even if this turn rebinds.
    instructions: Option<String>,
}

struct RoundPrompt {
    generation: ConfigGeneration,
    model: ModelRef,
    workdir: PathBuf,
    context: PromptContext,
    system: String,
    tools: Option<Vec<ToolSchema>>,
    digests: (String, String),
    overhead_tokens: usize,
}

struct CachedPromptMeta {
    generation: ConfigGeneration,
    tokenizer: String,
    system: String,
    tools: Vec<ToolSchema>,
    digests: (String, String),
    overhead_tokens: usize,
}

static PROMPT_META_CACHE: std::sync::LazyLock<std::sync::RwLock<HashMap<u64, CachedPromptMeta>>> =
    std::sync::LazyLock::new(std::sync::RwLock::default);

fn prompt_meta_key(
    generation: ConfigGeneration,
    tokenizer: &str,
    system: &str,
    tools: &[ToolSchema],
) -> u64 {
    use std::hash::{Hash as _, Hasher as _};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    generation.get().hash(&mut h);
    tokenizer.hash(&mut h);
    system.hash(&mut h);
    tools.len().hash(&mut h);
    for t in tools {
        t.name.as_str().hash(&mut h);
        t.description.len().hash(&mut h);
    }
    h.finish()
}

impl RoundPrompt {
    fn new(
        generation: ConfigGeneration,
        model: ModelRef,
        workdir: PathBuf,
        context: PromptContext,
        system: String,
        tools: Vec<ToolSchema>,
        acc: &TokenAccounting,
    ) -> Result<Self, CoreError> {
        let tokenizer = acc.tokenizer().name();
        let key = prompt_meta_key(generation, tokenizer, &system, &tools);
        let cached = PROMPT_META_CACHE
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .filter(|e| {
                e.generation == generation
                    && e.tokenizer == tokenizer
                    && e.system == system
                    && e.tools == tools
            })
            .map(|e| (e.digests.clone(), e.overhead_tokens));
        let (digests, overhead_tokens) = match cached {
            Some(hit) => hit,
            None => {
                let digests = messages::prompt_digests(&system, &tools)?;
                let overhead_tokens =
                    acc.estimate_request(&[], Some(&system), &tools, ReasoningReplayPolicy::None);
                let mut cache = PROMPT_META_CACHE
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if cache.len() >= 64 {
                    cache.clear();
                }
                cache.insert(
                    key,
                    CachedPromptMeta {
                        generation,
                        tokenizer: tokenizer.to_owned(),
                        system: system.clone(),
                        tools: tools.clone(),
                        digests: digests.clone(),
                        overhead_tokens,
                    },
                );
                (digests, overhead_tokens)
            }
        };
        Ok(Self {
            generation,
            model,
            workdir,
            context,
            system,
            tools: Some(tools),
            digests,
            overhead_tokens,
        })
    }
}

struct ActiveAccountAttempt {
    provider: String,
    model: String,
    account_id: String,
    attempt_id: String,
    started: std::time::Instant,
}

struct ProviderAttemptReport {
    provider: String,
    model: String,
    account_id: String,
    attempt_id: String,
    outcome: &'static str,
    http_status: Option<u32>,
    retry_after_secs: Option<u64>,
    latency_ms: u64,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    error_class: Option<String>,
}

#[derive(Default)]
struct HarnessState {
    route_candidate: Option<usize>,
    request_tokens: RequestTokenEstimate,
    prompt_rev: u64,
    transcript: RenderedTranscriptCache,
    request_bodies: RequestBodyCache,
    request_edits: ChatParamsEdits,
    tool_state: ToolState,
    root_session: Option<SessionId>,
    rounds: u32,
    step_permit: Option<Permit>,
    stream_permit: Option<Permit>,
    recovering_overload: bool,
    attachments: messages::AttachmentData,
    parent_session: Option<SessionId>,
    offered: Vec<ToolSchema>,
    retries: usize,
    serving_model: Option<ModelRef>,
    reasoning_tokens: Option<u64>,
    empty_turns: usize,
    output_tokens: Option<u64>,
    last_finish: Option<FinishReason>,
    total_tokens: Option<TokenUsage>,
    active_account_attempt: Option<ActiveAccountAttempt>,
}

type RebindState<'a> = (
    Option<(u64, u64)>,
    &'a AgentSpec,
    Arc<[ResolvedTool]>,
    Option<Arc<HookChain>>,
);

struct EngineHarness<'a> {
    compact_max_context: u32,
    tc: Arc<TurnContext>,
    base_agent: &'a AgentSpec,
    rebind: Option<RebindState<'a>>,
    overlays: bool,
    explicit_model: Option<&'a ModelRef>,
    explicit_route: Option<&'a ExplicitTurnRoute>,
    ran_known_tool: Option<&'a mut bool>,
    recorded_digests: (String, String),
    prompt: RoundPrompt,
    transcript_changes: crate::store::TranscriptChanges,
    reserved_step: Option<StepReservation>,
    routes: TurnRoutes,
    stable_id: String,
    projected_model: Option<ModelRef>,
    model: ModelRef,
    effort_fb: TurnEffortFallback,
    s: HarnessState,
}

impl Deref for EngineHarness<'_> {
    type Target = TurnContext;
    fn deref(&self) -> &TurnContext {
        &self.tc
    }
}

impl EngineHarness<'_> {
    async fn root_session(&mut self) -> SessionId {
        if let Some(r) = self.s.root_session {
            return r;
        }
        let r = self
            .engine
            .session_lineage(self.session)
            .await
            .map_or(self.session, |(r, _)| r);
        self.s.root_session = Some(r);
        r
    }

    async fn emit_provider_attempt(&mut self, hooks: &HookChain, report: ProviderAttemptReport) {
        if !hooks.handles(HookPoint::ProviderAttempt) {
            return;
        }
        let root_session = self.root_session().await;
        hooks
            .provider_attempt(NativeProviderAttemptObservation {
                session: self.session,
                root_session,
                agent: Some(AgentName::new(self.stable_id.as_str())),
                provider: report.provider,
                model: report.model,
                account_id: report.account_id,
                outcome: report.outcome.to_owned(),
                http_status: report.http_status,
                retry_after_secs: report.retry_after_secs,
                latency_ms: report.latency_ms,
                input_tokens: report.input_tokens,
                output_tokens: report.output_tokens,
                error_class: report.error_class,
                attempt_id: report.attempt_id,
            })
            .await;
    }

    async fn stream_cand(
        &mut self,
        req: &mut CompletionRequest,
        model: &ModelRef,
        reasoning: Option<ReasoningEffort>,
    ) -> Result<BatchEventStream, ProviderError> {
        self.s.active_account_attempt = None;
        let Some(hooks) = self.engine.active_hook_dispatcher(self.session) else {
            return self
                .routes
                .stream_candidate(
                    req,
                    &mut self.s.request_bodies,
                    &mut self.s.request_tokens,
                    self.tc.session,
                    self.tc.message,
                    model,
                    reasoning,
                )
                .await;
        };
        let has_select = hooks.handles(HookPoint::ProviderSelectAccount);
        let has_observe = hooks.handles(HookPoint::ProviderAttempt);
        if !has_select && !has_observe {
            return self
                .routes
                .stream_candidate(
                    req,
                    &mut self.s.request_bodies,
                    &mut self.s.request_tokens,
                    self.tc.session,
                    self.tc.message,
                    model,
                    reasoning,
                )
                .await;
        }
        let route = self
            .routes
            .resolve(model)
            .ok_or_else(|| ProviderError::UnknownModel(model.to_string()))?;
        let provider_id = route.provider_id().to_owned();
        let candidates = route.account_candidates();
        let default_account_id = candidates
            .iter()
            .find(|c| c.active)
            .map_or_else(|| "default".to_owned(), |c| c.account_id.clone());

        if !has_select {
            let attempt_id = uuid::Uuid::new_v4().to_string();
            let started = std::time::Instant::now();
            return match self
                .routes
                .stream_candidate(
                    req,
                    &mut self.s.request_bodies,
                    &mut self.s.request_tokens,
                    self.tc.session,
                    self.tc.message,
                    model,
                    reasoning,
                )
                .await
            {
                Ok(st) => {
                    self.s.active_account_attempt = Some(ActiveAccountAttempt {
                        provider: provider_id,
                        model: model.to_string(),
                        account_id: default_account_id,
                        attempt_id,
                        started,
                    });
                    Ok(st)
                }
                Err(e) => {
                    let info = classify_attempt_error(&e, attempt_id.clone());
                    self.emit_provider_attempt(
                        &hooks,
                        ProviderAttemptReport {
                            provider: provider_id,
                            model: model.to_string(),
                            account_id: default_account_id,
                            attempt_id,
                            outcome: "error",
                            http_status: info.http_status,
                            retry_after_secs: info.retry_after_secs,
                            latency_ms: started.elapsed().as_millis() as u64,
                            input_tokens: None,
                            output_tokens: None,
                            error_class: Some(info.error_class),
                        },
                    )
                    .await;
                    Err(e)
                }
            };
        }

        let max_attempts = candidates.len().clamp(1, ACCOUNT_FAILOVER_MAX_ATTEMPTS);
        let mut tried_accounts: Vec<String> = Vec::new();
        let mut last_error: Option<NativeProviderAttemptError> = None;
        let mut last_provider_err: Option<ProviderError> = None;
        let root_session = self.root_session().await;

        for attempt in 0..max_attempts {
            let decision = hooks
                .provider_select_account(NativeProviderAccountSelectInput {
                    session: self.session,
                    root_session,
                    agent: Some(AgentName::new(self.stable_id.as_str())),
                    provider: provider_id.clone(),
                    model: model.to_string(),
                    attempt: u32::try_from(attempt).unwrap_or(u32::MAX),
                    candidates: candidates.clone(),
                    tried_accounts: tried_accounts.clone(),
                    last_error: last_error.clone(),
                })
                .await;

            let (selected_account, skip_retry) = match decision {
                Some(outcome) if outcome.pool_exhausted => {
                    return Err(
                        last_provider_err.unwrap_or_else(|| ProviderError::HttpStatus {
                            status: 503,
                            message: format!(
                                "no eligible accounts available for provider `{provider_id}`"
                            ),
                            retry_after: None,
                        }),
                    );
                }
                Some(outcome) => match outcome.select_account {
                    Some(raw_id) => {
                        let matched = candidates.iter().find(|c| {
                            c.account_id == raw_id || c.label.as_deref() == Some(raw_id.as_str())
                        });
                        if let Some(cand) = matched {
                            (
                                Some(cand.account_id.clone()),
                                outcome.skip_same_account_retry,
                            )
                        } else {
                            tracing::warn!(
                                provider = %provider_id,
                                selected = %raw_id,
                                "provider.select_account chose an account outside host candidates; rejecting"
                            );
                            if attempt > 0 {
                                break;
                            }
                            (None, false)
                        }
                    }
                    None => {
                        if attempt > 0 {
                            break;
                        }
                        (None, outcome.skip_same_account_retry)
                    }
                },
                None => {
                    if attempt > 0 {
                        break;
                    }
                    (None, false)
                }
            };

            let account_id = selected_account
                .clone()
                .unwrap_or_else(|| default_account_id.clone());
            if tried_accounts.contains(&account_id) {
                tracing::warn!(
                    provider = %provider_id,
                    account_id = %account_id,
                    "provider.select_account chose an account already tried this round; stopping Tier-1 failover"
                );
                break;
            }

            let attempt_id = uuid::Uuid::new_v4().to_string();
            let started = std::time::Instant::now();
            match self
                .routes
                .stream_candidate_with_account(
                    req,
                    &mut self.s.request_bodies,
                    &mut self.s.request_tokens,
                    self.tc.session,
                    self.tc.message,
                    model,
                    reasoning,
                    selected_account.clone(),
                    skip_retry,
                )
                .await
            {
                Ok(st) => {
                    self.s.active_account_attempt = Some(ActiveAccountAttempt {
                        provider: provider_id,
                        model: model.to_string(),
                        account_id,
                        attempt_id,
                        started,
                    });
                    return Ok(st);
                }
                Err(e) => {
                    let latency_ms = started.elapsed().as_millis() as u64;
                    let info = classify_attempt_error(&e, attempt_id.clone());
                    self.emit_provider_attempt(
                        &hooks,
                        ProviderAttemptReport {
                            provider: provider_id.clone(),
                            model: model.to_string(),
                            account_id: account_id.clone(),
                            attempt_id,
                            outcome: "error",
                            http_status: info.http_status,
                            retry_after_secs: info.retry_after_secs,
                            latency_ms,
                            input_tokens: None,
                            output_tokens: None,
                            error_class: Some(info.error_class.clone()),
                        },
                    )
                    .await;
                    let failover = selected_account.is_some() && can_failover_account(&e);
                    tried_accounts.push(account_id);
                    last_error = Some(info);
                    last_provider_err = Some(e);
                    if !failover {
                        break;
                    }
                }
            }
        }

        Err(last_provider_err.unwrap_or_else(|| {
            ProviderError::Http(format!("no account available for provider `{provider_id}`"))
        }))
    }

    fn refresh_transcript(&mut self, proj: &Projection) {
        let changes = self
            .s
            .transcript
            .seq()
            .and_then(|seq| self.transcript_changes.take(seq, proj.last_seq));
        self.s.transcript.update(
            &self.tc.agent.name,
            proj,
            &self.model,
            &self.s.attachments,
            changes.as_deref(),
        );
        self.s
            .request_bodies
            .invalidate_from(self.s.transcript.unchanged_prefix());
    }

    async fn prepare_prompt(&mut self, proj: &Projection) -> Result<(), CoreError> {
        let wd = proj
            .session
            .workdir
            .as_deref()
            .map_or(self.tc.agent.workdir.as_path(), Path::new);
        let (init, gen_id) = (
            proj.session.initial_context.as_deref(),
            self.tc.binding.generation(),
        );
        let key_ok = self.prompt.generation == gen_id
            && self.prompt.model == self.model
            && self.prompt.workdir == wd
            && self.prompt.context.initial.as_deref() == init;
        if key_ok
            && !self
                .tc
                .engine
                .process_hooks()
                .handles(HookPoint::ToolVisibility)
            && !activation_hook_for(self.tc.session)
                .is_some_and(|h| h.handles(HookPoint::ToolVisibility))
        {
            return Ok(());
        }
        let tools = self
            .tc
            .engine
            .offered_tools(
                self.tc.session,
                Some(&self.tc.agent.name),
                &self.tc.resources,
                self.tc.depth,
                &self.model,
            )
            .await;
        if key_ok && tools == self.prompt.tools.as_deref().unwrap_or(&self.s.offered) {
            return Ok(());
        }
        let context = PromptContext {
            initial: init.map(str::to_owned),
            instructions: self.prompt.context.instructions.clone(),
        };
        let sys = messages::system_prompt(
            &self.tc.agent,
            wd,
            context.instructions.as_deref(),
            init,
            &tools,
            self.tc.binding.tools(),
        );
        self.s.prompt_rev += 1;
        self.prompt = RoundPrompt::new(
            gen_id,
            self.model.clone(),
            wd.to_owned(),
            context,
            sys,
            tools,
            &self.tc.engine.token_accounting,
        )?;
        Ok(())
    }

    async fn rebind(&mut self, proj: &Projection, pc: bool) -> Result<bool, CoreError> {
        let Some((cat_gen, base_agent, sc_tools, sc_hooks)) = &mut self.rebind else {
            return Ok(false);
        };
        let session = self.tc.session;
        let fresh = match self
            .tc
            .engine
            .rebind_round_catalog(&self.tc.binding, cat_gen, proj, &self.routes.router, pc)
            .await
        {
            Ok(None) => return Ok(false),
            Ok(Some(f)) if f.generation() != self.tc.binding.generation() => f,
            Ok(Some(f)) => {
                let mut next = (*self.tc).clone();
                next.binding = f;
                self.tc = Arc::new(next);
                return Ok(true);
            }
            Err(error) => {
                tracing::warn!(%session, %error, "round rebind failed; keeping the current runtime generation");
                return Ok(false);
            }
        };
        let sid = self.stable_id.as_str();
        let (mat, comp, roster) = match effective_agent_for_binding_with_sidecar_tools(
            base_agent,
            sid,
            &fresh,
            self.tc.guidance.as_deref(),
            sc_tools,
        )
        .and_then(|(m, c)| agent_roster(&fresh, sid).map(|r| (m, c, r)))
        {
            Ok(v) => v,
            Err(error) => {
                tracing::warn!(%session, %error, "round rebind failed to recompile resources; keeping the current runtime generation");
                return Ok(false);
            }
        };
        tracing::info!(%session, generation = ?fresh.generation(), "round rebind applied a new runtime generation");
        let mut hooks = fresh.bundle_hooks_for_agent(sid);
        if let Some(sh) = sc_hooks {
            hooks.extend(sh.entries().iter().cloned());
        }
        let hooks = (!hooks.is_empty())
            .then(|| Arc::new(HookChain::new(hooks).with_scope_pin(fresh.scope_pin())));
        let agents = self
            .tc
            .engine
            .annotate_agent_efforts_with(roster, Some(&fresh), Some((session, &mut self.effort_fb)))
            .await?;
        let mut next = (*self.tc).clone();
        (next.binding, next.agent, next.resources, next.agents) = (fresh, mat, comp, agents);
        next.perm(hooks.as_ref()).await?.generation();
        self.tc = Arc::new(next);
        replace_activation_hooks(session, hooks);
        Ok(true)
    }

    fn tool_gate(&mut self) -> TurnToolGate<'_> {
        TurnToolGate {
            ctx: GateCtx {
                tc: &self.tc,
                parent_session: self.s.parent_session,
                offered: &self.s.offered,
                own_call: false,
            },
            state: &mut self.s.tool_state,
        }
    }

    fn route_failed(
        &mut self,
        f: &Failure,
        retry: &mut Option<std::time::Duration>,
    ) -> Result<(), CoreError> {
        if let Some(route) = self.explicit_route {
            if !f.step_started {
                *retry = None;
            } else if retry.is_none() {
                route.finalize(Some(core_route_failure_class(&f.error, &self.cancel)))?;
            }
        }
        Ok(())
    }

    async fn open_explicit(
        &mut self,
        req: &mut CompletionRequest,
        route: &ExplicitTurnRoute,
    ) -> Result<(BatchEventStream, ModelRef), CoreError> {
        let cands = &route.route.candidates;
        let mut pending = None;
        for idx in self.s.route_candidate.unwrap_or(route.route.selected_index)..cands.len() {
            let cand = &cands[idx];
            route.begin_attempt(idx);
            match self
                .stream_cand(req, &cand.model, Some(cand.reasoning))
                .await
            {
                Ok(st) => {
                    if self.s.route_candidate.is_none() {
                        route.set_selected(idx, pending);
                    }
                    self.s.route_candidate = Some(idx);
                    return Ok((st, cand.model.clone()));
                }
                Err(e) => {
                    let fail = provider_route_failure_class(&e);
                    pending = Some(fail);
                    route.set_selected(idx, Some(fail));
                    if !(can_advance(&e)
                        && self.s.route_candidate.is_none()
                        && idx + 1 < cands.len())
                    {
                        if !self.cancel.is_cancelled() {
                            route.finalize(Some(fail))?;
                        }
                        return Err(CoreError::from(e));
                    }
                    tracing::warn!(from = %cand.model, to = %cands[idx + 1].model, error = %e, "pre-stream explicit route failure; advancing declared candidate");
                }
            }
        }
        let e = ProviderError::UnknownModel("explicit route has no candidate".into());
        if !self.cancel.is_cancelled() {
            route.finalize(Some(provider_route_failure_class(&e)))?;
        }
        Err(CoreError::from(e))
    }

    async fn open_fallback(
        &mut self,
        req: &mut CompletionRequest,
    ) -> Result<(BatchEventStream, ModelRef), CoreError> {
        if let Some(cm) = self.s.serving_model.clone() {
            let r = messages::reasoning_for_model(&cm, req.reasoning);
            return Ok((self.stream_cand(req, &cm, r).await?, cm));
        }
        let pref = req.model.clone();
        let gen_ = self.tc.engine.generation_for_session(Some(self.session));
        let cands: Vec<_> = gen_
            .model_fallbacks()
            .get(&pref)
            .map(Vec::as_slice)
            .unwrap_or(std::slice::from_ref(&pref))
            .to_vec();
        let (mut tried, mut last_fail) = (Vec::new(), None);
        for (i, cand) in cands.iter().enumerate() {
            tried.push(cand.clone());
            let r = messages::reasoning_for_model(cand, req.reasoning);
            match self.stream_cand(req, cand, r).await {
                Ok(st) => return Ok((st, cand.clone())),
                Err(e) => {
                    let Some(next) = cands.get(i + 1).filter(|_| can_advance(&e)) else {
                        last_fail = Some((cand.clone(), e));
                        break;
                    };
                    tracing::warn!(from = %cand, to = %next, error = %e, "pre-stream provider failure; advancing cross-model fallback chain");
                }
            }
        }
        let Some((mut failed, mut error)) = last_fail else {
            return Err(ProviderError::UnknownModel(req.model.to_string()).into());
        };
        let Some(hooks) = self.engine.active_hook_dispatcher(self.session) else {
            return Err(error.into());
        };
        while tried.len() < MODEL_FALLBACK_MAX_ATTEMPTS {
            let root_session = self.root_session().await;
            let Some(next) = hooks
                .model_fallback(NativeModelFallbackInput {
                    session: self.session,
                    root_session,
                    agent: Some(AgentName::new(self.stable_id.as_str())),
                    message: self.message,
                    model: failed.clone(),
                    error_class: ModelFailureClass::of(&error).as_str().to_string(),
                    error_message: sanitized_provider_error_summary(&error),
                    attempt: u32::try_from(tried.len()).unwrap_or(u32::MAX),
                    tried: tried.clone(),
                })
                .await
            else {
                break;
            };
            if tried.contains(&next) {
                tracing::warn!(model = %next, "model.fallback chose a model already tried this round; giving up");
                break;
            }
            tracing::warn!(from = %failed, to = %next, %error, "pre-stream provider failure; model.fallback hook chose the next model");
            tried.push(next.clone());
            let r = messages::reasoning_for_model(&next, req.reasoning);
            match self.stream_cand(req, &next, r).await {
                Ok(st) => return Ok((st, next)),
                Err(e) => (failed, error) = (next, e),
            }
        }
        Err(error.into())
    }
}

impl ToolGate for EngineHarness<'_> {
    fn begin_step(&mut self, step: u32, mixed_order: Option<Vec<ToolCallId>>) {
        self.tool_gate().begin_step(step, mixed_order);
    }
    fn end_step<'a>(&'a mut self) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move { self.tool_gate().end_step().await })
    }
    fn halt_step(&self) -> bool {
        self.done()
    }
    fn execute_step<'a>(
        &'a mut self,
        calls: Vec<ToolCall>,
        before: Vec<Event>,
        last: bool,
    ) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move { self.tool_gate().execute_step(calls, before, last).await })
    }
}

impl Harness for EngineHarness<'_> {
    fn before_round<'a>(
        &'a mut self,
        proj: &'a Projection,
    ) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            self.s.step_permit = None;
            let ov = std::mem::take(&mut self.s.tool_state.overloaded);
            if ov && self.s.recovering_overload {
                return Err(
                    ToolError::Overloaded("leaf tool capacity remains exhausted".into()).into(),
                );
            }
            self.s.recovering_overload = ov;
            if ov {
                tokio::select! {
                    biased;
                    () = self.cancel.cancelled() => return Err(CoreError::Cancelled),
                    () = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
                }
            }
            self.s.step_permit = Some(
                self.tc
                    .engine
                    .admit_step(self.reserved_step.take(), self.tc.depth, &self.tc.cancel)
                    .await?,
            );
            self.s.tool_state.defer_notices = false;
            self.validate().await?;
            if activation_hook_for(self.session).is_some_and(|h| !h.is_healthy()) {
                return Err(CoreError::Cancelled);
            }
            let sid = proj
                .session
                .agent
                .as_ref()
                .unwrap_or(&self.base_agent.name)
                .as_str();
            let changed_agent = self.stable_id != sid;
            if changed_agent {
                self.stable_id = sid.to_owned();
            }
            let mut refresh = changed_agent || self.projected_model != proj.session.model;
            if self.s.rounds > 0 {
                refresh |= self.rebind(proj, false).await?;
            }
            if refresh {
                self.projected_model.clone_from(&proj.session.model);
                let gen_ = self.engine.generation_for_session(Some(self.session));
                self.model = self.engine.requested_turn_model(
                    &gen_,
                    self.overlays.then_some(&self.binding),
                    &self.stable_id,
                    self.explicit_model,
                    proj,
                    self.base_agent,
                );
            }
            self.s.parent_session = proj.session.parent;
            for (blob, mime) in messages::attachment_blobs(proj) {
                if !self.s.attachments.contains_key(&blob)
                    && let Some(bytes) = self.engine.store.file_blob(self.session, &blob).await?
                {
                    self.s
                        .attachments
                        .insert(blob, crate::engine::attachments::data_url(&mime, &bytes));
                }
            }
            self.prepare_prompt(proj).await?;
            let route = self.routes.resolve(&self.model);
            let window = route
                .as_deref()
                .map(|r| rewrite_host::resolved_window(r, self.compact_max_context));
            self.refresh_transcript(proj);
            let errors = rewrite_host::HostErrors::default();
            let log = rewrite_host::TurnLog {
                engine: &self.engine,
                actor_claim: self.claim(),
                cancel: Some(&self.cancel),
                errors: &errors,
            };
            let transcript = rewrite_host::TurnTranscript {
                agent: &self.agent,
                model: &self.model,
                attachments: &self.s.attachments,
            };
            let models = rewrite_host::TurnModels {
                engine: &self.engine,
                depth: self.depth,
                router: &self.routes.router,
                resolved: Some((&self.model, route.as_deref())),
                cancel: Some(&self.cancel),
                errors: &errors,
            };
            let todo_offered = self
                .prompt
                .tools
                .as_deref()
                .unwrap_or(&self.s.offered)
                .iter()
                .any(|t| t.name.as_str() == kernel::tools::TODO);
            let cx = RewriteCtx {
                session: self.session,
                message: self.message,
                model: &self.model,
                projection: proj,
                window,
                overhead_tokens: self.prompt.overhead_tokens,
                pressure: None,
                workdir: &self.prompt.workdir,
                token_accounting: self.engine.token_accounting.mode(),
                log: &log,
                transcript: &transcript,
                models: Some(&models),
                hooks: Some(&self.engine),
                todo_offered,
            };
            kernel::before_round_cached(cx, self.binding.rewriters(), &self.s.transcript)
                .await
                .map_err(|e| errors.into_error(e))
        })
    }

    fn request<'a, 'b>(
        &'a mut self,
        view: &'a View<'b>,
    ) -> BoxFuture<'a, Result<CompletionRequest, CoreError>> {
        Box::pin(async move {
            let effort = self
                .tc
                .engine
                .effective_effort_with(
                    self.routes
                        .resolve(&self.model)
                        .and_then(|r| r.reasoning_default()),
                    &self.model,
                    Some(&self.stable_id),
                    self.tc.agent.reasoning,
                    Some(&self.tc.binding),
                    Some((self.tc.session, &mut self.effort_fb)),
                )
                .await?
                .effort;
            self.prepare_prompt(view.projection).await?;
            if self.prompt.digests != self.recorded_digests {
                let ev = binding_recorded(
                    self.session,
                    self.message,
                    self.binding.generation(),
                    self.prompt.digests.clone(),
                );
                self.engine
                    .emit_for_actor(self.claim(), self.session, ev)
                    .await?;
                self.recorded_digests.clone_from(&self.prompt.digests);
            }
            if self.s.transcript.seq() != Some(view.projection.last_seq) {
                self.refresh_transcript(view.projection);
            }
            let tools = self
                .prompt
                .tools
                .take()
                .unwrap_or_else(|| std::mem::take(&mut self.s.offered));
            let mut req = kernel::request::request_with_messages(
                &self.prompt.system,
                tools,
                &self.model,
                self.s.transcript.take_messages(),
                effort,
            );
            if let Some(hooks) = self
                .engine
                .active_hook_dispatcher(self.session)
                .filter(|h| h.handles(HookPoint::ChatParams))
            {
                let root_session = self.root_session().await;
                self.s.request_edits = hooks
                    .chat_params_with_edits(
                        ChatParamsContext {
                            session: self.session,
                            root_session,
                            agent: Some(AgentName::new(self.stable_id.as_str())),
                            message: self.message,
                        },
                        &mut req,
                    )
                    .await;
            }
            let tracked = !self.s.request_edits.untracked && self.s.request_edits.tools.is_none();
            let same_prompt = tracked && req.system.as_deref() == Some(self.prompt.system.as_str());
            let unchanged = self.s.request_edits.unchanged_messages(req.messages.len());
            self.s.request_tokens = self.s.transcript.request_tokens(
                &req,
                unchanged,
                same_prompt.then_some(self.prompt.overhead_tokens),
            );
            self.s
                .request_bodies
                .begin_request(unchanged.unwrap_or(0), tracked.then_some(self.s.prompt_rev));
            Ok(req)
        })
    }

    fn request_sha256(&mut self, req: &CompletionRequest) -> Result<String, CoreError> {
        let e = &self.s.request_edits;
        self.s.transcript.request_sha256(
            req,
            (!e.untracked && e.tools.is_none()).then_some(self.s.prompt_rev),
            e.unchanged_messages(req.messages.len()).unwrap_or(0),
        )
    }

    fn reclaim_request(&mut self, req: CompletionRequest) {
        let mut edits = std::mem::take(&mut self.s.request_edits);
        self.s
            .request_bodies
            .invalidate_from(edits.unchanged_messages(req.messages.len()).unwrap_or(0));
        self.prompt.tools = edits.tools.take();
        if edits.untracked {
            self.s.transcript = RenderedTranscriptCache::default();
            if self.prompt.tools.is_none() {
                self.s.prompt_rev += 1;
                self.prompt.overhead_tokens = self.engine.token_accounting.estimate_request(
                    &[],
                    Some(&self.prompt.system),
                    &req.tools,
                    ReasoningReplayPolicy::None,
                );
            }
        } else {
            self.s
                .transcript
                .reclaim_messages(edits.restore_messages(req.messages));
        }
        self.s.offered = req.tools;
    }

    fn open<'a>(
        &'a mut self,
        req: &'a mut CompletionRequest,
    ) -> BoxFuture<'a, Result<Option<(BatchEventStream, ModelRef)>, CoreError>> {
        Box::pin(async move {
            let cancel = self.cancel.clone();
            if self.s.step_permit.is_none() {
                self.s.step_permit = Some(
                    self.tc
                        .engine
                        .admit_step(self.reserved_step.take(), self.tc.depth, &cancel)
                        .await?,
                );
            }
            self.s.stream_permit = Some(self.engine.admit_model_stream(self.depth, &cancel).await?);
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(None),
                r = self.validate() => r?,
            }
            let res = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(None),
                o = async {
                    match self.explicit_route {
                        Some(route) => self.open_explicit(req, route).await,
                        None => self.open_fallback(req).await,
                    }
                } => o,
            };
            match res {
                Ok((st, model)) => {
                    self.s.serving_model = Some(model.clone());
                    Ok(Some((st, model)))
                }
                Err(_) if cancel.is_cancelled() => Ok(None),
                Err(e) => Err(e),
            }
        })
    }

    fn failed<'a>(&'a mut self, failure: &'a Failure) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            (self.s.stream_permit, self.s.step_permit) = (None, None);
            if let Some(att) = self.s.active_account_attempt.take()
                && let Some(hooks) = self.engine.active_hook_dispatcher(self.session)
            {
                let (http_status, retry_after_secs, error_class) = match &failure.error {
                    CoreError::Provider(pe) => {
                        let info = classify_attempt_error(pe, att.attempt_id.clone());
                        (
                            info.http_status,
                            info.retry_after_secs,
                            Some(info.error_class),
                        )
                    }
                    CoreError::Cancelled => (None, None, Some("cancelled".to_owned())),
                    _ => (None, None, Some("internal".to_owned())),
                };
                self.emit_provider_attempt(
                    &hooks,
                    ProviderAttemptReport {
                        provider: att.provider,
                        model: att.model,
                        account_id: att.account_id,
                        attempt_id: att.attempt_id,
                        outcome: "mid_stream_error",
                        http_status,
                        retry_after_secs,
                        latency_ms: att.started.elapsed().as_millis() as u64,
                        input_tokens: None,
                        output_tokens: None,
                        error_class,
                    },
                )
                .await;
            }
            if self.cancel.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let dl = deadline::current();
            let retryable = matches!(
                &failure.error,
                CoreError::Provider(e)
                    if matches!(
                        e.retry_class(),
                        ProviderRetryClass::Transient
                            | ProviderRetryClass::InterruptedBody
                            | ProviderRetryClass::TruncatedBody
                    )
            );
            let mut retry = self
                .engine
                .round_retry_waits
                .get(self.s.retries)
                .copied()
                .filter(|&w| {
                    !failure.saw_text
                        && !failure.saw_tool_call
                        && retryable
                        && !self.cancel.is_cancelled()
                        && dl.is_none_or(|d| d.remaining().saturating_sub(d.final_window()) > w)
                });
            self.route_failed(failure, &mut retry)?;
            if self.cancel.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            if let Some(wait) = retry {
                if failure.step_started {
                    let (s, m) = (self.session, self.message);
                    let disc: Vec<_> = self
                        .engine
                        .store
                        .with_projection(s, |p| {
                            p.session
                                .messages
                                .iter()
                                .find(|r| r.id == m)
                                .and_then(|r| r.parts.get(r.last_step_start?..))
                                .unwrap_or_default()
                                .iter()
                                .map(|pt| Event::PartDeleted {
                                    session: s,
                                    message: m,
                                    part: pt.id(),
                                })
                                .collect()
                        })
                        .await?;
                    if !disc.is_empty() {
                        self.emit_batch(disc).await?;
                    }
                }
                self.s.retries += 1;
                tracing::warn!(name: "round_retry", session = %self.session, retry = self.s.retries, error = %failure.error, "provider round failed; waiting {wait:?} before retry");
                tokio::select! {
                    biased;
                    () = self.cancel.cancelled() => {}
                    () = tokio::time::sleep(wait) => {}
                }
                if self.cancel.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                if dl.is_none_or(|d| d.stage() < Stage::Final) {
                    return Ok(true);
                }
                self.route_failed(failure, &mut None)?;
            }
            Ok(false)
        })
    }

    fn collected<'a>(&'a mut self, round: &'a Round) -> BoxFuture<'a, Result<(), CoreError>> {
        Box::pin(async move {
            self.s.stream_permit = None;
            if let Some(att) = self.s.active_account_attempt.take()
                && let Some(hooks) = self.engine.active_hook_dispatcher(self.session)
            {
                self.emit_provider_attempt(
                    &hooks,
                    ProviderAttemptReport {
                        provider: att.provider,
                        model: att.model,
                        account_id: att.account_id,
                        attempt_id: att.attempt_id,
                        outcome: "ok",
                        http_status: Some(200),
                        retry_after_secs: None,
                        latency_ms: att.started.elapsed().as_millis() as u64,
                        input_tokens: round.tokens.map(|t| t.input),
                        output_tokens: round.tokens.map(|t| t.output),
                        error_class: None,
                    },
                )
                .await;
            }
            if let Some(ran) = self.ran_known_tool.as_deref_mut()
                && !*ran
            {
                *ran = round.tool_calls.iter().any(|c| {
                    [kernel::tools::REWRITE, kernel::tools::TODO].contains(&c.name.as_str())
                        || self.tc.resources.resolve_tool(&c.name).is_some()
                });
            }
            if let Some(route) = self.explicit_route {
                route.finalize(None)?;
                self.s.route_candidate = None;
            }
            self.s.serving_model = None;
            self.s.reasoning_tokens = round.tokens.map(|t| t.reasoning);
            self.s.last_finish = Some(round.finish);
            self.s.output_tokens = round.tokens.map(|t| t.output);
            if !round.tool_calls.is_empty() {
                self.s.empty_turns = 0;
            }
            if let Some(t) = round.tokens {
                self.s
                    .total_tokens
                    .get_or_insert_with(TokenUsage::default)
                    .add(t);
            }
            self.s.retries = 0;
            self.s.rounds += 1;
            Ok(())
        })
    }

    fn before_end<'a>(&'a mut self) -> BoxFuture<'a, Result<bool, CoreError>> {
        Box::pin(async move {
            let proj = self.engine.store.read_projection_core(self.session).await?;
            let parts = proj
                .session
                .messages
                .iter()
                .find(|r| r.id == self.message)
                .and_then(|r| r.parts.get(r.last_step_start.unwrap_or(0)..))
                .unwrap_or_default();
            if parts
                .iter()
                .any(|p| matches!(p, PartProjection::Text { text, .. } if !text.trim().is_empty()))
            {
                self.s.empty_turns = 0;
                return Ok(false);
            }
            let has_r = parts.iter().any(
                |p| matches!(p, PartProjection::Reasoning { text, .. } if !text.trim().is_empty()),
            ) || self.s.reasoning_tokens.is_some_and(|n| n > 0);
            if (!has_r && self.s.last_finish != Some(FinishReason::Length))
                || self.s.empty_turns >= kernel::EMPTY_TURN_NOTICES
                || self.cancel.is_cancelled()
                || deadline::current().is_some_and(|d| d.stage() >= Stage::Final)
            {
                return Ok(false);
            }
            self.s.empty_turns += 1;
            let evs = kernel::empty_turn_events(self.session, parts, self.s.output_tokens);
            self.emit_batch(evs).await?;
            Ok(true)
        })
    }

    fn done(&self) -> bool {
        self.s.tool_state.done
    }
    fn deadline_delivery_tool(&self) -> Result<Option<&str>, CoreError> {
        Ok(delivery_tool(&self.resources, &self.s.offered))
    }
    fn compact_max_context(&self) -> u32 {
        self.compact_max_context
    }
    fn served_price(&mut self, model: &ModelRef) -> Option<crate::provider::ModelCost> {
        self.routes.resolve(model)?.capabilities().cost
    }

    fn served_route(&self, m: &ModelRef) -> Option<(ReasoningReplayPolicy, bool)> {
        self.routes
            .resolved
            .get(m)?
            .as_ref()
            .map(|r| (r.reasoning_replay_policy(), r.sends_tool_images()))
    }
}
