//! Reconcile desired MCP and plugin sources into the runtime registry, plus MCP control.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use crate::app::lock_unpoison;
use crate::engine::{
    RuntimeRefreshError, RuntimeRegistry, RuntimeSource, RuntimeSourceExport, RuntimeSourceId,
    RuntimeSourceKind, RuntimeSourceOwner,
};
use crate::plugin::config::PluginSpec;
use crate::plugin::mcp::{McpExposure, McpServerConfig, McpStatus, PreparedMcpServer};
use crate::tool::{ToolNamespace, ToolPermission};
use hya_native_v3_wire::domain::ConfigGeneration;
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

pub(crate) type SourceId = RuntimeSourceId;
pub(crate) type PreparedResult = Result<(RuntimeSource, [u8; 32]), (SourceId, String)>;
type ControlFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum DesiredSpec {
    Mcp(McpServerConfig),
    Plugin(PluginSpec),
}
impl DesiredSpec {
    fn enabled(&self) -> bool {
        !matches!(self, Self::Mcp(s) if s.enabled == Some(false))
    }
}

#[derive(Clone)]
pub(crate) struct DesiredSource {
    pub(crate) id: SourceId,
    pub(crate) spec: DesiredSpec,
}
impl DesiredSource {
    pub(crate) fn mcp(id: SourceId, spec: McpServerConfig) -> Self {
        Self {
            id,
            spec: DesiredSpec::Mcp(normalize_mcp(spec)),
        }
    }
    pub(crate) fn plugin(id: SourceId, spec: PluginSpec) -> Self {
        Self {
            id,
            spec: DesiredSpec::Plugin(spec),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObservedState {
    Connecting,
    Ready,
    Failed,
    Removed,
}
#[derive(Clone)]
struct ObservedRecord {
    ticket: Option<u64>,
    state: ObservedState,
    declaration_digest: Option<[u8; 32]>,
    typed_error: Option<String>,
}
impl ObservedRecord {
    fn plain(ticket: Option<u64>, state: ObservedState) -> Self {
        Self {
            ticket,
            state,
            declaration_digest: None,
            typed_error: None,
        }
    }
}

#[derive(Default)]
struct ReconcileState {
    desired_revision: u64,
    desired: BTreeMap<SourceId, DesiredSpec>,
    attempt: BTreeMap<SourceId, u64>,
    observed: BTreeMap<SourceId, ObservedRecord>,
}
pub(crate) struct RuntimeReconciler {
    io_tasks: Option<tokio_util::task::TaskTracker>,
    pub(crate) registry: Arc<RuntimeRegistry>,
    state: Mutex<ReconcileState>,
}
pub(crate) struct ReconcilePlan {
    tickets: BTreeMap<SourceId, u64>,
    sources: Vec<DesiredSource>,
}

#[derive(Debug, Error)]
pub(crate) enum ReconcileError {
    #[error("desired revision exhausted")]
    RevisionExhausted,
    #[error("duplicate desired source {0}")]
    DuplicateSource(SourceId),
    #[error("stale reconciliation attempt for revision {attempted}; current is {current}")]
    StaleAttempt { attempted: u64, current: u64 },
    #[error("invalid prepared result: {0}")]
    InvalidPrepared(String),
    #[error("source preparation failed for {source_id}: {error}")]
    PreparationFailed { source_id: SourceId, error: String },
    #[error(transparent)]
    Runtime(#[from] RuntimeRefreshError),
}

impl RuntimeReconciler {
    #[must_use]
    pub fn new(registry: Arc<RuntimeRegistry>) -> Self {
        Self {
            registry,
            state: Mutex::new(ReconcileState::default()),
            io_tasks: None,
        }
    }
    pub(crate) fn with_io_tasks(mut self, tasks: tokio_util::task::TaskTracker) -> Self {
        self.io_tasks = Some(tasks);
        self
    }
    pub(crate) fn replace_desired(
        &self,
        desired: Vec<DesiredSource>,
    ) -> Result<ReconcilePlan, ReconcileError> {
        let mut next = BTreeMap::new();
        for s in desired {
            if next.insert(s.id.clone(), s.spec).is_some() {
                return Err(ReconcileError::DuplicateSource(s.id));
            }
        }
        let mut state = lock_unpoison(&self.state);
        self.apply_desired_locked(&mut state, next, &BTreeSet::new())
    }
    pub(crate) fn replace_plugins(
        &self,
        specs: Option<Vec<PluginSpec>>,
        explicit: bool,
    ) -> Result<ReconcilePlan, ReconcileError> {
        let mut state = lock_unpoison(&self.state);
        let mut next = state.desired.clone();
        if let Some(specs) = specs {
            next.retain(|id, _| id.kind() != RuntimeSourceKind::Plugin);
            for s in specs {
                next.insert(SourceId::plugin(s.id.clone()), DesiredSpec::Plugin(s));
            }
        }
        let retry = if explicit {
            next.keys().cloned().collect()
        } else {
            BTreeSet::new()
        };
        self.apply_desired_locked(&mut state, next, &retry)
    }
    pub(crate) fn replace_config_mcp(
        &self,
        old: &super::reload::McpMap,
        new: &super::reload::McpMap,
    ) -> Result<ReconcilePlan, ReconcileError> {
        let mut state = lock_unpoison(&self.state);
        let mut next = state.desired.clone();
        for name in old.keys().filter(|n| !new.contains_key(*n)) {
            next.remove(&SourceId::mcp(name.clone()));
        }
        for (name, spec) in new {
            if old.get(name) != Some(spec) {
                next.insert(
                    SourceId::mcp(name.clone()),
                    DesiredSpec::Mcp(normalize_mcp(spec.clone())),
                );
            }
        }
        self.apply_desired_locked(&mut state, next, &BTreeSet::new())
    }
    pub(crate) fn upsert_mcp(
        &self,
        name: String,
        config: McpServerConfig,
    ) -> Result<ReconcilePlan, ReconcileError> {
        let id = SourceId::mcp(name);
        let mut state = lock_unpoison(&self.state);
        let mut next = state.desired.clone();
        next.insert(id.clone(), DesiredSpec::Mcp(normalize_mcp(config)));
        self.apply_desired_locked(&mut state, next, &BTreeSet::from([id]))
    }
    pub(crate) fn set_mcp_enabled(
        &self,
        name: &str,
        enabled: bool,
    ) -> Result<Option<ReconcilePlan>, ReconcileError> {
        let id = SourceId::mcp(name);
        let mut state = lock_unpoison(&self.state);
        let Some(DesiredSpec::Mcp(mut cfg)) = state.desired.get(&id).cloned() else {
            return Ok(None);
        };
        cfg.enabled = Some(enabled);
        let mut next = state.desired.clone();
        next.insert(id.clone(), DesiredSpec::Mcp(normalize_mcp(cfg)));
        self.apply_desired_locked(&mut state, next, &BTreeSet::from([id]))
            .map(Some)
    }
    fn apply_desired_locked(
        &self,
        state: &mut ReconcileState,
        next: BTreeMap<SourceId, DesiredSpec>,
        retry: &BTreeSet<SourceId>,
    ) -> Result<ReconcilePlan, ReconcileError> {
        let rev = state
            .desired_revision
            .checked_add(1)
            .ok_or(ReconcileError::RevisionExhausted)?;
        let removed: BTreeSet<_> = state
            .desired
            .iter()
            .filter(|(id, r)| r.enabled() && next.get(*id).is_none_or(|n| !n.enabled()))
            .map(|(id, _)| id.clone())
            .collect();
        let changed: Vec<_> = next
            .iter()
            .filter(|(id, r)| {
                let spec_diff = state
                    .desired
                    .get(*id)
                    .is_none_or(|o| !o.enabled() || o != *r);
                let retry_failed = retry.contains(*id)
                    && !state.attempt.contains_key(*id)
                    && state
                        .observed
                        .get(*id)
                        .is_none_or(|o| o.state != ObservedState::Ready);
                r.enabled() && (spec_diff || retry_failed)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let sources = changed
            .iter()
            .filter_map(|id| {
                next.get(id).map(|s| DesiredSource {
                    id: id.clone(),
                    spec: s.clone(),
                })
            })
            .collect();
        state.desired_revision = rev;
        state.desired = next;
        state
            .attempt
            .retain(|id, _| state.desired.get(id).is_some_and(DesiredSpec::enabled));
        let mut tickets = BTreeMap::new();
        for id in changed {
            state.attempt.insert(id.clone(), rev);
            state.observed.insert(
                id.clone(),
                ObservedRecord::plain(Some(rev), ObservedState::Connecting),
            );
            tickets.insert(id, rev);
        }
        if !removed.is_empty() {
            self.registry.refresh(|c| {
                c.remove_sources(&removed);
                Ok(())
            })?;
            for id in removed {
                state.attempt.remove(&id);
                state
                    .observed
                    .insert(id, ObservedRecord::plain(None, ObservedState::Removed));
            }
        }
        Ok(ReconcilePlan { tickets, sources })
    }
    fn finish(
        &self,
        plan: &ReconcilePlan,
        result: PreparedResult,
    ) -> Result<Option<ConfigGeneration>, ReconcileError> {
        let id = match &result {
            Ok((s, _)) => s.id().clone(),
            Err((id, _)) => id.clone(),
        };
        let &ticket = plan
            .tickets
            .get(&id)
            .ok_or_else(|| ReconcileError::InvalidPrepared(format!("unexpected source {id}")))?;
        let mut state = lock_unpoison(&self.state);
        match state.attempt.get(&id) {
            Some(&a) if a == ticket => {}
            Some(&a) => {
                return Err(ReconcileError::StaleAttempt {
                    attempted: ticket,
                    current: a,
                });
            }
            None => match state.observed.get(&id).and_then(|o| o.ticket) {
                Some(c) if c > ticket => {
                    return Err(ReconcileError::StaleAttempt {
                        attempted: ticket,
                        current: c,
                    });
                }
                _ if !state.desired.get(&id).is_some_and(DesiredSpec::enabled) => {
                    return Err(ReconcileError::StaleAttempt {
                        attempted: ticket,
                        current: state.desired_revision,
                    });
                }
                _ => {
                    return Err(ReconcileError::InvalidPrepared(format!(
                        "missing active attempt for {id}"
                    )));
                }
            },
        }
        let mut published = None;
        let outcome = match result {
            Err((_, error)) => Err(ReconcileError::PreparationFailed {
                source_id: id.clone(),
                error,
            }),
            Ok((src, digest)) => {
                let before = self.registry.effective_manifest().generation;
                self.registry
                    .refresh(|c| c.upsert_sources(vec![src]))
                    .map(|g| {
                        published = (g != before).then_some(g);
                        Some(digest)
                    })
                    .map_err(ReconcileError::Runtime)
            }
        };
        state.attempt.remove(&id);
        let (obs_state, digest, err) = match &outcome {
            Ok(d) => (ObservedState::Ready, *d, None),
            Err(ReconcileError::PreparationFailed { error, .. }) => {
                (ObservedState::Failed, None, Some(error.clone()))
            }
            Err(e) => (ObservedState::Failed, None, Some(e.to_string())),
        };
        state.observed.insert(
            id,
            ObservedRecord {
                ticket: Some(ticket),
                state: obs_state,
                declaration_digest: digest,
                typed_error: err,
            },
        );
        outcome.map(|_| published)
    }
    pub(crate) async fn reconcile_plan(
        &self,
        plan: ReconcilePlan,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<(), ReconcileError> {
        if plan.tickets.is_empty() {
            return Ok(());
        }
        let _cancel = CancelUnfinished {
            state: &self.state,
            tickets: &plan.tickets,
        };
        let mut set = tokio::task::JoinSet::new();
        let mut tasks = BTreeMap::new();
        for source in plan.sources.iter().cloned() {
            let id = source.id.clone();
            let h = set.spawn(crate::plugin::child_io::io_tasks::scope(
                self.io_tasks.clone(),
                async move {
                    match source.spec {
                        DesiredSpec::Mcp(c) => prepare_mcp(source.id, c).await,
                        DesiredSpec::Plugin(p) => {
                            crate::app::plugin_adapter::prepare_plugin_source(source.id, p).await
                        }
                    }
                },
            ));
            tasks.insert(h.id(), id);
        }
        let mut first_error = None;
        loop {
            let joined = tokio::select! {
                biased;
                () = stop.cancelled() => {
                    set.abort_all();
                    while set.join_next().await.is_some() {}
                    return Err(ReconcileError::InvalidPrepared("runtime reconciliation cancelled".into()));
                }
                j = set.join_next_with_id() => match j { Some(j) => j, None => break },
            };
            let res = match joined {
                Ok((id, r)) => {
                    tasks.remove(&id);
                    r
                }
                Err(e) => {
                    let src = tasks.remove(&e.id()).ok_or_else(|| {
                        ReconcileError::InvalidPrepared(format!(
                            "source preparation task {} had no source ticket",
                            e.id()
                        ))
                    })?;
                    Err((src, format!("SOURCE_PREPARE_TASK_FAILED: {e}")))
                }
            };
            if let Err(e) = self.finish(&plan, res) {
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Fails every attempt of a plan that `finish` did not reach, when `reconcile_plan` is stopped
/// or its future is dropped; otherwise the stale attempt blocks identical upserts and retries.
struct CancelUnfinished<'a> {
    state: &'a Mutex<ReconcileState>,
    tickets: &'a BTreeMap<SourceId, u64>,
}
impl Drop for CancelUnfinished<'_> {
    fn drop(&mut self) {
        let mut state = lock_unpoison(self.state);
        for (id, &ticket) in self.tickets {
            if state.attempt.get(id) == Some(&ticket) {
                state.attempt.remove(id);
                state.observed.insert(
                    id.clone(),
                    ObservedRecord {
                        ticket: Some(ticket),
                        state: ObservedState::Failed,
                        declaration_digest: None,
                        typed_error: Some("cancelled".into()),
                    },
                );
            }
        }
    }
}

pub(crate) struct RuntimeMcpControl {
    reconciler: Arc<RuntimeReconciler>,
}
impl RuntimeMcpControl {
    #[must_use]
    pub fn new(reconciler: Arc<RuntimeReconciler>) -> Self {
        Self { reconciler }
    }
    async fn run_plan<T>(&self, plan: ReconcilePlan, ok: T) -> Result<T, String> {
        match self
            .reconciler
            .reconcile_plan(plan, tokio_util::sync::CancellationToken::new())
            .await
        {
            Ok(()) | Err(ReconcileError::PreparationFailed { .. }) => Ok(ok),
            Err(e) => Err(e.to_string()),
        }
    }
}

impl crate::server::McpControl for RuntimeMcpControl {
    fn status(&self) -> ControlFuture<'_, BTreeMap<String, McpStatus>> {
        Box::pin(async move {
            let state = lock_unpoison(&self.reconciler.state);
            let eff = self.reconciler.registry.effective_manifest();
            let keys: BTreeSet<_> = state
                .desired
                .keys()
                .chain(state.observed.keys())
                .chain(eff.sources.keys())
                .filter(|s| s.kind() == RuntimeSourceKind::Mcp)
                .cloned()
                .collect();
            keys.into_iter()
                .map(|src| {
                    let obs = state.observed.get(&src);
                    let eff_src = eff.sources.get(&src);
                    let matched = obs.and_then(|o| o.declaration_digest).is_some()
                        && obs.and_then(|o| o.declaration_digest)
                            == eff_src.map(|m| m.declaration_digest);
                    let v = match obs.map_or(ObservedState::Removed, |o| o.state) {
                        ObservedState::Connecting => McpStatus::Connecting,
                        ObservedState::Ready if eff_src.is_some() && matched => {
                            McpStatus::Connected
                        }
                        ObservedState::Failed => McpStatus::Failed {
                            error: obs
                                .and_then(|o| o.typed_error.clone())
                                .unwrap_or_else(|| "MCP reconciliation failed".into()),
                        },
                        ObservedState::Removed if state.desired.contains_key(&src) => {
                            McpStatus::Disabled
                        }
                        ObservedState::Ready | ObservedState::Removed => McpStatus::Failed {
                            error: format!(
                                "MCP source is not effective in generation {}",
                                eff.generation.get()
                            ),
                        },
                    };
                    (src.configured_id().to_string(), v)
                })
                .collect()
        })
    }
    fn upsert(
        &self,
        name: String,
        config: McpServerConfig,
    ) -> ControlFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if !crate::plugin::mcp::bridge::valid_server_name(&name) {
                return Err(format!(
                    "MCP server name `{name}` must be a valid namespace segment"
                ));
            }
            let plan = self
                .reconciler
                .upsert_mcp(name, config)
                .map_err(|e| e.to_string())?;
            self.run_plan(plan, ()).await
        })
    }
    fn set_enabled(&self, name: String, enabled: bool) -> ControlFuture<'_, Result<bool, String>> {
        Box::pin(async move {
            let Some(plan) = self
                .reconciler
                .set_mcp_enabled(&name, enabled)
                .map_err(|e| e.to_string())?
            else {
                return Ok(false);
            };
            self.run_plan(plan, true).await
        })
    }
    fn resources(&self) -> ControlFuture<'_, BTreeMap<String, Value>> {
        Box::pin(async move {
            self.reconciler
                .registry
                .effective_manifest()
                .sources
                .into_iter()
                .filter(|(s, _)| s.kind() == RuntimeSourceKind::Mcp)
                .flat_map(|(_, m)| {
                    m.resources
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<Vec<_>>()
                })
                .collect()
        })
    }
    fn tools(&self) -> ControlFuture<'_, BTreeMap<String, Vec<String>>> {
        Box::pin(async move {
            self.reconciler
                .registry
                .effective_manifest()
                .sources
                .into_iter()
                .filter(|(s, _)| s.kind() == RuntimeSourceKind::Mcp)
                .map(|(s, m)| (s.configured_id().to_string(), m.exports))
                .collect()
        })
    }
}

struct McpOwner(PreparedMcpServer);
impl RuntimeSourceOwner for McpOwner {
    fn shutdown(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.0.shutdown())
    }
}

fn normalize_mcp(mut spec: McpServerConfig) -> McpServerConfig {
    spec.enabled = Some(spec.enabled != Some(false));
    spec.env = Some(spec.env.unwrap_or_default());
    let default_ms = crate::plugin::mcp::client::DEFAULT_CALL_TIMEOUT.as_millis() as u64;
    spec.timeout_ms = Some(spec.timeout_ms.unwrap_or(default_ms));
    spec.transport = Some(match (spec.url.is_some(), spec.transport.as_deref()) {
        (false, _) => "stdio".into(),
        (true, None | Some("http" | "streamable_http")) => "http".into(),
        (true, Some(v)) => v.into(),
    });
    spec
}

pub(crate) fn update_bytes(digest: &mut Sha256, value: &[u8]) {
    digest.update(value.len().to_be_bytes());
    digest.update(value);
}

async fn prepare_mcp(id: SourceId, mut config: McpServerConfig) -> PreparedResult {
    for v in config.env.iter_mut().flat_map(|e| e.values_mut()) {
        match crate::app::config::resolve_secret(v) {
            Ok(r) => *v = r,
            Err(e) => return Err((id, format!("MCP_ENV_FAILED: {e:#}"))),
        }
    }
    let server = crate::plugin::mcp::prepare(id.configured_id().to_string(), config.clone())
        .await
        .map_err(|e| (id.clone(), format!("MCP_START_FAILED: {e}")))?;
    let (tools, resources) = (server.tools_with_effects(), server.resources());
    let prefix = format!("mcp__{}__", server.name());
    let ns = Arc::new(ToolNamespace {
        name: format!("mcp__{}", server.name()),
        description: config.description.clone(),
        instructions: server.instructions().map(str::to_owned),
    });
    let mut h = Sha256::new();
    h.update(b"hya:mcp-declaration:v2\0");
    for p in [
        serde_json::to_vec(&ns),
        serde_json::to_vec(&(config.exposure, &config.tool_exposure)),
        serde_json::to_vec(&resources),
    ]
    .into_iter()
    .flatten()
    {
        update_bytes(&mut h, &p);
    }
    for (t, eff) in tools {
        if let Ok(b) = serde_json::to_vec(&t.schema()) {
            update_bytes(&mut h, &b);
        }
        if let Some(e) = eff
            && let Ok(b) = serde_json::to_vec(e)
        {
            update_bytes(&mut h, &b);
        }
    }
    let exports = tools
        .iter()
        .filter_map(|(t, eff)| {
            let name = t.name();
            let source = server.source_tool_name(name);
            let exp = config
                .exposure_of(source.unwrap_or_else(|| name.strip_prefix(&prefix).unwrap_or(name)));
            (exp != McpExposure::Hidden).then(|| {
                RuntimeSourceExport::tool(name, name, Vec::new(), t.clone(), ToolPermission::Mcp)
                    .with_effect_selector(eff.clone())
                    .with_code_only(exp == McpExposure::Code)
                    .with_namespace(Some(ns.clone()))
            })
        })
        .collect();
    let digest: [u8; 32] = h.finalize().into();
    let src = RuntimeSource::new(id, digest, Arc::new(McpOwner(server)), exports)
        .with_resources(resources);
    Ok((src, digest))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use crate::server::McpControl as _;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn reconciler() -> Arc<RuntimeReconciler> {
        let catalog = Arc::new(
            crate::engine::agent_catalog::AgentCatalog::new(Arc::new(
                crate::bundle::BundleCatalog::from_verified_catalogs(&[]).unwrap(),
            ))
            .unwrap(),
        );
        Arc::new(RuntimeReconciler::new(Arc::new(RuntimeRegistry::new(
            crate::core_kernel::kernel::tools::standard_registry(),
            catalog,
        ))))
    }

    // A stdio MCP server that never answers the handshake.
    fn silent_server() -> McpServerConfig {
        McpServerConfig {
            command: vec!["sleep".into(), "5".into()],
            ..McpServerConfig::default()
        }
    }

    #[tokio::test]
    async fn cancelled_reconcile_fails_the_attempt_and_allows_a_retry() {
        let r = reconciler();
        let plan = r.upsert_mcp("dropped".into(), silent_server()).unwrap();
        let run = r.reconcile_plan(plan, CancellationToken::new());
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run)
                .await
                .is_err()
        );
        let plan = r.upsert_mcp("stopped".into(), silent_server()).unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        assert!(r.reconcile_plan(plan, stop).await.is_err());

        let status = RuntimeMcpControl::new(r.clone()).status().await;
        for name in ["dropped", "stopped"] {
            assert!(
                matches!(status.get(name), Some(McpStatus::Failed { error }) if error == "cancelled"),
                "{name}: {status:?}"
            );
            assert!(
                !lock_unpoison(&r.state)
                    .attempt
                    .contains_key(&SourceId::mcp(name))
            );
            let retry = r.upsert_mcp(name.into(), silent_server()).unwrap();
            assert!(
                !retry.tickets.is_empty(),
                "{name}: identical upsert is a no-op"
            );
        }
    }
}
