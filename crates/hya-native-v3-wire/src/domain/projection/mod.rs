//! Shared idempotent event-log reducer (`Projection`).

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::event::{Envelope, Event, FileStamp, SessionKind};
use crate::domain::ids::{
    ConfigGeneration, EventSeq, MessageId, PartId, ProjectId, SessionId, ToolCallId,
};
use crate::domain::message::{FinishCause, FinishReason, Role, TokenUsage, ToolPartState};
use crate::domain::model::{AgentName, ModelRef, ToolName};
use crate::domain::permission::{PermissionGrant, PermissionGrantScope};
use crate::domain::revert::{FileChangeRecord, FileRestore, RevertProjection};
use crate::domain::usage::{CostTotal, MessageUsage, SessionUsage};

/// Version of the shared reducer's fold semantics and durable snapshot encoding.
pub const PROJECTION_REDUCER_VERSION: u32 = 25;

/// Host-managed bundle lineage, populated by `InteractionStarterRecorded`.
pub const INTERACTION_STARTERS_KEY: &str = "hya.interaction_starters";
/// Original scalar or array metadata when combined with bundle lineage.
pub const INTERACTION_METADATA_KEY: &str = "hya.interaction_metadata";

fn metadata_with_starters(metadata: Value, starters: Vec<Value>) -> Value {
    let mut object = match metadata {
        Value::Object(map) => map,
        Value::Null => serde_json::Map::new(),
        value => serde_json::Map::from_iter([(INTERACTION_METADATA_KEY.into(), value)]),
    };
    object.insert(INTERACTION_STARTERS_KEY.into(), Value::Array(starters));
    Value::Object(object)
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}
fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

/// Pluggable reducer for [`Event::Extension`] events owned by a bundle.
pub trait ProjectionReducer: Send + Sync {
    /// Canonical bundle identifier this reducer owns.
    fn bundle_id(&self) -> &str;
    /// Version of this bundle's projection state schema/fold semantics.
    fn version(&self) -> u32 {
        1
    }
    /// Snapshot-invalidation descriptor for this reducer.
    fn snapshot_key(&self) -> String {
        format!("{}@{}", self.bundle_id(), self.version())
    }
    /// Fold one [`Event::Extension`] event into `projection`.
    fn fold_extension(
        &self,
        projection: &mut Projection,
        session: SessionId,
        kind: &str,
        payload: &Value,
    );
    /// Fold one [`Event::Extension`] event with durable sequence number and timestamp.
    fn fold_extension_with_meta(
        &self,
        projection: &mut Projection,
        session: SessionId,
        _seq: EventSeq,
        _ts_millis: i64,
        kind: &str,
        payload: &Value,
    ) {
        self.fold_extension(projection, session, kind, payload);
    }
    /// Apply the extension through targeted state access; return false when full projection is needed.
    fn fold_extension_sparse(
        &self,
        _state: &mut dyn crate::domain::ProjectionExtensionState,
        _event: &Envelope,
    ) -> bool {
        false
    }
}

/// Immutable-friendly registry of bundle [`ProjectionReducer`]s.
#[derive(Clone, Default)]
pub struct ProjectionReducerRegistry {
    reducers: BTreeMap<String, Arc<dyn ProjectionReducer>>,
}
impl ProjectionReducerRegistry {
    /// Create an empty reducer registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Register (or replace) a reducer for its bundle id.
    pub fn register(
        &mut self,
        r: Arc<dyn ProjectionReducer>,
    ) -> Option<Arc<dyn ProjectionReducer>> {
        self.reducers.insert(r.bundle_id().to_owned(), r)
    }
    /// Builder-style helper to register a reducer.
    #[must_use]
    pub fn with_reducer(mut self, r: Arc<dyn ProjectionReducer>) -> Self {
        self.register(r);
        self
    }
    /// Look up the reducer registered for `bundle`.
    #[must_use]
    pub fn get(&self, bundle: &str) -> Option<&dyn ProjectionReducer> {
        self.reducers.get(bundle).map(AsRef::as_ref)
    }
    /// Whether no extension reducers are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.reducers.is_empty()
    }
    /// Deterministic signature of registered reducer snapshot keys.
    #[must_use]
    pub fn signature(&self) -> String {
        self.reducers
            .values()
            .map(|r| r.snapshot_key())
            .collect::<Vec<_>>()
            .join(";")
    }
}
impl std::fmt::Debug for ProjectionReducerRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectionReducerRegistry")
            .field("signature", &self.signature())
            .finish()
    }
}

pub_struct! {
    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    Projection {
        session: SessionProjection,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] extensions: BTreeMap<String, Value>,
        last_seq: u64,
    };
    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    SessionProjection {
        id: Option<SessionId>, parent: Option<SessionId>, agent: Option<AgentName>, model: Option<ModelRef>, workdir: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")] initial_context: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")] instructions: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")] project: Option<ProjectId>,
        #[serde(default)] kind: SessionKind,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] agent_model_overrides: BTreeMap<String, ModelRef>,
        #[serde(default, skip_serializing_if = "Option::is_none")] permission_mode: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] pending_groups: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] active_grants: BTreeMap<String, PermissionGrant>,
        title: Option<String>, metadata: Option<Value>, archived: Option<serde_json::Number>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] ephemeral: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")] additional_roots: Vec<String>,
        messages: Vec<MessageProjection>,
        #[serde(default, skip_serializing_if = "Option::is_none")] forked_from: Option<SessionId>,
        #[serde(default, skip_serializing_if = "Option::is_none")] forked_before: Option<MessageId>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] files: BTreeMap<String, FileStamp>,
        #[serde(default, skip_serializing_if = "Option::is_none")] revert: Option<RevertProjection>,
        #[serde(default, skip_serializing_if = "SessionUsage::is_empty")] usage: SessionUsage,
        #[serde(default, skip_serializing_if = "CostTotal::is_empty")] cost: CostTotal,
        #[serde(default, skip_serializing_if = "Option::is_none")] todos: Option<Vec<crate::domain::TodoItem>>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")] jobs: BTreeMap<String, crate::domain::JobProjection>,
        #[serde(skip)] todo_last_id: u64,
        #[serde(skip)] file_revision: u64,
    };
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    MessageProjection {
        id: MessageId, role: Role,
        #[serde(default, skip_serializing_if = "Option::is_none")] agent: Option<AgentName>,
        #[serde(default, skip_serializing_if = "Option::is_none")] model: Option<ModelRef>,
        #[serde(default, skip_serializing_if = "Option::is_none")] time_created: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")] time_updated: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")] config_generation: Option<ConfigGeneration>,
        finish: Option<FinishReason>,
        #[serde(default, skip_serializing_if = "Option::is_none")] cause: Option<FinishCause>,
        #[serde(default, skip_serializing_if = "Option::is_none")] tokens: Option<TokenUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")] usage: Option<MessageUsage>,
        #[serde(default, skip_serializing_if = "CostTotal::is_empty")] cost: CostTotal,
        /// Compaction event sequence for a marker, usage event sequence for an assistant.
        #[serde(default, skip_serializing_if = "is_zero")] context_seq: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")] files: Vec<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")] agents: Vec<Value>,
        parts: Vec<PartProjection>,
        #[serde(default, skip_serializing_if = "Option::is_none")] last_step_start: Option<usize>,
        #[serde(default, skip_serializing_if = "is_zero_usize")] folded_parts: usize,
        #[serde(default, skip_serializing_if = "Vec::is_empty")] file_changes: Vec<FileChangeRecord>,
        #[serde(default, skip_serializing_if = "Option::is_none")] error: Option<MessageError>,
    };
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    MessageError { code: String, message: String };
}

/// Projected content part (wire tag `kind`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PartProjection {
    /// Accumulated plain text.
    Text {
        /// Part id.
        id: PartId,
        /// Text content.
        text: String,
    },
    /// Accumulated reasoning plus optional provider blob and requested effort.
    Reasoning {
        /// Part id.
        id: PartId,
        /// Reasoning text.
        text: String,
        /// Requested reasoning effort.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        /// Opaque provider state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_data: Option<serde_json::Value>,
    },
    /// Tool call with streaming state.
    Tool {
        /// Part id.
        id: PartId,
        /// Tool call id.
        call: ToolCallId,
        /// Canonical tool name.
        name: ToolName,
        /// Current tool phase and payloads.
        state: ToolPartState,
        /// Eviction notice substituted for completed output.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        eviction_notice: Option<String>,
        /// Opaque provider-native metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider_data: Option<serde_json::Value>,
    },
}

/// Why a session's archive state cannot change.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SessionArchiveError {
    /// Empty projection: session does not exist.
    #[error("session not found")]
    NotFound,
    /// Only root sessions can be archived.
    #[error("only root sessions can be archived")]
    NotRoot,
}

impl MessageProjection {
    /// Model that produced this message: latest recorded round's model, else requested model.
    #[must_use]
    pub fn served_model(&self) -> Option<&ModelRef> {
        self.usage
            .as_ref()
            .map(|u| &u.model)
            .or(self.model.as_ref())
    }
}
impl PartProjection {
    /// Stable part id shared by all variants.
    #[must_use]
    pub fn id(&self) -> PartId {
        match self {
            Self::Text { id, .. } | Self::Reasoning { id, .. } | Self::Tool { id, .. } => *id,
        }
    }
}
impl SessionProjection {
    /// Whether this root session is archived.
    #[must_use]
    pub fn is_archived(&self) -> bool {
        self.archived.is_some()
    }
    /// When this session was archived (unix epoch ms).
    #[must_use]
    pub fn archived_at_millis(&self) -> Option<i64> {
        let s = self.archived.as_ref()?;
        s.as_i64()
            .or_else(|| s.as_f64().filter(|v| v.is_finite()).map(|v| v as i64))
    }
}

/// Compute the archive/unarchive event for `projection`, or `None` if already in that state.
pub fn session_archive_event(
    projection: &Projection,
    archived: bool,
    now_millis: i64,
) -> Result<Option<Event>, SessionArchiveError> {
    let session = projection.session.id.ok_or(SessionArchiveError::NotFound)?;
    if archived == projection.session.is_archived() {
        return Ok(None);
    }
    if !archived {
        return Ok(Some(Event::SessionUnarchived { session }));
    }
    if projection.session.parent.is_some() {
        return Err(SessionArchiveError::NotRoot);
    }
    Ok(Some(Event::SessionArchived {
        session,
        archived: serde_json::Number::from(now_millis.max(1)),
    }))
}

#[derive(Serialize, Deserialize)]
struct Snapshot<P, S: AsRef<str>> {
    projection: P,
    #[serde(default, skip_serializing_if = "is_zero")]
    todo_last_id: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    file_revision: u64,
    #[serde(default, skip_serializing_if = "str_is_empty")]
    reducer_signature: S,
}
fn str_is_empty<S: AsRef<str>>(s: &S) -> bool {
    s.as_ref().is_empty()
}

macro_rules! msg_ts_id {
    ($e:expr; $($v:ident),+ $(,)?) => {
        match $e { $(Event::$v { message, .. } => Some(*message),)+ Event::UsageRecorded { message, .. } => *message, Event::Error { failed_message, .. } => *failed_message, _ => None }
    };
}

impl Projection {
    /// Fold envelopes in order without extension reducers.
    #[must_use]
    pub fn from_events(envs: &[Envelope]) -> Self {
        Self::from_events_with(envs, &ProjectionReducerRegistry::new())
    }
    /// Fold envelopes in order using `reducers`.
    #[must_use]
    pub fn from_events_with(envs: &[Envelope], reducers: &ProjectionReducerRegistry) -> Self {
        let mut p = Self::default();
        for e in envs {
            p.apply_with(e, reducers);
        }
        p
    }
    /// Apply one envelope without extension reducers.
    pub fn apply(&mut self, env: &Envelope) {
        self.apply_with(env, &ProjectionReducerRegistry::new());
    }
    /// Apply one envelope using `reducers`.
    pub fn apply_with(&mut self, env: &Envelope, reducers: &ProjectionReducerRegistry) {
        if env.seq.0 != 0 {
            if env.seq.0 <= self.last_seq {
                return;
            }
            self.last_seq = env.seq.0;
        }
        self.apply_event(&env.event, env.seq, env.ts_millis, reducers);
        let id = msg_ts_id!(&env.event; MessageStarted, TurnBindingRecorded, UserPromptContextRecorded, MessageFinished, PartDeleted, TextStart, TextDelta, TextReplace, TextEnd, ReasoningStart, ReasoningDelta, ReasoningEnd, ReasoningReplace, ToolInputStart, ToolCallRequested, ToolResult, ToolError, ToolPartUpdated, FilesChanged);
        if let Some(m) = id.and_then(|id| self.message_mut(id)) {
            if matches!(env.event, Event::MessageStarted { .. }) && m.time_created.is_none() {
                m.time_created = Some(env.ts_millis);
            }
            m.time_updated = Some(
                m.time_updated
                    .map_or(env.ts_millis, |t| t.max(env.ts_millis)),
            );
        }
    }
    /// Encode this projection as a durable snapshot without extension reducer signatures.
    pub fn encode_snapshot(&self) -> Result<Vec<u8>, serde_json::Error> {
        self.encode_snapshot_with("")
    }
    /// Encode this projection as a durable snapshot tagged with `reducer_signature`.
    pub fn encode_snapshot_with(&self, sig: &str) -> Result<Vec<u8>, serde_json::Error> {
        let mut bytes = Vec::with_capacity(128);
        self.write_snapshot_with(&mut bytes, sig)?;
        Ok(bytes)
    }
    /// Write the durable snapshot to `writer`.
    pub fn write_snapshot_with(
        &self,
        writer: impl std::io::Write,
        sig: &str,
    ) -> Result<(), serde_json::Error> {
        serde_json::to_writer(
            writer,
            &Snapshot {
                projection: self,
                todo_last_id: self.session.todo_last_id,
                file_revision: self.session.file_revision,
                reducer_signature: sig,
            },
        )
    }
    /// Decode a snapshot with empty reducer signature.
    pub fn decode_snapshot(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        Self::decode_snapshot_with(bytes, "")
    }
    /// Decode a snapshot and verify its `reducer_signature` matches `expected`.
    pub fn decode_snapshot_with(bytes: &[u8], expected: &str) -> Result<Self, serde_json::Error> {
        let Snapshot {
            mut projection,
            todo_last_id,
            file_revision,
            reducer_signature,
        } = serde_json::from_slice::<Snapshot<Self, String>>(bytes)?;
        if reducer_signature != expected {
            return Err(<serde_json::Error as serde::de::Error>::custom(format!(
                "projection snapshot reducer signature mismatch: expected `{expected}`, found `{reducer_signature}`"
            )));
        }
        projection.session.todo_last_id = todo_last_id;
        projection.session.file_revision = file_revision;
        Ok(projection)
    }
    /// Replace the extension view for a bundle with its reducer's JSON snapshot.
    pub fn restore_extension_snapshot(
        &mut self,
        bundle: &str,
        snapshot: &serde_json::value::RawValue,
    ) -> Result<(), serde_json::Error> {
        self.extensions.insert(
            bundle.to_owned(),
            serde_json::from_slice(snapshot.get().as_bytes())?,
        );
        Ok(())
    }

    fn message_mut(&mut self, id: MessageId) -> Option<&mut MessageProjection> {
        self.session.messages.iter_mut().rev().find(|m| m.id == id)
    }
    fn msg_pos(&self, id: MessageId) -> Option<usize> {
        self.session.messages.iter().position(|m| m.id == id)
    }
    fn with_msg(&mut self, id: MessageId, f: impl FnOnce(&mut MessageProjection)) {
        if let Some(m) = self.message_mut(id) {
            f(m);
        }
    }
    fn push_part(&mut self, msg: MessageId, part: PartProjection) {
        self.with_msg(msg, |m| {
            if !m.parts.iter().any(|x| x.id() == part.id()) {
                m.parts.push(part);
            }
        });
    }
    fn find_part(&mut self, msg: MessageId, part: PartId) -> Option<&mut PartProjection> {
        self.message_mut(msg)?
            .parts
            .iter_mut()
            .rev()
            .find(|x| x.id() == part)
    }
    fn edit_part_text(
        &mut self,
        msg: MessageId,
        part: PartId,
        reasoning: bool,
        f: impl FnOnce(&mut String),
    ) {
        match (reasoning, self.find_part(msg, part)) {
            (false, Some(PartProjection::Text { text, .. }))
            | (true, Some(PartProjection::Reasoning { text, .. })) => f(text),
            _ => {}
        }
    }
    fn expire_step_permissions(&mut self) {
        self.session.active_grants.retain(|_, g| {
            !matches!(
                g.scope,
                PermissionGrantScope::Step | PermissionGrantScope::Call
            )
        });
    }

    fn apply_event(
        &mut self,
        e: &Event,
        seq: EventSeq,
        ts: i64,
        reducers: &ProjectionReducerRegistry,
    ) {
        use Event as E;
        use PartProjection as PP;
        match e {
            E::SessionCreated {
                session,
                parent,
                agent,
                model,
                workdir,
                project,
                kind,
            } => {
                let s = &mut self.session;
                // First wins, like the session row and index built from it.
                if s.id.is_some() {
                    return;
                }
                s.id = Some(*session);
                s.parent = *parent;
                s.agent = Some(agent.clone());
                s.model = Some(model.clone());
                s.workdir = Some(workdir.clone());
                s.project = *project;
                s.kind = *kind;
            }
            E::InitialContextRecorded { text, .. } => {
                self.session
                    .initial_context
                    .get_or_insert_with(|| text.clone());
            }
            E::InitialContextInvalidated { .. } => self.session.initial_context = None,
            E::SessionInstructionsSet { text, .. } => self.session.instructions.clone_from(text),
            E::SessionAgentModelOverrideSet { agent, model, .. } => match model {
                Some(m) => {
                    self.session
                        .agent_model_overrides
                        .insert(agent.as_str().into(), m.clone());
                }
                None => {
                    self.session.agent_model_overrides.remove(agent.as_str());
                }
            },
            E::SessionPermissionModeSet { mode, .. } => {
                self.session.permission_mode = Some(mode.clone())
            }
            E::SessionTitled { title, .. } => {
                (self.session.title, self.session.ephemeral) = (Some(title.clone()), false)
            }
            E::SessionMetadataSet { metadata, .. } => {
                let mut metadata = metadata.clone();
                if let Some(obj) = metadata.as_object_mut() {
                    // Old logs may contain values written before these keys were reserved.
                    obj.remove(INTERACTION_STARTERS_KEY);
                    obj.remove(INTERACTION_METADATA_KEY);
                }
                self.session.metadata = Some(
                    match self
                        .session
                        .metadata
                        .as_ref()
                        .and_then(|value| value.get(INTERACTION_STARTERS_KEY))
                        .and_then(Value::as_array)
                    {
                        Some(starters) => metadata_with_starters(metadata, starters.clone()),
                        None => metadata,
                    },
                );
            }
            E::InteractionStarterRecorded { bundle, .. } => {
                let metadata = self.session.metadata.take().unwrap_or(Value::Null);
                let mut starters = metadata
                    .get(INTERACTION_STARTERS_KEY)
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if !starters.iter().any(|id| id.as_str() == Some(bundle)) {
                    starters.push(Value::String(bundle.clone()));
                }
                self.session.metadata = Some(metadata_with_starters(metadata, starters));
            }
            E::SessionArchived { archived, .. } => {
                (self.session.archived, self.session.ephemeral) = (Some(archived.clone()), false)
            }
            E::SessionUnarchived { .. } => self.session.archived = None,
            E::SessionEphemeralSet { ephemeral, .. } => self.session.ephemeral = *ephemeral,
            E::SessionRootsSet { roots, .. } => self.session.additional_roots.clone_from(roots),
            E::AgentSwitched { agent, .. } => self.session.agent = Some(agent.clone()),
            E::ModelSwitched { model, .. } => self.session.model = Some(model.clone()),
            E::SessionForked {
                source,
                before_message,
                ..
            } => {
                (self.session.forked_from, self.session.forked_before) =
                    (Some(*source), *before_message)
            }
            E::TodosUpdated { todos, .. } => {
                for id in todos.iter().filter_map(|i| i.id.parse::<u64>().ok()) {
                    self.session.todo_last_id = self.session.todo_last_id.max(id);
                }
                self.session.todos = Some(todos.clone());
            }
            E::JobStarted {
                id,
                command,
                cwd,
                pgid,
                output_path,
                call,
                tty,
                service,
                notify,
                ..
            } => {
                self.session.jobs.insert(
                    id.clone(),
                    crate::domain::JobProjection {
                        id: id.clone(),
                        command: command.clone(),
                        cwd: cwd.clone(),
                        pgid: *pgid,
                        output_path: output_path.clone(),
                        call: *call,
                        started_ms: ts,
                        finished_ms: None,
                        exit_code: None,
                        reason: None,
                        notified: false,
                        tty: *tty,
                        service: *service,
                        notify: notify.clone(),
                    },
                );
            }
            E::JobFinished {
                id,
                exit_code,
                reason,
                ..
            } => {
                if let Some(j) = self.session.jobs.get_mut(id).filter(|j| j.running()) {
                    (j.finished_ms, j.exit_code, j.reason) = (Some(ts), *exit_code, Some(*reason));
                }
            }
            E::JobNotified { id, .. } => {
                if let Some(j) = self.session.jobs.get_mut(id) {
                    j.notified = true;
                }
            }
            E::FilesObserved { files, .. } => {
                self.session.file_revision += 1;
                self.session
                    .files
                    .extend(files.iter().map(|f| (f.path.clone(), f.clone())));
            }
            E::PermissionBatchDecided { batch, .. } => {
                if batch.closes_step {
                    self.expire_step_permissions();
                }
                let pg = &mut self.session.pending_groups;
                pg.extend(
                    batch
                        .groups
                        .iter()
                        .map(|g| (g.key.clone(), g.pattern.clone())),
                );
                for k in &batch.closed_groups {
                    pg.remove(k);
                }
            }
            E::PermissionGrantIssued { grant, .. }
                if grant.scope != PermissionGrantScope::Always =>
            {
                self.session
                    .active_grants
                    .insert(grant.id.clone(), grant.clone());
            }
            E::PermissionGrantBudgetChanged { id, budget, .. } => {
                if let Some(g) = self.session.active_grants.get_mut(id) {
                    g.budget = Some(*budget);
                }
            }
            E::PermissionGrantRevoked { grant, .. } => {
                self.session.active_grants.remove(&grant.id);
            }
            E::MessageStarted {
                message,
                role,
                agent,
                model,
                ..
            } => {
                self.session.ephemeral = false;
                if self.message_mut(*message).is_none() {
                    self.session.revert = None;
                    self.session.messages.push(MessageProjection {
                        id: *message,
                        role: *role,
                        agent: agent.clone(),
                        model: model.clone(),
                        time_created: None,
                        time_updated: None,
                        config_generation: None,
                        finish: None,
                        cause: None,
                        tokens: None,
                        usage: None,
                        cost: CostTotal::default(),
                        context_seq: 0,
                        files: Vec::new(),
                        agents: Vec::new(),
                        parts: Vec::new(),
                        last_step_start: None,
                        folded_parts: 0,
                        file_changes: Vec::new(),
                        error: None,
                    });
                }
            }
            E::StepStarted { message, .. } => {
                self.expire_step_permissions();
                self.with_msg(*message, |m| m.last_step_start = Some(m.parts.len()));
            }
            E::StepFinished { .. } => self.expire_step_permissions(),
            E::TurnBindingRecorded {
                message,
                generation,
                ..
            } => self.with_msg(*message, |m| m.config_generation = Some(*generation)),
            E::UserPromptContextRecorded {
                message,
                files,
                agents,
                ..
            } => self.with_msg(*message, |m| {
                (m.files, m.agents) = (files.clone(), agents.clone())
            }),
            E::MessageFinished {
                message,
                role,
                finish,
                tokens,
                cause,
                ..
            } => {
                if *role == Role::Assistant {
                    self.session.pending_groups.clear();
                    self.session.active_grants.retain(|_, g| {
                        matches!(
                            g.scope,
                            PermissionGrantScope::Session | PermissionGrantScope::Always
                        )
                    });
                }
                self.with_msg(*message, |m| {
                    (m.finish, m.cause, m.tokens) = (Some(*finish), *cause, *tokens);
                    if m.role == Role::Assistant && m.usage.is_none() && tokens.is_some() {
                        m.context_seq = seq.0;
                    }
                });
            }
            E::FilesChanged {
                message,
                call,
                files,
                ..
            } => {
                self.session.file_revision += 1;
                self.with_msg(*message, |m| {
                    m.file_changes
                        .extend(files.iter().map(|f| FileChangeRecord {
                            call: *call,
                            path: f.path.clone(),
                            before: f.before.clone(),
                            observed: f.observed,
                            pinned: f.pinned,
                        }));
                });
            }
            E::SessionReverted { message, files, .. } => {
                if let Some(idx) = self.msg_pos(*message) {
                    let mut hidden = self.session.messages.split_off(idx);
                    let mut merged: Vec<FileRestore> = files.clone();
                    if let Some(prev) = self.session.revert.take() {
                        hidden.extend(prev.hidden);
                        FileRestore::merge_undos(&mut merged, prev.files);
                    }
                    self.session.revert = Some(RevertProjection {
                        message: *message,
                        hidden,
                        files: merged,
                    });
                }
            }
            E::SessionUnreverted { .. } => {
                if let Some(r) = self.session.revert.take() {
                    self.session.messages.extend(r.hidden);
                }
            }
            E::PartDeleted { message, part, .. } => self.with_msg(*message, |m| {
                if let Some(at) = m.parts.iter().position(|p| p.id() == *part) {
                    m.parts.remove(at);
                    if let Some(s) = &mut m.last_step_start
                        && at < *s
                    {
                        *s -= 1;
                    }
                    if at < m.folded_parts {
                        m.folded_parts -= 1;
                    }
                }
            }),
            E::TextStart { message, part, .. } => self.push_part(
                *message,
                PP::Text {
                    id: *part,
                    text: String::new(),
                },
            ),
            E::TextDelta {
                message,
                part,
                delta,
                ..
            } => self.edit_part_text(*message, *part, false, |t| t.push_str(delta)),
            E::TextReplace {
                message,
                part,
                text,
                ..
            } => self.edit_part_text(*message, *part, false, |t| *t = text.clone()),
            E::ReasoningStart {
                message,
                part,
                reason,
                ..
            } => self.push_part(
                *message,
                PP::Reasoning {
                    id: *part,
                    text: String::new(),
                    reason: reason.clone(),
                    provider_data: None,
                },
            ),
            E::ReasoningDelta {
                message,
                part,
                delta,
                ..
            } => self.edit_part_text(*message, *part, true, |t| t.push_str(delta)),
            E::ReasoningReplace {
                message,
                part,
                text,
                ..
            } => self.edit_part_text(*message, *part, true, |t| *t = text.clone()),
            E::ReasoningEnd {
                message,
                part,
                provider_data,
                ..
            } => {
                if let Some(PP::Reasoning {
                    provider_data: d, ..
                }) = self.find_part(*message, *part)
                {
                    *d = provider_data.clone();
                }
            }
            E::ToolInputStart {
                message,
                part,
                call,
                name,
                ..
            } => self.push_part(
                *message,
                tool_part(
                    *part,
                    *call,
                    name,
                    ToolPartState::Pending { input: Value::Null },
                    None,
                ),
            ),
            E::ToolCallRequested {
                message,
                part,
                call,
                name,
                input,
                provider_data,
                ..
            } => {
                let state = ToolPartState::Running {
                    input: input.clone(),
                };
                if let Some(PP::Tool {
                    state: cur,
                    provider_data: pd,
                    ..
                }) = self.find_part(*message, *part)
                {
                    *cur = state;
                    if provider_data.is_some() {
                        *pd = provider_data.clone();
                    }
                } else {
                    self.push_part(
                        *message,
                        tool_part(*part, *call, name, state, provider_data.clone()),
                    );
                }
            }
            E::ToolResult {
                message,
                part,
                output,
                time_ms,
                ..
            } => {
                if let Some(PP::Tool { name, state, .. }) = self.find_part(*message, *part) {
                    let input = tool_input(state);
                    let added = if name.as_str() == crate::domain::context::TODO_TOOL
                        && output.is_string()
                    {
                        input["ops"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter(|op| op["op"] == "add")
                            .count() as u64
                    } else {
                        0
                    };
                    *state = ToolPartState::Completed {
                        input,
                        output: output.clone(),
                        time_ms: *time_ms,
                    };
                    self.session.todo_last_id += added;
                }
            }
            E::ToolError {
                message,
                part,
                message_text,
                value,
                ..
            } => {
                if let Some(PP::Tool { state, .. }) = self.find_part(*message, *part) {
                    *state = ToolPartState::Error {
                        input: tool_input(state),
                        message: message_text.clone(),
                        value: value.clone(),
                    };
                }
            }
            E::ToolPartUpdated {
                message,
                part,
                state: next,
                ..
            } => {
                if let Some(PP::Tool { state, .. }) = self.find_part(*message, *part) {
                    *state = next.clone();
                }
            }
            E::ContextCompacted {
                message: marker,
                to_message,
                step_cut,
                ..
            } => {
                if let Some(idx) = self.msg_pos(*marker) {
                    let mut row = self.session.messages.remove(idx);
                    row.context_seq = seq.0;
                    let boundary = match step_cut {
                        Some(cut) => {
                            self.with_msg(*to_message, |m| {
                                if let Some(at) =
                                    m.parts.iter().position(|p| p.id() == cut.through_part)
                                {
                                    m.folded_parts = at + 1;
                                }
                            });
                            self.msg_pos(cut.kept_head)
                        }
                        None => self.msg_pos(*to_message).map(|i| i + 1),
                    };
                    let at = boundary.unwrap_or_else(|| idx.min(self.session.messages.len()));
                    self.session.messages.insert(at, row);
                }
            }
            E::UsageRecorded {
                message,
                model,
                purpose,
                tokens,
                cost,
                ..
            } => {
                self.session.usage.record(model, *purpose, tokens);
                self.session.cost.record(*cost);
                if let Some(id) = *message {
                    self.with_msg(id, |m| {
                        m.context_seq = seq.0;
                        m.cost.record(*cost);
                        match &mut m.usage {
                            Some(u) => u.add(model, tokens),
                            None => m.usage = Some(MessageUsage::first(model, tokens)),
                        }
                    });
                }
            }
            E::Error {
                failed_message,
                code,
                message: text,
                ..
            } => {
                self.session.pending_groups.clear();
                if let Some(id) = *failed_message {
                    self.with_msg(id, |m| {
                        m.error = Some(MessageError {
                            code: code.clone(),
                            message: text.clone(),
                        })
                    });
                }
            }
            E::Extension {
                session,
                bundle,
                kind,
                payload,
            } => {
                if let Some(r) = reducers.get(bundle) {
                    r.fold_extension_with_meta(self, *session, seq, ts, kind, payload);
                } else {
                    let entry = self
                        .extensions
                        .entry(bundle.to_owned())
                        .or_insert_with(|| Value::Array(Vec::new()));
                    let item = serde_json::json!({ "kind": kind, "payload": payload });
                    match entry {
                        Value::Array(items) => items.push(item),
                        other => {
                            let prev = std::mem::replace(other, Value::Array(Vec::new()));
                            if let Value::Array(items) = other {
                                items.extend([prev, item]);
                            }
                        }
                    }
                }
            }
            E::PermissionGrantIssued { .. }
            | E::TextEnd { .. }
            | E::ToolInputDelta { .. }
            | E::CommandExecuted { .. } => {}
        }
    }
}

fn tool_part(
    id: PartId,
    call: ToolCallId,
    name: &ToolName,
    state: ToolPartState,
    provider_data: Option<Value>,
) -> PartProjection {
    PartProjection::Tool {
        id,
        call,
        name: name.clone(),
        state,
        eviction_notice: None,
        provider_data,
    }
}

fn tool_input(state: &ToolPartState) -> Value {
    match state {
        ToolPartState::Pending { input }
        | ToolPartState::Running { input }
        | ToolPartState::Completed { input, .. }
        | ToolPartState::Error { input, .. } => input.clone(),
    }
}
