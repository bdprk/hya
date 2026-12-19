//! Values exchanged by the session log, its readers and the durable writer.
use hya_domain::domain::{AgentName, Event, EventSeq, MessageId, ProjectId, SessionId};

/// One session row from `list_sessions`: id, time bounds, and event count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionInfo {
    /// Session identity.
    pub session: SessionId,
    /// Earliest event timestamp in the log (unix millis).
    pub started_millis: i64,
    /// Latest event timestamp in the log (unix millis).
    pub updated_millis: i64,
    /// Number of rows in `event_log` for this session.
    pub events: u64,
}

/// One Project row with its ordered roots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Project {
    /// Stable Project id (`prj_…`).
    pub id: ProjectId,
    /// Display name (non-empty).
    pub name: String,
    /// Absolute, normalized, distinct roots in order; `roots[0]` is the
    /// primary root. Never empty.
    pub roots: Vec<String>,
    /// Creation time, unix epoch milliseconds.
    pub created_at_ms: i64,
    /// Last rename / root replacement, unix epoch milliseconds. Strictly
    /// increases on every update.
    pub updated_at_ms: i64,
    /// Archived Projects are hidden from `SessionStore::list_projects` and
    /// never match `SessionStore::resolve_project_by_path`.
    pub archived: bool,
}

/// One `SessionStore::list_projects` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectSummary {
    /// The Project.
    pub project: Project,
    /// Root sessions (not subagent sessions) that belong to the Project and
    /// still have an event log, archived ones included.
    pub session_count: u64,
}

/// One persisted effort choice for a stable Agent id.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentEffortPreference {
    /// Stable catalog Agent id.
    pub agent_id: String,
    /// Canonical effort label.
    pub effort: String,
    /// Unix timestamp in milliseconds of the last update.
    pub updated_at: i64,
}

/// One durable base-model preference for a catalog Agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentModelPreference {
    /// Stable catalog Agent identity that owns this preference.
    pub agent: AgentName,
    /// Provider identity for the selected base model.
    pub provider_id: String,
    /// Provider-local identity for the selected base model.
    pub model_id: String,
}

/// One persisted effort choice for an exact provider/model pair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelEffortPreference {
    /// Provider route identifier.
    pub provider_id: String,
    /// Provider-local model identifier.
    pub model_id: String,
    /// Canonical effort label.
    pub effort: String,
    /// Unix timestamp in milliseconds of the last update.
    pub updated_at: i64,
}

/// Active or recovered bundle-scoped lease/claim.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BundleClaim {
    /// Owning bundle identifier.
    pub bundle: String,
    /// Resource key claimed within the bundle.
    pub claim_key: String,
    /// Current owner identifier.
    pub owner: String,
    /// Monotonic claim incarnation epoch (`>= 1`).
    pub epoch: u64,
    /// Optional expiry timestamp in Unix epoch milliseconds (`None` = no TTL).
    pub expires_at: Option<i64>,
    /// Opaque JSON metadata attached to the lease.
    pub metadata: serde_json::Value,
    /// Unix epoch milliseconds when this incarnation was acquired.
    pub acquired_at: i64,
    /// Unix epoch milliseconds when this lease was last updated/renewed.
    pub updated_at: i64,
}

/// One row stored in `bundle_state`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BundleStateEntry {
    /// Owning bundle identifier.
    pub bundle: String,
    /// Logical scope within the bundle (empty string for unscoped legacy keys).
    pub scope: String,
    /// Key within `(bundle, scope)`.
    pub key: String,
    /// Raw stored bytes.
    pub value: Vec<u8>,
    /// Monotonic optimistic-concurrency version counter (`>= 1`).
    pub version: u64,
    /// Unix epoch milliseconds when the entry was last written.
    pub updated_at: i64,
}

/// Request to acquire one claim in a guarded append.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ClaimRequest {
    /// Owning bundle identifier.
    pub bundle: String,
    /// Resource key inside the bundle.
    pub claim_key: String,
    /// Requested claim owner.
    pub owner: String,
    /// Lease lifetime in milliseconds, or none for a claim without expiry.
    pub ttl_ms: Option<u64>,
    /// Bundle-provided claim metadata.
    pub metadata: serde_json::Value,
}

/// Atomic event append with optional claim and sequence guards.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct GuardedAppend {
    /// Claim that must still be active when the batch runs.
    pub fence: Option<BundleClaim>,
    /// Expected last event sequence per session.
    pub expect: Vec<(SessionId, EventSeq)>,
    /// Claims to acquire before appending events.
    pub acquire: Vec<ClaimRequest>,
    /// Events to append in order, paired with their destination sessions.
    pub events: Vec<(SessionId, Event)>,
    /// Claims to release after the append.
    pub release: Vec<BundleClaim>,
    /// Content-addressed blob rows as (session, hash, bytes).
    pub blobs: Vec<(SessionId, String, Vec<u8>)>,
}

/// One saved allow-always grant persisted for a project.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SavedPermission {
    /// Stable grant id (client- or host-assigned).
    pub id: String,
    /// Project scope key the grant applies under.
    pub project_id: String,
    /// Permission action string (e.g. tool / path class).
    pub action: String,
    /// Resource pattern or identifier the grant covers.
    pub resource: String,
    /// Creation time in milliseconds since the Unix epoch; `None` for rows
    /// saved before creation times were recorded. `SessionStore::save_permission`
    /// stamps the current time when this is `None`.
    pub time_created_ms: Option<i64>,
}

/// A shutdown-interrupted message waiting for the next runtime owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingResume {
    /// Interrupted session.
    pub session: SessionId,
    /// Assistant message cancelled by shutdown.
    pub message: MessageId,
}

/// Reason text written on tool parts closed by crash recovery.
pub const INTERRUPTED_REASON: &str = "interrupted: the process stopped before this turn finished";

/// What one crash-recovery pass repaired.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct InterruptedTurnRecovery {
    /// Sessions that had at least one open assistant message.
    pub sessions: usize,
    /// Assistant messages closed with `cause: interrupted`.
    pub messages: usize,
    /// Events appended in total (tool errors and message finishes).
    pub events: usize,
}

/// Current durability health of a session log.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StoreHealth {
    /// Reads and appends commit synchronously to the backing database.
    Healthy,
    /// Storage is stalled, or writes acknowledged from memory are still uncommitted.
    Degraded {
        /// First fault or timeout reason that triggered degradation.
        reason: String,
    },
}

/// A content-addressed file blob, as (hash, bytes).
pub type FileBlob = (String, Vec<u8>);

/// Session placement and latest archive state, read without folding transcripts.
pub struct SessionPlacement {
    /// The session's recorded parent, if any.
    pub parent: Option<SessionId>,
    /// The session's recorded Project, if any.
    pub project: Option<ProjectId>,
    /// The working directory recorded at creation.
    pub workdir: String,
    /// Whether the session is archived.
    pub archived: bool,
    /// Sequence of the latest archive/unarchive event, or zero if none.
    pub archive_seq: EventSeq,
}

/// A change to the session placement index at the store visibility boundary.
#[derive(Clone, Copy, Debug)]
pub enum SessionPlacementChange {
    /// A session became visible with its immutable parent and Project.
    Created(SessionId, Option<SessionId>, Option<ProjectId>),
    /// A session changed archive state at the given event sequence.
    Archived(SessionId, EventSeq, bool),
    /// A session's log was removed.
    Deleted(SessionId),
}

/// Inline callback for enqueueing a visible placement change.
pub type SessionPlacementObserver = dyn Fn(SessionPlacementChange) + Send + Sync;
