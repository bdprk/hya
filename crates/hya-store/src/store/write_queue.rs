//! Ordered append queue and single writer task for bounded synchronous commits.
//!
//! File-backed read-write stores route appends through one writer task running
//! bounded groups of submissions in `BEGIN IMMEDIATE` transactions, with event
//! sequence numbers assigned in writer order.

use crate::store::error::sqlite;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::FutureExt as _;
use hya_domain::domain::{Envelope, Event, EventSeq, Projection, SessionId, now_millis};
use sqlx::{Connection as _, Row as _, Sqlite, SqlitePool, Transaction};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};

use crate::store::StoreError;
use crate::store::durable_write::{DurableWrite, MutationKind, WriteResult, insert_blobs};
use crate::store::projection_cache::{
    Folded, PreparedFold, ProjectionCache, STATEFUL_PUBLICATION_LIMIT, encode_snapshot_bounded,
    is_snapshot_too_large,
};
use crate::store::session_index::SessionSummaryIndex;
use crate::store::session_placement::PlacementFeed;
use crate::store::wal::{self, WalCheckpointer};
use hya_session::store::BundleClaim;

/// Maximum wait for opening and migrating a file-backed store before falling back to memory.
pub const OPEN_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum time with an active write and no SQLite commit progress before degrading.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a durability barrier waits out a transient degradation, as a
/// multiple of the write timeout (10 s with the default [`WRITE_TIMEOUT`]).
pub const DURABLE_BARRIER_WAIT_FACTOR: u32 = 5;

/// Maximum wait for bounded store reads regardless of write health.
pub const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum wait for the append queue to drain to disk on process exit.
pub const EXIT_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

// A healthy administrative transaction can hold the barrier longer than a
// caller's configured stall limit for a writer group.
const RAW_BARRIER_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_GROUP_OPS: usize = 256;
const EPOCH_STRIPES: usize = 256;

fn session_stripe(session: SessionId) -> usize {
    let bytes = session.storage_key();
    (bytes[0] as usize) ^ (bytes[15] as usize)
}

static APPEND_SQL: LazyLock<[String; MAX_GROUP_OPS.ilog2() as usize + 1]> = LazyLock::new(|| {
    std::array::from_fn(|power| {
        let mut sql = String::from(
            "INSERT INTO event_log (seq, session_id, payload, ts) VALUES (?, ?, ?, ?)",
        );
        for _ in 1..(1 << power) {
            sql.push_str(", (?, ?, ?, ?)");
        }
        sql
    })
});
const RETRY_BASE: Duration = Duration::from_millis(25);
const RETRY_MAX: Duration = Duration::from_millis(250);

/// Outcome of draining the append queue when a store-owning command exits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExitDrainReport {
    /// No degradation or fallback occurred; all writes were already on disk.
    Clean,
    /// The store degraded during the run, then flushed every queued op before exit.
    Recovered {
        /// Database file path.
        path: PathBuf,
        /// First storage fault or timeout reason recorded during the run.
        reason: String,
    },
    /// Unflushed events or blobs remained queued at exit (timed out or halted).
    Unpersisted {
        /// Database file path.
        path: PathBuf,
        /// Number of unpersisted event rows remaining in the queue.
        events: u64,
        /// Total bytes of unpersisted event JSON payloads and queued blobs.
        bytes: u64,
        /// Primary reason persistence stopped or timed out.
        reason: String,
    },
    /// Opening the requested path failed or timed out, so the process ran in memory.
    InMemoryFallback {
        /// Requested database path.
        path: PathBuf,
        /// Number of in-memory event rows created during the run (`None` if querying failed).
        events: Option<u64>,
        /// Total bytes of in-memory event JSON payloads and blobs (`None` if querying failed).
        bytes: Option<u64>,
        /// Reason opening fell back to memory.
        reason: String,
    },
}

impl ExitDrainReport {
    /// Format a single stderr status line when the store experienced degradation,
    /// loss, or an in-memory fallback. Returns `None` for [`Self::Clean`].
    #[must_use]
    pub fn format_stderr_line(&self) -> Option<String> {
        match self {
            Self::Clean => None,
            Self::Recovered { path, reason } => Some(format!(
                "hya: store {} recovered after storage fault ({reason}); all events persisted",
                path.display()
            )),
            Self::Unpersisted {
                path,
                events,
                bytes,
                reason,
            } => Some(format!(
                "hya: store {} left {events} event(s) ({bytes} bytes, blobs included) unpersisted at exit: {reason}",
                path.display()
            )),
            Self::InMemoryFallback {
                path,
                events,
                bytes,
                reason,
            } => {
                let counts = match (events, bytes) {
                    (Some(events), Some(bytes)) => {
                        format!("{events} event(s), {bytes} bytes, blobs included")
                    }
                    _ => "unknown event/byte count".to_string(),
                };
                Some(format!(
                    "hya: store {} ran in memory; nothing was persisted ({counts}): {reason}",
                    path.display()
                ))
            }
        }
    }
}

pub use hya_session::store::StoreHealth;

/// Admission limits for ordinary file-backed appends. The interactive reserve is separate.
#[derive(Clone, Copy, Debug)]
pub struct WriteQueueConfig {
    /// Maximum admitted bulk batches, including the active write.
    pub max_queue_ops: NonZeroU16,
    /// Byte budget for bulk event JSON and blobs. An oversized batch consumes the entire budget.
    pub max_queue_bytes: NonZeroU32,
}

impl Default for WriteQueueConfig {
    fn default() -> Self {
        Self {
            max_queue_ops: const { NonZeroU16::new(1024).unwrap() },
            max_queue_bytes: const { NonZeroU32::new(32 * 1024 * 1024).unwrap() },
        }
    }
}

/// Point-in-time queue metrics for a file-backed read-write store.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WriteQueueMetrics {
    /// Batches enqueued or executing, across both lanes.
    pub depth: usize,
    /// Actual event JSON and blob bytes, including any oversized batch.
    pub queued_bytes: usize,
    /// Bytes charged to the two admission budgets.
    pub charged_bytes: usize,
    /// Time from submission to writer selection for the last selected batch.
    pub last_wait: Duration,
    /// Number of cold raw writer barriers requested.
    pub raw_tx_requests: u64,
    /// Time spent waiting for raw writer barriers, including cancelled requests.
    pub raw_tx_wait: Duration,
    /// Completed writer groups and time spent processing them.
    pub writer_groups: u64,
    /// Elapsed time from successful writer acquisition through commit.
    pub writer_time: Duration,
    /// Completed guarded/mutation/snapshot operations, including rejected guards.
    pub durable_ops: u64,
    /// Snapshot upserts executed after grouping by session.
    pub snapshot_upserts: u64,
    /// Time spent on non-event work within durable submissions, including savepoints.
    pub auxiliary_time: Duration,
    /// Time spent checking guarded appends and writing their events and blobs.
    pub guarded_time: Duration,
    /// Portion of auxiliary time spent on fences for fence-only appends.
    pub fence_time: Duration,
    /// Portion of auxiliary time spent on guards and claims in guarded batches.
    pub batch_guard_time: Duration,
    /// Portion of auxiliary time spent writing file blobs in guarded appends.
    pub guarded_blob_time: Duration,
    /// Portion of auxiliary time spent executing standalone bundle-state mutations.
    pub bundle_state_time: Duration,
    /// Portion of auxiliary time spent executing standalone bundle-claim mutations.
    pub bundle_claim_time: Duration,
    /// Portion of auxiliary time spent executing snapshot upserts.
    pub snapshot_time: Duration,
    /// Whether the queue reports degraded durability.
    pub degraded: bool,
}

pub(super) struct QueuedOp {
    durable: Option<DurableWrite>,
    blobs: Vec<(SessionId, String, Vec<u8>)>,
    pub(super) events: Vec<(SessionId, Envelope, String)>,
}

type Ack = oneshot::Sender<Result<WriteResult, StoreError>>;
type Published = futures::future::Shared<oneshot::Receiver<()>>;

struct QueueEntry {
    op: Arc<QueuedOp>,
    cache_applied: bool,
    waiter: Option<Ack>,
    submitted_at: Instant,
    bytes: usize,
    _op_budget: OwnedSemaphorePermit,
    byte_budget: OwnedSemaphorePermit,
}

impl QueueEntry {
    fn acknowledge(&mut self, committed: bool, mut result: WriteResult) {
        if let Some(tx) = self.waiter.take().filter(|tx| !tx.is_closed()) {
            if result.envelopes.is_empty() && !self.op.events.is_empty() {
                result.envelopes = if committed && let Some(op) = Arc::get_mut(&mut self.op) {
                    op.events.drain(..).map(|(_, env, _)| env).collect()
                } else {
                    self.op
                        .events
                        .iter()
                        .map(|(_, env, _)| env.clone())
                        .collect()
                };
            }
            let _ = tx.send(Ok(result));
        }
    }
}

const INTERACTIVE_OPS: usize = 4;
const INTERACTIVE_BYTES: u32 = 64 * 1024;
const INTERACTIVE_BURST: usize = INTERACTIVE_OPS;

// An admission can fail or be cancelled before the writer takes ownership.
// Notify after capacity is returned, without taking QueueState from Drop.
struct AdmissionPermit<'a> {
    permit: Option<OwnedSemaphorePermit>,
    wake: Option<&'a Notify>,
}

impl AdmissionPermit<'_> {
    fn enqueue(mut self) -> OwnedSemaphorePermit {
        self.wake = None;
        let Some(permit) = self.permit.take() else {
            unreachable!("admission acquired its permit");
        };
        permit
    }
}

impl Drop for AdmissionPermit<'_> {
    fn drop(&mut self) {
        drop(self.permit.take());
        if let Some(wake) = self.wake {
            wake.notify_one();
        }
    }
}

struct LaneBudget {
    ops: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    max_bytes: u32,
    max_ops: usize,
}

impl LaneBudget {
    fn new(ops: usize, bytes: u32) -> Self {
        // Tokio caps the number of permits below u32::MAX on 32-bit hosts.
        let max_bytes = bytes.min(Semaphore::MAX_PERMITS as u32);
        Self {
            ops: Arc::new(Semaphore::new(ops)),
            bytes: Arc::new(Semaphore::new(max_bytes as usize)),
            max_bytes,
            max_ops: ops,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileIdentity {
    fn read(path: &Path) -> Result<Self, StoreError> {
        let meta = std::fs::metadata(path).map_err(|err| sqlite(sqlx::Error::Io(err)))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Ok(Self {
                dev: meta.dev(),
                ino: meta.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = meta;
            Ok(Self {})
        }
    }
}

struct SnapshotRequest {
    seq: u64,
    reducers_epoch: u64,
    waiter: Option<Ack>,
}

#[derive(Default)]
struct QueueState {
    next_seq: u64,
    raw_tx_waiters: usize,
    raw_tx_active: bool,
    delegated: bool,
    pending_snapshots: HashMap<SessionId, Option<SnapshotRequest>>,
    snapshot_in_flight: Option<(SessionId, u64, u64)>,
    // This single staging slot has a separate bulk-sized byte limit.
    snapshot_ready: Option<(Arc<QueuedOp>, Option<Ack>)>,
    degraded: Option<String>,
    acknowledge_in_ram: bool,
    ever_degraded: Option<String>,
    flush_halted: Option<String>,
    identity_halted: Option<String>,
    // A group containing guarded events assigns all its sequences in SQLite order.
    dynamic_active: bool,
    // Active group and any numbered, RAM-acknowledged tail.
    publishing: bool,
    publishing_sessions: HashSet<SessionId>,
    // Only sessions with deferred durable cache work have a tail.
    reducer_tails: HashMap<SessionId, (u64, Published)>,
    acknowledged_tail: Arc<Vec<Arc<QueuedOp>>>,
    acknowledged_seq: HashMap<SessionId, u64>,
    queue: VecDeque<QueueEntry>,
    bulk: VecDeque<QueueEntry>,
    interactive: VecDeque<QueueEntry>,
    interactive_streak: usize,
    last_wait: Duration,
    metrics: WriteQueueMetrics,
}

impl QueueState {
    fn refresh_acknowledged_tail(&mut self) {
        let tail = Arc::make_mut(&mut self.acknowledged_tail);
        tail.clear();
        self.acknowledged_seq.clear();
        for entry in self.queue.iter().filter(|entry| entry.cache_applied) {
            tail.push(Arc::clone(&entry.op));
            self.acknowledged_seq.extend(
                entry
                    .op
                    .events
                    .iter()
                    .map(|(session, env, _)| (*session, env.seq.0)),
            );
        }
    }

    fn clear_snapshot(&mut self, key: (SessionId, u64, u64)) {
        if self.snapshot_in_flight == Some(key) {
            self.snapshot_in_flight = None;
        }
    }

    fn schedule_snapshots(&mut self, sessions: impl IntoIterator<Item = SessionId>, limit: usize) {
        for session in sessions {
            if self.pending_snapshots.len() == limit {
                break;
            }
            self.pending_snapshots.entry(session).or_insert(None);
        }
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty() && self.bulk.is_empty() && self.interactive.is_empty()
    }

    fn is_drained(&self) -> bool {
        self.is_empty()
            && self.pending_snapshots.is_empty()
            && self.snapshot_ready.is_none()
            && self.snapshot_in_flight.is_none()
    }

    fn raw_can_start(&self) -> bool {
        !self.raw_tx_active
            && !self.publishing
            && self.reducer_tails.is_empty()
            && self.queue.is_empty()
            && self.raw_has_priority()
    }

    fn raw_has_priority(&self) -> bool {
        self.bulk.is_empty()
            && (self.interactive.is_empty() || self.interactive_streak == INTERACTIVE_BURST)
    }

    fn halt_error(&self) -> Option<StoreError> {
        if self.delegated {
            return Some(StoreError::WriterDelegated);
        }
        self.flush_halted
            .as_ref()
            .map(|reason| StoreError::StoreDegraded {
                reason: reason.clone(),
            })
    }

    fn entries(&self) -> impl Iterator<Item = &QueueEntry> {
        self.queue.iter().chain(&self.bulk).chain(&self.interactive)
    }

    fn interactive_next(&self) -> bool {
        !self.interactive.is_empty()
            && (self.bulk.is_empty() || self.interactive_streak < INTERACTIVE_BURST)
    }

    fn take_next(&mut self) -> Option<QueueEntry> {
        let entry = if self.interactive_next() {
            self.interactive_streak = (self.interactive_streak + 1).min(INTERACTIVE_BURST);
            self.interactive.pop_front()?
        } else {
            let entry = self.bulk.pop_front()?;
            self.interactive_streak = 0;
            entry
        };
        self.last_wait = entry.submitted_at.elapsed();
        Some(entry)
    }
}

fn number_entry(next_seq: &mut u64, entry: &mut QueueEntry) {
    let Some(op) = Arc::get_mut(&mut entry.op) else {
        unreachable!("unnumbered queue entries own their payload");
    };
    for (_, env, _) in &mut op.events {
        *next_seq += 1;
        env.seq = EventSeq(*next_seq);
        env.ts_millis = now_millis();
    }
}

struct Inner {
    db_path: PathBuf,
    db_identity: FileIdentity,
    identity_halted: AtomicBool,
    writer_pool: SqlitePool,
    wal: Arc<WalCheckpointer>,
    projections: Arc<ProjectionCache>,
    placements: Arc<PlacementFeed>,
    session_index: Arc<SessionSummaryIndex>,
    pending_resume_nonempty: Arc<AtomicBool>,
    write_timeout: Duration,
    bulk_budget: LaneBudget,
    interactive_budget: LaneBudget,
    shutdown: Notify,
    state: Mutex<QueueState>,
    // Serializes RAM and durable cache publication, independently of admission.
    cache_publish: Arc<tokio::sync::Mutex<()>>,
    reducer_slots: Semaphore,
    // Striped per-session epochs bumped at both edges of publication and on delete/invalidation.
    session_epochs: Box<[AtomicU64; EPOCH_STRIPES]>,
    #[cfg(test)]
    snapshot_encodes: AtomicU64,
    wake: Notify,
    urgent_wake: Notify,
    queue_progress: Notify,
}

impl Inner {
    async fn reserve_admission(
        &self,
        permits: &Arc<Semaphore>,
        count: u32,
    ) -> Result<AdmissionPermit<'_>, StoreError> {
        let mut admission = AdmissionPermit {
            permit: None,
            wake: Some(&self.wake),
        };
        admission.permit = Some(
            Arc::clone(permits)
                .acquire_many_owned(count)
                .await
                .map_err(|_| {
                    self.state()
                        .halt_error()
                        .unwrap_or_else(|| sqlite(sqlx::Error::WorkerCrashed))
                })?,
        );
        Ok(admission)
    }

    /// Like [`Self::reserve_admission`], for a durable submission. The queue
    /// refuses durable writes while it is degraded, so stop waiting for
    /// admission as soon as it degrades or halts instead of holding the caller
    /// until the stall ends. The admission wait keeps its place in line.
    async fn reserve_durable_admission(
        &self,
        permits: &Arc<Semaphore>,
        count: u32,
    ) -> Result<AdmissionPermit<'_>, StoreError> {
        let admission = self.reserve_admission(permits, count);
        tokio::pin!(admission);
        loop {
            let notified = self.queue_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = self.state();
                if let Some(error) = st.halt_error() {
                    return Err(error);
                }
                if let Some(reason) = &st.degraded {
                    return Err(StoreError::StoreDegraded {
                        reason: reason.clone(),
                    });
                }
            }
            tokio::select! {
                biased;
                admitted = &mut admission => return admitted,
                () = &mut notified => {}
            }
        }
    }

    fn session_epoch(&self, session: SessionId) -> u64 {
        self.session_epochs[session_stripe(session)].load(Ordering::Acquire)
    }

    fn fence_session(&self, session: SessionId) {
        self.session_epochs[session_stripe(session)].fetch_add(1, Ordering::AcqRel);
    }

    fn fence_sessions(&self, sessions: impl IntoIterator<Item = SessionId>) {
        for session in sessions {
            self.fence_session(session);
        }
    }

    fn state(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct DropStop(Arc<Inner>);

/// Active raw-transaction barrier held by [`crate::store::StoreTransaction`].
pub(crate) struct RawTxGuard {
    inner: Arc<Inner>,
    active: bool,
    waiting_since: Option<Instant>,
    touched: HashSet<SessionId>,
}

impl RawTxGuard {
    /// The successor can append recovery events before deciding to abort.
    /// No local submission may receive a sequence until we have caught up.
    pub(super) fn resume_after_handoff(
        &self,
        conn: &mut sqlx::SqliteConnection,
    ) -> Result<(), StoreError> {
        // abort and Drop are synchronous. The connection is already checked out
        // and SQLx runs SQLite on its own worker, so this never waits on the
        // executor to acquire a connection or to release the raw barrier.
        let high_water = futures::executor::block_on(read_disk_high_water(conn))?;
        let mut st = self.inner.state();
        if st.next_seq != high_water {
            st.next_seq = st.next_seq.max(high_water);
            // Fence in-flight folds before forgetting the pre-handoff views.
            // Keep pins and reducer registrations intact.
            for epoch in &self.inner.session_epochs[..] {
                epoch.fetch_add(1, Ordering::AcqRel);
            }
            drop(st);
            self.inner.projections.invalidate_after_handoff();
            self.inner.session_index.invalidate();
            self.inner
                .pending_resume_nonempty
                .store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Close local admission under the barrier, including calls that passed
    /// the handoff gate before quiescence but have yet to acquire the writer.
    pub(super) fn delegate(&self) {
        let mut st = self.inner.state();
        st.delegated = true;
        for entry in st.interactive.drain(..) {
            if let Some(tx) = entry.waiter {
                let _ = tx.send(Err(StoreError::WriterDelegated));
            }
        }
    }

    pub(super) fn halt_after_handoff(&self, error: &StoreError) {
        halt_flusher_locked(
            &self.inner,
            &mut self.inner.state(),
            &format!("writer handoff rollback failed: {error}"),
        );
    }

    pub(crate) fn record_session(&mut self, session: SessionId) {
        self.touched.insert(session);
    }

    pub(crate) fn purge_deleted(&self, sessions: &[SessionId]) {
        if !sessions.is_empty() {
            let mut st = self.inner.state();
            self.inner.fence_sessions(sessions.iter().copied());
            let mut requests = Vec::new();
            let mut ready = None;
            for session in sessions {
                requests.extend(st.pending_snapshots.remove(session).flatten());
                if st
                    .snapshot_in_flight
                    .is_some_and(|(id, _, _)| id == *session)
                    && st.snapshot_ready.is_some()
                {
                    // An active encoder owns the slot until it returns. Its
                    // SQLite upsert will verify the anchor after deletion.
                    st.snapshot_in_flight = None;
                    ready = st.snapshot_ready.take();
                }
            }
            drop(st);
            drop((requests, ready));
            self.inner.projections.remove_all(sessions.iter().copied());
            self.inner
                .session_index
                .remove_all(sessions.iter().copied());
        }
    }

    pub(crate) async fn finish_commit(
        mut self,
        committed: &[(SessionId, Envelope)],
        deleted: &[SessionId],
        raw_sql: bool,
    ) {
        // Publish deletions only after COMMIT is confirmed, while still
        // holding the writer barrier so readers cannot observe stale rows.
        self.purge_deleted(deleted);
        if raw_sql {
            self.inner
                .pending_resume_nonempty
                .store(true, Ordering::Release);
        }
        if !committed.is_empty() {
            let mut touched_sessions = HashSet::with_capacity(committed.len());
            {
                let mut st = self.inner.state();
                for (session, env) in committed {
                    touched_sessions.insert(*session);
                    st.next_seq = st.next_seq.max(env.seq.0);
                }
                for &session in &touched_sessions {
                    self.inner.fence_session(session);
                    st.publishing_sessions.insert(session);
                }
            }
            let due = self
                .inner
                .projections
                .apply_envelopes_async(committed.iter().map(|(session, env)| (*session, env)), true)
                .await;
            self.inner
                .session_index
                .record_events(committed.iter().map(|(session, env)| (*session, env)));
            let mut st = self.inner.state();
            st.schedule_snapshots(due, self.inner.bulk_budget.max_ops);
            for &session in &touched_sessions {
                st.publishing_sessions.remove(&session);
                self.inner.fence_session(session);
            }
            for (_, envelope) in committed {
                self.inner.placements.event(envelope);
            }
        }
        self.inner.placements.deleted(deleted);
        self.touched.clear();
        if !self.inner.wal.needs_truncate() {
            self.inner
                .projections
                .kick_spill(&self.inner.writer_pool, self.inner.write_timeout);
        }
    }

    // The single writer connection processes the dropped transaction's rollback
    // before this read. The barrier still prevents queue sequence assignment.
    pub(crate) async fn resolve_commit(
        self,
        committed: &[(SessionId, Envelope)],
        deleted: &[SessionId],
        raw_sql: bool,
    ) -> Result<bool, StoreError> {
        if let Some((session, last)) = committed.last() {
            let result = run_with_timeout("resolve_raw_commit", self.inner.write_timeout, async {
                let row =
                    sqlx::query("SELECT session_id, payload, ts FROM event_log WHERE seq = ?")
                        .bind(last.seq.0 as i64)
                        .fetch_optional(&self.inner.writer_pool)
                        .await
                        .map_err(sqlite)?;
                let Some(row) = row else {
                    return Ok(false);
                };
                let matches = row.try_get::<Vec<u8>, _>(0).map_err(sqlite)?
                    == session.storage_key()
                    && row.try_get::<i64, _>(2).map_err(sqlite)? == last.ts_millis
                    && serde_json::from_str::<Event>(
                        &row.try_get::<String, _>(1).map_err(sqlite)?,
                    )? == last.event;
                if matches {
                    Ok(true)
                } else {
                    Err(StoreError::InvalidEvent(format!(
                        "conflicting raw commit at sequence {}",
                        last.seq.0
                    )))
                }
            })
            .await;
            return match result {
                Ok(true) => {
                    self.finish_commit(committed, deleted, raw_sql).await;
                    Ok(true)
                }
                Ok(false) => Ok(false),
                Err(error) => {
                    if !deleted.is_empty() {
                        self.inner.session_index.disable();
                        self.inner.projections.remove_all(deleted.iter().copied());
                    }
                    let mut st = self.inner.state();
                    halt_flusher_locked(&self.inner, &mut st, &error.to_string());
                    Err(error)
                }
            };
        }
        if !deleted.is_empty() {
            // Pure-delete transaction with an ambiguous COMMIT error: verify
            // against SQLite while holding the writer barrier so the in-memory
            // session index cannot diverge from disk on rollback or partial IO.
            let was_indexed = self.inner.session_index.contains_any(deleted);
            let still_exists =
                run_with_timeout("resolve_delete_commit", self.inner.write_timeout, async {
                    for session in deleted {
                        let key = session.storage_key();
                        let exists: i64 = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM event_log WHERE session_id = ? LIMIT 1) \
                             OR EXISTS(SELECT 1 FROM session WHERE id = ? LIMIT 1)",
                        )
                        .bind(key.as_slice())
                        .bind(key.as_slice())
                        .fetch_one(&self.inner.writer_pool)
                        .await
                        .map_err(sqlite)?;
                        if exists != 0 {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                })
                .await;
            return match still_exists {
                Ok(true) => {
                    // Delete rolled back: SQLite still holds the rows, so keep
                    // session_index intact and propagate the commit error.
                    Ok(false)
                }
                Ok(false) if was_indexed => {
                    // At least one deleted session existed in session_index and
                    // is now absent from SQLite: COMMIT succeeded.
                    self.finish_commit(committed, deleted, raw_sql).await;
                    Ok(true)
                }
                Ok(false) => {
                    // None of the sessions existed in SQLite (or index was not
                    // enabled); drop cached projections/snapshots and propagate
                    // the commit error.
                    self.purge_deleted(deleted);
                    Ok(false)
                }
                Err(error) => {
                    // Commit outcome is genuinely ambiguous: disable the
                    // in-memory index so subsequent reads fall back to SQLite.
                    self.inner.session_index.disable();
                    self.inner.projections.remove_all(deleted.iter().copied());
                    let mut st = self.inner.state();
                    halt_flusher_locked(&self.inner, &mut st, &error.to_string());
                    Err(error)
                }
            };
        }
        Ok(false)
    }
}

impl Drop for RawTxGuard {
    fn drop(&mut self) {
        let mut st = self.inner.state();
        if let Some(start) = self.waiting_since {
            st.metrics.raw_tx_wait += start.elapsed();
        }
        if self.active {
            if !self.touched.is_empty() {
                let touched: Vec<SessionId> = self.touched.drain().collect();
                for &session in &touched {
                    self.inner.fence_session(session);
                    st.publishing_sessions.insert(session);
                }
                drop(st);
                self.inner
                    .projections
                    .invalidate_watermarks(touched.iter().copied());
                st = self.inner.state();
                for &session in &touched {
                    st.publishing_sessions.remove(&session);
                    self.inner.fence_session(session);
                }
            }
            st.raw_tx_active = false;
            st.interactive_streak = 0;
        } else {
            st.raw_tx_waiters -= 1;
        }
        self.inner.queue_progress.notify_waiters();
        self.inner.wake.notify_one();
    }
}

/// Publication epochs and acknowledged queued tail captured before the SQLite fold.
pub(crate) struct FoldSnapshot {
    pub(crate) was_degraded: bool,
    epoch: u64,
    publishing_session: bool,
    pre_tail: Arc<Vec<Arc<QueuedOp>>>,
}

/// Outcome of publishing a prepared disk fold against queue state.
pub(crate) enum FoldOutcome {
    Cached {
        folded: Folded,
        persisted_seq: u64,
        unpersisted: u64,
        allow_snapshot: bool,
    },
    Uncached {
        folded: Folded,
        persisted_seq: u64,
        unpersisted: u64,
    },
}

impl Drop for DropStop {
    fn drop(&mut self) {
        self.0.shutdown.notify_one();
        self.0.wal.stop();
    }
}

/// Ordered append-queue handle shared by every [`crate::store::SessionStore`] clone.
#[derive(Clone)]
pub(crate) struct WriteQueue(Arc<DropStop>);

impl WriteQueue {
    /// Initialize high-water sequence state and start the single writer task.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start(
        db_path: PathBuf,
        writer_pool: SqlitePool,
        projections: Arc<ProjectionCache>,
        placements: Arc<PlacementFeed>,
        session_index: Arc<SessionSummaryIndex>,
        pending_resume_nonempty: Arc<AtomicBool>,
        write_timeout: Duration,
        config: WriteQueueConfig,
        wal: Arc<WalCheckpointer>,
    ) -> Result<Self, StoreError> {
        let id_path = db_path.clone();
        let (db_identity, wal_bytes) = crate::store::run_on_detached_thread(move || {
            let identity = FileIdentity::read(&id_path)?;
            let mut wal_path = id_path.into_os_string();
            wal_path.push("-wal");
            let bytes = match std::fs::metadata(wal_path) {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => return Err(sqlite(sqlx::Error::Io(error))),
            };
            Ok((identity, bytes))
        })
        .await?;
        wal.initialize(wal_bytes).await?;
        let next_seq =
            read_disk_high_water(&mut *writer_pool.acquire().await.map_err(sqlite)?).await?;
        let inner = Arc::new(Inner {
            db_path,
            db_identity,
            identity_halted: AtomicBool::new(false),
            writer_pool,
            wal,
            projections,
            placements,
            session_index,
            pending_resume_nonempty,
            write_timeout,
            bulk_budget: LaneBudget::new(
                config.max_queue_ops.get().into(),
                config.max_queue_bytes.get(),
            ),
            interactive_budget: LaneBudget::new(INTERACTIVE_OPS, INTERACTIVE_BYTES),
            shutdown: Notify::new(),
            state: Mutex::new(QueueState {
                next_seq,
                ..Default::default()
            }),
            cache_publish: Arc::new(tokio::sync::Mutex::new(())),
            reducer_slots: Semaphore::new(STATEFUL_PUBLICATION_LIMIT),
            session_epochs: Box::new(std::array::from_fn(|_| AtomicU64::new(0))),
            #[cfg(test)]
            snapshot_encodes: AtomicU64::new(0),
            wake: Notify::new(),
            urgent_wake: Notify::new(),
            queue_progress: Notify::new(),
        });
        inner.wal.start();
        let writer = Arc::clone(&inner);
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = writer.shutdown.notified() => {}
                _ = run_writer_task(&writer) => {}
            }
        });
        Ok(Self(Arc::new(DropStop(inner))))
    }

    pub(crate) fn wal_needs_truncate(&self) -> bool {
        self.0.0.wal.needs_truncate()
    }

    pub(crate) fn write_timeout(&self) -> Duration {
        self.0.0.write_timeout
    }

    pub(crate) fn durable_barrier_wait(&self) -> Duration {
        self.0.0.write_timeout * DURABLE_BARRIER_WAIT_FACTOR
    }

    pub(crate) fn health(&self) -> StoreHealth {
        match &self.0.0.state().degraded {
            Some(reason) => StoreHealth::Degraded {
                reason: reason.clone(),
            },
            None => StoreHealth::Healthy,
        }
    }

    pub(crate) fn metrics(&self) -> WriteQueueMetrics {
        let st = self.0.0.state();
        let mut metrics = WriteQueueMetrics {
            last_wait: st.last_wait,
            degraded: st.degraded.is_some(),
            ..st.metrics
        };
        for entry in st.entries() {
            metrics.depth += 1;
            metrics.queued_bytes += entry.bytes;
            metrics.charged_bytes += entry.byte_budget.num_permits();
        }
        metrics
    }

    #[cfg(test)]
    pub(crate) fn cached_projection(&self, session: SessionId) -> Option<Arc<Projection>> {
        self.cached_base(session).map(|base| base.projection)
    }

    pub(crate) fn cached_base(
        &self,
        session: SessionId,
    ) -> Option<crate::store::projection_cache::Base> {
        let inner = &self.0.0;
        let st = inner.state();
        if inner.identity_halted.load(Ordering::Acquire)
            || st.publishing_sessions.contains(&session)
            || st.flush_halted.is_some()
        {
            return None;
        }
        let queued_seq = st.acknowledged_seq.get(&session).copied().unwrap_or(0);
        let epoch = inner.session_epoch(session);
        drop(st);
        let projection = inner.projections.verified_base(session, queued_seq)?;
        (inner.session_epoch(session) == epoch).then_some(projection)
    }

    /// Like [`Self::cached_base`], but if `session` is in the middle of
    /// publication, waits for it rather than triggering an expensive SQLite
    /// disk fold: briefly for RAM publication (~tens of microseconds), and
    /// for the latest reducer job, which holds the session's cache entry.
    pub(crate) async fn cached_base_async(
        &self,
        session: SessionId,
    ) -> Option<crate::store::projection_cache::Base> {
        if let Some(base) = self.cached_base(session) {
            return Some(base);
        }
        let inner = &self.0.0;
        let notified = inner.queue_progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let reducer_job = {
            let st = inner.state();
            if inner.identity_halted.load(Ordering::Acquire)
                || st.flush_halted.is_some()
                || !st.publishing_sessions.contains(&session)
            {
                drop(st);
                return self.cached_base(session);
            }
            st.reducer_tails
                .get(&session)
                .map(|(_, published)| published.clone())
        };
        if let Some(published) = reducer_job {
            let _ = published.await;
        } else {
            let _ = tokio::time::timeout(Duration::from_millis(5), notified).await;
        }
        self.cached_base(session)
    }

    // Disk faults retain the degraded-mode fallback to the last cached view.
    pub(crate) fn degraded_cached_base(
        &self,
        session: SessionId,
    ) -> Option<crate::store::projection_cache::Base> {
        let inner = &self.0.0;
        let st = inner.state();
        if st.degraded.is_none() || st.publishing_sessions.contains(&session) {
            return None;
        }
        let epoch = inner.session_epoch(session);
        drop(st);
        let base = inner.projections.get(session)?;
        (inner.session_epoch(session) == epoch).then_some(base)
    }

    pub(crate) fn is_degraded(&self) -> bool {
        self.0.0.state().degraded.is_some()
    }

    /// Whether the writer stopped for good: a flush halt or a file identity halt.
    pub(crate) fn is_halted(&self) -> bool {
        let inner = &self.0.0;
        inner.identity_halted.load(Ordering::Acquire) || inner.state().flush_halted.is_some()
    }

    /// Wait until the queue accepts durable writes again, that is, until a
    /// transient degradation clears. Fails at once on a permanent halt and
    /// with the degradation reason when `deadline` passes first.
    pub(crate) async fn wait_writable(&self, deadline: Instant) -> Result<(), StoreError> {
        let inner = &self.0.0;
        loop {
            let notified = inner.queue_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let reason = {
                let st = inner.state();
                if let Some(error) = st.halt_error() {
                    return Err(error);
                }
                if let Some(reason) = &st.identity_halted {
                    return Err(StoreError::StoreDegraded {
                        reason: reason.clone(),
                    });
                }
                match &st.degraded {
                    None => return Ok(()),
                    Some(reason) => reason.clone(),
                }
            };
            let now = Instant::now();
            if now >= deadline {
                return Err(StoreError::StoreDegraded { reason });
            }
            // Not every transition that clears `degraded` notifies waiters, so
            // poll at the writer's retry cadence as well.
            let _ = tokio::time::timeout((deadline - now).min(RETRY_MAX), notified).await;
        }
    }

    /// Fast O(1) atomic check for RAM-backed index queries (`list_sessions`,
    /// `session_info`) so they still refuse with `StoreDegraded` once the file
    /// identity is halted (without running `stat(2)` on healthy hot reads).
    pub(crate) fn check_identity_not_halted(&self) -> Result<(), StoreError> {
        let inner = &self.0.0;
        if inner.identity_halted.load(Ordering::Acquire) {
            let st = inner.state();
            if let Some(reason) = &st.identity_halted {
                return Err(StoreError::StoreDegraded {
                    reason: reason.clone(),
                });
            }
        }
        Ok(())
    }

    /// Verify the database file still holds its opened identity before allowing a disk read.
    ///
    /// Once a file-identity failure has halted disk access, every disk read refuses with
    /// [`StoreError::StoreDegraded`] instead of reading a replacement file.
    pub(crate) fn check_disk_readable(&self) -> Result<(), StoreError> {
        self.check_identity_not_halted()?;
        let inner = &self.0.0;
        if let Err(fault) = verify_file_identity(&inner.db_path, inner.db_identity) {
            match fault {
                IdentityFault::Halted(reason) => {
                    let mut st = inner.state();
                    let reason = halt_identity_locked(inner, &mut st, &reason).to_owned();
                    drop(st);
                    acknowledge_degraded(inner);
                    return Err(StoreError::StoreDegraded { reason });
                }
                // Transient metadata errors (e.g. EACCES, EIO) do not permanently halt disk reads.
                IdentityFault::Transient(_) => {}
            }
        }
        Ok(())
    }

    /// Wait up to `timeout` for queued appends to flush to disk, returning an
    /// exit durability summary for stderr reporting. Returns immediately when
    /// flushing is permanently halted.
    pub(crate) async fn drain_for_exit(&self, timeout: Duration) -> ExitDrainReport {
        let inner = &self.0.0;
        inner.wake.notify_one();
        let deadline = Instant::now() + timeout;
        loop {
            let notified = inner.queue_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let empty_ever_degraded = {
                let st = inner.state();
                if st.is_drained() && st.flush_halted.is_none() {
                    Some(st.ever_degraded.clone())
                } else if let Some(reason) = st.flush_halted.clone() {
                    let (events, bytes) = queued_unpersisted_totals(&st);
                    return ExitDrainReport::Unpersisted {
                        path: inner.db_path.clone(),
                        events,
                        bytes,
                        reason,
                    };
                } else {
                    None
                }
            };
            if let Some(ever_degraded) = empty_ever_degraded {
                return check_empty_drain_identity(inner, ever_degraded);
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() || tokio::time::timeout(rem, notified).await.is_err() {
                let empty_ever_degraded = {
                    let st = inner.state();
                    if st.is_drained() && st.flush_halted.is_none() {
                        Some(st.ever_degraded.clone())
                    } else {
                        let (events, bytes) = queued_unpersisted_totals(&st);
                        let reason = st
                            .flush_halted
                            .clone()
                            .or_else(|| st.degraded.clone())
                            .or_else(|| st.ever_degraded.clone())
                            .unwrap_or_else(|| format!("exit drain timed out after {timeout:?}"));
                        return ExitDrainReport::Unpersisted {
                            path: inner.db_path.clone(),
                            events,
                            bytes,
                            reason,
                        };
                    }
                };
                if let Some(ever_degraded) = empty_ever_degraded {
                    return check_empty_drain_identity(inner, ever_degraded);
                }
            }
        }
    }

    pub(super) async fn acquire_raw_barrier(&self) -> Result<RawTxGuard, StoreError> {
        let inner = &self.0.0;
        let started = Instant::now();
        let mut guard = {
            let mut st = inner.state();
            st.raw_tx_waiters += 1;
            st.metrics.raw_tx_requests += 1;
            RawTxGuard {
                inner: Arc::clone(inner),
                active: false,
                waiting_since: Some(started),
                touched: HashSet::new(),
            }
        };
        inner.urgent_wake.notify_one();
        loop {
            let notified = inner.queue_progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let ready = {
                let mut st = inner.state();
                if let Some(error) = st.halt_error() {
                    return Err(error);
                }
                if let Some(reason) = st.degraded.as_ref() {
                    return Err(StoreError::StoreDegraded {
                        reason: reason.clone(),
                    });
                }
                if st.raw_can_start() {
                    st.raw_tx_waiters -= 1;
                    st.raw_tx_active = true;
                    guard.active = true;
                    guard.waiting_since = None;
                    st.metrics.raw_tx_wait += started.elapsed();
                }
                guard.active
            };
            if ready {
                break;
            }
            // The writer monitors its active head. A healthy backlog may take
            // arbitrarily long to drain as long as the head keeps committing.
            notified.await;
        }
        if let Err(fault) = verify_file_identity(&inner.db_path, inner.db_identity) {
            let reason = match fault {
                IdentityFault::Halted(reason) => {
                    let mut st = inner.state();
                    halt_identity_locked(inner, &mut st, &reason).to_owned()
                }
                // Keep queue state clean: the barrier drained the queue, so no
                // writer task run will wake up to clear `degraded` before later raw txs.
                IdentityFault::Transient(reason) => sanitize_reason(&reason),
            };
            return Err(StoreError::StoreDegraded { reason });
        }
        Ok(guard)
    }

    /// Lazily seed the in-memory session summary index so non-empty databases
    /// skip the full-log `GROUP BY` scan at `connect()`. The scan reads a
    /// snapshot from `reads`; the writer barrier covers only the later tail.
    pub(crate) async fn ensure_session_index_seeded(
        &self,
        reads: &sqlx::SqlitePool,
    ) -> Result<(), StoreError> {
        let inner = &self.0.0;
        if inner.session_index.is_enabled() || inner.session_index.is_permanently_disabled() {
            return Ok(());
        }
        let _seeding = inner.session_index.seeding.lock().await;
        if inner.session_index.is_enabled() || inner.session_index.is_permanently_disabled() {
            return Ok(());
        }
        let seed = inner.session_index.read_seed(reads).await?;
        let _guard = self.acquire_raw_barrier().await?;
        if inner.session_index.is_enabled() || inner.session_index.is_permanently_disabled() {
            return Ok(());
        }
        inner
            .session_index
            .finish_seed(&inner.writer_pool, seed)
            .await
    }

    /// Wait for queued appends ahead to complete, then acquire an exclusive writer tx and guard.
    pub(crate) async fn acquire_raw_transaction(
        &self,
    ) -> Result<(sqlx::Transaction<'static, sqlx::Sqlite>, RawTxGuard), StoreError> {
        let inner = &self.0.0;
        let guard = self.acquire_raw_barrier().await?;
        let tx = run_with_timeout("begin_transaction", inner.write_timeout, async {
            let conn = inner.writer_pool.acquire().await.map_err(sqlite)?;
            inner.wal.prepare_write(false).await?;
            Transaction::begin(conn, Some("BEGIN IMMEDIATE".into()))
                .await
                .map_err(sqlite)
        })
        .await?;
        if let Some(error) = inner.state().halt_error() {
            return Err(error);
        }
        Ok((tx, guard))
    }

    pub(super) async fn stop_for_drain(&self) {
        let inner = &self.0.0;
        inner.wal.stop_and_close().await;
        inner.shutdown.notify_one();
        inner.writer_pool.close().await;
    }

    /// Best-effort, non-blocking `PRAGMA main.wal_checkpoint(TRUNCATE)` on the
    /// dedicated checkpointer connection (`busy_timeout = 0`); a reader holding
    /// an old snapshot turns it into a no-op instead of a stall.
    pub(super) async fn try_checkpoint_wal(&self) {
        self.0.0.wal.try_truncate().await;
    }

    /// Keep the acknowledged tail alive while a tree replay takes its SQL snapshot.
    pub(super) fn acknowledged_batches(&self) -> Vec<Arc<QueuedOp>> {
        let tail = Arc::clone(&self.0.0.state().acknowledged_tail);
        (*tail).clone()
    }

    /// Snapshot acknowledged queued envelopes for `session` strictly after `after` in submission order.
    pub(crate) fn queued_envelopes_for(&self, session: SessionId, after: u64) -> Vec<Envelope> {
        let tail = Arc::clone(&self.0.0.state().acknowledged_tail);
        tail.iter()
            .flat_map(|op| &op.events)
            .filter(|(id, env, _)| *id == session && env.seq.0 > after)
            .map(|(_, env, _)| env.clone())
            .collect()
    }

    /// Return whether the acknowledged queue holds at least one event for `session`.
    pub(crate) fn has_queued_event(&self, session: SessionId) -> bool {
        self.0.0.state().acknowledged_seq.contains_key(&session)
    }

    /// Return the latest acknowledged queued blob content for `(session, hash)`, if any.
    pub(crate) fn queued_blob(&self, session: SessionId, hash: &str) -> Option<Vec<u8>> {
        let st = self.0.0.state();
        st.queue
            .iter()
            .rev()
            .filter(|entry| entry.cache_applied)
            .flat_map(|entry| entry.op.blobs.iter().rev())
            .find(|(s, h, _)| *s == session && h == hash)
            .map(|(_, _, content)| content.clone())
    }

    /// Snapshot `hash -> size` across acknowledged queued blobs for `session`.
    pub(crate) fn queued_blob_sizes(&self, session: SessionId) -> HashMap<String, u64> {
        let st = self.0.0.state();
        let mut sizes = HashMap::new();
        for entry in st.queue.iter().filter(|entry| entry.cache_applied) {
            for (s, hash, content) in &entry.op.blobs {
                if *s == session {
                    sizes
                        .entry(hash.clone())
                        .or_insert_with(|| u64::try_from(content.len()).unwrap_or(u64::MAX));
                }
            }
        }
        sizes
    }

    /// Capture queue state and any acknowledged queued tail for `session` before a disk fold.
    pub(crate) fn begin_fold(&self, session: SessionId) -> FoldSnapshot {
        let inner = &self.0.0;
        let st = inner.state();
        FoldSnapshot {
            was_degraded: st.degraded.is_some(),
            epoch: inner.session_epoch(session),
            publishing_session: st.publishing_sessions.contains(&session),
            pre_tail: Arc::clone(&st.acknowledged_tail),
        }
    }

    /// Fold a stable disk view and its acknowledged RAM tail before checking publication.
    pub(crate) async fn finish_fold(
        &self,
        session: SessionId,
        snapshot: FoldSnapshot,
        prepared: PreparedFold,
        persisted_seq: u64,
        unpersisted: u64,
    ) -> FoldOutcome {
        let inner = &self.0.0;
        let committed_seq = prepared.final_seq();
        let tail = snapshot
            .pre_tail
            .iter()
            .flat_map(|op| &op.events)
            .filter(|(id, env, _)| *id == session && env.seq.0 > committed_seq)
            .map(|(_, env, _)| env);
        let (folded, persisted_seq, unpersisted, published) = inner
            .projections
            .advance_async(
                session,
                prepared,
                persisted_seq,
                unpersisted,
                tail,
                Some(committed_seq),
                || !snapshot.publishing_session && inner.session_epoch(session) == snapshot.epoch,
            )
            .await;
        if published {
            FoldOutcome::Cached {
                folded,
                persisted_seq,
                unpersisted,
                allow_snapshot: !snapshot.was_degraded,
            }
        } else {
            FoldOutcome::Uncached {
                folded,
                persisted_seq,
                unpersisted,
            }
        }
    }

    /// Submit one bulk blob+event append batch.
    pub(crate) fn check_payload_bytes(&self, bytes: usize) -> Result<(), StoreError> {
        let ceiling = self.0.0.wal.ceiling();
        if bytes as u64 >= ceiling {
            return Err(StoreError::WalPayloadTooLarge { ceiling });
        }
        Ok(())
    }

    pub(crate) async fn submit(
        &self,
        blobs: Vec<(SessionId, String, Vec<u8>)>,
        events: Vec<(SessionId, Event)>,
    ) -> Result<Vec<Envelope>, StoreError> {
        self.submit_inner(blobs, events, false, None, 0)
            .await
            .map(|result| result.envelopes)
    }

    /// Submit one event using the reserved interactive lane.
    pub(crate) async fn submit_interactive(
        &self,
        session: SessionId,
        event: Event,
    ) -> Result<Vec<Envelope>, StoreError> {
        self.submit_inner(Vec::new(), vec![(session, event)], true, None, 0)
            .await
            .map(|result| result.envelopes)
    }

    pub(super) async fn submit_durable(
        &self,
        op: DurableWrite,
        bytes: usize,
        blobs: Vec<(SessionId, String, Vec<u8>)>,
        events: Vec<(SessionId, Event)>,
    ) -> Result<WriteResult, StoreError> {
        self.submit_inner(blobs, events, false, Some(op), bytes)
            .await
    }

    /// Request a checkpoint of the latest eligible cached view.
    pub(super) async fn request_snapshot(
        &self,
        session: SessionId,
        projection: &Arc<Projection>,
        reducers_epoch: u64,
    ) -> Result<(), StoreError> {
        let inner = &self.0.0;
        if !inner
            .projections
            .is_checkpoint_candidate(session, projection, reducers_epoch)
        {
            return Ok(());
        }
        let (receiver, previous) = {
            let mut st = inner.state();
            if let Some(error) = st.halt_error() {
                return Err(error);
            }
            if st.snapshot_in_flight.is_some_and(|(id, seq, epoch)| {
                id == session && epoch == reducers_epoch && seq >= projection.last_seq
            }) || st
                .pending_snapshots
                .get(&session)
                .and_then(Option::as_ref)
                .is_some_and(|request| {
                    request.reducers_epoch == reducers_epoch && request.seq >= projection.last_seq
                })
            {
                return Ok(());
            }
            if !st.pending_snapshots.contains_key(&session)
                && st.pending_snapshots.len() >= inner.bulk_budget.max_ops
            {
                return Ok(());
            }
            let (waiter, receiver) = if st.is_empty()
                && !st.raw_tx_active
                && st.raw_tx_waiters == 0
                && st.degraded.is_none()
            {
                let (tx, rx) = oneshot::channel();
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            let previous = st
                .pending_snapshots
                .insert(
                    session,
                    Some(SnapshotRequest {
                        seq: projection.last_seq,
                        reducers_epoch,
                        waiter,
                    }),
                )
                .flatten();
            (receiver, previous)
        };
        if let Some(waiter) = previous.and_then(|request| request.waiter) {
            let _ = waiter.send(Ok(WriteResult::default()));
        }
        inner.wake.notify_one();
        if let Some(rx) = receiver {
            rx.await.map_err(|_| sqlite(sqlx::Error::WorkerCrashed))??;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) async fn persist_snapshot(
        &self,
        session: SessionId,
        seq: u64,
        payload: Vec<u8>,
    ) -> Result<(), StoreError> {
        let inner = &self.0.0;
        let epoch = inner.projections.reducers_epoch();
        if let Some(Some(rx)) = enqueue_snapshot(inner, session, seq, epoch, payload) {
            rx.await.map_err(|_| sqlite(sqlx::Error::WorkerCrashed))??;
        }
        Ok(())
    }

    async fn submit_inner(
        &self,
        blobs: Vec<(SessionId, String, Vec<u8>)>,
        events: Vec<(SessionId, Event)>,
        interactive: bool,
        durable: Option<DurableWrite>,
        auxiliary_bytes: usize,
    ) -> Result<WriteResult, StoreError> {
        if durable.is_none() && blobs.is_empty() && events.is_empty() {
            return Ok(WriteResult::default());
        }
        let submitted_at = Instant::now();
        let inner = &self.0.0;
        let budget = if interactive {
            &inner.interactive_budget
        } else {
            &inner.bulk_budget
        };
        let op_budget = if durable.is_some() {
            inner.reserve_durable_admission(&budget.ops, 1).await?
        } else {
            inner.reserve_admission(&budget.ops, 1).await?
        };
        // Serialize each event once while measuring payload bytes under op admission.
        let mut bytes = auxiliary_bytes
            + blobs
                .iter()
                .map(|(_, _, content)| content.len())
                .sum::<usize>();
        let mut serialized = Vec::with_capacity(events.len());
        for (session, event) in events {
            crate::store::validate_event_for_append(&event)?;
            let payload = serde_json::to_string(&event)?;
            bytes = bytes.saturating_add(payload.len());
            let env = Envelope {
                seq: EventSeq(0),
                ts_millis: 0,
                event,
            };
            serialized.push((session, env, payload));
        }
        let hash_bytes: usize = blobs.iter().map(|(_, hash, _)| hash.len()).sum();
        self.check_payload_bytes(bytes.saturating_add(hash_bytes))?;
        let charge = bytes.clamp(1, budget.max_bytes as usize) as u32;
        let byte_budget = if durable.is_some() {
            inner
                .reserve_durable_admission(&budget.bytes, charge)
                .await?
        } else {
            inner.reserve_admission(&budget.bytes, charge).await?
        };

        let (tx, rx) = oneshot::channel();
        let mut op = Some(Arc::new(QueuedOp {
            durable,
            blobs,
            events: serialized,
        }));
        let mut tx_slot = Some(tx);
        let mut op_budget = Some(op_budget);
        let mut byte_budget = Some(byte_budget);
        let mut bulk_hit_batch_target = false;
        let enqueued_fast = {
            let mut st = inner.state();
            if let Some(error) = st.halt_error() {
                return Err(error);
            }
            if let Some(reason) = &st.degraded
                && op.as_ref().is_some_and(|op| op.durable.is_some())
            {
                return Err(StoreError::StoreDegraded {
                    reason: reason.clone(),
                });
            }
            if interactive || (!st.raw_tx_active && st.raw_tx_waiters == 0) {
                let entry = QueueEntry {
                    op: op.take().unwrap_or_else(|| unreachable!("op present")),
                    waiter: tx_slot.take(),
                    cache_applied: false,
                    submitted_at,
                    bytes,
                    _op_budget: op_budget
                        .take()
                        .unwrap_or_else(|| unreachable!("op_budget present"))
                        .enqueue(),
                    byte_budget: byte_budget
                        .take()
                        .unwrap_or_else(|| unreachable!("byte_budget present"))
                        .enqueue(),
                };
                if interactive {
                    st.interactive.push_back(entry);
                } else {
                    st.bulk.push_back(entry);
                    bulk_hit_batch_target = st.bulk.len() == 128;
                }
                let acknowledge_in_ram = st.acknowledge_in_ram;
                drop(st);
                if acknowledge_in_ram {
                    acknowledge_degraded(inner);
                }
                true
            } else {
                false
            }
        };
        if !enqueued_fast {
            let op = op.take().unwrap_or_else(|| unreachable!("op present"));
            let tx = tx_slot.take().unwrap_or_else(|| unreachable!("tx present"));
            let op_budget = op_budget
                .take()
                .unwrap_or_else(|| unreachable!("op_budget present"));
            let byte_budget = byte_budget
                .take()
                .unwrap_or_else(|| unreachable!("byte_budget present"));
            run_with_timeout("write_queue_raw_barrier", RAW_BARRIER_TIMEOUT, async {
                loop {
                    let notified = inner.queue_progress.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    {
                        let mut st = inner.state();
                        if let Some(error) = st.halt_error() {
                            return Err(error);
                        }
                        if let Some(reason) = &st.degraded
                            && op.durable.is_some()
                        {
                            return Err(StoreError::StoreDegraded {
                                reason: reason.clone(),
                            });
                        }
                        if interactive || (!st.raw_tx_active && st.raw_tx_waiters == 0) {
                            let entry = QueueEntry {
                                op,
                                waiter: Some(tx),
                                cache_applied: false,
                                submitted_at,
                                bytes,
                                _op_budget: op_budget.enqueue(),
                                byte_budget: byte_budget.enqueue(),
                            };
                            if interactive {
                                st.interactive.push_back(entry);
                            } else {
                                st.bulk.push_back(entry);
                            }
                            let acknowledge_in_ram = st.acknowledge_in_ram;
                            drop(st);
                            if acknowledge_in_ram {
                                acknowledge_degraded(inner);
                            }
                            return Ok(());
                        }
                    }
                    notified.await;
                }
            })
            .await?;
        }
        inner.wake.notify_one();
        if interactive || bulk_hit_batch_target {
            inner.urgent_wake.notify_one();
        }
        rx.await.map_err(|_| sqlite(sqlx::Error::WorkerCrashed))?
    }
}

fn sanitize_reason(reason: &str) -> String {
    reason.replace(['\n', '\r'], " ").trim().to_string()
}

fn estimated_wal_footprint(entry: &QueueEntry) -> u64 {
    const PER_ROW_WAL_OVERHEAD: u64 = 4096;
    let hash_bytes: usize = entry.op.blobs.iter().map(|(_, hash, _)| hash.len()).sum();
    let rows = (entry.op.blobs.len() + entry.op.events.len()) as u64;
    let payload = (entry.bytes + hash_bytes) as u64;
    payload
        .saturating_mul(2)
        .saturating_add(rows.saturating_mul(PER_ROW_WAL_OVERHEAD))
}

fn acknowledge_degraded(inner: &Arc<Inner>) {
    // A submitting task can publish RAM acknowledgements while the writer is
    // awaiting SQLite. Other submitters only enqueue while that fold runs.
    let Ok(publication) = Arc::clone(&inner.cache_publish).try_lock_owned() else {
        return;
    };
    let inner = Arc::clone(inner);
    tokio::task::spawn_blocking(move || {
        publish_degraded(&inner, publication);
    });
}

fn publish_degraded(inner: &Inner, publication: tokio::sync::OwnedMutexGuard<()>) {
    let mut st = inner.state();
    loop {
        if !st.acknowledge_in_ram
            || st.dynamic_active
            || st.raw_tx_active
            || !st.reducer_tails.is_empty()
        {
            break;
        }
        while let Some(mut entry) = st.take_next() {
            if entry.op.durable.is_some() {
                finish_snapshot(&mut st, &entry.op, true);
                if let Some(tx) = entry.waiter {
                    let Some(reason) = st.degraded.as_ref() else {
                        unreachable!("RAM acknowledgements require degradation");
                    };
                    let _ = tx.send(Err(StoreError::StoreDegraded {
                        reason: reason.clone(),
                    }));
                }
                continue;
            }
            number_entry(&mut st.next_seq, &mut entry);
            st.queue.push_back(entry);
        }
        let ceiling = inner.wal.ceiling() / 2;
        let ready: Vec<_> = st
            .queue
            .iter()
            .filter(|entry| entry.op.durable.is_none())
            .take_while(|entry| estimated_wal_footprint(entry) < ceiling)
            .filter(|entry| !entry.cache_applied)
            .map(|entry| (Arc::clone(&entry.op), entry.waiter.is_some()))
            .collect();
        if ready.is_empty() {
            break;
        }
        let mut touched_sessions = HashSet::new();
        for (op, _) in &ready {
            for (session, _, _) in &op.events {
                touched_sessions.insert(*session);
            }
        }
        st.publishing = true;
        for &session in &touched_sessions {
            st.publishing_sessions.insert(session);
            inner.fence_session(session);
        }
        drop(st);
        let acks: Vec<_> = ready
            .into_iter()
            .map(|(op, waiter)| {
                inner
                    .projections
                    .apply_envelopes_ram(op.events.iter().map(|(session, env, _)| (*session, env)));
                inner
                    .session_index
                    .record_events(op.events.iter().map(|(session, env, _)| (*session, env)));
                let envelopes = if waiter {
                    op.events.iter().map(|(_, env, _)| env.clone()).collect()
                } else {
                    Vec::new()
                };
                (
                    op,
                    WriteResult {
                        envelopes,
                        ..WriteResult::default()
                    },
                )
            })
            .collect();
        st = inner.state();
        let mut entries = st.queue.iter_mut();
        for (op, result) in acks {
            let Some(entry) = entries.find(|entry| Arc::ptr_eq(&op, &entry.op)) else {
                unreachable!("RAM publication owns the numbered queue prefix");
            };
            for (_, envelope, _) in &op.events {
                inner.placements.event(envelope);
            }
            entry.cache_applied = true;
            entry.acknowledge(false, result);
        }
        st.refresh_acknowledged_tail();
        st.publishing = false;
        for &session in &touched_sessions {
            st.publishing_sessions.remove(&session);
            inner.fence_session(session);
        }
    }
    drop(publication);
    drop(st);
    inner.queue_progress.notify_waiters();
    inner.wake.notify_one();
}

fn degrade_locked(inner: &Inner, st: &mut QueueState, reason: &str) {
    let msg = sanitize_reason(reason);
    st.degraded.get_or_insert_with(|| msg.clone());
    st.ever_degraded.get_or_insert(msg);
    if !st.raw_tx_active {
        st.acknowledge_in_ram = true;
    }
    inner.queue_progress.notify_waiters();
}

fn halt_flusher_locked(inner: &Inner, st: &mut QueueState, reason: &str) {
    let reason = st
        .flush_halted
        .get_or_insert_with(|| sanitize_reason(reason))
        .clone();
    degrade_locked(inner, st, &reason);
    // An active raw transaction owns sequence assignment. Its waiting interactive
    // writes cannot be numbered or acknowledged after the halt.
    if st.raw_tx_active {
        for entry in st.interactive.drain(..) {
            if let Some(tx) = entry.waiter {
                let _ = tx.send(Err(StoreError::StoreDegraded {
                    reason: reason.clone(),
                }));
            }
        }
    }
    for budget in [&inner.bulk_budget, &inner.interactive_budget] {
        budget.ops.close();
        budget.bytes.close();
    }
}

fn halt_identity_locked<'a>(inner: &Inner, st: &'a mut QueueState, reason: &str) -> &'a str {
    inner.identity_halted.store(true, Ordering::Release);
    halt_flusher_locked(inner, st, reason);
    st.identity_halted
        .get_or_insert_with(|| sanitize_reason(reason))
}

fn empty_drain_ok_report(inner: &Inner, ever_degraded: Option<String>) -> ExitDrainReport {
    match ever_degraded {
        Some(reason) => ExitDrainReport::Recovered {
            path: inner.db_path.clone(),
            reason,
        },
        None => ExitDrainReport::Clean,
    }
}

fn check_empty_drain_identity(inner: &Inner, ever_degraded: Option<String>) -> ExitDrainReport {
    match verify_file_identity(&inner.db_path, inner.db_identity) {
        Ok(()) | Err(IdentityFault::Transient(_)) => empty_drain_ok_report(inner, ever_degraded),
        Err(IdentityFault::Halted(reason)) => {
            let mut st = inner.state();
            let (events, bytes) = queued_unpersisted_totals(&st);
            halt_identity_locked(inner, &mut st, &reason);
            let reason = st
                .flush_halted
                .clone()
                .unwrap_or_else(|| sanitize_reason(&reason));
            ExitDrainReport::Unpersisted {
                path: inner.db_path.clone(),
                events,
                bytes,
                reason,
            }
        }
    }
}

enum IdentityFault {
    Halted(String),
    Transient(String),
}

fn verify_file_identity(path: &Path, expected: FileIdentity) -> Result<(), IdentityFault> {
    match std::fs::metadata(path) {
        Ok(meta) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt as _;
                if meta.dev() != expected.dev || meta.ino() != expected.ino {
                    return Err(IdentityFault::Halted(format!(
                        "database file {} was replaced (device/inode changed)",
                        path.display()
                    )));
                }
            }
            #[cfg(not(unix))]
            let _ = expected;
            if meta.len() == 0 {
                return Err(IdentityFault::Halted(format!(
                    "database file {} was truncated to 0 bytes",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(err) => {
            let reason = format!(
                "database file {} is missing or inaccessible: {err}",
                path.display()
            );
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) {
                Err(IdentityFault::Halted(reason))
            } else {
                Err(IdentityFault::Transient(reason))
            }
        }
    }
}

fn queued_unpersisted_totals(st: &QueueState) -> (u64, u64) {
    let mut events: u64 = 0;
    let mut bytes: u64 = 0;
    for entry in st.entries() {
        events = events.saturating_add(entry.op.events.len() as u64);
        bytes = bytes.saturating_add(entry.bytes as u64);
    }
    if let Some((op, _)) = &st.snapshot_ready
        && let Some(DurableWrite::Snapshot { payload, .. }) = &op.durable
    {
        bytes = bytes.saturating_add(payload.len() as u64);
    }
    (events, bytes)
}

type SubmissionResult = Result<(), StoreError>;

struct BatchCompletion {
    results: Vec<Result<WriteResult, StoreError>>,
    halt: Option<String>,
}

enum BatchOutcome {
    Complete(BatchCompletion),
    IdentityHalted(String),
    MixedCommitFailed(StoreError),
    Retry(String),
}

// The outer option indicates admission. The receiver is present only for an
// idle writer, where a caller of the disk-fold path can wait for its checkpoint.
#[cfg(test)]
fn enqueue_snapshot(
    inner: &Inner,
    session: SessionId,
    seq: u64,
    reducers_epoch: u64,
    payload: Vec<u8>,
) -> Option<Option<oneshot::Receiver<Result<WriteResult, StoreError>>>> {
    let budget = &inner.bulk_budget;
    let bytes = payload.len();
    let charge = bytes.clamp(1, budget.max_bytes as usize) as u32;
    let op_budget = Arc::clone(&budget.ops).try_acquire_owned().ok()?;
    let byte_budget = Arc::clone(&budget.bytes)
        .try_acquire_many_owned(charge)
        .ok()?;
    let mut st = inner.state();
    if st.raw_tx_active || st.raw_tx_waiters != 0 || st.degraded.is_some() {
        return None;
    }
    let (waiter, receiver) = if st.is_empty() {
        let (tx, rx) = oneshot::channel();
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    st.bulk.push_back(QueueEntry {
        op: Arc::new(QueuedOp {
            durable: Some(DurableWrite::Snapshot {
                session,
                seq,
                reducers_epoch,
                payload,
            }),
            events: Vec::new(),
            blobs: Vec::new(),
        }),
        waiter,
        cache_applied: false,
        submitted_at: Instant::now(),
        bytes,
        _op_budget: op_budget,
        byte_budget,
    });
    inner.wake.notify_one();
    Some(receiver)
}

fn submit_pending_snapshot(inner: &Arc<Inner>) {
    let budget = &inner.bulk_budget;
    loop {
        {
            let st = inner.state();
            if st.pending_snapshots.is_empty() && st.snapshot_ready.is_none() {
                return;
            }
        }
        let Ok(op_budget) = Arc::clone(&budget.ops).try_acquire_owned() else {
            return;
        };
        let (session, request, retry) = {
            let mut st = inner.state();
            if st.raw_tx_active || st.raw_tx_waiters != 0 || st.degraded.is_some() {
                return;
            }
            if let Some(op) = st.snapshot_ready.take() {
                let Some((session, _, _)) = st.snapshot_in_flight else {
                    unreachable!("retry owns the snapshot slot");
                };
                (session, None, Some(op))
            } else {
                if st.snapshot_in_flight.is_some() {
                    return;
                }
                let Some(&session) = st.pending_snapshots.keys().next() else {
                    return;
                };
                st.snapshot_in_flight = Some((session, 0, 0));
                (
                    session,
                    st.pending_snapshots.remove(&session).flatten(),
                    None,
                )
            }
        };
        if let Some((op, waiter)) = retry {
            let Some(DurableWrite::Snapshot {
                session,
                seq,
                reducers_epoch,
                payload,
            }) = &op.durable
            else {
                unreachable!("snapshot slot contains a snapshot");
            };
            let bytes = payload.len();
            let charge = bytes.clamp(1, budget.max_bytes as usize) as u32;
            let mut st = inner.state();
            if st.snapshot_in_flight != Some((*session, *seq, *reducers_epoch)) {
                continue;
            }
            let Ok(byte_budget) = Arc::clone(&budget.bytes).try_acquire_many_owned(charge) else {
                // Keep one encoded checkpoint while ordinary writes free capacity.
                st.snapshot_ready = Some((op, waiter));
                return;
            };
            st.bulk.push_back(QueueEntry {
                op,
                waiter,
                cache_applied: false,
                submitted_at: Instant::now(),
                bytes,
                _op_budget: op_budget,
                byte_budget,
            });
            return;
        }
        // Release op_budget while the background task renders and encodes the snapshot.
        drop(op_budget);
        let bg = Arc::clone(inner);
        tokio::spawn(async move {
            encode_snapshot_background(&bg, session, request).await;
        });
        return;
    }
}

async fn encode_snapshot_background(
    inner: &Inner,
    session: SessionId,
    request: Option<SnapshotRequest>,
) {
    let waiter = request.and_then(|request| request.waiter);
    let generation = inner.projections.reducers_epoch();
    let Some((mut base, epoch)) = inner
        .projections
        .periodic_snapshot(session)
        .filter(|(_, epoch)| *epoch == generation)
    else {
        inner.state().clear_snapshot((session, 0, 0));
        inner.queue_progress.notify_waiters();
        if let Some(waiter) = waiter {
            let _ = waiter.send(Ok(WriteResult::default()));
        }
        inner.wake.notify_one();
        return;
    };
    let seq = base.projection.last_seq;
    let superseded = {
        let mut st = inner.state();
        if st.snapshot_in_flight != Some((session, 0, 0)) {
            if let Some(waiter) = waiter {
                let _ = waiter.send(Ok(WriteResult::default()));
            }
            return;
        }
        st.snapshot_in_flight = Some((session, seq, epoch));
        if st.pending_snapshots.get(&session).is_some_and(|request| {
            request
                .as_ref()
                .is_none_or(|request| request.reducers_epoch == epoch && request.seq <= seq)
        }) {
            st.pending_snapshots.remove(&session).flatten()
        } else {
            None
        }
    };
    if let Some(waiter) = superseded.and_then(|request| request.waiter) {
        let _ = waiter.send(Ok(WriteResult::default()));
    }
    #[cfg(test)]
    inner.snapshot_encodes.fetch_add(1, Ordering::Relaxed);
    let view = match inner.projections.render_async(session, &mut base).await {
        Ok(view) => view,
        Err(error) => {
            tracing::debug!(%session, %error, "periodic snapshot not rendered");
            inner.state().clear_snapshot((session, seq, epoch));
            inner.queue_progress.notify_waiters();
            if let Some(waiter) = waiter {
                let _ = waiter.send(Err(error));
            }
            inner.wake.notify_one();
            return;
        }
    };
    let limit = inner.bulk_budget.max_bytes as usize;
    let sig = inner.projections.signature();
    let encoded =
        tokio::task::spawn_blocking(move || encode_snapshot_bounded(&view, &sig, limit)).await;
    let payload = match encoded {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error)) => {
            let oversized = is_snapshot_too_large(&error);
            if oversized {
                inner
                    .projections
                    .mark_oversized_snapshot(session, seq, epoch);
            } else {
                tracing::debug!(%session, %error, "periodic snapshot not encoded");
            }
            inner.state().clear_snapshot((session, seq, epoch));
            inner.queue_progress.notify_waiters();
            if let Some(waiter) = waiter {
                let _ = waiter.send(if oversized {
                    Ok(WriteResult::default())
                } else {
                    Err(error)
                });
            }
            inner.wake.notify_one();
            return;
        }
        Err(error) => {
            tracing::debug!(%session, %error, "periodic snapshot encoder task failed");
            inner.state().clear_snapshot((session, seq, epoch));
            inner.queue_progress.notify_waiters();
            if let Some(waiter) = waiter {
                let _ = waiter.send(Err(sqlite(sqlx::Error::WorkerCrashed)));
            }
            inner.wake.notify_one();
            return;
        }
    };
    let op = Arc::new(QueuedOp {
        durable: Some(DurableWrite::Snapshot {
            session,
            seq,
            reducers_epoch: epoch,
            payload,
        }),
        events: Vec::new(),
        blobs: Vec::new(),
    });
    let mut st = inner.state();
    if st.snapshot_in_flight == Some((session, seq, epoch)) {
        st.snapshot_ready = Some((op, waiter));
        drop(st);
        inner.wake.notify_one();
    } else if let Some(waiter) = waiter {
        drop(st);
        let _ = waiter.send(Ok(WriteResult::default()));
    }
}

fn finish_snapshot(st: &mut QueueState, op: &Arc<QueuedOp>, retry: bool) {
    let Some(DurableWrite::Snapshot {
        session,
        seq,
        reducers_epoch,
        ..
    }) = &op.durable
    else {
        return;
    };
    if st.snapshot_in_flight != Some((*session, *seq, *reducers_epoch)) {
        return;
    }
    if retry {
        st.snapshot_ready = Some((Arc::clone(op), None));
    } else {
        st.snapshot_in_flight = None;
    }
}

async fn run_writer_task(inner: &Arc<Inner>) {
    let mut backoff = RETRY_BASE;
    let mut ops = Vec::with_capacity(MAX_GROUP_OPS);
    let mut high_water = 0;
    let mut dynamic = false;
    let mut last_commit_at: Option<Instant> = None;
    loop {
        if ops.is_empty() {
            let notified = inner.wake.notified();
            submit_pending_snapshot(inner);
            let coalesce_wait = {
                let st = inner.state();
                if st.flush_halted.is_none()
                    && !st.raw_tx_active
                    && !st.publishing
                    && st.raw_tx_waiters == 0
                    && st.interactive.is_empty()
                    && !st.dynamic_active
                    && !st.bulk.is_empty()
                    && st.queue.len() + st.bulk.len() < 128
                    && last_commit_at.is_some_and(|t| t.elapsed() < Duration::from_millis(5))
                {
                    st.queue
                        .front()
                        .or_else(|| st.bulk.front())
                        .and_then(|oldest| {
                            Duration::from_micros(2_000).checked_sub(oldest.submitted_at.elapsed())
                        })
                        .filter(|rem| !rem.is_zero())
                } else {
                    None
                }
            };
            if let Some(wait) = coalesce_wait {
                tokio::select! {
                    biased;
                    _ = inner.urgent_wake.notified() => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
            {
                let mut st = inner.state();
                if st.flush_halted.is_none() && !st.raw_tx_active && !st.publishing {
                    let numbered = st.queue.len();
                    while st.queue.len() < MAX_GROUP_OPS
                        && !(st.raw_tx_waiters != 0 && st.raw_has_priority())
                    {
                        let Some(entry) = st.take_next() else { break };
                        st.queue.push_back(entry);
                    }

                    high_water = st.next_seq;
                    // A WAL-limited split leaves a dynamic group's suffix
                    // unnumbered at the head. It is numbered like new entries.
                    let numbered = if st.dynamic_active { 0 } else { numbered };
                    let has_guarded_events = st
                        .queue
                        .iter()
                        .skip(numbered)
                        .any(|entry| entry.op.durable.is_some() && !entry.op.events.is_empty());
                    dynamic = has_guarded_events;
                    st.dynamic_active = dynamic;
                    if !dynamic {
                        let mut next_seq = st.next_seq;
                        for entry in st.queue.iter_mut().skip(numbered) {
                            number_entry(&mut next_seq, entry);
                        }
                        st.next_seq = next_seq;
                    }
                    ops.extend(
                        st.queue
                            .iter()
                            .take(MAX_GROUP_OPS)
                            .map(|entry| Arc::clone(&entry.op)),
                    );
                }
            }
            if ops.is_empty() {
                notified.await;
                continue;
            }
        }

        let durable_ops = ops.iter().filter(|op| op.durable.is_some()).count();
        let mixed = durable_ops != 0;
        let executed = {
            let execute = async {
                match verify_file_identity(&inner.db_path, inner.db_identity) {
                    Ok(()) if mixed => {
                        execute_mixed_with_wal_limit(inner, &ops, dynamic.then_some(high_water))
                            .await
                    }
                    Ok(()) => execute_with_wal_limit(inner, &ops)
                        .await
                        .map(BatchOutcome::Complete),
                    Err(IdentityFault::Halted(reason)) => Ok(BatchOutcome::IdentityHalted(reason)),
                    Err(IdentityFault::Transient(reason)) => Ok(BatchOutcome::Retry(reason)),
                }
            };
            tokio::pin!(execute);
            tokio::select! {
                biased;
                result = &mut execute => result,
                _ = tokio::time::sleep(inner.write_timeout) => {
                    let reason = format!("write exceeded {:?} synchronous commit limit", inner.write_timeout);
                    degrade_locked(inner, &mut inner.state(), &reason);
                    acknowledge_degraded(inner);
                    // A late commit can still succeed. Keep polling the same transaction.
                    execute.await
                }
            }
        };

        {
            let mut st = inner.state();
            st.metrics.writer_groups += 1;
            st.metrics.durable_ops += durable_ops as u64;
        }
        let reason = match executed {
            Ok(BatchOutcome::Complete(completion)) => {
                publish_batch(inner, &mut ops, completion).await;
                last_commit_at = Some(Instant::now());
                if !inner.wal.needs_truncate() {
                    inner
                        .projections
                        .kick_spill(&inner.writer_pool, inner.write_timeout);
                }
                backoff = RETRY_BASE;
                continue;
            }
            Ok(BatchOutcome::IdentityHalted(reason)) => {
                let mut st = inner.state();
                if mixed {
                    retain_ordinary_for_retry(
                        &mut st,
                        &mut ops,
                        StoreError::StoreDegraded {
                            reason: reason.clone(),
                        },
                    );
                }
                halt_identity_locked(inner, &mut st, &reason);
                drop(st);
                acknowledge_degraded(inner);
                ops.clear();
                continue;
            }
            Ok(BatchOutcome::MixedCommitFailed(error)) if dynamic => {
                // The outcome of COMMIT is ambiguous. A guarded op may have
                // consumed sequences and changed claim state on disk.
                halt_ambiguous_mixed_batch(inner, &mut ops, error);
                continue;
            }
            Ok(BatchOutcome::MixedCommitFailed(error)) => {
                let reason = error.to_string();
                retain_ordinary_for_retry(&mut inner.state(), &mut ops, error);
                reason
            }
            Ok(BatchOutcome::Retry(reason)) => {
                if mixed {
                    retain_ordinary_for_retry(
                        &mut inner.state(),
                        &mut ops,
                        StoreError::StoreDegraded {
                            reason: reason.clone(),
                        },
                    );
                }
                reason
            }
            Err(error) if mixed => {
                let reason = error.to_string();
                if is_event_log_pk_conflict(&error) {
                    halt_ambiguous_mixed_batch(inner, &mut ops, error);
                    continue;
                }
                retain_ordinary_for_retry(&mut inner.state(), &mut ops, error);
                reason
            }
            Err(error) if error.is_storage_fault() => error.to_string(),
            Err(error) => {
                // A failure of the transaction itself has no isolated submission
                // to reject. Preserve the outstanding prefix for reporting.
                halt_flusher_locked(inner, &mut inner.state(), &error.to_string());
                acknowledge_degraded(inner);
                ops.clear();
                continue;
            }
        };
        // Entries never leave the numbered prefix during an attempt. Keep the
        // same group ahead of both lanes throughout backoff and recovery.
        degrade_locked(inner, &mut inner.state(), &reason);
        acknowledge_degraded(inner);
        tokio::time::sleep(backoff).await;
        let mut st = inner.state();
        if st.flush_halted.is_some() {
            ops.clear();
        } else if st.is_empty() {
            st.acknowledge_in_ram = false;
            st.degraded = None;
        }
        backoff = (backoff * 2).min(RETRY_MAX);
    }
}

fn retain_ordinary_for_retry(st: &mut QueueState, ops: &mut Vec<Arc<QueuedOp>>, error: StoreError) {
    let count = ops.len();
    ops.clear();
    let mut retained = VecDeque::new();
    for _ in 0..count {
        let Some(mut entry) = st.queue.pop_front() else {
            unreachable!("active group owns the numbered prefix");
        };
        if entry.op.durable.is_some() {
            finish_snapshot(st, &entry.op, error.is_storage_fault());
            if let Some(tx) = entry.waiter.take() {
                let _ = tx.send(Err(error.clone()));
            }
        } else {
            if st.dynamic_active {
                number_entry(&mut st.next_seq, &mut entry);
            }
            retained.push_back(entry);
        }
    }
    retained.append(&mut st.queue);
    st.queue = retained;
    st.dynamic_active = false;
}

fn halt_ambiguous_mixed_batch(inner: &Inner, ops: &mut Vec<Arc<QueuedOp>>, error: StoreError) {
    let mut st = inner.state();
    let reason = error.to_string();
    // Leave already acknowledged ordinary entries available for replay and
    // reject unacknowledged entries without assigning speculative sequences.
    st.publishing = true;
    halt_flusher_locked(inner, &mut st, &reason);
    st.queue.retain_mut(|entry| {
        if let Some(tx) = entry.waiter.take() {
            let _ = tx.send(Err(error.clone()));
        }
        entry.cache_applied
    });
    while let Some(entry) = st.take_next() {
        if let Some(tx) = entry.waiter {
            let _ = tx.send(Err(StoreError::StoreDegraded {
                reason: reason.clone(),
            }));
        }
    }
    st.publishing = false;
    st.dynamic_active = false;
    ops.clear();
}

async fn publish_batch(
    inner: &Arc<Inner>,
    ops: &mut Vec<Arc<QueuedOp>>,
    mut completion: BatchCompletion,
) {
    let split = completion.results.len() < ops.len();
    let publication = inner.cache_publish.lock().await;
    let registry = inner.projections.stateful();
    let mut core = BTreeMap::<_, Vec<_>>::new();
    for (op, result) in ops.iter().zip(&completion.results) {
        if let Ok(result) = result {
            for (session, envelope) in committed_envelopes(op, result) {
                core.entry(session).or_default().push(envelope);
            }
        }
    }
    let mut deferred = HashMap::new();
    let mut jobs = Vec::new();
    {
        let mut st = inner.state();
        st.publishing = true;
        if completion.results.iter().any(Result::is_ok) {
            st.acknowledge_in_ram = false;
        }
        core.retain(|&session, events| {
            let seq = events[events.len() - 1].seq.0;
            st.next_seq = st.next_seq.max(seq);
            inner.fence_session(session);
            st.publishing_sessions.insert(session);
            // Route with the session's pinned registry so its reducers run in
            // a job, not synchronously under the publication lock.
            let session_registry = inner.projections.registry_for(session);
            if st.reducer_tails.contains_key(&session)
                || events
                    .iter()
                    .any(|event| session_registry.route(event).is_some())
            {
                let (done, published) = oneshot::channel();
                let published = published.shared();
                let previous = st
                    .reducer_tails
                    .insert(session, (seq, published.clone()))
                    .map(|(_, predecessor)| predecessor);
                deferred.insert(session, published);
                jobs.push((session, seq, std::mem::take(events), previous, done));
                false
            } else {
                true
            }
        });
    }
    let mut due = Vec::new();
    inner
        .projections
        .apply_core_sessions_in_place(&core, &registry, &mut due);
    let core_sessions: Vec<_> = core.into_keys().collect();
    let jobs: Vec<_> = jobs
        .into_iter()
        .map(|(session, seq, events, previous, done)| {
            let events = events.into_iter().cloned().collect::<Vec<_>>();
            (session, seq, events, previous, done)
        })
        .collect();
    for (op, result) in ops.iter().zip(&completion.results) {
        if let Ok(result) = result
            && result.snapshot_written
            && let Some(DurableWrite::Snapshot {
                session,
                seq,
                reducers_epoch,
                ..
            }) = &op.durable
        {
            inner
                .projections
                .mark_persisted(*session, *seq, *reducers_epoch);
        }
    }
    // Return ownership to the queue before moving envelopes to the waiters.
    ops.clear();

    let mut ready_to_ack: Vec<(QueueEntry, Result<WriteResult, StoreError>)> =
        Vec::with_capacity(completion.results.len());
    let acknowledge_in_ram = {
        let mut st = inner.state();
        st.schedule_snapshots(due, inner.bulk_budget.max_ops);
        let mut retained = Vec::new();
        let mut removed_acknowledged = false;
        for result in completion.results {
            let Some(entry) = st.queue.pop_front() else {
                unreachable!("only the writer removes the active group");
            };
            finish_snapshot(
                &mut st,
                &entry.op,
                result.as_ref().is_err_and(StoreError::is_storage_fault),
            );
            match result {
                Ok(result) => {
                    removed_acknowledged |= entry.cache_applied;
                    ready_to_ack.push((entry, Ok(result)));
                }
                Err(error) if entry.cache_applied => {
                    completion.halt.get_or_insert_with(|| error.to_string());
                    retained.push(entry);
                }
                Err(error) => {
                    ready_to_ack.push((entry, Err(error)));
                }
            }
        }
        for entry in retained.into_iter().rev() {
            st.queue.push_front(entry);
        }
        if removed_acknowledged {
            st.refresh_acknowledged_tail();
        }
        st.dynamic_active &= split;
        if let Some(reason) = completion.halt.or_else(|| st.flush_halted.clone()) {
            halt_flusher_locked(inner, &mut st, &reason);
        } else if st.is_empty() && st.flush_halted.is_none() {
            st.acknowledge_in_ram = false;
            st.degraded = None;
        } else if !st.acknowledge_in_ram && st.queue.is_empty() {
            st.degraded = None;
        }
        if st.is_empty() {
            st.interactive_streak = 0;
        }
        st.acknowledge_in_ram
    };
    // Perform session_index, placements, and waiter wakeups completely outside `inner.state()`.
    if inner.session_index.is_enabled() {
        inner.session_index.record_events(
            ready_to_ack
                .iter()
                .filter_map(|(entry, result)| {
                    (!entry.cache_applied)
                        .then_some(result.as_ref().ok())
                        .flatten()
                        .map(|wr| committed_envelopes(&entry.op, wr))
                })
                .flatten(),
        );
    }
    for (entry, result) in &ready_to_ack {
        if !entry.cache_applied
            && let Ok(result) = result
        {
            for (_, envelope) in committed_envelopes(&entry.op, result) {
                inner.placements.event(envelope);
            }
        }
    }
    {
        let mut st = inner.state();
        for session in core_sessions {
            st.publishing_sessions.remove(&session);
            inner.fence_session(session);
        }
        st.publishing = false;
    }
    for (mut entry, result) in ready_to_ack {
        match result {
            Ok(result) => {
                let mut sessions = HashSet::new();
                let dependencies: Vec<_> = if deferred.is_empty() {
                    Vec::new()
                } else {
                    entry
                        .op
                        .events
                        .iter()
                        .filter_map(|(session, _, _)| {
                            deferred
                                .get(session)
                                .filter(|_| sessions.insert(*session))
                                .cloned()
                        })
                        .collect()
                };
                if dependencies.is_empty() {
                    entry.acknowledge(true, result);
                } else {
                    // Keep the admission permits until the cached fold is done.
                    let inner = Arc::clone(inner);
                    tokio::spawn(async move {
                        futures::future::join_all(dependencies).await;
                        entry.acknowledge(true, result);
                        drop(entry);
                        inner.wake.notify_one();
                    });
                }
            }
            Err(error) => {
                if let Some(tx) = entry.waiter.take() {
                    let _ = tx.send(Err(error));
                }
            }
        }
    }
    drop(publication);
    for (session, seq, events, previous, done) in jobs {
        let inner = Arc::clone(inner);
        let registry = Arc::clone(&registry);
        tokio::spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let slot = inner.reducer_slots.acquire().await;
            let events: Vec<_> = events.iter().collect();
            // The barrier and dependent acknowledgements wait for this job; a
            // timed-out fold leaves the session uncached, so reads refold it.
            let due = tokio::time::timeout(
                inner.write_timeout,
                inner
                    .projections
                    .apply_session_envelopes_async(session, &events, true, &registry),
            )
            .await
            .unwrap_or_else(|_| {
                tracing::warn!(%session, "cached reducer batch timed out");
                false
            });
            drop(slot);
            let acknowledge_in_ram = {
                let mut st = inner.state();
                if due {
                    st.schedule_snapshots([session], inner.bulk_budget.max_ops);
                }
                if st
                    .reducer_tails
                    .get(&session)
                    .is_some_and(|(tail, _)| *tail == seq)
                {
                    st.reducer_tails.remove(&session);
                    st.publishing_sessions.remove(&session);
                    inner.fence_session(session);
                }
                st.acknowledge_in_ram && st.reducer_tails.is_empty()
            };
            let _ = done.send(());
            inner.queue_progress.notify_waiters();
            inner.wake.notify_one();
            if acknowledge_in_ram {
                acknowledge_degraded(&inner);
            }
            if !inner.wal.needs_truncate() {
                inner
                    .projections
                    .kick_spill(&inner.writer_pool, inner.write_timeout);
            }
        });
    }
    if acknowledge_in_ram {
        acknowledge_degraded(inner);
    }
    inner.queue_progress.notify_waiters();
}

fn committed_envelopes<'a>(
    op: &'a QueuedOp,
    result: &'a WriteResult,
) -> impl Iterator<Item = (SessionId, &'a Envelope)> {
    op.events
        .iter()
        .enumerate()
        .map(|(i, (session, env, _))| (*session, result.envelopes.get(i).unwrap_or(env)))
}

fn is_event_log_pk_conflict(error: &StoreError) -> bool {
    let StoreError::Sqlite(sqlx_err) = error else {
        return false;
    };
    let Some(sqlx::Error::Database(db)) = sqlx_err.source.downcast_ref::<sqlx::Error>() else {
        return false;
    };
    db.message().contains("event_log.seq")
        && db
            .code()
            .and_then(|c| c.parse::<u32>().ok())
            .is_some_and(|c| c & 0xff == 19)
}

enum Landing {
    Absent,
    Matching,
    Conflict(u64),
}

async fn verify_events_already_landed(
    tx: &mut Transaction<'_, Sqlite>,
    op: &QueuedOp,
) -> Result<Landing, StoreError> {
    let mut first_match = None;
    let mut missing = false;
    for (session, envelope, payload) in &op.events {
        let seq = i64::try_from(envelope.seq.0)
            .map_err(|_| sqlite(sqlx::Error::Protocol("sequence exceeds i64 range".into())))?;
        let row: Option<(Vec<u8>, String, i64)> =
            sqlx::query_as("SELECT session_id, payload, ts FROM event_log WHERE seq = ?")
                .bind(seq)
                .fetch_optional(&mut **tx)
                .await
                .map_err(sqlite)?;
        match row {
            Some((disk_session, disk_payload, disk_ts))
                if disk_session == session.storage_key()
                    && disk_payload == *payload
                    && disk_ts == envelope.ts_millis =>
            {
                first_match.get_or_insert(envelope.seq.0);
            }
            Some(_) => return Ok(Landing::Conflict(envelope.seq.0)),
            None => missing = true,
        }
    }
    Ok(match first_match {
        Some(seq) if missing => Landing::Conflict(seq),
        Some(_) => Landing::Matching,
        // Blob-only submissions are replayable via INSERT OR IGNORE.
        None => Landing::Absent,
    })
}

enum BatchAttempt {
    Written(Vec<SubmissionResult>),
    Rejected(StoreError),
    Isolate,
    Aborted { index: usize, error: StoreError },
    Verify,
    Conflict { prefix: usize, seq: u64 },
}

async fn execute_with_wal_limit(
    inner: &Inner,
    ops: &[Arc<QueuedOp>],
) -> Result<BatchCompletion, StoreError> {
    let mut count = ops.len();
    let mut force = false;
    loop {
        match execute_batch_on_disk(inner, &ops[..count], force).await {
            // A single submission that can't fit in an empty WAL is rejected
            // atomically. Smaller prefixes preserve the order of the queue.
            Err(error) if wal::hit_ceiling(&error) => {
                if force {
                    if count == 1 {
                        return Ok(BatchCompletion {
                            results: vec![Err(StoreError::WalPayloadTooLarge {
                                ceiling: inner.wal.ceiling(),
                            })],
                            halt: None,
                        });
                    }
                    count /= 2;
                }
                force = true;
            }
            result => return result,
        }
    }
}

async fn execute_mixed_with_wal_limit(
    inner: &Inner,
    ops: &[Arc<QueuedOp>],
    high_water: Option<u64>,
) -> Result<BatchOutcome, StoreError> {
    let mut count = ops.len();
    let mut force = false;
    loop {
        match execute_mixed_batch(inner, &ops[..count], high_water, force).await {
            Err(error) if wal::hit_ceiling(&error) => {
                if force {
                    if count == 1 {
                        return Ok(BatchOutcome::Complete(BatchCompletion {
                            results: vec![Err(StoreError::WalPayloadTooLarge {
                                ceiling: inner.wal.ceiling(),
                            })],
                            halt: None,
                        }));
                    }
                    count /= 2;
                }
                force = true;
            }
            result => return result,
        }
    }
}

async fn execute_mixed_batch(
    inner: &Inner,
    ops: &[Arc<QueuedOp>],
    high_water: Option<u64>,
    force: bool,
) -> Result<BatchOutcome, StoreError> {
    let mut snapshots = HashMap::new();
    for (index, op) in ops.iter().enumerate() {
        if let Some(DurableWrite::Snapshot { session, seq, .. }) = &op.durable {
            let latest = snapshots.entry(*session).or_insert((*seq, index));
            *latest = (*latest).max((*seq, index));
        }
    }

    let mut aborted = HashMap::new();
    let mut allow_fast_fence = ops.iter().all(|op| match &op.durable {
        None => true,
        Some(DurableWrite::Guarded(g)) => g.is_unconditional() || g.fence_only(),
        Some(_) => false,
    });
    'retry: loop {
        let mut conn = inner.writer_pool.acquire().await.map_err(sqlite)?;
        inner.wal.prepare_write(force).await?;
        #[cfg(test)]
        let writer_start = Instant::now();
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.map_err(sqlite)?;
        let acquired = Instant::now();
        let mut work = WriteQueueMetrics::default();

        let mut results = Vec::new();
        if allow_fast_fence && aborted.is_empty() {
            match try_fast_fenced_mixed_batch(
                &mut tx,
                ops,
                high_water,
                &inner.pending_resume_nonempty,
                &mut work,
            )
            .await?
            {
                FastFencedOutcome::Written(fast_results) => {
                    results = fast_results;
                }
                FastFencedOutcome::Fallback => {
                    allow_fast_fence = false;
                }
                FastFencedOutcome::AutocommitAborted => {
                    allow_fast_fence = false;
                    drop(tx);
                    conn.close_on_drop();
                    continue 'retry;
                }
            }
        }
        if results.is_empty() {
            results.reserve(ops.len());
            let mut next_seq = high_water.unwrap_or_default();
            let mut failures = FailedSessions::default();
            for (index, op) in ops.iter().enumerate() {
                let kind = op.durable.as_ref();
                if let Some(error) = aborted
                    .get(&index)
                    .cloned()
                    .or_else(|| failures.dependency_error(op))
                {
                    if kind.is_none() {
                        failures.record(op);
                    }
                    results.push(Err(error));
                    continue;
                }
                if let Some(DurableWrite::Snapshot { session, .. }) = kind
                    && snapshots[session].1 != index
                {
                    results.push(Ok(WriteResult::default()));
                    continue;
                }
                let started = Instant::now();
                sqlx::query("SAVEPOINT append_op")
                    .execute(&mut *tx)
                    .await
                    .map_err(sqlite)?;
                let mut event_time = Duration::ZERO;
                let mut blob_time = Duration::ZERO;
                let result = match kind {
                    Some(kind) => {
                        write_durable_submission(
                            &mut tx,
                            op,
                            kind,
                            next_seq,
                            &inner.pending_resume_nonempty,
                            &mut event_time,
                            &mut blob_time,
                        )
                        .await
                    }
                    None if high_water.is_some() => {
                        async {
                            insert_blobs(&mut tx, &op.blobs).await?;
                            let envelopes = write_numbered_events(
                                &mut tx,
                                op,
                                next_seq,
                                &inner.pending_resume_nonempty,
                            )
                            .await?;
                            Ok(WriteResult {
                                envelopes,
                                ..WriteResult::default()
                            })
                        }
                        .await
                    }
                    None => write_submission(&mut tx, op, false, &inner.pending_resume_nonempty)
                        .await
                        .map(|()| WriteResult::default()),
                };
                match &result {
                    Ok(result) => {
                        sqlx::query("RELEASE SAVEPOINT append_op")
                            .execute(&mut *tx)
                            .await
                            .map_err(sqlite)?;
                        if let Some(env) = result.envelopes.last() {
                            next_seq = env.seq.0;
                        }
                    }
                    Err(error)
                        if error.is_storage_fault()
                            || is_event_log_pk_conflict(error)
                            || wal::hit_ceiling(error) =>
                    {
                        return Err(error.clone());
                    }
                    Err(error) => {
                        if let Err(rollback) = sqlx::query("ROLLBACK TO SAVEPOINT append_op")
                            .execute(&mut *tx)
                            .await
                        {
                            if sqlite_autocommit(&mut tx).await? {
                                aborted.insert(index, error.clone());
                                drop(tx);
                                conn.close_on_drop();
                                continue 'retry;
                            }
                            return Err(sqlite(rollback));
                        }
                        sqlx::query("RELEASE SAVEPOINT append_op")
                            .execute(&mut *tx)
                            .await
                            .map_err(sqlite)?;
                    }
                }
                let elapsed = started.elapsed();
                if kind.is_some() {
                    work.auxiliary_time += elapsed - event_time;
                }
                match kind {
                    Some(DurableWrite::Guarded(guards)) => {
                        work.guarded_time += elapsed;
                        work.guarded_blob_time += blob_time;
                        let guard_time = elapsed - event_time - blob_time;
                        if guards.fence_only() {
                            work.fence_time += guard_time;
                        } else {
                            work.batch_guard_time += guard_time;
                        }
                    }
                    Some(DurableWrite::Mutation(MutationKind::BundleClaim, _)) => {
                        work.bundle_claim_time += elapsed
                    }
                    Some(DurableWrite::Mutation(MutationKind::BundleState, _)) => {
                        work.bundle_state_time += elapsed
                    }
                    Some(DurableWrite::Mutation(MutationKind::Other, _)) => {}
                    Some(DurableWrite::Snapshot { .. }) => {
                        work.snapshot_time += elapsed;
                        work.snapshot_upserts += 1;
                    }
                    None if result.is_err() => failures.record(op),
                    None => {}
                }
                results.push(result);
            }
        }

        for (index, op) in ops.iter().enumerate() {
            if let Some(DurableWrite::Snapshot { session, .. }) = &op.durable
                && snapshots[session].1 != index
                && let Err(error) = &results[snapshots[session].1]
            {
                results[index] = Err(error.clone());
            }
        }
        let mut activity: HashMap<SessionId, i64> = HashMap::new();
        for (op, result) in ops.iter().zip(&results) {
            if let Ok(result) = result {
                for (session, env) in committed_envelopes(op, result) {
                    if inner.session_index.has_project(session)
                        || matches!(
                            env.event,
                            Event::SessionCreated {
                                project: Some(_),
                                ..
                            }
                        )
                    {
                        activity
                            .entry(session)
                            .and_modify(|ts| *ts = (*ts).max(env.ts_millis))
                            .or_insert(env.ts_millis);
                    }
                }
            }
        }
        if !activity.is_empty() {
            crate::store::materialize::update_session_activity_batch(&mut tx, &activity).await?;
        }
        #[cfg(test)]
        let commit_start = Instant::now();
        if let Err(error) = tx.commit().await {
            conn.close_on_drop();
            let error: StoreError = sqlite(error);
            if wal::hit_ceiling(&error) {
                return Err(error);
            }
            return Ok(BatchOutcome::MixedCommitFailed(error));
        }
        #[cfg(test)]
        test_metrics::record_commit(writer_start, commit_start);
        let mut st = inner.state();
        st.metrics.writer_time += acquired.elapsed();
        st.metrics.auxiliary_time += work.auxiliary_time;
        st.metrics.guarded_time += work.guarded_time;
        st.metrics.fence_time += work.fence_time;
        st.metrics.batch_guard_time += work.batch_guard_time;
        st.metrics.guarded_blob_time += work.guarded_blob_time;
        st.metrics.bundle_state_time += work.bundle_state_time;
        st.metrics.bundle_claim_time += work.bundle_claim_time;
        st.metrics.snapshot_time += work.snapshot_time;
        st.metrics.snapshot_upserts += work.snapshot_upserts;
        return Ok(BatchOutcome::Complete(BatchCompletion {
            results,
            halt: None,
        }));
    }
}

type MixedResults = Vec<Result<WriteResult, StoreError>>;

enum FastFencedOutcome {
    Written(MixedResults),
    Fallback,
    AutocommitAborted,
}

async fn try_fast_fenced_mixed_batch(
    tx: &mut Transaction<'_, Sqlite>,
    ops: &[Arc<QueuedOp>],
    high_water: Option<u64>,
    pending_resume_nonempty: &AtomicBool,
    work: &mut WriteQueueMetrics,
) -> Result<FastFencedOutcome, StoreError> {
    let mut unique_claims: Vec<&BundleClaim> = Vec::new();
    for op in ops {
        if let Some(DurableWrite::Guarded(guards)) = &op.durable
            && let Some(claim) = guards.fence_only_claim()
            && !unique_claims.iter().any(|c| {
                c.bundle == claim.bundle
                    && c.claim_key == claim.claim_key
                    && c.owner == claim.owner
                    && c.epoch == claim.epoch
            })
        {
            unique_claims.push(claim);
        }
    }

    let started = Instant::now();
    let now = now_millis();
    for claim in &unique_claims {
        match crate::store::claim_sql::fence_bundle_claim_on(&mut *tx, claim, now).await {
            Ok(()) => {}
            Err(err) if err.is_storage_fault() || wal::hit_ceiling(&err) => return Err(err),
            Err(_) => return Ok(FastFencedOutcome::Fallback),
        }
    }
    let fence_elapsed = started.elapsed();

    sqlx::query("SAVEPOINT fast_fenced")
        .execute(&mut **tx)
        .await
        .map_err(sqlite)?;
    let mut blob_time = Duration::ZERO;
    let write_res = write_fast_fenced_ops(
        tx,
        ops,
        high_water,
        now,
        pending_resume_nonempty,
        &mut blob_time,
    )
    .await;
    match write_res {
        Ok(results) => {
            sqlx::query("RELEASE SAVEPOINT fast_fenced")
                .execute(&mut **tx)
                .await
                .map_err(sqlite)?;
            let total_elapsed = started.elapsed();
            work.fence_time += fence_elapsed;
            work.guarded_blob_time += blob_time;
            work.auxiliary_time += fence_elapsed + blob_time;
            work.guarded_time += total_elapsed;
            Ok(FastFencedOutcome::Written(results))
        }
        Err(error)
            if error.is_storage_fault()
                || is_event_log_pk_conflict(&error)
                || wal::hit_ceiling(&error) =>
        {
            Err(error)
        }
        Err(_) => {
            if let Err(rollback) = sqlx::query("ROLLBACK TO SAVEPOINT fast_fenced")
                .execute(&mut **tx)
                .await
            {
                if sqlite_autocommit(tx).await? {
                    return Ok(FastFencedOutcome::AutocommitAborted);
                }
                return Err(sqlite(rollback));
            }
            sqlx::query("RELEASE SAVEPOINT fast_fenced")
                .execute(&mut **tx)
                .await
                .map_err(sqlite)?;
            Ok(FastFencedOutcome::Fallback)
        }
    }
}

async fn write_fast_fenced_ops(
    tx: &mut Transaction<'_, Sqlite>,
    ops: &[Arc<QueuedOp>],
    high_water: Option<u64>,
    now: i64,
    pending_resume_nonempty: &AtomicBool,
    blob_time: &mut Duration,
) -> Result<MixedResults, StoreError> {
    let mut results = Vec::with_capacity(ops.len());
    let mut next_seq = high_water.unwrap_or_default();
    let mut slice = ops;
    while let Some((first, rest)) = slice.split_first() {
        let ready = slice.iter().take_while(|op| is_append_only_op(op)).count();
        if ready == 0 {
            if !first.blobs.is_empty() {
                let bstart = Instant::now();
                let res = insert_blobs(tx, &first.blobs).await;
                *blob_time += bstart.elapsed();
                res?;
            }
            let wr = if first.durable.is_some() || high_water.is_some() {
                let envelopes =
                    write_numbered_events(tx, first, next_seq, pending_resume_nonempty).await?;
                if let Some(last) = envelopes.last() {
                    next_seq = last.seq.0;
                }
                fenced_result(first, envelopes)
            } else {
                for (session, envelope, payload) in &first.events {
                    crate::store::insert_event_in_tx_opts(
                        tx,
                        *session,
                        &envelope.event,
                        Some((envelope.seq.0, envelope.ts_millis, payload)),
                        false,
                        Some(pending_resume_nonempty),
                    )
                    .await?;
                    next_seq = next_seq.max(envelope.seq.0);
                }
                WriteResult::default()
            };
            results.push(Ok(wr));
            slice = rest;
            continue;
        }
        let (run_ops, rest) = slice.split_at(ready);
        slice = rest;
        let mut envelopes = Vec::new();
        append_run(tx, run_ops, |op, i, env| {
            let (assigned, ts) = event_number(&mut next_seq, env, || now);
            if op.durable.is_some() || high_water.is_some() {
                if i == 0 {
                    envelopes = Vec::with_capacity(op.events.len());
                }
                envelopes.push(Envelope {
                    seq: EventSeq(assigned),
                    ts_millis: ts,
                    event: env.event.clone(),
                });
            }
            if i + 1 == op.events.len() {
                results.push(Ok(fenced_result(op, std::mem::take(&mut envelopes))));
            }
            (assigned, ts)
        })
        .await?;
    }
    Ok(results)
}

async fn write_durable_submission(
    tx: &mut Transaction<'_, Sqlite>,
    op: &QueuedOp,
    kind: &DurableWrite,
    seq: u64,
    pending_resume_nonempty: &AtomicBool,
    event_time: &mut Duration,
    blob_time: &mut Duration,
) -> Result<WriteResult, StoreError> {
    match kind {
        DurableWrite::Guarded(guards) => {
            let now = now_millis();
            let acquired = guards.check_and_acquire(tx, now).await?;
            if !op.blobs.is_empty() {
                let started = Instant::now();
                let result = insert_blobs(tx, &op.blobs).await;
                *blob_time = started.elapsed();
                result?;
            }
            let started = Instant::now();
            let envelopes = write_numbered_events(tx, op, seq, pending_resume_nonempty).await;
            *event_time = started.elapsed();
            let envelopes = envelopes?;
            guards.release(tx, now).await?;
            Ok(WriteResult {
                envelopes,
                value: Some(Box::new(acquired)),
                ..WriteResult::default()
            })
        }
        DurableWrite::Mutation(_, mutation) => {
            let value = mutation.execute(tx).await?;
            Ok(WriteResult {
                value: Some(value),
                ..WriteResult::default()
            })
        }
        DurableWrite::Snapshot {
            session,
            seq,
            payload,
            ..
        } => {
            let snapshot_written =
                crate::store::projection_cache::persist_snapshot(tx, *session, *seq, payload)
                    .await?;
            Ok(WriteResult {
                snapshot_written,
                ..WriteResult::default()
            })
        }
    }
}

fn event_number(seq: &mut u64, env: &Envelope, now: impl FnOnce() -> i64) -> (u64, i64) {
    if env.seq.0 == 0 {
        *seq += 1;
        (*seq, now())
    } else {
        *seq = (*seq).max(env.seq.0);
        (env.seq.0, env.ts_millis)
    }
}

async fn write_numbered_events(
    tx: &mut Transaction<'_, Sqlite>,
    op: &QueuedOp,
    mut seq: u64,
    pending_resume_nonempty: &AtomicBool,
) -> Result<Vec<Envelope>, StoreError> {
    let mut envelopes = Vec::with_capacity(op.events.len());
    for (session, env, payload) in &op.events {
        let (assigned, ts) = event_number(&mut seq, env, now_millis);
        let (seq, ts_millis) = crate::store::insert_event_in_tx_opts(
            tx,
            *session,
            &env.event,
            Some((assigned, ts, payload)),
            false,
            Some(pending_resume_nonempty),
        )
        .await?;
        envelopes.push(Envelope {
            seq,
            ts_millis,
            event: env.event.clone(),
        });
    }
    Ok(envelopes)
}

async fn execute_batch_on_disk(
    inner: &Inner,
    ops: &[Arc<QueuedOp>],
    force: bool,
) -> Result<BatchCompletion, StoreError> {
    let pool = &inner.writer_pool;
    let wal = &inner.wal;
    let mut conn = pool.acquire().await.map_err(sqlite)?;
    wal.prepare_write(force).await?;
    let mut verify = false;
    let mut optimistic = ops.len() > 1 || ops.first().is_some_and(|op| op.events.len() > 1);
    let mut aborted = HashMap::new();
    loop {
        #[cfg(test)]
        let writer_start = Instant::now();
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.map_err(sqlite)?;
        let acquired = Instant::now();

        let attempt = if optimistic {
            match write_optimistic_batch(&mut tx, ops, &inner.pending_resume_nonempty).await {
                Ok(()) => Ok(BatchAttempt::Written(
                    (0..ops.len()).map(|_| Ok(())).collect(),
                )),
                Err(error) if is_event_log_pk_conflict(&error) => Ok(BatchAttempt::Verify),
                Err(error) if error.is_storage_fault() => Err(error),
                Err(_) => Ok(BatchAttempt::Isolate),
            }
        } else {
            write_batch(
                &mut tx,
                ops,
                verify,
                &aborted,
                &inner.pending_resume_nonempty,
            )
            .await
        };
        if let Ok(BatchAttempt::Written(results)) = attempt {
            let mut activity: HashMap<SessionId, i64> = HashMap::new();
            for (op, result) in ops.iter().zip(&results) {
                if result.is_ok() {
                    for (session, env, _) in &op.events {
                        if inner.session_index.has_project(*session)
                            || matches!(
                                env.event,
                                Event::SessionCreated {
                                    project: Some(_),
                                    ..
                                }
                            )
                        {
                            activity
                                .entry(*session)
                                .and_modify(|ts| *ts = (*ts).max(env.ts_millis))
                                .or_insert(env.ts_millis);
                        }
                    }
                }
            }
            if !activity.is_empty() {
                crate::store::materialize::update_session_activity_batch(&mut tx, &activity)
                    .await?;
            }
            #[cfg(test)]
            let commit_start = Instant::now();
            if let Err(error) = tx.commit().await {
                conn.close_on_drop();
                return Err(sqlite(error));
            }
            #[cfg(test)]
            test_metrics::record_commit(writer_start, commit_start);
            inner.state().metrics.writer_time += acquired.elapsed();
            return Ok(BatchCompletion {
                results: results
                    .into_iter()
                    .map(|result| result.map(|()| WriteResult::default()))
                    .collect(),
                halt: None,
            });
        }
        let mut rollback = tx.rollback().await;
        let retire = rollback.is_err();
        if retire {
            // SQLite may have ended the transaction before SQLx could roll it
            // back. Its transaction depth is then stale.
            conn.close_on_drop();
            if attempt.is_ok() && sqlite_autocommit(&mut conn).await? {
                rollback = Ok(());
            }
        }
        match attempt? {
            BatchAttempt::Rejected(error) => {
                rollback.map_err(sqlite)?;
                return Ok(BatchCompletion {
                    results: vec![Err(error)],
                    halt: None,
                });
            }
            BatchAttempt::Isolate => {
                rollback.map_err(sqlite)?;
                optimistic = false;
            }
            BatchAttempt::Aborted { index, error } => {
                rollback.map_err(sqlite)?;
                aborted.insert(index, error);
            }
            BatchAttempt::Verify => {
                rollback.map_err(sqlite)?;
                optimistic = false;
                verify = true;
            }
            BatchAttempt::Conflict { prefix, seq } => {
                return Ok(BatchCompletion {
                    results: (0..prefix).map(|_| Ok(WriteResult::default())).collect(),
                    halt: Some(format!("foreign writer conflict on event_log.seq {seq}")),
                });
            }
            BatchAttempt::Written(_) => unreachable!(),
        }
        if retire {
            drop(conn);
            conn = pool.acquire().await.map_err(sqlite)?;
        }
    }
}

async fn sqlite_autocommit(conn: &mut sqlx::SqliteConnection) -> Result<bool, StoreError> {
    let mut handle = conn.lock_handle().await.map_err(sqlite)?;
    // The locked handle grants exclusive access to the live connection.
    Ok(unsafe { libsqlite3_sys::sqlite3_get_autocommit(handle.as_raw_handle().as_ptr()) != 0 })
}

#[derive(Default)]
struct FailedSessions {
    sessions: HashSet<SessionId>,
    created: HashSet<SessionId>,
}

impl FailedSessions {
    fn dependency_error(&self, op: &QueuedOp) -> Option<StoreError> {
        op.blobs
            .iter()
            .map(|(session, _, _)| session)
            .chain(op.events.iter().map(|(session, _, _)| session))
            .find(|session| self.sessions.contains(*session))
            .or_else(|| {
                op.events.iter().find_map(|(_, env, _)| match &env.event {
                    Event::SessionCreated {
                        parent: Some(parent),
                        ..
                    } if self.created.contains(parent) => Some(parent),
                    _ => None,
                })
            })
            .map(|session| {
                StoreError::InvalidEvent(format!(
                    "an earlier submission in the same writer group failed for session {session}"
                ))
            })
    }

    fn record(&mut self, op: &QueuedOp) {
        self.sessions
            .extend(op.blobs.iter().map(|(session, _, _)| *session));
        for (session, env, _) in &op.events {
            self.sessions.insert(*session);
            if let Event::SessionCreated { session, .. } = env.event {
                self.created.insert(session);
                self.sessions.insert(session);
            }
        }
    }
}

async fn write_batch(
    tx: &mut Transaction<'_, Sqlite>,
    ops: &[Arc<QueuedOp>],
    verify: bool,
    aborted: &HashMap<usize, StoreError>,
    pending_resume_nonempty: &AtomicBool,
) -> Result<BatchAttempt, StoreError> {
    let mut results = Vec::with_capacity(ops.len());
    let mut failures = FailedSessions::default();
    let mut landed_prefix = 0;
    // The outer transaction already isolates a singleton submission.
    let savepoint = ops.len() > 1;
    while results.len() < ops.len() {
        let i = results.len();
        let op = &ops[i];
        if verify {
            match verify_events_already_landed(tx, op).await? {
                Landing::Matching => {
                    if landed_prefix == i {
                        landed_prefix += 1;
                    }
                    results.push(Ok(()));
                    continue;
                }
                Landing::Conflict(seq) => {
                    return Ok(BatchAttempt::Conflict {
                        prefix: landed_prefix,
                        seq,
                    });
                }
                Landing::Absent => {}
            }
        }

        let result = if let Some(error) = aborted.get(&i) {
            Err(error.clone())
        } else if let Some(error) = failures.dependency_error(op) {
            Err(error)
        } else {
            match write_submission(tx, op, savepoint, pending_resume_nonempty).await {
                Err(error) if !verify && is_event_log_pk_conflict(&error) => {
                    return Ok(BatchAttempt::Verify);
                }
                Err(error) if error.is_storage_fault() => return Err(error),
                Err(error) if !savepoint => return Ok(BatchAttempt::Rejected(error)),
                Err(error) => {
                    if let Err(rollback) = sqlx::query("ROLLBACK TO SAVEPOINT append_op")
                        .execute(&mut **tx)
                        .await
                    {
                        if sqlite_autocommit(tx).await? {
                            // Replay the entire group in a fresh transaction,
                            // rejecting the submission that ended this one.
                            return Ok(BatchAttempt::Aborted { index: i, error });
                        }
                        return Err(sqlite(rollback));
                    }
                    sqlx::query("RELEASE SAVEPOINT append_op")
                        .execute(&mut **tx)
                        .await
                        .map_err(sqlite)?;
                    Err(error)
                }
                Ok(()) => Ok(()),
            }
        };
        if result.is_err() {
            failures.record(op);
        }
        results.push(result);
    }
    Ok(BatchAttempt::Written(results))
}

fn fenced_result(op: &QueuedOp, envelopes: Vec<Envelope>) -> WriteResult {
    WriteResult {
        envelopes,
        value: if op.durable.is_some() {
            Some(Box::new(Vec::<BundleClaim>::new()))
        } else {
            None
        },
        ..WriteResult::default()
    }
}

/// Only nonempty, append-only submissions can share a statement. Split
/// the run into powers of two without flattening the payloads into a Vec.
async fn append_run(
    tx: &mut Transaction<'_, Sqlite>,
    ops: &[Arc<QueuedOp>],
    mut number: impl FnMut(&QueuedOp, usize, &Envelope) -> (u64, i64),
) -> SubmissionResult {
    let mut remaining: usize = ops.iter().map(|op| op.events.len()).sum();
    let (mut pending, mut i) = (ops, 0);
    while remaining > 0 {
        let power = remaining.min(MAX_GROUP_OPS).ilog2();
        let count = 1 << power;
        let mut args = sqlx::sqlite::SqliteArguments::default();
        sqlx::Arguments::reserve(&mut args, count * 4, 0);
        let mut query = sqlx::query_with(&APPEND_SQL[power as usize], args);
        for _ in 0..count {
            let op = &pending[0];
            let (session, env, payload) = &op.events[i];
            let (seq, ts) = number(op, i, env);
            query = crate::store::bind_event_insert(query, *session, Some(seq), ts, payload)?;
            i += 1;
            if i == op.events.len() {
                pending = &pending[1..];
                i = 0;
            }
        }
        if query
            .execute(&mut **tx)
            .await
            .map_err(sqlite)?
            .rows_affected()
            != count as u64
        {
            return Err(sqlite(sqlx::Error::RowNotFound));
        }
        remaining -= count;
    }
    Ok(())
}

fn is_append_only_op(op: &QueuedOp) -> bool {
    op.blobs.is_empty()
        && !op.events.is_empty()
        && op
            .events
            .iter()
            .all(|(_, env, _)| !crate::store::materialize::updates_side_tables(&env.event))
}

// A failed optimistic attempt is rolled back in full. The isolated pass
// then runs each submission in order to identify failures and their dependents.
async fn write_optimistic_batch(
    tx: &mut Transaction<'_, Sqlite>,
    mut ops: &[Arc<QueuedOp>],
    pending_resume_nonempty: &AtomicBool,
) -> SubmissionResult {
    while let Some((first, rest)) = ops.split_first() {
        let ready = ops.iter().take_while(|op| is_append_only_op(op)).count();
        if ready == 0 {
            write_submission(tx, first, false, pending_resume_nonempty).await?;
            ops = rest;
            continue;
        }
        let (run_ops, rest) = ops.split_at(ready);
        ops = rest;
        append_run(tx, run_ops, |_, _, env| (env.seq.0, env.ts_millis)).await?;
    }
    Ok(())
}

async fn write_submission(
    tx: &mut Transaction<'_, Sqlite>,
    op: &QueuedOp,
    savepoint: bool,
    pending_resume_nonempty: &AtomicBool,
) -> SubmissionResult {
    if savepoint {
        sqlx::query("SAVEPOINT append_op")
            .execute(&mut **tx)
            .await
            .map_err(sqlite)?;
    }
    insert_blobs(tx, &op.blobs).await?;
    for (session, envelope, payload) in &op.events {
        crate::store::insert_event_in_tx_opts(
            tx,
            *session,
            &envelope.event,
            Some((envelope.seq.0, envelope.ts_millis, payload)),
            false,
            Some(pending_resume_nonempty),
        )
        .await?;
    }
    if savepoint {
        sqlx::query("RELEASE SAVEPOINT append_op")
            .execute(&mut **tx)
            .await
            .map_err(sqlite)?;
    }
    Ok(())
}

async fn read_disk_high_water(conn: &mut sqlx::SqliteConnection) -> Result<u64, StoreError> {
    let seq: i64 = sqlx::query_scalar(
        "SELECT MAX(0, COALESCE((SELECT MAX(seq) FROM event_log), 0), \
         COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'event_log'), 0))",
    )
    .fetch_one(conn)
    .await
    .map_err(sqlite)?;
    Ok(seq as u64)
}

use super::io::run_with_timeout;

#[cfg(test)]
use super::test_metrics;
#[cfg(test)]
mod probe;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_snapshot_completion_leaves_the_current_slot_owned() {
        let session = SessionId::new();
        let current = (session, 2, 0);
        let mut state = QueueState {
            snapshot_in_flight: Some(current),
            ..QueueState::default()
        };
        state.clear_snapshot((session, 1, 0));
        assert_eq!(state.snapshot_in_flight, Some(current));
        state.clear_snapshot(current);
        assert!(state.snapshot_in_flight.is_none());
    }
}
