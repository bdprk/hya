//! `hya-store` — SQLite event log + replay; projection folded on read via the
//! shared `hya_domain::domain::Projection` reducer (one reducer, no SQL/reducer
//! divergence). Folds are cached in-process and as durable snapshots
//! (`projection_cache`), a pure cache of that reducer: a read folds only the
//! events after the cached projection and always equals a full replay.
//!
//! NOTE: PRAGMAs (WAL etc.) are set via connect options, NOT a migration — `WAL`
//! cannot run inside the transaction sqlx wraps migrations in.

use crate::store::error::sqlite;
mod claim_sql;
mod commit;
mod event_sql;
mod io;
mod placement_query;
mod preference_cache;
use event_sql::{
    bind_event_insert, decode_event, decode_session_key, expect_last_seqs_on,
    insert_event_in_tx_opts, validate_event_for_append,
};
mod bundle_claim;
mod bundle_state;
mod connect;
mod durable_write;
/// Typed store errors for the session store.
pub mod error;
mod file_blob;
mod handle;
mod handoff;
mod materialize;
#[cfg(test)]
mod materialize_tests;
mod migration_compat;
#[cfg(test)]
mod migration_compat_tests;
pub mod paths;
mod permission;
mod ports;
mod preferences;
mod project;
mod projection_cache;
#[cfg(test)]
mod projection_cache_tests;
mod projection_size;
#[cfg(test)]
mod read_in_code_tests;
mod recovery;
mod reducer_pins;
mod runtime_owner;
mod session_index;
mod session_placement;
#[cfg(test)]
mod session_placement_tests;
mod successor;
#[cfg(test)]
mod test_metrics;
mod wal;
mod write_queue;
#[cfg(test)]
mod write_queue_tests;
mod write_routing;
mod writer_handoff;
#[cfg(test)]
mod writer_handoff_tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use hya_domain::domain::{Envelope, Event, EventSeq, ProjectId, Projection, SessionId};
use projection_cache::ProjectionCache;
mod stateful_reducer;
#[cfg(test)]
mod stateful_reducer_tests;
pub use hya_sqlite_migrations::{EmbeddedMigrations, embedded_migrator};
use io::run_on_detached_thread;
use preference_cache::PreferenceCache;
use session_index::SessionSummaryIndex;
use sqlx::{Connection as _, Row, SqliteConnection};

pub use handle::SessionStore;
pub use hya_domain::domain::OwnerRunId;
pub use hya_install_layout::database::{DatabasePaths, database_paths, validate_database_arg};
pub use hya_session::store::{
    AgentEffortPreference, AgentModelPreference, BundleClaim, BundleStateEntry, ClaimRequest,
    FileBlob, GuardedAppend, INTERRUPTED_REASON, InterruptedTurnRecovery, ModelEffortPreference,
    PendingResume, Project, ProjectSummary, ReducerBatch, ReducerRegistry, ReducerState,
    STATEFUL_REDUCER_BATCH_EVENTS, SavedPermission, StateHandle, StatefulReducer, StoreError,
    normalize_project_path,
};
pub use migration_compat::{EVENT_CODEC_VERSION, MigrationCompat};
pub use paths::user_cache_dir;
pub use projection_cache::{
    DEFAULT_PROJECTION_CACHE_BYTES, ProjectionPinGuard, TranscriptChange, TranscriptChanges,
};
pub use session_placement::{SessionPlacement, SessionPlacementChange, SessionPlacementObserver};
pub use write_queue::{
    EXIT_DRAIN_TIMEOUT, ExitDrainReport, OPEN_TIMEOUT, READ_TIMEOUT, StoreHealth, WRITE_TIMEOUT,
    WriteQueueConfig, WriteQueueMetrics,
};
pub use writer_handoff::{DelegatedWriteTransport, HandoffQuiesceGuard};

tokio::task_local! {
    static PROJECTION_READS: std::cell::Cell<usize>;
}

/// Count projection reads in the supplied task scope, independently of other
/// store users, including callers sharing the same projection cache.
#[doc(hidden)]
pub async fn count_projection_reads<T>(check: impl std::future::Future<Output = T>) -> (T, usize) {
    PROJECTION_READS
        .scope(std::cell::Cell::new(0), async {
            let result = check.await;
            (result, PROJECTION_READS.with(std::cell::Cell::get))
        })
        .await
}

pub use hya_session::store::SessionInfo;
use hya_session::store::application::{interactive_read, with_interactive_reads};

/// Raw handle of a reader connection, used only for `sqlite3_interrupt`.
struct RawSqliteHandle(std::ptr::NonNull<libsqlite3_sys::sqlite3>);

// SAFETY: SQLite allows `sqlite3_interrupt` from any thread.
unsafe impl Send for RawSqliteHandle {}

/// A reader connection whose statement is interrupted, and the connection
/// closed, if the read is dropped before it finishes: by a timeout or by its
/// caller going away. Otherwise the abandoned statement would keep running and
/// hold the connection's pool slot.
struct BoundedReader {
    conn: sqlx::pool::PoolConnection<sqlx::Sqlite>,
    interrupt_on_drop: Option<(RawSqliteHandle, Arc<AtomicBool>)>,
}

impl Drop for BoundedReader {
    fn drop(&mut self) {
        if let Some((handle, abandoned)) = &self.interrupt_on_drop {
            // SQLite clears interrupts issued before a statement starts.
            abandoned.store(true, Ordering::Release);
            // Abort a runaway VM step so its WAL read mark is released.
            // SAFETY: `conn` keeps the connection open, and SQLite allows
            // `sqlite3_interrupt` from any thread.
            unsafe { libsqlite3_sys::sqlite3_interrupt(handle.0.as_ptr()) };
            self.conn.close_on_drop();
        }
    }
}

#[derive(Clone, Copy)]
enum DeleteCondition {
    Tree,
    TreeAt(EventSeq),
    LeafAt(EventSeq),
}

impl SessionStore {
    /// Current domain `Event` JSON codec version understood by this store binary.
    pub const EVENT_CODEC_VERSION: u32 = migration_compat::EVENT_CODEC_VERSION;

    /// Configure the estimated projection heap budget before starting runtime work.
    /// All clones of this store share the budget.
    #[must_use]
    pub fn with_projection_cache_budget(self, bytes: std::num::NonZeroUsize) -> Self {
        self.projections.set_budget(bytes.get());
        self
    }

    /// Pin a session's projection for the lifetime of a turn or background operation.
    pub fn pin_projection(&self, session: SessionId) -> ProjectionPinGuard {
        self.projections.pin(session)
    }

    /// Track payload changes folded in memory while a session's turn is active.
    /// The turn admission gate permits a single cursor per session.
    pub fn track_transcript(&self, session: SessionId) -> TranscriptChanges {
        self.projections.track_transcript(session)
    }

    /// Whether pinned projection demand has reached the admission high-water mark.
    #[must_use]
    pub fn projection_cache_under_pressure(&self) -> bool {
        self.projections.under_pressure()
    }

    /// Estimated cached projection bytes, including pending spills and retired shared versions.
    #[must_use]
    pub fn projection_cache_bytes(&self) -> usize {
        self.projections.bytes()
    }

    /// Run reads on the reserved pool for an interactive request.
    pub async fn with_interactive_reads<T>(
        &self,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        with_interactive_reads(future).await
    }

    /// Read the immutable parent link from the in-memory session summary index
    /// without touching `ProjectionCache` or triggering COW materialization.
    #[must_use]
    pub fn cached_parent_fast(&self, session: SessionId) -> Option<Option<SessionId>> {
        self.session_index.cached_parent(session)
    }

    /// Read the immutable parent link from an already folded session.
    pub fn cached_parent(&self, session: SessionId) -> Option<Option<SessionId>> {
        if let Some(parent) = self.cached_parent_fast(session) {
            return Some(parent);
        }
        self.projections.get(session).and_then(|base| {
            base.projection
                .session
                .id
                .map(|_| base.projection.session.parent)
        })
    }

    /// Set how many newly folded events make a projection read persist a
    /// durable snapshot (default 1024; `0` is treated as `1`). Applies to every
    /// clone of this store and changes only how much of a log a later read
    /// must fold, never the folded result.
    #[must_use]
    pub fn with_projection_snapshot_interval(self, events: u64) -> Self {
        self.projections.set_snapshot_interval(events);
        self
    }

    /// Begin a writer transaction for composing event appends with auxiliary rows.
    /// Publish appended envelopes only after committing the returned transaction.
    /// A draining predecessor returns [`StoreError::WriterDelegated`]. For
    /// atomic event batches that must follow the writer use [`Self::append_guarded`].
    pub async fn begin_transaction(&self) -> Result<StoreTransaction<'_>, StoreError> {
        if self.handoff.delegated_or_wait().await.is_some() {
            return Err(StoreError::WriterDelegated);
        }
        let (tx, guard, memory_guard) = if let Some(queue) = &self.write_queue {
            let (tx, guard) = queue.acquire_raw_transaction().await?;
            (tx, Some(guard), None)
        } else {
            let guard = Arc::clone(&self.placements.memory_writer)
                .lock_owned()
                .await;
            (
                self.writer_pool
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(sqlite)?,
                None,
                Some(guard),
            )
        };
        Ok(StoreTransaction {
            tx,
            committed_events: Vec::new(),
            raw_sql: false,
            guard,
            memory_guard,
            placements: Arc::clone(&self.placements),
            preferences: Arc::clone(&self.preferences),
            pending_resume_nonempty: Arc::clone(&self.pending_resume_nonempty),
            _marker: std::marker::PhantomData,
        })
    }

    /// Append one domain event to the session log; returns the assigned sequence.
    pub async fn append_event(
        &self,
        session: SessionId,
        event: &Event,
    ) -> Result<(EventSeq, i64), StoreError> {
        let mut envelopes = self.append_events(session, vec![event.clone()]).await?;
        let envelope = envelopes
            .pop()
            .ok_or_else(|| sqlite(sqlx::Error::RowNotFound))?;
        Ok((envelope.seq, envelope.ts_millis))
    }

    /// Append one interactive event with reserved admission and priority over waiting bulk writes.
    /// Like ordinary appends, this can acknowledge from memory during a storage stall.
    pub async fn append_interactive_event(
        &self,
        session: SessionId,
        event: Event,
    ) -> Result<Vec<Envelope>, StoreError> {
        if let Some(transport) = self.handoff.delegated_or_wait().await {
            let envelopes = transport
                .append_events(Vec::new(), vec![(session, event)], true)
                .await?;
            self.publish_delegated_envelopes(&envelopes).await;
            return Ok(envelopes);
        }
        if let Some(queue) = &self.write_queue {
            return queue.submit_interactive(session, event).await;
        }
        self.append_events(session, vec![event]).await
    }

    /// Append an owned batch in order. A storage stall can acknowledge the batch before commit.
    pub async fn append_events(
        &self,
        session: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, StoreError> {
        if let Some(transport) = self.handoff.delegated_or_wait().await {
            let batch = events.into_iter().map(|ev| (session, ev)).collect();
            let envelopes = transport.append_events(Vec::new(), batch, false).await?;
            self.publish_delegated_envelopes(&envelopes).await;
            return Ok(envelopes);
        }
        if let Some(queue) = &self.write_queue {
            let batch = events.into_iter().map(|ev| (session, ev)).collect();
            return queue.submit(Vec::new(), batch).await;
        }
        let mut tx = self.begin_transaction().await?;
        let mut envelopes = Vec::with_capacity(events.len());
        for event in events {
            envelopes.push(append_event_in_transaction(&mut tx, session, event).await?);
        }
        tx.commit().await?;
        Ok(envelopes)
    }

    /// Load all envelopes for a session in sequence order (payload JSON decoded to `Event`).
    pub async fn replay(&self, session: SessionId) -> Result<Vec<Envelope>, StoreError> {
        self.replay_page(session, 0, 0).await
    }

    /// Replay a root and all its descendants in durable global sequence order,
    /// including acknowledged writes still waiting for SQLite.
    pub async fn replay_tree(&self, root: SessionId) -> Result<Vec<Envelope>, StoreError> {
        self.read_tree(
            root,
            "replay_tree",
            "seq, session_id, ts, payload",
            |row, session, seq| {
                Ok(Envelope {
                    seq: EventSeq(seq.max(0) as u64),
                    ts_millis: row.try_get("ts").map_err(sqlite)?,
                    event: decode_event(row.try_get("payload").map_err(sqlite)?, session, seq)?,
                })
            },
            Envelope::clone,
            |env| env.seq,
        )
        .await
    }

    /// The sequence numbers [`SessionStore::replay_tree`] would return, without
    /// reading or decoding payloads.
    pub async fn tree_event_seqs(&self, root: SessionId) -> Result<Vec<EventSeq>, StoreError> {
        self.read_tree(
            root,
            "tree_event_seqs",
            "seq, session_id",
            |_, _, seq| Ok(EventSeq(seq.max(0) as u64)),
            |env| env.seq,
            |seq| *seq,
        )
        .await
    }

    /// The sequence numbers [`SessionStore::replay`] would return, without
    /// reading or decoding payloads.
    pub async fn event_seqs(&self, session: SessionId) -> Result<Vec<EventSeq>, StoreError> {
        let queued_tail = self
            .write_queue
            .as_ref()
            .map(|q| q.queued_envelopes_for(session, 0));
        let mut seqs: Vec<EventSeq> = self
            .run_read_bounded("event_seqs", async |conn| {
                sqlx::query_scalar::<_, i64>(
                    "SELECT seq FROM event_log WHERE session_id = ? ORDER BY seq",
                )
                .bind(session.storage_key())
                .fetch_all(conn)
                .await
                .map_err(sqlite)
            })
            .await?
            .into_iter()
            .map(|seq| EventSeq(seq.max(0) as u64))
            .collect();
        if let Some(tail) = queued_tail {
            let disk_max = seqs.last().copied().unwrap_or(EventSeq(0));
            seqs.extend(tail.iter().map(|env| env.seq).filter(|seq| *seq > disk_max));
        }
        Ok(seqs)
    }

    async fn read_tree<T>(
        &self,
        root: SessionId,
        operation: &'static str,
        columns: &str,
        from_row: impl Fn(&sqlx::sqlite::SqliteRow, SessionId, i64) -> Result<T, StoreError>,
        from_queue: impl Fn(&Envelope) -> T,
        seq_of: impl Fn(&T) -> EventSeq,
    ) -> Result<Vec<T>, StoreError> {
        // Capture the queue first: a concurrent flush can overlap the SELECT,
        // but cannot remove an envelope from both snapshots.
        let queued = self
            .write_queue
            .as_ref()
            .map(|q| q.acknowledged_batches())
            .unwrap_or_default();
        let sql = format!(
            "WITH RECURSIVE tree(id) AS (
                SELECT ? UNION SELECT s.id FROM session s JOIN tree t ON s.parent_id = t.id
            ) SELECT {columns} FROM event_log
              WHERE session_id IN (SELECT id FROM tree) ORDER BY seq"
        );
        let (rows, mut known_sessions) = self
            .run_read_bounded(operation, async |conn| {
                let mut read = conn.begin().await.map_err(sqlite)?;
                let rows = sqlx::query(&sql)
                    .bind(root.storage_key())
                    .fetch_all(&mut *read)
                    .await
                    .map_err(sqlite)?;
                // Read both tables at one snapshot even if the queue flushes meanwhile.
                let known = known_queued_sessions(&mut read, &queued).await?;
                read.commit().await.map_err(sqlite)?;
                Ok((rows, known))
            })
            .await?;
        let mut sessions = std::collections::HashSet::from([root]);
        let mut envelopes = Vec::with_capacity(rows.len());
        for row in rows {
            let session =
                decode_session_key(row.try_get::<&[u8], _>("session_id").map_err(sqlite)?)?;
            let seq: i64 = row.try_get("seq").map_err(sqlite)?;
            sessions.insert(session);
            envelopes.push(from_row(&row, session, seq)?);
        }
        if !queued.is_empty() {
            // Queued creates are in submission order, with parents before
            // children (the session table enforces the parent foreign key).
            for batch in &queued {
                for (_, envelope, _) in &batch.events {
                    if let Event::SessionCreated {
                        session, parent, ..
                    } = &envelope.event
                        && known_sessions.insert(*session)
                        && parent.is_some_and(|id| sessions.contains(&id))
                    {
                        sessions.insert(*session);
                    }
                }
            }
            for batch in queued {
                envelopes.extend(
                    batch
                        .events
                        .iter()
                        .filter(|(session, _, _)| sessions.contains(session))
                        .map(|(_, envelope, _)| from_queue(envelope)),
                );
            }
            envelopes.sort_unstable_by_key(&seq_of);
            envelopes.dedup_by_key(|env| seq_of(env));
        }
        Ok(envelopes)
    }

    /// Read a sequence page without decoding the preceding event log.
    /// A zero limit requests the entire remaining tail.
    pub async fn replay_page(
        &self,
        session: SessionId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Envelope>, StoreError> {
        let queued_tail = self
            .write_queue
            .as_ref()
            .map(|q| q.queued_envelopes_for(session, after));
        let query = sqlx::query(
            "SELECT seq, ts, payload FROM event_log WHERE session_id = ? AND seq > ? ORDER BY seq LIMIT ?",
        )
        .bind(session.storage_key())
        .bind(i64::try_from(after).unwrap_or(i64::MAX))
        .bind(if limit == 0 { -1 } else { i64::from(limit) });
        let rows = self
            .run_read_bounded("replay_page", async |conn| {
                query.fetch_all(conn).await.map_err(sqlite)
            })
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let seq: i64 = row.try_get("seq").map_err(sqlite)?;
            let payload: String = row.try_get("payload").map_err(sqlite)?;
            out.push(Envelope {
                seq: EventSeq(seq.max(0) as u64),
                ts_millis: row.try_get("ts").map_err(sqlite)?,
                event: decode_event(&payload, session, seq)?,
            });
        }
        if let Some(tail) = queued_tail {
            let disk_max = out.last().map_or(after, |env| env.seq.0);
            for env in tail.into_iter().filter(|env| env.seq.0 > disk_max) {
                if limit > 0 && out.len() >= limit as usize {
                    break;
                }
                out.push(env);
            }
        }
        Ok(out)
    }

    /// Return whether the event log contains a Session without replaying it.
    ///
    /// # Errors
    /// Returns SQLite failures.
    pub async fn session_exists(&self, session: SessionId) -> Result<bool, StoreError> {
        if self
            .write_queue
            .as_ref()
            .is_some_and(|queue| queue.has_queued_event(session))
        {
            return Ok(true);
        }
        let cached_exists = || {
            self.projections
                .get(session)
                .is_some_and(|base| base.projection.session.id.is_some())
        };
        if self
            .write_queue
            .as_ref()
            .is_some_and(write_queue::WriteQueue::is_degraded)
            && cached_exists()
        {
            return Ok(true);
        }
        if self.session_index.is_enabled() {
            if let Some(queue) = &self.write_queue {
                match queue.check_disk_readable() {
                    Ok(()) => {}
                    Err(StoreError::StoreDegraded { .. }) if cached_exists() => return Ok(true),
                    Err(err) => return Err(err),
                }
            }
            if let Some(exists) = self.session_index.contains(session) {
                return Ok(exists);
            }
        }
        let result = self
            .run_read_bounded("session_exists", async |conn| {
                let exists: i64 = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM event_log WHERE session_id = ? LIMIT 1)",
                )
                .bind(session.storage_key())
                .fetch_one(conn)
                .await
                .map_err(sqlite)?;
                Ok(exists != 0)
            })
            .await;
        match result {
            Err(StoreError::StoreDegraded { .. }) if cached_exists() => Ok(true),
            result => result,
        }
    }

    /// Return direct child session ids of `parent` in creation order, using the
    /// indexed `session.parent_id` column and merging any acknowledged queued
    /// `SessionCreated` events not yet flushed to SQLite.
    pub async fn list_child_sessions(
        &self,
        parent: SessionId,
    ) -> Result<Vec<SessionId>, StoreError> {
        let queued = self
            .write_queue
            .as_ref()
            .map(|q| q.acknowledged_batches())
            .unwrap_or_default();
        let rows = self
            .run_read_bounded("list_child_sessions", async |conn| {
                sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT id FROM session WHERE parent_id = ? ORDER BY rowid",
                )
                .bind(parent.storage_key())
                .fetch_all(conn)
                .await
                .map_err(sqlite)
            })
            .await?;
        let mut children = Vec::with_capacity(rows.len());
        let mut seen = std::collections::HashSet::with_capacity(rows.len());
        for raw in rows {
            let child = decode_session_key(&raw)?;
            if seen.insert(child) {
                children.push(child);
            }
        }
        if !queued.is_empty() {
            for batch in &queued {
                for (_, envelope, _) in &batch.events {
                    if let Event::SessionCreated {
                        session,
                        parent: Some(created_parent),
                        ..
                    } = envelope.event
                        && created_parent == parent
                        && seen.insert(session)
                    {
                        children.push(session);
                    }
                }
            }
        }
        Ok(children)
    }

    /// Return every descendant of `root` with its parent, in creation order,
    /// with one recursive query instead of one per tree node. Merges
    /// acknowledged queued `SessionCreated` events like `replay_tree`.
    pub async fn list_descendant_sessions(
        &self,
        root: SessionId,
    ) -> Result<Vec<(SessionId, SessionId)>, StoreError> {
        let queued = self
            .write_queue
            .as_ref()
            .map(|q| q.acknowledged_batches())
            .unwrap_or_default();
        async fn rows(
            conn: &mut SqliteConnection,
            root: SessionId,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError> {
            sqlx::query_as(
                "WITH RECURSIVE tree(id, parent_id, rid) AS (
                SELECT id, parent_id, rowid FROM session WHERE parent_id = ?
                UNION SELECT s.id, s.parent_id, s.rowid FROM session s JOIN tree t ON s.parent_id = t.id
            ) SELECT id, parent_id FROM tree ORDER BY rid",
            )
            .bind(root.storage_key())
            .fetch_all(conn)
            .await
            .map_err(sqlite)
        }
        let (rows, mut known_sessions) = self
            .run_read_bounded("list_descendant_sessions", async |conn| {
                if queued.is_empty() {
                    return Ok((rows(conn, root).await?, Default::default()));
                }
                // Read both tables at one snapshot even if the queue flushes meanwhile.
                let mut read = conn.begin().await.map_err(sqlite)?;
                let tree = rows(&mut read, root).await?;
                let known = known_queued_sessions(&mut read, &queued).await?;
                read.commit().await.map_err(sqlite)?;
                Ok((tree, known))
            })
            .await?;
        let mut tree = Vec::with_capacity(rows.len());
        let mut sessions = std::collections::HashSet::from([root]);
        for (id, parent) in rows {
            let session = decode_session_key(&id)?;
            if sessions.insert(session) {
                tree.push((session, decode_session_key(&parent)?));
            }
        }
        // Queued creates are in submission order, with parents before children.
        for batch in &queued {
            for (_, envelope, _) in &batch.events {
                if let Event::SessionCreated {
                    session, parent, ..
                } = envelope.event
                    && known_sessions.insert(session)
                    && let Some(parent) = parent.filter(|p| sessions.contains(p))
                {
                    sessions.insert(session);
                    tree.push((session, parent));
                }
            }
        }
        Ok(tree)
    }

    /// Delete all state owned by a session and every descendant in one
    /// transaction; returns whether the root itself had event rows.
    pub async fn delete_session(&self, session: SessionId) -> Result<bool, StoreError> {
        let (deleted, _) = self
            .delete_session_where(session, DeleteCondition::Tree)
            .await?;
        Ok(deleted)
    }

    /// Delete all state owned by `session` and every descendant in one
    /// transaction, returning `(root_existed, deleted_tree_session_ids)`.
    pub async fn delete_session_tree(
        &self,
        session: SessionId,
    ) -> Result<(bool, Vec<SessionId>), StoreError> {
        self.delete_session_where(session, DeleteCondition::Tree)
            .await
    }

    /// Conditional tree deletion with the removed session IDs for live indexes.
    /// Only delete the tree if its root is still at `last_seq`.
    pub async fn delete_session_tree_at(
        &self,
        session: SessionId,
        last_seq: EventSeq,
    ) -> Result<(bool, Vec<SessionId>), StoreError> {
        self.delete_session_where(session, DeleteCondition::TreeAt(last_seq))
            .await
    }

    /// Reaping must never cascade into a child created after the idle check.
    pub async fn delete_session_leaf_at(
        &self,
        session: SessionId,
        last_seq: EventSeq,
    ) -> Result<bool, StoreError> {
        let (deleted, _) = self
            .delete_session_where(session, DeleteCondition::LeafAt(last_seq))
            .await?;
        Ok(deleted)
    }

    async fn delete_session_where(
        &self,
        session: SessionId,
        condition: DeleteCondition,
    ) -> Result<(bool, Vec<SessionId>), StoreError> {
        let key = session.storage_key();
        let mut tx = self.begin_transaction().await?;
        // The event log goes first: its conditional delete is the check (and
        // takes the write lock), so the cascade below only goes with it.
        let result = match condition {
            DeleteCondition::Tree => sqlx::query("DELETE FROM event_log WHERE session_id = ?")
                .bind(key.clone())
                .execute(&mut *tx)
                .await
                .map_err(sqlite)?,
            DeleteCondition::TreeAt(last_seq) | DeleteCondition::LeafAt(last_seq) => sqlx::query(
                "DELETE FROM event_log WHERE session_id = ? \
                     AND (SELECT MAX(seq) FROM event_log WHERE session_id = ?) = ?",
            )
            .bind(key.clone())
            .bind(key.clone())
            .bind(i64::try_from(last_seq.0).unwrap_or(i64::MAX))
            .execute(&mut *tx)
            .await
            .map_err(sqlite)?,
        };
        let deleted = result.rows_affected() > 0;
        if !deleted && !matches!(condition, DeleteCondition::Tree) {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        // The root and every descendant, from the materialized `session` tree
        // (`SessionCreated.parent` -> `session.parent_id`). The seed is the
        // bound key itself, so the tree resolves even when a `session` row is
        // missing, and the join on `parent_id` keeps unrelated sessions out;
        // `UNION` dedupes so a corrupt parent cycle cannot loop forever.
        let tree_keys = sqlx::query_scalar::<_, Vec<u8>>(
            "WITH RECURSIVE tree(id) AS ( \
                 SELECT ? \
                 UNION \
                 SELECT s.id FROM session s JOIN tree t ON s.parent_id = t.id \
             ) \
             SELECT id FROM tree",
        )
        .bind(key)
        .fetch_all(&mut *tx)
        .await
        .map_err(sqlite)?;
        // The root's sequence can stay unchanged when a child is inserted.
        // We hold the write lock. Roll back the tentative log delete before
        // touching any descendant or invalidating live indexes.
        if matches!(condition, DeleteCondition::LeafAt(_)) && tree_keys.len() != 1 {
            tx.rollback().await?;
            return Ok((false, Vec::new()));
        }
        let sessions = tree_keys
            .iter()
            .map(|key| decode_session_key(key))
            .collect::<Result<Vec<_>, _>>()?;
        for tree_key in &tree_keys {
            for table in [
                "event_log",
                "open_assistant_message",
                "pending_resume",
                "projection_snapshot",
                "file_blob",
                "session_file_change",
            ] {
                sqlx::query(&format!("DELETE FROM {table} WHERE session_id = ?"))
                    .bind(tree_key.as_slice())
                    .execute(&mut *tx)
                    .await
                    .map_err(sqlite)?;
            }
        }
        // Remove the complete tree in one statement to satisfy the self FK.
        sqlx::query(
            "WITH RECURSIVE tree(id) AS ( \
                 SELECT ? UNION SELECT s.id FROM session s JOIN tree t ON s.parent_id = t.id \
             ) DELETE FROM session WHERE id IN (SELECT id FROM tree)",
        )
        .bind(session.storage_key())
        .execute(&mut *tx)
        .await
        .map_err(sqlite)?;
        let sessions = tx.commit_inner(sessions).await?;
        if self.write_queue.is_none() {
            self.projections.remove_all(sessions.iter().copied());
        }
        Ok((deleted, sessions))
    }

    /// Install the bundle-owned reducers for this store and invalidate stale folds.
    pub fn set_stateful_reducers(
        &self,
        reducers: Vec<Arc<dyn StatefulReducer>>,
    ) -> Result<(), StoreError> {
        self.projections.set_stateful_reducers(reducers)
    }

    /// Shared session fold with transcript overrides applied, before rendering
    /// bundle JSON views. Use this for model requests and metadata-only reads.
    pub async fn read_projection_core(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError> {
        Ok(self.cached_base(session).await?.projection)
    }

    /// Fold the session event log into a [`Projection`] via the shared reducer.
    ///
    /// Served from the projection cache: only events after the cached fold are
    /// decoded and applied, and the result always equals
    /// `Projection::from_events(&self.replay(session).await?)`.
    pub async fn read_projection(&self, session: SessionId) -> Result<Projection, StoreError> {
        Ok(Projection::clone(&*self.cached_projection(session).await?))
    }

    /// Shared handle to the session's folded [`Projection`], without cloning it.
    ///
    /// Same fold and cache as [`SessionStore::read_projection`]; the handle is
    /// an immutable snapshot of the log as of this read.
    pub async fn read_projection_shared(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError> {
        self.cached_projection(session).await
    }

    /// Run `read` against the session's folded [`Projection`] without cloning it.
    ///
    /// Same fold and cache as [`SessionStore::read_projection`]; prefer this
    /// for hot paths that need a small part of a large projection.
    pub async fn with_projection<R>(
        &self,
        session: SessionId,
        read: impl FnOnce(&Projection) -> R,
    ) -> Result<R, StoreError> {
        Ok(read(&*self.cached_projection(session).await?))
    }

    /// Advance the cached fold of `session` before a writer transaction folds
    /// it, so the transaction reads only the tail.
    pub(crate) async fn warm_projection(&self, session: SessionId) -> Result<(), StoreError> {
        self.read_projection_core(session).await.map(drop)
    }

    /// Find distinct session ids whose event log contains an [`Event::Extension`]
    /// matching `(bundle, kind)`.
    pub async fn find_sessions_with_extension_event(
        &self,
        bundle: &str,
        kind: &str,
    ) -> Result<Vec<SessionId>, StoreError> {
        let require_durable_view = || match self.health() {
            StoreHealth::Healthy => Ok(()),
            StoreHealth::Degraded { reason } => Err(StoreError::StoreDegraded { reason }),
        };
        require_durable_view()?;
        self.run_read_bounded("find_sessions_with_extension", async |conn| {
            let rows = sqlx::query(EXTENSION_SESSIONS)
                .bind(bundle)
                .bind(kind)
                .fetch_all(&mut *conn)
                .await
                .map_err(sqlite)?;
            require_durable_view()?;
            rows.into_iter()
                .map(|row| {
                    let key: Vec<u8> = row.try_get("session_id").map_err(sqlite)?;
                    decode_session_key(&key)
                })
                .collect()
        })
        .await
    }

    async fn load_prepared_projection(
        &self,
        conn: &mut SqliteConnection,
        session: SessionId,
        base_override: Option<(projection_cache::Base, u64)>,
    ) -> Result<(projection_cache::PreparedFold, u64, u64), StoreError> {
        let registry = self.projections.registry_for(session);
        let reg_id = registry.id();
        let signature = registry.signature();
        let base = match base_override {
            Some((base, _)) if base.registry.id() == reg_id => Some(base),
            _ => match self.projections.get(session) {
                Some(base) => Some(base),
                None => projection_cache::load_base(conn, session, &signature, &registry).await?,
            },
        };
        let (persisted_seq, unpersisted) = base
            .as_ref()
            .map_or((0, 0), |base| (base.persisted_seq, base.unpersisted));
        let bytes = base.as_ref().and_then(|base| base.bytes);
        let (base_projection, sidecar, rendered_clean) = base.map_or((None, None, true), |base| {
            (Some(base.projection), base.sidecar, base.rendered_clean)
        });
        let prepared = projection_cache::fold_with_states(
            conn,
            session,
            base_projection,
            sidecar,
            rendered_clean,
            Some((registry, reg_id)),
        )
        .await?;
        Ok((prepared.with_base_bytes(bytes), persisted_seq, unpersisted))
    }

    async fn run_bounded<F, T>(
        &self,
        operation: &'static str,
        bounded: bool,
        fut: F,
    ) -> Result<T, StoreError>
    where
        F: std::future::Future<Output = Result<T, StoreError>>,
    {
        match &self.write_queue {
            Some(queue) if bounded => {
                io::run_with_timeout(operation, queue.write_timeout(), fut).await
            }
            _ => fut.await,
        }
    }

    pub(crate) fn read_pool_checked(&self) -> Result<&sqlx::SqlitePool, StoreError> {
        if let Some(queue) = &self.write_queue {
            queue.check_disk_readable()?;
        }
        Ok(if interactive_read() {
            &self.interactive_reads
        } else {
            &self.read_pool
        })
    }

    pub(crate) async fn run_read_bounded<T>(
        &self,
        operation: &'static str,
        read: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let limit = self
            .write_queue
            .as_ref()
            .map_or(self.read_timeout, |queue| {
                if queue.is_degraded() {
                    self.read_timeout.min(queue.write_timeout())
                } else {
                    self.read_timeout
                }
            });
        self.run_read_with_timeout(operation, limit, read).await
    }

    async fn run_read_with_timeout<T>(
        &self,
        operation: &'static str,
        timeout: Duration,
        read: impl AsyncFnOnce(&mut SqliteConnection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let interrupt = self.write_queue.is_some() || self.read_only;
        let result = tokio::time::timeout_at(deadline, async {
            let pool = self.read_pool_checked()?;
            let mut conn = pool.acquire().await.map_err(sqlite)?;
            let mut locked = conn.lock_handle().await.map_err(sqlite)?;
            let interrupt_on_drop = interrupt.then(|| {
                let abandoned = Arc::new(AtomicBool::new(false));
                let flag = Arc::clone(&abandoned);
                locked.set_progress_handler(1_000, move || !flag.load(Ordering::Acquire));
                (RawSqliteHandle(locked.as_raw_handle()), abandoned)
            });
            drop(locked);
            let mut reader = BoundedReader {
                conn,
                interrupt_on_drop,
            };
            let value = read(&mut reader.conn).await;
            // The returned connection retains an inert handler until replacement or close.
            reader.interrupt_on_drop = None;
            value
        })
        .await;
        match result {
            Err(_) => {
                self.preferences.invalidate_all();
                Err(StoreError::StorageTimeout { operation, timeout })
            }
            Ok(Err(error)) => {
                if error.is_storage_fault() {
                    self.preferences.invalidate_all();
                }
                Err(error)
            }
            Ok(Ok(value)) => Ok(value),
        }
    }

    async fn fold_once_with_queue(
        &self,
        queue: &write_queue::WriteQueue,
        session: SessionId,
        base_override: Option<(projection_cache::Base, u64)>,
        timeout: Option<Duration>,
    ) -> Result<write_queue::FoldOutcome, StoreError> {
        let snapshot = queue.begin_fold(session);
        let limit = timeout.unwrap_or_else(|| {
            if snapshot.was_degraded {
                self.read_timeout.min(queue.write_timeout())
            } else {
                self.read_timeout
            }
        });
        let (prepared, p, u) = self
            .run_read_with_timeout("read_projection", limit, async |conn| {
                self.load_prepared_projection(conn, session, base_override)
                    .await
            })
            .await?;
        Ok(queue.finish_fold(session, snapshot, prepared, p, u).await)
    }

    /// Fold through the cache: cached base (in-process, else the durable
    /// snapshot) plus the events after it; persist a durable snapshot once
    /// enough events were folded since the last one.
    async fn cached_projection(&self, session: SessionId) -> Result<Arc<Projection>, StoreError> {
        self.projections
            .render_async(session, &mut self.cached_base(session).await?)
            .await
    }

    async fn cached_base(&self, session: SessionId) -> Result<projection_cache::Base, StoreError> {
        let _ = PROJECTION_READS.try_with(|reads| reads.set(reads.get() + 1));
        self.cached_projection_inner(session).await
    }

    async fn cached_projection_inner(
        &self,
        session: SessionId,
    ) -> Result<projection_cache::Base, StoreError> {
        loop {
            let reg_id = self.projections.registry_id(session);
            let epoch = self.projections.reducers_epoch();
            let result = self.cached_projection_at_epoch(session, epoch).await;
            if self.projections.registry_id(session) == reg_id {
                return result;
            }
        }
    }

    async fn cached_projection_at_epoch(
        &self,
        session: SessionId,
        reducers_epoch: u64,
    ) -> Result<projection_cache::Base, StoreError> {
        if let Some(queue) = &self.write_queue
            && let Some(projection) = queue.cached_base_async(session).await
        {
            return Ok(projection);
        }
        let (mut projection, persisted_seq, unpersisted, allow_snapshot) = match &self.write_queue {
            None => {
                let (prepared, p, u) = self
                    .run_read_bounded("read_projection", async |conn| {
                        self.load_prepared_projection(conn, session, None).await
                    })
                    .await?;
                let (folded, p, u, _) = self
                    .projections
                    .advance_async(session, prepared, p, u, std::iter::empty(), None, || true)
                    .await;
                let allow_snapshot = !folded.degraded;
                (folded.into_base(p, u), p, u, allow_snapshot)
            }
            Some(queue) => {
                let outcome = match self.fold_once_with_queue(queue, session, None, None).await {
                    Ok(cached @ write_queue::FoldOutcome::Cached { .. }) => cached,
                    Ok(write_queue::FoldOutcome::Uncached {
                        folded,
                        persisted_seq,
                        unpersisted,
                    }) => {
                        // A degraded fold must not seed a fold that may be cached.
                        if folded.degraded {
                            return Ok(folded.into_base(persisted_seq, unpersisted));
                        }
                        let first = folded.into_base(persisted_seq, unpersisted);
                        match self
                            .fold_once_with_queue(
                                queue,
                                session,
                                Some((
                                    projection_cache::Base {
                                        registry: Arc::clone(&first.registry),
                                        projection: Arc::clone(&first.projection),
                                        sidecar: first.sidecar.clone(),
                                        rendered_clean: first.rendered_clean,
                                        persisted_seq,
                                        unpersisted,
                                        bytes: None,
                                    },
                                    reducers_epoch,
                                )),
                                Some(self.read_timeout),
                            )
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) if error.is_storage_fault() => {
                                return Ok(first);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Err(error) if error.is_storage_fault() => {
                        if let Some(projection) = queue.degraded_cached_base(session) {
                            return Ok(projection);
                        }
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                match outcome {
                    write_queue::FoldOutcome::Cached {
                        folded,
                        persisted_seq,
                        unpersisted,
                        allow_snapshot,
                    } => (
                        folded.into_base(persisted_seq, unpersisted),
                        persisted_seq,
                        unpersisted,
                        allow_snapshot,
                    ),
                    write_queue::FoldOutcome::Uncached { folded, .. } => {
                        (folded.into_base(0, 0), 0, 0, false)
                    }
                }
            }
        };
        let last_seq = projection.projection.last_seq;
        let can_snapshot = allow_snapshot
            && !interactive_read()
            && !self.read_only
            && !self
                .write_queue
                .as_ref()
                .is_some_and(write_queue::WriteQueue::wal_needs_truncate);
        let write_timeout = self
            .write_queue
            .as_ref()
            .map_or(WRITE_TIMEOUT, write_queue::WriteQueue::write_timeout);
        if can_snapshot {
            self.projections
                .spill_pinned(&self.writer_pool, write_timeout)
                .await;
        }
        let pinned_uncached = can_snapshot
            && last_seq > persisted_seq
            && self.projections.is_pinned_uncached(session);
        if can_snapshot
            && last_seq > persisted_seq
            && (unpersisted >= self.projections.snapshot_interval() || pinned_uncached)
        {
            let persist_res = if let Some(queue) = &self.write_queue {
                self.run_bounded(
                    "persist_snapshot",
                    true,
                    queue.request_snapshot(session, &projection.projection, reducers_epoch),
                )
                .await
            } else {
                async {
                    if self.projections.reducers_epoch() == reducers_epoch {
                        let payload = self
                            .projections
                            .render_async(session, &mut projection)
                            .await?
                            .encode_snapshot_with(&self.projections.signature())?;
                        let mut conn = self.writer_pool.acquire().await.map_err(sqlite)?;
                        if projection_cache::persist_snapshot(
                            &mut conn, session, last_seq, &payload,
                        )
                        .await?
                        {
                            self.projections
                                .mark_persisted(session, last_seq, reducers_epoch);
                        }
                    }
                    Ok(())
                }
                .await
            };
            if let Err(error) = persist_res {
                tracing::debug!(%session, "projection snapshot not persisted: {error}");
            }
        }
        Ok(projection)
    }

    /// Session IDs known from acknowledged writes or cached projections.
    /// Take this snapshot before a disk listing so a concurrent flush cannot
    /// move an acknowledged session out of view.
    pub fn in_memory_session_ids(&self) -> std::collections::HashSet<SessionId> {
        let queued = self.write_queue.as_ref().map(|q| q.acknowledged_batches());
        let mut sessions = std::collections::HashSet::new();
        for batch in queued.into_iter().flatten() {
            sessions.extend(batch.events.iter().map(|(session, _, _)| *session));
        }
        sessions.extend(self.projections.known_sessions());
        sessions
    }

    async fn session_listing_index(&self) -> Result<Option<&SessionSummaryIndex>, StoreError> {
        if self.handoff.is_delegated() {
            return Ok(None);
        }
        if let Some(queue) = &self.write_queue {
            queue.check_disk_readable()?;
            if !self.session_index.is_enabled() && !self.session_index.is_permanently_disabled() {
                let _ = queue.ensure_session_index_seeded(&self.read_pool).await;
            }
        }
        Ok(Some(&self.session_index))
    }

    /// Sessions present in the event log, newest-updated first.
    pub async fn list_sessions(&self) -> Result<Vec<SessionInfo>, StoreError> {
        self.list_sessions_in(None).await
    }

    /// [`SessionStore::list_sessions`], optionally narrowed to the sessions
    /// (root and subagent) whose `session_created` named `project`
    /// (ADR-0024). `None` lists every session.
    pub async fn list_sessions_in(
        &self,
        project: Option<ProjectId>,
    ) -> Result<Vec<SessionInfo>, StoreError> {
        if let Some(index) = self.session_listing_index().await?
            && let Some(sessions) = index.list_sessions(project)
        {
            return Ok(sessions);
        }
        let operation = if project.is_some() {
            "list_sessions_in"
        } else {
            "list_sessions"
        };
        let rows = self.run_read_bounded(operation, async |conn| {
            let query = match project {
                None => sqlx::query(
                    "SELECT session_id, MIN(ts) AS started, MAX(ts) AS updated, COUNT(*) AS n \
                     FROM event_log GROUP BY session_id ORDER BY updated DESC, session_id DESC",
                ),
                Some(id) => sqlx::query(
                    "SELECT e.session_id, MIN(e.ts) AS started, MAX(e.ts) AS updated, COUNT(*) AS n \
                     FROM event_log e JOIN session s ON s.id = e.session_id \
                     WHERE s.project_id = ? \
                     GROUP BY e.session_id ORDER BY updated DESC, e.session_id DESC",
                ).bind(id.to_string()),
            };
            query.fetch_all(conn).await.map_err(sqlite)
        }).await?;
        session_infos(rows)
    }

    /// Sessions of one Project whose latest event is at or after
    /// `since_millis`, newest first, at most `limit` (clamped to 1..=200),
    /// optionally leaving out `exclude`.
    pub async fn list_sessions_in_since(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<SessionInfo>, StoreError> {
        if let Some(index) = self.session_listing_index().await?
            && let Some(sessions) =
                index.list_sessions_in_since(project, since_millis, limit, exclude)
        {
            return Ok(sessions);
        }
        let limit = i64::try_from(limit.clamp(1, 200)).unwrap_or(200);
        let rows = self
            .run_read_bounded("list_sessions_in_since", async |conn| {
                sqlx::query(
                "SELECT e.session_id, MIN(e.ts) AS started, MAX(e.ts) AS updated, COUNT(*) AS n \
                 FROM event_log e JOIN session s ON s.id = e.session_id \
                 WHERE s.project_id = ? AND e.session_id IS NOT ? \
                 GROUP BY e.session_id HAVING MAX(e.ts) >= ? \
                 ORDER BY updated DESC, e.session_id DESC LIMIT ?",
            )
            .bind(project.to_string())
            .bind(exclude.map(|s| s.storage_key()))
            .bind(since_millis)
            .bind(limit)
            .fetch_all(conn)
            .await.map_err(sqlite)
            })
            .await?;
        session_infos(rows)
    }

    /// Recent Project sessions, ordered by last event timestamp and then session
    /// key descending. Both the cutoff and the optional exclusion precede the limit.
    pub async fn project_session_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectSessionChange>, StoreError> {
        if !self.project_changes_indexed {
            return Ok(self
                .list_sessions_in_since(project, since_millis, limit, exclude)
                .await?
                .into_iter()
                .map(|row| hya_domain::domain::ProjectSessionChange {
                    session: row.session,
                    updated_ms: row.updated_millis,
                })
                .collect());
        }

        self.run_read_bounded("project_session_changes", async |conn| {
            let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
                "SELECT id, last_event_ts FROM session \
                 WHERE project_id = ? AND last_event_ts >= ? AND id IS NOT ? \
                 ORDER BY last_event_ts DESC, id DESC LIMIT ?",
            )
            .bind(project.to_string())
            .bind(since_millis)
            .bind(exclude.map(|s| s.storage_key()))
            .bind(limit.clamp(1, 200) as i64)
            .fetch_all(conn)
            .await
            .map_err(sqlite)?;
            rows.into_iter()
                .map(|(key, updated_ms)| {
                    Ok(hya_domain::domain::ProjectSessionChange {
                        session: decode_session_key(&key)?,
                        updated_ms,
                    })
                })
                .collect()
        })
        .await
    }

    /// Most recent file changes made by sessions of one Project since
    /// `since_millis`, newest first, one row per path (the last writer among
    /// the considered sessions wins), at most `limit` rows (clamped to
    /// 1..=200). `exclude` leaves one session's changes out before picking the
    /// last writer.
    ///
    /// One bounded query against the Project activity index. The
    /// change time is the event's append timestamp; `created` is true when the
    /// path did not exist before that change.
    pub async fn project_file_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectFileChange>, StoreError> {
        let query = if self.project_changes_indexed {
            "SELECT session_id, ts, path, created FROM ( \
               SELECT f.session_id, f.ts, f.path, f.created, \
                      ROW_NUMBER() OVER (PARTITION BY f.path ORDER BY f.ts DESC, f.seq DESC) AS rn \
               FROM session s CROSS JOIN session_file_change f ON f.session_id = s.id \
               WHERE s.project_id = ?1 AND s.last_event_ts >= ?2 AND f.ts >= ?2 AND s.id IS NOT ?3 \
             ) WHERE rn = 1 ORDER BY ts DESC, path ASC LIMIT ?4"
        } else {
            // Read-only v2 stores may still be on migrations 1–4.
            "SELECT session_id, ts, path, created FROM ( \
               SELECT e.session_id, e.ts, f.value ->> '$.path' AS path, \
                      (f.value ->> '$.before.kind') IS 'absent' AS created, \
                      ROW_NUMBER() OVER ( \
                        PARTITION BY f.value ->> '$.path' ORDER BY e.ts DESC, e.seq DESC, f.key \
                      ) AS rn \
               FROM event_log e JOIN session s ON s.id = e.session_id, \
                    json_each(e.payload, '$.files') f \
               WHERE s.project_id = ? AND e.ts >= ? AND e.session_id IS NOT ? \
                 AND e.payload ->> '$.type' = 'files_changed' \
             ) WHERE rn = 1 AND path IS NOT NULL ORDER BY ts DESC, path ASC LIMIT ?"
        };

        self.run_read_bounded("project_file_changes", async |conn| {
            let rows: Vec<(Vec<u8>, i64, String, bool)> = sqlx::query_as(query)
                .bind(project.to_string())
                .bind(since_millis)
                .bind(exclude.map(|s| s.storage_key()))
                .bind(limit.clamp(1, 200) as i64)
                .fetch_all(conn)
                .await
                .map_err(sqlite)?;
            rows.into_iter()
                .map(|(key, changed_ms, path, created)| {
                    Ok(hya_domain::domain::ProjectFileChange {
                        path,
                        session: decode_session_key(&key)?,
                        changed_ms,
                        created,
                    })
                })
                .collect()
        })
        .await
    }

    /// One session's [`SessionInfo`] (log bounds and event count), without
    /// grouping the whole log; `None` when the session has no events.
    pub async fn session_info(
        &self,
        session: SessionId,
    ) -> Result<Option<SessionInfo>, StoreError> {
        if self.session_index.is_enabled() {
            if let Some(queue) = &self.write_queue {
                queue.check_disk_readable()?;
            }
            if let Some(info) = self.session_index.session_info(session) {
                return Ok(info);
            }
        }
        let row = self
            .run_read_bounded("session_info", async |conn| {
                sqlx::query(
                    "SELECT MIN(ts) AS started, MAX(ts) AS updated, COUNT(*) AS n \
             FROM event_log WHERE session_id = ?",
                )
                .bind(session.storage_key())
                .fetch_one(conn)
                .await
                .map_err(sqlite)
            })
            .await?;
        let n: i64 = row.try_get("n").map_err(sqlite)?;
        if n == 0 {
            return Ok(None);
        }
        Ok(Some(SessionInfo {
            session,
            started_millis: row.try_get("started").map_err(sqlite)?,
            updated_millis: row.try_get("updated").map_err(sqlite)?,
            events: n.max(0) as u64,
        }))
    }
}

/// Active writer database transaction synchronized with the append queue.
pub struct StoreTransaction<'a> {
    tx: sqlx::Transaction<'static, sqlx::Sqlite>,
    committed_events: Vec<(SessionId, Envelope)>,
    raw_sql: bool,
    guard: Option<write_queue::RawTxGuard>,
    memory_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    placements: Arc<session_placement::PlacementFeed>,
    preferences: Arc<PreferenceCache>,
    pending_resume_nonempty: Arc<AtomicBool>,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl std::fmt::Debug for StoreTransaction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreTransaction")
            .field("committed_events", &self.committed_events.len())
            .field("queued", &self.guard.is_some())
            .finish()
    }
}

impl std::ops::Deref for StoreTransaction<'_> {
    type Target = sqlx::SqliteConnection;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl std::ops::DerefMut for StoreTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.raw_sql = true;
        &mut self.tx
    }
}

impl<'a> StoreTransaction<'a> {
    pub(crate) fn inner_mut(&mut self) -> &mut sqlx::Transaction<'static, sqlx::Sqlite> {
        &mut self.tx
    }

    pub(crate) fn record_event(&mut self, session: SessionId, envelope: Envelope) {
        if let Some(guard) = &mut self.guard {
            guard.record_session(session);
        }
        self.committed_events.push((session, envelope));
    }

    /// Commit the transaction and publish its appended events into the queue and warm cache.
    ///
    /// Resolves `tx.commit()` and releases the raw-transaction guard inside a spawned task so
    /// cancelling the caller's future never releases the guard while SQLite COMMIT is in flight.
    pub async fn commit(self) -> Result<(), StoreError> {
        self.commit_inner(Vec::new()).await.map(drop)
    }

    /// Submit this transaction and run `on_commit` after SQLite and the warm
    /// cache reflect the commit. Once submitted, dropping the caller's future
    /// leaves the commit and its callback running together.
    ///
    /// # Errors
    /// Returns the commit error, or a protocol error if the task fails.
    pub async fn commit_then<T: Send + 'static>(
        self,
        on_commit: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, StoreError> {
        self.commit_with_deleted_then(Vec::new(), on_commit)
            .await
            .map(|(_, value)| value)
    }

    async fn commit_inner(self, deleted: Vec<SessionId>) -> Result<Vec<SessionId>, StoreError> {
        self.commit_with_deleted_then(deleted, async {})
            .await
            .map(|(deleted, ())| deleted)
    }

    async fn commit_with_deleted_then<T: Send + 'static>(
        self,
        deleted: Vec<SessionId>,
        on_commit: impl Future<Output = T> + Send + 'static,
    ) -> Result<(Vec<SessionId>, T), StoreError> {
        let Self {
            mut tx,
            mut committed_events,
            raw_sql,
            mut guard,
            memory_guard,
            placements,
            preferences,
            ..
        } = self;
        let handle = tokio::spawn(async move {
            let guard = guard.take();
            if raw_sql && (guard.is_some() || placements.observed()) {
                // Savepoints can roll back registered appends and reuse their sequences.
                let mut surviving = Vec::new();
                for (session, env) in committed_events {
                    let exists = sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(SELECT 1 FROM event_log
                         WHERE seq = ? AND session_id = ? AND ts = ? AND payload = ?)",
                    )
                    .bind(env.seq.0 as i64)
                    .bind(session.storage_key())
                    .bind(env.ts_millis)
                    .bind(serde_json::to_string(&env.event)?)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(sqlite)?;
                    if exists {
                        surviving.push((session, env));
                    }
                }
                committed_events = surviving;
            }
            let result = tx.commit().await;
            if raw_sql {
                preferences.invalidate_all();
            }
            match (result, guard) {
                (Ok(()), Some(guard)) => {
                    guard
                        .finish_commit(&committed_events, &deleted, raw_sql)
                        .await;
                }
                (Ok(()), None) => {
                    for (_, envelope) in &committed_events {
                        placements.event(envelope);
                    }
                    placements.deleted(&deleted);
                }
                (Err(error), Some(guard)) => {
                    if !guard
                        .resolve_commit(&committed_events, &deleted, raw_sql)
                        .await?
                    {
                        return Err(sqlite(error));
                    }
                }
                (Err(error), None) => return Err(sqlite(error)),
            }
            drop(memory_guard);
            Ok((deleted, on_commit.await))
        });
        handle
            .await
            .map_err(|err| sqlite(sqlx::Error::Protocol(format!("commit task failed: {err}"))))?
    }

    /// Roll back the transaction and invalidate watermarks for sessions it touched.
    pub async fn rollback(mut self) -> Result<(), StoreError> {
        self.tx.rollback().await.map_err(sqlite)?;
        drop(self.guard.take());
        Ok(())
    }
}

/// Append one event inside an existing writer transaction.
pub async fn append_event_in_transaction(
    tx: &mut StoreTransaction<'_>,
    session: SessionId,
    event: Event,
) -> Result<Envelope, StoreError> {
    let flag = Arc::clone(&tx.pending_resume_nonempty);
    let (seq, ts_millis) =
        insert_event_in_tx_opts(tx.inner_mut(), session, &event, None, true, Some(&flag)).await?;
    let envelope = Envelope {
        seq,
        ts_millis,
        event,
    };
    tx.record_event(session, envelope.clone());
    Ok(envelope)
}

/// Fold one Session log inside an existing writer transaction.
///
/// Starts from the cached fold (anchor-checked through the transaction) and
/// sees the transaction's own uncommitted events, so the result is never
/// written back to the cache.
pub(crate) async fn replay_projection(
    cache: &ProjectionCache,
    tx: &mut StoreTransaction<'_>,
    session: SessionId,
) -> Result<Arc<Projection>, StoreError> {
    let epoch = cache.reducers_epoch();
    let registry = cache.stateful();
    let signature = registry.signature();
    let base = match cache.get(session) {
        Some(base) => Some(base),
        None => projection_cache::load_base(tx, session, &signature, &registry).await?,
    };
    let (projection, sidecar, rendered_clean) = base.map_or((None, None, true), |base| {
        (Some(base.projection), base.sidecar, base.rendered_clean)
    });
    projection_cache::fold_with_states(
        tx,
        session,
        projection,
        sidecar,
        rendered_clean,
        Some((registry, epoch)),
    )
    .await?
    .finish_isolated_async(session)
    .await
}

/// Decode `list_sessions`-shaped rows (`session_id`, `started`, `updated`,
/// `n`), rejecting malformed session keys.
fn session_infos(rows: Vec<sqlx::sqlite::SqliteRow>) -> Result<Vec<SessionInfo>, StoreError> {
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let key: Vec<u8> = r.try_get("session_id").map_err(sqlite)?;
        let started: i64 = r.try_get("started").map_err(sqlite)?;
        let updated: i64 = r.try_get("updated").map_err(sqlite)?;
        let n: i64 = r.try_get("n").map_err(sqlite)?;
        let session = decode_session_key(&key)?;
        out.push(SessionInfo {
            session,
            started_millis: started,
            updated_millis: updated,
            events: n.max(0) as u64,
        });
    }
    Ok(out)
}

/// Serialize unit tests in this binary that open file-backed `SessionStore`s
/// so the process-wide SQLite trace counters observe only the benchmark
/// test's own statements.
#[cfg(test)]
pub(crate) async fn file_store_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    LOCK.lock().await
}

/// Sessions holding an `Event::Extension` of `(bundle, kind)`. The `GLOB`
/// prefix (serde writes the tag first) skips JSON parsing of other events.
const EXTENSION_SESSIONS: &str = "SELECT DISTINCT session_id FROM event_log \
     WHERE payload GLOB '{\"type\":\"extension\",*' \
       AND json_extract(payload, '$.bundle') = ? AND json_extract(payload, '$.kind') = ? \
     ORDER BY session_id";

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod event_contract_tests;

/// Sessions created by queued batches that SQLite already holds, read in the
/// caller's snapshot: a queued create for a known session does not move it.
async fn known_queued_sessions(
    read: &mut SqliteConnection,
    queued: &[Arc<write_queue::QueuedOp>],
) -> Result<std::collections::HashSet<SessionId>, StoreError> {
    let ids: std::collections::HashSet<_> = queued
        .iter()
        .flat_map(|batch| &batch.events)
        .filter_map(|(_, envelope, _)| match envelope.event {
            Event::SessionCreated { session, .. } => Some(session),
            _ => None,
        })
        .collect();
    let ids: Vec<_> = ids.into_iter().collect();
    let mut known = std::collections::HashSet::new();
    for chunk in ids.chunks(500) {
        let mut query =
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT id FROM session WHERE id IN (");
        let mut values = query.separated(",");
        for id in chunk {
            values.push_bind(id.storage_key());
        }
        query.push(")");
        for key in query
            .build_query_scalar::<Vec<u8>>()
            .fetch_all(&mut *read)
            .await
            .map_err(sqlite)?
        {
            known.insert(decode_session_key(&key)?);
        }
    }
    Ok(known)
}
