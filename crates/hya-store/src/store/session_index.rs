//! Event-sourced in-memory session summary index.
//!
//! Pure cache of `event_log` and `session` placement rows, seeded at startup
//! from SQLite and updated synchronously at the writer publication boundary.
//! Eliminates full `event_log` `GROUP BY` scans for `list_sessions*`,
//! `session_info`, `session_exists`, and `cached_parent_fast`.

use crate::store::error::sqlite;
use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock};

use hya_domain::domain::{Envelope, Event, ProjectId, SessionId};
use sqlx::{Row as _, SqliteConnection, SqlitePool};

use crate::store::{SessionInfo, StoreError, decode_session_key};

#[derive(Clone, Debug)]
struct Entry {
    started_millis: i64,
    updated_millis: i64,
    events: u64,
    has_session_created: bool,
    parent: Option<SessionId>,
    project: Option<ProjectId>,
}

impl Entry {
    fn info(&self, session: SessionId) -> SessionInfo {
        SessionInfo {
            session,
            started_millis: self.started_millis,
            updated_millis: self.updated_millis,
            events: self.events,
        }
    }
}

#[derive(Default)]
pub(crate) struct SessionSummaryIndex {
    enabled: AtomicBool,
    permanently_disabled: AtomicBool,
    entries: RwLock<HashMap<SessionId, Entry>>,
    /// Bumped under the entries lock by every removal, so a seed read
    /// outside the writer barrier can tell that rows it saw may be gone.
    removals: AtomicU64,
    /// One seed read at a time: later callers wait and reuse its result.
    pub(crate) seeding: tokio::sync::Mutex<()>,
}

/// Index rows read from one SQLite snapshot that ends at `seq`.
pub(crate) struct Seed {
    entries: HashMap<SessionId, Entry>,
    seq: i64,
    removals: u64,
}

const SEED_ROWS: &str = "SELECT e.session_id, MIN(e.ts) AS started, MAX(e.ts) AS updated, \
                                COUNT(*) AS n, s.id IS NOT NULL AS has_session, s.parent_id, \
                                s.project_id \
                         FROM event_log e \
                         LEFT JOIN session s ON s.id = e.session_id";

impl SessionSummaryIndex {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub(crate) fn is_permanently_disabled(&self) -> bool {
        self.permanently_disabled.load(Ordering::Acquire)
    }

    /// Fast path for a freshly created/empty database: enable immediately with
    /// no full-table `GROUP BY` scan.
    pub(crate) fn enable_empty(&self) {
        if self.is_permanently_disabled() {
            return;
        }
        let mut guard = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        guard.clear();
        drop(guard);
        self.enabled.store(true, Ordering::Release);
    }

    /// Permanently disable the in-memory index after an ambiguous commit/delete
    /// failure so reads fall back to SQLite instead of serving stale state.
    pub(crate) fn disable(&self) {
        self.permanently_disabled.store(true, Ordering::Release);
        self.invalidate();
    }

    /// A later list seeds a fresh index.
    pub(super) fn invalidate(&self) {
        self.enabled.store(false, Ordering::Release);
        let mut guard = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        self.removals.fetch_add(1, Ordering::AcqRel);
        guard.clear();
    }

    pub(crate) fn contains_any(&self, sessions: &[SessionId]) -> bool {
        if !self.is_enabled() {
            return false;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        sessions.iter().any(|session| guard.contains_key(session))
    }

    /// Read the index from one read snapshot, outside the writer barrier.
    pub(crate) async fn read_seed(&self, pool: &SqlitePool) -> Result<Seed, StoreError> {
        let removals = self.removals.load(Ordering::Acquire);
        let mut tx = pool.begin().await.map_err(sqlite)?;
        let seq: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM event_log")
            .fetch_one(&mut *tx)
            .await
            .map_err(sqlite)?;
        let entries = read_rows(&mut tx, None).await?;
        tx.rollback().await.map_err(sqlite)?;
        Ok(Seed {
            entries,
            seq,
            removals,
        })
    }

    /// Under the writer barrier, add the events committed after `seed` and
    /// enable the index. Reseed from the whole log if a removal raced it.
    pub(crate) async fn finish_seed(
        &self,
        pool: &SqlitePool,
        seed: Seed,
    ) -> Result<(), StoreError> {
        let mut conn = pool.acquire().await.map_err(sqlite)?;
        let Seed {
            mut entries,
            seq,
            removals,
        } = seed;
        if self.removals.load(Ordering::Acquire) == removals {
            for (session, tail) in read_rows(&mut conn, Some(seq)).await? {
                entries
                    .entry(session)
                    .and_modify(|entry| {
                        entry.started_millis = entry.started_millis.min(tail.started_millis);
                        entry.updated_millis = entry.updated_millis.max(tail.updated_millis);
                        entry.events += tail.events;
                        entry.has_session_created = tail.has_session_created;
                        entry.parent = tail.parent;
                        entry.project = tail.project;
                    })
                    .or_insert(tail);
            }
        } else {
            entries = read_rows(&mut conn, None).await?;
        }
        let mut guard = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        *guard = entries;
        drop(guard);
        self.enabled.store(true, Ordering::Release);
        Ok(())
    }

    /// Record a batch of newly visible envelopes at the publication boundary.
    pub(crate) fn record_events<'a>(
        &self,
        events: impl IntoIterator<Item = (SessionId, &'a Envelope)>,
    ) {
        if !self.is_enabled() {
            return;
        }
        let mut guard = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        for (session, env) in events {
            let entry = guard.entry(session).or_insert_with(|| Entry {
                started_millis: env.ts_millis,
                updated_millis: env.ts_millis,
                events: 0,
                has_session_created: false,
                parent: None,
                project: None,
            });
            entry.started_millis = entry.started_millis.min(env.ts_millis);
            entry.updated_millis = entry.updated_millis.max(env.ts_millis);
            entry.events = entry.events.saturating_add(1);
            if let Event::SessionCreated {
                parent, project, ..
            } = &env.event
                && !entry.has_session_created
            {
                entry.has_session_created = true;
                entry.parent = *parent;
                entry.project = *project;
            }
        }
    }

    pub(crate) fn remove_all(&self, sessions: impl IntoIterator<Item = SessionId>) {
        let mut guard = self.entries.write().unwrap_or_else(PoisonError::into_inner);
        self.removals.fetch_add(1, Ordering::AcqRel);
        if !self.is_enabled() {
            return;
        }
        for session in sessions {
            guard.remove(&session);
        }
    }

    pub(crate) fn contains(&self, session: SessionId) -> Option<bool> {
        if !self.is_enabled() {
            return None;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        Some(guard.contains_key(&session))
    }

    /// Returns `true` if `session` belongs to a project (or if index is disabled,
    /// conservatively returns `true` so `session.last_event_ts` is still updated).
    pub(crate) fn has_project(&self, session: SessionId) -> bool {
        if !self.is_enabled() {
            return true;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        guard
            .get(&session)
            .is_some_and(|entry| entry.project.is_some())
    }

    pub(crate) fn cached_parent(&self, session: SessionId) -> Option<Option<SessionId>> {
        if !self.is_enabled() {
            return None;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        guard
            .get(&session)
            .filter(|entry| entry.has_session_created)
            .map(|entry| entry.parent)
    }

    pub(crate) fn session_info(&self, session: SessionId) -> Option<Option<SessionInfo>> {
        if !self.is_enabled() {
            return None;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        Some(guard.get(&session).map(|entry| entry.info(session)))
    }

    pub(crate) fn list_sessions(&self, project: Option<ProjectId>) -> Option<Vec<SessionInfo>> {
        self.list_matching(usize::MAX, |_, entry| {
            project.is_none() || entry.has_session_created && entry.project == project
        })
    }

    pub(crate) fn list_sessions_in_since(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Option<Vec<SessionInfo>> {
        self.list_matching(limit.clamp(1, 200), |session, entry| {
            entry.has_session_created
                && entry.project == Some(project)
                && entry.updated_millis >= since_millis
                && exclude.as_ref() != Some(session)
        })
    }

    fn list_matching(
        &self,
        limit: usize,
        include: impl Fn(&SessionId, &Entry) -> bool,
    ) -> Option<Vec<SessionInfo>> {
        if !self.is_enabled() {
            return None;
        }
        let guard = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::new();
        for (session, entry) in guard.iter() {
            if include(session, entry) {
                out.push(entry.info(*session));
            }
        }
        // Sort by the integer key first. Storage keys share a fixed prefix, so
        // SessionId order matches SQLite BLOB order within each timestamp.
        out.sort_unstable_by_key(|row| Reverse(row.updated_millis));
        for tied in out.chunk_by_mut(|a, b| a.updated_millis == b.updated_millis) {
            if tied.len() > 1 {
                tied.sort_unstable_by_key(|a| Reverse(a.session));
            }
        }
        out.truncate(limit);
        Some(out)
    }
}

/// Per-session summaries of the whole log, or of the events after `after`.
async fn read_rows(
    conn: &mut SqliteConnection,
    after: Option<i64>,
) -> Result<HashMap<SessionId, Entry>, StoreError> {
    let rows = match after {
        None => {
            sqlx::query(&format!("{SEED_ROWS} GROUP BY e.session_id"))
                .fetch_all(&mut *conn)
                .await
        }
        Some(seq) => {
            sqlx::query(&format!(
                "{SEED_ROWS} WHERE e.seq > ? GROUP BY e.session_id"
            ))
            .bind(seq)
            .fetch_all(&mut *conn)
            .await
        }
    }
    .map_err(sqlite)?;
    let mut map = HashMap::with_capacity(rows.len());
    for row in rows {
        let key: Vec<u8> = row.try_get("session_id").map_err(sqlite)?;
        let session = decode_session_key(&key)?;
        let started_millis: i64 = row.try_get("started").map_err(sqlite)?;
        let updated_millis: i64 = row.try_get("updated").map_err(sqlite)?;
        let n: i64 = row.try_get("n").map_err(sqlite)?;
        let has_session_created: bool = row.try_get("has_session").map_err(sqlite)?;
        let parent = row
            .try_get::<Option<Vec<u8>>, _>("parent_id")
            .map_err(sqlite)?
            .map(|raw| decode_session_key(&raw))
            .transpose()?;
        let project = row
            .try_get::<Option<String>, _>("project_id")
            .map_err(sqlite)?
            .map(|raw| {
                raw.parse().map_err(|error| {
                    StoreError::SessionKeyData(format!("invalid project for {session}: {error}"))
                })
            })
            .transpose()?;
        map.insert(
            session,
            Entry {
                started_millis,
                updated_millis,
                events: n.max(0) as u64,
                has_session_created,
                parent,
                project,
            },
        );
    }
    Ok(map)
}
