#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::projection_cache::{encode_snapshot_bounded, is_snapshot_too_large};
use super::{StoreError, wal, write_queue::*};
use crate::store::SessionStore;
use crate::store::error::sqlite;
use crate::test_store::TestLog as _;
use futures::poll;
use hya_domain::domain::{Envelope, Event, EventSeq, Projection, SessionId};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use sqlx::{Connection as _, Sqlite, Transaction};
use std::num::{NonZeroU16, NonZeroU32};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, atomic::Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, oneshot};

struct Db(
    PathBuf,
    #[allow(dead_code)] tokio::sync::MutexGuard<'static, ()>,
);

impl Db {
    async fn open(timeout: Duration) -> (Self, SessionStore, SqliteConnection) {
        Self::open_with_ops(timeout, 2).await
    }

    async fn open_with_ops(timeout: Duration, ops: u16) -> (Self, SessionStore, SqliteConnection) {
        let guard = crate::store::file_store_test_lock().await;
        let dir = Self(
            std::env::temp_dir().join(format!("hya-queue-{}", SessionId::new())),
            guard,
        );
        std::fs::create_dir(&dir.0).unwrap();
        let path = dir.0.join("test.db");
        let config = WriteQueueConfig {
            max_queue_ops: NonZeroU16::new(ops).unwrap(),
            max_queue_bytes: NonZeroU32::new(1024.max(u32::from(ops) * 256)).unwrap(),
        };
        let store =
            SessionStore::connect_configured(path.to_str().unwrap(), timeout, READ_TIMEOUT, config)
                .await
                .unwrap();
        let external = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(path))
            .await
            .unwrap();
        (dir, store, external)
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Stateful reducer whose first batch runs `gate` and whose view is `version`.
struct Gated {
    bundle: &'static str,
    version: u32,
    gate: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    next: std::sync::atomic::AtomicU64,
}

impl Gated {
    fn new(
        bundle: &'static str,
        version: u32,
        gate: Option<Box<dyn FnOnce() + Send>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            bundle,
            version,
            gate: Mutex::new(gate),
            next: std::sync::atomic::AtomicU64::new(0),
        })
    }

    fn state(&self) -> crate::store::ReducerState {
        crate::store::ReducerState {
            handle: crate::store::StateHandle(self.next.fetch_add(1, Ordering::Relaxed)),
            retained_bytes: 8,
        }
    }
}

impl crate::store::StatefulReducer for Gated {
    fn bundle_id(&self) -> &str {
        self.bundle
    }
    fn schema_version(&self) -> u32 {
        self.version
    }
    fn observed_bundles(&self) -> &[String] {
        &[]
    }
    fn create_initial(&self, _: SessionId) -> Result<crate::store::ReducerState, StoreError> {
        Ok(self.state())
    }
    fn restore_snapshot(
        &self,
        _: SessionId,
        _: u64,
        _: &[u8],
    ) -> Result<crate::store::ReducerState, StoreError> {
        Ok(self.state())
    }
    fn apply_batch(
        &self,
        _: crate::store::StateHandle,
        _: &[&Envelope],
    ) -> Result<crate::store::ReducerBatch, StoreError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate();
        }
        Ok(crate::store::ReducerBatch {
            state: self.state(),
            dirty: true,
            tool_output_overrides: Vec::new(),
        })
    }
    fn snapshot(
        &self,
        _: crate::store::StateHandle,
    ) -> Result<Arc<serde_json::value::RawValue>, StoreError> {
        Ok(serde_json::value::to_raw_value(&self.version)?.into())
    }
    fn release_states(&self, _: &[crate::store::StateHandle]) {}
}

fn title(session: SessionId, title: String) -> Vec<Event> {
    vec![Event::SessionTitled { session, title }]
}

async fn lock(external: &mut SqliteConnection) {
    sqlx::query("BEGIN EXCLUSIVE")
        .execute(external)
        .await
        .unwrap();
}

async fn unlock(external: &mut SqliteConnection) {
    sqlx::query("COMMIT").execute(external).await.unwrap();
}

#[tokio::test]
async fn cancellation_and_interactive_priority_preserve_budget_and_sequence() {
    let (_db, store, mut external) = Db::open(WRITE_TIMEOUT).await;
    lock(&mut external).await;
    let session = SessionId::new();
    let queue = store.write_queue.as_ref().unwrap();

    let mut head = Box::pin(store.append_events(session, title(session, "x".repeat(600))));
    assert!(poll!(&mut head).is_pending());
    tokio::time::timeout(WRITE_TIMEOUT, async {
        while queue.queued_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(head); // It still owns its permits and must commit.

    let mut byte_waiter = Box::pin(store.append_events(session, title(session, "y".repeat(600))));
    assert!(poll!(&mut byte_waiter).is_pending());
    assert_eq!(store.write_queue_metrics().unwrap().depth, 1);
    assert_eq!(queue.free_bulk().0, 0);
    drop(byte_waiter);
    assert_eq!(queue.free_bulk().0, 1);

    let mut bulk = Box::pin(store.append_events(session, title(session, "bulk".into())));
    assert!(poll!(&mut bulk).is_pending());
    let mut cancelled = Box::pin(store.append_events(session, title(session, "cancelled".into())));
    assert!(poll!(&mut cancelled).is_pending());
    drop(cancelled);

    let mut raw = Box::pin(store.begin_transaction());
    assert!(poll!(&mut raw).is_pending());

    let mut interactive: Vec<_> = (0..WriteQueue::INTERACTIVE_SLOTS)
        .map(|_| {
            Box::pin(store.append_interactive_event(
                session,
                Event::SessionPermissionModeSet {
                    session,
                    mode: "default".into(),
                },
            ))
        })
        .collect();
    for request in &mut interactive {
        assert!(poll!(request).is_pending());
    }
    let metrics = store.write_queue_metrics().unwrap();
    assert_eq!(metrics.depth, 2 + WriteQueue::INTERACTIVE_SLOTS);
    assert_eq!(metrics.charged_bytes, metrics.queued_bytes);
    assert!(!metrics.degraded);
    assert!(store.replay(session).await.unwrap().is_empty());

    unlock(&mut external).await;
    for (i, request) in interactive.into_iter().enumerate() {
        let envs = request.await.unwrap();
        assert_eq!(envs[0].seq, EventSeq(2 + i as u64));
        assert!(
            store
                .replay(session)
                .await
                .unwrap()
                .iter()
                .any(|stored| stored.seq == envs[0].seq)
        );
    }
    assert_eq!(bulk.await.unwrap()[0].seq, EventSeq(6));
    raw.await.unwrap().rollback().await.unwrap();
    let replay = store.replay(session).await.unwrap();
    assert_eq!(
        replay.iter().map(|env| env.seq.0).collect::<Vec<_>>(),
        (1..=6).collect::<Vec<_>>()
    );
    assert_eq!(queue.free_bulk().0, 2);
    assert_eq!(queue.free_bulk().1, 1024);
    assert_eq!(queue.free_interactive().0, WriteQueue::INTERACTIVE_SLOTS);
    assert_eq!(queue.free_interactive().1, WriteQueue::INTERACTIVE_CAPACITY);
    assert_eq!(
        store.drain_for_exit(Duration::ZERO).await,
        ExitDrainReport::Clean
    );
}

#[tokio::test]
async fn stalled_head_keeps_oversized_write_exclusive_to_its_byte_budget() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();
    let content = vec![b'x'; 2048];
    tokio::time::timeout(
        Duration::from_secs(5),
        store.put_file_blob(session, "blob", &content),
    )
    .await
    .unwrap()
    .unwrap();

    let metrics = store.write_queue_metrics().unwrap();
    assert!(metrics.degraded);
    assert_eq!(metrics.depth, 1);
    assert_eq!(metrics.queued_bytes, content.len());
    assert_eq!(metrics.charged_bytes, 1024);
    let mut tail = Box::pin(store.append_events(session, title(session, "tail".into())));
    assert!(poll!(&mut tail).is_pending());
    assert_eq!(store.write_queue_metrics().unwrap(), metrics);
    assert!(matches!(
        store.begin_transaction().await,
        Err(StoreError::StoreDegraded { .. })
    ));

    unlock(&mut external).await;
    assert_eq!(tail.await.unwrap()[0].seq, EventSeq(1));
    assert!(matches!(
        store.drain_for_exit(Duration::ZERO).await,
        ExitDrainReport::Recovered { .. }
    ));
    assert_eq!(
        store.file_blob(session, "blob").await.unwrap(),
        Some(content)
    );
    assert_eq!(store.health(), StoreHealth::Healthy);
}

// Step real SQLite event inserts one at a time without relying on disk speed.
async fn gate_writes(
    store: &SessionStore,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    gate_statement(
        store,
        "CREATE TRIGGER test_write_gate BEFORE INSERT ON event_log
         BEGIN SELECT NEW.payload = 'gate' COLLATE test_write_gate; END",
    )
    .await
}

async fn gate_statement(
    store: &SessionStore,
    trigger: &str,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (started_tx, started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let mut conn = store.writer_pool.acquire().await.unwrap();
    conn.lock_handle()
        .await
        .unwrap()
        .create_collation("test_write_gate", move |left, right| {
            let _ = started_tx.send(());
            let _ = release_rx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv();
            left.cmp(right)
        })
        .unwrap();
    sqlx::query(trigger).execute(&mut *conn).await.unwrap();
    drop(conn);

    (started_rx, release_tx)
}

#[tokio::test]
async fn steady_head_progress_can_outlast_the_write_timeout() {
    let timeout = Duration::from_secs(60);
    let (_db, store, mut viewer) = Db::open(timeout).await;
    let (mut started_rx, release_tx) = gate_writes(&store).await;

    let session = SessionId::new();
    let mut first = Box::pin(store.append_events(session, title(session, "first".into())));
    let mut second = Box::pin(store.append_events(session, title(session, "second".into())));
    assert!(poll!(&mut first).is_pending());
    tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(poll!(&mut second).is_pending());
    let mut barrier = Box::pin(store.begin_transaction());
    assert!(poll!(&mut barrier).is_pending());

    // Advance virtual time while each actual SQLite transaction is in flight.
    // Each head gets 40s; the tail and raw barrier see 80s from submission.
    for expected in [0_i64, 1] {
        if expected != 0 {
            tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
                .await
                .unwrap()
                .unwrap();
        }
        let committed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event_log")
            .fetch_one(&mut viewer)
            .await
            .unwrap();
        assert_eq!(committed, expected);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(40)).await;
        tokio::time::resume();
        assert_eq!(store.health(), StoreHealth::Healthy);
        assert!(poll!(&mut second).is_pending());
        assert!(poll!(&mut barrier).is_pending());
        release_tx.send(()).unwrap();
    }

    assert_eq!(first.await.unwrap()[0].seq, EventSeq(1));
    assert_eq!(second.await.unwrap()[0].seq, EventSeq(2));
    barrier.await.unwrap().rollback().await.unwrap();
    assert_eq!(
        store.drain_for_exit(Duration::ZERO).await,
        ExitDrainReport::Clean
    );
}

#[tokio::test]
async fn waiting_interactive_write_runs_between_raw_transactions() {
    let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let active = store.begin_transaction().await.unwrap();
    let mut raw = Box::pin(store.begin_transaction());
    assert!(poll!(&mut raw).is_pending());
    let session = SessionId::new();
    let mut interactive = Box::pin(
        store.append_interactive_event(session, title(session, "interactive".into()).remove(0)),
    );
    assert!(poll!(&mut interactive).is_pending());
    assert_eq!(store.write_queue_metrics().unwrap().depth, 1);
    active.rollback().await.unwrap();

    let (envelopes, next_raw) =
        tokio::time::timeout(WRITE_TIMEOUT, async { tokio::join!(interactive, raw) })
            .await
            .unwrap();
    let mut next_raw = next_raw.unwrap();
    let seq: i64 = sqlx::query_scalar("SELECT seq FROM event_log")
        .fetch_one(&mut *next_raw)
        .await
        .unwrap();
    assert_eq!(envelopes.unwrap()[0].seq.0, seq as u64);
    next_raw.rollback().await.unwrap();
}

#[tokio::test]
async fn raw_begin_times_out_on_external_lock_and_releases_writer() {
    let (_db, store, mut external) = Db::open(Duration::from_millis(100)).await;
    lock(&mut external).await;
    let result = tokio::time::timeout(Duration::from_secs(3), store.begin_transaction())
        .await
        .expect("raw acquisition exceeded its write timeout");
    assert!(result.unwrap_err().is_storage_fault());

    let session = SessionId::new();
    let queued = tokio::time::timeout(
        Duration::from_secs(3),
        store.append_events(session, title(session, "while locked".into())),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(store.health(), StoreHealth::Degraded { .. }));
    assert_eq!(queued[0].seq, EventSeq(1));
    unlock(&mut external).await;
    assert!(matches!(
        store.drain_for_exit(Duration::from_secs(3)).await,
        ExitDrainReport::Recovered { .. }
    ));
    store
        .begin_transaction()
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();
}

#[tokio::test]
async fn successful_head_restores_commit_acks_before_the_queue_empties() {
    let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let (mut started, release) = gate_writes(&store).await;
    let session = SessionId::new();
    let mut first = Box::pin(store.append_events(session, title(session, "head".into())));
    assert!(poll!(&mut first).is_pending());
    started.recv().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(WRITE_TIMEOUT + Duration::from_millis(1)).await;
    tokio::time::resume();
    first.await.unwrap();
    let old_tail = store
        .append_batch_ok(session, title(session, "acknowledged".into()))
        .await;

    release.send(()).unwrap();
    started.recv().await.unwrap();
    let mut new_tail =
        Box::pin(store.append_events(session, title(session, "post-recovery".into())));
    assert!(poll!(&mut new_tail).is_pending());
    assert_eq!(store.write_queue_metrics().unwrap().depth, 2);

    release.send(()).unwrap();
    started.recv().await.unwrap();
    assert_eq!(store.health(), StoreHealth::Healthy);
    assert_eq!(store.write_queue_metrics().unwrap().depth, 1);
    assert!(poll!(&mut new_tail).is_pending());
    release.send(()).unwrap();
    assert_eq!(new_tail.await.unwrap()[0].seq.0, old_tail[0].seq.0 + 1);
}

#[cfg(unix)]
#[tokio::test]
async fn permanent_halt_releases_raw_and_both_lanes_admission_waiters() {
    let (db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let active = store.begin_transaction().await.unwrap();
    let mut raw = Box::pin(store.begin_transaction());
    assert!(poll!(&mut raw).is_pending());
    let session = SessionId::new();
    let mut bulk: Vec<_> = (0..3)
        .map(|_| Box::pin(store.append_events(session, title(session, "x".repeat(1024)))))
        .collect();
    for request in &mut bulk {
        assert!(poll!(request).is_pending());
    }
    let mut interactive: Vec<_> = (0..=WriteQueue::INTERACTIVE_SLOTS)
        .map(|_| {
            Box::pin(store.append_interactive_event(
                session,
                Event::SessionPermissionModeSet {
                    session,
                    mode: "default".into(),
                },
            ))
        })
        .collect();
    for request in &mut interactive {
        assert!(poll!(request).is_pending());
    }
    assert_eq!(
        store.write_queue_metrics().unwrap().depth,
        WriteQueue::INTERACTIVE_SLOTS
    );
    std::fs::rename(db.0.join("test.db"), db.0.join("moved.db")).unwrap();
    let queue = store.write_queue.as_ref().unwrap();
    assert!(queue.check_disk_readable().is_err());

    tokio::time::timeout(WRITE_TIMEOUT, async {
        let results = futures::future::join(
            futures::future::join_all(bulk),
            futures::future::join_all(interactive),
        ).await;
        for result in results.0.into_iter().chain(results.1) {
            assert!(matches!(result, Err(StoreError::StoreDegraded { reason }) if reason.contains("missing")));
        }
        assert!(matches!(raw.await, Err(StoreError::StoreDegraded { .. })));
    }).await.unwrap();
    active.rollback().await.unwrap();
    assert!(matches!(
        store
            .append_events(session, title(session, "after halt".into()))
            .await,
        Err(StoreError::StoreDegraded { .. })
    ));
}

#[tokio::test]
async fn queued_sessions_share_one_commit_with_interactive_priority() {
    const BULK_OPS: u16 = 16;
    let (_db, store, mut external) = Db::open_with_ops(WRITE_TIMEOUT, BULK_OPS).await;
    sqlx::query(
        "CREATE TRIGGER reject_title BEFORE INSERT ON event_log
         WHEN NEW.payload LIKE '%reject-me%'
         BEGIN SELECT RAISE(ABORT, 'injected constraint failure'); END",
    )
    .execute(&mut external)
    .await
    .unwrap();
    let before = store.write_queue_metrics().unwrap().writer_groups;
    let mut sessions: Vec<_> = (0..BULK_OPS).map(|_| SessionId::new()).collect();
    sessions[3] = sessions[2];
    let mut bulk: Vec<_> = sessions
        .iter()
        .enumerate()
        .map(|(i, &session)| {
            let text = if i == 2 { "reject-me" } else { "bulk" };
            Box::pin(store.append_events(session, title(session, text.into())))
        })
        .collect();
    // Poll to admission before the writer can run on this single-thread runtime.
    for request in &mut bulk {
        assert!(poll!(request).is_pending());
    }
    let session = SessionId::new();
    let interactive =
        store.append_interactive_event(session, title(session, "interactive".into()).remove(0));
    let (interactive, bulk) = tokio::join!(interactive, futures::future::join_all(bulk));
    let interactive = interactive.unwrap();
    assert_eq!(interactive[0].seq, EventSeq(1));
    assert_eq!(store.replay(session).await.unwrap(), interactive);
    for (i, (session, result)) in sessions.into_iter().zip(bulk).enumerate() {
        match i {
            2 => assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("injected constraint failure")
            ),
            3 => assert!(matches!(result, Err(StoreError::InvalidEvent(_)))),
            _ => {
                let committed = result.unwrap();
                assert_eq!(committed[0].seq, EventSeq(2 + i as u64));
                assert_eq!(store.replay(session).await.unwrap(), committed);
                continue;
            }
        }
        assert!(store.replay(session).await.unwrap().is_empty());
    }
    assert_eq!(
        store.write_queue_metrics().unwrap().writer_groups - before,
        1
    );
}

#[tokio::test]
async fn savepoint_rolls_back_failed_creation_and_cascades_only_to_dependents() {
    let (_db, store, mut external) = Db::open_with_ops(WRITE_TIMEOUT, 4).await;
    sqlx::query(
        "CREATE TRIGGER reject_title BEFORE INSERT ON event_log
         WHEN NEW.payload LIKE '%reject-me%'
         BEGIN SELECT RAISE(ABORT, 'injected constraint failure'); END",
    )
    .execute(&mut external)
    .await
    .unwrap();
    let before = store.write_queue_metrics().unwrap().writer_groups;

    let parent = SessionId::new();
    let child = SessionId::new();
    let unrelated = SessionId::new();
    let mut rejected = Box::pin(store.append_events(
        parent,
        vec![
            crate::events::project_session(child, None, "test", "test", "/tmp"),
            title(parent, "reject-me".into()).remove(0),
        ],
    ));
    let mut root_dependent =
        Box::pin(store.append_events(parent, title(parent, "dependent".into())));
    let mut child_dependent = Box::pin(store.append_events(child, title(child, "orphan".into())));
    let mut other =
        Box::pin(store.append_events(unrelated, title(unrelated, "independent".into())));
    assert!(poll!(&mut rejected).is_pending());
    assert!(poll!(&mut root_dependent).is_pending());
    assert!(poll!(&mut child_dependent).is_pending());
    assert!(poll!(&mut other).is_pending());

    let (rejected, root_dependent, child_dependent, other) =
        tokio::join!(rejected, root_dependent, child_dependent, other);
    assert!(
        rejected
            .unwrap_err()
            .to_string()
            .contains("injected constraint failure")
    );
    for (result, session) in [(root_dependent, parent), (child_dependent, child)] {
        assert!(matches!(
            result,
            Err(StoreError::InvalidEvent(reason)) if reason.contains(&session.to_string())
        ));
    }
    let other = other.unwrap();
    assert_eq!(store.replay(unrelated).await.unwrap(), other);
    assert!(store.replay(parent).await.unwrap().is_empty());
    assert!(store.replay(child).await.unwrap().is_empty());
    let child_materialized: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session WHERE id = ?)")
            .bind(child.storage_key())
            .fetch_one(&mut external)
            .await
            .unwrap();
    assert!(!child_materialized);
    assert_eq!(store.health(), StoreHealth::Healthy);
    assert_eq!(
        store.write_queue_metrics().unwrap().writer_groups - before,
        1
    );
}

#[tokio::test]
async fn full_database_rolls_back_group_and_retries_in_order() {
    let (_db, store, mut external) = Db::open(WRITE_TIMEOUT).await;
    let pages: u32 = sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(&store.writer_pool)
        .await
        .unwrap();
    sqlx::query(&format!("PRAGMA max_page_count = {pages}"))
        .execute(&store.writer_pool)
        .await
        .unwrap();

    let first = SessionId::new();
    let second = SessionId::new();
    let content = vec![1; 1024 * 1024];
    let mut event = Box::pin(
        store.append_interactive_event(first, title(first, "before full".into()).remove(0)),
    );
    let mut blob = Box::pin(store.put_file_blob(second, "large", &content));
    assert!(poll!(&mut event).is_pending());
    assert!(poll!(&mut blob).is_pending());
    let (event, blob) = tokio::time::timeout(WRITE_TIMEOUT, async { tokio::join!(event, blob) })
        .await
        .unwrap();
    let event = event.unwrap();
    blob.unwrap();
    assert!(matches!(store.health(), StoreHealth::Degraded { reason } if reason.contains("full")));
    let events_on_disk: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event_log")
        .fetch_one(&mut external)
        .await
        .unwrap();
    assert_eq!(events_on_disk, 0);

    sqlx::query("PRAGMA max_page_count = 1073741823")
        .execute(&store.writer_pool)
        .await
        .unwrap();
    assert!(matches!(
        store.drain_for_exit(WRITE_TIMEOUT).await,
        ExitDrainReport::Recovered { .. }
    ));
    assert_eq!(store.replay(first).await.unwrap(), event);
    assert_eq!(
        store.file_blob(second, "large").await.unwrap(),
        Some(content)
    );
    let events_on_disk: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event_log")
        .fetch_one(&mut external)
        .await
        .unwrap();
    assert_eq!(events_on_disk, 1);
}

#[tokio::test]
async fn ambiguous_commit_verifies_landed_prefix_and_replays_suffix() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let a = SessionId::new();
    let b = SessionId::new();
    let mut first = Box::pin(store.append_events(a, title(a, "landed".into())));
    let mut second = Box::pin(store.append_events(b, title(b, "needs retry".into())));
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());

    let (first, second) = tokio::join!(first, second);
    let first = first.unwrap();
    let second = second.unwrap();
    assert!(matches!(store.health(), StoreHealth::Degraded { .. }));
    sqlx::query("INSERT INTO event_log (seq, session_id, payload, ts) VALUES (?, ?, ?, ?)")
        .bind(first[0].seq.0 as i64)
        .bind(a.storage_key())
        .bind(serde_json::to_string(&first[0].event).unwrap())
        .bind(first[0].ts_millis)
        .execute(&mut external)
        .await
        .unwrap();
    unlock(&mut external).await;

    assert!(matches!(
        store.drain_for_exit(WRITE_TIMEOUT).await,
        ExitDrainReport::Recovered { .. }
    ));
    assert_eq!(store.replay(a).await.unwrap(), first);
    assert_eq!(store.replay(b).await.unwrap(), second);
    assert_eq!(second[0].seq.0, first[0].seq.0 + 1);
}

#[tokio::test]
async fn ignore_and_rollback_triggers_reject_only_the_submission_and_its_dependents() {
    for action in ["IGNORE", "ROLLBACK, 'trigger rolled back the transaction'"] {
        let (_db, store, mut external) = Db::open_with_ops(WRITE_TIMEOUT, 4).await;
        let parent = SessionId::new();
        let child = SessionId::new();
        let independent = SessionId::new();
        let create = |session, parent| {
            crate::events::project_session(session, parent, "test", "test", "/tmp")
        };
        store.append_ok(parent, &create(parent, None)).await;
        sqlx::query(&format!(
            "CREATE TRIGGER reject_title BEFORE INSERT ON event_log
             WHEN NEW.payload LIKE '%reject-me%'
             BEGIN SELECT RAISE({action}); END"
        ))
        .execute(&mut external)
        .await
        .unwrap();

        let (prefix, rejected, dependent, created) = tokio::join!(
            store.append_events(independent, title(independent, "before failure".into())),
            store.append_events(parent, title(parent, "reject-me".into())),
            store.append_events(parent, title(parent, "dependent".into())),
            store.append_events(child, vec![create(child, Some(parent))]),
        );
        let error = rejected.unwrap_err();
        if action == "IGNORE" {
            assert!(
                matches!(error, StoreError::Sqlite(ref err) if matches!(err.source.downcast_ref::<sqlx::Error>(),Some(sqlx::Error::RowNotFound)))
            );
        } else {
            assert!(
                error
                    .to_string()
                    .contains("trigger rolled back the transaction")
            );
        }
        assert!(matches!(dependent, Err(StoreError::InvalidEvent(_))));
        assert_eq!(store.replay(parent).await.unwrap().len(), 1);
        assert_eq!(store.replay(child).await.unwrap(), created.unwrap());
        assert_eq!(store.replay(independent).await.unwrap(), prefix.unwrap());
        assert_eq!(store.health(), StoreHealth::Healthy);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_reducer_keeps_other_sessions_and_later_groups_publishable() {
    let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let first = SessionId::new();
    let second = SessionId::new();
    let third = SessionId::new();
    let entered = Arc::new(Notify::new());
    let (release, receiver) = std::sync::mpsc::channel();
    let gate = {
        let entered = Arc::clone(&entered);
        Box::new(move || {
            entered.notify_one();
            receiver.recv_timeout(WRITE_TIMEOUT).unwrap();
        })
    };
    store
        .set_stateful_reducers(vec![
            Gated::new("test/pause", 1, Some(gate)),
            Gated::new("test/peer", 1, None),
        ])
        .unwrap();
    for session in [first, second, third] {
        store
            .append_batch_ok(session, title(session, "old".into()))
            .await;
        assert_eq!(
            store
                .read_projection_shared(session)
                .await
                .unwrap()
                .session
                .title
                .as_deref(),
            Some("old")
        );
    }
    let baseline_bytes = store.projection_cache_bytes();
    let raw = store.begin_transaction().await.unwrap();
    let mut first_write = Box::pin(store.append_interactive_event(
        first,
        Event::Extension {
            session: first,
            bundle: "test/pause".into(),
            kind: "pause".into(),
            payload: serde_json::Value::Null,
        },
    ));
    let mut second_write = Box::pin(store.append_interactive_event(
        second,
        Event::Extension {
            session: second,
            bundle: "test/peer".into(),
            kind: "peer".into(),
            payload: serde_json::Value::Null,
        },
    ));
    assert!(poll!(&mut first_write).is_pending());
    assert!(poll!(&mut second_write).is_pending());
    raw.rollback().await.unwrap();
    tokio::time::timeout(WRITE_TIMEOUT, entered.notified())
        .await
        .unwrap();

    let queue = store.write_queue.as_ref().unwrap();
    assert!(queue.cached_base(first).is_none());
    let mut next_first = Box::pin(
        store.append_interactive_event(first, title(first, "same session".into()).remove(0)),
    );
    assert!(poll!(&mut next_first).is_pending());
    let other_writes = tokio::time::timeout(Duration::from_secs(1), async {
        let peer = (&mut second_write).await.unwrap();
        let core = store
            .append_batch_ok(third, title(third, "later group".into()))
            .await;
        (peer, core)
    })
    .await;
    let while_paused_bytes = store.projection_cache_bytes();
    let first_still_pending = poll!(&mut first_write).is_pending();
    let later_still_pending = poll!(&mut next_first).is_pending();
    release.send(()).unwrap();

    let (peer, core) =
        other_writes.expect("independent sessions published while the reducer waited");
    assert!(first_still_pending && later_still_pending);
    assert!(while_paused_bytes >= baseline_bytes);
    for (session, events) in [(second, peer), (third, core)] {
        let base = queue.cached_base(session).unwrap();
        assert_eq!(base.projection.last_seq, events[0].seq.0);
        assert_eq!(
            base.bytes,
            Some(crate::store::projection_size::projection_bytes(
                &base.projection
            ))
        );
    }
    let first_events = first_write.await.unwrap();
    let later_events = next_first.await.unwrap();
    assert!(first_events[0].seq.0 < later_events[0].seq.0);
    let base = queue.cached_base(first).unwrap();
    assert_eq!(base.projection.last_seq, later_events[0].seq.0);
    assert_eq!(
        base.projection.session.title.as_deref(),
        Some("same session")
    );
}

#[tokio::test]
async fn degraded_reducer_does_not_block_the_runtime_thread() {
    let (_db, store, mut external) = Db::open(Duration::from_millis(80)).await;
    let session = SessionId::new();
    let entered = Arc::new(Notify::new());
    let (release, receiver) = std::sync::mpsc::channel();
    let gate = {
        let entered = Arc::clone(&entered);
        Box::new(move || {
            entered.notify_one();
            receiver.recv_timeout(WRITE_TIMEOUT).unwrap();
        })
    };
    store
        .set_stateful_reducers(vec![Gated::new("test/ram", 1, Some(gate))])
        .unwrap();
    store
        .append_batch_ok(session, title(session, "base".into()))
        .await;
    store.read_projection_shared(session).await.unwrap();
    lock(&mut external).await;

    let write = tokio::spawn({
        let store = store.clone();
        async move {
            store
                .append_interactive_event(
                    session,
                    Event::Extension {
                        session,
                        bundle: "test/ram".into(),
                        kind: "pause".into(),
                        payload: serde_json::Value::Null,
                    },
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .expect("RAM reducer entered while SQLite could not write");
    assert!(store.write_queue.as_ref().unwrap().is_degraded());
    assert!(!write.is_finished());
    release.send(()).unwrap();
    write.await.unwrap().unwrap();
    unlock(&mut external).await;
    assert!(matches!(
        store.drain_for_exit(WRITE_TIMEOUT).await,
        ExitDrainReport::Recovered { .. }
    ));
}

/// Stateful reducer whose async apply never completes, like a hung native bundle.
struct Hung(Arc<Gated>);

impl crate::store::StatefulReducer for Hung {
    fn bundle_id(&self) -> &str {
        self.0.bundle_id()
    }
    fn schema_version(&self) -> u32 {
        self.0.schema_version()
    }
    fn observed_bundles(&self) -> &[String] {
        &[]
    }
    fn create_initial(&self, session: SessionId) -> Result<crate::store::ReducerState, StoreError> {
        self.0.create_initial(session)
    }
    fn restore_snapshot(
        &self,
        session: SessionId,
        seq: u64,
        json: &[u8],
    ) -> Result<crate::store::ReducerState, StoreError> {
        self.0.restore_snapshot(session, seq, json)
    }
    fn apply_batch(
        &self,
        base: crate::store::StateHandle,
        events: &[&Envelope],
    ) -> Result<crate::store::ReducerBatch, StoreError> {
        self.0.apply_batch(base, events)
    }
    fn snapshot(
        &self,
        handle: crate::store::StateHandle,
    ) -> Result<Arc<serde_json::value::RawValue>, StoreError> {
        self.0.snapshot(handle)
    }
    fn release_states(&self, _: &[crate::store::StateHandle]) {}
    fn apply_batch_async<'a>(
        &'a self,
        _: crate::store::StateHandle,
        _: &'a [&'a Envelope],
    ) -> futures::future::BoxFuture<'a, Result<crate::store::ReducerBatch, StoreError>> {
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn hung_reducer_publication_releases_acknowledgement_and_raw_barrier() {
    let write_timeout = Duration::from_millis(300);
    let (_db, store, _) = Db::open(write_timeout).await;
    let session = SessionId::new();
    store
        .set_stateful_reducers(vec![Arc::new(Hung(Gated::new("test/hung", 1, None)))])
        .unwrap();
    store
        .append_batch_ok(session, title(session, "base".into()))
        .await;
    // A cached fold makes the extension publish through the reducer.
    store.read_projection_shared(session).await.unwrap();
    tokio::time::timeout(write_timeout * 10, async {
        store
            .append_batch_ok(
                session,
                vec![Event::Extension {
                    session,
                    bundle: "test/hung".into(),
                    kind: "hang".into(),
                    payload: serde_json::Value::Null,
                }],
            )
            .await;
        store
            .begin_transaction()
            .await
            .unwrap()
            .rollback()
            .await
            .unwrap();
    })
    .await
    .expect("a hung reducer held the acknowledgement or the raw barrier");
}

/// Stateful reducer that rejects batches holding a `reject` event, and with
/// `restore` every snapshot restore.
struct Failing {
    gated: Arc<Gated>,
    restore: bool,
}

impl crate::store::StatefulReducer for Failing {
    fn bundle_id(&self) -> &str {
        self.gated.bundle_id()
    }
    fn schema_version(&self) -> u32 {
        self.gated.schema_version()
    }
    fn observed_bundles(&self) -> &[String] {
        &[]
    }
    fn create_initial(&self, session: SessionId) -> Result<crate::store::ReducerState, StoreError> {
        self.gated.create_initial(session)
    }
    fn restore_snapshot(
        &self,
        session: SessionId,
        seq: u64,
        json: &[u8],
    ) -> Result<crate::store::ReducerState, StoreError> {
        if self.restore {
            return Err(StoreError::Reducer("test/broken: restore rejected".into()));
        }
        self.gated.restore_snapshot(session, seq, json)
    }
    fn apply_batch(
        &self,
        base: crate::store::StateHandle,
        events: &[&Envelope],
    ) -> Result<crate::store::ReducerBatch, StoreError> {
        if events
            .iter()
            .any(|env| matches!(&env.event, Event::Extension { kind, .. } if kind == "reject"))
        {
            return Err(StoreError::Reducer("test/broken: batch rejected".into()));
        }
        self.gated.apply_batch(base, events)
    }
    fn snapshot(
        &self,
        handle: crate::store::StateHandle,
    ) -> Result<Arc<serde_json::value::RawValue>, StoreError> {
        self.gated.snapshot(handle)
    }
    fn release_states(&self, _: &[crate::store::StateHandle]) {}
}

/// A working `test/ok` reducer and a `Failing` `test/broken` reducer.
fn failing_reducers(restore: bool) -> Vec<Arc<dyn crate::store::StatefulReducer>> {
    vec![
        Gated::new("test/ok", 1, None),
        Arc::new(Failing {
            gated: Gated::new("test/broken", 1, None),
            restore,
        }),
    ]
}

/// A store that snapshots after every event, with [`failing_reducers`].
async fn open_with_failing_reducer(restore: bool) -> (Db, SessionStore) {
    let (db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let store = store.with_projection_snapshot_interval(1);
    store
        .set_stateful_reducers(failing_reducers(restore))
        .unwrap();
    (db, store)
}

/// The title, then one `tick` for each reducer.
fn core_and_ticks(session: SessionId) -> Vec<Event> {
    let mut events = title(session, "core".into());
    events.extend(["test/ok", "test/broken"].map(|bundle| extension(session, bundle, "tick")));
    events
}

fn extension(session: SessionId, bundle: &str, kind: &str) -> Event {
    crate::events::extension(session, bundle.into(), kind.into(), serde_json::Value::Null)
}

async fn snapshot_seq(store: &SessionStore, session: SessionId) -> Option<u64> {
    sqlx::query_scalar::<_, i64>("SELECT last_seq FROM projection_snapshot WHERE session_id = ?")
        .bind(session.storage_key())
        .fetch_optional(&store.read_pool)
        .await
        .unwrap()
        .map(|seq| seq as u64)
}

/// Reads the projection, which must keep the core and `test/ok` but not `test/broken`.
async fn assert_degraded_read(store: &SessionStore, session: SessionId, last_seq: u64) {
    let projection = store.read_projection_shared(session).await.unwrap();
    assert_eq!(projection.last_seq, last_seq);
    assert_eq!(projection.session.title.as_deref(), Some("core"));
    assert!(projection.extensions.contains_key("test/ok"));
    assert!(!projection.extensions.contains_key("test/broken"));
    assert!(
        store
            .write_queue
            .as_ref()
            .unwrap()
            .cached_base(session)
            .is_none()
    );
}

#[tokio::test]
async fn failing_reducer_omits_owner_on_read_and_drops_cached_fold_on_publish() {
    let (_db, store) = open_with_failing_reducer(false).await;

    let cold_session = SessionId::new();
    let mut events = title(cold_session, "core".into());
    events.push(extension(cold_session, "test/ok", "tick"));
    events.push(extension(cold_session, "test/broken", "reject"));
    let last_seq = store.append_events(cold_session, events).await.unwrap()[2]
        .seq
        .0;
    for _ in 0..2 {
        assert_degraded_read(&store, cold_session, last_seq).await;
    }
    assert_eq!(snapshot_seq(&store, cold_session).await, None);

    let warm_session = SessionId::new();
    let healthy = store
        .append_batch_ok(warm_session, core_and_ticks(warm_session))
        .await[2]
        .seq
        .0;
    // The healthy fold is cached and snapshotted with the `test/broken` state,
    // so the rejected extension publishes through the reducers.
    let projection = store.read_projection_shared(warm_session).await.unwrap();
    assert!(projection.extensions.contains_key("test/broken"));
    assert_eq!(snapshot_seq(&store, warm_session).await, Some(healthy));
    let rejected = store
        .append_batch_ok(
            warm_session,
            vec![extension(warm_session, "test/broken", "reject")],
        )
        .await[0]
        .seq
        .0;
    assert!(
        store
            .write_queue
            .as_ref()
            .unwrap()
            .cached_base(warm_session)
            .is_none()
    );
    assert_eq!(snapshot_seq(&store, warm_session).await, Some(healthy));
    // The refold restores `test/broken` from the snapshot before it fails.
    assert_degraded_read(&store, warm_session, rejected).await;
}

#[tokio::test]
async fn unrestorable_reducer_snapshot_refolds_the_whole_log() {
    let (_db, store) = open_with_failing_reducer(true).await;
    let session = SessionId::new();
    let last_seq = store
        .append_batch_ok(session, core_and_ticks(session))
        .await[2]
        .seq
        .0;
    store.read_projection_shared(session).await.unwrap();
    assert_eq!(snapshot_seq(&store, session).await, Some(last_seq));
    // Same signature with an empty cache: the next read loads the snapshot.
    store.set_stateful_reducers(failing_reducers(true)).unwrap();
    let projection = store.read_projection_shared(session).await.unwrap();
    assert_eq!(projection.last_seq, last_seq);
    assert_eq!(projection.session.title.as_deref(), Some("core"));
    assert!(projection.extensions.contains_key("test/ok"));
    assert!(projection.extensions.contains_key("test/broken"));
}

#[tokio::test]
async fn causal_rejection_ends_at_the_group_cap() {
    let (_db, store, mut external) =
        Db::open_with_ops(WRITE_TIMEOUT, (WriteQueue::GROUP_LIMIT + 1) as u16).await;
    sqlx::query(
        "CREATE TRIGGER reject_title BEFORE INSERT ON event_log
         WHEN NEW.payload LIKE '%reject-me%'
         BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
    )
    .execute(&mut external)
    .await
    .unwrap();
    let session = SessionId::new();
    let unrelated = SessionId::new();
    let submissions = (0..=WriteQueue::GROUP_LIMIT).map(|i| match i {
        0 => store.append_events(session, title(session, "reject-me".into())),
        1 | WriteQueue::GROUP_LIMIT => {
            store.append_events(session, title(session, "dependent".into()))
        }
        _ => store.append_events(unrelated, title(unrelated, "independent".into())),
    });
    let mut results = tokio::task::unconstrained(futures::future::join_all(submissions))
        .await
        .into_iter();
    assert!(results.next().unwrap().is_err());
    assert!(matches!(
        results.next().unwrap(),
        Err(StoreError::InvalidEvent(_))
    ));
    let later_group = results.last().unwrap().unwrap();
    assert_eq!(
        later_group[0].seq,
        EventSeq(WriteQueue::GROUP_LIMIT as u64 + 1)
    );
    assert_eq!(store.replay(session).await.unwrap(), later_group);
}

#[tokio::test]
async fn wal_ceiling_with_overlapping_read_pools() {
    exercise_wal_ceiling(0..2).await;
}

#[tokio::test]
#[ignore = "30-minute WAL ceiling acceptance run"]
async fn sustained_wal_ceiling_with_overlapping_read_pools() {
    let deadline = Instant::now() + Duration::from_secs(30 * 60);
    exercise_wal_ceiling(std::iter::repeat(()).take_while(|_| Instant::now() < deadline)).await;
}

async fn exercise_wal_ceiling(rounds: impl Iterator) {
    let (_db, store, reader) = open_with_small_wal().await;
    let queue = store.write_queue.as_ref().unwrap();
    let wal_path = queue.database().with_extension("db-wal");
    let wal_bytes = || std::fs::metadata(&wal_path).unwrap().len();
    let session = SessionId::new();

    for _ in rounds {
        let mut local = store.read_pool.begin().await.unwrap();
        sqlx::query("SELECT * FROM event_log LIMIT 1")
            .fetch_optional(&mut *local)
            .await
            .unwrap();
        store
            .append_batch_ok(session, title(session, "start".into()))
            .await;
        let mut remote = reader.read_pool.begin().await.unwrap();
        sqlx::query("SELECT * FROM event_log LIMIT 1")
            .fetch_optional(&mut *remote)
            .await
            .unwrap();

        let mut writes = 0;
        while !queue.wal_needs_truncate() {
            let (append, fold, replay) = tokio::join!(
                store.append_events(session, title(session, "x".repeat(16 * 1024))),
                reader.read_projection(session),
                store.replay_page(session, 0, 1),
            );
            append.unwrap();
            fold.unwrap();
            replay.unwrap();
            assert!(wal_bytes() < wal::TEST_CEILING);
            writes += 1;
            assert!(
                writes <= 40,
                "pinned readers should force checkpoint pressure"
            );
        }
        // Crossing the soft watermark still leaves room for a small commit
        // even while both readers keep their original snapshots.
        let committed = tokio::time::timeout(
            Duration::from_secs(1),
            store.append_events(session, title(session, "after".into())),
        )
        .await
        .expect("soft WAL pressure stalled a write with space remaining")
        .unwrap();
        assert_eq!(store.health(), StoreHealth::Healthy);
        assert_eq!(
            reader.replay(session).await.unwrap().last(),
            committed.last()
        );
        assert!(wal_bytes() < wal::TEST_CEILING);

        local.rollback().await.unwrap();
        remote.rollback().await.unwrap();
        let _writer = store.writer_pool.acquire().await.unwrap();
        queue.checkpointer().prepare_write(true).await.unwrap();
        assert!(wal_bytes() < wal::TEST_CEILING / 4);
        assert_eq!(store.health(), StoreHealth::Healthy);
    }
}

#[tokio::test]
async fn raw_wal_ceiling_recovers_after_reader_releases_snapshot() {
    for spill in [false, true] {
        let (_db, store, reader) = open_with_small_wal().await;
        let snapshot = pin_wal_snapshot(&store, &reader).await;
        let session = SessionId::new();
        store
            .put_file_blob(session, "seed", &[1; 280 * 1024])
            .await
            .unwrap();
        let queue = store.write_queue.as_ref().unwrap();
        assert!(!queue.wal_needs_truncate());

        let put = || {
            sqlx::query(
                "INSERT INTO file_blob (session_id, hash, size, content)
                 VALUES (?, 'raw', 290 * 1024, zeroblob(290 * 1024))",
            )
            .bind(session.storage_key())
        };
        let mut tx = store.begin_transaction().await.unwrap();
        if spill {
            sqlx::query("PRAGMA cache_size = 8")
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        let error = match put().execute(&mut *tx).await {
            Ok(_) => {
                assert!(!spill, "expected a WAL spill before COMMIT");
                tx.commit().await.unwrap_err()
            }
            Err(error) => {
                assert!(spill, "expected to reach COMMIT before hitting the ceiling");
                drop(tx);
                sqlite(error)
            }
        };
        assert!(wal::hit_ceiling(&error), "{error:?}");
        snapshot.rollback().await.unwrap();

        let mut retry = store.begin_transaction().await.unwrap();
        put().execute(&mut *retry).await.unwrap();
        retry.commit().await.unwrap();
        assert_eq!(
            store
                .file_blob(session, "raw")
                .await
                .unwrap()
                .unwrap()
                .len(),
            290 * 1024
        );
        assert_eq!(store.health(), StoreHealth::Healthy);
    }
}

#[tokio::test]
async fn wal_split_dynamic_group_keeps_sqlite_order_numbering() {
    // `g` is a guarded op. A halved group commits its first half; the suffix
    // must continue the SQLite sequence whether or not a guarded op remains.
    for kinds in ["abgc", "gabc", "gabcg"] {
        let seqs = split_group_seqs(kinds).await;
        assert!(
            seqs.windows(2).all(|pair| pair[1] == pair[0] + 1),
            "{kinds}: {seqs:?}"
        );
    }
}

/// Queue large appends in `kinds` order behind a held head so they form one
/// group too large for the WAL, and return each op's first sequence.
async fn split_group_seqs(kinds: &str) -> Vec<u64> {
    use crate::store::GuardedAppend;

    let (_db, store, _reader) = open_with_small_wal().await;
    let queue = store.write_queue.as_ref().unwrap();
    let mut external =
        SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(queue.database()))
            .await
            .unwrap();
    let session = SessionId::new();
    const { assert!(crate::store::wal::TEST_CEILING < 4 * 150 * 1024) };

    lock(&mut external).await;
    let other = SessionId::new();
    let mut head = Box::pin(store.append_events(other, title(other, "head".into())));
    assert!(poll!(&mut head).is_pending());
    tokio::time::timeout(WRITE_TIMEOUT, async {
        while queue.queued_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut group = Box::pin(futures::future::join_all(kinds.chars().map(|kind| {
        let events = title(session, format!("{kind}{}", "x".repeat(150 * 1024)));
        let store = &store;
        async move {
            if kind == 'g' {
                let events = events.into_iter().map(|event| (session, event)).collect();
                store
                    .append_guarded(GuardedAppend {
                        events,
                        ..GuardedAppend::default()
                    })
                    .await
                    .map(|(envelopes, _)| envelopes)
            } else {
                store.append_events(session, events).await
            }
        }
    })));
    tokio::time::timeout(WRITE_TIMEOUT, async {
        while queue.waiting_bulk() < kinds.len() {
            assert!(poll!(&mut group).is_pending());
        }
    })
    .await
    .unwrap();
    unlock(&mut external).await;
    head.await.unwrap();

    let results = tokio::time::timeout(Duration::from_secs(10), group)
        .await
        .unwrap_or_else(|_| panic!("{kinds}: split group stalled"));
    assert_eq!(store.health(), StoreHealth::Healthy, "{kinds}");
    results
        .into_iter()
        .map(|envelopes| envelopes.unwrap()[0].seq.0)
        .collect()
}

#[tokio::test]
async fn pinned_reader_does_not_ram_ack_oversized_or_many_blob_writes() {
    let write_timeout = Duration::from_millis(80);

    // 1. Single oversized and near-limit blob payloads.
    {
        let (_db, store, reader) = open_with_small_wal_and_timeout(write_timeout).await;
        let snapshot = pin_wal_snapshot(&store, &reader).await;
        let session = SessionId::new();
        store
            .put_file_blob(session, "seed", &[1; 400 * 1024])
            .await
            .unwrap();
        let queue = store.write_queue.as_ref().unwrap();
        assert!(queue.wal_needs_truncate());

        let oversized = vec![1; wal::TEST_CEILING as usize];
        let error = tokio::time::timeout(
            write_timeout,
            store.put_file_blob(session, "oversized", &oversized),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(error, StoreError::WalPayloadTooLarge { ceiling } if ceiling == wal::TEST_CEILING)
        );
        assert_eq!(store.write_queue_metrics().unwrap().depth, 0);
        assert_eq!(store.health(), StoreHealth::Healthy);

        let near_limit = vec![1; wal::TEST_CEILING as usize - 1024];
        let mut pending = Box::pin(store.put_file_blob(session, "near-limit", &near_limit));
        assert!(
            tokio::time::timeout(write_timeout * 2, &mut pending)
                .await
                .is_err()
        );
        assert_eq!(store.file_blob(session, "near-limit").await.unwrap(), None);
        snapshot.rollback().await.unwrap();

        let error = pending.await.unwrap_err();
        assert!(
            matches!(error, StoreError::WalPayloadTooLarge { ceiling } if ceiling == wal::TEST_CEILING)
        );
        assert!(!queue.accepts_in_memory());
        assert_eq!(store.health(), StoreHealth::Healthy);
        store.put_file_blob(session, "small", b"ok").await.unwrap();
        assert!(matches!(
            store.drain_for_exit(READ_TIMEOUT).await,
            ExitDrainReport::Recovered { .. }
        ));
        assert_eq!(
            reader.file_blob(session, "small").await.unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        assert_eq!(store.health(), StoreHealth::Healthy);
        assert_eq!(store.write_queue_metrics().unwrap().depth, 0);
    }

    // 2. Many small blobs whose B-tree leaf splits + WAL frames exceed TEST_CEILING.
    {
        let (_db, store, reader) = open_with_small_wal_and_timeout(write_timeout).await;
        let snapshot = pin_wal_snapshot(&store, &reader).await;
        let session = SessionId::new();
        store
            .put_file_blob(session, "seed", &[1; 400 * 1024])
            .await
            .unwrap();
        let queue = store.write_queue.as_ref().unwrap();
        assert!(queue.wal_needs_truncate());

        let blobs: Vec<(String, Vec<u8>)> = (0u64..205)
            .map(|i| {
                let mixed = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (i.rotate_left(27));
                (format!("{mixed:016x}{i:048x}"), vec![b'b'; 1150])
            })
            .collect();
        let raw_bytes: usize = blobs.iter().map(|(h, c)| h.len() + c.len()).sum();
        assert!(raw_bytes < (wal::TEST_CEILING as usize) / 2);

        let mut pending = Box::pin(store.append_events_with_blobs(session, &blobs, Vec::new()));
        assert!(
            tokio::time::timeout(write_timeout * 2, &mut pending)
                .await
                .is_err(),
            "many-row batch must wait for durable result instead of RAM ack"
        );
        snapshot.rollback().await.unwrap();

        let error = pending.await.unwrap_err();
        assert!(
            matches!(error, StoreError::WalPayloadTooLarge { ceiling } if ceiling == wal::TEST_CEILING),
            "expected WalPayloadTooLarge, got {error:?}"
        );
        assert!(!queue.accepts_in_memory());
        assert_eq!(store.health(), StoreHealth::Healthy);
        store.put_file_blob(session, "after", b"ok").await.unwrap();
        // A later small write may be acknowledged in memory on a slow disk.
        // Check the independent reader only after the queue has drained.
        assert!(matches!(
            store.drain_for_exit(READ_TIMEOUT).await,
            ExitDrainReport::Recovered { .. }
        ));
        assert_eq!(store.write_queue_metrics().unwrap().depth, 0);
        assert_eq!(
            reader.file_blob(session, "after").await.unwrap().as_deref(),
            Some(b"ok".as_slice())
        );
        assert_eq!(store.health(), StoreHealth::Healthy);
    }
}

async fn pin_wal_snapshot(
    store: &SessionStore,
    reader: &SessionStore,
) -> Transaction<'static, Sqlite> {
    let writer = store.writer_pool.acquire().await.unwrap();
    store
        .write_queue
        .as_ref()
        .unwrap()
        .checkpointer()
        .prepare_write(true)
        .await
        .unwrap();
    drop(writer);
    let mut snapshot = reader.read_pool.begin().await.unwrap();
    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM file_blob")
        .fetch_one(&mut *snapshot)
        .await
        .unwrap();
    snapshot
}

#[tokio::test]
async fn healthy_read_deadline_interrupts_sqlite_and_releases_snapshot() {
    let (_db, store, _reader) = open_with_small_wal().await;
    let session = SessionId::new();
    store
        .append_batch_ok(session, title(session, "before".into()))
        .await;
    let result = store
        .run_read_bounded("long_select", async |conn| {
            let mut tx = conn.begin().await.map_err(sqlite)?;
            sqlx::query(
            "WITH RECURSIVE n(i) AS (VALUES (0) UNION ALL SELECT i+1 FROM n WHERE i < 1000000000)
             SELECT sum(i) FROM n CROSS JOIN event_log",
        )
        .fetch_one(&mut *tx)
        .await.map_err(sqlite)?;
            tx.commit().await.map_err(sqlite)?;
            Ok(())
        })
        .await;
    assert!(
        matches!(result, Err(StoreError::StorageTimeout { operation: "long_select", timeout })
        if timeout == store.read_timeout())
    );
    let queue = store.write_queue.as_ref().unwrap();
    store
        .append_batch_ok(session, title(session, "after".into()))
        .await;
    let _writer = store.writer_pool.acquire().await.unwrap();
    queue.checkpointer().prepare_write(true).await.unwrap();
    assert_eq!(store.health(), StoreHealth::Healthy);
}

#[tokio::test]
async fn off_path_checkpoint_and_clean_shutdown() {
    let (_db, store, reader) = open_with_small_wal().await;
    let queue = store.write_queue.as_ref().unwrap();
    let checkpointer = Arc::downgrade(queue.checkpointer());
    let db_path = queue.database().to_owned();
    let mut writer = store.writer_pool.acquire().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA wal_autocheckpoint")
            .fetch_one(&mut *writer)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("PRAGMA journal_size_limit")
            .fetch_one(&mut *writer)
            .await
            .unwrap(),
        (wal::TEST_CEILING / 4) as i64
    );
    queue.checkpointer().prepare_write(true).await.unwrap();
    let initial = std::fs::metadata(&db_path).unwrap().len();
    drop(writer);

    store
        .put_file_blob(SessionId::new(), "blob", &[1; 96 * 1024])
        .await
        .unwrap();
    // Even while the writer checkout is unavailable, PASSIVE must copy the
    // committed blob pages to the main database.
    let writer = store.writer_pool.acquire().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while std::fs::metadata(&db_path).unwrap().len() <= initial {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(writer);
    assert_eq!(
        store.drain_for_exit(Duration::ZERO).await,
        ExitDrainReport::Clean
    );
    drop(reader);
    drop(store);
    tokio::time::timeout(Duration::from_secs(3), async {
        while checkpointer.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn open_with_small_wal() -> (Db, SessionStore, SessionStore) {
    open_with_small_wal_and_timeout(WRITE_TIMEOUT).await
}

async fn open_with_small_wal_and_timeout(
    write_timeout: Duration,
) -> (Db, SessionStore, SessionStore) {
    let guard = crate::store::file_store_test_lock().await;
    let db = Db(
        std::env::temp_dir().join(format!("hya-wal-{}", SessionId::new())),
        guard,
    );
    std::fs::create_dir(&db.0).unwrap();
    let path = db.0.join("test.db");
    let path = path.to_str().unwrap();
    let store = SessionStore::connect_file(
        crate::store::database_paths(path).unwrap().unwrap(),
        None,
        true,
        write_timeout,
        Duration::from_millis(300),
        WriteQueueConfig::default(),
        wal::TEST_CEILING,
    )
    .await
    .unwrap();
    let reader = SessionStore::connect_read_only(path).await.unwrap();
    (db, store, reader)
}

#[tokio::test]
async fn durable_guards_isolate_conflicts_without_a_raw_barrier_or_sequence_gaps() {
    use crate::store::{ClaimRequest, GuardedAppend};

    let (_db, store, mut external) = Db::open_with_ops(WRITE_TIMEOUT, 16).await;
    let session = SessionId::new();
    let extension = crate::events::extension(
        session,
        "test".into(),
        "registered".into(),
        serde_json::json!({}),
    );
    let (first, _) = store.append_event(session, &extension).await.unwrap();
    let old_projection = store.read_projection_shared(session).await.unwrap();
    let (last, _) = store
        .append_ok(session, &title(session, "last".into()).remove(0))
        .await;
    let new_projection = store.read_projection_shared(session).await.unwrap();
    let signature = store.projections.signature();
    let old_snapshot = old_projection.encode_snapshot_with(&signature).unwrap();
    let new_snapshot = new_projection.encode_snapshot_with(&signature).unwrap();
    let claim = store
        .acquire_bundle_claim("test", "active", "owner", None, None)
        .await
        .unwrap();
    let mut stale = claim.clone();
    stale.epoch += 1;
    store
        .put_scoped_bundle_state("test", "", "state", b"before", Some(0))
        .await
        .unwrap();

    let request = |key: &str| ClaimRequest {
        bundle: "test".into(),
        claim_key: key.to_owned(),
        owner: "owner".into(),
        ttl_ms: None,
        metadata: serde_json::Value::Null,
    };
    let event = |text: &str| (session, title(session, text.into()).remove(0));
    let queue = store.write_queue.as_ref().unwrap();
    let before = queue.metrics();

    // Use an external SQLite writer to hold the head while the full next group is admitted.
    lock(&mut external).await;
    let other = SessionId::new();
    let mut head = Box::pin(store.append_events(other, title(other, "head".into())));
    assert!(poll!(&mut head).is_pending());
    tokio::time::timeout(WRITE_TIMEOUT, async {
        while queue.queued_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mut pending = Box::pin(async {
        tokio::join!(
            store.append_guarded(GuardedAppend {
                fence: Some(stale.clone()),
                events: vec![event("stale fence")],
                ..GuardedAppend::default()
            }),
            store.append_guarded(GuardedAppend {
                expect: vec![(session, first)],
                events: vec![event("stale sequence")],
                ..GuardedAppend::default()
            }),
            store.append_guarded(GuardedAppend {
                acquire: vec![request("atomic"), request("active")],
                events: vec![event("conflicting acquisition")],
                ..GuardedAppend::default()
            }),
            store.put_scoped_bundle_state("test", "", "state", b"conflicting CAS", Some(0)),
            store.append_guarded(GuardedAppend {
                events: vec![event("failed release")],
                blobs: vec![(session, "failed".into(), b"failed".to_vec())],
                release: vec![stale.clone()],
                ..GuardedAppend::default()
            }),
            store.append_guarded(GuardedAppend {
                fence: Some(claim.clone()),
                expect: vec![(session, last)],
                acquire: vec![request("atomic")],
                events: vec![event("accepted")],
                blobs: vec![(session, "kept".into(), b"kept".to_vec())],
                release: vec![claim.clone()],
            }),
            store.put_scoped_bundle_state("test", "", "state", b"after", Some(1)),
            queue.persist_snapshot(session, last.0, new_snapshot),
            queue.persist_snapshot(session, first.0, old_snapshot),
            store.append_guarded(GuardedAppend {
                events: vec![event("sibling")],
                ..GuardedAppend::default()
            }),
        )
    });
    assert!(poll!(&mut pending).is_pending());
    assert_eq!(queue.metrics().depth, 11);
    // This lookup completes even while SQLite's writer reservation is held.
    let matches = tokio::time::timeout(
        WRITE_TIMEOUT,
        store.find_sessions_with_extension_event("test", "registered"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(matches, vec![session]);
    unlock(&mut external).await;

    let head_seq = head.await.unwrap()[0].seq.0;
    let (fence, expect, acquire, cas, release, accepted, updated, new, old, sibling) =
        pending.await;
    assert!(matches!(fence, Err(StoreError::StaleBundleClaim { .. })));
    assert!(matches!(expect, Err(StoreError::StaleSessionSeq { actual, .. }) if actual == last.0));
    assert!(
        matches!(acquire, Err(StoreError::BundleClaimConflict { claim_key, .. }) if claim_key == "active")
    );
    assert!(matches!(cas, Err(StoreError::BundleStateConflict { .. })));
    assert!(matches!(release, Err(StoreError::StaleBundleClaim { .. })));
    let (accepted, claims) = accepted.unwrap();
    assert_eq!(claims[0].epoch, 1, "partial acquisition must roll back");
    assert_eq!(accepted[0].seq.0, head_seq + 1);
    assert_eq!(sibling.unwrap().0[0].seq.0, head_seq + 2);
    assert_eq!(updated.unwrap().version, 2);
    new.unwrap();
    old.unwrap();
    assert_eq!(store.file_blob(session, "failed").await.unwrap(), None);
    assert_eq!(
        store.file_blob(session, "kept").await.unwrap().as_deref(),
        Some(&b"kept"[..])
    );
    assert!(
        store
            .get_bundle_claim_at("test", "active", hya_domain::domain::now_millis())
            .await
            .unwrap()
            .is_none()
    );
    let snapshot_seq: i64 =
        sqlx::query_scalar("SELECT last_seq FROM projection_snapshot WHERE session_id = ?")
            .bind(session.storage_key())
            .fetch_one(&store.read_pool)
            .await
            .unwrap();
    assert_eq!(snapshot_seq as u64, last.0);
    assert_eq!(
        store
            .read_projection_shared(session)
            .await
            .unwrap()
            .last_seq,
        head_seq + 2
    );

    let after = queue.metrics();
    assert_eq!(after.raw_tx_requests, before.raw_tx_requests);
    assert_eq!(after.raw_tx_wait, before.raw_tx_wait);
    assert_eq!(after.writer_groups - before.writer_groups, 2);
    assert_eq!(after.durable_ops - before.durable_ops, 10);
    assert_eq!(after.snapshot_upserts - before.snapshot_upserts, 1);
    assert!(after.auxiliary_time > before.auxiliary_time);
    drop((store, external, _db));

    // Alternating unguarded and guarded appends share one commit across a rejected guard.
    {
        let (_db, store, mut external) = Db::open_with_ops(WRITE_TIMEOUT, 16).await;
        let session = SessionId::new();
        let other = SessionId::new();
        let queue = store.write_queue.as_ref().unwrap();
        let before = queue.metrics();
        lock(&mut external).await;
        let mut head = Box::pin(store.append_events(other, title(other, "head".into())));
        assert!(poll!(&mut head).is_pending());
        tokio::time::timeout(WRITE_TIMEOUT, async {
            while queue.queued_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let guarded = |expect, text: &str| GuardedAppend {
            expect: vec![(session, EventSeq(expect))],
            events: vec![(session, title(session, text.into()).remove(0))],
            ..GuardedAppend::default()
        };
        let mut group = Box::pin(async {
            tokio::join!(
                store.append_events(session, title(session, "first".into())),
                store.append_guarded(guarded(0, "rejected")),
                store.append_events(session, title(session, "second".into())),
                store.append_guarded(guarded(3, "guarded")),
                store.append_events(session, title(session, "last".into())),
            )
        });
        assert!(poll!(&mut group).is_pending());
        assert_eq!(queue.metrics().depth, 6);
        unlock(&mut external).await;

        assert_eq!(head.await.unwrap()[0].seq, EventSeq(1));
        let (first, rejected, second, guarded, last) = group.await;
        assert!(matches!(
            rejected,
            Err(StoreError::StaleSessionSeq { actual: 2, .. })
        ));
        let envelopes = [
            first.unwrap(),
            second.unwrap(),
            guarded.unwrap().0,
            last.unwrap(),
        ]
        .concat();
        assert_eq!(
            envelopes.iter().map(|env| env.seq.0).collect::<Vec<_>>(),
            [2, 3, 4, 5]
        );
        assert_eq!(queue.metrics().writer_groups - before.writer_groups, 2);
        assert_eq!(store.replay(session).await.unwrap(), envelopes);
        let mut expected = Projection::default();
        for envelope in &envelopes {
            expected.apply(envelope);
        }
        assert_eq!(
            *store.read_projection_shared(session).await.unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn bulk_submission_times_out_at_a_held_raw_barrier() {
    let (_db, store, _external) = Db::open(WRITE_TIMEOUT).await;
    let raw = store.begin_transaction().await.unwrap();
    let session = SessionId::new();
    let mut append = Box::pin(store.append_events(session, title(session, "blocked".into())));
    tokio::time::pause();
    assert!(poll!(&mut append).is_pending());
    tokio::time::advance(WriteQueue::RAW_TIMEOUT).await;
    let result = append.await;
    tokio::time::resume();
    assert!(matches!(
        result,
        Err(StoreError::StorageTimeout {
            operation: "write_queue_raw_barrier",
            timeout: WriteQueue::RAW_TIMEOUT
        })
    ));
    assert_eq!(store.health(), StoreHealth::Healthy);
    assert_eq!(store.write_queue_metrics().unwrap().depth, 0);
    raw.rollback().await.unwrap();
    let accepted = store
        .append_batch_ok(session, title(session, "accepted".into()))
        .await;
    assert_eq!(accepted[0].seq, EventSeq(1));
}

#[tokio::test]
async fn extension_lookup_refuses_a_degraded_disk_only_view() {
    let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let (mut started, release) = gate_writes(&store).await;
    let session = SessionId::new();
    let event = crate::events::extension(
        session,
        "test".into(),
        "pending".into(),
        serde_json::Value::Null,
    );
    let mut append = Box::pin(store.append_event(session, &event));
    assert!(poll!(&mut append).is_pending());
    tokio::time::timeout(WRITE_TIMEOUT, started.recv())
        .await
        .unwrap()
        .unwrap();
    tokio::time::pause();
    tokio::time::advance(WRITE_TIMEOUT).await;
    tokio::time::resume();
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(500), append)
            .await
            .unwrap()
            .unwrap()
            .0,
        EventSeq(1)
    );
    assert!(matches!(
        store
            .find_sessions_with_extension_event("test", "pending")
            .await,
        Err(StoreError::StoreDegraded { .. })
    ));
    release.send(()).unwrap();
    assert!(matches!(
        store.drain_for_exit(WRITE_TIMEOUT).await,
        ExitDrainReport::Recovered { .. }
    ));
    assert_eq!(
        store
            .find_sessions_with_extension_event("test", "pending")
            .await
            .unwrap(),
        [session]
    );
}

#[tokio::test]
async fn delete_epoch_rejects_an_in_flight_cold_fold() {
    let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let queue = store.write_queue.as_ref().unwrap();
    let session = SessionId::new();
    let events = store
        .append_batch_ok(session, title(session, "before deletion".into()))
        .await;

    // Pause the miss between fetching the SQLite rows and publishing them.
    let snapshot = queue.begin_fold(session);
    let (prepared, p, u) = store
        .run_read_bounded("test_fold", async |conn| {
            store.load_prepared_projection(conn, session, None).await
        })
        .await
        .unwrap();
    assert_eq!(prepared.final_seq(), events[0].seq.0);
    assert!(store.delete_session(session).await.unwrap());
    assert!(matches!(
        queue.finish_fold(session, snapshot, prepared, p, u).await,
        FoldOutcome::Uncached { .. }
    ));
    assert!(store.projections.get(session).is_none());
    assert_eq!(
        store
            .read_projection_shared(session)
            .await
            .unwrap()
            .last_seq,
        0
    );
}

#[tokio::test]
async fn cold_fold_and_rollback_keep_exact_watermarks_after_many_sessions() {
    let (db, store, external) = Db::open(WRITE_TIMEOUT).await;
    let session = SessionId::new();
    let mut tx = store.begin_transaction().await.unwrap();
    let event = |title: &str| Event::SessionTitled {
        session,
        title: title.into(),
    };
    let first = crate::store::append_event_in_transaction(&mut tx, session, event("committed"))
        .await
        .unwrap();
    let history = (0..4100).map(|_| SessionId::new()).collect::<Vec<_>>();
    for &historical in &history {
        crate::store::append_event_in_transaction(
            &mut tx,
            historical,
            crate::events::title(historical, "historical".into()),
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    external.close().await.unwrap();
    store.writer_pool.close().await;
    drop(store);

    let path = db.0.join("test.db");
    let store = SessionStore::connect(path.to_str().unwrap()).await.unwrap();
    let queue = store.write_queue.as_ref().unwrap();
    let warm = store.read_projection_shared(session).await.unwrap();
    assert_eq!(warm.last_seq, first.seq.0);
    for historical in history {
        store.read_projection_shared(historical).await.unwrap();
    }
    assert!(Arc::ptr_eq(
        &warm,
        &queue.cached_projection(session).unwrap()
    ));

    for explicit in [true, false] {
        let mut tx = store.begin_transaction().await.unwrap();
        let pending =
            crate::store::append_event_in_transaction(&mut tx, session, event("rolled back"))
                .await
                .unwrap();
        assert!(pending.seq > first.seq);
        if explicit {
            tx.rollback().await.unwrap();
        } else {
            drop(tx);
        }
        assert!(queue.cached_projection(session).is_none());
        assert_eq!(store.read_projection_shared(session).await.unwrap(), warm);
        assert!(queue.cached_projection(session).is_some());
    }

    let (seq, _) = store.append_ok(session, &event("writer batch")).await;
    store.read_pool.close().await;
    let visible = store.read_projection_shared(session).await.unwrap();
    assert_eq!(visible.last_seq, seq.0);
    assert_eq!(visible.session.title.as_deref(), Some("writer batch"));
}

#[tokio::test]
async fn savepoint_rollback_never_publishes_rolled_back_envelopes() {
    let (db, store, _) = Db::open(WRITE_TIMEOUT).await;
    let session = SessionId::new();
    let titled = |title: &str| Event::SessionTitled {
        session,
        title: title.into(),
    };
    store.append_ok(session, &titled("initial")).await;
    store.read_projection_shared(session).await.unwrap();
    let reader = SessionStore::connect_read_only(db.0.join("test.db").to_str().unwrap())
        .await
        .unwrap();
    reader.read_projection_shared(session).await.unwrap();

    for reuse_sequence in [false, true] {
        let mut tx = store.begin_transaction().await.unwrap();
        let before =
            crate::store::append_event_in_transaction(&mut tx, session, titled("survives"))
                .await
                .unwrap();
        sqlx::query("SAVEPOINT inner_append")
            .execute(&mut *tx)
            .await
            .unwrap();
        let phantom =
            crate::store::append_event_in_transaction(&mut tx, session, titled("rolled back"))
                .await
                .unwrap();
        sqlx::query("ROLLBACK TO inner_append")
            .execute(&mut *tx)
            .await
            .unwrap();
        let (expected, title) = if reuse_sequence {
            let reused =
                crate::store::append_event_in_transaction(&mut tx, session, titled("reused"))
                    .await
                    .unwrap();
            assert_eq!(reused.seq, phantom.seq);
            (reused, "reused")
        } else {
            (before, "survives")
        };
        tx.commit().await.unwrap();
        let rw = store.read_projection_shared(session).await.unwrap();
        let ro = reader.read_projection_shared(session).await.unwrap();
        assert_eq!(rw, ro);
        assert_eq!(rw.last_seq, expected.seq.0);
        assert_eq!(rw.session.title.as_deref(), Some(title));
        assert!(Arc::ptr_eq(
            &rw,
            &store.read_projection_shared(session).await.unwrap()
        ));
    }
}

mod projection_contention {
    use super::*;
    #[tokio::test]
    async fn projection_mutation_allocations() {
        use hya_domain::domain::{MessageId, PartId, Role};
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        for messages in [16, 256] {
            let session = SessionId::new();
            let message = MessageId::new();
            let part = PartId::new();
            let mut events = Vec::new();
            for _ in 0..messages {
                let id = MessageId::new();
                let part = PartId::new();
                events.extend([
                    crate::events::started(session, id, Role::Assistant),
                    crate::events::text_start(session, id, part),
                    crate::events::text_delta(session, id, part, "x".repeat(512)),
                ]);
            }
            for bundle in ["one", "two", "three", "four"] {
                events.push(Event::Extension {
                    session,
                    bundle: bundle.into(),
                    kind: "seed".into(),
                    payload: serde_json::Value::String("e".repeat(messages * 128)),
                });
            }
            events.extend([
                crate::events::started(session, message, Role::Assistant),
                crate::events::text_start(session, message, part),
            ]);
            let mut tx = store.begin_transaction().await.unwrap();
            for event in events {
                crate::store::append_event_in_transaction(&mut tx, session, event)
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();
            let held = store.read_projection_shared(session).await.unwrap();
            let env = Envelope {
                seq: EventSeq(held.last_seq + 1),
                ts_millis: 1,
                event: crate::events::text_delta(session, message, part, "delta".into()),
            };
            let cache = &store.projections;
            let bytes = crate::test_alloc::count_allocations(|| {
                cache.apply_envelope(session, &env, true);
            });
            let extension = Envelope {
                seq: EventSeq(env.seq.0 + 1),
                ts_millis: 2,
                event: Event::Extension {
                    session,
                    bundle: "touched".into(),
                    kind: "append".into(),
                    payload: serde_json::Value::String("small".into()),
                },
            };
            let extension_bytes = crate::test_alloc::count_allocations(|| {
                cache.apply_envelope(session, &extension, true);
            });
            eprintln!(
                "messages={messages} allocated={bytes}, extension allocated={extension_bytes}"
            );
            assert!(bytes < 8192 && extension_bytes < 8192);
            let mut expected = Projection {
                session: held.session.clone(),
                extensions: held.extensions.clone(),
                last_seq: held.last_seq,
            };
            expected.apply(&env);
            expected.apply(&extension);
            let mut delta = env;
            for seq in extension.seq.0 + 1..=extension.seq.0 + 2 {
                delta.seq = EventSeq(seq);
                let bytes = crate::test_alloc::count_allocations(|| {
                    cache.apply_envelope(session, &delta, true);
                });
                assert!(
                    bytes < 8192,
                    "consecutive writer event allocated {bytes} bytes"
                );
                expected.apply(&delta);
            }
            assert_eq!(*cache.get(session).unwrap().projection, expected);
            assert_eq!(held.session.messages.len(), messages + 1);
            assert_eq!(held.extensions.len(), 4);
        }
    }

    /// Commit `messages` 512-byte assistant messages, then `extra`.
    async fn transcript(
        store: &SessionStore,
        session: SessionId,
        messages: usize,
        extra: Vec<Event>,
    ) {
        use hya_domain::domain::{MessageId, PartId, Role};
        let mut events = Vec::new();
        for _ in 0..messages {
            let (id, part) = (MessageId::new(), PartId::new());
            events.extend([
                crate::events::started(session, id, Role::Assistant),
                crate::events::text_start(session, id, part),
                crate::events::text_delta(session, id, part, "x".repeat(512)),
            ]);
        }
        events.extend(extra);
        let mut tx = store.begin_transaction().await.unwrap();
        for event in events {
            crate::store::append_event_in_transaction(&mut tx, session, event)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn read_after_released_view_moves_the_transcript() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let session = SessionId::new();
        transcript(&store, session, 1024, Vec::new()).await;
        let held = store.read_projection_shared(session).await.unwrap();
        let env = Envelope {
            seq: EventSeq(held.last_seq + 1),
            ts_millis: 1,
            event: title(session, "after".into()).remove(0),
        };
        let cache = &store.projections;
        cache.apply_envelope(session, &env, true);
        let mut expected = Projection::clone(&held);
        expected.apply(&env);
        drop(held);
        let mut read = None;
        let bytes = crate::test_alloc::count_allocations(|| {
            read = cache.get(session);
        });
        eprintln!("read after a released view allocated {bytes} bytes");
        assert!(bytes < 8192, "read copied the transcript: {bytes} bytes");
        assert_eq!(*read.unwrap().projection, expected);
    }

    #[tokio::test]
    async fn dirty_reducer_render_writes_into_an_unshared_view() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        store
            .set_stateful_reducers(vec![Gated::new("dirty", 7, None)])
            .unwrap();
        let tick = |session| {
            crate::events::extension(
                session,
                "dirty".into(),
                "tick".into(),
                serde_json::Value::Null,
            )
        };
        let session = SessionId::new();
        transcript(&store, session, 1024, vec![tick(session)]).await;
        let read = store.read_projection_shared(session).await.unwrap();
        let env = Envelope {
            seq: EventSeq(read.last_seq + 1),
            ts_millis: 1,
            event: tick(session),
        };
        drop(read);
        let cache = &store.projections;
        cache.apply_envelope(session, &env, true);
        let mut base = cache.get(session).unwrap();
        assert!(!base.rendered_clean);
        let mut rendered = None;
        let bytes = crate::test_alloc::count_allocations(|| {
            rendered = Some(futures::executor::block_on(
                cache.render_async(session, &mut base),
            ));
        });
        eprintln!("dirty render allocated {bytes} bytes");
        assert!(bytes < 8192, "render copied the transcript: {bytes} bytes");
        let rendered = rendered.unwrap().unwrap();
        assert_eq!(rendered.extensions["dirty"], serde_json::json!(7));
        assert_eq!(rendered.last_seq, env.seq.0);
        let cached = cache.get(session).unwrap();
        assert!(cached.rendered_clean);
        assert!(Arc::ptr_eq(&cached.projection, &rendered));
        assert_eq!(
            cached.bytes,
            Some(crate::store::projection_size::projection_bytes(&rendered))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn read_waits_for_the_reducer_job_instead_of_folding_from_disk() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let (entered, running) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let gate = Box::new(move || {
            entered.send(()).unwrap();
            paused.recv().unwrap();
        });
        store
            .set_stateful_reducers(vec![Gated::new("paused", 1, Some(gate))])
            .unwrap();
        let session = SessionId::new();
        store
            .append_batch_ok(session, title(session, "base".into()))
            .await;
        drop(store.read_projection_shared(session).await.unwrap());
        let tick = crate::events::extension(
            session,
            "paused".into(),
            "gate".into(),
            serde_json::Value::Null,
        );
        let append = tokio::spawn({
            let store = store.clone();
            async move { store.append_event(session, &tick).await }
        });
        running.await.unwrap();
        let mut read = tokio::spawn({
            let store = store.clone();
            async move { store.read_projection_shared(session).await }
        });
        let early = tokio::time::timeout(Duration::from_millis(200), &mut read).await;
        resume.send(()).unwrap();
        assert!(
            early.is_err(),
            "read folded from disk during the reducer job"
        );
        let (seq, _) = append.await.unwrap().unwrap();
        let read = read.await.unwrap().unwrap();
        assert_eq!(read.last_seq, seq.0);
        assert!(Arc::ptr_eq(
            &read,
            &store.read_projection_shared(session).await.unwrap()
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn submit_publishes_while_a_sqlite_tail_reducer_is_paused() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let queue = store.write_queue.as_ref().unwrap().clone();
        let (entered, running) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let gate = Box::new(move || {
            entered.send(()).unwrap();
            paused.recv().unwrap();
        });
        store
            .set_stateful_reducers(vec![Gated::new("paused", 1, Some(gate))])
            .unwrap();
        let session = SessionId::new();
        store
            .append_batch_ok(session, title(session, "base".into()))
            .await;
        let base = store.read_projection_shared(session).await.unwrap();
        store.projections.remove_all([session]);
        let tail = crate::events::extension(
            session,
            "paused".into(),
            "gate".into(),
            serde_json::Value::Null,
        );
        let tail_seq = store.append_event(session, &tail).await.unwrap().0;
        let snapshot = queue.begin_fold(session);
        let mut conn = store.read_pool.acquire().await.unwrap();
        let prepared = crate::store::projection_cache::fold_with_states(
            &mut conn,
            session,
            Some(base),
            None,
            true,
            Some((
                store.projections.stateful(),
                store.projections.reducers_epoch(),
            )),
        )
        .await
        .unwrap();
        drop(conn);
        let handle = tokio::runtime::Handle::current();
        let fold = tokio::task::spawn_blocking(move || {
            handle.block_on(queue.finish_fold(session, snapshot, prepared, 0, 0))
        });
        running.await.unwrap();
        let append = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .append_events(session, title(session, "after tail".into()))
                    .await
            }
        });
        let mut append = append;
        let result = tokio::time::timeout(Duration::from_secs(1), &mut append).await;
        resume.send(()).unwrap();
        assert!(matches!(fold.await.unwrap(), FoldOutcome::Uncached { .. }));
        let events = result
            .expect("append completed while fold was paused")
            .unwrap()
            .unwrap();
        assert!(events[0].seq.0 > tail_seq.0);
        let projection = store.read_projection_shared(session).await.unwrap();
        assert_eq!(projection.last_seq, events[0].seq.0);
        assert_eq!(projection.session.title.as_deref(), Some("after tail"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn pinned_reducer_batch_leaves_other_sessions_publishing() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let (entered, running) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let gate = Box::new(move || {
            entered.send(()).unwrap();
            paused.recv().unwrap();
        });
        store
            .set_stateful_reducers(vec![Gated::new("pinned", 1, Some(gate))])
            .unwrap();
        let [pinned, other] = [SessionId::new(), SessionId::new()];
        store
            .projections
            .pin_session_reducers(pinned, store.projections.stateful());
        store.set_stateful_reducers(Vec::new()).unwrap();
        store
            .append_batch_ok(pinned, title(pinned, "base".into()))
            .await;
        drop(store.read_projection_shared(pinned).await.unwrap());
        let tick = crate::events::extension(
            pinned,
            "pinned".into(),
            "gate".into(),
            serde_json::Value::Null,
        );
        let append = tokio::spawn({
            let store = store.clone();
            async move { store.append_event(pinned, &tick).await }
        });
        running.await.unwrap();
        let unrelated = tokio::time::timeout(
            Duration::from_secs(1),
            store.append_events(other, title(other, "other".into())),
        )
        .await;
        resume.send(()).unwrap();
        unrelated
            .expect("an unrelated append published while a pinned reducer ran")
            .unwrap();
        append.await.unwrap().unwrap();
        let projection = store.read_projection_shared(pinned).await.unwrap();
        assert_eq!(projection.extensions["pinned"], serde_json::json!(1));
    }

    #[tokio::test]
    async fn periodic_snapshot_contention_and_pending_checkpoint_draining() {
        // 1. Periodic snapshot encodes once after raw writer contention.
        {
            let (_db, store, mut observer) = Db::open(WRITE_TIMEOUT).await;
            let store = store.with_projection_snapshot_interval(1);
            let queue = store.write_queue.as_ref().unwrap();
            let session = SessionId::new();
            let seq = store
                .append_ok(session, &title(session, "snapshot".into()).remove(0))
                .await
                .0;
            let raw = store.begin_transaction().await.unwrap();
            let before = queue.snapshot_encodes();
            let projection = store.read_projection_shared(session).await.unwrap();
            assert_eq!(projection.last_seq, seq.0);
            for _ in 0..3 {
                assert_eq!(
                    store
                        .read_projection_shared(session)
                        .await
                        .unwrap()
                        .last_seq,
                    seq.0
                );
            }
            let busy_encodes = queue.snapshot_encodes() - before;
            raw.commit().await.unwrap();
            tokio::time::timeout(WRITE_TIMEOUT, async {
                loop {
                    if let Some(snapshot) =
                        crate::store::projection_cache::load_snapshot(&mut observer, session, "")
                            .await
                            .unwrap()
                    {
                        assert_eq!(snapshot, *projection);
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let total_encodes = queue.snapshot_encodes() - before;
            assert_eq!((busy_encodes, total_encodes), (0, 1));
        }

        // 2. Pending checkpoints are bounded and drained after raw transaction.
        {
            let (_db, store, mut observer) = Db::open_with_ops(WRITE_TIMEOUT, 2).await;
            let queue = store.write_queue.as_ref().unwrap();
            let sessions = std::array::from_fn::<_, 6, _>(|_| SessionId::new());
            for session in sessions {
                store
                    .append_batch_ok(session, title(session, "checkpoint".into()))
                    .await;
            }
            store.projections.set_snapshot_interval(1);
            let raw = store.begin_transaction().await.unwrap();
            store.projections.set_budget(1);
            store.read_projection_shared(sessions[0]).await.unwrap();
            assert!(queue.pending_snapshot_count() == 0);
            store
                .projections
                .set_budget(crate::store::projection_cache::DEFAULT_PROJECTION_CACHE_BYTES);
            for session in sessions {
                store.read_projection_shared(session).await.unwrap();
            }
            assert_eq!(queue.pending_snapshot_count(), 2);
            assert!(matches!(
                store.drain_for_exit(Duration::ZERO).await,
                ExitDrainReport::Unpersisted { .. }
            ));
            raw.commit().await.unwrap();
            assert!(matches!(
                store.drain_for_exit(WRITE_TIMEOUT).await,
                ExitDrainReport::Clean
            ));
            let persisted: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM projection_snapshot")
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert_eq!(persisted, 2);
        }
    }

    #[tokio::test]
    async fn periodic_snapshot_capacity_oversized_backoff_and_stalled_ram_ack() {
        // 1. Retains encoded bytes when bulk capacity is full.
        {
            let (_db, store, mut observer) = Db::open(WRITE_TIMEOUT).await;
            let queue = store.write_queue.as_ref().unwrap();
            let session = SessionId::new();
            store
                .append_batch_ok(session, title(session, "checkpoint".into()))
                .await;
            let projection = store.read_projection_shared(session).await.unwrap();
            store.projections.set_snapshot_interval(1);
            let epoch = store.projections.reducers_epoch();
            let occupied = queue.occupy_bulk().await.unwrap();
            let mut snapshot = Box::pin(queue.request_snapshot(session, &projection, epoch));
            assert!(poll!(&mut snapshot).is_pending());
            tokio::time::timeout(WRITE_TIMEOUT, async {
                while !queue.snapshot_ready() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(queue.snapshot_encodes(), 1);
            assert!(!queue.drained());
            drop(occupied);
            tokio::time::timeout(WRITE_TIMEOUT, snapshot)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(queue.snapshot_encodes(), 1);
            let disk = crate::store::projection_cache::load_snapshot(&mut observer, session, "")
                .await
                .unwrap()
                .expect("queued checkpoint persisted");
            assert_eq!(disk, *projection);
        }

        // 2. Oversized checkpoint stops at byte limit and backs off.
        {
            let (_db, store, mut observer) = Db::open(WRITE_TIMEOUT).await;
            let queue = store.write_queue.as_ref().unwrap();
            let session = SessionId::new();
            let limit = queue.bulk_limit();
            store
                .append_batch_ok(
                    session,
                    vec![Event::Extension {
                        session,
                        bundle: "large".into(),
                        kind: "seed".into(),
                        payload: serde_json::Value::String("x".repeat(limit * 16)),
                    }],
                )
                .await;
            let view = store.read_projection_shared(session).await.unwrap();
            let error = encode_snapshot_bounded(&view, "", limit).unwrap_err();
            assert!(is_snapshot_too_large(&error));
            store.projections.set_snapshot_interval(1);
            queue
                .request_snapshot(session, &view, store.projections.reducers_epoch())
                .await
                .unwrap();
            assert_eq!(queue.snapshot_encodes(), 1);

            store
                .append_batch_ok(session, title(session, "after rejection".into()))
                .await;
            assert!(matches!(
                store.drain_for_exit(WRITE_TIMEOUT).await,
                ExitDrainReport::Clean
            ));
            assert_eq!(queue.snapshot_encodes(), 1);
            assert!(
                crate::store::projection_cache::load_snapshot(&mut observer, session, "")
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        // 3. Stalled snapshot preserves ordinary RAM acknowledgement.
        {
            let (_db, store, mut observer) = Db::open(WRITE_TIMEOUT).await;
            let session = SessionId::new();
            let (seq, _) = store
                .append_ok(session, &title(session, "before".into()).remove(0))
                .await;
            let projection = store.read_projection_shared(session).await.unwrap();
            let signature = store.projections.signature();
            let payload = projection.encode_snapshot_with(&signature).unwrap();
            let (mut started, release) = gate_statement(
                &store,
                "CREATE TRIGGER test_write_gate BEFORE INSERT ON projection_snapshot
                 BEGIN SELECT CAST(NEW.payload AS TEXT) = 'gate' COLLATE test_write_gate; END",
            )
            .await;
            let queue = store.write_queue.as_ref().unwrap();
            let mut snapshot = Box::pin(queue.persist_snapshot(session, seq.0, payload));
            assert!(poll!(&mut snapshot).is_pending());
            tokio::time::timeout(WRITE_TIMEOUT, started.recv())
                .await
                .unwrap()
                .unwrap();

            tokio::time::pause();
            tokio::time::advance(WRITE_TIMEOUT).await;
            tokio::time::resume();
            let ordinary = tokio::time::timeout(
                Duration::from_millis(500),
                store.append_events(session, title(session, "while stalled".into())),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(ordinary[0].seq.0, seq.0 + 1);
            assert!(poll!(&mut snapshot).is_pending());
            assert!(matches!(store.health(), StoreHealth::Degraded { .. }));
            let disk_high: i64 = sqlx::query_scalar("SELECT MAX(seq) FROM event_log")
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert_eq!(disk_high as u64, seq.0);
            release.send(()).unwrap();
            snapshot.await.unwrap();
            assert!(matches!(
                store.drain_for_exit(WRITE_TIMEOUT).await,
                ExitDrainReport::Recovered { .. }
            ));
            assert_eq!(
                store.replay(session).await.unwrap().last(),
                ordinary.first()
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reducer_change_rebuilds_the_racing_read_and_warm_cache() {
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let session = SessionId::new();
        let (entered, running) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let gate = Box::new(move || {
            entered.send(()).unwrap();
            paused.recv().unwrap();
        });
        store
            .set_stateful_reducers(vec![Gated::new("versioned", 1, Some(gate))])
            .unwrap();
        store
            .append_batch_ok(
                session,
                vec![Event::Extension {
                    session,
                    bundle: "versioned".into(),
                    kind: "init".into(),
                    payload: serde_json::Value::Null,
                }],
            )
            .await;
        let reading = tokio::spawn({
            let store = store.clone();
            async move { store.read_projection_shared(session).await.unwrap() }
        });
        tokio::time::timeout(WRITE_TIMEOUT, running)
            .await
            .unwrap()
            .unwrap();
        store
            .set_stateful_reducers(vec![Gated::new("versioned", 2, None)])
            .unwrap();
        resume.send(()).unwrap();
        let racing = reading.await.unwrap();
        let warm = store
            .write_queue
            .as_ref()
            .unwrap()
            .cached_base(session)
            .unwrap();
        assert_eq!(racing.extensions["versioned"], 2);
        assert_eq!(store.projections.render(session, &warm).unwrap(), racing);
    }

    #[tokio::test]
    async fn session_index_seed_adds_its_tail_and_reseeds_after_a_removal() {
        use crate::store::session_index::SessionSummaryIndex;
        let (_db, store, _) = Db::open(WRITE_TIMEOUT).await;
        let created =
            |session| crate::events::project_session(session, None, "build", "fake", "/tmp");
        let [kept, grown, added, removed] = std::array::from_fn(|_| SessionId::new());
        for session in [kept, grown, removed] {
            store.append_ok(session, &created(session)).await;
        }
        let index = SessionSummaryIndex::new();
        let seed = index.read_seed(&store.read_pool).await.unwrap();
        store
            .append_batch_ok(grown, title(grown, "later".into()))
            .await;
        store.append_ok(added, &created(added)).await;
        index.finish_seed(&store.writer_pool, seed).await.unwrap();
        let full = SessionSummaryIndex::new();
        let seed = full.read_seed(&store.read_pool).await.unwrap();
        full.finish_seed(&store.writer_pool, seed).await.unwrap();
        let listed = index.list_sessions(None).unwrap();
        assert_eq!(listed.len(), 4);
        assert_eq!(index.session_info(grown).unwrap().unwrap().events, 2);
        assert_eq!(Some(listed), full.list_sessions(None));

        let index = SessionSummaryIndex::new();
        let seed = index.read_seed(&store.read_pool).await.unwrap();
        store.delete_session(removed).await.unwrap();
        index.remove_all([removed]);
        index.finish_seed(&store.writer_pool, seed).await.unwrap();
        assert_eq!(index.session_info(removed), Some(None));
        assert_eq!(index.list_sessions(None).unwrap().len(), 3);
    }

    #[tokio::test]
    async fn delete_session_rollback_keeps_session_index_consistent() {
        let (dir, store, _external) = Db::open(Duration::from_secs(5)).await;
        let session = SessionId::new();
        store
            .append_ok(
                session,
                &crate::events::project_session(session, None, "build", "fake", "/tmp"),
            )
            .await;
        assert!(store.session_exists(session).await.unwrap());
        assert_eq!(store.list_sessions().await.unwrap().len(), 1);

        // Install a deferred FK referencing `session(id)` so all DELETE
        // statements inside `delete_session` succeed and SQLite rolls back
        // specifically at `COMMIT`.
        let mut tx = store.begin_transaction().await.unwrap();
        sqlx::query(
            "CREATE TABLE test_delete_rollback_guard (\
                 sid BLOB NOT NULL REFERENCES session(id) DEFERRABLE INITIALLY DEFERRED\
             )",
        )
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();
        sqlx::query("INSERT INTO test_delete_rollback_guard (sid) VALUES (?)")
            .bind(session.storage_key())
            .execute(&mut **tx.inner_mut())
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let err = store.delete_session(session).await.unwrap_err();
        assert!(
            err.to_string().contains("FOREIGN KEY"),
            "expected deferred FK commit failure, got: {err}"
        );

        // Rolled-back delete must not purge `session_index`: online lookups
        // stay consistent with SQLite and cold reopen.
        assert!(
            store.session_exists(session).await.unwrap(),
            "session_exists drifted to false after rolled-back delete"
        );
        let listed = store.list_sessions().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].session, session);
        assert!(store.session_info(session).await.unwrap().is_some());

        // Cold reopen confirms SQLite still holds the session.
        let path = dir.0.join("test.db");
        let reopened = SessionStore::connect_read_only(path.to_str().unwrap())
            .await
            .unwrap();
        assert!(reopened.session_exists(session).await.unwrap());
        assert_eq!(reopened.list_sessions().await.unwrap().len(), 1);
        drop(reopened);

        // Removing the deferred FK blocker allows a subsequent delete to commit
        // and purge the in-memory index cleanly.
        let mut tx = store.begin_transaction().await.unwrap();
        sqlx::query("DROP TABLE test_delete_rollback_guard")
            .execute(&mut **tx.inner_mut())
            .await
            .unwrap();
        tx.commit().await.unwrap();

        assert!(store.delete_session(session).await.unwrap());
        assert!(!store.session_exists(session).await.unwrap());
        assert!(store.list_sessions().await.unwrap().is_empty());
    }
}

async fn event_log_rows(external: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM event_log")
        .fetch_one(external)
        .await
        .unwrap()
}

fn titled(session: SessionId, title: &str) -> Vec<(SessionId, Event)> {
    vec![(session, crate::events::title(session, title.into()))]
}

#[tokio::test]
async fn durable_barrier_waits_out_transient_degradation() {
    use crate::store::GuardedAppend;
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();
    // An ordinary append outlasts the write timeout and is acknowledged from RAM.
    let first = tokio::time::timeout(
        Duration::from_secs(5),
        store.append_events(session, title(session, "ordinary".into())),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(first[0].seq, EventSeq(1));
    assert!(store.write_queue_metrics().unwrap().degraded);
    // A guarded append still fails closed while degraded.
    assert!(matches!(
        store
            .append_guarded(GuardedAppend {
                events: titled(session, "guarded"),
                ..GuardedAppend::default()
            })
            .await,
        Err(StoreError::StoreDegraded { .. })
    ));

    let cancel = tokio_util::sync::CancellationToken::new();
    let mut barrier = Box::pin(store.append_durable_barrier(titled(session, "barrier"), &cancel));
    assert!(
        tokio::time::timeout(3 * timeout, &mut barrier)
            .await
            .is_err(),
        "the barrier waits while the lock is held"
    );
    unlock(&mut external).await;
    let envs = tokio::time::timeout(Duration::from_secs(5), barrier)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(envs[0].seq, EventSeq(2));
    // The barrier returns only after both events are on disk.
    assert_eq!(event_log_rows(&mut external).await, 2);
    assert!(matches!(
        store.drain_for_exit(Duration::ZERO).await,
        ExitDrainReport::Recovered { .. }
    ));
}

#[tokio::test]
async fn durable_barrier_retries_lock_contention_on_first_write() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();
    let cancel = tokio_util::sync::CancellationToken::new();
    // The barrier is the first write to meet the lock: SQLite reports BUSY
    // before COMMIT, so the barrier is resubmitted rather than failed.
    let mut barrier = Box::pin(store.append_durable_barrier(titled(session, "barrier"), &cancel));
    assert!(
        tokio::time::timeout(3 * timeout, &mut barrier)
            .await
            .is_err()
    );
    unlock(&mut external).await;
    let envs = tokio::time::timeout(Duration::from_secs(5), barrier)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(envs[0].seq, EventSeq(1));
    assert_eq!(event_log_rows(&mut external).await, 1);
}

async fn check_durable_barrier_deadlines(
    store: &SessionStore,
    session: SessionId,
    timeout: Duration,
    cancel: &tokio_util::sync::CancellationToken,
    cancel_after: Duration,
    expiry_slack: Duration,
) {
    let started = Instant::now();
    let cancelled = {
        let barrier = store.append_durable_barrier(titled(session, "cancelled"), cancel);
        let cancel_soon = async {
            tokio::time::sleep(cancel_after).await;
            cancel.cancel();
        };
        tokio::join!(barrier, cancel_soon).0
    };
    assert!(
        matches!(cancelled, Err(StoreError::StoreDegraded { .. })),
        "{cancelled:?}"
    );
    assert!(started.elapsed() < 3 * timeout, "{:?}", started.elapsed());

    let bound = timeout * DURABLE_BARRIER_WAIT_FACTOR;
    let started = Instant::now();
    let expired = store
        .append_durable_barrier(
            titled(session, "expired"),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
    let waited = started.elapsed();
    assert!(
        matches!(expired, Err(StoreError::StoreDegraded { .. })),
        "{expired:?}"
    );
    assert!(
        waited >= bound && waited < bound + expiry_slack,
        "{waited:?}"
    );
}

#[tokio::test]
async fn durable_barrier_fails_on_cancel_and_after_its_bound() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        store.append_events(session, title(session, "ordinary".into())),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(store.write_queue_metrics().unwrap().degraded);

    let cancel = tokio_util::sync::CancellationToken::new();
    check_durable_barrier_deadlines(
        &store,
        session,
        timeout,
        &cancel,
        timeout / 2,
        Duration::from_secs(2),
    )
    .await;

    unlock(&mut external).await;
    assert!(matches!(
        store.drain_for_exit(Duration::from_secs(5)).await,
        ExitDrainReport::Recovered { .. }
    ));
    // Only the ordinary append reached disk; neither failed barrier did.
    assert_eq!(event_log_rows(&mut external).await, 1);
}

#[tokio::test]
async fn durable_barrier_fails_fast_on_permanent_halt() {
    let (db, store, _) = Db::open(WRITE_TIMEOUT).await;
    std::fs::rename(db.0.join("test.db"), db.0.join("moved.db")).unwrap();
    assert!(
        store
            .write_queue
            .as_ref()
            .unwrap()
            .check_disk_readable()
            .is_err()
    );
    let session = SessionId::new();
    let result = tokio::time::timeout(
        WRITE_TIMEOUT,
        store.append_durable_barrier(
            titled(session, "halted"),
            &tokio_util::sync::CancellationToken::new(),
        ),
    )
    .await
    .expect("a halted writer fails the barrier without waiting");
    assert!(matches!(result, Err(StoreError::StoreDegraded { .. })));
}

#[tokio::test]
async fn durable_barrier_bound_and_cancel_hold_while_admission_is_full() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();
    // RAM-acknowledged appends keep the bulk budget (2 ops) until they flush.
    for i in 0..2 {
        tokio::time::timeout(
            Duration::from_secs(5),
            store.append_events(session, title(session, format!("ordinary{i}"))),
        )
        .await
        .unwrap()
        .unwrap();
    }
    let queue = store.write_queue.as_ref().unwrap();
    assert!(store.write_queue_metrics().unwrap().degraded);
    assert_eq!(queue.free_bulk().0, 0);

    let cancel = tokio_util::sync::CancellationToken::new();
    check_durable_barrier_deadlines(&store, session, timeout, &cancel, timeout / 2, 3 * timeout)
        .await;

    unlock(&mut external).await;
    assert!(matches!(
        store.drain_for_exit(Duration::from_secs(5)).await,
        ExitDrainReport::Recovered { .. }
    ));
    assert_eq!(event_log_rows(&mut external).await, 2);
}

#[tokio::test]
async fn durable_barrier_first_write_lock_fails_degraded_within_one_attempt_of_its_bound() {
    let timeout = Duration::from_millis(100);
    let (_db, store, mut external) = Db::open(timeout).await;
    lock(&mut external).await;
    let session = SessionId::new();

    // Cancelling during the first attempt takes effect when that attempt returns.
    let cancel = tokio_util::sync::CancellationToken::new();
    check_durable_barrier_deadlines(&store, session, timeout, &cancel, timeout / 20, 3 * timeout)
        .await;

    unlock(&mut external).await;
    assert_eq!(event_log_rows(&mut external).await, 0);
}
