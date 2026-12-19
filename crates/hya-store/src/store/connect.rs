//! Session store connections, migrations, and exit draining.

use crate::store::error::migration;
use crate::store::error::sqlite;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hya_sqlite_migrations::embedded_migrator;
use sqlx::migrate::{MigrateError, Migrator};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};

use crate::store::handle::MemoryFallbackInfo;
use crate::store::migration_compat::{
    MigrationCompat, STORE_MIGRATION_COMPAT, STORE_MIGRATIONS, min_online_handoff_from_version_for,
    pending_migration_compat_for, run_migrations_with_compat,
};
use crate::store::preference_cache::PreferenceCache;
use crate::store::runtime_owner::{
    RuntimeOwnerLock, RuntimeOwnerState, acquire_runtime_owner_lock_with, runtime_owner_lock_error,
};
use crate::store::session_index::SessionSummaryIndex;
use crate::store::wal::{self, WalCheckpointer, WalProgress};
use crate::store::write_routing::WriterHandoffState;
use crate::store::{
    DatabasePaths, ExitDrainReport, OPEN_TIMEOUT, ProjectionCache, READ_TIMEOUT, SessionStore,
    StoreError, StoreHealth, WRITE_TIMEOUT, WriteQueueConfig, WriteQueueMetrics, database_paths,
    error, validate_database_arg, write_queue,
};

// A busy disk can delay both pool acquisition and release of SQLite locks.
const FILE_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(300);

use super::io::run_on_detached_thread;

/// SQLite gives new sidecars the database's mode, but reuses existing ones as-is.
fn restrict_database_mode(db: &Path) -> std::io::Result<()> {
    use std::io::ErrorKind;
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(db)?;
    if file.metadata()?.permissions().mode() & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    // SAFETY: geteuid only reads process attributes.
    let uid = unsafe { libc::geteuid() };
    for suffix in ["-wal", "-shm"] {
        let mut path = db.as_os_str().to_owned();
        path.push(suffix);
        let sidecar = match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
        {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let metadata = sidecar.metadata()?;
        if metadata.is_file() && metadata.uid() == uid && metadata.mode() & 0o077 != 0 {
            sidecar.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) static TEST_STALL_OPEN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(super) fn is_open_storage_fault(error: &StoreError) -> bool {
    match error {
        StoreError::RuntimeOwnerBusy | StoreError::UnsupportedDatabase { .. } => false,
        StoreError::RuntimeOwnerLock { source, .. } => {
            source.kind() != std::io::ErrorKind::InvalidInput
        }
        StoreError::Migrate(err) => match err.downcast_ref::<MigrateError>() {
            Some(MigrateError::Execute(sqlx_err) | MigrateError::ExecuteMigration(sqlx_err, _)) => {
                error::is_sqlite_storage_fault(sqlx_err)
            }
            _ => false,
        },
        other => other.is_storage_fault(),
    }
}

impl SessionStore {
    /// Open a plain filesystem path (initialize the schema and enable WAL), or
    /// `""` / `":memory:"` with the keeper-backed in-memory mode.
    ///
    /// This does not acquire the exclusive runtime-owner lock and must not be
    /// used to open a second concurrent appender on the same database file
    /// (in-process sequence numbering assumes one appender process; a second
    /// writer would trigger a foreign-writer conflict halt). Runtime writers
    /// use [`Self::connect_runtime`] / [`Self::connect_runtime_or_memory`] and
    /// [`Self::claim_runtime_owner`]. Existing databases without the current
    /// baseline return [`StoreError::UnsupportedDatabase`].
    pub async fn connect(path: &str) -> Result<Self, StoreError> {
        Self::connect_with_timeouts(path, WRITE_TIMEOUT, READ_TIMEOUT).await
    }

    /// Open a store with custom bulk append limits. In-memory stores have no append queue.
    /// Runtime-owned stores use the default limits.
    pub async fn connect_with_write_queue_config(
        path: &str,
        config: WriteQueueConfig,
    ) -> Result<Self, StoreError> {
        Self::connect_configured(path, WRITE_TIMEOUT, READ_TIMEOUT, config).await
    }

    /// Metrics for the append queue, when this store has a file-backed writer.
    #[must_use]
    pub fn write_queue_metrics(&self) -> Option<WriteQueueMetrics> {
        self.write_queue
            .as_ref()
            .map(write_queue::WriteQueue::metrics)
    }

    fn writer_pool_options() -> SqlitePoolOptions {
        use sqlx::TransactionManager as _;
        SqlitePoolOptions::new()
            .max_connections(1)
            // Skip pre-acquire ping: cancelling a pending acquire mid-ping drops the popped
            // `Floating<Idle>` handle and closes the sole writer (triggering WAL checkpoint if
            // no readers are open). `after_release` and sqlx's release ping validate on drop.
            .test_before_acquire(false)
            // Closing the last connection of a WAL database checkpoints under an exclusive lock.
            .max_lifetime(None)
            .idle_timeout(None)
            // Discard a pooled writer connection if SQLite auto-rolled back (e.g. SQLITE_FULL)
            // while sqlx's worker still considers a transaction open.
            .after_release(|conn, _| {
                Box::pin(async move {
                    use sqlx::Connection as _;
                    if <sqlx::Sqlite as sqlx::Database>::TransactionManager::get_transaction_depth(
                        conn,
                    ) == 0
                    {
                        return Ok(true);
                    }
                    // Flush queued worker commands (async `Transaction::drop` rollbacks
                    // and any `Command::Begin` from a cancelled `begin_with`).
                    conn.ping().await?;
                    if <sqlx::Sqlite as sqlx::Database>::TransactionManager::get_transaction_depth(
                        conn,
                    ) == 0
                    {
                        return Ok(true);
                    }
                    // Roll back an open transaction left by a cancelled `begin_with` without
                    // closing the pinned writer; if SQLite already auto-rolled back (e.g.
                    // ENOSPC), `ROLLBACK` fails and we discard the poisoned connection.
                    Ok(
                        <sqlx::Sqlite as sqlx::Database>::TransactionManager::rollback(conn)
                            .await
                            .is_ok(),
                    )
                })
            })
    }

    pub(super) fn read_pool_size() -> u32 {
        std::thread::available_parallelism().map_or(4, |cpus| cpus.get().clamp(4, 16)) as u32
    }

    fn read_pool_options(max_connections: u32) -> SqlitePoolOptions {
        SqlitePoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(FILE_POOL_WAIT_TIMEOUT)
            // SQLx validates and drains worker commands before releasing to the pool.
            .test_before_acquire(false)
            .max_lifetime(None)
            .idle_timeout(Some(Duration::from_secs(60)))
            .after_connect(|conn, _| {
                Box::pin(async move {
                    let mut handle = conn.lock_handle().await?;
                    // A retiring read-only connection must not attempt WAL
                    // checkpointing or take the database's exclusive lock.
                    let rc = unsafe {
                        libsqlite3_sys::sqlite3_db_config(
                            handle.as_raw_handle().as_ptr(),
                            libsqlite3_sys::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                            1_i32,
                            std::ptr::null_mut::<i32>(),
                        )
                    };
                    if rc != libsqlite3_sys::SQLITE_OK {
                        return Err(sqlx::Error::Protocol(format!(
                            "disable reader checkpoint-on-close: SQLite code {rc}"
                        )));
                    }
                    Ok(())
                })
            })
    }

    /// Current durability health of this store (`Healthy` or `Degraded`).
    #[must_use]
    pub fn health(&self) -> StoreHealth {
        match &self.write_queue {
            Some(queue) => queue.health(),
            None => StoreHealth::Healthy,
        }
    }

    /// Configured bound for bounded store reads (`READ_TIMEOUT` in production).
    #[must_use]
    pub fn read_timeout(&self) -> Duration {
        self.read_timeout
    }

    /// Test-only helper to open a store with custom synchronous write and read bounds.
    #[doc(hidden)]
    pub async fn connect_with_timeouts(
        path: &str,
        write_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_configured(
            path,
            write_timeout,
            read_timeout,
            WriteQueueConfig::default(),
        )
        .await
    }

    pub(crate) async fn connect_configured(
        path: &str,
        write_timeout: Duration,
        read_timeout: Duration,
        config: WriteQueueConfig,
    ) -> Result<Self, StoreError> {
        let paths = database_paths(path)
            .map_err(|source| runtime_owner_lock_error(Some(Path::new(path)), source))?;
        match paths {
            Some(paths) => {
                Self::connect_file(
                    paths,
                    None,
                    false,
                    write_timeout,
                    read_timeout,
                    config,
                    wal::DEFAULT_CEILING,
                )
                .await
            }
            None => Self::connect_memory().await,
        }
    }

    /// Test-only helper to open a store with custom synchronous write and read bounds.
    #[doc(hidden)]
    pub async fn connect_with_write_timeout(
        path: &str,
        timeout: Duration,
    ) -> Result<Self, StoreError> {
        Self::connect_with_timeouts(path, timeout, timeout).await
    }

    pub(super) async fn connect_file(
        paths: DatabasePaths,
        lock: Option<RuntimeOwnerLock>,
        fresh: bool,
        write_timeout: Duration,
        read_timeout: Duration,
        config: WriteQueueConfig,
        wal_ceiling: u64,
    ) -> Result<Self, StoreError> {
        Self::connect_file_inner(
            paths,
            lock,
            fresh,
            false,
            write_timeout,
            read_timeout,
            config,
            wal_ceiling,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect_file_inner(
        paths: DatabasePaths,
        lock: Option<RuntimeOwnerLock>,
        fresh: bool,
        defer_migration: bool,
        write_timeout: Duration,
        read_timeout: Duration,
        config: WriteQueueConfig,
        wal_ceiling: u64,
    ) -> Result<Self, StoreError> {
        let progress = Arc::new(WalProgress::new(wal_ceiling));
        let writer_opts = SqliteConnectOptions::new()
            .filename(&paths.database)
            .create_if_missing(true)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(FILE_POOL_WAIT_TIMEOUT)
            .foreign_keys(true)
            .pragma("cache_size", "-16384")
            .pragma("temp_store", "MEMORY");
        let writer_opts = if fresh {
            // The owner lock protects creation. With no pages to roll back,
            // the extra FULL-mode journal sync during the WAL switch is redundant.
            // The qualified pragma is appended after sqlx's synchronous pragma.
            writer_opts.pragma("main.journal_mode", "WAL")
        } else {
            writer_opts.journal_mode(SqliteJournalMode::Wal)
        };
        let writer_opts = progress.writer_options(writer_opts)?;
        let install_progress = Arc::clone(&progress);
        let writer_pool_options = Self::writer_pool_options()
            .acquire_timeout(FILE_POOL_WAIT_TIMEOUT)
            .after_connect(move |connection, _| {
                let progress = Arc::clone(&install_progress);
                Box::pin(async move {
                    progress.install(connection).await?;
                    Ok(())
                })
            });
        let writer_pool = writer_pool_options
            .connect_with(writer_opts.clone())
            .await
            .map_err(sqlite)?;
        let db_display = paths.database.display().to_string();
        if defer_migration && !fresh {
            // Handoff path: validate baseline compatibility read-only without executing
            // any DDL migrations yet; caller invokes `run_pending_migrations()` right
            // before `HandoffCommit` so pre-commit failures leave `sessions.db` untouched.
            let mut conn = writer_pool.acquire().await.map_err(sqlite)?;
            let migrator = embedded_migrator(STORE_MIGRATIONS)
                .await
                .map_err(migration)?;
            let has_tables: i64 = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%')",
            )
            .fetch_one(&mut *conn)
            .await.map_err(sqlite)?;
            if has_tables == 0 {
                drop(conn);
                Self::migrate(&writer_pool, &db_display).await?;
            } else {
                Self::check_existing_schema(&mut conn, &migrator, &db_display).await?;
            }
        } else {
            Self::migrate(&writer_pool, &db_display).await?;
        }

        // Opening has its own timeout. Once open, bound SQLite worker lock
        // waits even if an async BEGIN is cancelled.
        let busy_timeout = write_timeout.min(FILE_POOL_WAIT_TIMEOUT);
        writer_pool.set_connect_options(writer_opts.busy_timeout(busy_timeout));
        sqlx::query(&format!(
            "PRAGMA busy_timeout = {}",
            busy_timeout.as_millis()
        ))
        .execute(&writer_pool)
        .await
        .map_err(sqlite)?;

        let read_opts = SqliteConnectOptions::new()
            .filename(&paths.database)
            .read_only(true)
            .busy_timeout(read_timeout.min(FILE_POOL_WAIT_TIMEOUT))
            .pragma("cache_size", "-16384")
            .pragma("temp_store", "MEMORY");
        let read_pool_options = Self::read_pool_options(Self::read_pool_size());
        let interactive_reads = read_pool_options
            .clone()
            .max_connections(2)
            .connect_lazy_with(read_opts.clone());
        let read_pool = read_pool_options.connect_lazy_with(read_opts);

        let checkpointer = WalCheckpointer::lazy(
            SqliteConnectOptions::new()
                .filename(&paths.database)
                .synchronous(SqliteSynchronous::Normal),
            progress,
            read_timeout,
        );
        let projections = Arc::new(ProjectionCache::new());
        let placements = Arc::default();
        let session_index = Arc::new(SessionSummaryIndex::new());
        let has_pending_resume: i64 =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pending_resume LIMIT 1)")
                .fetch_one(&writer_pool)
                .await
                .map_err(sqlite)?;
        let pending_resume_nonempty = Arc::new(AtomicBool::new(has_pending_resume != 0));
        // Avoid a full-log GROUP BY scan at startup on large existing stores:
        // empty databases enable the in-memory summary index immediately in O(1),
        // while non-empty databases seed lazily on the first full-listing query
        // from a read snapshot, adding only the later tail under the writer barrier.
        let has_events: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM event_log LIMIT 1)")
            .fetch_one(&writer_pool)
            .await
            .map_err(sqlite)?;
        if has_events == 0 {
            session_index.enable_empty();
        }
        let write_queue = write_queue::WriteQueue::start(
            paths.database.clone(),
            writer_pool.clone(),
            Arc::clone(&projections),
            Arc::clone(&placements),
            Arc::clone(&session_index),
            Arc::clone(&pending_resume_nonempty),
            write_timeout,
            config,
            checkpointer,
        )
        .await?;
        let runtime_owner = RuntimeOwnerState::file(paths);
        *runtime_owner
            .pending_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = lock;
        Ok(Self {
            writer_pool,
            read_pool,
            interactive_reads,
            write_queue: Some(write_queue),
            read_timeout,
            runtime_owner: Arc::new(runtime_owner),
            projections,
            placements,
            session_index,
            preferences: Arc::new(PreferenceCache::new()),
            pending_resume_nonempty,
            read_only: false,
            project_changes_indexed: true,
            memory_fallback: None,
            exit_reported: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            handoff: Arc::new(WriterHandoffState::new()),
            _memory_keeper: None,
        })
    }

    /// Reserve runtime ownership before SQLite initialization with [`OPEN_TIMEOUT`],
    /// then transfer the lock to the first `claim_runtime_owner` call on the
    /// returned store. Fails on timeout or error without falling back to memory.
    pub async fn connect_runtime(path: &str) -> Result<Self, StoreError> {
        Self::connect_runtime_bounded(path, OPEN_TIMEOUT, WRITE_TIMEOUT, READ_TIMEOUT)
            .await
            .map_err(|(error, _)| error)
    }

    /// Like [`Self::connect_runtime`], but preserves `<db>.server.json` and
    /// `<db>.server.stop` while acquiring `<db>.runtime-owner.lock` during a
    /// live Tier 2 binary upgrade handoff so concurrent discovery probes never
    /// observe a missing discovery file.
    pub async fn connect_runtime_handoff(path: &str) -> Result<Self, StoreError> {
        Self::connect_runtime_bounded_inner(path, OPEN_TIMEOUT, WRITE_TIMEOUT, READ_TIMEOUT, true)
            .await
            .map_err(|(error, _)| error)
    }

    /// Highest applied SQLite migration version on an existing database, opened
    /// read-only (for Tier 2 pre-warm compatibility checks before quiescing a
    /// live predecessor daemon). Returns `Ok(None)` when the file does not exist
    /// or has no migrations table yet.
    pub async fn schema_version_read_only(path: &str) -> Result<Option<i64>, StoreError> {
        let Some(paths) = database_paths(path)
            .map_err(|source| runtime_owner_lock_error(Some(Path::new(path)), source))?
        else {
            return Ok(None);
        };
        if !paths
            .database
            .try_exists()
            .map_err(sqlx::Error::Io)
            .map_err(sqlite)?
        {
            return Ok(None);
        }
        let opts = SqliteConnectOptions::new()
            .filename(&paths.database)
            .read_only(true)
            .busy_timeout(READ_TIMEOUT)
            .pragma("temp_store", "MEMORY");
        let pool = Self::read_pool_options(1)
            .connect_with(opts)
            .await
            .map_err(sqlite)?;
        let db_display = paths.database.display().to_string();
        let _ = Self::verify_read_only_schema(&pool, &db_display).await?;
        let version: Option<i64> =
            sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations WHERE success = 1")
                .fetch_optional(&pool)
                .await
                .map_err(sqlite)?
                .flatten();
        pool.close().await;
        Ok(version)
    }

    /// Highest schema migration version compiled into this `hya-store` binary.
    #[must_use]
    pub fn compiled_schema_version() -> i64 {
        STORE_MIGRATIONS.last().map_or(0, |&(v, _, _)| v)
    }

    /// Strictest [`MigrationCompat`] required to advance a database at
    /// `disk_schema` to [`Self::compiled_schema_version`].
    #[must_use]
    pub fn pending_migration_compat(disk_schema: i64) -> MigrationCompat {
        pending_migration_compat_for(STORE_MIGRATION_COMPAT, disk_schema)
    }

    /// Lowest on-disk schema version from which all pending migrations in this
    /// binary are [`MigrationCompat::OnlineAdditive`].
    #[must_use]
    pub fn min_online_handoff_from_version() -> i64 {
        min_online_handoff_from_version_for(STORE_MIGRATION_COMPAT)
    }

    /// Execute any deferred SQLite schema migrations on a store opened via
    /// [`Self::connect_runtime_handoff`]. Safe and fast (zero write-lock
    /// contention on already-migrated stores) to call right before sending
    /// `HandoffCommit`.
    pub async fn run_pending_migrations(&self) -> Result<(), StoreError> {
        if self.read_only {
            return Ok(());
        }
        let db_display = self.paths().map_or_else(
            || "<memory>".to_owned(),
            |p| p.database.display().to_string(),
        );
        let mut migrator = embedded_migrator(STORE_MIGRATIONS)
            .await
            .map_err(migration)?;
        let expected_version = Self::compiled_schema_version();
        if expected_version > 0
            && Self::migration_fast_path(&self.read_pool, &migrator, expected_version).await
        {
            return Ok(());
        }
        if let Some(queue) = &self.write_queue {
            let (mut tx, _guard) = queue.acquire_raw_transaction().await?;
            Self::check_existing_schema(&mut tx, &migrator, &db_display).await?;
            run_migrations_with_compat(&mut tx, &mut migrator, STORE_MIGRATION_COMPAT).await?;
            tx.commit().await.map_err(sqlite)?;
            return Ok(());
        }
        Self::migrate(&self.writer_pool, &db_display).await
    }

    pub(super) async fn connect_runtime_bounded(
        path: &str,
        open_timeout: Duration,
        write_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, (StoreError, PathBuf)> {
        Self::connect_runtime_bounded_inner(path, open_timeout, write_timeout, read_timeout, false)
            .await
    }

    async fn connect_runtime_bounded_inner(
        path: &str,
        open_timeout: Duration,
        write_timeout: Duration,
        read_timeout: Duration,
        preserve_discovery: bool,
    ) -> Result<Self, (StoreError, PathBuf)> {
        let fallback_path = PathBuf::from(path);
        if let Err(source) = validate_database_arg(path) {
            return Err((
                runtime_owner_lock_error(Some(Path::new(path)), source),
                fallback_path,
            ));
        }
        if path.is_empty() || path == ":memory:" {
            return Self::connect_memory()
                .await
                .map_err(|err| (err, fallback_path));
        }
        let path_owned = path.to_string();
        let resolved_slot = Arc::new(Mutex::new(None));
        let resolved_for_thread = Arc::clone(&resolved_slot);
        let opened = tokio::time::timeout(open_timeout, async move {
            let (paths, lock, fresh) = run_on_detached_thread(move || {
                #[cfg(test)]
                if TEST_STALL_OPEN.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::park();
                }
                let paths = database_paths(&path_owned).map_err(|source| {
                    runtime_owner_lock_error(Some(Path::new(&path_owned)), source)
                })?;
                let Some(paths) = paths else {
                    return Err(runtime_owner_lock_error(
                        Some(Path::new(&path_owned)),
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "expected file-backed database path",
                        ),
                    ));
                };
                *resolved_for_thread
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some(paths.database.clone());
                let lock = acquire_runtime_owner_lock_with(&paths, preserve_discovery)?;
                let fresh = !paths
                    .database
                    .try_exists()
                    .map_err(sqlx::Error::Io)
                    .map_err(sqlite)?;
                restrict_database_mode(&paths.database)
                    .map_err(sqlx::Error::Io)
                    .map_err(sqlite)?;
                Ok((paths, lock, fresh))
            })
            .await?;
            Self::connect_file_inner(
                paths,
                Some(lock),
                fresh,
                preserve_discovery,
                write_timeout,
                read_timeout,
                WriteQueueConfig::default(),
                wal::DEFAULT_CEILING,
            )
            .await
        })
        .await;
        let report_path = resolved_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .unwrap_or(fallback_path);
        match opened {
            Ok(Ok(store)) => Ok(store),
            Ok(Err(err)) => Err((err, report_path)),
            Err(_) => Err((
                StoreError::StorageTimeout {
                    operation: "open",
                    timeout: open_timeout,
                },
                report_path,
            )),
        }
    }

    /// Open a runtime store with [`OPEN_TIMEOUT`], falling back to an in-memory
    /// store when opening exceeds the bound or fails with a storage fault.
    ///
    /// [`StoreError::RuntimeOwnerBusy`], [`StoreError::UnsupportedDatabase`],
    /// and invalid path/URI or symlink-lock errors always propagate rather than
    /// falling back to memory.
    pub async fn connect_runtime_or_memory(path: &str) -> Result<Self, StoreError> {
        Self::connect_runtime_or_memory_with_timeouts(
            path,
            OPEN_TIMEOUT,
            WRITE_TIMEOUT,
            READ_TIMEOUT,
        )
        .await
    }

    /// Test-only helper to open a runtime store or fall back to memory with
    /// custom open, synchronous write, and fallback read bounds.
    #[doc(hidden)]
    pub async fn connect_runtime_or_memory_with_timeouts(
        path: &str,
        open_timeout: Duration,
        write_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, StoreError> {
        match Self::connect_runtime_bounded(path, open_timeout, write_timeout, read_timeout).await {
            Ok(store) => Ok(store),
            Err((error, _)) if !is_open_storage_fault(&error) => Err(error),
            Err((error, report_path)) => {
                Self::connect_memory_fallback(report_path, error.to_string(), read_timeout).await
            }
        }
    }

    async fn connect_memory_fallback(
        path: PathBuf,
        reason: String,
        read_timeout: Duration,
    ) -> Result<Self, StoreError> {
        let mut store = Self::connect_memory().await?;
        store.read_timeout = read_timeout;
        store.memory_fallback = Some(Arc::new(MemoryFallbackInfo {
            path,
            reason: reason.replace(['\n', '\r'], " ").trim().to_string(),
        }));
        Ok(store)
    }

    /// Requested path and open failure reason when this store fell back to memory.
    #[must_use]
    pub fn memory_fallback(&self) -> Option<(&Path, &str)> {
        self.memory_fallback
            .as_deref()
            .map(|info| (info.path.as_path(), info.reason.as_str()))
    }

    /// Wait up to `timeout` for any queued appends to flush to disk and return
    /// an [`ExitDrainReport`] describing the store's final durability status.
    /// Returns immediately when the writer is halted or the store is an
    /// in-memory fallback.
    pub async fn drain_for_exit(&self, timeout: Duration) -> ExitDrainReport {
        if let Some(info) = &self.memory_fallback {
            let event_totals = sqlx::query_as::<_, (i64, i64)>(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(CAST(payload AS BLOB))), 0) FROM event_log",
            )
            .fetch_one(&self.read_pool)
            .await
            .ok();
            let blob_bytes =
                sqlx::query_scalar::<_, i64>("SELECT COALESCE(SUM(size), 0) FROM file_blob")
                    .fetch_one(&self.read_pool)
                    .await
                    .ok()
                    .and_then(|v| u64::try_from(v).ok());
            let events = event_totals
                .as_ref()
                .and_then(|(count, _)| u64::try_from(*count).ok());
            let bytes = event_totals
                .and_then(|(_, ev_bytes)| u64::try_from(ev_bytes).ok())
                .zip(blob_bytes)
                .map(|(e, b)| e.saturating_add(b));
            return ExitDrainReport::InMemoryFallback {
                path: info.path.clone(),
                events,
                bytes,
                reason: info.reason.clone(),
            };
        }
        if let Some(queue) = &self.write_queue {
            return queue.drain_for_exit(timeout).await;
        }
        ExitDrainReport::Clean
    }

    /// Drain pending appends up to `timeout` and write at most one durability
    /// status line to `out` per store instance when the run degraded, left
    /// unpersisted data, or ran in memory.
    pub async fn drain_and_report_exit_to(
        &self,
        timeout: Duration,
        mut out: impl std::io::Write,
    ) -> ExitDrainReport {
        let report = self.drain_for_exit(timeout).await;
        if let Some(line) = report.format_stderr_line()
            && !self
                .exit_reported
                .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            let _ = writeln!(out, "{line}");
        }
        report
    }

    /// Drain pending appends up to `timeout` and emit at most one durability
    /// status line to stderr when the run degraded, left unpersisted data, or
    /// ran in memory.
    pub async fn drain_and_report_exit(&self, timeout: Duration) -> ExitDrainReport {
        self.drain_and_report_exit_to(timeout, std::io::stderr())
            .await
    }

    /// Open an existing database read-only, without initialization or ownership.
    /// SQLite rejects a missing file; projection reads never persist snapshots.
    pub async fn connect_read_only(path: &str) -> Result<Self, StoreError> {
        let Some(paths) = database_paths(path)
            .map_err(|source| runtime_owner_lock_error(Some(Path::new(path)), source))?
        else {
            return Self::connect_memory().await;
        };
        let opts = SqliteConnectOptions::new()
            .filename(&paths.database)
            .read_only(true)
            .busy_timeout(READ_TIMEOUT)
            .pragma("cache_size", "-16384")
            .pragma("temp_store", "MEMORY");
        let pool = Self::read_pool_options(Self::read_pool_size())
            .connect_with(opts)
            .await
            .map_err(sqlite)?;
        let db_display = paths.database.display().to_string();
        let project_changes_indexed = Self::verify_read_only_schema(&pool, &db_display).await?;
        Ok(Self {
            writer_pool: pool.clone(),
            interactive_reads: pool.clone(),
            read_pool: pool,
            write_queue: None,
            read_timeout: READ_TIMEOUT,
            runtime_owner: Arc::new(RuntimeOwnerState::memory()),
            projections: Arc::new(ProjectionCache::new()),
            placements: Arc::default(),
            session_index: Arc::new(SessionSummaryIndex::new()),
            preferences: Arc::new(PreferenceCache::new()),
            pending_resume_nonempty: Arc::new(AtomicBool::new(true)),
            read_only: true,
            project_changes_indexed,
            memory_fallback: None,
            exit_reported: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            handoff: Arc::new(WriterHandoffState::new()),
            _memory_keeper: None,
        })
    }

    /// Open an in-memory store (single connection) and run migrations.
    pub async fn connect_memory() -> Result<Self, StoreError> {
        // sqlx names each `:memory:` database uniquely in shared-cache mode,
        // so connections from these options all reach the same database.
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(sqlite)?
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let keeper = sqlx::ConnectOptions::connect(&opts).await.map_err(sqlite)?;
        let pool = Self::writer_pool_options()
            .connect_with(opts.clone())
            .await
            .map_err(sqlite)?;
        Self::migrate(&pool, "<memory>").await?;
        let interactive_reads = Self::writer_pool_options().connect_lazy_with(opts);
        Ok(Self {
            writer_pool: pool.clone(),
            read_pool: pool,
            interactive_reads,
            write_queue: None,
            read_timeout: READ_TIMEOUT,
            runtime_owner: Arc::new(RuntimeOwnerState::memory()),
            projections: Arc::new(ProjectionCache::new()),
            placements: Arc::default(),
            session_index: Arc::new(SessionSummaryIndex::new()),
            preferences: Arc::new(PreferenceCache::new()),
            pending_resume_nonempty: Arc::new(AtomicBool::new(true)),
            read_only: false,
            project_changes_indexed: true,
            memory_fallback: None,
            exit_reported: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            handoff: Arc::new(WriterHandoffState::new()),
            _memory_keeper: Some(Arc::new(Mutex::new(keeper))),
        })
    }

    async fn verify_read_only_schema(
        pool: &sqlx::SqlitePool,
        db_path: &str,
    ) -> Result<bool, StoreError> {
        let mut conn = pool.acquire().await.map_err(sqlite)?;
        let migrator = embedded_migrator(STORE_MIGRATIONS)
            .await
            .map_err(migration)?;
        Self::check_existing_schema(&mut conn, &migrator, db_path).await?;
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'session_file_change')",
        )
        .fetch_one(&mut *conn)
        .await.map_err(sqlite)
    }

    async fn check_existing_schema(
        conn: &mut sqlx::SqliteConnection,
        migrator: &Migrator,
        db_path: &str,
    ) -> Result<(), StoreError> {
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(sqlite)?;
        if tables.is_empty() {
            return Ok(());
        }
        let unsupported = |reason: String| StoreError::UnsupportedDatabase {
            path: db_path.to_owned(),
            reason,
        };
        if tables.iter().any(|name| name == "resident_actor_claim") {
            return Err(unsupported(
                "legacy v1 table `resident_actor_claim` is present".to_owned(),
            ));
        }
        if !tables.iter().any(|name| name == "_sqlx_migrations") {
            return Err(unsupported("missing `_sqlx_migrations` table".to_owned()));
        }
        let checksum: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT checksum FROM _sqlx_migrations WHERE version = 1 AND success = 1",
        )
        .fetch_optional(&mut *conn)
        .await
        .map_err(sqlite)?;
        if checksum.as_deref() != Some(migrator.migrations[0].checksum.as_ref()) {
            return Err(unsupported("v1 baseline checksum mismatch".to_owned()));
        }
        if !tables.iter().any(|name| name == "schema_meta") {
            return Err(unsupported("missing `schema_meta` table".to_owned()));
        }
        let format_version: Option<String> =
            sqlx::query_scalar("SELECT value FROM schema_meta WHERE key = 'format_version'")
                .fetch_optional(&mut *conn)
                .await
                .map_err(sqlite)?;
        if format_version.as_deref() != Some("2") {
            let found = format_version.unwrap_or_else(|| "missing".to_owned());
            return Err(unsupported(format!(
                "expected schema_meta.format_version = 2, found `{found}`"
            )));
        }
        Ok(())
    }

    async fn migrate(pool: &sqlx::SqlitePool, db_path: &str) -> Result<(), StoreError> {
        let mut migrator = embedded_migrator(STORE_MIGRATIONS)
            .await
            .map_err(migration)?;
        let expected_version = migrator
            .migrations
            .iter()
            .map(|migration| migration.version)
            .max()
            .unwrap_or(0);
        if expected_version > 0
            && Self::migration_fast_path(pool, &migrator, expected_version).await
        {
            return Ok(());
        }
        // Serialize baseline inspection with initialization; SQLite sqlx migration locks are a no-op.
        let mut transaction = pool.begin_with("BEGIN IMMEDIATE").await.map_err(sqlite)?;
        Self::check_existing_schema(&mut transaction, &migrator, db_path).await?;
        run_migrations_with_compat(&mut transaction, &mut migrator, STORE_MIGRATION_COMPAT).await?;
        transaction.commit().await.map_err(sqlite)?;
        Ok(())
    }

    /// Warm-DB fast path: when `PRAGMA user_version` already matches the latest
    /// migration, verify in one read query that `schema_meta.format_version`
    /// and `_sqlx_migrations` still match without taking a `BEGIN IMMEDIATE`
    /// write lock or running SQLx's full migrator scan.
    async fn migration_fast_path(
        pool: &sqlx::SqlitePool,
        migrator: &sqlx::migrate::Migrator,
        expected_version: i64,
    ) -> bool {
        let user_version: i64 = match sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(pool)
            .await
        {
            Ok(version) => version,
            Err(_) => return false,
        };
        if user_version != expected_version {
            return false;
        }
        let expected_count = migrator.migrations.len() as i64;
        let row: Result<(Option<String>, i64, i64, Option<i64>), sqlx::Error> = sqlx::query_as(
            "SELECT
                (SELECT value FROM schema_meta WHERE key = 'format_version'),
                COUNT(*),
                COALESCE(SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END), 0),
                MAX(version)
             FROM _sqlx_migrations",
        )
        .fetch_one(pool)
        .await;
        matches!(
            row,
            Ok((Some(format_version), total, succeeded, Some(max_version)))
                if format_version == "2"
                    && total == expected_count
                    && succeeded == expected_count
                    && max_version == expected_version
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::restrict_database_mode;
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn restrict_database_mode_narrows_existing_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let paths = ["store.db-wal", "store.db-shm"].map(|name| dir.path().join(name));
        restrict_database_mode(&db).unwrap();
        for path in &paths {
            assert!(!path.exists(), "{path:?} was created");
            fs::write(path, b"legacy sidecar").unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        restrict_database_mode(&db).unwrap();
        for path in &paths {
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(fs::read(path).unwrap(), b"legacy sidecar");
        }
    }
}
