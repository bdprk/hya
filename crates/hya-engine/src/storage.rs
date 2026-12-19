//! Storage requirements of each entry point. Small consumers accept a single
//! capability directly. A session engine keeps one commit authority per log.
use hya_session::store::ports::{
    BlobInventory, BlobReader, BundleLeases, BundleState, ClaimFence, EffortPreferences,
    EventWriter, HostIndex, ProjectCatalog, ProjectionRead, ProjectionRetention, ReducerBindings,
    SessionHistory, SessionLifecycle, SessionLineage, StorageStatus, WorkspaceExclusions,
};
use std::sync::Arc;

/// Read-only usage reports, including child session traversal.
pub trait UsageReader: ProjectionRead + SessionLineage {}
impl<T: ProjectionRead + SessionLineage + ?Sized> UsageReader for T {}

/// Capture prior contents and read the folded workspace.
pub trait SnapshotStorage: ProjectionRead + BlobInventory {}
impl<T: ProjectionRead + BlobInventory + ?Sized> SnapshotStorage for T {}

/// Watch workspace changes without interpreting driver-specific file names.
pub trait WorkspaceStorage: ProjectionRead + WorkspaceExclusions {}
impl<T: ProjectionRead + WorkspaceExclusions + ?Sized> WorkspaceStorage for T {}

/// The durable side of the bundle host. No turn gates or reducer registration.
pub trait HostStorage:
    UsageReader
    + SessionHistory
    + ProjectCatalog
    + HostIndex
    + EventWriter
    + ClaimFence
    + BundleLeases
    + BundleState
{
}
impl<
    T: UsageReader
        + SessionHistory
        + ProjectCatalog
        + HostIndex
        + EventWriter
        + ClaimFence
        + BundleLeases
        + BundleState
        + ?Sized,
> HostStorage for T
{
}

/// The session kernel. Bundle state and lease acquisition are private to the host.
pub trait EngineStorage:
    UsageReader
    + SessionHistory
    + SnapshotStorage
    + WorkspaceStorage
    + SessionLineage
    + SessionLifecycle
    + ProjectionRetention
    + ReducerBindings
    + StorageStatus
    + EventWriter
    + ClaimFence
    + BlobReader
{
}
impl<
    T: UsageReader
        + SessionHistory
        + SnapshotStorage
        + WorkspaceStorage
        + SessionLineage
        + SessionLifecycle
        + ProjectionRetention
        + ReducerBindings
        + StorageStatus
        + EventWriter
        + ClaimFence
        + BlobReader
        + ?Sized,
> EngineStorage for T
{
}

/// The log, workspace catalog and user preferences may have different owners.
/// Use one log for every operation that must agree on an event sequence,
/// including guards, reducer generations, snapshots and replay.
pub struct StoragePorts {
    pub log: Arc<dyn EngineStorage>,
    pub projects: Arc<dyn ProjectCatalog>,
    pub preferences: Arc<dyn EffortPreferences>,
}

/// Convenience for deployments with a single storage adapter.
impl<T> From<T> for StoragePorts
where
    T: EngineStorage + ProjectCatalog + EffortPreferences + 'static,
{
    fn from(store: T) -> Self {
        let store = Arc::new(store);
        Self {
            projects: store.clone(),
            preferences: store.clone(),
            log: store,
        }
    }
}
