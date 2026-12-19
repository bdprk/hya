//! Capabilities used by individual storage clients. A runtime composes the
//! capabilities it needs. No SQL connection or transaction crosses this boundary.
use super::{
    AgentEffortPreference, BundleClaim, BundleStateEntry, FileBlob, GuardedAppend,
    ModelEffortPreference, Project, ProjectSummary, ReducerRegistry, StoreError, StoreHealth,
    TranscriptChange,
};
use async_trait::async_trait;
use hya_domain::domain::{
    Envelope, Event, EventSeq, FinishCause, MessageId, OwnerRunId, ProjectId, Projection, SessionId,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// A turn holds this handle until it no longer needs its cached projection.
#[must_use = "dropping the guard immediately releases the projection"]
pub struct ProjectionPin {
    _guard: Box<dyn Send + Sync>,
}

impl ProjectionPin {
    pub fn hold(guard: impl Send + Sync + 'static) -> Self {
        Self {
            _guard: Box::new(guard),
        }
    }
}

/// Drain the invalidations between two cuts. Return None if the fold was
/// rebuilt or there is a gap, so the caller rebuilds its request.
pub trait TranscriptCursor: Send + Sync {
    fn take(&mut self, after: u64, through: u64) -> Option<Vec<TranscriptChange>>;
}

/// Read a consistent fold. Core reads may skip extensions. Shared reads include their rendered state.
#[async_trait]
pub trait ProjectionRead: Send + Sync {
    async fn session_exists(&self, session: SessionId) -> Result<bool, StoreError>;
    async fn read_projection_core(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError> {
        self.read_projection_shared(session).await
    }
    async fn read_projection_shared(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError>;
    async fn read_projection(&self, session: SessionId) -> Result<Projection, StoreError> {
        Ok((*self.read_projection_shared(session).await?).clone())
    }
}

/// Replay committed envelopes in log order.
#[async_trait]
pub trait SessionHistory: Send + Sync {
    async fn replay(&self, session: SessionId) -> Result<Vec<Envelope>, StoreError>;
    /// Read strictly after the given sequence. Zero means the entire remaining tail.
    async fn replay_page(
        &self,
        session: SessionId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Envelope>, StoreError> {
        let mut entries = self.replay(session).await?;
        entries.retain(|e| e.seq.0 > after);
        if limit != 0 {
            entries.truncate(limit as usize);
        }
        Ok(entries)
    }
    async fn replay_tree(&self, root: SessionId) -> Result<Vec<Envelope>, StoreError>;
}

/// Navigate active sessions without materializing a transcript. An outer None is a cache miss.
#[async_trait]
pub trait SessionLineage: Send + Sync {
    fn cached_parent(&self, _session: SessionId) -> Option<Option<SessionId>> {
        None
    }
    fn cached_parent_fast(&self, _session: SessionId) -> Option<Option<SessionId>> {
        None
    }
    async fn list_child_sessions(&self, parent: SessionId) -> Result<Vec<SessionId>, StoreError>;
    /// Every descendant of `root` with its parent; a parent precedes its children.
    async fn list_descendant_sessions(
        &self,
        root: SessionId,
    ) -> Result<Vec<(SessionId, SessionId)>, StoreError> {
        let mut tree = Vec::new();
        let mut seen = std::collections::HashSet::from([root]);
        let mut next = 0;
        let mut parent = root;
        loop {
            for child in self.list_child_sessions(parent).await? {
                if seen.insert(child) {
                    tree.push((child, parent));
                }
            }
            let Some(&(s, _)) = tree.get(next) else {
                return Ok(tree);
            };
            parent = s;
            next += 1;
        }
    }
}

/// Coordinate terminal events, subtree removal and resumption under the active owner.
#[async_trait]
pub trait SessionLifecycle: Send + Sync {
    async fn close_open_turns(
        &self,
        session: SessionId,
        cause: FinishCause,
        reason: &str,
    ) -> Result<Vec<Envelope>, StoreError>;
    async fn take_restart_resume_with_suffix(
        &self,
        session: SessionId,
        owner: OwnerRunId,
        suffix: Option<&str>,
    ) -> Result<Option<(MessageId, Vec<Envelope>)>, StoreError>;
    /// Remove a single session only if its sequence is unchanged and it has
    /// no children. Check both conditions in the same transaction as removal.
    async fn delete_session_leaf_at(
        &self,
        session: SessionId,
        last_seq: EventSeq,
    ) -> Result<bool, StoreError>;
    async fn delete_session_tree(
        &self,
        session: SessionId,
    ) -> Result<(bool, Vec<SessionId>), StoreError>;
}

/// Bound the working set and retain a fold for a running turn.
pub trait ProjectionRetention: Send + Sync {
    fn pin_projection(&self, session: SessionId) -> ProjectionPin;
    fn track_transcript(&self, session: SessionId) -> Box<dyn TranscriptCursor>;
    fn projection_cache_under_pressure(&self) -> bool;
}

/// Publish and pin extension reducers at a runtime generation boundary.
pub trait ReducerBindings: Send + Sync {
    fn current_reducer_registry(&self) -> ReducerRegistry;
    fn set_reducer_registry(&self, registry: &ReducerRegistry);
    fn pin_session_reducers(&self, session: SessionId, registry: &ReducerRegistry);
    fn unpin_session_reducers(&self, sessions: &[SessionId]);
}

/// Durability information independent of the underlying driver.
pub trait StorageStatus: Send + Sync {
    fn health(&self) -> StoreHealth;
}

/// Append batches atomically. Guards, claim changes, blobs and sequence checks share one commit.
/// The default write paths use a single guarded batch. Implement durability separately:
/// a normal append may be acknowledged before persistence.
#[async_trait]
pub trait EventWriter: Send + Sync {
    async fn append_event(
        &self,
        session: SessionId,
        event: &Event,
    ) -> Result<(EventSeq, i64), StoreError> {
        let entries = self.append_events(session, vec![event.clone()]).await?;
        let [entry] = entries.as_slice() else {
            return Err(StoreError::InvalidEvent(
                "expected one envelope for one event".into(),
            ));
        };
        Ok((entry.seq, entry.ts_millis))
    }
    async fn append_events(
        &self,
        session: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, StoreError> {
        self.append_events_with_blobs(session, &[], events).await
    }
    /// Adapters with a write queue can reserve priority for interactive prompts.
    async fn append_interactive_event(
        &self,
        session: SessionId,
        event: Event,
    ) -> Result<Vec<Envelope>, StoreError> {
        self.append_events(session, vec![event]).await
    }
    async fn append_events_with_blobs(
        &self,
        session: SessionId,
        blobs: &[FileBlob],
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, StoreError> {
        let events = events.into_iter().map(|event| (session, event)).collect();
        self.append_events_batch_with_blobs(session, blobs.to_vec(), events)
            .await
    }
    async fn append_events_batch_with_blobs(
        &self,
        session: SessionId,
        blobs: Vec<FileBlob>,
        events: Vec<(SessionId, Event)>,
    ) -> Result<Vec<Envelope>, StoreError> {
        let blobs = blobs
            .into_iter()
            .map(|(hash, bytes)| (session, hash, bytes))
            .collect();
        let (entries, _) = self
            .append_guarded(GuardedAppend {
                blobs,
                events,
                ..GuardedAppend::default()
            })
            .await?;
        Ok(entries)
    }
    async fn append_guarded(
        &self,
        batch: GuardedAppend,
    ) -> Result<(Vec<Envelope>, Vec<BundleClaim>), StoreError>;
    async fn append_durable_barrier(
        &self,
        events: Vec<(SessionId, Event)>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Vec<Envelope>, StoreError>;
}

/// Check or release an existing lease. Acquisition rights are separate.
#[async_trait]
pub trait ClaimFence: Send + Sync {
    async fn validate_bundle_claim(&self, claim: &BundleClaim) -> Result<(), StoreError>;
    async fn release_bundle_claim(&self, claim: &BundleClaim) -> Result<(), StoreError>;
}

/// Acquire and renew expiring bundle leases and inspect the active claims.
#[async_trait]
pub trait BundleLeases: Send + Sync {
    async fn acquire_bundle_claim(
        &self,
        bundle: &str,
        claim_key: &str,
        owner: &str,
        ttl_ms: Option<u64>,
        metadata: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError>;
    async fn renew_bundle_claim(
        &self,
        claim: &BundleClaim,
        ttl_ms: Option<u64>,
        metadata: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError>;
    async fn get_bundle_claim_at(
        &self,
        bundle: &str,
        claim_key: &str,
        now_ms: i64,
    ) -> Result<Option<BundleClaim>, StoreError>;
    async fn list_active_bundle_claims_at(
        &self,
        bundle: &str,
        now_ms: i64,
    ) -> Result<Vec<BundleClaim>, StoreError>;
}

/// Scoped bundle records with optimistic version checks.
#[async_trait]
pub trait BundleState: Send + Sync {
    async fn get_scoped_bundle_state_entry(
        &self,
        bundle: &str,
        scope: &str,
        key: &str,
    ) -> Result<Option<BundleStateEntry>, StoreError>;
    async fn put_scoped_bundle_state(
        &self,
        bundle: &str,
        scope: &str,
        key: &str,
        value: &[u8],
        expected_version: Option<u64>,
    ) -> Result<BundleStateEntry, StoreError>;
}

/// Resolve workspace ownership and available projects.
#[async_trait]
pub trait ProjectCatalog: Send + Sync {
    async fn get_project(&self, id: ProjectId) -> Result<Option<Project>, StoreError>;
    async fn list_projects(&self) -> Result<Vec<ProjectSummary>, StoreError>;
}

/// Read explicit reasoning settings without access to preference mutation.
#[async_trait]
pub trait EffortPreferences: Send + Sync {
    fn read_timeout(&self) -> Duration;
    async fn get_agent_effort_preference(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentEffortPreference>, StoreError>;
    async fn get_model_effort_preference(
        &self,
        provider_id: &str,
        model_id: &str,
    ) -> Result<Option<ModelEffortPreference>, StoreError>;
    async fn list_agent_effort_preferences(&self)
    -> Result<Vec<AgentEffortPreference>, StoreError>;
}

/// Discover sessions and changes visible to the bundle host.
#[async_trait]
pub trait HostIndex: Send + Sync {
    /// Recorded working directories of sessions that are not archived,
    /// including acknowledged writes. Must not fold transcripts.
    async fn unarchived_workdirs(&self) -> Result<Vec<String>, StoreError>;
    async fn find_sessions_with_extension_event(
        &self,
        bundle: &str,
        kind: &str,
    ) -> Result<Vec<SessionId>, StoreError>;
    async fn project_file_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectFileChange>, StoreError>;
    async fn project_session_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectSessionChange>, StoreError>;
}

/// Read one content-addressed session blob.
#[async_trait]
pub trait BlobReader: Send + Sync {
    async fn file_blob(
        &self,
        session: SessionId,
        hash: &str,
    ) -> Result<Option<Vec<u8>>, StoreError>;
}

/// Budget and persist session snapshots.
#[async_trait]
pub trait BlobInventory: Send + Sync {
    async fn file_blob_inventory(
        &self,
        session: SessionId,
    ) -> Result<HashMap<String, u64>, StoreError>;
    async fn put_file_blob(
        &self,
        session: SessionId,
        hash: &str,
        content: &[u8],
    ) -> Result<(), StoreError>;
}

/// Paths owned by the storage implementation, excluded from workspace change detection.
pub trait WorkspaceExclusions: Send + Sync {
    fn workspace_exclusions(&self) -> Vec<PathBuf>;
}
