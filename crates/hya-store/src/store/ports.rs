//! SQLite implementations of the session capabilities. Local and abstract
//! callers share the same admission, atomicity and cancellation paths.
use super::{
    AgentEffortPreference, AgentModelPreference, BundleClaim, BundleStateEntry, FileBlob,
    GuardedAppend, ModelEffortPreference, Project, ProjectSummary, ReducerRegistry, SessionInfo,
    SessionStore, StoreError, StoreHealth, TranscriptChange, TranscriptChanges,
};
use async_trait::async_trait;
use hya_domain::domain::{
    AgentName, Envelope, Event, EventSeq, FinishCause, MessageId, OwnerRunId, ProjectId,
    Projection, SessionId,
};
use hya_session::store::application::{
    AgentModelPreferences, ModelEffortListing, ProjectAdministration, RuntimeLifecycle,
    SavedPermissions, SessionDirectory,
};
use hya_session::store::ports::{
    BlobInventory, BlobReader, BundleLeases, BundleState, ClaimFence, EffortPreferences,
    EventWriter, HostIndex, ProjectCatalog, ProjectionPin, ProjectionRead, ProjectionRetention,
    ReducerBindings, SessionHistory, SessionLifecycle, SessionLineage, StorageStatus,
    TranscriptCursor, WorkspaceExclusions,
};
use hya_session::store::{
    PendingResume, SavedPermission, SessionPlacement, SessionPlacementObserver,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
impl RuntimeLifecycle for SessionStore {
    fn with_projection_cache_budget(self, bytes: std::num::NonZeroUsize) -> Self {
        SessionStore::with_projection_cache_budget(self, bytes)
    }
    fn claim_runtime_owner(&self, owner: OwnerRunId) -> Result<(), StoreError> {
        SessionStore::claim_runtime_owner(self, owner)
    }
    fn release_runtime_owner(&self, owner: OwnerRunId) -> Result<(), StoreError> {
        SessionStore::release_runtime_owner(self, owner)
    }
    async fn recover_interrupted_turns_excluding(
        &self,
        owner: OwnerRunId,
        exclude: &std::collections::HashSet<SessionId>,
    ) -> Result<super::InterruptedTurnRecovery, StoreError> {
        SessionStore::recover_interrupted_turns_excluding(self, owner, exclude).await
    }
    async fn drain_before_exit(&self) {
        self.drain_and_report_exit(super::EXIT_DRAIN_TIMEOUT).await;
    }
}

impl TranscriptCursor for TranscriptChanges {
    fn take(&mut self, after: u64, through: u64) -> Option<Vec<TranscriptChange>> {
        TranscriptChanges::take(self, after, through)
    }
}

#[async_trait]
impl ProjectionRead for SessionStore {
    async fn session_exists(&self, session: SessionId) -> Result<bool, StoreError> {
        SessionStore::session_exists(self, session).await
    }
    async fn read_projection_core(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError> {
        SessionStore::read_projection_core(self, session).await
    }
    async fn read_projection_shared(
        &self,
        session: SessionId,
    ) -> Result<Arc<Projection>, StoreError> {
        SessionStore::read_projection_shared(self, session).await
    }
    async fn read_projection(&self, session: SessionId) -> Result<Projection, StoreError> {
        SessionStore::read_projection(self, session).await
    }
}

#[async_trait]
impl SessionHistory for SessionStore {
    async fn replay(&self, session: SessionId) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::replay(self, session).await
    }
    async fn replay_page(
        &self,
        session: SessionId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::replay_page(self, session, after, limit).await
    }
    async fn replay_tree(&self, root: SessionId) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::replay_tree(self, root).await
    }
}

#[async_trait]
impl SessionLineage for SessionStore {
    fn cached_parent(&self, session: SessionId) -> Option<Option<SessionId>> {
        SessionStore::cached_parent(self, session)
    }
    fn cached_parent_fast(&self, session: SessionId) -> Option<Option<SessionId>> {
        SessionStore::cached_parent_fast(self, session)
    }
    async fn list_child_sessions(&self, parent: SessionId) -> Result<Vec<SessionId>, StoreError> {
        SessionStore::list_child_sessions(self, parent).await
    }
    async fn list_descendant_sessions(
        &self,
        root: SessionId,
    ) -> Result<Vec<(SessionId, SessionId)>, StoreError> {
        SessionStore::list_descendant_sessions(self, root).await
    }
}

#[async_trait]
impl SessionLifecycle for SessionStore {
    async fn close_open_turns(
        &self,
        session: SessionId,
        cause: FinishCause,
        reason: &str,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::close_open_turns(self, session, cause, reason).await
    }
    async fn take_restart_resume_with_suffix(
        &self,
        session: SessionId,
        owner: OwnerRunId,
        suffix: Option<&str>,
    ) -> Result<Option<(MessageId, Vec<Envelope>)>, StoreError> {
        SessionStore::take_restart_resume_with_suffix(self, session, owner, suffix).await
    }
    async fn delete_session_leaf_at(
        &self,
        session: SessionId,
        last_seq: EventSeq,
    ) -> Result<bool, StoreError> {
        SessionStore::delete_session_leaf_at(self, session, last_seq).await
    }
    async fn delete_session_tree(
        &self,
        session: SessionId,
    ) -> Result<(bool, Vec<SessionId>), StoreError> {
        SessionStore::delete_session_tree(self, session).await
    }
}

impl ProjectionRetention for SessionStore {
    fn pin_projection(&self, session: SessionId) -> ProjectionPin {
        ProjectionPin::hold(SessionStore::pin_projection(self, session))
    }
    fn track_transcript(&self, session: SessionId) -> Box<dyn TranscriptCursor> {
        Box::new(SessionStore::track_transcript(self, session))
    }
    fn projection_cache_under_pressure(&self) -> bool {
        SessionStore::projection_cache_under_pressure(self)
    }
}

impl ReducerBindings for SessionStore {
    fn current_reducer_registry(&self) -> ReducerRegistry {
        SessionStore::current_reducer_registry(self)
    }
    fn set_reducer_registry(&self, registry: &ReducerRegistry) {
        SessionStore::set_reducer_registry(self, registry)
    }
    fn pin_session_reducers(&self, session: SessionId, registry: &ReducerRegistry) {
        SessionStore::pin_session_reducers(self, session, registry)
    }
    fn unpin_session_reducers(&self, sessions: &[SessionId]) {
        SessionStore::unpin_session_reducers(self, sessions)
    }
}

impl StorageStatus for SessionStore {
    fn health(&self) -> StoreHealth {
        SessionStore::health(self)
    }
}

#[async_trait]
impl EventWriter for SessionStore {
    async fn append_event(
        &self,
        session: SessionId,
        event: &Event,
    ) -> Result<(EventSeq, i64), StoreError> {
        SessionStore::append_event(self, session, event).await
    }
    async fn append_events(
        &self,
        session: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::append_events(self, session, events).await
    }
    async fn append_interactive_event(
        &self,
        session: SessionId,
        event: Event,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::append_interactive_event(self, session, event).await
    }
    async fn append_events_with_blobs(
        &self,
        session: SessionId,
        blobs: &[FileBlob],
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::append_events_with_blobs(self, session, blobs, events).await
    }
    async fn append_events_batch_with_blobs(
        &self,
        session: SessionId,
        blobs: Vec<FileBlob>,
        events: Vec<(SessionId, Event)>,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::append_events_batch_with_blobs(self, session, blobs, events).await
    }
    async fn append_guarded(
        &self,
        batch: GuardedAppend,
    ) -> Result<(Vec<Envelope>, Vec<BundleClaim>), StoreError> {
        SessionStore::append_guarded(self, batch).await
    }
    async fn append_durable_barrier(
        &self,
        events: Vec<(SessionId, Event)>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Vec<Envelope>, StoreError> {
        SessionStore::append_durable_barrier(self, events, cancel).await
    }
}

#[async_trait]
impl ClaimFence for SessionStore {
    async fn validate_bundle_claim(&self, claim: &BundleClaim) -> Result<(), StoreError> {
        SessionStore::validate_bundle_claim(self, claim).await
    }
    async fn release_bundle_claim(&self, claim: &BundleClaim) -> Result<(), StoreError> {
        SessionStore::release_bundle_claim(self, claim).await
    }
}

#[async_trait]
impl BundleLeases for SessionStore {
    async fn acquire_bundle_claim(
        &self,
        bundle: &str,
        claim_key: &str,
        owner: &str,
        ttl_ms: Option<u64>,
        metadata: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError> {
        SessionStore::acquire_bundle_claim(self, bundle, claim_key, owner, ttl_ms, metadata).await
    }
    async fn renew_bundle_claim(
        &self,
        claim: &BundleClaim,
        ttl_ms: Option<u64>,
        metadata: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError> {
        SessionStore::renew_bundle_claim(self, claim, ttl_ms, metadata).await
    }
    async fn get_bundle_claim_at(
        &self,
        bundle: &str,
        claim_key: &str,
        now_ms: i64,
    ) -> Result<Option<BundleClaim>, StoreError> {
        SessionStore::get_bundle_claim_at(self, bundle, claim_key, now_ms).await
    }
    async fn list_active_bundle_claims_at(
        &self,
        bundle: &str,
        now_ms: i64,
    ) -> Result<Vec<BundleClaim>, StoreError> {
        SessionStore::list_active_bundle_claims_at(self, bundle, now_ms).await
    }
}

#[async_trait]
impl BundleState for SessionStore {
    async fn get_scoped_bundle_state_entry(
        &self,
        bundle: &str,
        scope: &str,
        key: &str,
    ) -> Result<Option<BundleStateEntry>, StoreError> {
        SessionStore::get_scoped_bundle_state_entry(self, bundle, scope, key).await
    }
    async fn put_scoped_bundle_state(
        &self,
        bundle: &str,
        scope: &str,
        key: &str,
        value: &[u8],
        expected_version: Option<u64>,
    ) -> Result<BundleStateEntry, StoreError> {
        SessionStore::put_scoped_bundle_state(self, bundle, scope, key, value, expected_version)
            .await
    }
}

#[async_trait]
impl ProjectCatalog for SessionStore {
    async fn get_project(&self, id: ProjectId) -> Result<Option<Project>, StoreError> {
        SessionStore::get_project(self, id).await
    }
    async fn list_projects(&self) -> Result<Vec<ProjectSummary>, StoreError> {
        SessionStore::list_projects(self).await
    }
}

#[async_trait]
impl EffortPreferences for SessionStore {
    fn read_timeout(&self) -> Duration {
        SessionStore::read_timeout(self)
    }
    async fn get_agent_effort_preference(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentEffortPreference>, StoreError> {
        SessionStore::get_agent_effort_preference(self, agent_id).await
    }
    async fn get_model_effort_preference(
        &self,
        provider_id: &str,
        model_id: &str,
    ) -> Result<Option<ModelEffortPreference>, StoreError> {
        SessionStore::get_model_effort_preference(self, provider_id, model_id).await
    }
    async fn list_agent_effort_preferences(
        &self,
    ) -> Result<Vec<AgentEffortPreference>, StoreError> {
        SessionStore::list_agent_effort_preferences(self).await
    }
}

#[async_trait]
impl HostIndex for SessionStore {
    async fn unarchived_workdirs(&self) -> Result<Vec<String>, StoreError> {
        Ok(SessionStore::session_placements(self)
            .await?
            .into_values()
            .filter(|p| !p.archived)
            .map(|p| p.workdir)
            .collect())
    }
    async fn find_sessions_with_extension_event(
        &self,
        bundle: &str,
        kind: &str,
    ) -> Result<Vec<SessionId>, StoreError> {
        SessionStore::find_sessions_with_extension_event(self, bundle, kind).await
    }
    async fn project_file_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectFileChange>, StoreError> {
        SessionStore::project_file_changes(self, project, since_millis, limit, exclude).await
    }
    async fn project_session_changes(
        &self,
        project: ProjectId,
        since_millis: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectSessionChange>, StoreError> {
        SessionStore::project_session_changes(self, project, since_millis, limit, exclude).await
    }
}

#[async_trait]
impl BlobReader for SessionStore {
    async fn file_blob(
        &self,
        session: SessionId,
        hash: &str,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        SessionStore::file_blob(self, session, hash).await
    }
}

#[async_trait]
impl BlobInventory for SessionStore {
    async fn file_blob_inventory(
        &self,
        session: SessionId,
    ) -> Result<HashMap<String, u64>, StoreError> {
        SessionStore::file_blob_inventory(self, session).await
    }
    async fn put_file_blob(
        &self,
        session: SessionId,
        hash: &str,
        content: &[u8],
    ) -> Result<(), StoreError> {
        SessionStore::put_file_blob(self, session, hash, content).await
    }
}

impl WorkspaceExclusions for SessionStore {
    fn workspace_exclusions(&self) -> Vec<PathBuf> {
        let Some(paths) = self.paths() else {
            return Vec::new();
        };
        let mut excluded = vec![
            paths.database.clone(),
            paths.lock.clone(),
            paths.discovery.clone(),
            paths.log.clone(),
            paths.stop.clone(),
            paths.relay_identity.clone(),
        ];
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut path = paths.database.as_os_str().to_owned();
            path.push(suffix);
            excluded.push(PathBuf::from(path));
        }
        excluded
    }
}

#[async_trait]
impl SessionDirectory for SessionStore {
    async fn list_sessions_in(
        &self,
        project: Option<ProjectId>,
    ) -> Result<Vec<SessionInfo>, StoreError> {
        SessionStore::list_sessions_in(self, project).await
    }
    async fn session_info(&self, session: SessionId) -> Result<Option<SessionInfo>, StoreError> {
        SessionStore::session_info(self, session).await
    }
    async fn list_pending_resumes(&self) -> Result<Vec<PendingResume>, StoreError> {
        SessionStore::list_pending_resumes(self).await
    }
    fn observe_session_placements(&self, observer: &Arc<SessionPlacementObserver>) {
        SessionStore::observe_session_placements(self, observer)
    }
    async fn session_placements(&self) -> Result<HashMap<SessionId, SessionPlacement>, StoreError> {
        SessionStore::session_placements(self).await
    }
}

#[async_trait]
impl ProjectAdministration for SessionStore {
    async fn project_session_count(&self, id: ProjectId) -> Result<u64, StoreError> {
        SessionStore::project_session_count(self, id).await
    }
    async fn create_project(&self, name: &str, roots: &[String]) -> Result<Project, StoreError> {
        SessionStore::create_project(self, name, roots).await
    }
    async fn update_project(
        &self,
        id: ProjectId,
        name: Option<&str>,
        roots: Option<&[String]>,
    ) -> Result<hya_session::store::application::ProjectUpdate, StoreError> {
        self.update_project_with_changes(id, name, roots).await
    }
    async fn delete_project(&self, id: ProjectId) -> Result<bool, StoreError> {
        SessionStore::delete_project(self, id).await
    }
    async fn ensure_project_for_path(&self, path: &str) -> Result<(Project, bool), StoreError> {
        SessionStore::ensure_project_for_path(self, path).await
    }
}

#[async_trait]
impl SavedPermissions for SessionStore {
    async fn list_saved_permissions(
        &self,
        project_id: Option<&str>,
    ) -> Result<Vec<SavedPermission>, StoreError> {
        SessionStore::list_saved_permissions(self, project_id).await
    }
    async fn saved_permission(&self, id: &str) -> Result<Option<SavedPermission>, StoreError> {
        SessionStore::saved_permission(self, id).await
    }
    async fn remove_saved_permission(&self, id: &str) -> Result<(), StoreError> {
        SessionStore::remove_saved_permission(self, id).await
    }
    async fn save_permission(&self, entry: &SavedPermission) -> Result<(), StoreError> {
        SessionStore::save_permission(self, entry).await
    }
}

#[async_trait]
impl ModelEffortListing for SessionStore {
    async fn list_model_effort_preferences(
        &self,
    ) -> Result<Vec<ModelEffortPreference>, StoreError> {
        SessionStore::list_model_effort_preferences(self).await
    }
}

#[async_trait]
impl AgentModelPreferences for SessionStore {
    async fn list_agent_model_preferences(&self) -> Result<Vec<AgentModelPreference>, StoreError> {
        SessionStore::list_agent_model_preferences(self).await
    }
    async fn upsert_agent_model_preference(
        &self,
        owner: OwnerRunId,
        entry: &AgentModelPreference,
    ) -> Result<(), StoreError> {
        SessionStore::upsert_agent_model_preference(self, owner, entry).await
    }
    async fn remove_agent_model_preference(
        &self,
        owner: OwnerRunId,
        agent: &AgentName,
    ) -> Result<(), StoreError> {
        SessionStore::remove_agent_model_preference(self, owner, agent).await
    }
    async fn upsert_agent_effort_preference(
        &self,
        owner: OwnerRunId,
        agent_id: &str,
        effort: &str,
        updated_at: i64,
    ) -> Result<(), StoreError> {
        SessionStore::upsert_agent_effort_preference(self, owner, agent_id, effort, updated_at)
            .await
    }
    async fn clear_agent_effort_preference(
        &self,
        owner: OwnerRunId,
        agent_id: &str,
    ) -> Result<(), StoreError> {
        SessionStore::clear_agent_effort_preference(self, owner, agent_id).await
    }
    async fn upsert_model_effort_preference(
        &self,
        owner: OwnerRunId,
        provider_id: &str,
        model_id: &str,
        effort: &str,
        updated_at: i64,
    ) -> Result<(), StoreError> {
        SessionStore::upsert_model_effort_preference(
            self,
            owner,
            provider_id,
            model_id,
            effort,
            updated_at,
        )
        .await
    }
    async fn clear_model_effort_preference(
        &self,
        owner: OwnerRunId,
        provider_id: &str,
        model_id: &str,
    ) -> Result<(), StoreError> {
        SessionStore::clear_model_effort_preference(self, owner, provider_id, model_id).await
    }
}
