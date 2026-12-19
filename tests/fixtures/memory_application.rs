//! Minimal host index, permissions and project services for the event journal.
use crate::journal::Journal;
use async_trait::async_trait;
use hya_domain::domain::{AgentName, OwnerRunId, ProjectId, SessionId};
use hya_session::store::{application::*, ports::*, *};
use std::{collections::HashMap, sync::Arc};

// This host has no installed extensions or persisted preferences. Fail writes
// explicitly so accidental dependencies during startup surface immediately.
fn read_only<T>() -> Result<T, StoreError> {
    Err(StoreError::InvalidEvent("read-only host settings".into()))
}

#[async_trait]
impl HostIndex for Journal {
    async fn unarchived_workdirs(&self) -> Result<Vec<String>, StoreError> {
        Ok(self
            .placements()
            .into_values()
            .filter(|p| !p.archived)
            .map(|p| p.workdir)
            .collect())
    }
    async fn find_sessions_with_extension_event(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Vec<SessionId>, StoreError> {
        Ok(vec![])
    }
    async fn project_file_changes(
        &self,
        _: ProjectId,
        _: i64,
        _: usize,
        _: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectFileChange>, StoreError> {
        Ok(vec![])
    }
    async fn project_session_changes(
        &self,
        _: ProjectId,
        _: i64,
        _: usize,
        _: Option<SessionId>,
    ) -> Result<Vec<hya_domain::domain::ProjectSessionChange>, StoreError> {
        Ok(vec![])
    }
}

#[async_trait]
impl BundleLeases for Journal {
    async fn acquire_bundle_claim(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: Option<u64>,
        _: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError> {
        read_only()
    }
    async fn renew_bundle_claim(
        &self,
        _: &BundleClaim,
        _: Option<u64>,
        _: Option<&serde_json::Value>,
    ) -> Result<BundleClaim, StoreError> {
        read_only()
    }
    async fn get_bundle_claim_at(
        &self,
        _: &str,
        _: &str,
        _: i64,
    ) -> Result<Option<BundleClaim>, StoreError> {
        Ok(None)
    }
    async fn list_active_bundle_claims_at(
        &self,
        _: &str,
        _: i64,
    ) -> Result<Vec<BundleClaim>, StoreError> {
        Ok(vec![])
    }
}

#[async_trait]
impl BundleState for Journal {
    async fn get_scoped_bundle_state_entry(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Option<BundleStateEntry>, StoreError> {
        Ok(None)
    }
    async fn put_scoped_bundle_state(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &[u8],
        _: Option<u64>,
    ) -> Result<BundleStateEntry, StoreError> {
        read_only()
    }
}

#[async_trait]
impl ModelEffortListing for Journal {
    async fn list_model_effort_preferences(
        &self,
    ) -> Result<Vec<ModelEffortPreference>, StoreError> {
        Ok(vec![])
    }
}

#[async_trait]
impl AgentModelPreferences for Journal {
    async fn list_agent_model_preferences(&self) -> Result<Vec<AgentModelPreference>, StoreError> {
        Ok(vec![])
    }
    async fn upsert_agent_model_preference(
        &self,
        _: OwnerRunId,
        _: &AgentModelPreference,
    ) -> Result<(), StoreError> {
        read_only()
    }
    async fn remove_agent_model_preference(
        &self,
        _: OwnerRunId,
        _: &AgentName,
    ) -> Result<(), StoreError> {
        read_only()
    }
    async fn upsert_agent_effort_preference(
        &self,
        _: OwnerRunId,
        _: &str,
        _: &str,
        _: i64,
    ) -> Result<(), StoreError> {
        read_only()
    }
    async fn clear_agent_effort_preference(
        &self,
        _: OwnerRunId,
        _: &str,
    ) -> Result<(), StoreError> {
        read_only()
    }
    async fn upsert_model_effort_preference(
        &self,
        _: OwnerRunId,
        _: &str,
        _: &str,
        _: &str,
        _: i64,
    ) -> Result<(), StoreError> {
        read_only()
    }
    async fn clear_model_effort_preference(
        &self,
        _: OwnerRunId,
        _: &str,
        _: &str,
    ) -> Result<(), StoreError> {
        read_only()
    }
}

#[async_trait]
impl SessionDirectory for Journal {
    async fn list_sessions_in(
        &self,
        project: Option<ProjectId>,
    ) -> Result<Vec<SessionInfo>, StoreError> {
        Ok(self.session_rows(project))
    }
    async fn session_info(&self, session: SessionId) -> Result<Option<SessionInfo>, StoreError> {
        Ok(self
            .session_rows(None)
            .into_iter()
            .find(|row| row.session == session))
    }
    async fn list_pending_resumes(&self) -> Result<Vec<PendingResume>, StoreError> {
        Ok(vec![])
    }
    fn observe_session_placements(&self, _: &Arc<SessionPlacementObserver>) {}
    async fn session_placements(&self) -> Result<HashMap<SessionId, SessionPlacement>, StoreError> {
        Ok(self.placements())
    }
}

#[async_trait]
impl ProjectAdministration for Journal {
    async fn project_session_count(&self, _: ProjectId) -> Result<u64, StoreError> {
        Ok(0)
    }
    async fn create_project(&self, _: &str, _: &[String]) -> Result<Project, StoreError> {
        read_only()
    }
    async fn update_project(
        &self,
        _: ProjectId,
        _: Option<&str>,
        _: Option<&[String]>,
    ) -> Result<ProjectUpdate, StoreError> {
        read_only()
    }
    async fn delete_project(&self, _: ProjectId) -> Result<bool, StoreError> {
        read_only()
    }
    async fn ensure_project_for_path(&self, _: &str) -> Result<(Project, bool), StoreError> {
        read_only()
    }
}

#[async_trait]
impl SavedPermissions for Journal {
    async fn list_saved_permissions(
        &self,
        _: Option<&str>,
    ) -> Result<Vec<SavedPermission>, StoreError> {
        Ok(vec![])
    }
    async fn saved_permission(&self, _: &str) -> Result<Option<SavedPermission>, StoreError> {
        Ok(None)
    }
    async fn remove_saved_permission(&self, _: &str) -> Result<(), StoreError> {
        read_only()
    }
    async fn save_permission(&self, _: &SavedPermission) -> Result<(), StoreError> {
        read_only()
    }
}
