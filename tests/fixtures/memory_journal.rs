//! In-memory event log for the public engine and application tests. It has no
//! write queue or projection cache. Every read folds the committed envelopes.
//! No extension leases, crash recovery, or durable acknowledgements are offered.
use async_trait::async_trait;
use hya_domain::domain::{
    Envelope, EventSeq, FinishCause, MessageId, OwnerRunId, ProjectId, Projection, SessionId,
};
use hya_session::store::{ports::*, *};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

type Result<T> = std::result::Result<T, StoreError>;

#[derive(Default)]
struct State {
    rows: HashMap<SessionId, Vec<Envelope>>,
    blobs: HashMap<(SessionId, String), Vec<u8>>,
    reject_next: bool,
    owner: Option<OwnerRunId>,
    fail_recovery: bool,
    actions: Vec<Step>,
    projection_reads: usize,
}

#[derive(Clone, Default)]
pub struct Journal(Arc<Mutex<State>>);

impl Journal {
    pub fn session_rows(&self, project: Option<ProjectId>) -> Vec<SessionInfo> {
        let state = self.0.lock().unwrap();
        let mut entries: Vec<_> = state
            .rows
            .iter()
            .filter_map(|(&session, events)| {
                if project.is_some() && Projection::from_events(events).session.project != project {
                    return None;
                }
                Some(SessionInfo {
                    session,
                    started_millis: events.first()?.ts_millis,
                    updated_millis: events.last()?.ts_millis,
                    events: events.len() as u64,
                })
            })
            .collect();
        entries.sort_unstable_by_key(|r| std::cmp::Reverse((r.updated_millis, r.session)));
        entries
    }

    /// Placements folded from each session's committed envelopes.
    pub fn placements(&self) -> HashMap<SessionId, SessionPlacement> {
        let state = self.0.lock().unwrap();
        state
            .rows
            .iter()
            .filter_map(|(&session, events)| {
                let s = Projection::from_events(events).session;
                Some((
                    session,
                    SessionPlacement {
                        parent: s.parent,
                        project: s.project,
                        archived: s.is_archived(),
                        workdir: s.workdir?,
                        archive_seq: EventSeq(0),
                    },
                ))
            })
            .collect()
    }

    /// Projections folded through [`ProjectionRead`] so far.
    pub fn projection_reads(&self) -> usize {
        self.0.lock().unwrap().projection_reads
    }

    pub fn reject_next(&self) {
        self.0.lock().unwrap().reject_next = true;
    }

    pub fn from_replay(session: SessionId, entries: Vec<Envelope>) -> Self {
        let journal = Self::default();
        journal.0.lock().unwrap().rows.insert(session, entries);
        journal
    }
}

fn unsupported<T>(operation: &str) -> Result<T> {
    Err(StoreError::InvalidEvent(format!(
        "test journal does not support {operation}"
    )))
}

#[async_trait]
impl EventWriter for Journal {
    async fn append_guarded(
        &self,
        batch: GuardedAppend,
    ) -> Result<(Vec<Envelope>, Vec<BundleClaim>)> {
        if batch.fence.is_some() || !batch.acquire.is_empty() || !batch.release.is_empty() {
            return unsupported("leases");
        }
        let mut state = self.0.lock().unwrap();
        for (session, expected) in batch.expect {
            let actual = state
                .rows
                .get(&session)
                .and_then(|r| r.last())
                .map_or(0, |e| e.seq.0);
            if actual != expected.0 {
                return Err(StoreError::StaleSessionSeq {
                    session,
                    expected: expected.0,
                    actual,
                });
            }
        }
        if batch
            .events
            .iter()
            .any(|(s, e)| e.session().is_some_and(|id| id != *s))
        {
            return Err(StoreError::InvalidEvent("wrong session".into()));
        }
        if std::mem::take(&mut state.reject_next) {
            return Err(StoreError::InvalidEvent("injected write failure".into()));
        }
        for (s, hash, bytes) in batch.blobs {
            state.blobs.insert((s, hash), bytes);
        }
        let mut written = Vec::new();
        for (s, event) in batch.events {
            let rows = state.rows.entry(s).or_default();
            let seq = EventSeq(rows.len() as u64 + 1);
            let entry = Envelope {
                seq,
                ts_millis: seq.0 as i64,
                event,
            };
            rows.push(entry.clone());
            written.push(entry);
        }
        Ok((written, vec![]))
    }
    async fn append_durable_barrier(
        &self,
        _: Vec<(SessionId, hya_domain::domain::Event)>,
        _: &CancellationToken,
    ) -> Result<Vec<Envelope>> {
        unsupported("durability barriers")
    }
}

#[async_trait]
impl ProjectionRead for Journal {
    async fn session_exists(&self, s: SessionId) -> Result<bool> {
        Ok(self.0.lock().unwrap().rows.contains_key(&s))
    }
    async fn read_projection_shared(&self, s: SessionId) -> Result<Arc<Projection>> {
        self.0.lock().unwrap().projection_reads += 1;
        Ok(Arc::new(Projection::from_events(&self.replay(s).await?)))
    }
}

#[async_trait]
impl SessionHistory for Journal {
    async fn replay(&self, s: SessionId) -> Result<Vec<Envelope>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .rows
            .get(&s)
            .cloned()
            .unwrap_or_default())
    }
    async fn replay_tree(&self, s: SessionId) -> Result<Vec<Envelope>> {
        if !self.list_child_sessions(s).await?.is_empty() {
            return unsupported("tree replay");
        }
        self.replay(s).await
    }
}

#[async_trait]
impl SessionLineage for Journal {
    async fn list_child_sessions(&self, parent: SessionId) -> Result<Vec<SessionId>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .rows
            .iter()
            .filter_map(|(id, rows)| {
                (Projection::from_events(rows).session.parent == Some(parent)).then_some(*id)
            })
            .collect())
    }
}

#[async_trait]
impl SessionLifecycle for Journal {
    async fn close_open_turns(
        &self,
        _: SessionId,
        _: FinishCause,
        _: &str,
    ) -> Result<Vec<Envelope>> {
        unsupported("crash recovery")
    }
    async fn take_restart_resume_with_suffix(
        &self,
        _: SessionId,
        _: OwnerRunId,
        _: Option<&str>,
    ) -> Result<Option<(MessageId, Vec<Envelope>)>> {
        Ok(None)
    }
    async fn delete_session_leaf_at(&self, id: SessionId, observed: EventSeq) -> Result<bool> {
        let mut state = self.0.lock().unwrap();
        if state
            .rows
            .get(&id)
            .and_then(|log| log.last())
            .map(|e| e.seq)
            != Some(observed)
            || state
                .rows
                .values()
                .any(|log| Projection::from_events(log).session.parent == Some(id))
        {
            return Ok(false);
        }
        state.rows.remove(&id);
        state.blobs.retain(|(session, _), _| *session != id);
        Ok(true)
    }
    async fn delete_session_tree(&self, _: SessionId) -> Result<(bool, Vec<SessionId>)> {
        unsupported("deletion")
    }
}

struct Rebuild;
impl TranscriptCursor for Rebuild {
    fn take(&mut self, _: u64, _: u64) -> Option<Vec<TranscriptChange>> {
        None
    }
}
impl ProjectionRetention for Journal {
    fn pin_projection(&self, _: SessionId) -> ProjectionPin {
        ProjectionPin::hold(())
    }
    fn track_transcript(&self, _: SessionId) -> Box<dyn TranscriptCursor> {
        Box::new(Rebuild)
    }
    fn projection_cache_under_pressure(&self) -> bool {
        false
    }
}
impl ReducerBindings for Journal {
    fn current_reducer_registry(&self) -> ReducerRegistry {
        ReducerRegistry::empty()
    }
    fn set_reducer_registry(&self, r: &ReducerRegistry) {
        assert!(r.is_empty());
    }
    fn pin_session_reducers(&self, _: SessionId, r: &ReducerRegistry) {
        assert!(r.is_empty());
    }
    fn unpin_session_reducers(&self, _: &[SessionId]) {}
}
impl StorageStatus for Journal {
    fn health(&self) -> StoreHealth {
        StoreHealth::Healthy
    }
}
impl WorkspaceExclusions for Journal {
    fn workspace_exclusions(&self) -> Vec<PathBuf> {
        vec![]
    }
}
#[async_trait]
impl ClaimFence for Journal {
    async fn validate_bundle_claim(&self, _: &BundleClaim) -> Result<()> {
        unsupported("leases")
    }
    async fn release_bundle_claim(&self, _: &BundleClaim) -> Result<()> {
        unsupported("leases")
    }
}
#[async_trait]
impl BlobReader for Journal {
    async fn file_blob(&self, s: SessionId, hash: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .blobs
            .get(&(s, hash.to_owned()))
            .cloned())
    }
}
#[async_trait]
impl BlobInventory for Journal {
    async fn file_blob_inventory(&self, s: SessionId) -> Result<HashMap<String, u64>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .blobs
            .iter()
            .filter(|((id, _), _)| *id == s)
            .map(|((_, hash), data)| (hash.clone(), data.len() as u64))
            .collect())
    }
    async fn put_file_blob(&self, s: SessionId, hash: &str, data: &[u8]) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .blobs
            .insert((s, hash.to_owned()), data.to_vec());
        Ok(())
    }
}
#[async_trait]
impl ProjectCatalog for Journal {
    async fn get_project(&self, _: ProjectId) -> Result<Option<Project>> {
        Ok(None)
    }
    async fn list_projects(&self) -> Result<Vec<ProjectSummary>> {
        Ok(vec![])
    }
}
#[async_trait]
impl EffortPreferences for Journal {
    fn read_timeout(&self) -> Duration {
        Duration::from_secs(1)
    }
    async fn get_agent_effort_preference(&self, _: &str) -> Result<Option<AgentEffortPreference>> {
        Ok(None)
    }
    async fn get_model_effort_preference(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ModelEffortPreference>> {
        Ok(None)
    }
    async fn list_agent_effort_preferences(&self) -> Result<Vec<AgentEffortPreference>> {
        Ok(vec![])
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Step {
    Claim(OwnerRunId),
    Recover(HashSet<SessionId>),
    Drain,
    Release(OwnerRunId),
}

impl Journal {
    pub fn fail_recovery(&self) {
        self.0.lock().unwrap().fail_recovery = true;
    }
    pub fn actions(&self) -> Vec<Step> {
        self.0.lock().unwrap().actions.clone()
    }
}

#[async_trait]
impl application::RuntimeLifecycle for Journal {
    fn claim_runtime_owner(&self, owner: OwnerRunId) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        if state.owner.is_some() {
            return Err(StoreError::RuntimeOwnerBusy);
        }
        state.owner = Some(owner);
        state.actions.push(Step::Claim(owner));
        Ok(())
    }
    fn release_runtime_owner(&self, owner: OwnerRunId) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        assert_eq!(state.owner.take(), Some(owner));
        state.actions.push(Step::Release(owner));
        Ok(())
    }
    async fn recover_interrupted_turns_excluding(
        &self,
        owner: OwnerRunId,
        exclude: &HashSet<SessionId>,
    ) -> Result<InterruptedTurnRecovery> {
        let mut state = self.0.lock().unwrap();
        assert_eq!(state.owner, Some(owner));
        state.actions.push(Step::Recover(exclude.clone()));
        if std::mem::take(&mut state.fail_recovery) {
            return Err(StoreError::InvalidEvent("injected recovery failure".into()));
        }
        Ok(InterruptedTurnRecovery::default())
    }
    async fn drain_before_exit(&self) {
        let mut state = self.0.lock().unwrap();
        assert!(state.owner.is_some());
        state.actions.push(Step::Drain);
    }
}
