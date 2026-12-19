use std::collections::{BTreeSet, HashMap, hash_map::Entry};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use crate::core_kernel::CoreError;
use crate::engine::store_bridge::{SessionStoreExt as _, claim_to_bundle};
use crate::store::{BundleClaim, ClaimRequest, GuardedAppend, StoreError};
use crate::tool::host_runtime::{
    AppendBatch, AppendedBatch, BundleClaimLease, BundleClaimRequest, BundleStateEntry, HostError,
    SessionSummaryMeta,
};
use hya_domain::domain::{
    ActorClaim, Envelope, Event, EventSeq, OwnerRunId, ProjectChanges, ProjectId, Projection,
    SessionId, ToolCallId, now_millis,
};
use serde_json::Value;
use tokio::sync::watch;

type TransientKey = (SessionId, String, String);
pub(super) type TransientState = Arc<RwLock<HashMap<TransientKey, watch::Sender<Option<Value>>>>>;
pub(crate) struct StagedEvent {
    pub(crate) event: Event,
    pub(crate) on_commit: Option<Box<dyn FnOnce() + Send>>,
}
pub(super) type StagedCallKey = ToolCallId;
pub(super) type StagedEvents = Arc<Mutex<HashMap<(SessionId, StagedCallKey), Vec<StagedEvent>>>>;
tokio::task_local! { pub(super) static ACTIVE_STAGED_CALL_KEY: (SessionId, StagedCallKey); }

fn tkey(b: &str, s: SessionId, k: &str) -> TransientKey {
    (s, b.to_owned(), k.to_owned())
}

pub(super) fn stage_event(
    staged: &StagedEvents,
    during: SessionId,
    target: SessionId,
    b: &str,
    k: &str,
    payload: Value,
    on_commit: Option<Box<dyn FnOnce() + Send>>,
) -> Result<(), HostError> {
    let key = ACTIVE_STAGED_CALL_KEY
        .try_with(|&k| k)
        .ok()
        .filter(|(s, _)| *s == during)
        .ok_or_else(|| {
            HostError::InvalidInput(format!("session `{during}` has no active tool call"))
        })?;
    let ev = Event::Extension {
        session: target,
        bundle: b.to_owned(),
        kind: k.to_owned(),
        payload,
    };
    stage_for_call(staged, key, ev, on_commit)
}

pub(super) fn stage_for_call(
    staged: &StagedEvents,
    key: (SessionId, StagedCallKey),
    event: Event,
    on_commit: Option<Box<dyn FnOnce() + Send>>,
) -> Result<(), HostError> {
    staged
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_mut(&key)
        .ok_or_else(|| {
            HostError::InvalidInput(format!("session `{}` has no active tool call", key.0))
        })?
        .push(StagedEvent { event, on_commit });
    Ok(())
}

pub(super) fn get_transient(st: &TransientState, b: &str, s: SessionId, k: &str) -> Option<Value> {
    let map = st.read().unwrap_or_else(PoisonError::into_inner);
    map.get(&tkey(b, s, k)).and_then(|v| v.borrow().clone())
}

pub(super) fn set_transient(
    st: &TransientState,
    b: &str,
    s: SessionId,
    k: &str,
    val: Option<Value>,
) {
    match st
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(tkey(b, s, k))
    {
        Entry::Vacant(e) if val.is_some() => {
            e.insert(watch::channel(val).0);
        }
        Entry::Occupied(e) if val.is_none() && e.get().receiver_count() == 0 => {
            e.remove();
        }
        Entry::Occupied(e) => {
            e.get().send_if_modified(|c| {
                let changed = *c != val;
                if changed {
                    *c = val;
                }
                changed
            });
        }
        Entry::Vacant(_) => {}
    }
}

pub(super) fn subscribe_transient(
    st: &TransientState,
    b: &str,
    s: SessionId,
    k: &str,
) -> watch::Receiver<Option<Value>> {
    st.write()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(tkey(b, s, k))
        .or_insert_with(|| watch::channel(None).0)
        .subscribe()
}

/// Transient state key a bundle sets on a session to `true` while it owes
/// that session work a turn awaiting background work must wait for (such as
/// the multi-agent supervisor's wake-up turn for a team lead), and to `false`
/// once it owes none (`SessionEngine::bundle_background_work`).
pub const BACKGROUND_WORK_KEY: &str = "background_work";

/// [`BACKGROUND_WORK_KEY`] of `s` across bundles: `true` when any bundle
/// reports pending work, `false` when the bundles that report any have none,
/// `None` when no bundle reports it.
pub(super) fn background_work(st: &TransientState, s: SessionId) -> Option<bool> {
    let map = st.read().unwrap_or_else(PoisonError::into_inner);
    let mut out = None;
    for ((session, _, key), value) in map.iter() {
        if *session != s || key != BACKGROUND_WORK_KEY {
            continue;
        }
        match *value.borrow() {
            Some(Value::Bool(true)) => return Some(true),
            Some(Value::Bool(false)) => out = Some(false),
            _ => {}
        }
    }
    out
}

pub(super) fn sweep_transient(st: &TransientState, ss: &[SessionId]) {
    let mut map = st.write().unwrap_or_else(PoisonError::into_inner);
    map.retain(|(s, _, _), tx| {
        !ss.contains(s) && !(tx.receiver_count() == 0 && tx.borrow().is_none())
    });
}

pub(super) fn sweep_staged(st: &StagedEvents, ss: &[SessionId]) {
    st.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|(s, _), _| !ss.contains(s));
}

#[derive(Clone)]
pub struct StoreHostAdapter {
    store: Arc<dyn crate::storage::HostStorage>,
    runtime_owner: OwnerRunId,
}

macro_rules! store_delegate {
    ($($fn:ident($($a:ident: $t:ty),*) -> $ret:ty => |$st:ident| $call:expr;)*) => {
        $(pub async fn $fn(&self, $($a: $t),*) -> Result<$ret, HostError> {
            let $st = &self.store;
            ($call).await.map_err(map_store_err)
        })*
    };
}

impl StoreHostAdapter {
    pub fn new(
        store: impl crate::storage::HostStorage + 'static,
        runtime_owner: OwnerRunId,
    ) -> Self {
        Self {
            store: Arc::new(store),
            runtime_owner,
        }
    }
    pub fn runtime_owner(&self) -> OwnerRunId {
        self.runtime_owner
    }
    store_delegate! {
        session_exists(s: SessionId) -> bool => |st| st.session_exists(s);
        read_projection(s: SessionId) -> Arc<Projection> => |st| st.read_projection_shared(s);
        find_sessions_with_extension(b: &str, k: &str) -> Vec<SessionId> => |st| st.find_sessions_with_extension_event(b, k);
        release_claim(l: &BundleClaimLease) -> () => |st| async { st.release_bundle_claim(&lease_to_claim(l)).await };
        acquire_claim(r: BundleClaimRequest) -> BundleClaimLease => |st| async { st.acquire_bundle_claim(&r.bundle, &r.resource_key, &r.owner_id, (r.ttl_millis > 0).then_some(r.ttl_millis), Some(&r.metadata)).await.map(claim_to_lease) };
        renew_claim(l: &BundleClaimLease, ttl_ms: u64) -> BundleClaimLease => |st| async { st.renew_bundle_claim(&lease_to_claim(l), (ttl_ms > 0).then_some(ttl_ms), None).await.map(claim_to_lease) };
        read_claim(b: &str, k: &str) -> Option<BundleClaimLease> => |st| async { st.get_bundle_claim_at(b, k, now_millis()).await.map(|c| c.map(claim_to_lease)) };
        list_claims(b: &str) -> Vec<BundleClaimLease> => |st| async { st.list_active_bundle_claims_at(b, now_millis()).await.map(|cs| cs.into_iter().map(claim_to_lease).collect()) };
    }
    pub async fn read_events(
        &self,
        s: SessionId,
        after_seq: Option<EventSeq>,
        limit: Option<usize>,
    ) -> Result<Vec<Envelope>, HostError> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let after = after_seq.map_or(0, |seq| seq.0);
        let lim = limit.map_or(0, |m| u32::try_from(m).unwrap_or(u32::MAX));
        self.store
            .replay_page(s, after, lim)
            .await
            .map_err(map_store_err)
    }
    pub async fn append_events(
        &self,
        s: SessionId,
        claim: Option<ActorClaim>,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, HostError> {
        if let Some(c) = claim {
            return self
                .store
                .commit_fenced(&c, s, events)
                .await
                .map_err(map_core_err);
        }
        if events.iter().any(|e| e.session() != Some(s)) {
            return Err(HostError::InvalidInput(
                "append_events event session mismatch".into(),
            ));
        }
        self.store
            .append_events(s, events)
            .await
            .map_err(map_store_err)
    }
    pub async fn session_metadata(
        &self,
        session: SessionId,
    ) -> Result<Option<SessionSummaryMeta>, HostError> {
        let proj = self
            .store
            .read_projection_core(session)
            .await
            .map_err(map_store_err)?;
        if proj.last_seq == 0 {
            return Ok(None);
        }
        let s = &proj.session;
        Ok(Some(SessionSummaryMeta {
            session,
            parent: s.parent,
            agent: s.agent.clone(),
            model: s.model.clone(),
            workdir: s.workdir.clone(),
            title: s.title.clone(),
            project: s.project,
            archived: s.archived.is_some(),
            metadata: s.metadata.clone().unwrap_or(Value::Null),
            event_count: proj.last_seq,
        }))
    }
    pub async fn project_changes(
        &self,
        p: ProjectId,
        since_ms: i64,
        limit: usize,
        exclude: Option<SessionId>,
    ) -> Result<ProjectChanges, HostError> {
        let sessions = self
            .store
            .project_session_changes(p, since_ms, limit, exclude)
            .await
            .map_err(map_store_err)?;
        let files = self
            .store
            .project_file_changes(p, since_ms, limit, exclude)
            .await
            .map_err(map_store_err)?;
        Ok(ProjectChanges { sessions, files })
    }
    pub async fn append_batch(&self, batch: AppendBatch) -> Result<AppendedBatch, HostError> {
        for (s, ev) in &batch.events {
            if ev.session() != Some(*s) {
                return Err(HostError::InvalidInput(format!(
                    "append_batch event session {:?} does not match target session `{s}`",
                    ev.session()
                )));
            }
        }
        let acquire = batch
            .acquire
            .into_iter()
            .map(|r| ClaimRequest {
                bundle: r.bundle,
                claim_key: r.resource_key,
                owner: r.owner_id,
                ttl_ms: (r.ttl_millis > 0).then_some(r.ttl_millis),
                metadata: r.metadata,
            })
            .collect();
        let guarded = GuardedAppend {
            fence: batch.fence.as_ref().map(claim_to_bundle),
            expect: batch.expect,
            events: batch.events,
            acquire,
            release: batch.release.iter().map(lease_to_claim).collect(),
            ..GuardedAppend::default()
        };
        let (envelopes, acquired) = self
            .store
            .append_guarded(guarded)
            .await
            .map_err(map_store_err)?;
        Ok(AppendedBatch {
            envelopes,
            acquired: acquired.into_iter().map(claim_to_lease).collect(),
        })
    }
    pub async fn allowed_workspace_roots(&self) -> Result<Vec<PathBuf>, HostError> {
        let storage = |e: StoreError| HostError::Storage(e.to_string());
        let projects = self.store.list_projects().await.map_err(storage)?;
        let workdirs = self.store.unarchived_workdirs().await.map_err(storage)?;
        let roots: BTreeSet<_> = projects
            .into_iter()
            .flat_map(|sum| sum.project.roots)
            .chain(workdirs)
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .collect();
        Ok(roots.into_iter().collect())
    }
    pub async fn get_state(
        &self,
        b: &str,
        sc: &str,
        k: &str,
    ) -> Result<Option<BundleStateEntry>, HostError> {
        let Some(r) = self
            .store
            .get_scoped_bundle_state_entry(b, sc, k)
            .await
            .map_err(map_store_err)?
        else {
            return Ok(None);
        };
        let value =
            serde_json::from_slice(&r.value).map_err(|e| HostError::Storage(e.to_string()))?;
        Ok(Some(state_entry(r, value)))
    }
    pub async fn put_state(
        &self,
        b: &str,
        sc: &str,
        k: &str,
        value: Value,
        expected: Option<u64>,
    ) -> Result<BundleStateEntry, HostError> {
        let bytes =
            serde_json::to_vec(&value).map_err(|e| HostError::InvalidInput(e.to_string()))?;
        let r = self
            .store
            .put_scoped_bundle_state(b, sc, k, &bytes, expected)
            .await
            .map_err(map_store_err)?;
        Ok(state_entry(r, value))
    }
}

fn state_entry(r: crate::store::BundleStateEntry, value: Value) -> BundleStateEntry {
    BundleStateEntry {
        bundle: r.bundle,
        scope: r.scope,
        key: r.key,
        value,
        version: r.version,
        updated_at_millis: r.updated_at,
    }
}
fn claim_to_lease(r: BundleClaim) -> BundleClaimLease {
    BundleClaimLease {
        bundle: r.bundle,
        resource_key: r.claim_key,
        owner_id: r.owner,
        epoch: r.epoch,
        expires_at_millis: r.expires_at.unwrap_or(i64::MAX),
        metadata: r.metadata,
    }
}
fn lease_to_claim(l: &BundleClaimLease) -> BundleClaim {
    BundleClaim {
        bundle: l.bundle.clone(),
        claim_key: l.resource_key.clone(),
        owner: l.owner_id.clone(),
        epoch: l.epoch,
        expires_at: (l.expires_at_millis != i64::MAX).then_some(l.expires_at_millis),
        metadata: l.metadata.clone(),
        acquired_at: 0,
        updated_at: 0,
    }
}
fn map_store_err(e: StoreError) -> HostError {
    match e {
        StoreError::BundleStateConflict { .. }
        | StoreError::StaleSessionSeq { .. }
        | StoreError::BundleClaimConflict { .. } => HostError::Conflict(e.to_string()),
        StoreError::StaleBundleClaim { .. } => HostError::StaleClaim(e.to_string()),
        StoreError::BundleStateData(m)
        | StoreError::BundleClaimData(m)
        | StoreError::InvalidEvent(m) => HostError::InvalidInput(m),
        other => HostError::Storage(other.to_string()),
    }
}
fn map_core_err(e: CoreError) -> HostError {
    match e {
        CoreError::Store(s) => map_store_err(s),
        CoreError::Invalid(m) => HostError::InvalidInput(m),
        CoreError::Tool(t) if matches!(&*t, crate::tool::ToolError::Overloaded(_)) => {
            HostError::Unavailable(t.to_string())
        }
        other => HostError::Internal(other.to_string()),
    }
}

#[cfg(test)]
mod background_work_tests {
    use super::{BACKGROUND_WORK_KEY, TransientState, background_work, set_transient};
    use hya_domain::domain::SessionId;
    use serde_json::json;

    #[test]
    fn any_bundle_reporting_pending_work_wins_and_none_reporting_is_unknown() {
        let st = TransientState::default();
        let (s, other) = (SessionId::new(), SessionId::new());
        assert_eq!(background_work(&st, s), None);
        set_transient(&st, "a/one", s, "unrelated", Some(json!(true)));
        set_transient(&st, "a/one", other, BACKGROUND_WORK_KEY, Some(json!(true)));
        assert_eq!(background_work(&st, s), None);
        set_transient(&st, "a/one", s, BACKGROUND_WORK_KEY, Some(json!(false)));
        assert_eq!(background_work(&st, s), Some(false));
        set_transient(&st, "a/two", s, BACKGROUND_WORK_KEY, Some(json!(true)));
        assert_eq!(background_work(&st, s), Some(true));
        set_transient(&st, "a/two", s, BACKGROUND_WORK_KEY, None);
        assert_eq!(background_work(&st, s), Some(false));
        // A value other than a boolean reports nothing.
        set_transient(&st, "a/one", s, BACKGROUND_WORK_KEY, Some(json!("yes")));
        assert_eq!(background_work(&st, s), None);
    }
}
