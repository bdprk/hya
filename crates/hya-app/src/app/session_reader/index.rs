//! Per-host metadata and ancestry. Never cache descendant costs, live busy
//! state, a transport, or an engine handle in this index.
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

use crate::app::{control::lock_unpoison as lock, service_storage::SessionQueries};
use crate::{engine::TurnBinding, provider::ReasoningEffort};
use hashlink::LinkedHashMap;
use hya_api::v2 as pb;
use hya_domain::domain::{ProjectId, Projection, SessionId};
use hya_session::store::{SessionInfo, SessionPlacement};

fn rlock<T>(m: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    m.read().unwrap_or_else(PoisonError::into_inner)
}
fn wlock<T>(m: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    m.write().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Default)]
pub struct SessionParents {
    parents: Arc<RwLock<HashMap<SessionId, Option<SessionId>>>>,
}
impl SessionParents {
    pub fn record_parent(&self, s: SessionId, p: Option<SessionId>) {
        if rlock(&self.parents).contains_key(&s) {
            return;
        }
        wlock(&self.parents).entry(s).or_insert(p);
    }
    pub fn forget_session(&self, s: SessionId) {
        self.forget_sessions(&[s]);
    }
    pub(super) fn forget_sessions(&self, sessions: &[SessionId]) {
        let mut p = wlock(&self.parents);
        for s in sessions {
            p.remove(s);
        }
    }
    pub fn fast_parent(
        &self,
        store: &dyn SessionQueries,
        session: SessionId,
    ) -> Option<Option<SessionId>> {
        if let Some(&p) = rlock(&self.parents).get(&session) {
            return Some(p);
        }
        store.cached_parent_fast(session)
    }
    pub(super) fn fast_root(
        &self,
        store: &dyn SessionQueries,
        session: SessionId,
    ) -> Option<SessionId> {
        let mut cur = session;
        for _ in 0..32 {
            match self.fast_parent(store, cur)? {
                Some(parent) => cur = parent,
                None => return Some(cur),
            }
        }
        None
    }
    pub async fn resolve_parent(
        &self,
        store: &dyn SessionQueries,
        session: SessionId,
    ) -> Option<Option<SessionId>> {
        if let Some(p) = self.fast_parent(store, session) {
            return Some(p);
        }
        let proj = store.read_projection_core(session).await.ok()?;
        proj.session.id?;
        let p = proj.session.parent;
        wlock(&self.parents).entry(session).or_insert(p);
        Some(p)
    }
}

pub type ScannedRow = (SessionInfo, Arc<Projection>);
pub type PlacedRow = (SessionInfo, Option<SessionPlacement>);

const MAX_CACHED_SESSIONS: usize = 512;
const MAX_CACHED_ROOT_META: usize = 256;

pub(super) type MetadataEpoch = (u64, u64);

#[derive(Default)]
pub(super) struct EffortPrefs {
    pub(super) agent: BTreeMap<String, ReasoningEffort>,
    pub(super) model: BTreeMap<(String, String), ReasoningEffort>,
}

#[derive(Clone)]
pub(super) struct CachedRootMeta {
    pub(super) epoch: MetadataEpoch,
    pub(super) outdated: bool,
    pub(super) binding: TurnBinding,
    pub(super) perm_mode: Option<String>,
}

type SessionTimes = (i64, i64);
type RootKey = (SessionId, Option<ProjectId>, String);

pub(super) struct SessionEntry {
    proj: Weak<Projection>,
    last_seq: u64,
    times: SessionTimes,
    info: pb::SessionInfo,
}

impl SessionEntry {
    pub(super) fn new(proj: &Arc<Projection>, times: SessionTimes, info: pb::SessionInfo) -> Self {
        Self {
            proj: Arc::downgrade(proj),
            last_seq: proj.last_seq,
            times,
            info,
        }
    }
}

#[derive(Default)]
struct SessionMetadataCacheInner {
    effort_prefs: Option<(MetadataEpoch, Arc<EffortPrefs>)>,
    root_meta: LinkedHashMap<RootKey, CachedRootMeta>,
    sessions: LinkedHashMap<SessionId, (MetadataEpoch, SessionEntry)>,
}

/// Use one index for the lifetime of one application. Clear removed sessions
/// when applying a placement change or a handoff.
#[derive(Default)]
pub struct SessionIndex {
    pub parents: SessionParents,
    metadata: Mutex<SessionMetadataCacheInner>,
}

// A Weak keeps the old allocation reserved even when its strong references
// are gone. Compare allocation identity without creating a second Weak.
fn same_snapshot(saved: &Weak<Projection>, current: &Arc<Projection>) -> bool {
    std::ptr::eq(saved.as_ptr(), Arc::as_ptr(current))
}

fn trim<K: Eq + std::hash::Hash, V>(entries: &mut LinkedHashMap<K, V>, limit: usize) {
    while entries.len() > limit {
        entries.pop_front();
    }
}

impl SessionIndex {
    pub(super) fn get_effort_prefs(&self, epoch: MetadataEpoch) -> Option<Arc<EffortPrefs>> {
        let g = lock(&self.metadata);
        g.effort_prefs
            .as_ref()
            .filter(|(e, _)| *e == epoch)
            .map(|(_, p)| Arc::clone(p))
    }
    pub(super) fn put_effort_prefs(&self, epoch: MetadataEpoch, prefs: Arc<EffortPrefs>) {
        let mut g = lock(&self.metadata);
        g.effort_prefs = Some((epoch, prefs));
    }
    pub(super) fn get_root_meta(
        &self,
        epoch: MetadataEpoch,
        key: &RootKey,
    ) -> Option<CachedRootMeta> {
        let mut g = lock(&self.metadata);
        let entry = g.root_meta.to_back(key)?;
        (entry.epoch == epoch).then(|| entry.clone())
    }
    pub(super) fn put_root_meta(&self, key: RootKey, meta: CachedRootMeta) {
        let mut g = lock(&self.metadata);
        g.root_meta.insert(key, meta);
        trim(&mut g.root_meta, MAX_CACHED_ROOT_META);
    }
    pub(super) fn set_root_perm_mode(&self, epoch: MetadataEpoch, key: &RootKey, mode: String) {
        let mut g = lock(&self.metadata);
        if let Some(entry) = g.root_meta.get_mut(key)
            && entry.epoch == epoch
        {
            entry.perm_mode = Some(mode);
        }
    }

    pub(super) fn get_session(
        &self,
        epoch: MetadataEpoch,
        session: SessionId,
        proj: &Arc<Projection>,
        times: SessionTimes,
    ) -> Option<pb::SessionInfo> {
        let mut g = lock(&self.metadata);
        g.lookup(epoch, session, proj, times)
    }
    pub(super) fn get_sessions_batch(
        &self,
        epoch: MetadataEpoch,
        rows: &[&ScannedRow],
    ) -> Vec<Option<pb::SessionInfo>> {
        let mut g = lock(&self.metadata);
        rows.iter()
            .map(|(r, p)| {
                let times = (r.started_millis, r.updated_millis);
                g.lookup(epoch, r.session, p, times)
            })
            .collect()
    }
    pub(super) fn put_session(
        &self,
        epoch: MetadataEpoch,
        session: SessionId,
        proj: &Arc<Projection>,
        times: SessionTimes,
        info: pb::SessionInfo,
    ) {
        let mut g = lock(&self.metadata);
        g.sessions
            .insert(session, (epoch, SessionEntry::new(proj, times, info)));
        trim(&mut g.sessions, MAX_CACHED_SESSIONS);
    }
}

impl SessionMetadataCacheInner {
    fn lookup(
        &mut self,
        epoch: MetadataEpoch,
        session: SessionId,
        proj: &Arc<Projection>,
        times: SessionTimes,
    ) -> Option<pb::SessionInfo> {
        let (cached_epoch, entry) = self.sessions.to_back(&session)?;
        if *cached_epoch != epoch
            || entry.last_seq != proj.last_seq
            || entry.times != times
            || !same_snapshot(&entry.proj, proj)
        {
            return None;
        }
        Some(entry.info.clone())
    }
}

impl SessionIndex {
    pub(super) fn put_sessions_batch(
        &self,
        epoch: MetadataEpoch,
        entries: Vec<(SessionId, SessionEntry)>,
    ) {
        if entries.is_empty() {
            return;
        }
        let mut g = lock(&self.metadata);
        for (session, entry) in entries {
            g.sessions.insert(session, (epoch, entry));
        }
        trim(&mut g.sessions, MAX_CACHED_SESSIONS);
    }

    pub fn forget_sessions(&self, sessions: &[SessionId]) {
        if sessions.is_empty() {
            return;
        }
        self.parents.forget_sessions(sessions);
        let mut g = lock(&self.metadata);
        for s in sessions {
            g.sessions.remove(s);
        }
        g.root_meta
            .retain(|(root, _, _), _| !sessions.contains(root));
    }
}
