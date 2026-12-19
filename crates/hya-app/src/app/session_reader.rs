//! Session reads shared by embedded hosts, bootstrap, HTTP and gRPC.
//! Keep durable metadata separate from volatile usage, activity and owner state.
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt as _;
use hya_api::v2 as pb;
use hya_domain::domain::{ProjectId, Projection, SessionId};
use hya_session::store::SessionInfo;
use hya_session::store::application::with_interactive_reads;

use super::{
    control::{ApiError, CatalogUpdates, parse_project, parse_session},
    runs::SessionRuns,
    service_storage::{SessionEfforts, SessionQueries},
    session_view::{session_cost, session_info},
    sessions::{Sessions, require_session},
};
use crate::{
    engine::{EffortSource, SessionEngine, TurnBinding},
    provider::ReasoningEffort,
};
mod index;
use index::{CachedRootMeta, EffortPrefs, MetadataEpoch, SessionEntry};
pub use index::{PlacedRow, ScannedRow, SessionIndex, SessionParents};

/// Local activity and generation, optionally reconciled with another owner.
pub struct SessionStatus {
    pub busy: bool,
    pub runtime_generation: u64,
    pub latest_generation: u64,
    pub reload_pending: bool,
    pub pinned_server_instance: String,
    pub server_update_available: bool,
}

/// Hosts with rolling updates can query the previous generation. This hook
/// receives only live fields and has no access to the projection or cache.
#[async_trait]
pub trait SessionOwner: Send + Sync {
    async fn reconcile(&self, session: SessionId, status: &mut SessionStatus);
}

/// Request-local read capabilities. Share the index only within one host.
/// Neither the calling engine nor a peer resolver survives this borrow.
pub struct SessionReader<'a> {
    engine: &'a SessionEngine,
    queries: &'a dyn SessionQueries,
    preferences: &'a dyn SessionEfforts,
    catalog: &'a CatalogUpdates,
    runs: SessionRuns<'a>,
    index: &'a SessionIndex,
    owner: Option<&'a dyn SessionOwner>,
}

impl<'a> SessionReader<'a> {
    pub fn new(s: &Sessions<'a>, index: &'a SessionIndex) -> Self {
        Self {
            engine: s.engine,
            queries: s.storage.sessions(),
            preferences: s.storage.preferences(),
            catalog: s.controls.catalog(),
            runs: s.runs.for_engine(s.engine),
            index,
            owner: None,
        }
    }

    #[must_use]
    pub fn with_owner(mut self, owner: &'a dyn SessionOwner) -> Self {
        self.owner = Some(owner);
        self
    }

    fn metadata_epoch(&self) -> MetadataEpoch {
        (
            self.catalog.epoch(),
            self.engine.runtime_registry().binding_revision(),
        )
    }

    pub async fn get(&self, session: SessionId) -> Result<pb::SessionInfo, ApiError> {
        with_interactive_reads(async {
            require_session(self.engine, session).await?;
            self.info(session).await
        })
        .await
    }

    pub async fn batch(&self) -> Result<SessionBatch<'_>, ApiError> {
        let epoch = self.metadata_epoch();
        Ok(SessionBatch {
            reader: self,
            epoch,
            prefs: load_effort_prefs(self, epoch).await?,
            bindings: HashMap::new(),
            root_bindings: HashMap::new(),
            outdated_by_root: HashMap::new(),
            root_perm_mode: HashMap::new(),
        })
    }

    // A descendant can change its cost without changing the parent's
    // projection, so these fields must be recomputed even on a cache hit.
    async fn with_live_fields(
        &self,
        proj: &Projection,
        mut info: pb::SessionInfo,
    ) -> Result<pb::SessionInfo, ApiError> {
        info.total_cost = session_cost(self.engine.session_total_cost(proj).await?);
        if let Some(id) = proj.session.id {
            let g = self.engine.session_generation_info(id);
            let mut status = SessionStatus {
                busy: self.runs.is_busy(id),
                runtime_generation: g.runtime_generation,
                latest_generation: g.latest_generation,
                reload_pending: g.reload_pending || g.runtime_generation < g.latest_generation,
                pinned_server_instance: String::new(),
                server_update_available: false,
            };
            if let Some(owner) = self.owner {
                owner.reconcile(id, &mut status).await;
            }
            info.busy = status.busy;
            info.runtime_generation = status.runtime_generation;
            info.latest_generation = status.latest_generation;
            info.reload_pending = status.reload_pending;
            info.pinned_server_instance = status.pinned_server_instance;
            info.server_update_available = status.server_update_available;
        }
        Ok(info)
    }

    /// Read a projection for a session that the caller has already admitted.
    pub async fn info(&self, session: SessionId) -> Result<pb::SessionInfo, ApiError> {
        let epoch = self.metadata_epoch();
        let times = self
            .queries
            .session_info(session)
            .await?
            .map_or((0, 0), |r| (r.started_millis, r.updated_millis));
        let proj = self.engine.read_projection_shared(session).await?;
        if let Some(info) = self.index.get_session(epoch, session, &proj, times) {
            return self.with_live_fields(&proj, info).await;
        }
        let mut ctx = self.batch().await?;
        let info = ctx.metadata(session, &proj, times).await?;
        self.index
            .put_session(ctx.epoch, session, &proj, times, info.clone());
        self.with_live_fields(&proj, info).await
    }

    /// Every listed session, least recently updated first, with its placement.
    /// Folds no projection; a log without `session_created` has no placement.
    pub async fn placed(&self) -> Result<Vec<PlacedRow>, ApiError> {
        let mut rows = self.queries.list_sessions_in(None).await?;
        // Placements include acknowledged writes, so read them after the list.
        let mut placements = self.queries.session_placements().await?;
        rows.reverse();
        Ok(rows
            .into_iter()
            .map(|r| {
                let p = placements.remove(&r.session);
                (r, p)
            })
            .collect())
    }

    /// Load the projections of `rows` in order.
    pub async fn load(
        &self,
        rows: impl IntoIterator<Item = SessionInfo>,
    ) -> Result<Vec<ScannedRow>, ApiError> {
        let engine = self.engine;
        futures::stream::iter(rows.into_iter().map(|r| async move {
            let p = engine.read_projection_shared(r.session).await?;
            Ok::<_, ApiError>((r, p))
        }))
        .buffered(12)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect()
    }

    /// Apply the host's visibility filter before computing offsets and cursors.
    pub async fn list(
        &self,
        req: pb::ListSessionsRequest,
        allowed: Option<&HashSet<String>>,
    ) -> Result<pb::ListSessionsResponse, ApiError> {
        with_interactive_reads(async {
            let proj = (!req.project_id.trim().is_empty())
                .then(|| parse_project(req.project_id.trim()))
                .transpose()?;
            let parent_filter = (!req.parent.is_empty())
                .then(|| parse_session(&req.parent).ok())
                .flatten();
            let off = hya_api::cursor::decode_offset(
                req.page.as_ref().map_or("", |p| p.cursor.as_str()),
            )?;
            let lim = req.page.as_ref().map_or(50, |p| {
                if p.limit == 0 {
                    50
                } else {
                    p.limit.min(500) as usize
                }
            });
            let off = usize::try_from(off).unwrap_or(usize::MAX);

            let mut matched = self.queries.list_sessions_in(proj).await?;
            let placements = self.queries.session_placements().await?;
            if let Some(ids) = allowed {
                matched.retain(|row| ids.contains(&row.session.to_string()));
            }
            // ListSessions paginates by creation time, even when a rename changes store order.
            matched
                .sort_unstable_by_key(|row| std::cmp::Reverse((row.started_millis, row.session)));
            matched.retain(|r| {
                let p = placements.get(&r.session);
                let arch = p.is_some_and(|p| p.archived);
                parent_filter.is_none_or(|pf| p.and_then(|p| p.parent) == Some(pf))
                    && if req.archived_only {
                        arch
                    } else {
                        req.include_archived || !arch
                    }
            });

            let total = matched.len();
            let start = off.min(total);
            let page_end = start.saturating_add(lim).min(total);
            let has_more = total > page_end;
            let next_cursor = if has_more {
                hya_api::cursor::encode_offset(page_end as u64)
            } else {
                String::new()
            };
            let page = pb::PageInfo {
                next_cursor,
                has_more,
            };
            let rows = self.load(matched.drain(start..page_end)).await?;
            let mut ctx = self.batch().await?;
            let refs: Vec<_> = rows.iter().collect();
            Ok(pb::ListSessionsResponse {
                sessions: ctx.render(&refs).await?,
                page: Some(page),
            })
        })
        .await
    }
}

async fn load_effort_prefs(
    reader: &SessionReader<'_>,
    epoch: MetadataEpoch,
) -> Result<Arc<EffortPrefs>, ApiError> {
    if let Some(prefs) = reader.index.get_effort_prefs(epoch) {
        return Ok(prefs);
    }
    let (a, m) = tokio::join!(
        reader.preferences.list_agent_effort_preferences(),
        reader.preferences.list_model_effort_preferences()
    );
    let prefs = Arc::new(EffortPrefs {
        agent: a?
            .into_iter()
            .filter_map(|r| Some((r.agent_id, ReasoningEffort::parse(&r.effort)?)))
            .collect(),
        model: m?
            .into_iter()
            .filter_map(|r| {
                Some((
                    (r.provider_id, r.model_id),
                    ReasoningEffort::parse(&r.effort)?,
                ))
            })
            .collect(),
    });
    reader.index.put_effort_prefs(epoch, Arc::clone(&prefs));
    Ok(prefs)
}

/// Reuse model bindings and preference reads across a single request.
pub struct SessionBatch<'a> {
    reader: &'a SessionReader<'a>,
    epoch: MetadataEpoch,
    bindings: HashMap<(Option<ProjectId>, String), TurnBinding>,
    root_bindings: HashMap<(SessionId, Option<ProjectId>, String), TurnBinding>,
    outdated_by_root: HashMap<SessionId, bool>,
    root_perm_mode: HashMap<SessionId, String>,
    prefs: Arc<EffortPrefs>,
}
impl SessionBatch<'_> {
    /// Seed this batch with an already resolved binding for the active project.
    pub fn insert_binding(&mut self, p: Option<ProjectId>, w: String, b: TurnBinding) {
        self.bindings.insert((p, w), b);
    }
    async fn prewarm_bindings<'a>(
        &mut self,
        sessions: impl IntoIterator<Item = (SessionId, &'a Projection)>,
    ) -> Result<(), ApiError> {
        let reader = self.reader;
        let mut pending_root = Vec::new();
        let mut seen_root: HashSet<(SessionId, Option<ProjectId>, String)> =
            self.root_bindings.keys().cloned().collect();
        let mut pending_idle = Vec::new();
        let mut seen_idle: HashSet<(Option<ProjectId>, String)> =
            self.bindings.keys().cloned().collect();
        for (s, p) in sessions {
            if p.session.model.is_none() {
                continue;
            }
            let w = p.session.workdir.as_deref().unwrap_or(".").to_owned();
            if let Some(root) = reader.index.parents.fast_root(reader.queries, s) {
                let rk = (root, p.session.project, w);
                if let Some(cached) = reader.index.get_root_meta(self.epoch, &rk) {
                    self.outdated_by_root.insert(rk.0, cached.outdated);
                    if let Some(mode) = cached.perm_mode {
                        self.root_perm_mode.insert(rk.0, mode);
                    }
                    self.root_bindings.insert(rk, cached.binding);
                    continue;
                }
                if seen_root.insert(rk.clone()) {
                    pending_root.push((rk, s, p));
                }
            } else if !reader.runs.is_busy(s) {
                let ik = (p.session.project, w);
                if seen_idle.insert(ik.clone()) {
                    pending_idle.push((ik, s, p));
                }
            }
        }
        if !pending_root.is_empty() {
            for r in
                futures::future::join_all(pending_root.into_iter().map(|(rk, s, p)| async move {
                    let outdated = reader.engine.session_bundles_outdated(s, p).await?;
                    let binding = reader
                        .engine
                        .bind_session_metadata(s, p, Path::new(&rk.2))
                        .await?;
                    Ok::<_, ApiError>((rk, outdated, binding))
                }))
                .await
            {
                let (rk, outdated, binding) = r?;
                reader.index.put_root_meta(
                    rk.clone(),
                    CachedRootMeta {
                        epoch: self.epoch,
                        outdated,
                        binding: binding.clone(),
                        perm_mode: self.root_perm_mode.get(&rk.0).cloned(),
                    },
                );
                self.outdated_by_root.insert(rk.0, outdated);
                self.root_bindings.insert(rk, binding);
            }
        }
        if !pending_idle.is_empty() {
            for r in
                futures::future::join_all(pending_idle.into_iter().map(|(k, s, p)| async move {
                    if reader.engine.session_bundles_outdated(s, p).await? {
                        return Ok::<_, ApiError>(None);
                    }
                    Ok(Some((
                        k.clone(),
                        reader
                            .engine
                            .bind_session_metadata(s, p, Path::new(&k.1))
                            .await?,
                    )))
                }))
                .await
            {
                if let Some((k, b)) = r? {
                    self.bindings.insert(k, b);
                }
            }
        }
        Ok(())
    }

    pub async fn render(&mut self, rows: &[&ScannedRow]) -> Result<Vec<pb::SessionInfo>, ApiError> {
        let reader = self.reader;
        let epoch = self.epoch;
        let cached = reader.index.get_sessions_batch(epoch, rows);
        let mut missing = Vec::new();
        for (idx, hit) in cached.iter().enumerate() {
            if hit.is_none() {
                let (r, p) = rows[idx];
                missing.push((r.session, p.as_ref()));
            }
        }
        if missing.is_empty() {
            return self
                .finish(rows, cached.into_iter().flatten().collect())
                .await;
        }
        self.prewarm_bindings(missing).await?;
        let mut out = Vec::with_capacity(rows.len());
        let mut to_cache = Vec::new();
        for ((r, p), hit) in rows.iter().zip(cached) {
            if let Some(info) = hit {
                out.push(info);
            } else {
                let times = (r.started_millis, r.updated_millis);
                let info = self.metadata(r.session, p, times).await?;
                to_cache.push((r.session, SessionEntry::new(p, times, info.clone())));
                out.push(info);
            }
        }
        reader.index.put_sessions_batch(epoch, to_cache);
        self.finish(rows, out).await
    }

    // Descendant usage can change without changing the ancestor projection or its
    // metadata epoch. Do not store the tree total in the session metadata cache.
    async fn finish(
        &self,
        rows: &[&ScannedRow],
        infos: Vec<pb::SessionInfo>,
    ) -> Result<Vec<pb::SessionInfo>, ApiError> {
        let mut pending = Vec::with_capacity(infos.len());
        for ((_, proj), info) in rows.iter().zip(infos) {
            pending.push(self.reader.with_live_fields(proj, info));
        }
        futures::stream::iter(pending)
            .buffered(12)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect()
    }

    pub async fn render_one(
        &mut self,
        session: SessionId,
        proj: &Projection,
        times: (i64, i64),
    ) -> Result<pb::SessionInfo, ApiError> {
        let info = self.metadata(session, proj, times).await?;
        self.reader.with_live_fields(proj, info).await
    }
    async fn metadata(
        &mut self,
        session: SessionId,
        proj: &Projection,
        (started, updated): (i64, i64),
    ) -> Result<pb::SessionInfo, ApiError> {
        let reader = self.reader;
        let epoch = self.epoch;
        let root = reader.index.parents.fast_root(reader.queries, session);
        let w = proj.session.workdir.as_deref().unwrap_or(".");
        let root_key = root.map(|r| (r, proj.session.project, w.to_owned()));
        let cached_root = root_key
            .as_ref()
            .and_then(|rk| reader.index.get_root_meta(epoch, rk));
        let outdated = if let Some(r) = root
            && let Some(&cached) = self.outdated_by_root.get(&r)
        {
            cached
        } else if let Some(cached) = &cached_root {
            if let Some(r) = root {
                self.outdated_by_root.insert(r, cached.outdated);
            }
            cached.outdated
        } else {
            let v = reader
                .engine
                .session_bundles_outdated(session, proj)
                .await?;
            if let Some(r) = root {
                self.outdated_by_root.insert(r, v);
            }
            v
        };
        let mut info = session_info(proj, started, updated);
        let mut perm_binding = None;
        if let Some(model) = proj.session.model.as_ref() {
            let agent = proj.session.agent.as_ref().map(|a| a.as_str());
            let idle_key = (!outdated
                && !reader.runs.is_busy(session)
                && proj.session.parent.is_none()
                && proj.session.agent_model_overrides.is_empty())
            .then(|| (proj.session.project, w.to_owned()));
            let binding = if let Some(rk) = root_key.as_ref()
                && let Some(b) = self.root_bindings.get(rk)
            {
                b.clone()
            } else if let Some(cached) = &cached_root {
                if let Some(rk) = root_key.as_ref() {
                    self.root_bindings
                        .insert(rk.clone(), cached.binding.clone());
                }
                cached.binding.clone()
            } else if let Some(k) = idle_key.as_ref()
                && let Some(b) = self.bindings.get(k)
            {
                b.clone()
            } else {
                let b = reader
                    .engine
                    .bind_session_metadata(session, proj, Path::new(w))
                    .await?;
                if let Some(rk) = &root_key {
                    reader.index.put_root_meta(
                        rk.clone(),
                        CachedRootMeta {
                            epoch,
                            outdated,
                            binding: b.clone(),
                            perm_mode: self.root_perm_mode.get(&rk.0).cloned(),
                        },
                    );
                }
                if let Some(rk) = root_key.clone() {
                    self.root_bindings.insert(rk, b.clone());
                }
                if let Some(k) = idle_key {
                    self.bindings.insert(k, b.clone());
                }
                b
            };
            let res = reader.engine.effective_effort_with_preferences(
                model,
                agent,
                None,
                Some(&binding),
                &self.prefs.agent,
                &self.prefs.model,
            );
            perm_binding = Some(binding);
            info.effective_effort = res
                .effort
                .map(|e| e.as_str().to_owned())
                .unwrap_or_default();
            use {EffortSource as E, pb::EffortSource as P};
            info.effort_source = match res.source {
                E::Suffix => P::Suffix,
                E::Agent => P::Agent,
                E::Preference => P::Preference,
                E::ModelDefault => P::ModelDefault,
                E::GlobalDefault => P::GlobalDefault,
                E::None => P::None,
            } as i32;
        }
        info.bundles_outdated = outdated;
        info.permission_mode = if proj.session.parent.is_none()
            && let Some(m) = proj.session.permission_mode.as_deref()
        {
            let m =
                crate::engine::permission_mode::SessionPermissionMode::from_recorded(m).as_wire();
            self.root_perm_mode.insert(session, m.clone());
            if let Some(rk) = &root_key {
                reader.index.set_root_perm_mode(epoch, rk, m.clone());
            }
            m
        } else if let Some(r) = root
            && let Some(m) = self.root_perm_mode.get(&r)
        {
            m.clone()
        } else if let Some(m) = cached_root.as_ref().and_then(|c| c.perm_mode.as_ref()) {
            if let Some(r) = root {
                self.root_perm_mode.insert(r, m.clone());
            }
            m.clone()
        } else {
            let m = reader
                .engine
                .permission_mode_for_binding(session, perm_binding.as_ref())
                .await?;
            if let Some(r) = root {
                self.root_perm_mode.insert(r, m.clone());
            }
            if let Some(rk) = &root_key {
                reader.index.set_root_perm_mode(epoch, rk, m.clone());
            }
            m
        };
        Ok(info)
    }
}
