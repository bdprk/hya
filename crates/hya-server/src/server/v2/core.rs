//! `/v2` core endpoints: process/bootstrap/hydrate, project/trust/VCS, sessions, and turns.

use hya_session::store::application::with_interactive_reads;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use hya_api::v2 as pb;
use hya_domain::domain::{ModelRef, ProjectId, Projection, SessionId};
use serde_json::Value;

use crate::app::commands::CatalogPlace;
use crate::app::session_reader::{PlacedRow, SessionOwner, SessionReader, SessionStatus};
use crate::app::vcs::Change;
use crate::engine::{CatalogScope, context_file_entries};
use crate::server::watchers::Wait;
use crate::server::{AppState, ServerState, SharedState};
use crate::tool::ProjectTrust;
use hya_app::app::projects::canonical_workdir;
use hya_session::store::{Project, SessionInfo, normalize_project_path};

use super::{
    Json, QMap, V2Error, V2Res, body_or_default, catalog, convert, drain, ep, extra, paginate,
    parse_project, parse_session, query_request, query_request_pairs,
    scope::{catalog_scope, request_scope, scope_directory},
};

// --- Process: Health, Location, Config, Bootstrap, HydrateTui, Logs ---

ep!(health(st) -> pb::GetHealthResponse {
    if st.streams.is_closing() { return Err(V2Error::unavailable("the server is shutting down")); }
    pb::GetHealthResponse {
        ok: true,
        version: crate::version::BACKEND_VERSION.into(),
        generation: st.server_generation(),
        instance_id: st.instance_id.clone(),
        draining: st.is_draining(),
    }
});
pub(super) fn location_info(st: &ServerState, scope: Option<&Path>) -> pb::LocationInfo {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into buf.
    let hostname = if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } == 0 {
        let end = buf.iter().position(|b| *b == 0).unwrap_or(buf.len());
        String::from_utf8_lossy(&buf[..end]).into_owned()
    } else {
        "unknown".into()
    };
    pb::LocationInfo {
        directory: scope
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default(),
        hostname,
        pid: std::process::id(),
        version: crate::version::BACKEND_VERSION.into(),
        generation: st.server_generation(),
        instance_id: st.instance_id.clone(),
        draining: st.is_draining(),
        drain_url: st.drain_url().unwrap_or_default(),
        replacement_url: st.replacement_url().unwrap_or_default(),
        tui_build_id: st.tui_build_id(),
        tui_web_build_id: st.tui_web_build_id(),
    }
}
ep!(location(st, query req: pb::GetLocationRequest) -> pb::LocationInfo {
    location_info(&st, request_scope(&req.directory)?.as_deref())
});
pub(super) async fn reload_server(
    State(st): State<SharedState>,
    body: axum::body::Bytes,
) -> V2Res<pb::ReloadServerResponse> {
    let req: pb::ReloadServerRequest = body_or_default(&body)?;
    let dir = (!req.directory.is_empty()).then_some(req.directory);
    if let Some(ctrl) = st.reload_control() {
        return Ok(Json(ctrl.reload_server(dir, req.binary).await?));
    }
    if req.binary {
        return Err(V2Error::failed_precondition(
            "binary hot-reload is not enabled on this server instance",
        ));
    }
    let next_gen = st.server_generation().saturating_add(1);
    st.set_server_generation(next_gen);
    st.notify_catalog_updated_with_generation(None, next_gen, false);
    let _ = st.refresh_tui_web_build_id();
    Ok(Json(pb::ReloadServerResponse {
        generation: next_gen,
        instance_id: st.instance_id.clone(),
        version: crate::version::BACKEND_VERSION.into(),
        handoff_started: false,
        next_url: String::new(),
        tui_build_id: st.refresh_tui_build_id(),
        errors: Vec::new(),
    }))
}

pub(super) async fn reload_session(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> V2Res<pb::ReloadSessionResponse> {
    let s = parse_session(&id)?;
    let req: pb::ReloadSessionRequest = body_or_default(&body)?;
    st.require_session(s).await?;
    let latest_gen = st.server_generation();
    // Only this adapter knows whether a predecessor still owns the session.
    let (prev_gen, new_gen) = if let Some(peer) = st.draining_peers.peer_for_session(s) {
        let res = peer
            .unpin_and_reload_session(s, req.force_cancel)
            .await
            .map_err(|e| {
                V2Error::unavailable(format!("draining predecessor reload failed: {e}"))
            })?;
        if res.busy {
            return Err(V2Error::failed_precondition(
                "session has an active turn; pass force_cancel=true or cancel it first",
            ));
        }
        (latest_gen.saturating_sub(1), latest_gen)
    } else if st.is_draining() {
        let tree = st
            .session_runs()
            .prepare_reload_tree(s, req.force_cancel)
            .await
            .ok_or_else(|| {
                V2Error::failed_precondition(
                    "session has an active turn; pass force_cancel=true or cancel it first",
                )
            })?;
        st.notify_session_handoff(&tree);
        if let Some(dc) = st.drain_client() {
            dc.unpin_sessions(tree).await;
        }
        let target_url = st.replacement_url().unwrap_or_default();
        let info = projection_info(&st, s).await?;
        return Ok(Json(pb::ReloadSessionResponse {
            session: Some(info),
            previous_generation: latest_gen,
            new_generation: latest_gen.saturating_add(1),
            handoff_required: true,
            target_url,
        }));
    } else {
        st.sessions().rebind(s, req.force_cancel).await?
    };
    if req.refresh_context {
        st.sessions().refresh_context(s).await?;
    }
    let effective_new = new_gen.max(st.server_generation());
    st.bump_metadata_epoch();
    st.notify_session_generation_changed(
        s,
        pb::SessionGenerationChanged {
            runtime_generation: effective_new,
            latest_generation: effective_new,
            reload_pending: false,
        },
    );
    let info = projection_info(&st, s).await?;
    Ok(Json(pb::ReloadSessionResponse {
        session: Some(info),
        previous_generation: prev_gen,
        new_generation: effective_new,
        handoff_required: false,
        target_url: String::new(),
    }))
}
ep!(get_config(st, query _req: pb::GetConfigRequest) -> pb::GetConfigResponse {
    pb::GetConfigResponse { values: Some(convert::to_struct(st.config.read().await.clone())) }
});
fn merge_obj(base: Value, patch: Value) -> Value {
    match (base, patch) {
        (Value::Object(mut b), Value::Object(p)) => {
            for (k, v) in p {
                let m = match b.remove(&k) {
                    Some(ex) => merge_obj(ex, v),
                    None => v,
                };
                b.insert(k, m);
            }
            Value::Object(b)
        }
        (_, p) => p,
    }
}
ep!(update_config(st, json req: pb::UpdateConfigRequest) -> pb::GetConfigResponse {
    let patch = req.patch.as_ref().map(convert::from_struct).unwrap_or_else(|| Value::Object(Default::default()));
    if !patch.is_object() { return Err(V2Error::invalid_argument("config patch must be an object")); }
    let mut g = st.config.write().await;
    *g = merge_obj(g.clone(), patch);
    pb::GetConfigResponse { values: Some(convert::to_struct(g.clone())) }
});
fn context_files(st: &ServerState, workdir: Option<&Path>) -> Vec<pb::ContextFile> {
    match workdir {
        Some(w) if !st.pure_guidance => context_file_entries(w)
            .into_iter()
            .map(|e| pb::ContextFile {
                path: e.path.to_string_lossy().into_owned(),
                scope: e.scope.into(),
                bytes: e.bytes,
            })
            .collect(),
        _ => Vec::new(),
    }
}
async fn build_bootstrap(
    st: &ServerState,
    place: &CatalogPlace,
    agents: Vec<pb::AgentSummary>,
    commands: Vec<pb::CommandSummary>,
    skills: Vec<pb::SkillSummary>,
    interactions: Vec<pb::Interaction>,
    saved_rules: Vec<pb::SavedRule>,
) -> pb::Bootstrap {
    let providers = catalog::provider_catalog(st);
    pb::Bootstrap {
        location: Some(location_info(st, place.workdir())),
        config: Some(convert::to_struct(st.config.read().await.clone())),
        agents,
        models: providers.models(),
        providers: providers.providers(),
        commands,
        skills,
        tools: catalog::tool_rows(st),
        interactions,
        saved_rules,
        sessions_cursor: String::new(),
        context_files: context_files(st, place.workdir()),
    }
}
ep!(bootstrap(st, query req: pb::GetBootstrapRequest) -> pb::Bootstrap {
    let place = catalog_scope(&st, &req.directory).await?.with_trust(st.command_catalog()).await?;
    let (agents, cmds, rules) = tokio::try_join!(
        catalog::agent_rows(&st, &place),
        catalog::command_listing(&st, &place, None),
        catalog::saved_rule_rows(&st)
    )?;
    build_bootstrap(&st, &place, agents, cmds.0, catalog::skill_listing(&st, &place).0, Vec::new(), rules).await
});

fn pick_newest<'a, T>(
    it: impl IntoIterator<Item = &'a (SessionInfo, T)>,
) -> Option<&'a (SessionInfo, T)> {
    it.into_iter().fold(None, |b, e| match b {
        Some(c) if c.0.updated_millis >= e.0.updated_millis => Some(c),
        _ => Some(e),
    })
}
fn prepend_session(sessions: &mut Vec<pb::SessionInfo>, info: &pb::SessionInfo) {
    if !info.archived && !sessions.iter().any(|s| s.id == info.id) {
        sessions.insert(0, info.clone());
    }
}
impl ServerState {
    fn reader(&self) -> SessionReader<'_> {
        SessionReader::new(&self.sessions(), &self.session_index).with_owner(self)
    }
}

#[async_trait::async_trait]
impl SessionOwner for ServerState {
    async fn reconcile(&self, session: SessionId, info: &mut SessionStatus) {
        let latest = self.server_generation();
        info.latest_generation = latest.max(info.latest_generation);
        if let Some(peer) = self.draining_peers.peer_for_session(session) {
            // Busy is process-local and must be refreshed even on a metadata cache hit.
            // Keep the durable session visible if its owner is already shutting down.
            info.runtime_generation = info.runtime_generation.min(latest.saturating_sub(1));
            if let Ok(client) = drain::client(peer.drain_url())
                && let Ok(Ok(owner)) = tokio::time::timeout(
                    Duration::from_secs(2),
                    client.get_session(&session.to_string()),
                )
                .await
            {
                info.busy = owner.busy;
                info.runtime_generation = owner.runtime_generation;
            }
            info.reload_pending = true;
            info.pinned_server_instance = peer.instance_id().to_owned();
            info.server_update_available = true;
        } else if self.is_draining() {
            info.reload_pending = true;
            info.pinned_server_instance = self.instance_id.clone();
            info.server_update_available = true;
        } else {
            info.pinned_server_instance = self.instance_id.clone();
            info.server_update_available = false;
        }
    }
}

fn collect_trust(
    st: &ServerState,
    dir: &str,
    proj: Option<&Project>,
) -> Result<(Vec<pb::GetProjectTrustResponse>, bool), V2Error> {
    let (mut entries, mut trusted, mut seen_p, mut seen_c) =
        (Vec::new(), true, HashSet::new(), HashSet::new());
    for cand in std::iter::once(dir.to_owned())
        .chain(proj.into_iter().flat_map(|p| p.roots.iter().cloned()))
    {
        if seen_p.insert(cand.clone())
            && let Some(v) = project_trust_view(st, &cand)?
            && seen_c.insert(v.canonical_path.clone())
        {
            if v.trust != "all" && v.trust != "limited" {
                trusted = false;
            }
            entries.push(v);
        }
    }
    Ok((entries, trusted))
}
/// The newest durable root of the Project, preferring roots whose tree has a
/// pending interaction. Loads projections only to skip ephemeral candidates.
async fn pick_project_default<'a>(
    st: &ServerState,
    placed: &'a [PlacedRow],
    proj_id: ProjectId,
    interactions: &[pb::Interaction],
) -> Result<Option<(&'a SessionInfo, Arc<Projection>)>, V2Error> {
    let parents: HashMap<_, _> = placed
        .iter()
        .filter_map(|(r, p)| Some((r.session, p.as_ref()?.parent)))
        .collect();
    let waiting: HashSet<_> = interactions
        .iter()
        .filter_map(|a| parse_session(&a.session).ok())
        .filter_map(|s| {
            // Bounded: a stored parent can point back to its own session.
            std::iter::successors(Some(s), |c| parents.get(c).copied().flatten())
                .take(parents.len() + 1)
                .last()
        })
        .collect();
    let mut roots: Vec<_> = placed
        .iter()
        .filter(|(_, p)| {
            p.as_ref()
                .is_some_and(|p| p.parent.is_none() && p.project == Some(proj_id))
        })
        .map(|(r, _)| r)
        .collect();
    // Stable, so ties keep listing order like `pick_newest`.
    roots.sort_by_key(|r| std::cmp::Reverse(r.updated_millis));
    let asked = roots.iter().filter(|r| waiting.contains(&r.session));
    let candidates: Vec<&SessionInfo> = asked.chain(&roots).copied().collect();
    for r in candidates {
        let p = st.proj(r.session).await?;
        if !p.session.ephemeral {
            return Ok(Some((r, p)));
        }
    }
    Ok(None)
}

pub(super) async fn hydrate_tui(
    State(st): State<SharedState>,
    Json(req): Json<pb::HydrateTuiRequest>,
) -> V2Res<pb::HydrateTuiResponse> {
    let known = catalog::validate_known_digests(&req.known_extensions)?;
    let requested = request_scope(&req.directory)?;
    let canonical_dir = if !req.remote
        && let Some(d) = requested.as_deref()
    {
        Some(canonical_workdir(d.to_string_lossy().as_ref())?)
    } else {
        None
    };
    let resolved_proj = match canonical_dir.as_deref() {
        Some(d) => st.projects().resolve(Path::new(d)).await?,
        None => None,
    };
    let (trust, trusted) = match canonical_dir.as_deref().filter(|_| !req.remote) {
        Some(dir) => collect_trust(&st, dir, resolved_proj.as_ref())?,
        None => (Vec::new(), true),
    };
    if !trusted {
        let active_project = match &resolved_proj {
            Some(p) => Some(project_info(&st, p, None).await?),
            None => None,
        };
        return Ok(Json(pb::HydrateTuiResponse {
            location: Some(location_info(&st, canonical_dir.as_deref().map(Path::new))),
            trusted: false,
            active_project,
            trust,
            catalog_generation: st.server_generation(),
            ..Default::default()
        }));
    }
    let (active_model, project_created) = if !req.remote
        && req.ensure_project
        && let Some(d) = canonical_dir.as_deref()
    {
        let (p, c) = st.projects().ensure_for_path(d).await?;
        (Some(p), c)
    } else {
        (resolved_proj, false)
    };
    let dir_str = if req.remote {
        ""
    } else {
        canonical_dir.as_deref().unwrap_or("")
    };
    let place = catalog_scope(&st, dir_str)
        .await?
        .with_trust(st.command_catalog())
        .await?;
    let ((skills, skill_diagnostics), loc) = (
        catalog::skill_listing(&st, &place),
        location_info(&st, place.workdir()),
    );
    let reader = st.reader();
    let (agents, cmds, interactions, saved_rules, placed, tui_ext, bundles, info_ctx) = tokio::join!(
        catalog::agent_rows(&st, &place),
        catalog::command_listing(&st, &place, None),
        extra::all_interactions(&st),
        catalog::saved_rule_rows(&st),
        reader.placed(),
        catalog::tui_extension_rows(&st, &place, &known),
        catalog::bundle_summaries(&st, place.workdir()),
        reader.batch(),
    );
    let (
        agents,
        (commands, command_diagnostics),
        saved_rules,
        placed,
        tui_extensions,
        mut info_ctx,
    ) = (agents?, cmds?, saved_rules?, placed?, tui_ext?, info_ctx?);
    if let (Some(p), Some(w)) = (active_model.as_ref(), canonical_dir.as_deref())
        && let Ok(b) = place.bind(st.command_catalog()).await
    {
        info_ctx.insert_binding(Some(p.id), w.to_owned(), b);
    }
    let bootstrap_snap = build_bootstrap(
        &st,
        &place,
        agents,
        commands,
        skills,
        interactions.clone(),
        saved_rules,
    )
    .await;
    let active: Vec<SessionInfo> = placed
        .iter()
        .filter(|(_, p)| !p.as_ref().is_some_and(|p| p.archived))
        .take(500)
        .map(|(r, _)| r.clone())
        .collect();
    let active_rows = reader.load(active).await?;
    let mut sessions = info_ctx
        .render(&active_rows.iter().collect::<Vec<_>>())
        .await?;
    let (
        mut init_id,
        mut init_info,
        mut init_proj,
        mut init_created,
        mut init_resumed,
        mut init_missing,
    ) = (None, None, None, false, false, String::new());
    let explicit = if !req.resume_session.is_empty() {
        Some((req.resume_session.as_str(), true))
    } else if !req.resume_picker && !req.session.is_empty() {
        Some((req.session.as_str(), false))
    } else {
        None
    };
    if let Some((raw, resume)) = explicit {
        match parse_session(raw.trim()) {
            Ok(id) if st.engine.session_exists(id).await? => {
                if resume && req.unarchive_initial && st.proj_core(id).await?.session.is_archived()
                {
                    st.engine.unarchive_session(id).await?;
                }
                let info = projection_info(&st, id).await?;
                if resume {
                    prepend_session(&mut sessions, &info);
                }
                (init_id, init_info, init_resumed) = (Some(id), Some(info), resume);
            }
            _ => init_missing = format!(" · session {raw} not found"),
        }
    } else if !req.resume_picker && req.continue_session {
        if let Some(pid) = active_model.as_ref().map(|p| p.id) {
            let matching = placed.iter().filter(|(_, p)| {
                p.as_ref()
                    .is_some_and(|p| p.parent.is_none() && !p.archived && p.project == Some(pid))
            });
            if let Some((r, _)) = pick_newest(matching) {
                let p = st.proj(r.session).await?;
                let info = info_ctx
                    .render_one(r.session, &p, (r.started_millis, r.updated_millis))
                    .await?;
                (init_id, init_info, init_proj) = (Some(r.session), Some(info), Some(p));
            } else {
                init_missing = " · no earlier session in this project".into();
            }
        } else {
            init_missing = if req.remote {
                " · --continue needs a project"
            } else {
                " · no earlier session in this project"
            }
            .into();
        }
    } else if !req.resume_picker
        && !req.remote
        && let Some(proj) = active_model.as_ref()
    {
        if let Some((r, p)) = pick_project_default(&st, &placed, proj.id, &interactions).await? {
            let (info, proj_arc) = if p.session.is_archived() && req.unarchive_initial {
                st.engine.unarchive_session(r.session).await?;
                let fresh = st.proj(r.session).await?;
                let info = info_ctx
                    .render_one(r.session, &fresh, (r.started_millis, r.updated_millis))
                    .await?;
                (info, fresh)
            } else {
                let i = match sessions
                    .iter()
                    .find(|s| s.id == r.session.to_string())
                    .cloned()
                {
                    Some(i) => i,
                    None => {
                        info_ctx
                            .render_one(r.session, &p, (r.started_millis, r.updated_millis))
                            .await?
                    }
                };
                (i, p)
            };
            prepend_session(&mut sessions, &info);
            (init_id, init_info, init_proj, init_resumed) =
                (Some(r.session), Some(info), Some(proj_arc), true);
        } else if req.create_ephemeral_if_none {
            let creq = pb::CreateSessionRequest {
                project_id: proj.id.to_string(),
                workdir: canonical_dir.clone(),
                ephemeral: true,
                ..Default::default()
            };
            if let Ok(Json(c)) = create_session(State(st.clone()), Json(creq)).await
                && let Some(info) = c.session
                && let Ok(id) = parse_session(&info.id)
            {
                sessions.insert(0, info.clone());
                (init_id, init_info, init_created) = (Some(id), Some(info), true);
            }
        }
    }
    let (initial_messages, has_older_messages, older_messages_cursor, initial_todos) =
        if let Some(sid) = init_id {
            let p = match init_proj {
                Some(p) => p,
                None => st.proj(sid).await?,
            };
            let (msgs, more, cur) =
                extra::tail_messages(sid, &p.session.messages, req.tail_messages);
            (
                msgs,
                more,
                cur,
                Some(convert::todo_list(
                    p.session.todos.as_deref().unwrap_or_default(),
                )),
            )
        } else {
            (Vec::new(), false, String::new(), None)
        };
    let (projects, permission_modes) = tokio::try_join!(
        all_project_infos(&st),
        catalog::permission_mode_rows(&st, &place, init_id)
    )?;
    let active_project = match active_model.as_ref() {
        Some(p) => match projects.iter().find(|i| i.id == p.id.to_string()).cloned() {
            Some(i) => Some(i),
            None => Some(project_info(&st, p, None).await?),
        },
        None => None,
    };
    Ok(Json(pb::HydrateTuiResponse {
        location: Some(loc),
        trusted: true,
        active_project,
        project_created,
        trust,
        bootstrap: Some(bootstrap_snap),
        projects,
        protocols: catalog::provider_protocols(&st),
        permission_modes,
        command_diagnostics,
        skill_diagnostics,
        sessions,
        initial_session: init_info,
        initial_session_created: init_created,
        initial_session_resumed: init_resumed,
        initial_session_missing: init_missing,
        initial_messages,
        has_older_messages,
        older_messages_cursor,
        initial_todos,
        tui_extensions,
        bundles: bundles.unwrap_or_default(),
        catalog_generation: st.server_generation(),
        remote_visitor: false,
    }))
}

pub(super) async fn ingest_log(
    Json(req): Json<pb::IngestLogRequest>,
) -> Json<pb::IngestLogResponse> {
    let extra = req
        .extra
        .map(|e| convert::from_struct(&e))
        .unwrap_or_else(|| Value::Object(Default::default()));
    let (msg, svc) = (&req.message, &req.service);
    match pb::LogLevel::try_from(req.level).unwrap_or(pb::LogLevel::Unspecified) {
        pb::LogLevel::Debug => tracing::debug!(service = %svc, extra = ?extra, "{msg}"),
        pb::LogLevel::Warn => tracing::warn!(service = %svc, extra = ?extra, "{msg}"),
        pb::LogLevel::Error => tracing::error!(service = %svc, extra = ?extra, "{msg}"),
        _ => tracing::info!(service = %svc, extra = ?extra, "{msg}"),
    }
    Json(pb::IngestLogResponse {})
}

// --- Projects, Trust & Git VCS ---

async fn project_info(
    st: &ServerState,
    p: &Project,
    count: Option<u64>,
) -> Result<pb::ProjectInfo, V2Error> {
    let n = match count {
        Some(n) => n,
        None => st.projects().session_count(p.id).await?,
    };
    Ok(pb::ProjectInfo {
        id: p.id.to_string(),
        name: p.name.clone(),
        roots: p.roots.clone(),
        created_at: convert::timestamp(p.created_at_ms),
        updated_at: convert::timestamp(p.updated_at_ms),
        session_count: u32::try_from(n).unwrap_or(u32::MAX),
        busy: st.is_project_busy(p.id),
    })
}
async fn all_project_infos(st: &ServerState) -> Result<Vec<pb::ProjectInfo>, V2Error> {
    let mut infos = Vec::new();
    for s in st.projects().list().await? {
        infos.push(project_info(st, &s.project, Some(s.session_count)).await?);
    }
    Ok(infos)
}
ep!(list_projects(st, query req: pb::ListProjectsRequest) -> pb::ListProjectsResponse {
    let (projects, page) = paginate(all_project_infos(&st).await?, &req.page)?;
    pb::ListProjectsResponse { projects, page: Some(page) }
});
ep!(current_project(st, query req: pb::GetCurrentProjectRequest) -> pb::ProjectInfo {
    let dir = scope_directory(&req.directory)?;
    let p = st.projects().resolve(&dir).await?.ok_or_else(|| V2Error::not_found(format!("no project contains {}", dir.display())))?;
    project_info(&st, &p, None).await?
});
ep!(resolve_project(st, query req: pb::ResolveProjectRequest) -> pb::ResolveProjectResponse {
    let path = canonical_workdir(req.path.trim())?;
    let project = match st.projects().resolve(Path::new(&path)).await? { Some(p) => Some(project_info(&st, &p, None).await?), None => None };
    pb::ResolveProjectResponse { project }
});
ep!(ensure_project(st, json req: pb::EnsureProjectForPathRequest) -> pb::EnsureProjectForPathResponse {
    let (p, created) = st.projects().ensure_for_path(&req.path).await?;
    pb::EnsureProjectForPathResponse { project: Some(project_info(&st, &p, None).await?), created }
});
ep!(create_project(st, json req: pb::CreateProjectRequest) -> pb::ProjectInfo {
    let p = st.projects().create(&req.name, &req.roots).await?;
    project_info(&st, &p, Some(0)).await?
});
ep!(get_project(st, path id) -> pb::ProjectInfo {
    project_info(&st, &st.projects().require(parse_project(&id)?).await?, None).await?
});
ep!(update_project(st, path id, json req: pb::UpdateProjectRequest) -> pb::ProjectInfo {
    let id = parse_project(&id)?;
    let roots = (!req.roots.is_empty()).then_some(req.roots.as_slice());
    let p = st.projects().update(id, req.name.as_deref(), roots).await?;
    project_info(&st, &p, None).await?
});
ep!(delete_project(st, path id) -> pb::DeleteProjectResponse {
    let id = parse_project(&id)?;
    st.projects().delete(id).await?;
    pb::DeleteProjectResponse {}
});
ep!(list_project_directories(st, path id) -> pb::ListProjectDirectoriesResponse {
    pb::ListProjectDirectoriesResponse { directories: st.projects().require(parse_project(&id)?).await?.roots }
});
ep!(init_project_git(st, path id) -> pb::InitProjectGitResponse {
    let initialized = st.projects().init_git(parse_project(&id)?).await?;
    pb::InitProjectGitResponse { initialized }
});

ep!(get_vcs_status(st, query req: pb::GetVcsStatusRequest) -> pb::VcsStatus {
    let status = st.projects().vcs_status(scope_directory(&req.directory)?).await?;
    let files: Vec<_> = status.files.into_iter().map(|item| {
        let kind = match item.status {
            Change::Deleted => pb::VcsFileStatus::Deleted,
            Change::Added => pb::VcsFileStatus::Added,
            Change::Modified => pb::VcsFileStatus::Modified,
        };
        pb::VcsFileChange { path: item.path, status: kind as i32 }
    }).collect();
    pb::VcsStatus {
        branch: status.branch,
        head: status.head,
        dirty: files.len() as u32,
        files,
        ..Default::default()
    }
});

pub(super) async fn get_vcs_diff(
    State(st): State<SharedState>,
    Query(q): Query<Vec<(String, String)>>,
) -> V2Res<pb::GetVcsDiffResponse> {
    let req: pb::GetVcsDiffRequest =
        query_request_pairs(&[], q.iter().map(|(k, v)| (k, v)), &["paths"])?;
    let diff = st
        .projects()
        .vcs_diff(scope_directory(&req.directory)?, &req.paths)
        .await?;
    Ok(Json(pb::GetVcsDiffResponse { diff }))
}

pub(super) async fn apply_patch(
    State(st): State<SharedState>,
    Json(req): Json<pb::ApplyPatchRequest>,
) -> V2Res<pb::ApplyPatchResponse> {
    st.projects()
        .apply_patch(scope_directory(&req.directory)?, req.patch)
        .await?;
    Ok(Json(pb::ApplyPatchResponse {
        applied: true,
        summary: String::new(),
    }))
}

fn project_trust_view(
    st: &ServerState,
    path: &str,
) -> Result<Option<pb::GetProjectTrustResponse>, V2Error> {
    let Some(c) = st.controls.rules() else {
        return Ok(None);
    };
    let v = c
        .get_project_trust(Path::new(&normalize_project_path(path)?))
        .map_err(V2Error::internal)?;
    Ok(Some(pb::GetProjectTrustResponse {
        canonical_path: v.canonical_path.to_string_lossy().into_owned(),
        trust: v.trust.map_or("", |t| t.as_str()).into(),
        detected_artifacts: v.detected_artifacts,
    }))
}
ep!(get_project_trust(st, query req: pb::GetProjectTrustRequest) -> pb::GetProjectTrustResponse {
    project_trust_view(&st, &req.path)?.ok_or_else(|| V2Error::unavailable("permissions control is unavailable"))?
});
ep!(set_project_trust(st, json req: pb::SetProjectTrustRequest) -> pb::SetProjectTrustResponse {
    let p = normalize_project_path(&req.path)?;
    let trust = ProjectTrust::parse(&req.trust).ok_or_else(|| V2Error::invalid_argument("trust must be none, limited, or all"))?;
    let ctrl = st.controls.rules().ok_or_else(|| V2Error::unavailable("permissions control is unavailable"))?;
    let canon = ctrl.set_project_trust(Path::new(&p), trust).await.map_err(V2Error::internal)?;
    st.notify_catalog_updated();
    pb::SetProjectTrustResponse { canonical_path: canon.to_string_lossy().into_owned(), trust: trust.as_str().into() }
});

// --- Sessions ---

pub const ACP_SESSION_DEFAULTS_PATH: &str = "/internal/acp/session-defaults";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpSessionDefaultsRequest {
    pub workdir: String,
    pub model: String,
    pub temp_chat: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpSessionDefaultsResponse {
    pub permission_mode: String,
    pub model: Option<pb::ModelRef>,
    pub modes: Vec<pb::PermissionModeSummary>,
}

pub(super) async fn acp_session_defaults(
    State(st): State<SharedState>,
    headers: HeaderMap,
    request: axum::extract::Request,
) -> V2Res<AcpSessionDefaultsResponse> {
    super::access::require_local_owner(request.extensions(), &headers)?;
    let Json(req) =
        <Json<AcpSessionDefaultsRequest> as axum::extract::FromRequest<_>>::from_request(
            request, &st,
        )
        .await
        .map_err(|_| V2Error::invalid_argument("invalid ACP session defaults request"))?;
    let workdir = canonical_workdir(&req.workdir)?;
    st.projects().check_trust(&workdir)?;
    let project = st.projects().resolve(Path::new(&workdir)).await?;
    let scope = if project.is_none() && !req.temp_chat {
        // Preview the project that regular session creation would ensure, without inserting it.
        let id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, workdir.as_bytes());
        CatalogScope::Project {
            id: ProjectId::from_uuid(id),
            roots: vec![workdir.clone().into()],
        }
    } else {
        st.sessions().checked_scope(&workdir, project)?
    };
    let workdir = Path::new(&workdir);
    let binding = st.engine.bind_scope_runtime(&scope, workdir).await?;
    let model = (!req.model.trim().is_empty()).then(|| ModelRef::new(req.model.trim()));
    let (_, model) = st
        .session_defaults()
        .resolve_agent_model(&binding, None, model)?;
    let permission_mode = binding
        .scoped_permission()
        .unwrap_or_else(|| st.engine.permission_plane())
        .invocation_model()
        .as_str()
        .to_owned();
    let mut modes = crate::engine::permission_mode::builtin_permission_modes();
    modes.extend(binding.published_permission_modes());
    Ok(Json(AcpSessionDefaultsResponse {
        permission_mode,
        model: convert::model_ref(&model.to_string()),
        modes: modes
            .into_iter()
            .map(catalog::permission_mode_summary)
            .collect(),
    }))
}

pub(super) async fn create_session(
    State(st): State<SharedState>,
    Json(req): Json<pb::CreateSessionRequest>,
) -> V2Res<pb::CreateSessionResponse> {
    let session = st
        .sessions()
        .create(req, &st.session_defaults(), |id| {
            st.watchers.schedule(id, Wait::Unclaimed)
        })
        .await?;
    Ok(Json(pb::CreateSessionResponse {
        session: Some(projection_info(&st, session).await?),
    }))
}

async fn projection_info(st: &ServerState, session: SessionId) -> Result<pb::SessionInfo, V2Error> {
    Ok(st.reader().info(session).await?)
}

pub(crate) async fn get_session_info(
    st: &ServerState,
    id: &str,
) -> Result<pb::SessionInfo, V2Error> {
    let s = parse_session(id)?;
    Ok(st.reader().get(s).await?)
}

pub(super) async fn get_session(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Response, V2Error> {
    let info = get_session_info(&st, &id).await?;
    let (body, etag) = super::json_bytes_etag(&info, "s", info.last_seq)?;
    Ok(super::json_etag_response(&headers, &etag, body))
}

pub(crate) async fn list_sessions_resp(
    st: &ServerState,
    req: pb::ListSessionsRequest,
) -> Result<pb::ListSessionsResponse, V2Error> {
    list_sessions_filtered(st, req, None).await
}

pub(super) async fn list_sessions_filtered(
    st: &ServerState,
    req: pb::ListSessionsRequest,
    allowed: Option<&HashSet<String>>,
) -> Result<pb::ListSessionsResponse, V2Error> {
    Ok(st.reader().list(req, allowed).await?)
}

pub(super) async fn list_sessions(
    State(st): State<SharedState>,
    Query(q): Query<QMap>,
    headers: HeaderMap,
) -> Result<Response, V2Error> {
    let req: pb::ListSessionsRequest = query_request(&[], &q)?;
    let resp = list_sessions_resp(&st, req).await?;
    let rev = resp.sessions.iter().map(|s| s.last_seq).max().unwrap_or(0);
    let (body, etag) = super::json_bytes_etag(&resp, "ls", rev)?;
    Ok(super::json_etag_response(&headers, &etag, body))
}
pub(super) async fn update_session(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::UpdateSessionRequest>,
) -> V2Res<pb::SessionInfo> {
    let only_perm = req.permission_mode.is_some()
        && req.model.is_none()
        && req.agent.is_none()
        && req.title.is_none()
        && req.background.is_none()
        && req.archived.is_none()
        && req.additional_roots.is_none()
        && req.instructions.is_none();
    let op = async {
        let s = parse_session(&id)?;
        st.sessions().update(s, req).await?;
        Ok(Json(projection_info(&st, s).await?))
    };
    if only_perm {
        st.interactive(op).await
    } else {
        with_interactive_reads(op).await
    }
}
ep!(delete_session(st, path id) -> pb::DeleteSessionResponse {
    if !st.delete_session(parse_session(&id)?).await? { return Err(V2Error::session_not_found(&id)); }
    pb::DeleteSessionResponse {}
});
pub(super) async fn fork_session(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::ForkSessionRequest>,
) -> V2Res<pb::ForkSessionResponse> {
    let src = parse_session(&id)?;
    let (target, prompt_text) = st.sessions().fork(src, req, &st.agent).await?;
    Ok(Json(pb::ForkSessionResponse {
        session: Some(projection_info(&st, target).await?),
        prompt_text,
    }))
}

ep!(compact_session(st, path id, json _r: pb::CompactSessionRequest) -> pb::CompactSessionResponse {
    let s = parse_session(&id)?;
    st.sessions().compact(s).await?
});
ep!(refresh_session_context(st, path id, json _r: pb::RefreshSessionContextRequest) -> pb::RefreshSessionContextResponse {
    let s = parse_session(&id)?;
    st.sessions().refresh_context(s).await?
});
pub(super) async fn revert_session(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::RevertSessionRequest>,
) -> V2Res<pb::RevertSessionResponse> {
    let s = parse_session(&id)?;
    let undo = req.undo;
    let files = st.sessions().revert(s, req).await?;
    Ok(Json(pb::RevertSessionResponse {
        session: Some(projection_info(&st, s).await?),
        files: files
            .iter()
            .map(|f| convert::reverted_file(f, undo))
            .collect(),
    }))
}

// --- Turns ---

impl AppState {
    pub async fn resume_interrupted_turns(&self) -> Vec<SessionId> {
        self.turns().resume_interrupted_turns().await
    }
}

pub(super) async fn create_turn(
    State(st): State<SharedState>,
    AxumPath(id): AxumPath<String>,
    version: axum::http::Version,
    headers: HeaderMap,
    Json(mut req): Json<pb::CreateTurnRequest>,
) -> Result<Response, V2Error> {
    let session = parse_session(&id)?;
    // A forwarded turn comes from a draining server that already released it.
    let forwarded = drain::forwarded(&headers);
    if !forwarded && let Some(peer) = drain::reclaim_idle(&st, session).await {
        // Keep the path authoritative if the body omits the session or names a different one.
        req.session = id;
        return drain::client(peer.drain_url())?
            .create_turn_request(&req)
            .await
            .map(|r| Json(r).into_response())
            .map_err(drain::error);
    }
    if st.is_draining() {
        req.session = id;
        return drain::hand_off_turn(&st, session, &req, version).await;
    }
    admit_turn(&st, session, req)
        .await
        .map(IntoResponse::into_response)
}

// Admit a turn on this server; callers have already routed pinned sessions.
pub(super) async fn admit_turn(
    st: &SharedState,
    session: SessionId,
    req: pb::CreateTurnRequest,
) -> V2Res<pb::CreateTurnResponse> {
    Ok(Json(
        st.turns()
            .create(session, req.kind, req.await_background_work)
            .await?,
    ))
}

pub(super) async fn get_turn(
    State(st): State<SharedState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> V2Res<pb::TurnInfo> {
    let s = parse_session(&id)?;
    if let Some(info) = drain::read_turn(&st, s, &turn, None, drain::forwarded(&headers)).await? {
        return Ok(Json(info));
    }
    Ok(Json(st.turns().get(s, &turn).await?))
}
pub(super) async fn wait_turn(
    State(st): State<SharedState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
    headers: HeaderMap,
    Query(q): Query<QMap>,
) -> V2Res<pb::TurnInfo> {
    let req: pb::WaitTurnRequest =
        query_request(&[("session", id.as_str()), ("turn", turn.as_str())], &q)?;
    Ok(Json(
        wait_turn_info(&st, req, drain::forwarded(&headers)).await?,
    ))
}
pub(super) async fn wait_turn_info(
    st: &ServerState,
    req: pb::WaitTurnRequest,
    forwarded: bool,
) -> Result<pb::TurnInfo, V2Error> {
    let s = parse_session(&req.session)?;
    if let Some(info) = drain::read_turn(st, s, &req.turn, Some(req.timeout_ms), forwarded).await? {
        return Ok(info);
    }
    Ok(st.turns().wait(s, &req.turn, req.timeout_ms).await?)
}
pub(super) async fn cancel_turn(
    State(st): State<SharedState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> V2Res<pb::TurnInfo> {
    let s = parse_session(&id)?;
    let only_cur = !body.is_empty()
        && serde_json::from_slice::<pb::CancelTurnRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
            .only_if_current;
    let forwarded = drain::forwarded(&headers);
    // A draining server that handed this session off cannot reach its run.
    if !forwarded && let Some(url) = st.successor_for(s) {
        return drain::client(&url)?
            .cancel_turn_request(&pb::CancelTurnRequest {
                session: id,
                turn,
                only_if_current: only_cur,
            })
            .await
            .map(Json)
            .map_err(drain::error);
    }
    st.interactive(async {
        // Zero-overhead fast path: single AtomicBool load when no predecessor is draining.
        if !forwarded && let Some(peer) = st.draining_peers.peer_for_session(s) {
            // CancelSession targets the whole session. Only its owner can
            // atomically check an ACP cancellation against the current turn.
            if only_cur {
                return drain::client(peer.drain_url())?
                    .cancel_turn_request(&pb::CancelTurnRequest {
                        session: id,
                        turn,
                        only_if_current: true,
                    })
                    .await
                    .map(Json)
                    .map_err(drain::error);
            }
            let cancelled = peer.cancel_session(s).await.map_err(|e| {
                V2Error::unavailable(format!("draining predecessor cancel failed: {e}"))
            })?;
            if cancelled {
                return Ok(Json(pb::TurnInfo {
                    id: turn,
                    session: s.to_string(),
                    state: pb::TurnState::Cancelled as i32,
                    finish: pb::FinishReason::Cancelled as i32,
                    ..Default::default()
                }));
            }
        }
        let cancellation = st.turns().begin_cancel(s, turn, only_cur).await?;
        if let Some(finish) = cancellation.settle {
            let st_bg = st.clone();
            st.spawn_background(async move {
                finish.await;
                // On a draining predecessor, cancelling a pinned root session unpins its
                // full tree and emits per-session `ServerStopping { reason: "handoff" }`.
                // Cancelling a non-root child subagent keeps the root tree pinned.
                if let Some(client) = st_bg.drain_client()
                    && st_bg.is_root_session(s).await
                {
                    let tree = st_bg.session_runs().collect_session_tree(s).await;
                    st_bg.notify_session_handoff(&tree);
                    client.unpin_sessions(tree).await;
                }
            });
        }
        Ok(Json(cancellation.info))
    })
    .await
}
