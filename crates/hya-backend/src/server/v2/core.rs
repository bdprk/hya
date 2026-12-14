//! `/v2` core endpoints: process/bootstrap/hydrate, project/trust/VCS, sessions, and turns.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use futures::stream::StreamExt as _;
use hashlink::LinkedHashMap;
use hya_api::error::Code;
use hya_api::v2::{self as pb, create_turn_request::Kind};
use hya_native_v3_wire::domain::{
    AgentName, Event, FinishReason, MessageId, ModelRef, ProjectId, Projection, Role,
    SessionArchiveError, SessionId, SessionKind, title::is_default_or_fallback_title,
};
use serde_json::Value;

use crate::core_kernel::CoreError;
use crate::engine::attachments::{PromptAttachment, validate_prompt_attachments};
use crate::engine::catalog_scope::{canonical_project_path, resolve_project as resolve_proj};
use crate::engine::{
    AgentSpec, CatalogScope, CreateSession, EffortSource, ForkAt, ForkError, RevertError,
    RevertTarget, SessionEngine, SessionPermissionMode, TurnBinding, TurnOutcomeWatch,
    context_file_entries, fork_cut,
};
use crate::provider::ReasoningEffort;
use crate::server::runtime::{CompletionResult, RunGuard, TEMP_CHAT, TurnCompletion, Wait};
use crate::server::support::{CatalogPlace, expand_session_prompt};
use crate::server::{AppState, ServerState, lock};
use crate::store::{Project, SessionInfo, normalize_project_path};
use crate::tool::ProjectTrust;
use crate::tool::host_runtime::TurnStart;

use super::{
    Json, QMap, V2Error, V2Res, catalog, catalog_scope, convert, enum_i32, ep, extra, paginate,
    parse_msg, parse_project, parse_session, query_request, query_request_pairs, request_scope,
    scope_directory,
};

// --- Process: Health, Location, Config, Bootstrap, HydrateTui, Logs ---

ep!(get health(st) -> pb::GetHealthResponse {
    if st.streams.is_closing() { return Err(V2Error::unavailable("the server is shutting down")); }
    pb::GetHealthResponse {
        ok: true,
        version: crate::version::BACKEND_VERSION.into(),
        generation: st.server_generation(),
        instance_id: st.instance_id.clone(),
        draining: st.is_draining(),
    }
});
fn location_info(st: &ServerState, scope: Option<&Path>) -> pb::LocationInfo {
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
pub(super) async fn location(
    State(st): State<ServerState>,
    Query(q): Query<QMap>,
) -> V2Res<pb::LocationInfo> {
    let req: pb::GetLocationRequest = query_request(&[], &q)?;
    Ok(Json(location_info(
        &st,
        request_scope(&req.directory)?.as_deref(),
    )))
}
pub(super) async fn reload_server(
    State(st): State<ServerState>,
    body: axum::body::Bytes,
) -> V2Res<pb::ReloadServerResponse> {
    let req = if body.is_empty() {
        pb::ReloadServerRequest::default()
    } else {
        serde_json::from_slice::<pb::ReloadServerRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
    };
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

// --- System Update (`/v2/system/update/*`) ---

const VALID_BUNDLES_MODES: &[&str] = &["profile", "compat", "all", "none"];

fn validate_bundles_mode(raw: &str) -> Result<Option<&str>, V2Error> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if VALID_BUNDLES_MODES.contains(&trimmed) {
        Ok(Some(trimmed))
    } else {
        Err(V2Error::invalid_argument(format!(
            "invalid bundles_mode `{trimmed}` (expected one of: profile, compat, all, none)"
        )))
    }
}

fn detect_previous_release() -> (bool, String) {
    let exe = crate::install_layout::active_bin_hya()
        .ok()
        .or_else(|| std::env::current_exe().ok())
        .and_then(|p| p.canonicalize().ok().or(Some(p)));
    let Some(exe) = exe else {
        return (false, String::new());
    };
    let Ok(prefix) = crate::install_layout::resolve_install_prefix(&exe) else {
        return (false, String::new());
    };
    let prev = crate::install_layout::previous_link(&prefix);
    let Ok(target) = prev.canonicalize() else {
        return (false, String::new());
    };
    if !target.is_dir() || !target.join("bin/hya").is_file() {
        return (false, String::new());
    }
    if let Ok(Some(manifest)) = crate::install_layout::read_release_manifest(&target)
        && !manifest.version.is_empty()
    {
        return (true, manifest.version);
    }
    let fallback = target
        .file_name()
        .and_then(|n| n.to_str())
        .map(|name| name.split('-').next().unwrap_or(name).to_owned())
        .unwrap_or_default();
    (true, fallback)
}

fn prepare_detached_update_cmd(exe: &Path) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(exe);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_remove(crate::core_kernel::kernel::tools::tool_owner::OWNER_ENV)
        .env_remove(crate::core_kernel::kernel::tools::tool_owner::CAPTURE_SCOPE_ENV);
    if let Some(dir) = std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(PathBuf::from)
        .filter(|h| h.is_dir())
    {
        cmd.current_dir(dir);
    }
    #[cfg(unix)]
    {
        // SAFETY: `setsid()` is async-signal-safe and detaches the updater child into its own
        // session so it runs outside any `HYA_TOOL_OWNER` process group.
        unsafe {
            cmd.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
    }
    cmd
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct CliCheckUpdateOutput {
    current_version: String,
    target_version: String,
    update_available: bool,
    online_handoff: Option<bool>,
    handoff_note: String,
    bundles_update_needed: Option<bool>,
    bundles_to_update: Vec<String>,
    bundles_summary: String,
    release_url: String,
    summary: String,
    rollback_available: Option<bool>,
    previous_version: Option<String>,
    manifest: Option<crate::install_layout::ReleaseManifest>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct CliUpdateProgressLine {
    phase: String,
    percent: u32,
    version: String,
    detail: String,
    done: bool,
    error: Option<String>,
}

fn evaluate_manifest_handoff_compat(
    manifest: &crate::install_layout::ReleaseManifest,
) -> (bool, String) {
    let current_schema = crate::store::SessionStore::compiled_schema_version();
    let current_codec = crate::store::SessionStore::EVENT_CODEC_VERSION;
    if manifest.store_schema.version > 0 && manifest.store_schema.version < current_schema {
        return (
            false,
            format!(
                "target schema v{} is older than running schema v{current_schema}",
                manifest.store_schema.version
            ),
        );
    }
    if manifest.store_schema.migration_class == "breaking_requires_drain"
        && manifest.store_schema.version > current_schema
    {
        return (
            false,
            format!(
                "target release requires a breaking SQLite migration to v{}; wait for active sessions to drain",
                manifest.store_schema.version
            ),
        );
    }
    if manifest.handoff.event_codec_version > 0
        && manifest.handoff.event_codec_version < current_codec
    {
        return (
            false,
            format!(
                "target event codec v{} is older than running codec v{current_codec}",
                manifest.handoff.event_codec_version
            ),
        );
    }
    (true, String::new())
}

fn check_local_file_releases_url(
    requested_version: &str,
) -> Option<crate::install_layout::ReleaseManifest> {
    let raw = std::env::var("HYA_RELEASES_URL").ok()?;
    let base = raw.strip_prefix("file://")?;
    let base_dir = PathBuf::from(base);
    let mut candidates = Vec::new();
    let trimmed = requested_version.trim().trim_start_matches('v');
    if !trimmed.is_empty() {
        candidates.push(base_dir.join(format!("download/v{trimmed}")));
        candidates.push(base_dir.join(format!("v{trimmed}")));
        candidates.push(base_dir.join(trimmed));
    } else {
        candidates.push(base_dir.join("latest/download"));
    }
    candidates.push(base_dir);
    for dir in candidates {
        if let Ok(Some(m)) = crate::install_layout::read_release_manifest(&dir) {
            return Some(m);
        }
    }
    None
}

fn check_update_from_manifest(
    manifest: crate::install_layout::ReleaseManifest,
    current_version: String,
    bundles_mode: Option<&str>,
    rollback_available: bool,
    previous_version: String,
    in_progress: bool,
) -> pb::CheckUpdateResponse {
    let target_version = if manifest.version.is_empty() {
        current_version.clone()
    } else {
        manifest.version.clone()
    };
    let update_available = match (
        semver::Version::parse(&current_version),
        semver::Version::parse(&target_version),
    ) {
        (Ok(cur), Ok(tgt)) => tgt != cur,
        _ => target_version != current_version,
    };
    let (online_handoff, handoff_note) = evaluate_manifest_handoff_compat(&manifest);
    let bundles_to_update: Vec<String> = if bundles_mode == Some("none") {
        Vec::new()
    } else {
        manifest
            .bundles
            .min_official_versions
            .keys()
            .cloned()
            .collect()
    };
    let bundles_update_needed = !bundles_to_update.is_empty();
    let release_url = if !manifest.tag.is_empty() {
        format!(
            "https://github.com/chrono-foundry/hya/releases/tag/{}",
            manifest.tag
        )
    } else {
        String::new()
    };
    let summary = if update_available {
        format!("hya {target_version} available (current {current_version})")
    } else {
        format!("hya {current_version} is up to date")
    };
    pb::CheckUpdateResponse {
        current_version,
        target_version,
        update_available,
        online_handoff,
        handoff_note,
        bundles_update_needed,
        bundles_to_update,
        release_url,
        summary,
        rollback_available,
        previous_version,
        in_progress,
    }
}

fn normalize_cli_check_update_output(
    parsed: CliCheckUpdateOutput,
    current_version: String,
    bundles_mode: Option<&str>,
    local_rollback_available: bool,
    local_previous_version: String,
    in_progress: bool,
) -> pb::CheckUpdateResponse {
    let resolved_current = if parsed.current_version.is_empty() {
        current_version
    } else {
        parsed.current_version
    };
    let target_version = if parsed.target_version.is_empty() {
        resolved_current.clone()
    } else {
        parsed.target_version
    };
    let (manifest_handoff, manifest_note) = parsed
        .manifest
        .as_ref()
        .map_or((true, String::new()), evaluate_manifest_handoff_compat);
    let online_handoff = parsed.online_handoff.unwrap_or(true) && manifest_handoff;
    let handoff_note = if !parsed.handoff_note.is_empty() {
        parsed.handoff_note
    } else {
        manifest_note
    };
    let skip_bundles = bundles_mode == Some("none") || parsed.bundles_summary.trim() == "mode=none";
    let bundles_to_update = if skip_bundles {
        Vec::new()
    } else if !parsed.bundles_to_update.is_empty() {
        parsed.bundles_to_update
    } else {
        parsed
            .manifest
            .as_ref()
            .map(|m| m.bundles.min_official_versions.keys().cloned().collect())
            .unwrap_or_default()
    };
    let bundles_update_needed = if skip_bundles {
        false
    } else {
        parsed
            .bundles_update_needed
            .unwrap_or(!bundles_to_update.is_empty())
    };
    let release_url = if !parsed.release_url.is_empty() {
        parsed.release_url
    } else {
        parsed
            .manifest
            .as_ref()
            .filter(|m| !m.tag.is_empty())
            .map(|m| {
                format!(
                    "https://github.com/chrono-foundry/hya/releases/tag/{}",
                    m.tag
                )
            })
            .unwrap_or_default()
    };
    let summary = if !parsed.summary.is_empty() {
        parsed.summary
    } else if parsed.update_available {
        format!("hya {target_version} available (current {resolved_current})")
    } else {
        format!("hya {resolved_current} is up to date")
    };
    let rollback_available = parsed
        .rollback_available
        .unwrap_or(local_rollback_available);
    let previous_version = parsed
        .previous_version
        .filter(|v| !v.is_empty())
        .unwrap_or(local_previous_version);
    pb::CheckUpdateResponse {
        current_version: resolved_current,
        target_version,
        update_available: parsed.update_available,
        online_handoff,
        handoff_note,
        bundles_update_needed,
        bundles_to_update,
        release_url,
        summary,
        rollback_available,
        previous_version,
        in_progress,
    }
}

fn canonical_or_abs_path(p: &Path) -> PathBuf {
    p.canonicalize()
        .or_else(|_| std::path::absolute(p))
        .unwrap_or_else(|_| p.to_path_buf())
}

fn is_db_in_profile_list(db_path: &Path, profile_dbs: &[(String, String)]) -> bool {
    let needle = canonical_or_abs_path(db_path);
    profile_dbs
        .iter()
        .any(|(_, pdb)| canonical_or_abs_path(Path::new(pdb)) == needle)
}

/// Return `--db <path>` when the serving daemon runs on a custom database outside
/// `profile_dbs()`, so `hya update` / `hya update --rollback` upgrades this daemon
/// instead of skipping it. When the daemon's DB is a standard profile DB, returns
/// `None` so all active profile daemons upgrade together.
fn custom_db_arg_for_update(st: &ServerState) -> Option<String> {
    let db_path = &st.store().paths()?.database;
    let profiles = crate::profile_dbs().unwrap_or_default();
    if is_db_in_profile_list(db_path, &profiles) {
        None
    } else {
        Some(db_path.to_string_lossy().into_owned())
    }
}

pub(super) async fn check_update(
    State(st): State<ServerState>,
    Query(q): Query<QMap>,
) -> V2Res<pb::CheckUpdateResponse> {
    let req: pb::CheckUpdateRequest = query_request(&[], &q)?;
    let bundles_mode = validate_bundles_mode(&req.bundles_mode)?;
    let current_version = crate::version::BACKEND_VERSION.to_owned();
    let (local_rollback_available, local_previous_version) = detect_previous_release();
    let in_progress = st.is_update_in_progress();

    let exe = crate::install_layout::active_bin_hya()
        .map_err(|e| V2Error::internal(format!("resolve active hya executable: {e}")))?;
    let mut cmd = prepare_detached_update_cmd(&exe);
    cmd.args(["update", "--check", "--json"]);
    let requested_version = req.version.trim();
    if !requested_version.is_empty() {
        cmd.arg("--version").arg(requested_version);
    }
    if let Some(mode) = bundles_mode {
        cmd.arg("--bundles").arg(mode);
    }

    let output = tokio::time::timeout(Duration::from_secs(30), cmd.output())
        .await
        .map_err(|_| V2Error::unavailable("update check timed out"))?
        .map_err(|e| V2Error::internal(format!("spawn update check: {e}")))?;

    if output.status.success()
        && let Ok(parsed) = serde_json::from_slice::<CliCheckUpdateOutput>(&output.stdout)
    {
        return Ok(Json(normalize_cli_check_update_output(
            parsed,
            current_version,
            bundles_mode,
            local_rollback_available,
            local_previous_version,
            in_progress,
        )));
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    let unsupported_cli = stderr.contains("unexpected argument '--check'")
        || stderr.contains("unrecognized")
        || stderr.contains("wasn't expected");
    let missing_file_sums = std::env::var("HYA_RELEASES_URL")
        .is_ok_and(|u| u.starts_with("file://"))
        && stderr.contains("SHA256SUMS")
        && (stderr.contains("No such file")
            || stderr.contains("NotFound")
            || stderr.contains("os error 2"));
    if unsupported_cli || missing_file_sums {
        if let Some(manifest) = check_local_file_releases_url(requested_version) {
            return Ok(Json(check_update_from_manifest(
                manifest,
                current_version,
                bundles_mode,
                local_rollback_available,
                local_previous_version,
                in_progress,
            )));
        }
        if unsupported_cli {
            return Ok(Json(pb::CheckUpdateResponse {
                target_version: current_version.clone(),
                summary: format!("hya {current_version} (local check)"),
                current_version,
                update_available: false,
                online_handoff: true,
                handoff_note: String::new(),
                bundles_update_needed: false,
                bundles_to_update: Vec::new(),
                release_url: String::new(),
                rollback_available: local_rollback_available,
                previous_version: local_previous_version,
                in_progress,
            }));
        }
    }

    Err(V2Error::unavailable(format!(
        "update check failed: {}",
        stderr.trim()
    )))
}

fn spawn_update_stream_task(
    st: ServerState,
    mut child: tokio::process::Child,
    guard: crate::server::runtime::UpdateInProgressGuard,
    initial_phase: &'static str,
    target_version: String,
    initial_detail: String,
) {
    st.notify_update_progress(pb::UpdateProgress {
        phase: initial_phase.into(),
        percent: 0,
        version: target_version.clone(),
        detail: initial_detail,
        done: false,
        error: String::new(),
    });

    tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};
        let _guard = guard;
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let stderr_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(err) = stderr {
                let mut limited = err.take(8192);
                let _ = limited.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).trim().to_owned()
        });

        let mut saw_terminal = false;
        let mut last_version = target_version;
        if let Some(out) = stdout {
            let mut lines = tokio::io::BufReader::new(out).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(parsed) = serde_json::from_str::<CliUpdateProgressLine>(trimmed) {
                    if !parsed.version.is_empty() {
                        last_version.clone_from(&parsed.version);
                    }
                    let err_text = parsed.error.unwrap_or_default();
                    let done = parsed.done || !err_text.is_empty();
                    if done {
                        saw_terminal = true;
                    }
                    st.notify_update_progress(pb::UpdateProgress {
                        phase: if parsed.phase.is_empty() {
                            if done {
                                "done".into()
                            } else {
                                "updating".into()
                            }
                        } else {
                            parsed.phase
                        },
                        percent: parsed.percent.min(100),
                        version: last_version.clone(),
                        detail: parsed.detail,
                        done,
                        error: err_text,
                    });
                }
            }
        }

        let status = child.wait().await;
        let stderr_text = stderr_task.await.unwrap_or_default();
        if !saw_terminal {
            match status {
                Ok(s) if s.success() => {
                    st.notify_update_progress(pb::UpdateProgress {
                        phase: "done".into(),
                        percent: 100,
                        version: last_version,
                        detail: "completed".into(),
                        done: true,
                        error: String::new(),
                    });
                }
                Ok(s) => {
                    let msg = if stderr_text.is_empty() {
                        format!("update command exited with status {s}")
                    } else {
                        stderr_text
                    };
                    st.notify_update_progress(pb::UpdateProgress {
                        phase: "failed".into(),
                        percent: 100,
                        version: last_version,
                        detail: "update failed".into(),
                        done: true,
                        error: msg,
                    });
                }
                Err(err) => {
                    st.notify_update_progress(pb::UpdateProgress {
                        phase: "failed".into(),
                        percent: 100,
                        version: last_version,
                        detail: "update failed".into(),
                        done: true,
                        error: err.to_string(),
                    });
                }
            }
        }
    });
}

pub(super) async fn apply_update(
    State(st): State<ServerState>,
    body: axum::body::Bytes,
) -> V2Res<pb::ApplyUpdateResponse> {
    let req = if body.is_empty() {
        pb::ApplyUpdateRequest::default()
    } else {
        serde_json::from_slice::<pb::ApplyUpdateRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
    };
    let bundles_mode = validate_bundles_mode(&req.bundles_mode)?;
    let Some(guard) = st.try_start_update() else {
        return Err(V2Error::failed_precondition(
            "an update or rollback is already in progress",
        ));
    };
    let exe = crate::install_layout::active_bin_hya()
        .map_err(|e| V2Error::internal(format!("resolve active hya executable: {e}")))?;
    let mut cmd = prepare_detached_update_cmd(&exe);
    if let Some(custom_db) = custom_db_arg_for_update(&st) {
        cmd.arg("--db").arg(custom_db);
    }
    cmd.args(["update", "--json-progress"]);
    let version = req.version.trim();
    if !version.is_empty() {
        cmd.arg("--version").arg(version);
    }
    if let Some(mode) = bundles_mode {
        cmd.arg("--bundles").arg(mode);
    }
    if req.force {
        cmd.arg("--force");
    }
    let child = cmd
        .spawn()
        .map_err(|e| V2Error::internal(format!("spawn detached updater {}: {e}", exe.display())))?;
    let target_version = if version.is_empty() {
        "latest".to_owned()
    } else {
        version.to_owned()
    };
    spawn_update_stream_task(
        st,
        child,
        guard,
        "checking",
        target_version.clone(),
        format!("starting update to {target_version}"),
    );
    Ok(Json(pb::ApplyUpdateResponse {
        started: true,
        target_version: target_version.clone(),
        message: format!("started update to {target_version}"),
    }))
}

pub(super) async fn rollback_update(
    State(st): State<ServerState>,
    body: axum::body::Bytes,
) -> V2Res<pb::RollbackUpdateResponse> {
    let req = if body.is_empty() {
        pb::RollbackUpdateRequest::default()
    } else {
        serde_json::from_slice::<pb::RollbackUpdateRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
    };
    let (rollback_available, previous_version) = detect_previous_release();
    if !rollback_available {
        return Err(V2Error::failed_precondition(
            "no previous release is available on disk to roll back to",
        ));
    }
    let Some(guard) = st.try_start_update() else {
        return Err(V2Error::failed_precondition(
            "an update or rollback is already in progress",
        ));
    };
    let exe = crate::install_layout::active_bin_hya()
        .map_err(|e| V2Error::internal(format!("resolve active hya executable: {e}")))?;
    let mut cmd = prepare_detached_update_cmd(&exe);
    if let Some(custom_db) = custom_db_arg_for_update(&st) {
        cmd.arg("--db").arg(custom_db);
    }
    cmd.args(["update", "--rollback", "--json-progress"]);
    if req.force {
        cmd.arg("--force");
    }
    let child = cmd.spawn().map_err(|e| {
        V2Error::internal(format!("spawn detached rollback {}: {e}", exe.display()))
    })?;
    let target_version = previous_version;
    spawn_update_stream_task(
        st,
        child,
        guard,
        "rolling_back",
        target_version.clone(),
        format!("rolling back to {target_version}"),
    );
    Ok(Json(pb::RollbackUpdateResponse {
        started: true,
        target_version: target_version.clone(),
        message: format!("started rollback to {target_version}"),
    }))
}
pub(super) async fn reload_session(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> V2Res<pb::ReloadSessionResponse> {
    let s = parse_session(&id)?;
    let req = if body.is_empty() {
        pb::ReloadSessionRequest::default()
    } else {
        serde_json::from_slice::<pb::ReloadSessionRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
    };
    st.require_session(s).await?;
    let latest_gen = st.server_generation();

    // Case 1: Session is currently pinned on a draining predecessor ($G_{old}$) while
    // this request arrived on the active successor ($G_{new}$).
    if let Some(peer) = st.draining_peers.peer_for_session(s) {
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
        if req.refresh_context {
            let _run = st.start_run(s).ok_or_else(V2Error::session_busy)?;
            let _ = st
                .engine
                .refresh_initial_context(s)
                .await
                .map_err(|e| map_session_err(&id, e))?;
        }
        st.bump_metadata_epoch();
        st.notify_session_generation_changed(
            s,
            pb::SessionGenerationChanged {
                runtime_generation: latest_gen,
                latest_generation: latest_gen,
                reload_pending: false,
            },
        );
        let info = projection_info(&st, s).await?;
        return Ok(Json(pb::ReloadSessionResponse {
            session: Some(info),
            previous_generation: latest_gen.saturating_sub(1),
            new_generation: latest_gen,
            handoff_required: false,
            target_url: String::new(),
        }));
    }

    // Case 2: Request hit draining predecessor ($G_{old}$) directly.
    if st.is_draining() {
        let tree = st.collect_session_tree(s).await;
        let any_busy = tree.iter().any(|&sid| st.is_busy(sid));
        if any_busy {
            if !req.force_cancel {
                return Err(V2Error::failed_precondition(
                    "session has an active turn; pass force_cancel=true or cancel it first",
                ));
            }
            for &sid in &tree {
                let _ = st.cancel_run(sid).await;
            }
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                st.runs.wait_sessions_idle(&tree),
            )
            .await;
        }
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
    }

    // Case 3: Steady-state Tier 1 generation rebind on current server.
    if st.is_busy(s) && !req.force_cancel {
        st.engine.mark_rebind_on_next_start(s);
        return Err(V2Error::failed_precondition(
            "session has an active turn; pass force_cancel=true or cancel it first",
        ));
    }
    if req.force_cancel {
        // Match Case 2: cancel the full session tree (root plus subagents) so
        // the generation rebind below does not fail on busy descendants.
        let tree = st.collect_session_tree(s).await;
        if tree.iter().any(|&sid| st.is_busy(sid)) {
            for &sid in &tree {
                let _ = st.cancel_run(sid).await;
            }
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                st.runs.wait_sessions_idle(&tree),
            )
            .await;
        }
    }
    let (prev_gen, new_gen) = match st.engine.rebind_session_generation(s) {
        Ok(pair) => pair,
        Err(crate::engine::SessionRebindError::Busy) => {
            return Err(V2Error::failed_precondition(
                "session tree has active work; pass force_cancel=true or wait for idle",
            ));
        }
        Err(crate::engine::SessionRebindError::NotFound) => {
            return Err(V2Error::session_not_found(&s.to_string()));
        }
        Err(crate::engine::SessionRebindError::Core(err)) => return Err(err.into()),
    };
    if req.refresh_context {
        let _run = st.start_run(s).ok_or_else(V2Error::session_busy)?;
        let _ = st
            .engine
            .refresh_initial_context(s)
            .await
            .map_err(|e| map_session_err(&id, e))?;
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
ep!(get_q get_config(st, _req: pb::GetConfigRequest) -> pb::GetConfigResponse {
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
ep!(json update_config(st, req: pb::UpdateConfigRequest) -> pb::GetConfigResponse {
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
    let snap = st.engine.provider_catalog_snapshot();
    pb::Bootstrap {
        location: Some(location_info(st, place.workdir())),
        config: Some(convert::to_struct(st.config.read().await.clone())),
        agents,
        models: catalog::model_rows(&snap),
        providers: catalog::provider_rows(st, &snap),
        commands,
        skills,
        tools: catalog::tool_rows(st),
        interactions,
        saved_rules,
        sessions_cursor: String::new(),
        context_files: context_files(st, place.workdir()),
    }
}
ep!(get_q bootstrap(st, req: pb::GetBootstrapRequest) -> pb::Bootstrap {
    let place = catalog_scope(&st, &req.directory).await?.with_trust(&st).await?;
    let (agents, cmds, rules) = tokio::try_join!(
        catalog::agent_rows(&st, &place),
        catalog::command_listing(&st, &place, None),
        catalog::saved_rule_rows(&st)
    )?;
    build_bootstrap(&st, &place, agents, cmds.0, catalog::skill_listing(&st, &place).0, Vec::new(), rules).await
});

type ScannedRow = (SessionInfo, Arc<Projection>);
fn pick_newest<'a>(it: impl IntoIterator<Item = &'a ScannedRow>) -> Option<&'a ScannedRow> {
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
async fn build_session_infos(
    st: &ServerState,
    rows: &[&ScannedRow],
    ctx: &mut SessionInfoContext,
) -> Result<Vec<pb::SessionInfo>, V2Error> {
    let epoch = st.metadata_epoch();
    let cached = st
        .session_cache
        .get_sessions_batch(epoch, rows, |s| st.is_busy(s));
    let mut missing = Vec::new();
    for (idx, hit) in cached.iter().enumerate() {
        if hit.is_none() {
            let (r, p) = rows[idx];
            missing.push((r.session, p.as_ref()));
        }
    }
    if missing.is_empty() {
        return attach_session_costs(st, rows, cached.into_iter().flatten().collect()).await;
    }
    ctx.prewarm_bindings(st, missing).await?;
    let mut out = Vec::with_capacity(rows.len());
    let mut to_cache = Vec::new();
    for ((r, p), hit) in rows.iter().zip(cached) {
        if let Some(info) = hit {
            out.push(info);
        } else {
            let info = proj_info(
                st,
                r.session,
                p,
                (r.started_millis, r.updated_millis),
                Some(ctx),
            )
            .await?;
            to_cache.push((
                r.session,
                Arc::downgrade(p),
                p.last_seq,
                r.started_millis,
                r.updated_millis,
                info.clone(),
            ));
            out.push(info);
        }
    }
    st.session_cache.put_sessions_batch(epoch, to_cache);
    attach_session_costs(st, rows, out).await
}

// Descendant usage can change without changing the ancestor projection or its
// metadata epoch. Do not store the tree total in the session metadata cache.
async fn attach_session_costs(
    st: &ServerState,
    rows: &[&ScannedRow],
    infos: Vec<pb::SessionInfo>,
) -> Result<Vec<pb::SessionInfo>, V2Error> {
    let mut pending = Vec::with_capacity(infos.len());
    for ((_, proj), info) in rows.iter().zip(infos) {
        pending.push(attach_session_cost(st, proj, info));
    }
    futures::stream::iter(pending)
        .buffered(12)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect()
}

fn enrich_session_generation(st: &ServerState, session: SessionId, info: &mut pb::SessionInfo) {
    let latest = st.server_generation();
    let eng = st.engine.session_generation_info(session);
    info.latest_generation = latest.max(eng.latest_generation);
    if let Some(peer) = st.draining_peers.peer_for_session(session) {
        info.runtime_generation = eng.runtime_generation.min(latest.saturating_sub(1));
        info.reload_pending = true;
        info.pinned_server_instance = peer.instance_id.clone();
        info.server_update_available = true;
    } else if st.is_draining() {
        info.runtime_generation = eng.runtime_generation;
        info.reload_pending = true;
        info.pinned_server_instance = st.instance_id.clone();
        info.server_update_available = true;
    } else {
        info.runtime_generation = eng.runtime_generation;
        info.reload_pending = eng.reload_pending || eng.runtime_generation < eng.latest_generation;
        info.pinned_server_instance = st.instance_id.clone();
        info.server_update_available = false;
    }
}

async fn attach_session_cost(
    st: &ServerState,
    proj: &Projection,
    mut info: pb::SessionInfo,
) -> Result<pb::SessionInfo, V2Error> {
    info.total_cost = convert::session_cost(st.engine.session_total_cost(proj).await?);
    if let Some(sid) = proj.session.id {
        enrich_session_generation(st, sid, &mut info);
    }
    Ok(info)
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
fn pick_project_default<'a>(
    scanned: &'a [ScannedRow],
    proj_id: ProjectId,
    interactions: &[pb::Interaction],
) -> Option<&'a ScannedRow> {
    let asks: HashSet<_> = interactions
        .iter()
        .filter(|a| !a.session.is_empty())
        .map(|a| a.session.as_str())
        .collect();
    let proj_rows: Vec<_> = scanned
        .iter()
        .filter(|(_, p)| p.session.project == Some(proj_id))
        .collect();
    let durable: Vec<_> = proj_rows
        .iter()
        .copied()
        .filter(|(_, p)| p.session.parent.is_none() && !p.session.ephemeral)
        .collect();
    let waiting = (!asks.is_empty()).then(|| {
        durable.iter().copied().filter(|(root, _)| {
            let (mut tree, mut chg) = (HashSet::from([root.session]), true);
            while chg {
                chg = false;
                for (r, p) in &proj_rows {
                    if let Some(par) = p.session.parent
                        && tree.contains(&par)
                        && tree.insert(r.session)
                    {
                        chg = true;
                    }
                }
            }
            tree.iter().any(|id| asks.contains(id.to_string().as_str()))
        })
    });
    waiting
        .and_then(pick_newest)
        .or_else(|| pick_newest(durable))
}

pub(super) async fn hydrate_tui(
    State(st): State<ServerState>,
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
        Some(d) => resolve_proj(st.store(), Path::new(d)).await?,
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
        let (p, c) = ensure_project_for_path(&st, d).await?;
        (Some(p), c)
    } else {
        (resolved_proj, false)
    };
    let dir_str = if req.remote {
        ""
    } else {
        canonical_dir.as_deref().unwrap_or("")
    };
    let place = catalog_scope(&st, dir_str).await?.with_trust(&st).await?;
    let ((skills, skill_diagnostics), loc) = (
        catalog::skill_listing(&st, &place),
        location_info(&st, place.workdir()),
    );
    let (agents, cmds, interactions, saved_rules, scanned, tui_ext, bundles, info_ctx) = tokio::join!(
        catalog::agent_rows(&st, &place),
        catalog::command_listing(&st, &place, None),
        extra::all_interactions(&st),
        catalog::saved_rule_rows(&st),
        scan_projections(&st, None),
        catalog::tui_extension_rows(&st, &place, &known),
        catalog::bundle_summaries(&st, place.workdir()),
        SessionInfoContext::load(&st),
    );
    let (
        agents,
        (commands, command_diagnostics),
        saved_rules,
        scanned,
        tui_extensions,
        mut info_ctx,
    ) = (agents?, cmds?, saved_rules?, scanned?, tui_ext?, info_ctx?);
    if let (Some(p), Some(w)) = (active_model.as_ref(), canonical_dir.as_deref())
        && let Ok(b) = place.bind(&st).await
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
    let active_rows: Vec<_> = scanned
        .iter()
        .filter(|(_, p)| !p.session.is_archived())
        .take(500)
        .collect();
    let mut sessions = build_session_infos(&st, &active_rows, &mut info_ctx).await?;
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
            let matching = scanned.iter().filter(|(_, p)| {
                p.session.parent.is_none()
                    && !p.session.is_archived()
                    && p.session.project == Some(pid)
            });
            if let Some((r, p)) = pick_newest(matching) {
                let info = proj_info(
                    &st,
                    r.session,
                    p,
                    (r.started_millis, r.updated_millis),
                    Some(&mut info_ctx),
                )
                .await?;
                let info = attach_session_cost(&st, p, info).await?;
                (init_id, init_info, init_proj) = (Some(r.session), Some(info), Some(p.clone()));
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
        if let Some((r, p)) = pick_project_default(&scanned, proj.id, &interactions) {
            let (info, proj_arc) = if p.session.is_archived() && req.unarchive_initial {
                st.engine.unarchive_session(r.session).await?;
                let fresh = st.proj(r.session).await?;
                let info = proj_info(
                    &st,
                    r.session,
                    &fresh,
                    (r.started_millis, r.updated_millis),
                    Some(&mut info_ctx),
                )
                .await?;
                (attach_session_cost(&st, &fresh, info).await?, fresh)
            } else {
                let i = match sessions
                    .iter()
                    .find(|s| s.id == r.session.to_string())
                    .cloned()
                {
                    Some(i) => i,
                    None => {
                        let info = proj_info(
                            &st,
                            r.session,
                            p,
                            (r.started_millis, r.updated_millis),
                            Some(&mut info_ctx),
                        )
                        .await?;
                        attach_session_cost(&st, p, info).await?
                    }
                };
                (i, p.clone())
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
                Some(extra::todo_list(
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

async fn load_project(st: &ServerState, id: ProjectId) -> Result<Project, V2Error> {
    st.store()
        .get_project(id)
        .await?
        .ok_or_else(|| V2Error::not_found(format!("project not found: {id}")))
}
async fn project_info(
    st: &ServerState,
    p: &Project,
    count: Option<u64>,
) -> Result<pb::ProjectInfo, V2Error> {
    let n = match count {
        Some(n) => n,
        None => st.store().project_session_count(p.id).await?,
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
    for s in st.store().list_projects().await? {
        infos.push(project_info(st, &s.project, Some(s.session_count)).await?);
    }
    Ok(infos)
}
async fn ensure_project_for_path(st: &ServerState, path: &str) -> Result<(Project, bool), V2Error> {
    let path = canonical_workdir(path)?;
    check_trust(st, &path)?;
    if let Some(p) = resolve_proj(st.store(), Path::new(&path)).await? {
        check_placement(st, &path, &p.roots)?;
        return Ok((p, false));
    }
    let (p, created) = st.store().ensure_project_for_path(&path).await?;
    check_placement(st, &path, &p.roots)?;
    if created {
        st.notify_projects_updated();
    }
    Ok((p, created))
}

ep!(get_q list_projects(st, req: pb::ListProjectsRequest) -> pb::ListProjectsResponse {
    let (projects, page) = paginate(all_project_infos(&st).await?, &req.page)?;
    pb::ListProjectsResponse { projects, page: Some(page) }
});
ep!(get_q current_project(st, req: pb::GetCurrentProjectRequest) -> pb::ProjectInfo {
    let dir = scope_directory(&req.directory)?;
    let p = resolve_proj(st.store(), &dir).await?.ok_or_else(|| V2Error::not_found(format!("no project contains {}", dir.display())))?;
    project_info(&st, &p, None).await?
});
ep!(get_q resolve_project(st, req: pb::ResolveProjectRequest) -> pb::ResolveProjectResponse {
    let path = canonical_workdir(req.path.trim())?;
    let project = match resolve_proj(st.store(), Path::new(&path)).await? { Some(p) => Some(project_info(&st, &p, None).await?), None => None };
    pb::ResolveProjectResponse { project }
});
ep!(json ensure_project(st, req: pb::EnsureProjectForPathRequest) -> pb::EnsureProjectForPathResponse {
    let (p, created) = ensure_project_for_path(&st, &req.path).await?;
    pb::EnsureProjectForPathResponse { project: Some(project_info(&st, &p, None).await?), created }
});
ep!(json create_project(st, req: pb::CreateProjectRequest) -> pb::ProjectInfo {
    let p = st.store().create_project(&req.name, &req.roots).await?;
    st.notify_projects_updated();
    project_info(&st, &p, Some(0)).await?
});
ep!(path get_project(st, id) -> pb::ProjectInfo {
    project_info(&st, &load_project(&st, parse_project(&id)?).await?, None).await?
});
ep!(path_json update_project(st, id, req: pb::UpdateProjectRequest) -> pb::ProjectInfo {
    let id = parse_project(&id)?;
    let roots = (!req.roots.is_empty()).then_some(req.roots.as_slice());
    let prev = match roots { Some(_) => Some(load_project(&st, id).await?.roots), None => None };
    let p = st.store().update_project(id, req.name.as_deref(), roots).await?;
    st.bump_metadata_epoch();
    if req.name.is_some() || roots.is_some() { st.notify_projects_updated(); }
    if prev.is_some_and(|old| old != p.roots) { st.engine.invalidate_catalog_scope(id); }
    project_info(&st, &p, None).await?
});
ep!(path delete_project(st, id) -> pb::DeleteProjectResponse {
    let id = parse_project(&id)?;
    if !st.store().delete_project(id).await? { return Err(V2Error::not_found(format!("project not found: {id}"))); }
    st.bump_metadata_epoch();
    st.notify_projects_updated();
    st.engine.invalidate_catalog_scope(id);
    pb::DeleteProjectResponse {}
});
ep!(path list_project_directories(st, id) -> pb::ListProjectDirectoriesResponse {
    pb::ListProjectDirectoriesResponse { directories: load_project(&st, parse_project(&id)?).await?.roots }
});
ep!(path init_project_git(st, id) -> pb::InitProjectGitResponse {
    let p = load_project(&st, parse_project(&id)?).await?;
    let w = p.roots.first().map(PathBuf::from).ok_or_else(|| V2Error::internal("project has no roots"))?;
    let initialized = tokio::task::spawn_blocking(move || -> Result<bool, V2Error> {
        if git_is_repo(&w) { return Ok(false); }
        git_run(&w, &["init"]).map(|_| true)
    }).await.map_err(|e| V2Error::internal(e.to_string()))??;
    pb::InitProjectGitResponse { initialized }
});

/// Host-side git with hooks, optional index writes, and remote transfers disabled.
fn git_cmd(w: &Path) -> Command {
    let mut c = Command::new("git");
    c.args([
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.hooksPath=/dev/null",
        // Inline submodule diffs omit --no-ext-diff and --no-textconv.
        "-c",
        "diff.submodule=short",
        // Git diff can refresh the index even with optional locks disabled.
        "-c",
        "diff.autoRefreshIndex=false",
        "-C",
    ])
    .arg(w)
    .env("GIT_OPTIONAL_LOCKS", "0")
    .env("GIT_NO_LAZY_FETCH", "1")
    // Older Git needs a nonempty entry that cannot name a remote alias.
    .env("GIT_ALLOW_PROTOCOL", "!");
    c
}
fn git_run(w: &Path, args: &[&str]) -> Result<String, V2Error> {
    let out = git_cmd(w)
        .args(args)
        .output()
        .map_err(|e| V2Error::internal(format!("git spawn failed: {e}")))?;
    if !out.status.success() {
        let d = String::from_utf8_lossy(&out.stderr);
        let d = d.trim();
        return Err(V2Error::internal(if d.is_empty() {
            format!("git {args:?} failed")
        } else {
            format!("git {args:?} failed: {d}")
        }));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
fn git_is_repo(w: &Path) -> bool {
    w.exists()
        && git_run(w, &["rev-parse", "--is-inside-work-tree"])
            .ok()
            .is_some_and(|s| s.trim() == "true")
}
fn git_status_items(w: &Path, paths: &[String]) -> Result<Vec<(String, String)>, V2Error> {
    let mut args = vec![
        "status",
        "--porcelain=v1",
        "-uall",
        "--no-renames",
        "-z",
        "--",
    ];
    args.extend(paths.iter().map(String::as_str));
    let mut items: Vec<_> = git_run(w, &args)?
        .split('\0')
        .filter(|l| l.len() >= 4)
        .map(|l| (l[3..].to_owned(), l[..2].to_owned()))
        .collect();
    items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    Ok(items)
}

pub(super) async fn get_vcs_status(
    State(st): State<ServerState>,
    Query(q): Query<QMap>,
) -> V2Res<pb::VcsStatus> {
    let req: pb::GetVcsStatusRequest = query_request(&[], &q)?;
    let w = scope_directory(&req.directory)?;
    check_trust(&st, &w.to_string_lossy())?;
    let snap = tokio::task::spawn_blocking(move || -> Result<pb::VcsStatus, V2Error> {
        let branch = git_run(&w, &["branch", "--show-current"])
            .ok()
            .map(|s| s.trim().to_owned())
            .unwrap_or_default();
        let head = git_run(&w, &["rev-parse", "HEAD"])
            .ok()
            .map(|s| s.trim().to_owned())
            .unwrap_or_default();
        let items = if git_is_repo(&w) {
            git_status_items(&w, &[".".into()])?
        } else {
            Vec::new()
        };
        let files: Vec<_> = items
            .into_iter()
            .map(|(path, code)| {
                let status = (if code.contains('D') {
                    pb::VcsFileStatus::Deleted
                } else if code.contains('A') || code == "??" {
                    pb::VcsFileStatus::Added
                } else {
                    pb::VcsFileStatus::Modified
                }) as i32;
                pb::VcsFileChange { path, status }
            })
            .collect();
        Ok(pb::VcsStatus {
            branch,
            head,
            dirty: files.len() as u32,
            files,
            ..Default::default()
        })
    })
    .await
    .map_err(|e| V2Error::internal(format!("read VCS status: {e}")))??;
    Ok(Json(snap))
}

pub(super) async fn get_vcs_diff(
    State(st): State<ServerState>,
    Query(q): Query<Vec<(String, String)>>,
) -> V2Res<pb::GetVcsDiffResponse> {
    let req: pb::GetVcsDiffRequest =
        query_request_pairs(&[], q.iter().map(|(k, v)| (k, v)), &["paths"])?;
    let w = scope_directory(&req.directory)?;
    check_trust(&st, &w.to_string_lossy())?;
    let mut paths = Vec::new();
    for p in req.paths.iter().map(|s| s.trim()).filter(|s| !s.is_empty()) {
        if Path::new(p).components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        }) {
            return Err(V2Error::invalid_argument(format!(
                "diff path must be relative to the repository: {p}"
            )));
        }
        paths.push(p.to_owned());
    }
    let diff = tokio::task::spawn_blocking(move || -> Result<String, V2Error> {
        Ok(if !git_is_repo(&w) {
            String::new()
        } else {
            let dot = [".".to_owned()];
            let specs = if paths.is_empty() { &dot[..] } else { &paths };
            let mut chunks = Vec::new();
            if git_run(&w, &["rev-parse", "--verify", "HEAD"]).is_ok() {
                let mut args = vec!["diff", "--no-ext-diff", "--no-textconv", "HEAD", "--"];
                args.extend(specs.iter().map(String::as_str));
                let t = git_run(&w, &args)?;
                if !t.is_empty() {
                    chunks.push(t);
                }
            }
            for (file, code) in git_status_items(&w, specs)? {
                // Lossy decoding mangles a non-UTF-8 name; such a file cannot be named here.
                if code != "??" || w.join(&file).symlink_metadata().is_err() {
                    continue;
                }
                let out = git_cmd(&w)
                    .args([
                        "diff",
                        "--no-index",
                        "--no-ext-diff",
                        "--no-textconv",
                        "--",
                        "/dev/null",
                    ])
                    .arg(w.join(&file))
                    .output()
                    .map_err(|e| V2Error::internal(e.to_string()))?;
                if !matches!(out.status.code(), Some(0 | 1)) {
                    return Err(V2Error::internal("git diff --no-index failed"));
                }
                chunks.push(String::from_utf8_lossy(&out.stdout).into_owned());
            }
            chunks.join("\n")
        })
    })
    .await
    .map_err(|e| V2Error::internal(format!("read VCS diff: {e}")))??;
    Ok(Json(pb::GetVcsDiffResponse { diff }))
}

pub(super) async fn apply_patch(
    State(st): State<ServerState>,
    Json(req): Json<pb::ApplyPatchRequest>,
) -> V2Res<pb::ApplyPatchResponse> {
    let w = scope_directory(&req.directory)?;
    check_trust(&st, &w.to_string_lossy())?;
    let ok = tokio::task::spawn_blocking(move || -> Result<bool, V2Error> {
        if !git_is_repo(&w) {
            return Err(V2Error::invalid_argument(
                "patch cannot be applied: the directory is not a git repository",
            ));
        }
        Ok((|| -> std::io::Result<bool> {
            let mut child = git_cmd(&w)
                .args(["apply", "--whitespace=nowarn"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(req.patch.as_bytes())?;
            }
            Ok(child.wait_with_output()?.status.success())
        })()
        .unwrap_or(false))
    })
    .await
    .map_err(|e| V2Error::internal(format!("apply patch: {e}")))??;
    if ok {
        Ok(Json(pb::ApplyPatchResponse {
            applied: true,
            summary: String::new(),
        }))
    } else {
        Err(V2Error::new(
            Code::Conflict,
            "patch cannot be applied to the current working tree",
        ))
    }
}

fn canonical_workdir(path: &str) -> Result<String, V2Error> {
    let p = normalize_project_path(path)?;
    canonical_project_path(Path::new(&p))
        .map_err(|e| V2Error::invalid_argument(format!("resolve {p}: {e}")))?
        .into_os_string()
        .into_string()
        .map_err(|_| V2Error::invalid_argument("workdir must be UTF-8"))
}
fn check_placement(st: &ServerState, workdir: &str, roots: &[String]) -> Result<(), V2Error> {
    check_trust(st, workdir)?;
    for r in roots.iter().filter(|r| r.as_str() != workdir) {
        check_trust(st, r)?;
    }
    Ok(())
}
fn check_trust(st: &ServerState, path: &str) -> Result<(), V2Error> {
    if let Some(c) = &st.permissions_control
        && c.get_project_trust(Path::new(path))
            .map_err(V2Error::internal)?
            .trust
            == Some(ProjectTrust::None)
    {
        return Err(V2Error::new(
            Code::ProjectUntrusted,
            "project trust is set to none; run `hya trust <path> limited|all` to allow opening",
        ));
    }
    Ok(())
}
fn project_trust_view(
    st: &ServerState,
    path: &str,
) -> Result<Option<pb::GetProjectTrustResponse>, V2Error> {
    let Some(c) = &st.permissions_control else {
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
ep!(get_q get_project_trust(st, req: pb::GetProjectTrustRequest) -> pb::GetProjectTrustResponse {
    project_trust_view(&st, &req.path)?.ok_or_else(|| V2Error::unavailable("permissions control is unavailable"))?
});
ep!(json set_project_trust(st, req: pb::SetProjectTrustRequest) -> pb::SetProjectTrustResponse {
    let p = normalize_project_path(&req.path)?;
    let trust = ProjectTrust::parse(&req.trust).ok_or_else(|| V2Error::invalid_argument("trust must be none, limited, or all"))?;
    let ctrl = st.permissions_control.as_deref().ok_or_else(|| V2Error::unavailable("permissions control is unavailable"))?;
    let canon = ctrl.set_project_trust(Path::new(&p), trust).await.map_err(V2Error::internal)?;
    st.notify_catalog_updated();
    pb::SetProjectTrustResponse { canonical_path: canon.to_string_lossy().into_owned(), trust: trust.as_str().into() }
});

// --- Sessions ---

pub(crate) const ACP_SESSION_DEFAULTS_PATH: &str = "/internal/acp/session-defaults";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AcpSessionDefaultsRequest {
    pub workdir: String,
    pub model: String,
    pub temp_chat: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AcpSessionDefaultsResponse {
    pub permission_mode: String,
    pub model: Option<pb::ModelRef>,
    pub modes: Vec<pb::PermissionModeSummary>,
}

pub(super) async fn acp_session_defaults(
    State(st): State<ServerState>,
    headers: HeaderMap,
    request: axum::extract::Request,
) -> V2Res<AcpSessionDefaultsResponse> {
    extra::require_local_owner(request.extensions(), &headers)?;
    let Json(req) =
        <Json<AcpSessionDefaultsRequest> as axum::extract::FromRequest<_>>::from_request(
            request, &st,
        )
        .await
        .map_err(|_| V2Error::invalid_argument("invalid ACP session defaults request"))?;
    let workdir = canonical_workdir(&req.workdir)?;
    check_trust(&st, &workdir)?;
    let project = resolve_proj(st.store(), Path::new(&workdir)).await?;
    let scope = if project.is_none() && !req.temp_chat {
        // Preview the project that regular session creation would ensure, without inserting it.
        let id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, workdir.as_bytes());
        CatalogScope::Project {
            id: ProjectId::from_uuid(id),
            roots: vec![workdir.clone().into()],
        }
    } else {
        checked_scope(&st, &workdir, project)?
    };
    let workdir = Path::new(&workdir);
    let binding = st.engine.bind_scope_runtime(&scope, workdir).await?;
    let model = (!req.model.trim().is_empty()).then(|| ModelRef::new(req.model.trim()));
    let (_, model) = catalog::resolve_agent_model(&st, &binding, None, model)?;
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
        model: catalog::model_ref(&model.to_string()),
        modes: modes
            .into_iter()
            .map(catalog::permission_mode_summary)
            .collect(),
    }))
}

pub(super) async fn create_session(
    State(st): State<ServerState>,
    Json(req): Json<pb::CreateSessionRequest>,
) -> V2Res<pb::CreateSessionResponse> {
    SessionEngine::validate_session_instructions(req.instructions.as_deref())?;
    let (session_id, parent, workdir, scope, kind) = placement(&st, &req).await?;
    let requested = Some(req.agent.trim()).filter(|a| !a.is_empty());
    let explicit = Some(req.model.trim())
        .filter(|m| !m.is_empty())
        .map(ModelRef::new);
    let (agent, model) = catalog::resolve_new_session_agent_model(
        &st,
        &scope,
        Path::new(&workdir),
        requested,
        explicit,
    )
    .await?;
    let (temp_chat, ephemeral) = (
        req.temp_chat && parent.is_none(),
        req.title.is_empty() && req.ephemeral && parent.is_none(),
    );
    let session = st
        .engine
        .create_with_instructions(
            Some(session_id),
            CreateSession {
                parent,
                agent,
                model,
                workdir,
                project: scope.project_id(),
                kind,
                additional_roots: req.additional_roots,
            },
            temp_chat.then(|| serde_json::json!({ TEMP_CHAT: true })),
            ephemeral,
            None,
            req.instructions,
        )
        .await?;
    if temp_chat || ephemeral {
        st.watchers.schedule(session, Wait::Unclaimed);
    }
    if !req.title.is_empty() {
        st.engine.set_title(session, req.title).await?;
    }
    if parent.is_none() && scope.project_id().is_some() {
        st.notify_projects_updated();
    }
    Ok(Json(pb::CreateSessionResponse {
        session: Some(projection_info(&st, session).await?),
    }))
}

async fn placement(
    st: &ServerState,
    req: &pb::CreateSessionRequest,
) -> Result<
    (
        SessionId,
        Option<SessionId>,
        String,
        CatalogScope,
        SessionKind,
    ),
    V2Error,
> {
    let session = SessionId::new();
    let kind = pb::SessionKind::try_from(req.kind)
        .map_err(|_| V2Error::invalid_argument(format!("unknown session kind: {}", req.kind)))?;
    let workdir = req
        .workdir
        .as_deref()
        .map(str::trim)
        .filter(|w| !w.is_empty());
    let project_id = req.project_id.trim();
    if !req.parent.trim().is_empty() {
        let parent = parse_session(req.parent.trim())?;
        if !project_id.is_empty() || kind != pb::SessionKind::Unspecified {
            return Err(V2Error::invalid_argument(
                "a child session joins its parent's project: leave projectId and kind unset",
            ));
        }
        let p = st.proj_core(parent).await?;
        let raw = workdir
            .or(p.session.workdir.as_deref())
            .ok_or_else(|| V2Error::session_not_found(&parent.to_string()))?;
        let w = canonical_workdir(raw)?;
        let proj = match p.session.project {
            Some(id) => st.store().get_project(id).await?,
            None => None,
        };
        return Ok((
            session,
            Some(parent),
            w.clone(),
            checked_scope(st, &w, proj)?,
            p.session.kind,
        ));
    }
    if kind == pb::SessionKind::Temporary {
        if !project_id.is_empty() || workdir.is_some() {
            return Err(V2Error::invalid_argument(
                "a temporary session has no project and no workdir: the server creates its scratch directory",
            ));
        }
        st.engine.validate_additional_roots(&req.additional_roots)?;
        let w = create_scratch_dir(st, session)?;
        return Ok((
            session,
            None,
            w.clone(),
            CatalogScope::Directory(w.into()),
            SessionKind::Temporary,
        ));
    }
    if !project_id.is_empty() {
        let proj = load_project(st, parse_project(project_id)?).await?;
        let raw = workdir
            .or_else(|| proj.roots.first().map(String::as_str))
            .ok_or_else(|| V2Error::internal("project has no roots"))?;
        let w = canonical_workdir(raw)?;
        if !proj.roots.iter().any(|r| {
            canonical_project_path(Path::new(r)).is_ok_and(|c| Path::new(&w).starts_with(c))
        }) {
            return Err(V2Error::invalid_argument(format!(
                "workdir {w} is outside the roots of project {}",
                proj.id
            )));
        }
        return Ok((
            session,
            None,
            w.clone(),
            checked_scope(st, &w, Some(proj))?,
            SessionKind::Project,
        ));
    }
    let Some(workdir) = workdir else {
        return Err(V2Error::invalid_argument(
            "a session needs a projectId, a workdir, or kind SESSION_KIND_TEMPORARY",
        ));
    };
    let w = canonical_workdir(workdir)?;
    if req.temp_chat {
        check_trust(st, &w)?;
        let proj = resolve_proj(st.store(), Path::new(&w)).await?;
        let kind = if proj.is_some() {
            SessionKind::Project
        } else {
            SessionKind::Temporary
        };
        return Ok((session, None, w.clone(), checked_scope(st, &w, proj)?, kind));
    }
    // Reject bad roots before implicit Project registration writes durable state.
    st.engine.validate_additional_roots(&req.additional_roots)?;
    let (proj, _) = ensure_project_for_path(st, &w).await?;
    let scope = CatalogScope::Project {
        id: proj.id,
        roots: proj.roots.into_iter().map(Into::into).collect(),
    };
    Ok((session, None, w, scope, SessionKind::Project))
}

fn checked_scope(
    st: &ServerState,
    workdir: &str,
    project: Option<Project>,
) -> Result<CatalogScope, V2Error> {
    check_placement(st, workdir, project.as_ref().map_or(&[], |p| &p.roots))?;
    Ok(match project {
        Some(p) => CatalogScope::Project {
            id: p.id,
            roots: p.roots.into_iter().map(Into::into).collect(),
        },
        None => CatalogScope::Directory(workdir.into()),
    })
}
fn create_scratch_dir(st: &ServerState, session: SessionId) -> Result<String, V2Error> {
    let root = st.scratch_root.as_ref().ok_or_else(|| {
        V2Error::unavailable(
            "temporary sessions need XDG_CACHE_HOME or HOME for their scratch directory",
        )
    })?;
    let dir = root.join(session.to_string());
    let s = dir.to_str().ok_or_else(|| {
        V2Error::internal(format!(
            "scratch directory {} is not valid UTF-8",
            dir.display()
        ))
    })?;
    let workdir = canonical_workdir(s)?;
    check_trust(st, &workdir)?;
    let mut b = std::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        b.mode(0o700);
    }
    b.create(&dir).map_err(|e| {
        V2Error::internal(format!("create scratch directory {}: {e}", dir.display()))
    })?;
    Ok(workdir)
}

const MAX_CACHED_SESSIONS: usize = 512;
const MAX_CACHED_ROOT_META: usize = 256;

type MetadataEpoch = (u64, u64);

#[derive(Default)]
struct EffortPrefs {
    agent: BTreeMap<String, ReasoningEffort>,
    model: BTreeMap<(String, String), ReasoningEffort>,
}

#[derive(Clone)]
struct CachedRootMeta {
    epoch: MetadataEpoch,
    outdated: bool,
    binding: TurnBinding,
    perm_mode: Option<String>,
}

struct CachedSessionInfo {
    epoch: MetadataEpoch,
    proj: Weak<Projection>,
    last_seq: u64,
    started_millis: i64,
    updated_millis: i64,
    info: pb::SessionInfo,
}

#[derive(Default)]
struct SessionMetadataCacheInner {
    effort_prefs: Option<(MetadataEpoch, Arc<EffortPrefs>)>,
    root_meta: LinkedHashMap<(SessionId, Option<ProjectId>, String), CachedRootMeta>,
    sessions: LinkedHashMap<SessionId, CachedSessionInfo>,
}

#[derive(Clone, Default)]
pub(crate) struct SessionMetadataCache {
    inner: Arc<Mutex<SessionMetadataCacheInner>>,
}

impl SessionMetadataCache {
    pub(crate) fn forget_sessions(&self, sessions: &[SessionId]) {
        if sessions.is_empty() {
            return;
        }
        let mut g = lock(&self.inner);
        for s in sessions {
            g.sessions.remove(s);
        }
        g.root_meta
            .retain(|(root, _, _), _| !sessions.contains(root));
    }

    fn get_effort_prefs(&self, epoch: MetadataEpoch) -> Option<Arc<EffortPrefs>> {
        let g = lock(&self.inner);
        g.effort_prefs
            .as_ref()
            .filter(|(e, _)| *e == epoch)
            .map(|(_, p)| Arc::clone(p))
    }

    fn put_effort_prefs(&self, epoch: MetadataEpoch, prefs: Arc<EffortPrefs>) {
        let mut g = lock(&self.inner);
        g.effort_prefs = Some((epoch, prefs));
    }

    fn get_root_meta(
        &self,
        epoch: MetadataEpoch,
        key: &(SessionId, Option<ProjectId>, String),
    ) -> Option<CachedRootMeta> {
        let mut g = lock(&self.inner);
        let entry = g.root_meta.to_back(key)?;
        (entry.epoch == epoch).then(|| entry.clone())
    }

    fn put_root_meta(&self, key: (SessionId, Option<ProjectId>, String), meta: CachedRootMeta) {
        let mut g = lock(&self.inner);
        g.root_meta.insert(key, meta);
        while g.root_meta.len() > MAX_CACHED_ROOT_META {
            g.root_meta.pop_front();
        }
    }

    fn set_root_perm_mode(
        &self,
        epoch: MetadataEpoch,
        key: &(SessionId, Option<ProjectId>, String),
        mode: String,
    ) {
        let mut g = lock(&self.inner);
        if let Some(entry) = g.root_meta.get_mut(key)
            && entry.epoch == epoch
        {
            entry.perm_mode = Some(mode);
        }
    }

    fn get_session(
        &self,
        epoch: MetadataEpoch,
        session: SessionId,
        proj: &Arc<Projection>,
        (started, updated): (i64, i64),
        busy: bool,
    ) -> Option<pb::SessionInfo> {
        let mut g = lock(&self.inner);
        let entry = g.sessions.to_back(&session)?;
        if entry.epoch == epoch
            && entry.last_seq == proj.last_seq
            && entry.started_millis == started
            && entry.updated_millis == updated
            && Weak::ptr_eq(&entry.proj, &Arc::downgrade(proj))
        {
            let mut info = entry.info.clone();
            info.busy = busy;
            Some(info)
        } else {
            None
        }
    }

    fn get_sessions_batch(
        &self,
        epoch: MetadataEpoch,
        rows: &[&ScannedRow],
        is_busy: impl Fn(SessionId) -> bool,
    ) -> Vec<Option<pb::SessionInfo>> {
        let mut g = lock(&self.inner);
        rows.iter()
            .map(|(r, p)| {
                let entry = g.sessions.to_back(&r.session)?;
                if entry.epoch == epoch
                    && entry.last_seq == p.last_seq
                    && entry.started_millis == r.started_millis
                    && entry.updated_millis == r.updated_millis
                    && Weak::ptr_eq(&entry.proj, &Arc::downgrade(p))
                {
                    let mut info = entry.info.clone();
                    info.busy = is_busy(r.session);
                    Some(info)
                } else {
                    None
                }
            })
            .collect()
    }

    fn put_session(
        &self,
        epoch: MetadataEpoch,
        session: SessionId,
        proj: &Arc<Projection>,
        (started_millis, updated_millis): (i64, i64),
        info: pb::SessionInfo,
    ) {
        let mut g = lock(&self.inner);
        g.sessions.insert(
            session,
            CachedSessionInfo {
                epoch,
                proj: Arc::downgrade(proj),
                last_seq: proj.last_seq,
                started_millis,
                updated_millis,
                info,
            },
        );
        while g.sessions.len() > MAX_CACHED_SESSIONS {
            g.sessions.pop_front();
        }
    }

    fn put_sessions_batch(
        &self,
        epoch: MetadataEpoch,
        entries: Vec<(SessionId, Weak<Projection>, u64, i64, i64, pb::SessionInfo)>,
    ) {
        if entries.is_empty() {
            return;
        }
        let mut g = lock(&self.inner);
        for (session, proj, last_seq, started_millis, updated_millis, info) in entries {
            g.sessions.insert(
                session,
                CachedSessionInfo {
                    epoch,
                    proj,
                    last_seq,
                    started_millis,
                    updated_millis,
                    info,
                },
            );
        }
        while g.sessions.len() > MAX_CACHED_SESSIONS {
            g.sessions.pop_front();
        }
    }
}

async fn load_effort_prefs(
    st: &ServerState,
    epoch: MetadataEpoch,
) -> Result<Arc<EffortPrefs>, V2Error> {
    if let Some(prefs) = st.session_cache.get_effort_prefs(epoch) {
        return Ok(prefs);
    }
    let (a, m) = tokio::join!(
        st.store().list_agent_effort_preferences(),
        st.store().list_model_effort_preferences()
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
    st.session_cache.put_effort_prefs(epoch, Arc::clone(&prefs));
    Ok(prefs)
}

#[derive(Default)]
struct SessionInfoContext {
    epoch: MetadataEpoch,
    bindings: HashMap<(Option<ProjectId>, String), TurnBinding>,
    root_bindings: HashMap<(SessionId, Option<ProjectId>, String), TurnBinding>,
    outdated_by_root: HashMap<SessionId, bool>,
    root_perm_mode: HashMap<SessionId, String>,
    prefs: Option<Arc<EffortPrefs>>,
}
impl SessionInfoContext {
    async fn load(st: &ServerState) -> Result<Self, V2Error> {
        let epoch = st.metadata_epoch();
        let prefs = load_effort_prefs(st, epoch).await?;
        Ok(Self {
            epoch,
            bindings: HashMap::new(),
            root_bindings: HashMap::new(),
            outdated_by_root: HashMap::new(),
            root_perm_mode: HashMap::new(),
            prefs: Some(prefs),
        })
    }
    fn insert_binding(&mut self, p: Option<ProjectId>, w: String, b: TurnBinding) {
        self.bindings.insert((p, w), b);
    }
    async fn prewarm_bindings<'a>(
        &mut self,
        st: &ServerState,
        sessions: impl IntoIterator<Item = (SessionId, &'a Projection)>,
    ) -> Result<(), V2Error> {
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
            if let Some(root) = st.frames.fast_root(st, s) {
                let rk = (root, p.session.project, w);
                if let Some(cached) = st.session_cache.get_root_meta(self.epoch, &rk) {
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
            } else if !st.is_busy(s) {
                let ik = (p.session.project, w);
                if seen_idle.insert(ik.clone()) {
                    pending_idle.push((ik, s, p));
                }
            }
        }
        if !pending_root.is_empty() {
            for r in
                futures::future::join_all(pending_root.into_iter().map(|(rk, s, p)| async move {
                    let outdated = st.engine.session_bundles_outdated(s, p).await?;
                    let binding = st
                        .engine
                        .bind_session_metadata(s, p, Path::new(&rk.2))
                        .await?;
                    Ok::<_, V2Error>((rk, outdated, binding))
                }))
                .await
            {
                let (rk, outdated, binding) = r?;
                st.session_cache.put_root_meta(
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
                    if st.engine.session_bundles_outdated(s, p).await? {
                        return Ok::<_, V2Error>(None);
                    }
                    Ok(Some((
                        k.clone(),
                        st.engine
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
}

async fn projection_info(st: &ServerState, session: SessionId) -> Result<pb::SessionInfo, V2Error> {
    let epoch = st.metadata_epoch();
    let times = st
        .store()
        .session_info(session)
        .await?
        .map_or((0, 0), |r| (r.started_millis, r.updated_millis));
    let proj = st.proj(session).await?;
    let busy = st.is_busy(session);
    if let Some(info) = st
        .session_cache
        .get_session(epoch, session, &proj, times, busy)
    {
        return attach_session_cost(st, &proj, info).await;
    }
    let mut ctx = SessionInfoContext::load(st).await?;
    let info = proj_info(st, session, &proj, times, Some(&mut ctx)).await?;
    st.session_cache
        .put_session(epoch, session, &proj, times, info.clone());
    attach_session_cost(st, &proj, info).await
}
async fn proj_info(
    st: &ServerState,
    session: SessionId,
    proj: &Projection,
    (started, updated): (i64, i64),
    mut ctx: Option<&mut SessionInfoContext>,
) -> Result<pb::SessionInfo, V2Error> {
    let epoch = ctx
        .as_deref()
        .map_or_else(|| st.metadata_epoch(), |c| c.epoch);
    let root = st.frames.fast_root(st, session);
    let w = proj.session.workdir.as_deref().unwrap_or(".");
    let root_key = root.map(|r| (r, proj.session.project, w.to_owned()));
    let cached_root = root_key
        .as_ref()
        .and_then(|rk| st.session_cache.get_root_meta(epoch, rk));
    let outdated = if let (Some(r), Some(c)) = (root, ctx.as_deref())
        && let Some(&cached) = c.outdated_by_root.get(&r)
    {
        cached
    } else if let Some(cached) = &cached_root {
        if let (Some(r), Some(c)) = (root, ctx.as_deref_mut()) {
            c.outdated_by_root.insert(r, cached.outdated);
        }
        cached.outdated
    } else {
        let v = st.engine.session_bundles_outdated(session, proj).await?;
        if let (Some(r), Some(c)) = (root, ctx.as_deref_mut()) {
            c.outdated_by_root.insert(r, v);
        }
        v
    };
    let (mut info, busy) = (
        convert::session_info(proj, started, updated),
        st.is_busy(session),
    );
    let mut perm_binding = None;
    if let Some(model) = proj.session.model.as_ref() {
        let agent = proj.session.agent.as_ref().map(|a| a.as_str());
        let idle_key = (!outdated
            && !busy
            && proj.session.parent.is_none()
            && proj.session.agent_model_overrides.is_empty())
        .then(|| (proj.session.project, w.to_owned()));
        let binding = if let (Some(rk), Some(c)) = (root_key.as_ref(), ctx.as_deref())
            && let Some(b) = c.root_bindings.get(rk)
        {
            b.clone()
        } else if let Some(cached) = &cached_root {
            if let (Some(rk), Some(c)) = (root_key.as_ref(), ctx.as_deref_mut()) {
                c.root_bindings.insert(rk.clone(), cached.binding.clone());
            }
            cached.binding.clone()
        } else if let (Some(k), Some(c)) = (idle_key.as_ref(), ctx.as_deref())
            && let Some(b) = c.bindings.get(k)
        {
            b.clone()
        } else {
            let b = st
                .engine
                .bind_session_metadata(session, proj, Path::new(w))
                .await?;
            if let Some(rk) = &root_key {
                st.session_cache.put_root_meta(
                    rk.clone(),
                    CachedRootMeta {
                        epoch,
                        outdated,
                        binding: b.clone(),
                        perm_mode: ctx
                            .as_deref()
                            .and_then(|c| c.root_perm_mode.get(&rk.0).cloned()),
                    },
                );
            }
            if let Some(c) = ctx.as_deref_mut() {
                if let Some(rk) = root_key.clone() {
                    c.root_bindings.insert(rk, b.clone());
                }
                if let Some(k) = idle_key {
                    c.bindings.insert(k, b.clone());
                }
            }
            b
        };
        let res = match ctx.as_deref().and_then(|c| c.prefs.as_deref()) {
            Some(p) => st.engine.effective_effort_with_preferences(
                model,
                agent,
                None,
                Some(&binding),
                &p.agent,
                &p.model,
            ),
            None => {
                let p = load_effort_prefs(st, epoch).await?;
                st.engine.effective_effort_with_preferences(
                    model,
                    agent,
                    None,
                    Some(&binding),
                    &p.agent,
                    &p.model,
                )
            }
        };
        perm_binding = Some(binding);
        info.effective_effort = res
            .effort
            .map(|e| e.as_str().to_owned())
            .unwrap_or_default();
        use {EffortSource as E, pb::EffortSource as P};
        info.effort_source = enum_i32!(res.source; E::Suffix => P::Suffix, E::Agent => P::Agent, E::Preference => P::Preference, E::ModelDefault => P::ModelDefault, E::GlobalDefault => P::GlobalDefault, E::None => P::None);
    }
    (info.busy, info.bundles_outdated) = (busy, outdated);
    info.permission_mode = if proj.session.parent.is_none()
        && let Some(m) = proj.session.permission_mode.as_deref()
    {
        let m = crate::engine::permission_mode::SessionPermissionMode::from_recorded(m).as_wire();
        if let Some(c) = ctx {
            c.root_perm_mode.insert(session, m.clone());
        }
        if let Some(rk) = &root_key {
            st.session_cache.set_root_perm_mode(epoch, rk, m.clone());
        }
        m
    } else if let (Some(r), Some(c)) = (root, ctx.as_deref())
        && let Some(m) = c.root_perm_mode.get(&r)
    {
        m.clone()
    } else if let Some(m) = cached_root.as_ref().and_then(|c| c.perm_mode.as_ref()) {
        if let (Some(r), Some(c)) = (root, ctx) {
            c.root_perm_mode.insert(r, m.clone());
        }
        m.clone()
    } else {
        let m = st
            .engine
            .permission_mode_for_binding(session, perm_binding.as_ref())
            .await?;
        if let (Some(r), Some(c)) = (root, ctx) {
            c.root_perm_mode.insert(r, m.clone());
        }
        if let Some(rk) = &root_key {
            st.session_cache.set_root_perm_mode(epoch, rk, m.clone());
        }
        m
    };
    Ok(info)
}

async fn scan_projections(
    st: &ServerState,
    project: Option<ProjectId>,
) -> Result<Vec<ScannedRow>, V2Error> {
    let mut rows = st.store().list_sessions_in(project).await?;
    rows.reverse();
    let engine = st.engine.clone();
    futures::stream::iter(rows.into_iter().map(|r| {
        let (eng, s) = (engine.clone(), r.session);
        async move { Ok::<_, V2Error>((r, eng.read_projection_shared(s).await?)) }
    }))
    .buffered(12)
    .collect::<Vec<_>>()
    .await
    .into_iter()
    .collect()
}

pub(crate) async fn get_session_info(
    st: &ServerState,
    id: &str,
) -> Result<pb::SessionInfo, V2Error> {
    let s = parse_session(id)?;
    st.store()
        .with_interactive_reads(async {
            st.require_session(s).await?;
            projection_info(st, s).await
        })
        .await
}

pub(super) async fn get_session(
    State(st): State<ServerState>,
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
    st.store()
        .with_interactive_reads(async {
            let proj = (!req.project_id.trim().is_empty())
                .then(|| parse_project(req.project_id.trim()))
                .transpose()?;
            let parent_filter = (!req.parent.is_empty())
                .then(|| parse_session(&req.parent).ok())
                .flatten();
            let off =
                hya_api::cursor::decode_offset(req.page.as_ref().map_or("", |p| p.cursor.as_str()))
                    .map_err(|_| V2Error::invalid_argument("invalid pagination cursor"))?;
            let lim = req.page.as_ref().map_or(50, |p| {
                if p.limit == 0 {
                    50
                } else {
                    p.limit.min(500) as usize
                }
            });
            let off = usize::try_from(off).unwrap_or(usize::MAX);
            let need = off.saturating_add(lim).saturating_add(1);

            let mut store_rows = st.store().list_sessions_in(proj).await?;
            store_rows.reverse();
            if let Some(pf) = parent_filter {
                store_rows.retain(|r| match st.frames.fast_parent(st, r.session) {
                    Some(known) => known == Some(pf),
                    None => true,
                });
            }

            let mut matched: Vec<ScannedRow> = Vec::with_capacity(need.min(store_rows.len()));
            let mut cursor = 0usize;
            let chunk_size = 16usize;
            let engine = st.engine.clone();
            while cursor < store_rows.len() && matched.len() < need {
                let end = (cursor + chunk_size).min(store_rows.len());
                let batch: Vec<_> =
                    futures::stream::iter(store_rows[cursor..end].iter().cloned().map(|r| {
                        let (eng, s) = (engine.clone(), r.session);
                        async move { Ok::<_, V2Error>((r, eng.read_projection_shared(s).await?)) }
                    }))
                    .buffered(chunk_size)
                    .collect::<Vec<_>>()
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;
                cursor = end;
                for (r, p) in batch {
                    if let Some(pf) = parent_filter
                        && p.session.parent != Some(pf)
                    {
                        continue;
                    }
                    let arch = p.session.is_archived();
                    let keep = if req.archived_only {
                        arch
                    } else {
                        req.include_archived || !arch
                    };
                    if keep {
                        matched.push((r, p));
                        if matched.len() >= need {
                            break;
                        }
                    }
                }
            }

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
            let mut ctx = SessionInfoContext::load(st).await?;
            let refs: Vec<_> = matched[start..page_end].iter().collect();
            Ok(pb::ListSessionsResponse {
                sessions: build_session_infos(st, &refs, &mut ctx).await?,
                page: Some(page),
            })
        })
        .await
}

pub(super) async fn list_sessions(
    State(st): State<ServerState>,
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
    State(st): State<ServerState>,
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
        st.require_session(s).await?;
        let instructions = req
            .instructions
            .map(|patch| (!patch.text.is_empty()).then_some(patch.text));
        if let Some(text) = &instructions {
            SessionEngine::validate_session_instructions(text.as_deref())?;
        }
        let touches_meta = req.model.as_deref().is_some_and(|m| !m.is_empty())
            || req.agent.as_deref().is_some_and(|a| !a.is_empty())
            || req.permission_mode.is_some();
        if req.model.as_deref().is_some_and(|m| !m.is_empty())
            || req.agent.as_deref().is_some_and(|a| !a.is_empty())
        {
            st.engine.ensure_external_turn_allowed(s).await?;
        }
        if let Some(m) = req.permission_mode.as_deref()
            && SessionPermissionMode::parse(m).is_none()
        {
            return Err(V2Error::invalid_argument(format!(
                "unknown permission mode: {m:?}"
            )));
        }
        if req.archived == Some(true) && st.proj_core(s).await?.session.parent.is_some() {
            return Err(V2Error::invalid_argument(
                SessionArchiveError::NotRoot.to_string(),
            ));
        }
        if let Some(roots) = req.additional_roots {
            st.engine.set_additional_roots(s, roots.roots).await?;
        }
        if let Some(t) = req.title.filter(|t| !t.is_empty()) {
            st.engine.set_title(s, t).await?;
        }
        let model = req.model.filter(|m| !m.is_empty()).map(ModelRef::new);
        if let Some(m) = &model {
            st.engine.switch_model(s, m.clone()).await?;
        }
        if let Some(a) = req.agent.filter(|a| !a.is_empty()) {
            st.engine.switch_agent(s, AgentName::new(a)).await?;
        }
        if let Some(m) = model
            && let Some(a) = st.proj_core(s).await?.session.agent.clone()
        {
            st.engine.set_agent_model_override(s, a, Some(m)).await?;
        }
        if let Some(mode) = req.permission_mode {
            let root = st.engine.set_permission_mode(s, &mode).await?;
            st.permission_requests
                .reevaluate_tree(&st.engine, root)
                .await;
        }
        if touches_meta {
            st.bump_metadata_epoch();
        }
        match req.archived {
            Some(true) => {
                st.engine.archive_session(s).await?;
            }
            Some(false) => {
                st.engine.unarchive_session(s).await?;
            }
            None => {}
        }
        if let Some(text) = instructions {
            st.engine.set_session_instructions(s, text).await?;
        }
        Ok(Json(projection_info(&st, s).await?))
    };
    if only_perm {
        st.interactive(op).await
    } else {
        st.store().with_interactive_reads(op).await
    }
}
ep!(path delete_session(st, id) -> pb::DeleteSessionResponse {
    if !st.delete_session(parse_session(&id)?).await? { return Err(V2Error::session_not_found(&id)); }
    pb::DeleteSessionResponse {}
});
pub(super) async fn fork_session(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::ForkSessionRequest>,
) -> V2Res<pb::ForkSessionResponse> {
    let src = parse_session(&id)?;
    let envs = st.engine.replay(src).await?;
    if envs.is_empty() {
        return Err(V2Error::session_not_found(&id));
    }
    let proj = Projection::from_events(&envs);
    let workdir = canonical_workdir(
        proj.session
            .workdir
            .as_deref()
            .ok_or_else(|| V2Error::session_not_found(&id))?,
    )?;
    let project = match proj.session.project {
        Some(pid) => st.store().get_project(pid).await?,
        None => None,
    };
    checked_scope(&st, &workdir, project)?;
    let at = if !req.message_id.is_empty() {
        ForkAt::Message(parse_msg(&req.message_id)?)
    } else if req.until_seq > 0 {
        ForkAt::UntilSeq(req.until_seq)
    } else {
        ForkAt::Head
    };
    let before = fork_cut(&envs, &proj, at).map_err(|e| match e {
        ForkError::MessageNotFound(_) => V2Error::not_found(e.to_string()),
        ForkError::NotUserMessage(_) => V2Error::invalid_argument(e.to_string()),
    })?;
    let prompt_text = match at {
        ForkAt::Message(cut) => proj
            .session
            .messages
            .iter()
            .find(|m| m.id == cut)
            .map(|m| convert::message_text(&m.parts))
            .unwrap_or_default(),
        _ => String::new(),
    };
    // A source root that is gone, replaced, or no longer trusted is not copied.
    let additional_roots = proj
        .session
        .additional_roots
        .iter()
        .filter(|root| {
            st.engine
                .validate_additional_roots(std::slice::from_ref(*root))
                .is_ok_and(|valid| valid.as_slice() == std::slice::from_ref(*root))
        })
        .cloned()
        .collect();
    let target = st
        .engine
        .create_with_instructions(
            None,
            CreateSession {
                parent: None,
                agent: proj
                    .session
                    .agent
                    .clone()
                    .unwrap_or_else(|| st.agent.name.clone()),
                model: proj
                    .session
                    .model
                    .clone()
                    .unwrap_or_else(|| st.agent.model.clone()),
                workdir,
                project: proj.session.project,
                kind: proj.session.kind,
                additional_roots,
            },
            None,
            false,
            None,
            proj.session.instructions.clone(),
        )
        .await?;
    st.engine.set_session_ephemeral(src, false).await?;
    st.engine.record_session_forked(target, src, before).await?;
    let base = proj
        .session
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty() && !is_default_or_fallback_title(t));
    let title = match base {
        Some(t) if t.ends_with(" (fork)") => t.to_owned(),
        Some(t) => format!("{t} (fork)"),
        None => format!("{src} (fork)"),
    };
    st.engine.set_title(target, title).await?;
    if let Some(mut meta) = proj.session.metadata.clone() {
        if let Some(obj) = meta.as_object_mut() {
            use hya_native_v3_wire::domain::projection::{
                INTERACTION_METADATA_KEY, INTERACTION_STARTERS_KEY,
            };
            obj.remove(TEMP_CHAT);
            obj.remove(INTERACTION_STARTERS_KEY);
            if let Some(original) = obj.remove(INTERACTION_METADATA_KEY) {
                meta = original;
            }
        }
        if meta.as_object().is_none_or(|o| !o.is_empty()) {
            st.engine.set_metadata(target, meta).await?;
        }
    }
    st.engine
        .copy_messages_to_session(target, &proj, before)
        .await?;
    Ok(Json(pb::ForkSessionResponse {
        session: Some(projection_info(&st, target).await?),
        prompt_text,
    }))
}

fn map_session_err(id: &str, err: CoreError) -> V2Error {
    match err {
        CoreError::Invalid(m) if m == "session not found" => V2Error::session_not_found(id),
        CoreError::Invalid(m) if m == "session busy" => V2Error::session_busy(),
        other => V2Error::from(other),
    }
}
ep!(path_json compact_session(st, id, _r: pb::CompactSessionRequest) -> pb::CompactSessionResponse {
    let s = parse_session(&id)?;
    let marker = st.engine.summarize_session(s).await.map_err(|e| map_session_err(&id, e))?;
    let strategy = st
        .engine
        .replay(s)
        .await?
        .iter()
        .rev()
        .find_map(|e| match &e.event {
            Event::ContextCompacted { message, strategy, .. } if *message == marker => Some(*strategy),
            _ => None,
        })
        .ok_or_else(|| V2Error::invalid_argument("compaction record missing"))?;
    pb::CompactSessionResponse { compacted_until_seq: st.proj(s).await?.last_seq, strategy: strategy.as_str().into() }
});
ep!(path_json refresh_session_context(st, id, _r: pb::RefreshSessionContextRequest) -> pb::RefreshSessionContextResponse {
    let s = parse_session(&id)?;
    st.require_session(s).await?;
    if st.is_busy(s) { return Err(V2Error::session_busy()); }
    let _run = st.start_run(s).ok_or_else(V2Error::session_busy)?;
    pb::RefreshSessionContextResponse { pending: st.engine.refresh_initial_context(s).await.map_err(|e| map_session_err(&id, e))? }
});
pub(super) async fn revert_session(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::RevertSessionRequest>,
) -> V2Res<pb::RevertSessionResponse> {
    let s = parse_session(&id)?;
    st.require_session(s).await?;
    st.engine.ensure_external_turn_allowed(s).await?;
    if !req.undo && req.until_seq != 0 {
        return Err(V2Error::invalid_argument(
            "untilSeq is not supported by RevertSession; pass messageId",
        ));
    }
    let target = if req.message_id.is_empty() {
        RevertTarget::LastUserMessage
    } else {
        RevertTarget::Message(parse_msg(&req.message_id)?)
    };
    if st.is_busy(s) {
        return Err(V2Error::session_busy());
    }
    let run = st.start_run(s).ok_or_else(V2Error::session_busy)?;
    let res = if req.undo {
        st.engine.unrevert_session(s).await
    } else {
        st.engine.revert_session(s, target).await.map(|o| o.files)
    };
    let files = res.map_err(|e| match e {
        RevertError::SessionNotFound => V2Error::new(Code::SessionNotFound, e.to_string()),
        RevertError::Busy => V2Error::session_busy(),
        RevertError::MessageNotFound(_) => V2Error::not_found(e.to_string()),
        RevertError::Workspace(_) => V2Error::failed_precondition(e.to_string()),
        RevertError::Core(c) => V2Error::from(c),
        _ => V2Error::invalid_argument(e.to_string()),
    })?;
    drop(run);
    Ok(Json(pb::RevertSessionResponse {
        session: Some(projection_info(&st, s).await?),
        files: files
            .iter()
            .map(|f| convert::reverted_file(f, req.undo))
            .collect(),
    }))
}

// --- Turns ---

pub(crate) async fn session_workdir(
    st: &ServerState,
    session: SessionId,
) -> Result<PathBuf, CoreError> {
    st.store()
        .read_projection_core(session)
        .await?
        .session
        .workdir
        .as_ref()
        .map(PathBuf::from)
        .ok_or_else(|| CoreError::Invalid(format!("session not found: {session}")))
}
async fn session_agent(
    st: &ServerState,
    session: SessionId,
    model: Option<&ModelRef>,
) -> Result<AgentSpec, CoreError> {
    let p = st.store().read_projection_core(session).await?;
    let workdir = p
        .session
        .workdir
        .as_deref()
        .map(PathBuf::from)
        .ok_or_else(|| CoreError::Invalid(format!("session not found: {session}")))?;
    let mut agent = (*st.agent).clone();
    (agent.workdir, agent.name) = (
        workdir,
        p.session
            .agent
            .clone()
            .unwrap_or_else(|| agent.name.clone()),
    );
    let active_model = model
        .or(p.session.model.as_ref())
        .cloned()
        .unwrap_or_else(|| agent.model.clone());
    if active_model != agent.model {
        agent.reasoning = None;
    }
    agent.model = active_model;
    Ok(agent)
}

enum Admission {
    Prompt {
        message: MessageId,
        text: String,
        attachments: Vec<PromptAttachment>,
    },
    Command {
        message: MessageId,
        command: String,
        arguments: String,
        text: String,
    },
    Restore,
}
fn check_not_stopping(st: &ServerState) -> Result<(), V2Error> {
    if st.runs.draining() {
        Err(V2Error::unavailable("the server is stopping"))
    } else {
        Ok(())
    }
}

async fn admit(
    st: &ServerState,
    session: SessionId,
    admission: Admission,
    agent: &AgentSpec,
    explicit_model: Option<&ModelRef>,
) -> Result<Option<MessageId>, V2Error> {
    check_not_stopping(st)?;
    st.require_session(session).await?;
    let msg = match admission {
        Admission::Restore => return Ok(st.engine.inject_restart_prompt(session).await?),
        Admission::Prompt {
            message,
            text,
            attachments,
        } => {
            if !attachments.is_empty() {
                let (model, caps) = st
                    .engine
                    .root_turn_model_with_capabilities(session, agent)
                    .await?;
                if caps.and_then(|c| c.image_input) == Some(false) {
                    return Err(V2Error::invalid_argument(format!(
                        "model `{model}` does not accept image input; switch to a model that does or send the prompt without attachments"
                    )));
                }
            }
            st.engine.unarchive_session(session).await?;
            st.engine
                .admit_user_prompt_with_attachments(session, message, text, attachments)
                .await?
        }
        Admission::Command {
            message,
            command,
            arguments,
            text,
        } => {
            let text = if text.is_empty() {
                let b = st
                    .engine
                    .active_turn_binding(session)
                    .ok_or_else(|| V2Error::internal("command turn has no admitted binding"))?;
                expand_session_prompt(
                    st,
                    session,
                    &CatalogPlace::from_binding(st, b),
                    &command,
                    &arguments,
                )
                .await?
                .unwrap_or_else(|| {
                    if arguments.trim().is_empty() {
                        format!("/{command}")
                    } else {
                        format!("/{command} {arguments}")
                    }
                })
            } else {
                text
            };
            st.engine.unarchive_session(session).await?;
            if let Some(m) = explicit_model {
                st.engine.switch_model(session, m.clone()).await?;
            }
            st.engine
                .admit_command_prompt_with_id(session, message, command, arguments, text)
                .await?
        }
    };
    Ok(Some(msg))
}

async fn spawn_turn_run(
    st: &ServerState,
    session: SessionId,
    run: RunGuard,
    agent: AgentSpec,
    explicit_model: Option<ModelRef>,
    admission: Admission,
) -> Result<bool, V2Error> {
    let ((tx, rx), st) = (tokio::sync::oneshot::channel(), st.clone());
    tokio::spawn(async move {
        if run.admission_closed() {
            drop(run);
            let _ = tx.send(Err(V2Error::unavailable(
                "the session run was cancelled before admission",
            )));
            return;
        }
        let step = match &admission {
            Admission::Restore => None,
            _ => match st.engine.reserve_turn_step(session).await {
                Ok(s) => Some(s),
                Err(e) => {
                    drop(run);
                    let _ = tx.send(Err(e.into()));
                    return;
                }
            },
        };
        let claimed = st
            .engine
            .admit_turn(
                session,
                TurnStart::IfIdle,
                &run.token(),
                admit(&st, session, admission, &agent, explicit_model.as_ref()),
            )
            .await;
        let admitted_turn = match (claimed, step) {
            (Ok(Some(t)), Some(s)) => t.with_step(s),
            (Ok(Some(t)), None) => t,
            (res, _) => {
                drop(run);
                let _ = tx.send(res.map(|_| false));
                return;
            }
        };
        let (prompt, completion, outcomes) = (
            admitted_turn.prompt(),
            run.admitted(admitted_turn.prompt()),
            st.engine.watch_turn_outcomes(session),
        );
        let _ = tx.send(Ok(true));
        let res = st
            .engine
            .run_admitted_turn(
                admitted_turn,
                &agent,
                run.token(),
                &[],
                None,
                explicit_model,
            )
            .await;
        if let Err(error) = &res {
            tracing::error!(%session, %error, "server turn failed");
        }
        complete_prompt_turn(&st, session, prompt, run, completion, outcomes, res).await;
    });
    rx.await
        .map_err(|_| V2Error::internal("the turn task ended before admitting its prompt"))?
}

async fn complete_prompt_turn(
    st: &ServerState,
    session: SessionId,
    prompt: MessageId,
    run: RunGuard,
    completion: TurnCompletion,
    outcomes: TurnOutcomeWatch,
    result: Result<FinishReason, CoreError>,
) {
    drop(run);
    let settle = async {
        loop {
            if st.engine.has_active_service_work(session) {
                st.engine.wait_service_work_idle(session).await?;
                tokio::task::consume_budget().await;
            }
            let (epoch, outcome) = outcomes.wait_settled(&result).await;
            if !st.engine.has_active_service_work(session) && outcomes.still_settled(epoch) {
                return Ok::<_, CoreError>(outcome);
            }
        }
    };
    let outcome = tokio::select! { biased; () = completion.deleted() => return, r = settle => r };
    let turn = prompt.to_string();
    let info = match outcome {
        Ok(o) => finished_turn(session, &turn, o.finish, o.error_code, o.error_message),
        Err(e) => {
            let e = V2Error::from(e);
            finished_turn(
                session,
                &turn,
                FinishReason::Error,
                e.code.as_str().into(),
                e.message,
            )
        }
    };
    completion.publish(info);
}

impl AppState {
    /// Restore interrupted root turns through the server run registry.
    pub async fn resume_interrupted_turns(&self) -> Vec<SessionId> {
        let st = self.server_state();
        let Ok(rows) = st.store().list_pending_resumes().await else {
            return Vec::new();
        };
        let mut resumed = Vec::new();
        for row in rows {
            let s = row.session;
            if st.is_busy(s) {
                continue;
            }
            let Ok(agent) = session_agent(&st, s, None).await else {
                continue;
            };
            let Some(run) = st.start_run(s) else { continue };
            if matches!(
                spawn_turn_run(&st, s, run, agent, None, Admission::Restore).await,
                Ok(true)
            ) {
                resumed.push(s);
            }
        }
        resumed
    }
}

fn projected_turn_info(
    st: &ServerState,
    session: SessionId,
    turn: &str,
    proj: &Projection,
    busy: bool,
) -> pb::TurnInfo {
    let (tid, msgs) = (turn.parse::<MessageId>().ok(), &proj.session.messages);
    let (assistant, admitted, has_later) = match tid
        .and_then(|id| msgs.iter().position(|m| m.id == id))
    {
        Some(i) if msgs[i].role == Role::User => {
            let rest = &msgs[i + 1..];
            let end = rest.iter().position(|m| m.role == Role::User);
            let mut assts = rest[..end.unwrap_or(rest.len())]
                .iter()
                .rev()
                .filter(|m| m.role == Role::Assistant);
            (
                assts
                    .clone()
                    .find(|m| m.finish.is_some())
                    .or_else(|| assts.next()),
                msgs[i].finish,
                end.is_some(),
            )
        }
        Some(i) if msgs[i].role == Role::Assistant => (Some(&msgs[i]), None, i + 1 < msgs.len()),
        _ => (None, None, false),
    };
    if busy && (st.runs.admitted_turn(session) == tid || !has_later) {
        return running_info(session, turn);
    }
    let (code, msg) = assistant
        .filter(|m| m.finish == Some(FinishReason::Error))
        .and_then(|m| m.error.as_ref())
        .map(|e| (e.code.clone(), e.message.clone()))
        .unwrap_or_default();
    match assistant.map_or(admitted, |m| m.finish) {
        Some(reason) => finished_turn(session, turn, reason, code, msg),
        None => pb::TurnInfo {
            state: pb::TurnState::Admitted as i32,
            ..running_info(session, turn)
        },
    }
}
fn finished_turn(
    session: SessionId,
    turn: &str,
    reason: FinishReason,
    error_code: String,
    error_message: String,
) -> pb::TurnInfo {
    let state = match reason {
        FinishReason::Error => pb::TurnState::Failed,
        FinishReason::Cancelled => pb::TurnState::Cancelled,
        _ => pb::TurnState::Finished,
    };
    pb::TurnInfo {
        id: turn.into(),
        session: session.to_string(),
        state: state as i32,
        finish: convert::finish_reason(reason),
        error_code,
        error_message,
    }
}
fn running_info(session: SessionId, turn: &str) -> pb::TurnInfo {
    pb::TurnInfo {
        id: turn.into(),
        session: session.to_string(),
        state: pb::TurnState::Running as i32,
        ..Default::default()
    }
}

async fn run_shell_turn(
    st: &ServerState,
    session: SessionId,
    message: MessageId,
    shell: pb::ShellTurn,
) -> Result<pb::TurnInfo, V2Error> {
    let mut agent = session_agent(st, session, None).await?;
    let agent_override = (!shell.agent.trim().is_empty()).then(|| {
        let n = AgentName::new(shell.agent.trim());
        agent.name = n.clone();
        n
    });
    let run = st.start_run(session).ok_or_else(V2Error::session_busy)?;
    let (completion, task) = (run.admitted(message), st.clone());
    tokio::spawn(async move {
        let outcome = async {
            check_not_stopping(&task)?;
            let lease = task.engine.try_begin_session_turn(session).await?;
            task.engine.prepare_turn_runtime(&lease).await?;
            let claimed = task
                .engine
                .claim_shell_command(session, shell.command.clone())
                .await?;
            if let Some(m) = &shell.model {
                let (p, mid) = (m.provider_id.trim(), m.model_id.trim());
                if !p.is_empty() && !mid.is_empty() {
                    task.engine
                        .switch_model(session, ModelRef::new(format!("{p}/{mid}")))
                        .await?;
                }
            }
            task.engine.unarchive_session(session).await?;
            Ok::<_, V2Error>(
                task.engine
                    .run_claimed_shell(
                        session,
                        message,
                        &agent,
                        agent_override,
                        claimed,
                        run.token(),
                        Some(lease),
                    )
                    .await?,
            )
        }
        .await;
        drop(run);
        let out = match outcome {
            Ok(o) => o,
            Err(e) => {
                completion.publish(finished_turn(
                    session,
                    &message.to_string(),
                    FinishReason::Error,
                    e.code.as_str().into(),
                    e.message.clone(),
                ));
                return Err(e);
            }
        };
        let (ec, em) = match out.error {
            Some(m) if out.finish == FinishReason::Error => ("shell_error".into(), m),
            _ => (String::new(), String::new()),
        };
        let info = finished_turn(session, &out.message.to_string(), out.finish, ec, em);
        completion.publish(info.clone());
        Ok(info)
    })
    .await
    .map_err(|e| V2Error::internal(format!("shell turn task failed: {e}")))?
}

pub(super) async fn create_turn(
    State(st): State<ServerState>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<pb::CreateTurnRequest>,
) -> V2Res<pb::CreateTurnResponse> {
    let session = parse_session(&id)?;
    // Zero-overhead fast path: single AtomicBool load when no predecessor is draining.
    // If this session is still pinned on a draining Tier 2 predecessor, route follow-up
    // turns to it until the session is interrupted+restarted or explicitly reloaded.
    if let Some(peer) = st.draining_peers.peer_for_session(session) {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .map_err(|e| V2Error::internal(format!("build drain forward client: {e}")))?;
        let url = format!(
            "{}/v2/sessions/{session}/turns",
            peer.drain_url.trim_end_matches('/')
        );
        let resp =
            client.post(url).json(&req).send().await.map_err(|e| {
                V2Error::unavailable(format!("forward turn to draining server: {e}"))
            })?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| V2Error::unavailable(format!("read draining turn response: {e}")))?;
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&body).into_owned();
            return Err(V2Error::unavailable(format!(
                "draining server returned {status}: {msg}"
            )));
        }
        let parsed: pb::CreateTurnResponse = serde_json::from_slice(&body)
            .map_err(|e| V2Error::internal(format!("decode draining turn response: {e}")))?;
        return Ok(Json(parsed));
    }
    st.require_session(session).await?;
    st.engine.ensure_external_turn_allowed(session).await?;
    let message = MessageId::new();
    let (explicit, admission) = match req.kind {
        Some(Kind::Prompt(p)) => {
            let mut atts: Vec<_> = p
                .attachments
                .into_iter()
                .map(|a| PromptAttachment {
                    name: a.name,
                    mime: a.mime,
                    data: a.data,
                    path: Some(a.path),
                })
                .collect();
            validate_prompt_attachments(&mut atts)
                .map_err(|e| V2Error::invalid_argument(e.to_string()))?;
            (
                None,
                Admission::Prompt {
                    message,
                    text: p.text,
                    attachments: atts,
                },
            )
        }
        Some(Kind::Command(c)) => (
            (!c.model.trim().is_empty()).then(|| ModelRef::new(c.model.trim())),
            Admission::Command {
                message,
                command: c.command,
                arguments: c.arguments,
                text: c.text,
            },
        ),
        Some(Kind::Shell(shell)) => {
            return Ok(Json(pb::CreateTurnResponse {
                turn: Some(run_shell_turn(&st, session, message, shell).await?),
            }));
        }
        None => return Err(V2Error::invalid_argument("missing turn kind")),
    };
    let agent = session_agent(&st, session, explicit.as_ref()).await?;
    let run = st.start_run(session).ok_or_else(V2Error::session_busy)?;
    spawn_turn_run(&st, session, run, agent, explicit, admission).await?;
    Ok(Json(pb::CreateTurnResponse {
        turn: Some(running_info(session, &message.to_string())),
    }))
}

pub(super) async fn get_turn(
    State(st): State<ServerState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
) -> V2Res<pb::TurnInfo> {
    let s = parse_session(&id)?;
    st.require_session(s).await?;
    Ok(Json(projected_turn_info(
        &st,
        s,
        &turn,
        &*st.proj_core(s).await?,
        st.is_busy(s),
    )))
}
pub(super) async fn wait_turn(
    State(st): State<ServerState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
    Query(q): Query<QMap>,
) -> V2Res<pb::TurnInfo> {
    let req: pb::WaitTurnRequest =
        query_request(&[("session", id.as_str()), ("turn", turn.as_str())], &q)?;
    Ok(Json(wait_turn_info(&st, req).await?))
}
pub(super) async fn wait_turn_info(
    st: &ServerState,
    req: pb::WaitTurnRequest,
) -> Result<pb::TurnInfo, V2Error> {
    let s = parse_session(&req.session)?;
    let Some(mut rx) = req
        .turn
        .parse()
        .ok()
        .and_then(|t| st.runs.subscribe_completion(s, t))
    else {
        st.require_session(s).await?;
        return Ok(projected_turn_info(
            st,
            s,
            &req.turn,
            &*st.proj_core(s).await?,
            false,
        ));
    };
    let done = async { rx.wait_for(Option::is_some).await.map(|v| v.clone()) };
    let res = if req.timeout_ms == 0 {
        done.await
    } else {
        match tokio::time::timeout(Duration::from_millis(req.timeout_ms.min(600_000)), done).await {
            Ok(r) => r,
            Err(_) => Ok(rx.borrow().clone()),
        }
    };
    match res {
        Ok(Some(CompletionResult::Finished(info))) => Ok(info),
        Ok(Some(CompletionResult::Deleted)) => Err(V2Error::session_not_found(&req.session)),
        Ok(None) => Ok(running_info(s, &req.turn)),
        Err(_) => Err(V2Error::internal(
            "the turn task ended without publishing its result",
        )),
    }
}
pub(super) async fn cancel_turn(
    State(st): State<ServerState>,
    AxumPath((id, turn)): AxumPath<(String, String)>,
    body: axum::body::Bytes,
) -> V2Res<pb::TurnInfo> {
    let s = parse_session(&id)?;
    let only_cur = !body.is_empty()
        && serde_json::from_slice::<pb::CancelTurnRequest>(&body)
            .map_err(|e| V2Error::invalid_argument(e.to_string()))?
            .only_if_current;
    st.interactive(async {
        // Zero-overhead fast path: single AtomicBool load when no predecessor is draining.
        if let Some(peer) = st.draining_peers.peer_for_session(s) {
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
        let finish = st.engine.finish_user_stop(s);
        let signalled = if only_cur {
            if st.runs.admitted_turn(s).is_some() {
                st.runs.cancel_matching(s, &turn, || {
                    st.engine.cancel_user_turn(s);
                })
            } else {
                turn.parse()
                    .is_ok_and(|m| st.engine.cancel_user_turn_matching(s, m))
            }
        } else {
            st.engine.cancel_user_turn(s) | st.runs.cancel(s)
        };
        if signalled {
            let eng = st.engine.clone();
            let st_bg = st.clone();
            st.spawn_background(async move {
                finish.await;
                if !only_cur {
                    let _ = eng.cancel_service_work(s).await;
                }
                // On a draining predecessor, cancelling a pinned root session unpins its
                // full tree and emits per-session `ServerStopping { reason: "handoff" }`.
                // Cancelling a non-root child subagent keeps the root tree pinned.
                if let Some(client) = st_bg.drain_client()
                    && st_bg.is_root_session(s).await
                {
                    let tree = st_bg.collect_session_tree(s).await;
                    st_bg.notify_session_handoff(&tree);
                    client.unpin_sessions(tree).await;
                }
            });
            return Ok(Json(pb::TurnInfo {
                id: turn,
                session: s.to_string(),
                state: pb::TurnState::Cancelled as i32,
                finish: pb::FinishReason::Cancelled as i32,
                ..Default::default()
            }));
        }
        if !(st.runs.is_busy(s) || st.engine.turn_active(s)) {
            st.require_session(s).await?;
        }
        let cancelled = !only_cur && st.cancel_run(s).await;
        let mut info = projected_turn_info(&st, s, &turn, &*st.proj_core(s).await?, st.is_busy(s));
        if cancelled {
            (info.state, info.finish) = (
                pb::TurnState::Cancelled as i32,
                pb::FinishReason::Cancelled as i32,
            );
        }
        Ok(Json(info))
    })
    .await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod update_endpoint_tests {
    use super::*;

    #[test]
    fn cli_check_update_bundles_summary_does_not_force_bundles_needed_or_overwrite_summary() {
        let parsed = CliCheckUpdateOutput {
            current_version: "0.63.1".into(),
            target_version: "0.63.1".into(),
            update_available: false,
            online_handoff: Some(true),
            bundles_summary: "mode=none".into(),
            manifest: Some(crate::install_layout::ReleaseManifest {
                version: "0.63.1".into(),
                tag: "v0.63.1".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resp = normalize_cli_check_update_output(
            parsed,
            "0.63.1".into(),
            Some("none"),
            false,
            String::new(),
            false,
        );
        assert!(!resp.bundles_update_needed);
        assert!(resp.bundles_to_update.is_empty());
        assert_eq!(resp.summary, "hya 0.63.1 is up to date");
    }

    #[test]
    fn cli_check_update_profile_mode_with_no_min_official_versions_reports_no_bundles_needed() {
        let parsed = CliCheckUpdateOutput {
            current_version: "0.63.1".into(),
            target_version: "0.64.0".into(),
            update_available: true,
            online_handoff: Some(true),
            bundles_summary: "mode=profile".into(),
            manifest: Some(crate::install_layout::ReleaseManifest {
                version: "0.64.0".into(),
                tag: "v0.64.0".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resp = normalize_cli_check_update_output(
            parsed,
            "0.63.1".into(),
            Some("profile"),
            false,
            String::new(),
            false,
        );
        assert!(!resp.bundles_update_needed);
        assert_eq!(resp.summary, "hya 0.64.0 available (current 0.63.1)");
    }

    #[test]
    fn custom_db_detection_distinguishes_profile_dbs_from_custom_paths() {
        let dir = tempfile::tempdir().unwrap();
        let default_db = dir.path().join("state/hya/sessions.db");
        let work_db = dir.path().join("state/hya/profiles/work/sessions.db");
        let custom_db = dir.path().join("data/hya/sessions.db");
        let profiles = vec![
            ("default".into(), default_db.to_string_lossy().into_owned()),
            ("work".into(), work_db.to_string_lossy().into_owned()),
        ];
        assert!(is_db_in_profile_list(&default_db, &profiles));
        assert!(is_db_in_profile_list(&work_db, &profiles));
        assert!(!is_db_in_profile_list(&custom_db, &profiles));
    }
}
