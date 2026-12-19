//! Database lock/discovery, writer claiming, detached daemon lifecycle, and `hya server`.
mod launch;
mod reload;

pub(crate) use launch::{DaemonSpec, Ready, open_log, start, take_ready_fd, unix_ms};
use launch::{EXIT_DB_IN_USE, POLL, pid_text, start_with_relay, upgrade_with_relay};

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail, ensure};
use futures::future::BoxFuture;
pub(crate) use hya_daemon::discovery::{
    DiscoveredLaunch, Discovery, ProfileLaunchSource, log_path, paths, read_discovery,
};
use hya_domain::domain::SessionId;
use serde_json::{Value, json};
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::cli_args::{RelayFlags, ServerCommand};
use crate::daemon_handoff::{
    ControlReloadSummary, ControlRequest, ControlResponse, DrainClient, DrainControlHandler,
    DrainingPeers, HANDOFF_MAX_PROTOCOL_VERSION, HANDOFF_MIN_PROTOCOL_VERSION,
    HANDOFF_PROTOCOL_VERSION, HandoffFdKind, HandoffPayload, MAX_HANDOFF_FDS,
    PINNED_POLL_RECONNECT, ReloadUnpinResult, SuspendedPeers, advertised_capabilities,
    bind_control_socket, negotiate_capabilities, negotiate_protocol_version,
    owned_fd_to_tcp_listener, recv_json_with_fds, send_control_request, send_json_with_fds,
    verify_peer_uid,
};
use crate::discovery::{holder, running};
use crate::relay;
use crate::server::{ServeOutcome, ServerState, ShutdownReason, compute_tui_build_id};
use crate::signals::Signals;
use crate::store::{DatabasePaths, DelegatedWriteTransport, MigrationCompat, SessionStore};

pub(crate) const START_WAIT: Duration = Duration::from_secs(60);

pub(crate) fn atomic_write(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".{}.tmp", std::process::id()));
    let tmp = PathBuf::from(tmp);
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?
        .write_all(body)?;
    std::fs::rename(&tmp, path).inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp);
    })
}

pub(crate) fn current_launch() -> DiscoveredLaunch {
    let (profile_source, explicit_profile) = if let Some(p) = crate::app::config::cli_profile() {
        (ProfileLaunchSource::Cli, Some(p))
    } else if let Some(p) = crate::app::config::env_profile() {
        (ProfileLaunchSource::Env, Some(p))
    } else {
        (ProfileLaunchSource::Base, None)
    };
    let config =
        crate::app::config::selected_config_path().map(|p| std::path::absolute(&p).unwrap_or(p));
    DiscoveredLaunch {
        profile_source,
        explicit_profile,
        config,
    }
}

struct DbLock {
    paths: DatabasePaths,
    published: bool,
    owns_control_socket: bool,
}
impl Drop for DbLock {
    fn drop(&mut self) {
        if self.published
            && read_discovery(&self.paths.discovery).is_none_or(|d| d.pid == std::process::id())
        {
            let _ = std::fs::remove_file(&self.paths.discovery);
        }
        if self.owns_control_socket {
            let _ = std::fs::remove_file(&self.paths.control_socket);
        }
    }
}

pub(crate) fn connect_url(a: SocketAddr) -> String {
    let ip = match a.ip() {
        IpAddr::V4(v) if v.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(v) if v.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    format!("http://{}", SocketAddr::new(ip, a.port()))
}

pub(crate) enum Writer {
    Direct(crate::store::SessionStore),
    Server(Discovery),
}

pub(crate) async fn claim(db: &str, cmd: &str) -> Result<Writer> {
    claim_with(crate::app::open_runtime_store(db).await, db, cmd)
}
pub(crate) async fn claim_or_memory(db: &str, cmd: &str) -> Result<Writer> {
    claim_with(crate::app::open_runtime_store_or_memory(db).await, db, cmd)
}
fn claim_with(
    opened: Result<crate::store::SessionStore, crate::app::RuntimeStoreOpenError>,
    db: &str,
    cmd: &str,
) -> Result<Writer> {
    match opened {
        Ok(s) => Ok(Writer::Direct(s)),
        Err(e) if e.is_owner_busy() => {
            let b = holder(db)?;
            if let Some(s) = b.as_ref().and_then(|b| b.discovery.clone()) {
                return Ok(Writer::Server(s));
            }
            let pid = pid_text(b.and_then(|b| b.holder_pid));
            eprintln!(
                "hya {cmd}: database {db} is in use by pid {pid} and it does not serve HTTP yet; try again or stop it"
            );
            std::process::exit(EXIT_DB_IN_USE);
        }
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn exit_unroutable(cmd: &str, db: &str, s: &Discovery, reason: &str) -> ! {
    eprintln!(
        "hya {cmd}: database {db} is in use by hya server pid {} at {}, and {reason}; stop it (`hya server stop --db {db}`) or pass another --db",
        s.pid, s.url
    );
    std::process::exit(EXIT_DB_IN_USE);
}

/// `hya server list`: the running server of each profile, read from discovery files only.
pub(crate) async fn cmd_server_list(json: bool) -> Result<()> {
    let mut rows = Vec::new();
    for (profile, db) in crate::app::config::state::profile_dbs()? {
        if let Some(f) = running(&db).await {
            rows.push((profile, db, f));
        }
    }
    if json {
        let v: Vec<_> = rows
            .iter()
            .map(|(p, db, f)| json!({"profile": p, "url": f.url, "pid": f.pid, "version": f.version, "startedAt": f.started_at, "db": db}))
            .collect();
        println!("{}", serde_json::Value::Array(v));
    } else if rows.is_empty() {
        println!("no hya server is running");
    } else {
        let w = rows.iter().map(|(p, ..)| p.len()).max().unwrap_or(0);
        for (p, db, f) in &rows {
            println!("{p:<w$}  pid {}  {}  hya {}  {db}", f.pid, f.url, f.version);
        }
    }
    Ok(())
}

pub(crate) async fn stop(
    db: &str,
    timeout: Duration,
    force: bool,
    reason: ShutdownReason,
) -> Result<Option<(u32, bool)>> {
    let Some(busy) = holder(db)? else {
        return Ok(None);
    };
    let Some(pid) = busy.holder_pid else {
        bail!(
            "database {db} is locked ({}) by a process whose pid is unknown; stop it by hand",
            busy.paths.lock.display()
        );
    };
    let raw = i32::try_from(pid)?;
    if let Ok(b) = serde_json::to_vec(&json!({ "pid": pid, "reason": reason.as_str() })) {
        let _ = atomic_write(&busy.paths.stop, &b);
    }
    let same = || holder(db).map(|h| h.is_some_and(|b| b.holder_pid == Some(pid)));
    if !same()? {
        return Ok(Some((pid, false)));
    }
    unsafe { libc::kill(raw, libc::SIGTERM) };
    let gone = async |t: Duration| -> Result<bool> {
        let dl = tokio::time::Instant::now() + t;
        loop {
            if holder(db)?.is_none() {
                return Ok(true);
            }
            if tokio::time::Instant::now() >= dl {
                return Ok(false);
            }
            tokio::time::sleep(POLL).await;
        }
    };
    if gone(timeout).await? {
        return Ok(Some((pid, false)));
    }
    ensure!(
        force,
        "hya server pid {pid} did not stop within {} s; run `hya server stop --force` to kill it",
        timeout.as_secs()
    );
    if !same()? {
        return Ok(Some((pid, false)));
    }
    unsafe { libc::kill(raw, libc::SIGKILL) };
    ensure!(
        gone(Duration::from_secs(5)).await?,
        "hya server pid {pid} still holds {db} after SIGKILL"
    );
    Ok(Some((pid, true)))
}

pub(crate) fn human_duration(d: Duration) -> String {
    let t = d.as_secs();
    match (t / 86_400, t / 3_600 % 24, t / 60 % 60, t % 60) {
        (0, 0, 0, s) => format!("{s}s"),
        (0, 0, m, s) => format!("{m}m {s}s"),
        (0, h, m, _) => format!("{h}h {m}m"),
        (d, h, _, _) => format!("{d}d {h}h"),
    }
}

pub(crate) fn ready_json(r: &Ready, db: &str) -> Value {
    json!({
        "url": r.discovery.url, "pid": r.discovery.pid, "version": r.discovery.version,
        "startedAt": r.discovery.started_at, "db": db,
        "log": log_path(db).map(|p| p.to_string_lossy().into_owned()), "started": r.started,
    })
}

pub(crate) fn version_note(f: &Discovery) -> Option<String> {
    (f.version != env!("CARGO_PKG_VERSION")).then(|| {
        format!("note: the running server is hya {}, this is hya {}; run `hya server restart` to switch", f.version, env!("CARGO_PKG_VERSION"))
    })
}

struct ServerDrainHandler {
    state: crate::server::AppState,
    client: std::sync::OnceLock<Arc<DrainClient>>,
}

impl DrainControlHandler for ServerDrainHandler {
    fn cancel_session(&self, session: SessionId) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            // A child cancellation must leave the root tree pinned.
            if !self.state.is_root_session(session).await {
                return self.state.session_runs().cancel_run(session).await;
            }
            let tree = self
                .state
                .session_runs()
                .collect_session_tree(session)
                .await;
            let cancelled = self.state.session_runs().cancel_tree_and_wait(&tree).await;
            // Publish each ServerStopping event before releasing the sessions.
            self.state.notify_session_handoff(&tree);
            tokio::task::yield_now().await;
            if let Some(client) = self.client.get() {
                client.unpin_sessions(tree).await;
            }
            cancelled
        })
    }

    fn unpin_and_reload_session(
        &self,
        session: SessionId,
        force_cancel: bool,
    ) -> BoxFuture<'_, ReloadUnpinResult> {
        Box::pin(async move {
            let Some(tree) = self
                .state
                .session_runs()
                .prepare_reload_tree(session, force_cancel)
                .await
            else {
                return ReloadUnpinResult {
                    unpinned: false,
                    busy: true,
                    unpinned_sessions: Vec::new(),
                };
            };
            self.state.notify_session_handoff(&tree);
            tokio::task::yield_now().await;
            if let Some(client) = self.client.get() {
                client.unpin_sessions(tree.clone()).await;
            }
            ReloadUnpinResult {
                unpinned: true,
                busy: false,
                unpinned_sessions: tree,
            }
        })
    }
}

async fn reply_error(stream: &mut UnixStream, code: &str, message: String) {
    let error = ControlResponse::Error {
        code: code.into(),
        message,
    };
    let _ = send_json_with_fds(stream, &error, &[]).await;
}

// Evaluate both before quiescing and after suspending peers. The session count
// can change in between. Breaking migrations take precedence over codec errors.
fn drain_required(
    migration_class: MigrationCompat,
    schema_version: i64,
    event_codec_version: u32,
    total_pinned: usize,
) -> Option<(&'static str, String)> {
    if total_pinned == 0 {
        None
    } else if migration_class == MigrationCompat::BreakingRequiresDrain {
        Some((
            "schema_migration_requires_drain",
            format!(
                "successor requires a breaking schema migration to v{schema_version} while {total_pinned} active session(s) are pinned"
            ),
        ))
    } else if event_codec_version < SessionStore::EVENT_CODEC_VERSION {
        Some((
            "codec_downgrade_requires_drain",
            format!(
                "successor event codec v{event_codec_version} is older than running codec v{} while {total_pinned} active session(s) are pinned",
                SessionStore::EVENT_CODEC_VERSION
            ),
        ))
    } else {
        None
    }
}

struct AdoptedHandoff {
    inherited: SuspendedPeers,
    stream: UnixStream,
    payload: HandoffPayload,
    main_lis: tokio::net::TcpListener,
    extra_lis: Option<tokio::net::TcpListener>,
    new_generation: u64,
}

// A pre-reconnect intermediate daemon can report an inherited session
// idle while its original owner is still running the turn. Only that owner
// can tell us whether closing a legacy ACP's polling socket is safe.
async fn legacy_active_turn(
    payload: &HandoffPayload,
    capabilities: &[String],
) -> Result<Option<(hya_api::sdk::Sdk, String)>> {
    if capabilities.iter().any(|c| c == PINNED_POLL_RECONNECT) {
        return Ok(None);
    }
    for peer in &payload.inherited_peers {
        if peer.pinned_sessions.is_empty() {
            continue;
        }
        let client = hya_api::sdk::Sdk::for_local_daemon(&peer.drain_url, "")?;
        for session in &peer.pinned_sessions {
            let id = session.to_string();
            if client.get_session(&id).await?.busy {
                return Ok(Some((client, id)));
            }
        }
    }
    Ok(None)
}

async fn perform_successor_handoff_prepare(
    ctl_sock: &Path,
    db: &str,
    instance_id: &str,
    tui_build_id: &str,
    tui_web_build_id: &str,
) -> Result<AdoptedHandoff> {
    let schema_version = SessionStore::compiled_schema_version();
    let disk_schema = SessionStore::schema_version_read_only(db)
        .await
        .ok()
        .flatten();
    if let Some(disk_schema) = disk_schema {
        ensure!(
            disk_schema <= schema_version,
            "cannot downgrade server from schema version {disk_schema} to {schema_version}"
        );
    }
    let migration_class = disk_schema.map_or(
        MigrationCompat::OnlineAdditive,
        SessionStore::pending_migration_compat,
    );
    let prepare = ControlRequest::HandoffPrepare {
        protocol_version: HANDOFF_PROTOCOL_VERSION,
        schema_version,
        successor_pid: std::process::id(),
        successor_version: env!("CARGO_PKG_VERSION").into(),
        successor_instance_id: instance_id.to_owned(),
        successor_generation: 0,
        successor_tui_build_id: tui_build_id.to_owned(),
        min_protocol_version: Some(HANDOFF_MIN_PROTOCOL_VERSION),
        max_protocol_version: Some(HANDOFF_MAX_PROTOCOL_VERSION),
        event_codec_version: SessionStore::EVENT_CODEC_VERSION,
        migration_class,
        successor_tui_web_build_id: tui_web_build_id.to_owned(),
        capabilities: advertised_capabilities(),
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let (stream, fds, fd_kinds, mut payload) = loop {
        let mut stream = UnixStream::connect(ctl_sock).await.with_context(|| {
            format!("connect predecessor control socket {}", ctl_sock.display())
        })?;
        verify_peer_uid(&stream).context("verify predecessor uid")?;
        send_json_with_fds(&mut stream, &prepare, &[]).await?;
        let (resp, fds): (ControlResponse, Vec<OwnedFd>) =
            recv_json_with_fds(&mut stream, MAX_HANDOFF_FDS).await?;
        let (fd_kinds, payload, capabilities) = match resp {
            ControlResponse::HandoffAccepted {
                fd_kinds,
                payload,
                negotiated_capabilities,
                ..
            } => (fd_kinds, *payload, negotiated_capabilities),
            ControlResponse::Error { code, message } => {
                bail!("predecessor rejected handoff ({code}): {message}");
            }
            other => bail!("unexpected HandoffPrepare reply: {other:?}"),
        };
        let active = tokio::time::timeout(
            Duration::from_secs(2),
            legacy_active_turn(&payload, &capabilities),
        )
        .await
        .context("timed out checking inherited turns")??;
        let Some((client, id)) = active else {
            break (stream, fds, fd_kinds, payload);
        };
        // Only the prepare response enumerates every inherited pin. Abort
        // BEFORE waiting so the predecessor can accept connections and service
        // the very writes needed to finish the turn. Recheck the next offer.
        drop(fds);
        abort_successor_handoff(stream, "waiting for an inherited turn on a legacy server").await;
        eprintln!("hya server: waiting for a turn on an older daemon before handing off again");
        tokio::time::timeout_at(deadline, async {
            loop {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if !client.get_session(&id).await.is_ok_and(|s| s.busy) {
                    break;
                }
            }
        })
        .await
        .context("an older server is still running a turn, retry the upgrade when it finishes")?;
    };
    ensure!(
        fd_kinds.len() == fds.len(),
        "handoff FD count mismatch (expected {}, received {})",
        fd_kinds.len(),
        fds.len()
    );
    let mut main_lis = None;
    let mut extra_lis = None;
    let mut inherited = Vec::new();
    for (kind, fd) in fd_kinds.into_iter().zip(fds) {
        match kind {
            HandoffFdKind::MainListener => {
                main_lis = Some(owned_fd_to_tcp_listener(fd)?);
            }
            HandoffFdKind::GrpcListener => {
                extra_lis = Some(owned_fd_to_tcp_listener(fd)?);
            }
            HandoffFdKind::DrainPeer { instance_id } => {
                let index = payload
                    .inherited_peers
                    .iter()
                    .position(|p| p.instance_id == instance_id)
                    .context("missing drain peer metadata")?;
                let socket = std::os::unix::net::UnixStream::from(fd);
                socket.set_nonblocking(true)?;
                inherited.push((
                    payload.inherited_peers.swap_remove(index),
                    UnixStream::from_std(socket)?,
                ));
            }
        }
    }
    ensure!(payload.inherited_peers.is_empty(), "missing drain peer FD");
    let main_lis = main_lis.context("predecessor did not transfer MainListener FD")?;
    let new_generation = payload.old_generation.saturating_add(1).max(2);
    Ok(AdoptedHandoff {
        inherited,
        stream,
        payload,
        main_lis,
        extra_lis,
        new_generation,
    })
}

async fn abort_successor_handoff(mut stream: UnixStream, reason: &str) {
    let _ = send_json_with_fds(
        &mut stream,
        &ControlRequest::HandoffAbort {
            reason: reason.to_owned(),
        },
        &[],
    )
    .await;
}

pub(crate) async fn cmd_serve(
    bind: String,
    db: String,
    flags: crate::app::RunFlags,
    rf: RelayFlags,
    allow_hosts: Vec<String>,
    upgrade_from: Option<PathBuf>,
) -> Result<()> {
    let relay_settings = relay::settings(&rf)?;
    let hosts = crate::cli_args::serve_host_policy(&bind, &allow_hosts)?;
    let mut signals = Signals::install()?;
    crate::app::startup_trace::mark("backend_start", None);

    let instance_id = uuid::Uuid::now_v7().to_string();
    let tui_build_id = compute_tui_build_id();
    let tui_web_build_id = ServerState::compute_tui_web_build_id();

    // Phase A (for Tier 2 upgrade): pre-warm config/runtime/profile/relay config BEFORE
    // contacting $G_{old}$ so any non-DB error aborts cleanly while $G_{old}$ stays untouched.
    let (store, pre_cfg, mut adopted) = if let Some(ctl_sock) = upgrade_from {
        crate::app::config::first_run_config_bootstrap()?;
        let _ = crate::app::config::state_profile()?;
        let _ = relay::host_config(&db, &rf);
        let yolo = flags.yolo;
        let cfg = crate::app::runtime::resolve_for_process(
            flags.model.clone(),
            flags.runtime.clone(),
            crate::tool::host_runtime::HostProcessKind::Server,
            crate::app::bundle_registry::installed(),
        )
        .await?
        .with_yolo(yolo);
        crate::app::startup_trace::mark("runtime_resolved", None);
        let ho = perform_successor_handoff_prepare(
            &ctl_sock,
            &db,
            &instance_id,
            &tui_build_id,
            &tui_web_build_id,
        )
        .await?;
        match crate::app::open_runtime_store_handoff(&db).await {
            Ok(s) => (s, Some(cfg), Some(ho)),
            Err(e) => {
                abort_successor_handoff(ho.stream, &e.to_string()).await;
                return Err(e.into());
            }
        }
    } else {
        let store = match crate::app::open_runtime_store(&db).await {
            Ok(s) => s,
            Err(e) if e.is_owner_busy() => {
                if let Some(b) = holder(&db).ok().flatten() {
                    match &b.discovery {
                        Some(f) => eprintln!(
                            "hya server: database {} is already in use by hya server pid {} at {} (hya {}); connect to it (`hya-tui --server {}`, or run bare `hya`, which attaches), stop it, or pass another --db",
                            b.db, f.pid, f.url, f.version, f.url
                        ),
                        None => eprintln!(
                            "hya server: database {} is already in use by pid {} (lock {}); it is still starting or does not serve HTTP; stop it or pass another --db",
                            b.db,
                            pid_text(b.holder_pid),
                            b.paths.lock.display()
                        ),
                    }
                } else {
                    eprintln!("hya: {:#}", anyhow::Error::from(e));
                }
                std::process::exit(EXIT_DB_IN_USE);
            }
            Err(e) => return Err(e.into()),
        };
        (store, None, None)
    };

    let exit_store = store.clone();
    let draining_peers = Arc::new(DrainingPeers::new());
    let server_generation = adopted.as_ref().map_or(1, |h| h.new_generation);
    let handoff_hosts = if let Some(ho) = &adopted
        && allow_hosts.is_empty()
        && !ho.payload.allow_hosts.is_empty()
    {
        crate::cli_args::serve_host_policy(&bind, &ho.payload.allow_hosts).unwrap_or(hosts)
    } else {
        hosts
    };

    let prep = async {
        let has_file = store.paths().is_some();
        crate::app::startup_trace::mark("store_open", None);
        let yolo = flags.yolo;
        let cfg = match pre_cfg {
            Some(c) => c,
            None => {
                crate::app::config::first_run_config_bootstrap()?;
                let c = crate::app::runtime::resolve_for_process(
                    flags.model.clone(),
                    flags.runtime.clone(),
                    crate::tool::host_runtime::HostProcessKind::Server,
                    crate::app::bundle_registry::installed(),
                )
                .await?
                .with_yolo(yolo);
                crate::app::startup_trace::mark("runtime_resolved", None);
                c
            }
        };
        let sel = cfg.settings.builtin_bundles().clone();
        let settings = crate::app::config::user_settings::SettingsContext::capture(
            cfg.settings.permissions_store(),
            &flags,
        );
        let exclude_recovery: HashSet<SessionId> = adopted
            .as_ref()
            .map(|h| {
                h.payload
                    .pinned_sessions
                    .iter()
                    .chain(h.inherited.iter().flat_map(|(p, _)| &p.pinned_sessions))
                    .copied()
                    .collect()
            })
            .unwrap_or_default();
        let engine =
            crate::app::ServerEngine::build_with_handoff(store.clone(), cfg, &exclude_recovery)
                .await?;
        let mut lock = has_file
            .then(|| {
                paths(&db).map(|paths| DbLock {
                    paths,
                    published: false,
                    owns_control_socket: false,
                })
            })
            .flatten();
        crate::app::startup_trace::mark("engine_built", None);
        let rh = crate::server::RelayHost::new(relay::host_config(&db, &rf));
        if let Some(disc) = lock.as_ref().map(|l| l.paths.discovery.clone()) {
            let hb = rf.relay_heartbeat;
            rh.set_settings_hook(Arc::new(move |s| {
                if let Some(mut d) = read_discovery(&disc) {
                    d.relay = s.map(|s| relay::discovered(s, hb));
                    if let Ok(b) = serde_json::to_vec(&d) {
                        let _ = atomic_write(&disc, &b);
                    }
                }
            }));
        }
        let profile = crate::app::config::state_profile()?;
        let manager = Arc::new(crate::bundle_tooling::manager::BundleManager::new(
            sel,
            profile,
            db.clone(),
        ));
        let mut rt = engine.assemble(|st| {
            st.with_user_settings(settings)
                .with_allowed_hosts(handoff_hosts.clone())
                .with_relay_host(rh.clone())
                .with_instance_id(instance_id.clone())
                .with_server_generation(server_generation)
                .with_draining_peers(draining_peers.clone())
                .with_bundle_control(manager.clone())
                .with_registry_control(manager)
        })?;
        // Attach Tier 1 live reloader control to AppState and start zero-polling file watcher.
        let reloader = reload::ServerReloader::new(
            rt.app_state().clone(),
            rt.provider_manager(),
            rt.catalog_refresh(),
            db.clone(),
            flags,
            rf.clone(),
        );
        reloader.spawn_watcher();
        let reload_control: Arc<dyn crate::server::ServerReloadControl> = reloader;
        rt.app_state()
            .set_reload_control(Arc::clone(&reload_control));
        if yolo {
            eprintln!(
                "hya: --yolo on serve auto-approves ALL tool actions for any client (RCE risk)"
            );
        }
        if let Err(e) = rt.app_state().restore_saved_permissions().await {
            eprintln!("hya: failed to restore saved permission grants ({e})");
        }
        rt.spawn_provider_catalog_refresh(|e| {
            eprintln!("hya: provider catalog refresh failed ({e:#})")
        });
        let (lis, extra, adopted_relay) = if let Some(mut ho) = adopted.take() {
            // Execute any deferred SQLite migrations only after all non-DB initialization
            // (config, bundles, engine assembly, permissions) has succeeded, right before
            // HandoffCommit, so pre-commit failures leave sessions.db untouched.
            if let Err(err) = store.run_pending_migrations().await {
                abort_successor_handoff(ho.stream, &err.to_string()).await;
                return Err(err.into());
            }
            let addr = ho.main_lis.local_addr()?;
            let replacement_url = connect_url(addr);
            send_json_with_fds(
                &mut ho.stream,
                &ControlRequest::HandoffCommit {
                    replacement_url: replacement_url.clone(),
                },
                &[],
            )
            .await?;
            let (ack, _): (ControlResponse, _) = recv_json_with_fds(&mut ho.stream, 0).await?;
            ensure!(
                matches!(ack, ControlResponse::Committed),
                "predecessor did not confirm HandoffCommit: {ack:?}"
            );
            let publisher = rt.app_state().delegated_publisher();
            draining_peers.attach_inherited(ho.inherited, &store, &publisher);
            draining_peers.attach_peer(
                ho.stream,
                ho.payload.old_instance_id,
                ho.payload.drain_url,
                ho.payload.pinned_sessions,
                ho.payload.pinned_ptys,
                store.clone(),
                publisher,
            );
            (ho.main_lis, ho.extra_lis, ho.payload.relay)
        } else {
            let lis = tokio::net::TcpListener::bind(&bind)
                .await
                .context("bind server listener")?;
            let extra = match std::env::var("HYA_GRPC_BIND")
                .ok()
                .filter(|v| !v.is_empty())
            {
                Some(b) => Some(
                    tokio::net::TcpListener::bind(&b)
                        .await
                        .with_context(|| format!("bind HYA_GRPC_BIND={b}"))?,
                ),
                None => None,
            };
            (lis, extra, None)
        };
        let addr = lis.local_addr()?;
        let extra_url = extra
            .as_ref()
            .and_then(|l| l.local_addr().ok())
            .map(|a| format!("http://{a}"));
        let server = crate::server::build(rt.app_state().clone());
        rh.set_service(&server);
        let resumed = rt.resume_interrupted().await?;
        if !resumed.is_empty() {
            eprintln!(
                "hya: restored {} interrupted session turn(s)",
                resumed.len()
            );
        }
        let ctl_listener = if let Some(lock) = lock.as_mut() {
            let ctl = bind_control_socket(&lock.paths.control_socket)?;
            lock.owns_control_socket = true;
            Some(ctl)
        } else {
            None
        };
        let launch = current_launch();
        if let Some(lock) = lock.as_mut() {
            let d = Discovery {
                url: connect_url(addr),
                pid: std::process::id(),
                version: env!("CARGO_PKG_VERSION").into(),
                started_at: unix_ms(),
                generation: server_generation,
                instance_id: Some(instance_id.clone()),
                relay: None,
                allow_hosts: handoff_hosts.extra_hosts(),
                launch: Some(launch.clone()),
            };
            atomic_write(&lock.paths.discovery, &serde_json::to_vec(&d)?)?;
            lock.published = true;
        }
        anyhow::Ok((
            format!("http://{addr}"),
            lis,
            extra,
            extra_url,
            ctl_listener,
            server,
            rt,
            lock,
            rh,
            launch,
            adopted_relay,
            reload_control,
        ))
    }
    .await;
    let (
        url,
        mut main_lis,
        mut extra_lis,
        extra_url,
        ctl_listener,
        server,
        mut rt,
        mut lock,
        rh,
        launch,
        adopted_relay,
        reload_control,
    ) = match prep {
        Ok(p) => p,
        Err(e) => {
            if let Some(ho) = adopted.take() {
                abort_successor_handoff(ho.stream, &e.to_string()).await;
            }
            exit_store
                .drain_and_report_exit(crate::store::EXIT_DRAIN_TIMEOUT)
                .await;
            return Err(e);
        }
    };
    let link = if let Some(relay_ho) = adopted_relay {
        match rh.restore_handoff_state(relay_ho).await {
            Ok(l) => Some(l),
            Err(e) => {
                tracing::warn!(%e, "failed to restore relay connection after handoff");
                None
            }
        }
    } else {
        match relay_settings {
            Some(s) => match rh.connect(s).await {
                Ok(l) => Some(l),
                Err(e) => {
                    rh.stop_remote().await;
                    rh.shutdown().await;
                    drop(lock);
                    rt.drain(ShutdownReason::Stop, || {}).await;
                    let _ = rt.finish_shutdown().await;
                    return Err(e.into());
                }
            },
            None => None,
        }
    };
    if let Err(e) = rh.resume_remote().await {
        tracing::error!(error=%e, "remote access unavailable");
    }
    println!("hya server listening on {url}");
    if let Some(eu) = &extra_url {
        println!("hya grpc listening on {eu}");
    }
    crate::app::startup_trace::mark("backend_listen", Some(&url));
    if let Some(fd) = launch::ready_pipe() {
        let body = lock
            .as_ref()
            .and_then(|l| std::fs::read(&l.paths.discovery).ok())
            .filter(|b| !b.is_empty())
            .unwrap_or_else(|| {
                serde_json::to_vec(&Discovery {
                    url: url.clone(),
                    pid: std::process::id(),
                    version: crate::version::BACKEND_VERSION.into(),
                    started_at: unix_ms(),
                    generation: server_generation,
                    instance_id: Some(instance_id.clone()),
                    relay: None,
                    allow_hosts: Vec::new(),
                    launch: Some(launch.clone()),
                })
                .unwrap_or_default()
            });
        let mut f = std::fs::File::from(fd);
        if !body.is_empty() {
            let _ = f.write_all(&body);
            if !body.ends_with(b"\n") {
                let _ = f.write_all(b"\n");
            }
            let _ = f.flush();
        }
    }
    if let Some(l) = link
        && !rf.relay_quiet_link
    {
        relay::print_link(&l.to_secret_string());
    }

    // Spawn SIGUSR1 Tier 1 live-reload listener on Unix (preserving SIGHUP shutdown semantics).
    #[cfg(unix)]
    let _usr1_task = {
        let rc = Arc::clone(&reload_control);
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
            .ok()
            .map(|mut sig| {
                rt.app_state().spawn_background_until_drained(async move {
                    while sig.recv().await.is_some() {
                        if let Err(err) = rc.reload_server(None, false).await {
                            tracing::warn!(error = %err.message(), "SIGUSR1 Tier 1 reload failed");
                        }
                    }
                })
            })
    };

    // Spawn control socket acceptor forwarding HandoffPrepare requests to the main loop.
    enum CtlEvent {
        HandoffPrepare {
            stream: UnixStream,
            protocol_version: u32,
            min_protocol_version: Option<u32>,
            max_protocol_version: Option<u32>,
            event_codec_version: u32,
            migration_class: MigrationCompat,
            schema_version: i64,
            successor_version: String,
            successor_instance_id: String,
            successor_tui_build_id: String,
            successor_tui_web_build_id: String,
            capabilities: Vec<String>,
        },
    }
    let (ctl_tx, mut ctl_rx) = mpsc::channel::<CtlEvent>(4);
    let ctl_stop = CancellationToken::new();
    let _ctl_task = ctl_listener.map(|ctl_lis| {
        let rc = Arc::clone(&reload_control);
        let st = rt.app_state().clone();
        let stop = ctl_stop.clone();
        let tx = ctl_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    res = ctl_lis.accept() => match res {
                        Ok((mut stream, _)) => {
                            if let Err(err) = verify_peer_uid(&stream) {
                                tracing::warn!(%err, "rejected control socket peer");
                                continue;
                            }
                            let rc = Arc::clone(&rc);
                            let st = st.clone();
                            let tx = tx.clone();
                            tokio::spawn(async move {
                                let (req, _): (ControlRequest, _) = match recv_json_with_fds(&mut stream, 0).await {
                                    Ok(v) => v,
                                    Err(_) => return,
                                };
                                match req {
                                    ControlRequest::Status => {
                                        let pinned = st.pinned_session_count();
                                        let resp = ControlResponse::Status {
                                            pid: std::process::id(),
                                            instance_id: st.instance_id().to_owned(),
                                            version: env!("CARGO_PKG_VERSION").into(),
                                            generation: st.server_generation(),
                                            draining: st.is_draining(),
                                            pinned_sessions: pinned,
                                            update_frozen: rc.is_update_frozen(),
                                            event_codec_version: SessionStore::EVENT_CODEC_VERSION,
                                            schema_version: SessionStore::compiled_schema_version(),
                                            tui_web_build_id: st.tui_web_build_id(),
                                            capabilities: advertised_capabilities(),
                                        };
                                        let _ = send_json_with_fds(&mut stream, &resp, &[]).await;
                                    }
                                    ControlRequest::UpdateFreeze { ttl_secs } => {
                                        let effective_ttl =
                                            rc.freeze_updates(Duration::from_secs(ttl_secs));
                                        let _ = send_json_with_fds(
                                            &mut stream,
                                            &ControlResponse::Frozen {
                                                ttl_secs: effective_ttl,
                                            },
                                            &[],
                                        )
                                        .await;
                                    }
                                    ControlRequest::UpdateThaw => {
                                        rc.thaw_updates();
                                        let _ = send_json_with_fds(
                                            &mut stream,
                                            &ControlResponse::Thawed,
                                            &[],
                                        )
                                        .await;
                                    }
                                    ControlRequest::Reload { directory, binary } => {
                                        let resp = match rc.reload_server(directory, binary).await {
                                            Ok(r) => ControlResponse::Reloaded(ControlReloadSummary {
                                                generation: r.generation,
                                                instance_id: r.instance_id,
                                                version: r.version,
                                                tui_build_id: r.tui_build_id,
                                                tui_web_build_id: st.tui_web_build_id(),
                                                errors: r
                                                    .errors
                                                    .into_iter()
                                                    .map(|e| {
                                                        if e.bundle_id.is_empty() {
                                                            e.message
                                                        } else {
                                                            format!("{}: {}", e.bundle_id, e.message)
                                                        }
                                                    })
                                                    .collect(),
                                            }),
                                            Err(err) => ControlResponse::Error {
                                                code: "reload_failed".into(),
                                                message: err.message().to_owned(),
                                            },
                                        };
                                        let _ = send_json_with_fds(&mut stream, &resp, &[]).await;
                                    }
                                    ControlRequest::HandoffPrepare {
                                        protocol_version,
                                        min_protocol_version,
                                        max_protocol_version,
                                        event_codec_version,
                                        migration_class,
                                        schema_version,
                                        successor_version,
                                        successor_instance_id,
                                        successor_tui_build_id,
                                        successor_tui_web_build_id,
                                        capabilities,
                                        ..
                                    } => {
                                        if st.is_draining() {
                                            reply_error(&mut stream, "already_draining", "server is already draining".into()).await;
                                            return;
                                        }
                                        let _ = tx
                                            .send(CtlEvent::HandoffPrepare {
                                                stream,
                                                protocol_version,
                                                min_protocol_version,
                                                max_protocol_version,
                                                event_codec_version,
                                                migration_class,
                                                schema_version,
                                                successor_version,
                                                successor_instance_id,
                                                successor_tui_build_id,
                                                successor_tui_web_build_id,
                                                capabilities,
                                            })
                                            .await;
                                    }
                                    ControlRequest::HandoffCommit { .. }
                                    | ControlRequest::HandoffAbort { .. } => {
                                        reply_error(&mut stream, "invalid_state", "unexpected handoff control message".into()).await;
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(%err, "control socket accept failed");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        })
    });

    let stop_path = lock.as_ref().map(|l| l.paths.stop.clone());
    let mut drain_conns: Vec<crate::server::ActiveServerConns> = Vec::new();
    let mut handed_off_client: Option<(Arc<DrainClient>, tokio::net::TcpListener)> = None;

    // Main serve loop: supports returning to serving on HandoffAbort, or transitioning to
    // draining mode on HandoffCommit!
    loop {
        let handoff_pause = CancellationToken::new();
        let pause_main = handoff_pause.clone();
        let pause_extra = handoff_pause.clone();
        let stopping = CancellationToken::new();
        let stop_main = stopping.clone();
        let stop_extra = stopping.clone();

        let extra_task = extra_lis.take().map(|l| {
            let sv = server.clone();
            tokio::spawn(async move {
                sv.serve_with_handoff(l, async move { stop_extra.cancelled().await }, async move {
                    pause_extra.cancelled().await
                })
                .await
            })
        });

        let main_task = {
            let sv = server.clone();
            tokio::spawn(async move {
                sv.serve_with_handoff(
                    main_lis,
                    async move { stop_main.cancelled().await },
                    async move { pause_main.cancelled().await },
                )
                .await
            })
        };

        enum LoopBreak {
            Signal,
            Handoff(CtlEvent),
        }

        let brk = tokio::select! {
            biased;
            _ = signals.recv_sig() => {
                ctl_stop.cancel();
                let reason = stop_path
                    .as_ref()
                    .and_then(|p| {
                        let v: Value = serde_json::from_slice(&std::fs::read(p).ok()?).ok()?;
                        if v["pid"].as_u64() != Some(u64::from(std::process::id())) {
                            return None;
                        }
                        let _ = std::fs::remove_file(p);
                        ShutdownReason::parse(v["reason"].as_str()?)
                    })
                    .unwrap_or(ShutdownReason::Signal);
                draining_peers.shutdown().await;
                rt.drain(reason, || stopping.cancel()).await;
                LoopBreak::Signal
            }
            Some(ev) = ctl_rx.recv() => {
                handoff_pause.cancel();
                LoopBreak::Handoff(ev)
            }
        };

        let main_outcome = main_task.await?;
        let extra_outcome = match extra_task {
            Some(t) => Some(t.await?),
            None => None,
        };

        match brk {
            LoopBreak::Signal => {
                break;
            }
            LoopBreak::Handoff(CtlEvent::HandoffPrepare {
                mut stream,
                protocol_version,
                min_protocol_version,
                max_protocol_version,
                event_codec_version,
                migration_class,
                schema_version,
                successor_version,
                successor_instance_id,
                successor_tui_build_id,
                successor_tui_web_build_id,
                capabilities,
            }) => {
                let (cur_main, cur_main_conns) = match main_outcome {
                    ServeOutcome::HandedOff { listener, conns } => (listener, conns),
                    ServeOutcome::Stopped => break,
                };
                drain_conns.push(cur_main_conns);
                let mut cur_extra = match extra_outcome {
                    Some(ServeOutcome::HandedOff { listener, conns }) => {
                        drain_conns.push(conns);
                        Some(listener)
                    }
                    _ => None,
                };

                let Some(negotiated_protocol_version) = negotiate_protocol_version(
                    protocol_version,
                    min_protocol_version,
                    max_protocol_version,
                ) else {
                    reply_error(&mut stream, "protocol_mismatch", format!(
                                "unsupported handoff protocol {protocol_version} (supported {HANDOFF_MIN_PROTOCOL_VERSION}..={HANDOFF_MAX_PROTOCOL_VERSION})"
                            )).await;
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                };
                let negotiated_capabilities = negotiate_capabilities(&capabilities);
                if schema_version < SessionStore::compiled_schema_version() {
                    reply_error(
                        &mut stream,
                        "schema_downgrade",
                        format!(
                            "successor schema {schema_version} is older than running schema {}",
                            SessionStore::compiled_schema_version()
                        ),
                    )
                    .await;
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                }

                // Fast pre-quiesce compatibility gate: reject breaking schema migrations or
                // event codec downgrades while active sessions are pinned, while allowing
                // zero-downtime FD handoff when pinned_sessions is empty.
                let pre_pinned = rt
                    .app_state()
                    .session_runs()
                    .collect_pinned_sessions()
                    .await;
                let inherited_pinned_count = draining_peers.pinned_session_count();
                let pre_total_pinned = pre_pinned.len() + inherited_pinned_count;
                if let Some((code, message)) = drain_required(
                    migration_class,
                    schema_version,
                    event_codec_version,
                    pre_total_pinned,
                ) {
                    reply_error(&mut stream, code, message).await;
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                }

                let Some(owner) = rt.owner_run_id() else {
                    reply_error(
                        &mut stream,
                        "no_owner",
                        "server does not hold a runtime owner claim".into(),
                    )
                    .await;
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                };

                let suspended = draining_peers.suspend_for_handoff().await;
                let resume_after_abort = |peers| {
                    let publisher = rt.app_state().delegated_publisher();
                    draining_peers.attach_inherited(peers, rt.store(), &publisher);
                };
                if suspended.len() + 1 + usize::from(cur_extra.is_some()) > MAX_HANDOFF_FDS {
                    resume_after_abort(suspended);
                    reply_error(
                        &mut stream,
                        "too_many_peers",
                        "too many draining peers to transfer".into(),
                    )
                    .await;
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                }
                let quiesce_guard = match rt.store().quiesce_for_handoff(owner).await {
                    Ok(g) => g,
                    Err(err) => {
                        reply_error(&mut stream, "quiesce_failed", err.to_string()).await;
                        resume_after_abort(suspended);
                        main_lis = cur_main;
                        extra_lis = cur_extra;
                        continue;
                    }
                };

                let drain_lis = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
                    Ok(l) => l,
                    Err(err) => {
                        let _ = quiesce_guard.abort();
                        reply_error(&mut stream, "drain_bind_failed", err.to_string()).await;
                        resume_after_abort(suspended);
                        main_lis = cur_main;
                        extra_lis = cur_extra;
                        continue;
                    }
                };
                let drain_url = connect_url(drain_lis.local_addr()?);
                let pinned_sessions = rt
                    .app_state()
                    .session_runs()
                    .collect_pinned_sessions()
                    .await;
                let total_pinned = pinned_sessions.len()
                    + suspended
                        .iter()
                        .map(|(meta, _)| meta.pinned_sessions.len())
                        .sum::<usize>();
                if let Some((code, message)) = drain_required(
                    migration_class,
                    schema_version,
                    event_codec_version,
                    total_pinned,
                ) {
                    let _ = quiesce_guard.abort();
                    reply_error(&mut stream, code, message).await;
                    resume_after_abort(suspended);
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                }
                let pinned_ptys = rt.app_state().active_pty_ids().await;
                let mut fds = vec![cur_main.as_raw_fd()];
                let mut fd_kinds = vec![HandoffFdKind::MainListener];
                if let Some(ex) = &cur_extra {
                    fds.push(ex.as_raw_fd());
                    fd_kinds.push(HandoffFdKind::GrpcListener);
                }
                let mut inherited_peers = Vec::new();
                for (meta, socket) in &suspended {
                    fds.push(socket.as_raw_fd());
                    fd_kinds.push(HandoffFdKind::DrainPeer {
                        instance_id: meta.instance_id.clone(),
                    });
                    inherited_peers.push(meta.clone());
                }
                let payload = HandoffPayload {
                    inherited_peers,
                    db: db.clone(),
                    main_url: url.clone(),
                    grpc_url: extra_url.clone(),
                    old_instance_id: rt.app_state().instance_id().to_owned(),
                    old_generation: rt.app_state().server_generation(),
                    drain_url: drain_url.clone(),
                    allow_hosts: handoff_hosts.extra_hosts(),
                    launch: Some(launch.clone()),
                    relay: rh.export_handoff_state(),
                    pinned_sessions: pinned_sessions.clone(),
                    pinned_ptys: pinned_ptys.clone(),
                    old_event_codec_version: SessionStore::EVENT_CODEC_VERSION,
                };
                if send_json_with_fds(
                    &mut stream,
                    &ControlResponse::HandoffAccepted {
                        fd_kinds,
                        payload: Box::new(payload),
                        negotiated_protocol_version,
                        negotiated_capabilities,
                    },
                    &fds,
                )
                .await
                .is_err()
                {
                    let _ = quiesce_guard.abort();
                    resume_after_abort(suspended);
                    main_lis = cur_main;
                    extra_lis = cur_extra;
                    continue;
                }

                // Wait up to 30s for successor HandoffCommit or HandoffAbort.
                let decision = tokio::time::timeout(
                    Duration::from_secs(30),
                    recv_json_with_fds::<ControlRequest>(&mut stream, 0),
                )
                .await;
                match decision {
                    Ok(Ok((ControlRequest::HandoffCommit { replacement_url }, _))) => {
                        // Release ownership of discovery & control socket files BEFORE committing
                        // so exiting $G_{old}$ NEVER deletes $G_{new}$'s files.
                        if let Some(l) = lock.as_mut() {
                            l.published = false;
                            l.owns_control_socket = false;
                        }
                        ctl_stop.cancel();
                        rh.stop_remote().await;
                        rh.disconnect_control_keep_streams().await;
                        // Trigger Hyper graceful_shutdown on inherited listeners' connections
                        // BEFORE confirming commit: this immediately sends FIN on idle HTTP/1.1
                        // keep-alive sockets so pooled clients reconnect to $G_{new}$ cleanly,
                        // while keeping active SSE streams and in-flight requests alive.
                        for c in &drain_conns {
                            c.begin_shutdown();
                        }
                        tokio::task::yield_now().await;
                        // Keep the routing table available until the retiring
                        // connections have been told to stop accepting polls.
                        draining_peers.commit_handoff_drop(suspended);
                        let _ =
                            send_json_with_fds(&mut stream, &ControlResponse::Committed, &[]).await;
                        // Drop our copy of the transferred listeners now that $G_{new}$ holds them.
                        drop(cur_main);
                        drop(cur_extra.take());

                        let handler = Arc::new(ServerDrainHandler {
                            state: rt.app_state().clone(),
                            client: std::sync::OnceLock::new(),
                        });
                        let drain_client = DrainClient::start(
                            stream,
                            pinned_sessions.into_iter().collect(),
                            pinned_ptys.into_iter().collect(),
                            Arc::clone(&handler) as Arc<dyn DrainControlHandler>,
                        );
                        let _ = handler.client.set(Arc::clone(&drain_client));
                        quiesce_guard
                            .commit(Arc::clone(&drain_client) as Arc<dyn DelegatedWriteTransport>)
                            .await;
                        rt.app_state().mark_draining(
                            drain_url.clone(),
                            replacement_url.clone(),
                            drain_client.clone(),
                        );
                        rt.app_state().notify_server_generation_available(
                            hya_api::v2::ServerGenerationAvailable {
                                instance_id: successor_instance_id,
                                version: successor_version,
                                url: replacement_url,
                                drain_url,
                                tui_build_id: successor_tui_build_id,
                                current_process_draining: true,
                                tui_web_build_id: successor_tui_web_build_id,
                            },
                        );
                        handed_off_client = Some((drain_client, drain_lis));
                        break;
                    }
                    _ => {
                        // Rollback cleanly and resume accepting on our listeners.
                        let _ = quiesce_guard.abort();
                        let _ =
                            send_json_with_fds(&mut stream, &ControlResponse::Aborted, &[]).await;
                        resume_after_abort(suspended);
                        main_lis = cur_main;
                        extra_lis = cur_extra;
                        continue;
                    }
                }
            }
        }
    }

    // If committed to draining mode, keep serving pinned sessions on `drain_lis` + existing
    // connections until `drain_client.wait_until_drained()` resolves (or SIGTERM arrives).
    if let Some((drain_client, drain_lis)) = handed_off_client {
        let drain_stop = CancellationToken::new();
        let drain_stop_s = drain_stop.clone();
        let sv = server.clone();
        let drain_srv = tokio::spawn(async move {
            sv.serve(drain_lis, async move { drain_stop_s.cancelled().await })
                .await;
        });
        tokio::select! {
            () = drain_client.wait_until_drained() => {}
            _ = signals.recv_sig() => {}
        }
        rt.drain(ShutdownReason::Upgrade, || drain_stop.cancel())
            .await;
        let _ = drain_srv.await;
    }

    for conns in drain_conns {
        conns.shutdown().await;
    }
    rh.stop_remote().await;
    rh.shutdown().await;
    drop(lock);
    rt.finish_shutdown().await.context("shutdown runtime")
}

pub(crate) async fn cmd_server_action(
    action: ServerCommand,
    db: String,
    flags: crate::app::RunFlags,
) -> Result<()> {
    let prepare = async |allow: &[String], relay, inherit: bool| {
        let mut hosts = crate::cli_args::allow_host_names(allow)?;
        let mut rf = relay::absolutize(relay)?;
        relay::settings(&rf)?;
        let asked = !hosts.is_empty();
        let mut has_old = false;
        if inherit {
            let old = running(&db).await;
            rf = relay::restart_flags(rf, old.as_ref().and_then(|d| d.relay.as_ref()));
            has_old = old.is_some();
            if !asked && let Some(old) = old {
                hosts = old.allow_hosts;
            }
        }
        anyhow::Ok((hosts, rf, asked, has_old))
    };
    let do_stop = async |t: u64, force: bool, quiet: bool, reason: ShutdownReason| {
        let line = match stop(&db, Duration::from_secs(t), force, reason).await? {
            None => format!("no hya server is running on {db}"),
            Some((pid, k)) => format!(
                "{} hya server pid {pid} (db {db}){}",
                if k { "killed" } else { "stopped" },
                if reason == ShutdownReason::Stop {
                    "\nconnected TUIs stay disconnected until /reconnect, or until a new hya client starts the next server"
                } else {
                    ""
                }
            ),
        };
        if quiet {
            eprintln!("{line}");
        } else {
            println!("{line}");
        }
        anyhow::Ok(())
    };
    match action {
        ServerCommand::Run { .. } | ServerCommand::List(_) => unreachable!(),
        ServerCommand::Start { .. } | ServerCommand::Restart { .. } => {
            let (json, allow_host, rf, restart) = match action {
                ServerCommand::Start {
                    json,
                    allow_host,
                    relay,
                } => (json, allow_host, relay, None),
                ServerCommand::Restart {
                    json,
                    force,
                    timeout,
                    allow_host,
                    relay,
                } => (json, allow_host, relay, Some((force, timeout))),
                _ => unreachable!(),
            };
            let (hosts, rf, asked_hosts, _) = prepare(&allow_host, rf, restart.is_some()).await?;
            let _ = crate::app::builtin_selection_for(
                flags.runtime.bare,
                flags.runtime.bundles.as_deref(),
            )?;
            let spec = DaemonSpec {
                db: db.clone(),
                flags,
                allow_hosts: hosts,
                exe: crate::install_layout::active_bin_hya()?,
            };
            if let Some((force, timeout)) = restart {
                do_stop(timeout, force, json, ShutdownReason::Restart).await?;
            }
            let r = start_with_relay(&spec, &rf, START_WAIT).await?;
            if json {
                let mut v = ready_json(&r, &db);
                if restart.is_some() {
                    v["restarted"] = json!(true);
                }
                println!("{v}");
            } else if r.started {
                let log = log_path(&db).map_or_else(String::new, |p| p.display().to_string());
                println!(
                    "started hya server pid {} at {} (db {db}, log {log})",
                    r.discovery.pid, r.discovery.url
                );
            } else {
                println!(
                    "hya server pid {} already running at {} (hya {}, db {db})",
                    r.discovery.pid, r.discovery.url, r.discovery.version
                );
            }
            if let Some(n) = version_note(&r.discovery) {
                eprintln!("{n}");
            }
            if restart.is_none() && asked_hosts && !r.started {
                eprintln!(
                    "hya: a server was already running; --allow-host was not applied (use `hya server restart --allow-host …`)"
                );
            }
            if rf.relay.is_some() {
                if !r.started {
                    eprintln!(
                        "hya: a server was already running; --relay was not applied (use `hya relay connect <url>`)"
                    );
                } else {
                    match relay::call(
                        &r.discovery.url,
                        reqwest::Method::GET,
                        "/v2/relay/link",
                        None,
                    )
                    .await
                    {
                        Ok(v) => relay::print_link(v["link"].as_str().unwrap_or("")),
                        Err(e) => eprintln!("hya: could not read the relay link ({e:#})"),
                    }
                }
            }
        }
        ServerCommand::Stop { force, timeout } => {
            do_stop(timeout, force, false, ShutdownReason::Stop).await?
        }
        ServerCommand::Reload {
            json,
            binary,
            directory,
        } => {
            let p = paths(&db)
                .with_context(|| format!("in-memory database `{db}` has no running daemon"))?;
            ensure!(
                p.control_socket.exists(),
                "no hot-reloadable hya server is running on {db} (missing {})",
                p.control_socket.display()
            );
            let dir_str = directory.map(|d| d.to_string_lossy().into_owned());
            let resp = send_control_request(
                &p.control_socket,
                &ControlRequest::Reload {
                    directory: dir_str,
                    binary,
                },
                Duration::from_secs(30),
            )
            .await?;
            match resp {
                ControlResponse::Reloaded(summary) => {
                    if json {
                        println!("{}", serde_json::to_string(&summary)?);
                    } else {
                        println!(
                            "reloaded hya server generation {} (instance {}, hya {})",
                            summary.generation, summary.instance_id, summary.version
                        );
                        for err in &summary.errors {
                            eprintln!("hya reload warning: {err}");
                        }
                    }
                }
                ControlResponse::Error { code, message } => {
                    bail!("server reload failed ({code}): {message}");
                }
                other => bail!("unexpected server reload response: {other:?}"),
            }
        }
        ServerCommand::Upgrade {
            json,
            exe,
            timeout,
            allow_host,
            relay,
        } => {
            let (hosts, rf, _, has_old) = prepare(&allow_host, relay, true).await?;
            let exe_path = match exe {
                Some(p) => p,
                None => crate::install_layout::active_bin_hya()?,
            };
            let spec = DaemonSpec {
                db: db.clone(),
                flags,
                allow_hosts: hosts,
                exe: exe_path,
            };
            let wait = Duration::from_secs(timeout.max(5));
            let r = if has_old {
                match upgrade_with_relay(&spec, &rf, wait).await? {
                    Some(ready) => ready,
                    None => {
                        // Legacy daemon without `<db>.server.ctl.sock`: fall back to restart.
                        do_stop(timeout, false, json, ShutdownReason::Restart).await?;
                        start_with_relay(&spec, &rf, wait).await?
                    }
                }
            } else {
                start_with_relay(&spec, &rf, wait).await?
            };
            if json {
                let mut v = ready_json(&r, &db);
                v["upgraded"] = json!(true);
                v["generation"] = json!(r.discovery.generation);
                v["instanceId"] = json!(r.discovery.instance_id);
                println!("{v}");
            } else {
                println!(
                    "upgraded hya server to pid {} generation {} at {} (hya {}, db {db})",
                    r.discovery.pid, r.discovery.generation, r.discovery.url, r.discovery.version
                );
            }
        }
        ServerCommand::Status(jf) => {
            let Some(f) = running(&db).await else {
                match holder(&db)? {
                    Some(b) => eprintln!(
                        "hya server pid {} holds {db} but does not answer (starting or stopping)",
                        pid_text(b.holder_pid)
                    ),
                    None => eprintln!("no hya server is running on {db}"),
                }
                std::process::exit(1);
            };
            let up = Duration::from_millis(unix_ms().saturating_sub(f.started_at));
            let log = log_path(&db).map(|p| p.to_string_lossy().into_owned());
            if jf.json {
                println!(
                    "{}",
                    json!({"url": f.url, "pid": f.pid, "version": f.version, "startedAt": f.started_at, "uptimeMs": u64::try_from(up.as_millis()).unwrap_or(u64::MAX), "db": db, "log": log, "relay": f.relay, "allowHosts": f.allow_hosts})
                );
            } else {
                println!(
                    "hya server pid {} running at {}\n  version  {}\n  db       {db}\n  uptime   {}",
                    f.pid,
                    f.url,
                    f.version,
                    human_duration(up)
                );
                if let Some(l) = log {
                    println!("  log      {l}");
                }
                if let Some(r) = &f.relay {
                    println!(
                        "  relay    {} (`hya relay status` for the connection)",
                        r.proxy_url
                    );
                }
                if !f.allow_hosts.is_empty() {
                    println!("  hosts    {}", f.allow_hosts.join(", "));
                }
            }
            if let Some(n) = version_note(&f) {
                eprintln!("{n}");
            }
        }
        ServerCommand::Logs { follow, lines } => {
            let path = log_path(&db)
                .with_context(|| format!("in-memory database `{db}` has no server log file"))?;
            ensure!(
                path.is_file(),
                "no server log file found at {} (start the daemon with `hya server start`)",
                path.display()
            );
            let (out, mut pos) = tail_lines(&mut std::fs::File::open(&path)?, lines)?;
            crate::cli_io::write_stdout_ok(&out, "write server log output")?;
            if !follow {
                return Ok(());
            }
            let (mut sigs, mut tick) = (
                Signals::install()?,
                tokio::time::interval(Duration::from_millis(200)),
            );
            loop {
                tokio::select! {
                    _ = sigs.recv_sig() => break,
                    _ = tick.tick() => {
                        let Ok(mut f) = std::fs::File::open(&path) else { continue };
                        let len = f.metadata().map_or(0, |m| m.len());
                        if len < pos { pos = 0; }
                        if len > pos {
                            let _ = f.seek(SeekFrom::Start(pos));
                            let mut buf = Vec::new();
                            if f.read_to_end(&mut buf).is_ok() && !buf.is_empty() {
                                if std::io::stdout().lock().write_all(&buf).is_err() { break; }
                                let _ = std::io::stdout().flush();
                                pos += buf.len() as u64;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// The last `n` lines of `f`, each ending in a newline, and the length read.
/// Reads backward from the end, so a long-lived log is not loaded whole.
fn tail_lines(f: &mut std::fs::File, n: usize) -> std::io::Result<(Vec<u8>, u64)> {
    const BLOCK: u64 = 64 * 1024;
    let len = f.metadata()?.len();
    let (mut start, mut buf, mut newlines) = (len, Vec::new(), 0);
    // More than `n` newlines guarantee `n` whole lines after the first one.
    while start > 0 && newlines <= n {
        let step = start.min(BLOCK);
        start -= step;
        let mut block = vec![0; usize::try_from(step).map_err(std::io::Error::other)?];
        f.seek(SeekFrom::Start(start))?;
        f.read_exact(&mut block)?;
        newlines += block.iter().filter(|&&b| b == b'\n').count();
        block.extend_from_slice(&buf);
        buf = block;
    }
    let mut out = Vec::new();
    if n > 0 && !buf.is_empty() {
        let text = buf.strip_suffix(b"\n").unwrap_or(&buf);
        let segs: Vec<&[u8]> = text.split(|&b| b == b'\n').collect();
        for l in &segs[segs.len().saturating_sub(n)..] {
            out.extend_from_slice(l);
            out.push(b'\n');
        }
    }
    Ok((out, len))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn tail_lines_reads_only_the_end_and_matches_a_whole_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let body: String = (0..20_000).map(|i| format!("line {i}\n")).collect();
        for text in ["", "a", "a\n", "a\nb", "\n\n", body.as_str()] {
            std::fs::write(&path, text).unwrap();
            for n in [0, 1, 2, 3, 500, 30_000] {
                let (out, len) = tail_lines(&mut std::fs::File::open(&path).unwrap(), n).unwrap();
                let all: Vec<&str> = text.lines().collect();
                let want: String = all[all.len().saturating_sub(n)..]
                    .iter()
                    .map(|l| format!("{l}\n"))
                    .collect();
                assert_eq!(
                    (String::from_utf8(out).unwrap(), len),
                    (want, text.len() as u64)
                );
            }
        }
    }

    #[test]
    fn open_log_restricts_regular_and_rotated_logs_while_preserving_fifo_sinks() {
        use std::os::unix::ffi::OsStrExt as _;
        use std::os::unix::fs::PermissionsExt as _;

        let root = tempfile::tempdir().unwrap();

        // 1. Non-regular FIFO sink permissions are preserved.
        {
            let dir = root.path().join("fifo");
            std::fs::create_dir_all(&dir).unwrap();
            let sink = dir.join("sink");
            let fifo = std::ffi::CString::new(sink.as_os_str().as_bytes()).unwrap();
            // SAFETY: fifo is a valid, NUL-terminated path in the test directory.
            assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
            std::fs::set_permissions(&sink, std::fs::Permissions::from_mode(0o666)).unwrap();
            let _reader = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&sink)
                .unwrap();
            let path = dir.join("hya.log");
            std::os::unix::fs::symlink(&sink, &path).unwrap();

            let mut log = open_log(&path).unwrap();
            log.write_all(b"entry\n").unwrap();
            assert_eq!(log.metadata().unwrap().permissions().mode() & 0o777, 0o666);
        }

        // 2. Previously rotated hya.log.1 permissions are restricted to 0600.
        {
            let dir = root.path().join("prev-rotated");
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("hya.log");
            let rotated = dir.join("hya.log.1");
            std::fs::write(&path, b"current").unwrap();
            std::fs::write(&rotated, b"legacy").unwrap();
            std::fs::set_permissions(&rotated, std::fs::Permissions::from_mode(0o644)).unwrap();

            open_log(&path).unwrap();
            assert_eq!(
                std::fs::metadata(&rotated).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(std::fs::read(&rotated).unwrap(), b"legacy");
        }

        // 3. Existing regular logs are restricted to 0600, including across >4 MiB rotation.
        {
            let dir = root.path().join("rotate");
            std::fs::create_dir_all(&dir).unwrap();
            for (name, len) in [
                ("sessions.db.server.log", 20),
                ("hya.log", 4 * 1024 * 1024 + 1),
            ] {
                let path = dir.join(name);
                let original = std::fs::File::create(&path).unwrap();
                original.set_len(len).unwrap();
                original
                    .set_permissions(std::fs::Permissions::from_mode(0o644))
                    .unwrap();

                let mut log = open_log(&path).unwrap();
                let metadata = log.metadata().unwrap();
                assert_eq!(metadata.permissions().mode() & 0o777, 0o600, "{name}");
                if name == "hya.log" {
                    assert_eq!(metadata.len(), 0);
                    let rotated = std::fs::metadata(dir.join("hya.log.1")).unwrap();
                    assert_eq!(rotated.len(), len);
                    assert_eq!(rotated.permissions().mode() & 0o777, 0o600);
                } else {
                    assert_eq!(metadata.len(), len);
                }
                log.write_all(b"new entry\n").unwrap();
            }
        }
    }

    #[tokio::test]
    async fn handoff_poll_resumes_legacy_writer_before_waiting_for_an_inherited_turn() {
        use crate::daemon_handoff::InheritedDrainPeer;
        use std::sync::atomic::{AtomicBool, Ordering};

        let root = tempfile::tempdir().unwrap();
        let ctl = root.path().join("ctl");
        let listener = tokio::net::UnixListener::bind(&ctl).unwrap();
        let owner = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let drain_url = connect_url(owner.local_addr().unwrap());
        let busy = Arc::new(AtomicBool::new(true));
        let running = Arc::clone(&busy);
        let session = SessionId::new();
        let app = axum::Router::new().route(
            &format!("/v2/sessions/{session}"),
            axum::routing::get(move || async move {
                axum::Json(json!({"busy": running.load(Ordering::SeqCst)}))
            }),
        );
        let http = tokio::spawn(async move { axum::serve(owner, app).await.unwrap() });
        let predecessor = async {
            let main = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (peer, _other) = UnixStream::pair().unwrap();
            let payload = HandoffPayload {
                inherited_peers: vec![InheritedDrainPeer {
                    instance_id: "g0".into(),
                    drain_url,
                    pinned_sessions: vec![session],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let offer = ControlResponse::HandoffAccepted {
                payload: Box::new(payload),
                fd_kinds: vec![
                    HandoffFdKind::MainListener,
                    HandoffFdKind::DrainPeer {
                        instance_id: "g0".into(),
                    },
                ],
                negotiated_protocol_version: HANDOFF_PROTOCOL_VERSION,
                negotiated_capabilities: vec!["rehome_peers".into()],
            };
            for first in [true, false] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (req, _) = recv_json_with_fds::<ControlRequest>(&mut stream, 0)
                    .await
                    .unwrap();
                assert!(matches!(req, ControlRequest::HandoffPrepare { .. }));
                send_json_with_fds(&mut stream, &offer, &[main.as_raw_fd(), peer.as_raw_fd()])
                    .await
                    .unwrap();
                if first {
                    let (req, _) = recv_json_with_fds::<ControlRequest>(&mut stream, 0)
                        .await
                        .unwrap();
                    assert!(matches!(req, ControlRequest::HandoffAbort { .. }));
                    // G0's final delegated write can only complete after abort.
                    busy.store(false, Ordering::SeqCst);
                }
            }
        };
        let successor = perform_successor_handoff_prepare(&ctl, ":memory:", "g2", "", "");
        let (adopted, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(successor, predecessor)
        })
        .await
        .unwrap();
        assert_eq!(adopted.unwrap().inherited[0].0.pinned_sessions, [session]);
        http.abort();
    }

    #[tokio::test]
    async fn lock_paths_probe_and_ready_pipe() {
        assert!(paths("").is_none() && paths(":memory:").is_none());
        assert_eq!(
            connect_url("0.0.0.0:80".parse().unwrap()),
            "http://127.0.0.1:80"
        );
        assert_eq!(connect_url("[::]:80".parse().unwrap()), "http://[::1]:80");
        assert_eq!(human_duration(Duration::from_secs(3_725)), "1h 2m");
        assert!(!crate::discovery::probe("not a url", Duration::from_secs(1)).await);
        let spec = DaemonSpec {
            db: String::new(),
            flags: Default::default(),
            allow_hosts: Vec::new(),
            exe: PathBuf::from("/no/hya"),
        };
        assert!(
            start(&spec, Duration::from_millis(10))
                .await
                .unwrap_err()
                .to_string()
                .contains("--db")
        );
    }

    #[test]
    fn discovery_deserializes_legacy_records_and_roundtrips_launch() {
        let legacy: Discovery = serde_json::from_str(
            r#"{"url":"http://127.0.0.1:8080","pid":42,"version":"0.59.2","startedAt":1}"#,
        )
        .unwrap();
        assert_eq!(legacy.launch, None);
        assert!(legacy.allow_hosts.is_empty());

        let with_launch = Discovery {
            launch: Some(DiscoveredLaunch {
                profile_source: ProfileLaunchSource::Cli,
                explicit_profile: Some("auto".into()),
                config: Some(PathBuf::from("/tmp/hya/config.toml")),
            }),
            ..legacy
        };
        let encoded = serde_json::to_string(&with_launch).unwrap();
        let decoded: Discovery = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, with_launch);
    }
}
