//! Consolidated server runtime: infra, host guard, ephemeral reaper, run registry, busy index, state.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request};
use axum::http::{Extensions, HeaderMap, HeaderValue, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use hya_api::error::Code;
use hya_api::v2::TurnInfo;
use hya_native_v3_wire::domain::{
    Event, EventSeq, FinishCause, MessageId, ProjectId, Projection, SessionId,
};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Notify, RwLock, Semaphore, broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower::{Layer as _, ServiceExt as _};

use crate::app::config::user_settings::SettingsContext;
use crate::app::{PersistentAgentModelControl, ProviderManager};
use crate::bundle_tooling::admin::BundleManager;
use crate::core_kernel::CoreError;
use crate::engine::{
    AgentSpec, DRAIN_DEADLINE, SessionActivity, SessionActivityObserver, SessionEngine,
    TurnDrainReport,
};
use crate::server::relay_host::RelayHost;
use crate::server::v2::{ApiError, V2Error, V2Grpc};
use crate::server::{
    EmptyMcpControl, McpControl, PermissionsControl, lock, pending, str_enum, v2, with_lock,
};
use crate::store::{SessionPlacementChange, SessionPlacementObserver, SessionStore, StoreError};
use crate::tool::{AskRequest, QuestionRequest};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Local,
    Relay,
}
impl Origin {
    #[must_use]
    pub(crate) fn of(ext: &Extensions) -> Self {
        ext.get::<Self>().copied().unwrap_or(Self::Local)
    }
}

str_enum! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum ShutdownReason {
        Stop => "stop",
        Restart => "restart",
        Signal => "signal",
        Upgrade => "upgrade",
        Handoff => "handoff",
    }
}

/// Live-reload hook implemented by `app::reload::ServerReloader`.
pub trait ServerReloadControl: Send + Sync {
    /// Execute a Tier 1 in-process reload (or spawn Tier 2 binary upgrade when `binary == true`).
    fn reload_server(
        &self,
        directory: Option<String>,
        binary: bool,
    ) -> Pin<Box<dyn Future<Output = Result<hya_api::v2::ReloadServerResponse, V2Error>> + Send + '_>>;

    /// Pause background filesystem-watch reloads until `ttl` elapses or
    /// [`Self::thaw_updates`] is called. Returns the effective clamped TTL in seconds.
    fn freeze_updates(&self, ttl: Duration) -> u64 {
        let _ = ttl;
        0
    }

    /// Resume background filesystem-watch reloads paused by [`Self::freeze_updates`].
    fn thaw_updates(&self) {}

    /// Whether background filesystem-watch reloads are currently frozen.
    fn is_update_frozen(&self) -> bool {
        false
    }
}

/// Active connection set returned when [`Server::serve_with_handoff`] yields its listener FD
/// without closing active client connections.
pub(crate) struct ActiveServerConns {
    pub(crate) graceful: CancellationToken,
    pub(crate) conns: TaskTracker,
}

impl ActiveServerConns {
    pub(crate) async fn shutdown(self) {
        cancel_and_join(&self.graceful, &self.conns).await;
    }
}

/// Outcome of [`Server::serve_with_handoff`].
pub(crate) enum ServeOutcome {
    Stopped,
    HandedOff {
        listener: TcpListener,
        conns: ActiveServerConns,
    },
}

fn hash_asset_files(
    base: &std::path::Path,
    rel_paths: &[&str],
    extra_dirs: &[&str],
) -> Option<String> {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    for &rel in rel_paths {
        let p = base.join(rel);
        if p.is_file() {
            files.push((rel.to_owned(), p));
        }
    }
    for &dir_rel in extra_dirs {
        let dir = base.join(dir_rel);
        if let Ok(entries) = std::fs::read_dir(&dir) {
            let mut names: Vec<_> = entries
                .flatten()
                .filter(|e| e.path().is_file())
                .map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    (format!("{dir_rel}/{name}"), e.path())
                })
                .collect();
            names.sort_by(|a, b| a.0.cmp(&b.0));
            files.extend(names);
        }
    }
    if files.is_empty() {
        return None;
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files.dedup_by(|a, b| a.0 == b.0);
    let mut hasher = Sha256::new();
    let mut hashed_any = false;
    for (label, path) in files {
        if let Ok(bytes) = std::fs::read(&path) {
            hasher.update(label.as_bytes());
            hasher.update(b"\0");
            hasher.update(&bytes);
            hasher.update(b"\0");
            hashed_any = true;
        }
    }
    if !hashed_any {
        return None;
    }
    let hex_full = hex::encode(hasher.finalize());
    Some(format!(
        "{}-{}",
        crate::version::BACKEND_VERSION,
        &hex_full[..12]
    ))
}

fn resolve_frontend_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Some(release_root) = crate::install_layout::self_release_root() {
        roots.push(release_root);
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Ok(canon) = exe.canonicalize()
            && let Some(prefix) = canon.parent().and_then(std::path::Path::parent)
        {
            if !roots.iter().any(|r| r == prefix) {
                roots.push(prefix.to_path_buf());
            }
            if let Some(repo) = prefix.parent()
                && !roots.iter().any(|r| r == repo)
            {
                roots.push(repo.to_path_buf());
            }
        }
        if let Some(prefix) = exe.parent().and_then(std::path::Path::parent)
            && !roots.iter().any(|r| r == prefix)
        {
            roots.push(prefix.to_path_buf());
        }
    }
    roots
}

/// Compute a deterministic content-digest build identifier for the installed TUI
/// bundle rooted at `root`, preferring `release-manifest.json` when present.
#[must_use]
pub(crate) fn compute_tui_build_id_from_root(root: &std::path::Path) -> Option<String> {
    if let Ok(Some(manifest)) = crate::install_layout::read_release_manifest(root)
        && !manifest.frontend.tui_build_id.is_empty()
    {
        return Some(manifest.frontend.tui_build_id);
    }
    for sub in ["lib/hya/tui", "packages/hya-tui"] {
        let dir = root.join(sub);
        if dir.is_dir()
            && let Some(id) = hash_asset_files(
                &dir,
                &[
                    "dist/app.js",
                    "dist/run.js",
                    "dist/grpc_client.js",
                    "src/main.ts",
                    "src/reload.ts",
                    "src/extensions/confine.ts",
                    "package.json",
                    "frontend-version.ts",
                ],
                &[],
            )
        {
            return Some(id);
        }
    }
    None
}

/// Compute a deterministic content-digest build identifier for the installed
/// `hya-tui-web` assets rooted at `root`, preferring `release-manifest.json` when present.
#[must_use]
pub(crate) fn compute_tui_web_build_id_from_root(root: &std::path::Path) -> Option<String> {
    if let Ok(Some(manifest)) = crate::install_layout::read_release_manifest(root)
        && !manifest.frontend.tui_web_build_id.is_empty()
    {
        return Some(manifest.frontend.tui_web_build_id);
    }
    for sub in ["lib/hya/tui-web", "packages/hya-tui-web"] {
        let dir = root.join(sub);
        if dir.is_dir()
            && let Some(id) = hash_asset_files(
                &dir,
                &[
                    "dist/web/index.html",
                    "src/main.ts",
                    "src/protocol.ts",
                    "package.json",
                ],
                &["dist/web"],
            )
        {
            return Some(id);
        }
    }
    None
}

/// Compute a deterministic build/version identifier for the installed TUI bundle so
/// connected TUI clients can detect whether a server upgrade also updated the TUI.
///
/// Prefers `frontend.tui_build_id` from the release's `release-manifest.json` and falls
/// back to a content digest of the installed or source-tree TUI assets.
#[must_use]
pub(crate) fn compute_tui_build_id() -> String {
    if let Some(manifest) = crate::install_layout::self_release_manifest()
        && !manifest.frontend.tui_build_id.is_empty()
    {
        return manifest.frontend.tui_build_id;
    }
    for root in resolve_frontend_roots() {
        if let Some(id) = compute_tui_build_id_from_root(&root) {
            return id;
        }
    }
    crate::version::BACKEND_VERSION.to_owned()
}

/// Compute a deterministic build/version identifier for the installed `hya-tui-web`
/// static assets so browser hosts can detect static-asset refreshes on upgrade.
#[must_use]
pub(crate) fn compute_tui_web_build_id() -> String {
    if let Some(manifest) = crate::install_layout::self_release_manifest()
        && !manifest.frontend.tui_web_build_id.is_empty()
    {
        return manifest.frontend.tui_web_build_id;
    }
    for root in resolve_frontend_roots() {
        if let Some(id) = compute_tui_web_build_id_from_root(&root) {
            return id;
        }
    }
    crate::version::BACKEND_VERSION.to_owned()
}

// --- Infra ---

#[must_use]
#[derive(Default)]
pub(crate) struct RuntimeTaskOwner {
    pub stop: CancellationToken,
    pub tasks: TaskTracker,
    pub io_tasks: TaskTracker,
}
impl RuntimeTaskOwner {
    pub fn new() -> Self {
        Self::default()
    }
    pub(crate) fn shutdown(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let (s, t) = (self.stop.clone(), self.tasks.clone());
        async move { cancel_and_join(&s, &t).await }
    }
}
impl Drop for RuntimeTaskOwner {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

pub(crate) async fn cancel_and_join(stop: &CancellationToken, tasks: &TaskTracker) {
    stop.cancel();
    tasks.close();
    tasks.wait().await;
}

pub(crate) fn spawn_cancellable(
    tasks: &TaskTracker,
    stop: &CancellationToken,
    future: impl Future<Output = ()> + Send + 'static,
) {
    let tracked = tasks.token();
    if stop.is_cancelled() {
        return;
    }
    let stop = stop.clone();
    tokio::spawn(async move {
        let _t = tracked;
        tokio::select! { biased; _ = stop.cancelled() => {}, () = future => {} }
    });
}

#[must_use]
pub(crate) fn display_text(text: &str) -> String {
    let (mut out, mut cs) = (String::with_capacity(text.len()), text.chars().peekable());
    while let Some(ch) = cs.next() {
        match ch {
            '\u{1b}' => match cs.next() {
                Some('[') => {
                    let _ = cs.by_ref().find(|n| ('\u{40}'..='\u{7e}').contains(n));
                }
                Some(']' | 'P' | 'X' | '^' | '_') => {
                    while let Some(n) = cs.next() {
                        if matches!(n, '\u{7}' | '\u{9c}') {
                            break;
                        }
                        if n == '\u{1b}' {
                            let _ = cs.next_if_eq(&'\\');
                            break;
                        }
                    }
                }
                _ => {}
            },
            '\n' | '\t' => out.push(ch),
            c if !c.is_control() => out.push(c),
            _ => {}
        }
    }
    out
}

#[derive(Clone, Debug)]
pub struct StreamShutdown(Arc<watch::Sender<Option<ShutdownReason>>>);
impl Default for StreamShutdown {
    fn default() -> Self {
        Self(Arc::new(watch::channel(None).0))
    }
}
impl StreamShutdown {
    pub fn close(&self, r: ShutdownReason) {
        self.0.send_if_modified(|c| {
            let u = c.is_none();
            if u {
                *c = Some(r);
            }
            u
        });
    }
    pub(crate) fn is_closing(&self) -> bool {
        self.0.borrow().is_some()
    }
    #[must_use]
    pub fn reason(&self) -> Option<ShutdownReason> {
        *self.0.borrow()
    }
    pub(crate) fn closed(&self) -> impl Future<Output = ()> + Send + use<> {
        let mut rx = self.0.subscribe();
        async move {
            if rx.wait_for(Option::is_some).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

#[derive(Clone)]
pub struct Server {
    router: Router,
    grpc: GrpcHostGuard<V2Grpc>,
}

#[must_use]
pub fn build(app: AppState) -> Server {
    Server {
        router: crate::server::router(app.clone()),
        grpc: GrpcHostLayer(app.hosts.clone()).layer(V2Grpc::new(app)),
    }
}

impl Server {
    pub(crate) async fn handle(&self, req: hyper::Request<Incoming>) -> Response<Body> {
        let grpc = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/grpc"));
        if grpc {
            let Ok(r) = self.grpc.clone().oneshot(req).await;
            return r.map(Body::new);
        }
        let Ok(r) = self.router.clone().oneshot(req).await;
        r
    }
    pub(crate) async fn serve_io<I: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: I,
        ext: Extensions,
        graceful: CancellationToken,
        kill: Option<(CancellationToken, Duration)>,
    ) {
        let srv = self.clone();
        let svc = service_fn(move |mut req: hyper::Request<Incoming>| {
            req.extensions_mut().extend(ext.clone());
            let srv = srv.clone();
            async move { Ok::<_, Infallible>(srv.handle(req).await) }
        });
        let builder = auto::Builder::new(TokioExecutor::new());
        let conn = builder.serve_connection_with_upgrades(TokioIo::new(io), svc);
        tokio::pin!(conn);
        let killed = async {
            match &kill {
                Some((k, _)) => k.cancelled().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = killed => return,
            _ = conn.as_mut() => return,
            () = graceful.cancelled() => {}
        }
        conn.as_mut().graceful_shutdown();
        match kill {
            Some((k, grace)) => {
                tokio::select! { _ = conn => {}, () = k.cancelled() => {}, () = tokio::time::sleep(grace) => {} }
            }
            None => {
                let _ = conn.await;
            }
        }
    }
    pub async fn serve(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) {
        let _ = self
            .serve_with_handoff(listener, shutdown, std::future::pending())
            .await;
    }

    /// Serve `listener` until either `shutdown` fires (dropping the listener and draining
    /// connections) or `handoff_pause` fires (returning the live `TcpListener` and active
    /// connection tracker so the FD can be handed off via `SCM_RIGHTS` without dropping
    /// active HTTP/SSE/gRPC/WS connections).
    pub(crate) async fn serve_with_handoff(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send + 'static,
        handoff_pause: impl Future<Output = ()> + Send,
    ) -> ServeOutcome {
        let (graceful, conns) = (CancellationToken::new(), TaskTracker::new());
        tokio::pin!(shutdown);
        tokio::pin!(handoff_pause);
        let handed_off = loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break false,
                () = &mut handoff_pause => break true,
                res = listener.accept() => match res {
                    Ok((tcp, remote)) => {
                        let _ = tcp.set_nodelay(true);
                        let (srv, g) = (self.clone(), graceful.clone());
                        conns.spawn(async move {
                            let mut ext = Extensions::new();
                            ext.insert(ConnectInfo(remote));
                            srv.serve_io(tcp, ext, g, None).await;
                        });
                    }
                    Err(error) => {
                        tracing::warn!(%error, "accepting a connection failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                },
            }
        };
        if handed_off {
            return ServeOutcome::HandedOff {
                listener,
                conns: ActiveServerConns { graceful, conns },
            };
        }
        drop(listener);
        cancel_and_join(&graceful, &conns).await;
        ServeOutcome::Stopped
    }
}

// --- Host Admission & gRPC Guard ---

const LOOPBACK: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostPolicy {
    extra: BTreeSet<String>,
}
impl HostPolicy {
    #[must_use]
    pub fn loopback() -> Self {
        Self::default()
    }
    pub fn with_hosts<I: IntoIterator<Item = S>, S: AsRef<str>>(names: I) -> Result<Self, String> {
        let mut extra = BTreeSet::new();
        for name in names {
            let n = normalize_host(name.as_ref())?;
            if !LOOPBACK.contains(&n.as_str()) {
                extra.insert(n);
            }
        }
        Ok(Self { extra })
    }
    pub(crate) fn extra_hosts(&self) -> Vec<String> {
        self.extra.iter().cloned().collect()
    }
    pub(crate) fn allows(&self, auth: &str) -> bool {
        authority_host(auth)
            .is_some_and(|h| LOOPBACK.contains(&h.as_str()) || self.extra.contains(&h))
    }
    fn describe(&self) -> String {
        LOOPBACK
            .into_iter()
            .chain(self.extra.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn normalize_host(name: &str) -> Result<String, String> {
    let t = name.trim();
    let bad = || format!("--allow-host {t:?}: expected a host name or IP address without a port");
    let bare = t
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or(t);
    if bare.is_empty() {
        return Err(bad());
    }
    if let Ok(v6) = bare.parse::<std::net::Ipv6Addr>() {
        return Ok(format!("[{v6}]"));
    }
    let low = bare.trim_end_matches('.').to_ascii_lowercase();
    let ok = !low.is_empty()
        && low.len() <= 253
        && low
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'));
    if ok { Ok(low) } else { Err(bad()) }
}

fn authority_host(auth: &str) -> Option<String> {
    let a = auth.trim();
    if a.contains('@') {
        return None;
    }
    let (host, port) = if let Some(r) = a.strip_prefix('[') {
        let (inside, after) = r.split_once(']')?;
        (
            format!("[{inside}]"),
            if after.is_empty() {
                None
            } else {
                Some(after.strip_prefix(':')?)
            },
        )
    } else {
        match a.rsplit_once(':') {
            Some((h, p)) => (h.to_owned(), Some(p)),
            None => (a.to_owned(), None),
        }
    };
    if port.is_some_and(|p| p.is_empty() || p.parse::<u16>().is_err()) {
        return None;
    }
    normalize_host(&host).ok()
}

fn is_browser(h: &HeaderMap, relay: bool) -> bool {
    // Browsers send Sec-Fetch-Site with Sec-Fetch-Mode. Node fetch sends mode alone.
    h.contains_key(header::ORIGIN)
        || h.contains_key("sec-fetch-site")
        || (relay && (h.contains_key("sec-fetch-mode") || h.contains_key("sec-fetch-dest")))
}

fn check_host(
    policy: &HostPolicy,
    h: &HeaderMap,
    uri: &Uri,
    ext: &Extensions,
    grpc: bool,
) -> Result<Option<String>, String> {
    let relay = Origin::of(ext) == Origin::Relay;
    // No browser may drive the daemon (no CORS, no token): any web page can reach loopback.
    if !grpc && is_browser(h, relay) {
        return Err("request refused: browser requests are not accepted".into());
    }
    let mut names = h
        .get_all(header::HOST)
        .iter()
        .map(|v| v.to_str().map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "request refused: the Host header is not valid text".to_owned())?;
    if let Some(a) = uri.authority() {
        names.push(a.as_str().to_owned());
    }
    if names.is_empty() {
        return if grpc {
            Err("request refused: it names no :authority / Host".into())
        } else if relay || ext.get::<ConnectInfo<SocketAddr>>().is_some() {
            Err("request refused: it names no Host".into())
        } else {
            Ok(None)
        };
    }
    // Reject browser metadata before dispatching any gRPC handler, including streams.
    if grpc && is_browser(h, relay) {
        return Err(if relay {
            "browser requests are not accepted over the relay".into()
        } else {
            "request refused: browser requests are not accepted".into()
        });
    }
    if let Some(bad) = names.iter().find(|n| !policy.allows(n)) {
        let shown: String = bad.chars().filter(|c| !c.is_control()).take(64).collect();
        let (lbl, tail) = if grpc {
            (":authority", "")
        } else {
            ("Host", " for this server")
        };
        return Err(format!(
            "request refused: {lbl} {shown:?} is not an allowed name{tail} (allowed: {}); start with --allow-host <name>",
            policy.describe()
        ));
    }
    Ok(names.into_iter().next())
}

pub(crate) fn admit(
    policy: &HostPolicy,
    h: &HeaderMap,
    uri: &Uri,
    ext: &Extensions,
) -> Result<(), V2Error> {
    check_host(policy, h, uri, ext, false)
        .map(|_| ())
        .map_err(|m| V2Error::new(Code::PermissionDenied, m))
}
pub(crate) async fn host_guard(policy: Arc<HostPolicy>, req: Request, next: Next) -> Response {
    if let Err(err) = admit(&policy, req.headers(), req.uri(), req.extensions()) {
        return err.into_response();
    }
    next.run(req).await
}
pub(crate) fn percent_encode(text: &str, keep: impl Fn(u8) -> bool) -> String {
    text.bytes()
        .map(|b| {
            if keep(b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

#[derive(Clone, Debug)]
struct GrpcHostLayer(Arc<HostPolicy>);
impl<S> tower::Layer<S> for GrpcHostLayer {
    type Service = GrpcHostGuard<S>;
    fn layer(&self, inner: S) -> Self::Service {
        GrpcHostGuard {
            inner,
            policy: self.0.clone(),
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct GrpcHostGuard<S> {
    inner: S,
    policy: Arc<HostPolicy>,
}
#[derive(Clone, Debug)]
pub(crate) struct GrpcAuthority(pub(crate) HeaderValue);

impl<S, B, RB> tower::Service<axum::http::Request<B>> for GrpcHostGuard<S>
where
    S: tower::Service<axum::http::Request<B>, Response = axum::http::Response<RB>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    RB: Default + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }
    fn call(&mut self, mut req: axum::http::Request<B>) -> Self::Future {
        let res = check_host(
            &self.policy,
            req.headers(),
            req.uri(),
            req.extensions(),
            true,
        )
        .map_err(|m| V2Error::new(Code::PermissionDenied, m))
        .and_then(|first| v2::removed_directory_header(req.headers()).map(|()| first));
        match res {
            Err(err) => Box::pin(async move { Ok(err.grpc_status().into_http()) }),
            Ok(first) => {
                if let Some(v) = first.and_then(|n| HeaderValue::from_str(&n).ok()) {
                    req.extensions_mut().insert(GrpcAuthority(v));
                }
                Box::pin(self.inner.call(req))
            }
        }
    }
}

// --- Ephemeral Reaper ---

pub(crate) const TEMP_CHAT: &str = "tempChat";
pub(crate) fn is_temp_chat(meta: Option<&Value>) -> bool {
    meta.and_then(|m| m.get(TEMP_CHAT)) == Some(&Value::Bool(true))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EphemeralGrace {
    pub unwatched: Duration,
    pub unclaimed: Duration,
    pub startup: Duration,
}
impl Default for EphemeralGrace {
    fn default() -> Self {
        let unwatched = std::env::var("HYA_EPHEMERAL_UNWATCHED_GRACE_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map_or(Duration::from_secs(5), Duration::from_millis);
        Self {
            unwatched,
            unclaimed: Duration::from_secs(30),
            startup: Duration::from_secs(30),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wait {
    Unwatched,
    Unclaimed,
    Startup,
}
#[derive(Clone, Copy, Debug)]
struct Check {
    session: SessionId,
    generation: u64,
    wait: Wait,
}
#[derive(Default)]
struct Watch {
    count: usize,
    deleting: bool,
    generation: u64,
}
struct WatchInner {
    watches: Mutex<HashMap<SessionId, Watch>>,
    generations: AtomicU64,
    checks: mpsc::UnboundedSender<Check>,
    receiver: Mutex<Option<mpsc::UnboundedReceiver<Check>>>,
    reaper: AtomicBool,
}
#[derive(Clone)]
pub(crate) struct SessionWatchers(Arc<WatchInner>);
impl Default for SessionWatchers {
    fn default() -> Self {
        let (checks, rx) = mpsc::unbounded_channel();
        Self(Arc::new(WatchInner {
            watches: Mutex::default(),
            generations: AtomicU64::new(0),
            checks,
            receiver: Mutex::new(Some(rx)),
            reaper: AtomicBool::new(false),
        }))
    }
}
pub(crate) struct WatchGuard(SessionWatchers, SessionId);
impl Drop for WatchGuard {
    fn drop(&mut self) {
        self.0.release(self.1);
    }
}
struct ReapGuard(SessionWatchers, SessionId, bool);
impl Drop for ReapGuard {
    fn drop(&mut self) {
        let mut w = lock(&self.0.0.watches);
        if self.2 {
            w.remove(&self.1);
        } else if let Some(e) = w.get_mut(&self.1) {
            e.deleting = false;
            if e.generation == 0 && e.count == 0 {
                w.remove(&self.1);
            }
        }
    }
}
impl SessionWatchers {
    fn matches(w: Option<&Watch>, c: &Check) -> bool {
        w.map_or(c.generation == 0, |w| {
            !w.deleting && w.count == 0 && w.generation == c.generation
        })
    }
    fn claim_receiver(&self) -> Option<mpsc::UnboundedReceiver<Check>> {
        (!self.0.reaper.swap(true, Ordering::AcqRel))
            .then(|| lock(&self.0.receiver).take())
            .flatten()
    }
}
with_lock!(SessionWatchers, |s| &s.0.watches => {
    pub(crate) fn try_watch(&self, sid: SessionId) -> Option<WatchGuard> |w| {
        let e = w.entry(sid).or_default();
        if e.deleting { return None; }
        e.count += 1;
        Some(WatchGuard(self.clone(), sid))
    }
    fn begin_reap(&self, c: &Check) -> Option<ReapGuard> |w| {
        if !Self::matches(w.get(&c.session), c) { return None; }
        w.entry(c.session).or_default().deleting = true;
        Some(ReapGuard(self.clone(), c.session, false))
    }
    pub(crate) fn schedule(&self, session: SessionId, wait: Wait) |w| {
        let _ = self.0.checks.send(Check { session, generation: w.get(&session).map_or(0, |w| w.generation), wait });
    }
    fn release(&self, session: SessionId) |w| {
        let Some(e) = w.get_mut(&session) else { return };
        e.count = e.count.saturating_sub(1);
        if e.count > 0 { return; }
        let generation = self.0.generations.fetch_add(1, Ordering::Relaxed) + 1;
        e.generation = generation;
        drop(w);
        let _ = self.0.checks.send(Check { session, generation, wait: Wait::Unwatched });
    }
    fn current(&self, c: &Check) -> bool |w| { Self::matches(w.get(&c.session), c) }
    fn forget(&self, c: &Check) |w| {
        if w.get(&c.session).is_some_and(|e| Self::matches(Some(e), c)) { w.remove(&c.session); }
    }
});

pub(crate) fn spawn_reaper(state: ServerState) {
    let Some(mut checks) = state.watchers.claim_receiver() else {
        return;
    };
    let st = state.clone();
    state.spawn_background(async move {
        let scan = async {
            let Ok(rows) = st.store().list_sessions().await else { return };
            for r in rows {
                let due = if r.events > 256 {
                    st.store().replay_page(r.session, 0, 16).await.is_ok_and(|h| {
                        h.iter().any(|e| matches!(&e.event, Event::SessionMetadataSet { metadata, .. } if is_temp_chat(Some(metadata))))
                    })
                } else {
                    st.store().read_projection_core(r.session).await.is_ok_and(|p| is_temp_chat(p.session.metadata.as_ref()) || p.session.ephemeral)
                };
                if due { st.watchers.schedule(r.session, Wait::Startup); }
            }
        };
        let drive = async {
            while let Some(c) = checks.recv().await {
                let s = st.clone();
                st.spawn_background(async move {
                    let g = s.ephemeral_grace;
                    let d = match c.wait { Wait::Unwatched => g.unwatched, Wait::Unclaimed => g.unclaimed, Wait::Startup => g.startup };
                    tokio::time::sleep(d).await;
                    reap(&s, c).await;
                });
            }
        };
        tokio::join!(scan, drive);
    });
}

async fn reap(st: &ServerState, c: Check) {
    if !st.watchers.current(&c) {
        return;
    }
    let Ok(p) = st.store().read_projection_core(c.session).await else {
        st.watchers.forget(&c);
        return;
    };
    if is_temp_chat(p.session.metadata.as_ref()) {
        let Some(mut r) = st.watchers.begin_reap(&c) else {
            return;
        };
        if st.delete_session(c.session).await.is_ok() {
            r.2 = true;
        } else {
            drop(r);
            st.watchers.schedule(c.session, Wait::Unwatched);
        }
    } else if p.session.ephemeral {
        let Some(_q) = st.reserve_quiet(c.session) else {
            st.watchers.schedule(c.session, Wait::Unwatched);
            return;
        };
        let p = match st.store().read_projection_core(c.session).await {
            Ok(p) => p,
            Err(error) => {
                tracing::warn!(session = %c.session, %error, "ephemeral reap retries after a read failure");
                st.watchers.schedule(c.session, Wait::Unwatched);
                return;
            }
        };
        if !p.session.ephemeral {
            return;
        }
        let Some(mut r) = st.watchers.begin_reap(&c) else {
            return;
        };
        match st
            .store()
            .delete_session_tree_at(c.session, EventSeq(p.last_seq))
            .await
        {
            Ok((true, rem)) => {
                r.2 = true;
                st.engine.forget_deleted_session_scopes(&rem);
                st.frames.forget_sessions(&rem);
                st.msg_cache.forget_sessions(&rem);
                st.session_cache.forget_sessions(&rem);
            }
            Ok((false, _)) => {
                drop(r);
                st.watchers.schedule(c.session, Wait::Unwatched);
            }
            Err(error) => {
                tracing::warn!(session = %c.session, %error, "ephemeral reap retries after a delete failure");
                drop(r);
                st.watchers.schedule(c.session, Wait::Unwatched);
            }
        }
    } else {
        st.watchers.forget(&c);
    }
}

// --- Run Registry ---

#[derive(Default)]
struct RunInner {
    next: AtomicU64,
    state: Mutex<RunState>,
    draining: AtomicBool,
    released: Notify,
}
#[derive(Default)]
struct RunState {
    runs: HashMap<SessionId, ActiveRun>,
    deleting: HashSet<SessionId>,
    completions: HashMap<SessionId, PendingCompletion>,
    busy_updates: Vec<mpsc::UnboundedSender<BusyUpdate>>,
}
struct PendingCompletion {
    turn: MessageId,
    result: watch::Sender<Option<CompletionResult>>,
    deleted: CancellationToken,
    deferred: Option<TurnInfo>,
}
struct ActiveRun {
    turn: Option<MessageId>,
    id: u64,
    token: CancellationToken,
    admission_closed: Arc<AtomicBool>,
    quiet: bool,
}
pub(crate) struct RunGuard {
    reg: RunRegistry,
    session: SessionId,
    id: u64,
    token: CancellationToken,
    closed: Arc<AtomicBool>,
}

#[derive(Clone, Default)]
pub(crate) struct RunRegistry(Arc<RunInner>);
#[derive(Clone)]
pub(crate) enum CompletionResult {
    Finished(TurnInfo),
    Deleted,
}
pub(crate) struct TurnCompletion(RunRegistry, Option<SessionId>, CancellationToken);
pub(crate) struct DeleteGuard(RunRegistry, Vec<SessionId>);

with_lock!(RunRegistry, |r| &r.0.state => {
    fn start_with(&self, session: SessionId, quiet: bool) -> Option<RunGuard> |st| {
        if self.0.draining.load(Ordering::Acquire) || st.deleting.contains(&session) || st.runs.contains_key(&session) || st.completions.contains_key(&session) {
            return None;
        }
        let (id, token, closed) = (self.0.next.fetch_add(1, Ordering::Relaxed), CancellationToken::new(), Arc::new(AtomicBool::new(false)));
        st.runs.insert(session, ActiveRun { turn: None, id, token: token.clone(), admission_closed: closed.clone(), quiet });
        if !quiet { st.busy_updates.retain(|tx| tx.send(BusyUpdate::Run(session, true)).is_ok()); }
        Some(RunGuard { reg: self.clone(), session, id, token, closed })
    }
    pub(crate) fn cancel(&self, s: SessionId) -> bool |st| {
        st.runs.get(&s).map(|r| r.token.clone()).is_some_and(|t| { t.cancel(); true })
    }
    pub(crate) fn observe_busy(&self, tx: mpsc::UnboundedSender<BusyUpdate>) |st| {
        for (&s, r) in &st.runs { if !r.quiet { let _ = tx.send(BusyUpdate::Run(s, true)); } }
        st.busy_updates.push(tx);
    }
    pub(crate) fn is_busy(&self, s: SessionId) -> bool |st| { st.runs.contains_key(&s) }
    pub(crate) fn active_sessions(&self) -> Vec<SessionId> |st| { st.runs.keys().copied().collect() }
    pub(crate) fn admitted_turn(&self, s: SessionId) -> Option<MessageId> |st| { st.runs.get(&s).and_then(|r| r.turn) }
    pub(crate) fn subscribe_completion(&self, s: SessionId, turn: MessageId) -> Option<watch::Receiver<Option<CompletionResult>>> |st| {
        st.completions.get(&s).filter(|e| e.turn == turn).map(|e| e.result.subscribe())
    }
    pub(crate) fn begin_delete(&self, sessions: Vec<SessionId>) -> Option<DeleteGuard> |st| {
        if sessions.iter().any(|s| st.deleting.contains(s)) { return None; }
        for s in &sessions { if let Some(r) = st.runs.get(s) { r.admission_closed.store(true, Ordering::Release); } }
        st.deleting.extend(sessions.iter().copied());
        Some(DeleteGuard(self.clone(), sessions))
    }
});

impl RunRegistry {
    pub(crate) fn cancel_matching(&self, s: SessionId, turn: &str, f: impl FnOnce()) -> bool {
        let st = lock(&self.0.state);
        let Some(r) = st
            .runs
            .get(&s)
            .filter(|r| r.turn.is_some_and(|id| id.to_string() == turn))
        else {
            return false;
        };
        f();
        r.token.cancel();
        true
    }
    async fn wait_until(
        &self,
        dl: Option<tokio::time::Instant>,
        pred: impl Fn(&RunState) -> bool,
    ) -> bool {
        loop {
            let n = self.0.released.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if pred(&lock(&self.0.state)) {
                return true;
            }
            match dl {
                Some(d) => {
                    if tokio::time::timeout_at(d, n).await.is_err() {
                        return pred(&lock(&self.0.state));
                    }
                }
                None => n.await,
            }
        }
    }
    pub(crate) async fn wait_sessions_idle(&self, sessions: &[SessionId]) {
        self.wait_until(None, |st| sessions.iter().all(|s| !st.runs.contains_key(s)))
            .await;
    }
    pub(crate) async fn wait_idle(&self, dl: tokio::time::Instant) -> bool {
        self.wait_until(Some(dl), |st| st.runs.is_empty()).await
    }
    pub(crate) fn begin_drain(&self) {
        self.0.draining.store(true, Ordering::Release);
    }
    pub(crate) fn draining(&self) -> bool {
        self.0.draining.load(Ordering::Acquire)
    }
}
impl RunGuard {
    pub(crate) fn admitted(&self, turn: MessageId) -> TurnCompletion {
        let mut st = lock(&self.reg.0.state);
        if let Some(r) = st.runs.get_mut(&self.session) {
            r.turn = Some(turn);
        }
        let deleted = CancellationToken::new();
        let entry = PendingCompletion {
            turn,
            result: watch::channel(None).0,
            deleted: deleted.clone(),
            deferred: None,
        };
        st.completions.insert(self.session, entry);
        TurnCompletion(self.reg.clone(), Some(self.session), deleted)
    }
    pub(crate) fn admission_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub(crate) fn token(&self) -> CancellationToken {
        self.token.clone()
    }
}
impl Drop for RunGuard {
    fn drop(&mut self) {
        let mut st = lock(&self.reg.0.state);
        if matches!(st.runs.get(&self.session), Some(a) if a.id == self.id)
            && let Some(r) = st.runs.remove(&self.session)
        {
            if !r.quiet {
                st.busy_updates
                    .retain(|tx| tx.send(BusyUpdate::Run(self.session, false)).is_ok());
            }
            drop(st);
            self.reg.0.released.notify_waiters();
        }
    }
}
impl TurnCompletion {
    pub(crate) fn publish(mut self, info: TurnInfo) {
        let Some(s) = self.1.take() else { return };
        let mut st = lock(&self.0.0.state);
        if st.deleting.contains(&s) {
            if let Some(p) = st.completions.get_mut(&s) {
                p.deferred = Some(info);
            }
        } else if let Some(p) = st.completions.remove(&s) {
            p.result
                .send_replace(Some(CompletionResult::Finished(info)));
        }
    }
    pub(crate) async fn deleted(&self) {
        self.2.cancelled().await;
    }
}
impl Drop for TurnCompletion {
    fn drop(&mut self) {
        if let Some(s) = self.1 {
            lock(&self.0.0.state).completions.remove(&s);
        }
    }
}
impl DeleteGuard {
    pub(crate) fn deleted(&self) {
        let mut st = lock(&self.0.0.state);
        for s in &self.1 {
            if let Some(p) = st.completions.remove(s) {
                p.result.send_replace(Some(CompletionResult::Deleted));
                p.deleted.cancel();
            }
        }
    }
}
impl Drop for DeleteGuard {
    fn drop(&mut self) {
        let mut st = lock(&self.0.0.state);
        for s in &self.1 {
            st.deleting.remove(s);
            if let Some(info) = st.completions.get_mut(s).and_then(|p| p.deferred.take())
                && let Some(p) = st.completions.remove(s)
            {
                p.result
                    .send_replace(Some(CompletionResult::Finished(info)));
            }
        }
    }
}

// --- Session List Busy Index ---

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionListNotice {
    Busy { session: SessionId, busy: bool },
    Deleted { session: SessionId },
}
pub(crate) enum BusyUpdate {
    Engine(SessionActivity),
    Placement(SessionPlacementChange),
    Run(SessionId, bool),
}
#[derive(Default)]
struct Tracked {
    is_root: bool,
    project: Option<ProjectId>,
    archived: bool,
    created: bool,
    archive_seq: u64,
    run: bool,
    turn: bool,
    service: bool,
}
impl Tracked {
    fn busy(&self) -> bool {
        self.run || self.turn || self.service
    }
    fn busy_project(&self) -> Option<ProjectId> {
        self.project.filter(|_| !self.archived && self.busy())
    }
}
#[derive(Default)]
struct BusyIndex {
    sessions: HashMap<SessionId, Tracked>,
    projects: HashMap<ProjectId, usize>,
}
impl BusyIndex {
    fn publish_projects(&self, st: &ServerState) {
        st.busy_projects
            .store(Arc::new(self.projects.keys().copied().collect()));
    }
    fn dec_project(&mut self, p: ProjectId) -> bool {
        if let Some(c) = self.projects.get_mut(&p) {
            *c -= 1;
            if *c == 0 {
                self.projects.remove(&p);
                return true;
            }
        }
        false
    }
    fn transition(&mut self, st: &ServerState, s: SessionId, f: impl FnOnce(&mut Tracked)) {
        let e = self.sessions.entry(s).or_default();
        let (was_root, old_p) = (e.is_root && e.busy(), e.busy_project());
        f(e);
        let (now_root, new_p) = (e.is_root && e.busy(), e.busy_project());
        let forget = !e.created && !e.busy() && e.archive_seq == 0;
        if new_p != old_p {
            let rem = old_p.is_some_and(|id| self.dec_project(id));
            let add = new_p.is_some_and(|id| {
                let c = self.projects.entry(id).or_default();
                *c += 1;
                *c == 1
            });
            if rem || add {
                self.publish_projects(st);
                st.notify_projects_updated();
            }
        }
        if was_root != now_root {
            let _ = st.session_list.send(SessionListNotice::Busy {
                session: s,
                busy: now_root,
            });
        }
        if forget {
            self.sessions.remove(&s);
        }
    }
}

pub(crate) fn spawn_busy_tracker(
    state: &ServerState,
    mut updates: mpsc::UnboundedReceiver<BusyUpdate>,
) {
    let tx = state.busy_updates.clone();
    let frames = state.frames.clone();
    let placement: Arc<SessionPlacementObserver> = Arc::new(move |c| {
        match c {
            SessionPlacementChange::Created(s, par, _) => frames.record_parent(s, par),
            SessionPlacementChange::Deleted(s) => frames.forget_session(s),
            SessionPlacementChange::Archived(_, _, _) => {}
        }
        let _ = tx.send(BusyUpdate::Placement(c));
    });
    state.store().observe_session_placements(&placement);
    let tx = state.busy_updates.clone();
    let activity: Arc<SessionActivityObserver> = Arc::new(move |a| {
        let _ = tx.send(BusyUpdate::Engine(a));
    });
    state.engine.observe_session_activity(&activity);
    state.runs.observe_busy(state.busy_updates.clone());
    let st = state.clone();
    state.spawn_background(async move {
        let _keep = (placement, activity);
        let Ok(rows) = st.store().session_placements().await else {
            return;
        };
        let mut idx = BusyIndex::default();
        for (s, r) in rows {
            idx.sessions.insert(
                s,
                Tracked {
                    is_root: r.is_root,
                    project: r.project,
                    archived: r.archived,
                    created: true,
                    archive_seq: r.archive_seq.0,
                    ..Default::default()
                },
            );
        }
        while let Some(u) = updates.recv().await {
            match u {
                BusyUpdate::Run(s, b) => idx.transition(&st, s, |e| e.run = b),
                BusyUpdate::Engine(SessionActivity::Turn(s, b)) => {
                    idx.transition(&st, s, |e| e.turn = b)
                }
                BusyUpdate::Engine(SessionActivity::ServiceLease(s, b)) => {
                    idx.transition(&st, s, |e| e.service = b)
                }
                BusyUpdate::Placement(SessionPlacementChange::Created(s, par, proj)) => {
                    idx.transition(&st, s, |e| {
                        (e.created, e.is_root, e.project) = (true, par.is_none(), proj)
                    });
                }
                BusyUpdate::Placement(SessionPlacementChange::Archived(s, seq, a)) => {
                    idx.transition(&st, s, |e| {
                        if seq.0 > e.archive_seq {
                            (e.archive_seq, e.archived) = (seq.0, a);
                        }
                    });
                }
                BusyUpdate::Placement(SessionPlacementChange::Deleted(s)) => {
                    if let Some(e) = idx.sessions.remove(&s) {
                        let dec = e.busy_project().is_some_and(|p| idx.dec_project(p));
                        if dec {
                            idx.publish_projects(&st);
                        }
                        if dec || (e.is_root && e.project.is_some()) {
                            st.notify_projects_updated();
                        }
                        if e.is_root {
                            let _ = st
                                .session_list
                                .send(SessionListNotice::Deleted { session: s });
                        }
                    }
                }
            }
        }
    });
}

// --- AppState, AppStateBuilder, ServerState ---

#[derive(Default)]
pub(crate) struct ServerHandlers {
    stop: CancellationToken,
    tasks: TaskTracker,
}
impl ServerHandlers {
    pub(crate) fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static) {
        spawn_cancellable(&self.tasks, &self.stop, fut);
    }
}
impl Drop for ServerHandlers {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[derive(Clone)]
pub struct AppState {
    pub(crate) handlers: Arc<ServerHandlers>,
    state: ServerState,
}
#[must_use]
pub struct AppStateBuilder {
    handlers: Arc<ServerHandlers>,
    busy_updates: mpsc::UnboundedReceiver<BusyUpdate>,
    state: ServerState,
}
#[derive(Clone)]
pub struct ServerState {
    pub(crate) tasks: TaskTracker,
    pub(crate) stop: CancellationToken,
    pub(crate) frames: v2::convert::FrameHub,
    pub(crate) msg_cache: v2::extra::MessageResponseCache,
    pub(crate) session_cache: v2::core::SessionMetadataCache,
    pub(crate) metadata_epoch: Arc<AtomicU64>,
    pub engine: Arc<SessionEngine>,
    pub agent: Arc<AgentSpec>,
    pub(crate) runs: RunRegistry,
    interactive: Arc<Semaphore>,
    pub(crate) permission_requests: pending::PermissionRequests,
    pub(crate) question_requests: pending::QuestionRequests,
    pub(crate) config: Arc<RwLock<Value>>,
    pub(crate) user_settings: Arc<OnceLock<SettingsContext>>,
    /// `config.toml` was edited through `/v2/settings` since start.
    pub(crate) settings_edited: Arc<AtomicBool>,
    pub(crate) mcp_control: Arc<dyn McpControl>,
    pub(crate) agent_model_control: Option<Arc<PersistentAgentModelControl>>,
    pub(crate) permissions_control: Option<Arc<dyn PermissionsControl>>,
    pub(crate) provider_control: Option<Arc<ProviderManager>>,
    pub(crate) bundle_control: Option<Arc<BundleManager>>,
    pub(crate) pty: v2::extra::PtyState,
    default_agent: Arc<Mutex<Option<String>>>,
    pub(crate) catalog_updates: broadcast::Sender<Value>,
    pub(crate) projects_updates: broadcast::Sender<()>,
    pub(crate) scratch_root: Option<PathBuf>,
    pub(crate) streams: StreamShutdown,
    pub(crate) pure_guidance: bool,
    pub(crate) session_list: broadcast::Sender<SessionListNotice>,
    pub(crate) busy_updates: mpsc::UnboundedSender<BusyUpdate>,
    pub(crate) busy_projects: Arc<ArcSwap<HashSet<ProjectId>>>,
    pub(crate) relay: RelayHost,
    pub(crate) hosts: Arc<HostPolicy>,
    pub(crate) ephemeral_grace: EphemeralGrace,
    pub(crate) watchers: SessionWatchers,
    pub(crate) instance_id: String,
    pub(crate) server_generation: Arc<AtomicU64>,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) drain_token: CancellationToken,
    pub(crate) drain_url: Arc<Mutex<Option<String>>>,
    pub(crate) replacement_url: Arc<Mutex<Option<String>>>,
    pub(crate) tui_build_id: Arc<Mutex<String>>,
    pub(crate) tui_web_build_id: Arc<Mutex<String>>,
    pub(crate) draining_peers: Arc<crate::daemon_handoff::DrainingPeers>,
    pub(crate) drain_client: Arc<Mutex<Option<Arc<crate::daemon_handoff::DrainClient>>>>,
    pub(crate) server_gen_updates: broadcast::Sender<hya_api::v2::ServerGenerationAvailable>,
    pub(crate) session_gen_updates:
        broadcast::Sender<(SessionId, hya_api::v2::SessionGenerationChanged)>,
    pub(crate) session_handoffs: broadcast::Sender<SessionId>,
    pub(crate) update_progress: broadcast::Sender<hya_api::v2::UpdateProgress>,
    pub(crate) update_in_progress: Arc<AtomicBool>,
    pub(crate) reload_control: Arc<std::sync::OnceLock<Arc<dyn ServerReloadControl>>>,
}

impl std::ops::Deref for AppState {
    type Target = ServerState;
    fn deref(&self) -> &ServerState {
        &self.state
    }
}

impl AppState {
    pub async fn stop_for_restart(&self, deadline: Duration) -> Result<TurnDrainReport, CoreError> {
        self.streams.close(ShutdownReason::Restart);
        Ok(self.drain_server(deadline).await)
    }
    pub(crate) fn begin_shutdown(&self) {
        self.streams.close(ShutdownReason::Stop);
        self.runs.begin_drain();
    }
    pub async fn shutdown(&self) {
        self.drain_server(DRAIN_DEADLINE).await;
    }
    async fn drain_server(&self, deadline: Duration) -> TurnDrainReport {
        let until = tokio::time::Instant::now() + deadline;
        self.begin_shutdown();
        if let Some(sink) = self.engine.job_sink() {
            crate::tool::jobs::hub()
                .stop_for_sink(&sink, hya_native_v3_wire::domain::JobEndReason::Shutdown)
                .await;
        }
        let report = self
            .engine
            .drain_turns(FinishCause::Shutdown, deadline)
            .await;
        if !self.runs.wait_idle(until).await {
            tracing::warn!("server runs did not settle before the drain deadline");
        }
        cancel_and_join(&self.handlers.stop, &self.handlers.tasks).await;
        report
    }
    pub fn builder(engine: Arc<SessionEngine>, agent: Arc<AgentSpec>) -> AppStateBuilder {
        let handlers = Arc::<ServerHandlers>::default();
        let (busy_updates, busy_rx) = mpsc::unbounded_channel();
        let store = engine.store().clone();
        AppStateBuilder {
            state: ServerState {
                tasks: handlers.tasks.clone(),
                stop: handlers.stop.clone(),
                frames: v2::convert::FrameHub::default(),
                msg_cache: v2::extra::MessageResponseCache::default(),
                session_cache: v2::core::SessionMetadataCache::default(),
                metadata_epoch: Arc::new(AtomicU64::new(0)),
                runs: RunRegistry::default(),
                interactive: Arc::new(Semaphore::new(128)),
                permission_requests: pending::PermissionRequests::new(store),
                question_requests: pending::QuestionRequests::new(),
                config: Arc::new(RwLock::new(json!({}))),
                user_settings: Arc::default(),
                settings_edited: Arc::new(AtomicBool::new(false)),
                mcp_control: Arc::new(EmptyMcpControl),
                agent_model_control: None,
                permissions_control: None,
                provider_control: None,
                bundle_control: None,
                pty: v2::extra::PtyState::default(),
                default_agent: Arc::new(Mutex::new(None)),
                catalog_updates: broadcast::channel(64).0,
                projects_updates: broadcast::channel(64).0,
                scratch_root: crate::store::user_cache_dir().map(|d| d.join("scratch")),
                streams: StreamShutdown::default(),
                pure_guidance: false,
                session_list: broadcast::channel(4096).0,
                busy_updates,
                busy_projects: Arc::new(ArcSwap::from_pointee(HashSet::new())),
                relay: RelayHost::default(),
                hosts: Arc::new(HostPolicy::loopback()),
                ephemeral_grace: EphemeralGrace::default(),
                watchers: SessionWatchers::default(),
                instance_id: uuid::Uuid::now_v7().to_string(),
                server_generation: Arc::new(AtomicU64::new(1)),
                draining: Arc::new(AtomicBool::new(false)),
                drain_token: CancellationToken::new(),
                drain_url: Arc::new(Mutex::new(None)),
                replacement_url: Arc::new(Mutex::new(None)),
                tui_build_id: Arc::new(Mutex::new(compute_tui_build_id())),
                tui_web_build_id: Arc::new(Mutex::new(compute_tui_web_build_id())),
                draining_peers: Arc::new(crate::daemon_handoff::DrainingPeers::new()),
                drain_client: Arc::new(Mutex::new(None)),
                server_gen_updates: broadcast::channel(16).0,
                session_gen_updates: broadcast::channel(256).0,
                session_handoffs: broadcast::channel(256).0,
                update_progress: broadcast::channel(64).0,
                update_in_progress: Arc::new(AtomicBool::new(false)),
                reload_control: Arc::new(std::sync::OnceLock::new()),
                engine,
                agent,
            },
            handlers,
            busy_updates: busy_rx,
        }
    }
    pub(crate) fn server_state(&self) -> ServerState {
        self.state.clone()
    }
    pub async fn restore_saved_permissions(&self) -> Result<usize, StoreError> {
        self.permission_requests
            .restore_saved(
                self.engine.permission_plane(),
                self.permissions_control.is_some(),
            )
            .await
    }
    #[must_use]
    pub fn subscribe_catalog_updates(&self) -> broadcast::Receiver<Value> {
        self.catalog_updates.subscribe()
    }
    #[must_use]
    pub fn streams(&self) -> StreamShutdown {
        self.streams.clone()
    }
}

macro_rules! builder_with {
    ($($vis:vis fn $name:ident($arg:ident: $ty:ty) => $field:ident = $val:expr;)*) => {$(
        $vis fn $name(mut self, $arg: $ty) -> Self { self.state.$field = $val; self }
    )*};
}
impl AppStateBuilder {
    pub fn build(self) -> AppState {
        crate::server::spawn_background_drivers(&self.state, self.busy_updates);
        AppState {
            handlers: self.handlers,
            state: self.state,
        }
    }
    builder_with! {
        pub fn with_allowed_hosts(h: HostPolicy) => hosts = Arc::new(h);
        pub fn with_relay_host(r: RelayHost) => relay = r;
        pub fn with_scratch_root(r: impl Into<PathBuf>) => scratch_root = Some(r.into());
        pub fn with_ephemeral_grace(g: EphemeralGrace) => ephemeral_grace = g;
        pub(crate) fn with_user_settings(ctx: SettingsContext) => user_settings = Arc::new(OnceLock::from(ctx));
        pub(crate) fn with_pure_guidance(p: bool) => pure_guidance = p;
        pub(crate) fn with_default_agent(a: Option<String>) => default_agent = Arc::new(Mutex::new(a));
        pub fn with_mcp_control(c: Arc<dyn McpControl>) => mcp_control = c;
        pub fn with_agent_model_control(c: PersistentAgentModelControl) => agent_model_control = Some(Arc::new(c));
        pub fn with_provider_control(c: Arc<ProviderManager>) => provider_control = Some(c);
        pub(crate) fn with_bundle_control(c: BundleManager) => bundle_control = Some(Arc::new(c));
        pub(crate) fn with_instance_id(id: String) => instance_id = id;
        pub(crate) fn with_server_generation(g: u64) => server_generation = Arc::new(AtomicU64::new(g));
        pub(crate) fn with_draining_peers(p: Arc<crate::daemon_handoff::DrainingPeers>) => draining_peers = p;
    }
    pub fn with_permission_requests(mut self, rx: mpsc::UnboundedReceiver<AskRequest>) -> Self {
        let s = &mut self.state;
        s.permission_requests = pending::PermissionRequests::spawn(
            rx,
            s.store().clone(),
            Some(s.engine.clone()),
            &self.handlers,
        );
        self
    }
    pub fn with_question_requests(mut self, rx: mpsc::UnboundedReceiver<QuestionRequest>) -> Self {
        self.state.question_requests = pending::QuestionRequests::spawn(rx, &self.handlers);
        self
    }
    pub fn with_permissions_control(mut self, control: Arc<dyn PermissionsControl>) -> Self {
        self.state.permissions_control = Some(control);
        self
    }
}

impl ServerState {
    pub(crate) fn default_agent(&self) -> Option<String> {
        lock(&self.default_agent).clone()
    }

    /// Set the default for future sessions; existing sessions retain their stored agent.
    pub(crate) fn set_default_agent(&self, agent: Option<String>) {
        *lock(&self.default_agent) = agent;
    }

    pub(crate) fn store(&self) -> &SessionStore {
        self.engine.store()
    }
    pub(crate) async fn proj(&self, s: SessionId) -> Result<Arc<Projection>, V2Error> {
        Ok(self.engine.read_projection_shared(s).await?)
    }
    pub(crate) async fn proj_core(&self, s: SessionId) -> Result<Arc<Projection>, V2Error> {
        Ok(self.store().read_projection_core(s).await?)
    }
    pub(crate) async fn require_session(&self, s: SessionId) -> Result<(), V2Error> {
        if self.engine.session_exists(s).await? {
            Ok(())
        } else {
            Err(V2Error::session_not_found(&s.to_string()))
        }
    }
    pub(crate) async fn require_proj(&self, s: SessionId) -> Result<Arc<Projection>, V2Error> {
        let p = self.proj(s).await?;
        if p.session.id.is_none() {
            return Err(V2Error::session_not_found(&s.to_string()));
        }
        Ok(p)
    }
    pub(crate) async fn require_proj_core(&self, s: SessionId) -> Result<Arc<Projection>, V2Error> {
        let p = self.proj_core(s).await?;
        if p.session.id.is_none() {
            return Err(V2Error::session_not_found(&s.to_string()));
        }
        Ok(p)
    }
    pub(crate) fn is_project_busy(&self, p: ProjectId) -> bool {
        self.busy_projects.load().contains(&p)
    }
    pub(crate) fn metadata_epoch(&self) -> (u64, u64) {
        (
            self.metadata_epoch.load(Ordering::Acquire),
            self.engine.runtime_registry().binding_revision(),
        )
    }
    pub(crate) fn bump_metadata_epoch(&self) {
        self.metadata_epoch.fetch_add(1, Ordering::AcqRel);
    }
    pub(crate) async fn interactive<T>(
        &self,
        op: impl Future<Output = Result<T, V2Error>>,
    ) -> Result<T, V2Error> {
        let _p = self
            .interactive
            .try_acquire()
            .map_err(|_| V2Error::unavailable("interactive request capacity exhausted"))?;
        self.store().with_interactive_reads(op).await
    }
    pub(crate) fn spawn_background(&self, fut: impl Future<Output = ()> + Send + 'static) {
        spawn_cancellable(&self.tasks, &self.stop, fut);
    }
    pub fn notify_catalog_updated(&self) {
        self.bump_metadata_epoch();
        publish_catalog_updated_gen(&self.catalog_updates, None, self.server_generation(), false);
    }
    pub(crate) fn notify_catalog_updated_with_generation(
        &self,
        project: Option<ProjectId>,
        generation: u64,
        bundles_changed: bool,
    ) {
        self.bump_metadata_epoch();
        publish_catalog_updated_gen(&self.catalog_updates, project, generation, bundles_changed);
    }
    #[must_use]
    pub(crate) fn server_generation(&self) -> u64 {
        self.server_generation
            .load(Ordering::Acquire)
            .max(self.engine.current_generation_id())
    }
    pub(crate) fn set_server_generation(&self, generation: u64) {
        self.server_generation
            .fetch_max(generation, Ordering::AcqRel);
    }
    #[must_use]
    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }
    pub(crate) fn mark_draining(
        &self,
        drain_url: String,
        replacement_url: String,
        client: Arc<crate::daemon_handoff::DrainClient>,
    ) {
        *lock(&self.drain_url) = Some(drain_url);
        *lock(&self.replacement_url) = Some(replacement_url);
        *lock(&self.drain_client) = Some(client);
        self.draining.store(true, Ordering::Release);
        // Wake reload-related background work (config file watcher, SIGUSR1
        // listener) so a draining predecessor stops reloading configs.
        self.drain_token.cancel();
    }
    /// Like `spawn_background`, but the task additionally stops once this
    /// process enters draining mode, so draining predecessors do not keep
    /// running reload work (config watcher, SIGUSR1 Tier 1 reloads).
    pub(crate) fn spawn_background_until_drained(
        &self,
        fut: impl Future<Output = ()> + Send + 'static,
    ) {
        let drained = self.drain_token.clone();
        self.spawn_background(async move {
            tokio::select! {
                () = drained.cancelled() => {}
                () = fut => {}
            }
        });
    }
    #[must_use]
    pub(crate) fn drain_client(&self) -> Option<Arc<crate::daemon_handoff::DrainClient>> {
        lock(&self.drain_client).clone()
    }
    #[must_use]
    pub(crate) fn drain_url(&self) -> Option<String> {
        lock(&self.drain_url)
            .clone()
            .or_else(|| self.draining_peers.any_drain_url())
    }
    #[must_use]
    pub(crate) fn replacement_url(&self) -> Option<String> {
        lock(&self.replacement_url).clone()
    }
    #[must_use]
    pub(crate) fn tui_build_id(&self) -> String {
        lock(&self.tui_build_id).clone()
    }
    pub(crate) fn refresh_tui_build_id(&self) -> String {
        let next = compute_tui_build_id();
        *lock(&self.tui_build_id) = next.clone();
        next
    }
    #[must_use]
    pub(crate) fn compute_tui_web_build_id() -> String {
        compute_tui_web_build_id()
    }
    #[must_use]
    pub(crate) fn tui_web_build_id(&self) -> String {
        lock(&self.tui_web_build_id).clone()
    }
    pub(crate) fn refresh_tui_web_build_id(&self) -> String {
        let next = compute_tui_web_build_id();
        *lock(&self.tui_web_build_id) = next.clone();
        next
    }
    pub(crate) fn notify_update_progress(&self, ev: hya_api::v2::UpdateProgress) {
        let _ = self.update_progress.send(ev);
    }
    #[must_use]
    pub(crate) fn is_update_in_progress(&self) -> bool {
        self.update_in_progress.load(Ordering::Acquire)
    }
    #[must_use]
    pub(crate) fn try_start_update(&self) -> Option<UpdateInProgressGuard> {
        (!self.update_in_progress.swap(true, Ordering::AcqRel))
            .then(|| UpdateInProgressGuard(Arc::clone(&self.update_in_progress)))
    }
    pub(crate) fn notify_server_generation_available(
        &self,
        ev: hya_api::v2::ServerGenerationAvailable,
    ) {
        let _ = self.server_gen_updates.send(ev);
    }
    pub(crate) fn notify_session_generation_changed(
        &self,
        session: SessionId,
        ev: hya_api::v2::SessionGenerationChanged,
    ) {
        let _ = self.session_gen_updates.send((session, ev));
    }
    pub(crate) fn notify_session_handoff(&self, sessions: &[SessionId]) {
        for &sid in sessions {
            let _ = self.session_handoffs.send(sid);
        }
    }
    /// Collect `root` and all transitive descendant sessions using BFS.
    pub(crate) async fn collect_session_tree(&self, root: SessionId) -> Vec<SessionId> {
        let mut sessions = vec![root];
        let mut seen = HashSet::from([root]);
        let mut idx = 0;
        while let Some(&parent) = sessions.get(idx) {
            if let Ok(children) = self.store().list_child_sessions(parent).await {
                for child in children {
                    if seen.insert(child) {
                        sessions.push(child);
                    }
                }
            }
            idx += 1;
        }
        sessions
    }
    /// Return whether `session` is a root session (has no parent).
    pub(crate) async fn is_root_session(&self, session: SessionId) -> bool {
        matches!(self.frames.resolve_parent(self, session).await, Some(None))
    }
    pub(crate) fn set_reload_control(&self, control: Arc<dyn ServerReloadControl>) {
        let _ = self.reload_control.set(control);
    }
    #[must_use]
    pub(crate) fn reload_control(&self) -> Option<Arc<dyn ServerReloadControl>> {
        self.reload_control.get().cloned()
    }
    pub(crate) fn notify_projects_updated(&self) {
        let _ = self.projects_updates.send(());
    }
    fn start_with(&self, s: SessionId, quiet: bool) -> Option<RunGuard> {
        (!self.engine.has_active_service_work(s))
            .then(|| self.runs.start_with(s, quiet))
            .flatten()
    }
    pub(crate) fn start_run(&self, s: SessionId) -> Option<RunGuard> {
        self.start_with(s, false)
    }
    pub(crate) fn reserve_quiet(&self, s: SessionId) -> Option<RunGuard> {
        self.start_with(s, true)
    }
    pub(crate) fn is_busy(&self, s: SessionId) -> bool {
        self.runs.is_busy(s) || self.engine.has_active_service_work(s) || self.engine.turn_active(s)
    }
    pub(crate) async fn cancel_run(&self, s: SessionId) -> bool {
        let turn = self.engine.stop_user_turn(s).await;
        let model = self.runs.cancel(s);
        let service = self.engine.cancel_service_work(s).await;
        turn || model || service
    }
    pub(crate) async fn delete_session(&self, session: SessionId) -> Result<bool, ApiError> {
        if let Some(peer) = self.draining_peers.peer_for_session(session) {
            let _ = peer.unpin_and_reload_session(session, true).await;
        }
        self.engine.ensure_session_delete_allowed(session).await?;
        let (mut sessions, mut visited, mut i) = (vec![session], HashSet::from([session]), 0);
        while let Some(&parent) = sessions.get(i) {
            sessions.extend(
                self.store()
                    .list_child_sessions(parent)
                    .await?
                    .into_iter()
                    .filter(|c| visited.insert(*c)),
            );
            i += 1;
        }
        let deleting = self
            .runs
            .begin_delete(sessions.clone())
            .ok_or_else(ApiError::session_busy)?;
        let settle = async {
            for &s in &sessions {
                self.cancel_run(s).await;
            }
            self.runs.wait_sessions_idle(&sessions).await;
            for &s in &sessions {
                let _ = self.engine.cancel_service_work(s).await;
            }
            for &s in &sessions {
                self.engine.wait_service_work_idle(s).await?;
            }
            for &s in &sessions {
                self.engine.stop_user_turn(s).await;
                if !self.engine.wait_turn_idle(s, DRAIN_DEADLINE).await {
                    return Err(ApiError::unavailable(
                        "session deletion timed out waiting for turn writers; no sessions were deleted",
                    ));
                }
            }
            Ok(())
        };
        tokio::time::timeout(DRAIN_DEADLINE, settle)
            .await
            .map_err(|_| ApiError::unavailable("session deletion timed out waiting for active writers; no sessions were deleted"))??;
        let deleted = self.engine.delete_session(session).await?;
        if deleted {
            deleting.deleted();
            self.frames.forget_sessions(&sessions);
            self.msg_cache.forget_sessions(&sessions);
            self.session_cache.forget_sessions(&sessions);
        }
        Ok(deleted)
    }
}

/// RAII guard clearing [`ServerState::update_in_progress`] when an in-app
/// update or rollback task finishes (or aborts).
pub(crate) struct UpdateInProgressGuard(Arc<AtomicBool>);

impl Drop for UpdateInProgressGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(crate) fn publish_catalog_updated(
    sender: &broadcast::Sender<Value>,
    project: Option<ProjectId>,
) {
    publish_catalog_updated_gen(sender, project, 0, false);
}

pub(crate) fn publish_catalog_updated_gen(
    sender: &broadcast::Sender<Value>,
    project: Option<ProjectId>,
    generation: u64,
    bundles_changed: bool,
) {
    let mut props = project.map_or_else(|| json!({}), |p| json!({ "projectId": p.to_string() }));
    if let Some(obj) = props.as_object_mut() {
        obj.insert("generation".into(), json!(generation));
        obj.insert("bundlesChanged".into(), json!(bundles_changed));
    }
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let _ = sender.send(
        json!({ "id": format!("catalog-{ms}"), "type": "catalog.updated", "properties": props }),
    );
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn display_text_host_policy_watchers_and_runs() {
        assert_eq!(display_text("ok\tretry\nnext"), "ok\tretry\nnext");
        assert_eq!(display_text("\u{1b}[31mred\u{1b}[0m"), "red");
        assert_eq!(display_text("a\u{1b}]0;x\u{7}b\u{1b}]8;;u\u{1b}\\c"), "abc");
        assert_eq!(display_text("a\u{0}\u{7}\r\u{8}\u{7f}\u{9b}b"), "ab");
        let p = HostPolicy::with_hosts(["Hya.Example.Lan.", "fe80::1"]).unwrap();
        assert!(
            p.allows("localhost:3250") && p.allows("HYA.EXAMPLE.LAN") && p.allows("[fe80::1]:80")
        );
        assert!(
            !p.allows("evil.example") && !p.allows("user@localhost") && !p.allows("localhost:")
        );
        assert!(HostPolicy::with_hosts(["host:80"]).is_err());
        assert_eq!(
            percent_encode("a b%é", |b| (0x20..0x7f).contains(&b) && b != b'%'),
            "a b%25%C3%A9"
        );
        let w = SessionWatchers::default();
        let mut rx = w.claim_receiver().unwrap();
        let s = SessionId::new();
        let (a, b) = (w.try_watch(s).unwrap(), w.try_watch(s).unwrap());
        drop(a);
        assert!(rx.try_recv().is_err());
        drop(b);
        let due = rx.try_recv().unwrap();
        assert!(w.current(&due));
        let r = w.begin_reap(&due).unwrap();
        assert!(w.try_watch(s).is_none());
        drop(r);
        assert!(w.current(&due));
        let runs = RunRegistry::default();
        for deleted in [false, true] {
            let run = runs.start_with(s, false).unwrap();
            let turn = MessageId::new();
            let c = run.admitted(turn);
            let wr = runs.subscribe_completion(s, turn).unwrap();
            let d = runs.begin_delete(vec![s]).unwrap();
            drop(run);
            c.publish(TurnInfo::default());
            assert!(wr.borrow().is_none());
            if deleted {
                d.deleted();
            }
            drop(d);
            assert!(matches!(
                (&*wr.borrow(), deleted),
                (Some(CompletionResult::Finished(_)), false)
                    | (Some(CompletionResult::Deleted), true)
            ));
        }
        let (t1, t2) = (MessageId::new(), MessageId::new());
        let r1 = runs.start_with(s, false).unwrap();
        r1.admitted(t1);
        drop(r1);
        let r2 = runs.start_with(s, false).unwrap();
        r2.admitted(t2);
        assert!(!runs.cancel_matching(s, &t1.to_string(), || panic!("stale")));
        assert!(runs.cancel_matching(s, &t2.to_string(), || {}));
        assert!(r2.token().is_cancelled());
    }

    #[test]
    fn build_ids_prefer_release_manifest_and_hash_assets_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let tui_dir = dir.path().join("lib/hya/tui");
        let web_dir = dir.path().join("lib/hya/tui-web/dist/web");
        std::fs::create_dir_all(tui_dir.join("dist")).unwrap();
        std::fs::create_dir_all(&web_dir).unwrap();
        std::fs::write(tui_dir.join("dist/app.js"), b"console.log('v1');").unwrap();
        std::fs::write(web_dir.join("index.html"), b"<html>v1</html>").unwrap();

        let id_tui_1 = compute_tui_build_id_from_root(dir.path()).unwrap();
        let id_web_1 = compute_tui_web_build_id_from_root(dir.path()).unwrap();
        assert!(id_tui_1.starts_with(crate::version::BACKEND_VERSION));
        assert!(id_web_1.starts_with(crate::version::BACKEND_VERSION));

        // Changing content changes the content-digest build ID deterministically.
        std::fs::write(tui_dir.join("dist/app.js"), b"console.log('v2');").unwrap();
        std::fs::write(web_dir.join("index.html"), b"<html>v2</html>").unwrap();
        let id_tui_2 = compute_tui_build_id_from_root(dir.path()).unwrap();
        let id_web_2 = compute_tui_web_build_id_from_root(dir.path()).unwrap();
        assert_ne!(id_tui_1, id_tui_2);
        assert_ne!(id_web_1, id_web_2);

        // release-manifest.json overrides the fallback digest.
        std::fs::write(
            dir.path().join("release-manifest.json"),
            r#"{
                "schema_version": 1,
                "version": "0.65.0",
                "frontend": {
                    "tui_build_id": "0.65.0-aaaaaaaaaaaa",
                    "tui_web_build_id": "0.65.0-bbbbbbbbbbbb"
                }
            }"#,
        )
        .unwrap();
        assert_eq!(
            compute_tui_build_id_from_root(dir.path()).as_deref(),
            Some("0.65.0-aaaaaaaaaaaa")
        );
        assert_eq!(
            compute_tui_web_build_id_from_root(dir.path()).as_deref(),
            Some("0.65.0-bbbbbbbbbbbb")
        );
    }
}
