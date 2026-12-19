//! ACP v1 stdio frontend to the local database's backend.
use crate::daemon;
use agent_client_protocol::{
    Client, ConnectTo, Error, Result, Stdio,
    schema::ProtocolVersion,
    v1::{ConnectionTo, Responder, schema as acp},
};
use base64::Engine as _;
use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, poll_fn},
    stream::BoxStream,
};
use hya_api::{
    sdk::{Sdk, SdkError, SessionMirror},
    v2 as pb,
};
use hya_app::app::config;
use hya_app::app::pending::{QuestionInfo, QuestionOption};
use hya_engine::engine::SessionEngine;
use hya_server::server::{
    ACP_SESSION_DEFAULTS_PATH, AcpSessionDefaultsRequest, AcpSessionDefaultsResponse,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fmt::Write as _,
    os::unix::fs::PermissionsExt,
    path::{Component, Path, PathBuf},
    process::Stdio as ProcStdio,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    task::Poll,
    time::Duration,
};
use tokio::{net::UnixListener, process::Command, sync::Notify};
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};

use acp::*;
use pb::{
    ApprovalScope as ASc, AuthStatus, FinishReason, InteractionType,
    PermissionGroupDecision as PGD, Role, TodoStatus, ToolExecutionState as TES, TurnState,
    respond_interaction_request::Response as R, stream_event::Payload as P,
};

type Editor = ConnectionTo<Client>;
type Live<'a> = BoxStream<'a, std::result::Result<pb::StreamFrame, SdkError>>;
type SdkRes<T> = std::result::Result<T, SdkError>;
const TUI_COMMANDS: [&str; 4] = ["help", "model", "clear", "sessions"];
const TURN_POLL: Duration = Duration::from_millis(350);
const BUSY_MS: [u64; 10] = [100, 150, 250, 400, 600, 800, 1000, 1000, 1000, 1000];
const GROUP_ALLOW: [(&str, &str, ASc); 4] = [
    ("allow_step", "Allow for this step", ASc::Step),
    ("allow_turn", "Allow for this turn", ASc::Turn),
    ("allow_session", "Allow for this session", ASc::Session),
    ("allow_always", "Always allow", ASc::Always),
];

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
fn ne(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_owned())
}
fn js<'a>(v: Option<&'a Value>, k: &str) -> Option<&'a str> {
    v.and_then(|v| v[k].as_str())
}
fn inv(m: impl Into<String>) -> Error {
    Error::invalid_params().data(m.into())
}
fn is_auth_required(e: &Error) -> bool {
    e.code == Error::auth_required().code
}
/// A failed turn. A provider can fail without a cause, so the JSON-RPC
/// message falls back to a generic one rather than going out empty.
fn failed_turn(code: String, msg: String) -> Error {
    if code == "provider_auth" {
        let hint = "Configure the provider or run `hya auth login <provider>` in a terminal.";
        return Error::auth_required().data(json!({"code": code, "message": msg, "hint": hint}));
    }
    let msg = if msg.trim().is_empty() {
        "Turn failed without an error message".to_owned()
    } else {
        msg
    };
    Error::new(-32011, msg).data(json!({"code": code}))
}
/// `-32012`: a valid MCP server from `mcpServers` could not start. The daemon's
/// message names the server and the failing phase; malformed input stays `-32602`.
fn peers(e: &anyhow::Error) -> Error {
    match e.downcast_ref::<tonic::Status>() {
        Some(s) if s.code() == tonic::Code::Unavailable => {
            Error::new(-32012, s.message()).data(json!({"code": "mcp_startup_failed"}))
        }
        Some(status) => inv(status.message()),
        None => inv(e.to_string()),
    }
}
fn unk(id: &str) -> Error {
    Error::new(-32002, "Unknown session").data(json!({"sessionId": id}))
}
fn miss(c: &str) -> bool {
    matches!(c, "session_not_found" | "invalid_argument")
}
fn api(e: SdkError) -> Error {
    match e {
        SdkError::Api { ref code, .. } if code == "session_busy" => {
            Error::new(-32010, "Session is busy")
        }
        SdkError::Api { code, message } if code == "invalid_argument" => inv(message),
        other => Error::into_internal_error(other),
    }
}
fn ok<T>(r: SdkRes<T>) -> Result<T> {
    r.map_err(api)
}
fn sok<T>(id: &str, r: SdkRes<T>) -> Result<T> {
    match r {
        Err(SdkError::Api { code, .. }) if miss(&code) => Err(unk(id)),
        other => ok(other),
    }
}
fn roots_error(e: SdkError) -> Error {
    match e {
        SdkError::Api { code, message } if code == "project_untrusted" => inv(message),
        other => api(other),
    }
}
fn roots_session_result<T>(id: &str, r: SdkRes<T>) -> Result<T> {
    match r {
        Err(SdkError::Api { code, .. }) if code == "session_not_found" => Err(unk(id)),
        other => other.map_err(roots_error),
    }
}
fn ev_of(f: pb::StreamFrame) -> Option<pb::StreamEvent> {
    match f.frame {
        Some(pb::stream_frame::Frame::Event(e)) => Some(e),
        _ => None,
    }
}
fn wants_of(c: &ClientCapabilities) -> u8 {
    let sc = c.session.as_ref();
    let e = u8::from(c.elicitation.as_ref().is_some_and(|x| x.form.is_some()));
    let co = u8::from(sc.is_some_and(|s| s.compaction.is_some()));
    let n = u8::from(sc.is_some_and(|s| s.notices.is_some()));
    e | (co << 1) | (n << 2)
}
async fn paginate<T, R, Fut: std::future::Future<Output = SdkRes<R>>>(
    mut f: impl FnMut(pb::PageRequest) -> Fut,
    mut ex: impl FnMut(R) -> (Vec<T>, Option<pb::PageInfo>),
) -> Result<Vec<T>> {
    let (mut out, mut cursor) = (Vec::new(), String::new());
    loop {
        let (items, info) = ex(ok(f(pb::PageRequest { cursor, limit: 500 }).await)?);
        out.extend(items);
        let Some(n) = info.filter(|n| n.has_more) else {
            return Ok(out);
        };
        cursor = n.next_cursor;
    }
}
async fn usable_models(sdk: &Sdk) -> Result<Vec<pb::ModelSummary>> {
    let mut models = paginate(
        |p| async move { sdk.list_models(&p).await },
        |r| (r.models, r.page),
    )
    .await?;
    models.retain(|m| {
        matches!(
            AuthStatus::try_from(m.auth),
            Ok(AuthStatus::Credentialed | AuthStatus::NotApplicable)
        )
    });
    Ok(models)
}

/// Terminal sign-in methods for the providers declared in `models.toml` that lack a
/// usable credential. A declared provider is `Unauthenticated` when it has no credential
/// source. Local runtimes, declared or found by local discovery, need no credential.
fn sign_in_methods(
    declared: &HashSet<String>,
    providers: Vec<pb::ProviderSummary>,
) -> impl Iterator<Item = AuthMethod> + '_ {
    providers.into_iter().filter_map(move |p| {
        (declared.contains(&p.id)
            && !config::is_local_provider(&p.id)
            && matches!(
                AuthStatus::try_from(p.auth),
                Ok(AuthStatus::Unauthenticated
                    | AuthStatus::AuthRequired
                    | AuthStatus::AuthRejected)
            ))
        .then(|| {
            AuthMethod::Terminal(
                AuthMethodTerminal::new(format!("login:{}", p.id), format!("Sign in to {}", p.id))
                    .args(vec!["--login".into(), p.id]),
            )
        })
    })
}

fn auth_snapshot(models: &[pb::ModelSummary], saved: Vec<String>) -> AuthStatusResponse {
    let state = if models.is_empty() {
        AuthState::Unauthenticated
    } else if models
        .iter()
        .any(|m| m.auth == AuthStatus::Credentialed as i32)
    {
        AuthState::Authenticated
    } else {
        AuthState::NotRequired
    };
    // ListProviderAuth returns only sorted provider IDs, never the credentials.
    AuthStatusResponse::new(state).accounts(saved.into_iter().map(AuthAccount::new).collect())
}

// A daemon handoff can retire a pooled HTTP connection while ACP is waiting
// for a turn. Only repeat observations. A prompt, approval or cancellation
// may already have been applied even when its response never arrived.
async fn read_during_turn<T, F: std::future::Future<Output = SdkRes<T>>>(
    mut read: impl FnMut() -> F,
) -> SdkRes<T> {
    let mut delays = [50, 100, 200].into_iter();
    loop {
        let result = read().await;
        // reqwest reports a truncated HTTP body as Decode. Malformed JSON
        // is a separate SdkError::StreamDecode and must surface immediately.
        if let Err(SdkError::Http(e)) = &result
            && (e.is_connect() || e.is_request() || e.is_body() || e.is_decode() || e.is_timeout())
            && let Some(ms) = delays.next()
        {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            continue;
        }
        return result;
    }
}

async fn next_events(
    sdk: &Sdk,
    id: &str,
    since: u64,
) -> SdkRes<Option<(u64, Vec<pb::StreamEvent>)>> {
    let p = sdk.list_events(id, since).await?;
    Ok((p.next_seq > since).then_some((p.next_seq, p.events)))
}

fn defaults_http() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .build()
}
/// Whether the daemon at `url` has the session-defaults route. `hya acp` also accepts
/// daemons from before it; those answer 404 for the path.
async fn serves_session_defaults(url: &str) -> reqwest::Result<bool> {
    let probe = defaults_http()?
        .get(format!("{url}{ACP_SESSION_DEFAULTS_PATH}"))
        .send()
        .await?;
    Ok(probe.status() != reqwest::StatusCode::NOT_FOUND)
}
async fn session_defaults(
    url: &str,
    req: &AcpSessionDefaultsRequest,
) -> Result<AcpSessionDefaultsResponse> {
    let response = defaults_http()
        .map_err(Error::into_internal_error)?
        .post(format!("{url}{ACP_SESSION_DEFAULTS_PATH}"))
        .json(req)
        .send()
        .await
        .map_err(Error::into_internal_error)?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.json::<Value>().await.unwrap_or_default();
        let error = &body["error"];
        // A missing route answers 404 without the API's error body.
        if status == reqwest::StatusCode::NOT_FOUND && error.is_null() {
            return Err(Error::method_not_found().data(
                "the running hya daemon is older than this `hya acp` and does not serve `session/options`; run `hya server restart` for this database",
            ));
        }
        return Err(api(SdkError::Api {
            code: error["code"].as_str().unwrap_or_default().into(),
            message: error["message"]
                .as_str()
                .map_or_else(|| status.to_string(), str::to_owned),
        }));
    }
    response
        .json::<AcpSessionDefaultsResponse>()
        .await
        .map_err(Error::into_internal_error)
}

async fn checked_cwd(cwd: &Path) -> Result<PathBuf> {
    let bad = || inv("cwd must be an existing absolute directory");
    cwd.is_absolute().then_some(()).ok_or_else(bad)?;
    let canon = tokio::fs::canonicalize(cwd).await.map_err(|_| bad())?;
    tokio::fs::metadata(&canon)
        .await
        .is_ok_and(|m| m.is_dir())
        .then_some(())
        .ok_or_else(bad)?;
    hya_app::app::config::preflight_trust(&canon, None).map_err(|e| inv(e.to_string()))?;
    Ok(canon)
}

fn session_instructions(prompt: SystemPrompt) -> Result<String> {
    if prompt.mode != SystemPromptMode::Append {
        return Err(inv("systemPrompt only supports append mode"));
    }
    let blocks = prompt
        .content
        .iter()
        .map(|block| match block {
            ContentBlock::Text(block) => Ok(block.text.as_str()),
            _ => Err(inv("systemPrompt content must contain only text blocks")),
        })
        .collect::<Result<Vec<_>>>()?;
    let text = blocks.join("\n\n");
    SessionEngine::validate_session_instructions(Some(&text)).map_err(|e| inv(e.to_string()))?;
    Ok(text)
}

fn validate_initial_options(initial: &[InitialSessionConfigOption]) -> Result<()> {
    let mut seen = HashSet::new();
    for option in initial {
        if !seen.insert(&option.config_id) {
            return Err(inv(format!(
                "duplicate config option `{}`",
                option.config_id.0
            )));
        }
    }
    Ok(())
}

#[derive(Default)]
struct Config(
    Vec<pb::PermissionModeSummary>,
    Vec<pb::ModelSummary>,
    String,
    String,
    String,
);
impl Config {
    async fn read(sdk: &Sdk, s: &pb::SessionInfo) -> Result<Self> {
        let modes = ok(sdk.list_session_permission_modes(&s.id).await)?.modes;
        let models = usable_models(sdk).await?;
        let mut c = Self(modes, models, String::new(), String::new(), String::new());
        c.follow(s);
        Ok(c)
    }
    fn follow(&mut self, s: &pb::SessionInfo) {
        self.2.clone_from(&s.permission_mode);
        self.set_model(s.model.as_ref());
    }
    fn set_model(&mut self, model: Option<&pb::ModelRef>) {
        if let Some(m) = model {
            self.3 = format!("{}/{}", m.provider_id, m.model_id);
            self.4.clone_from(&m.variant);
        }
    }
    fn cur(&self) -> Option<&pb::ModelSummary> {
        self.1.iter().find(|m| m.id == self.3)
    }
    fn views(&self) -> (SessionModeState, Vec<SessionConfigOption>) {
        use SessionConfigOption as O;
        use SessionConfigOptionCategory as C;
        use SessionConfigSelectOption as S;
        let (mut ms, mut sm, mut md) = (Vec::new(), Vec::new(), Vec::new());
        for m in &self.0 {
            let d = ne(&m.description);
            ms.push(SessionMode::new(m.id.clone(), m.title.clone()).description(d.clone()));
            sm.push(S::new(m.id.clone(), m.title.clone()).description(d));
        }
        if self.cur().is_none() && !self.3.is_empty() {
            md.push(S::new(self.3.clone(), self.3.clone()));
        }
        for m in &self.1 {
            let n = if m.display_name.is_empty() {
                &m.id
            } else {
                &m.display_name
            };
            md.push(S::new(m.id.clone(), n.clone()).description(m.id.clone()));
        }
        let mut opts = vec![
            O::select("mode", "Mode", self.2.clone(), sm).category(C::Mode),
            O::select("model", "Model", self.3.clone(), md).category(C::Model),
        ];
        let eff = self.cur().map_or(&[][..], |m| &m.reasoning_variants);
        if !eff.is_empty() {
            let mut ch = vec![S::new("default", "default")];
            for e in eff {
                ch.push(S::new(e.clone(), e.clone()));
            }
            let cur = ne(&self.4).unwrap_or_else(|| "default".into());
            opts.push(O::select("effort", "Thinking effort", cur, ch).category(C::ThoughtLevel));
        }
        (SessionModeState::new(self.2.clone(), ms), opts)
    }
    fn update(
        &self,
        sid: &str,
        id: &str,
        val: &SessionConfigOptionValue,
    ) -> Result<pb::UpdateSessionRequest> {
        let u = || inv(format!("unknown value for `{id}`"));
        let v = val.as_value_id().ok_or_else(u)?.0.as_ref();
        let mut req = pb::UpdateSessionRequest {
            session: sid.into(),
            ..Default::default()
        };
        let mr = |m: &str, e: &str| ne(e).map_or_else(|| m.into(), |e| format!("{m}#{e}"));
        let eff = self.cur().map_or(&[][..], |m| &m.reasoning_variants);
        match id {
            "mode" if self.0.iter().any(|m| m.id == v) => req.permission_mode = Some(v.into()),
            "model" if v == self.3 => req.model = Some(mr(v, &self.4)),
            "model" => {
                let m = self.1.iter().find(|m| m.id == v).ok_or_else(u)?;
                let has = m.reasoning_variants.contains(&self.4);
                req.model = Some(mr(v, if has { &self.4 } else { "" }));
            }
            "effort" if v == "default" => req.model = Some(mr(&self.3, "")),
            "effort" if eff.iter().any(|e| e == v) => req.model = Some(mr(&self.3, v)),
            "mode" | "effort" => return Err(u()),
            _ => return Err(inv(format!("unknown config option `{id}`"))),
        }
        Ok(req)
    }
}

async fn bridge_mcp(
    lis: UnixListener,
    s: McpServerStdio,
    cwd: PathBuf,
    stop: CancellationToken,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    let (st, _) = tokio::select! { a = lis.accept() => a?, () = stop.cancelled() => return Ok(()) };
    anyhow::ensure!(
        st.peer_cred()?.uid() == unsafe { libc::geteuid() },
        "unexpected MCP peer"
    );
    let mut cmd = Command::new(&s.command);
    cmd.args(s.args)
        .envs(s.env.into_iter().map(|v| (v.name, v.value)))
        .current_dir(cwd);
    cmd.stdin(ProcStdio::piped())
        .stdout(ProcStdio::piped())
        .stderr(ProcStdio::inherit());
    let mut ch = crate::plugin::child_io::GroupChild::spawn(&mut cmd)
        .with_context(|| format!("start {}", s.command.display()))?;
    let (mut rd, mut wr) = st.into_split();
    let (stdout, stdin) = ch.take_stdio();
    let mut ci = stdin.context("missing MCP input")?;
    let mut co = stdout.context("missing MCP output")?;
    let copied = tokio::select! {
        r = tokio::io::copy(&mut rd, &mut ci) => r,
        r = tokio::io::copy(&mut co, &mut wr) => r,
        r = ch.wait() => { anyhow::ensure!(r?.success(), "MCP server exited non-zero"); return Ok(()); }
        () = stop.cancelled() => Ok(0),
    };
    ch.kill_group()?;
    ch.wait().await?;
    copied?;
    Ok(())
}

async fn open_peers(
    url: &str,
    cwd: &Path,
    model: String,
    servers: Vec<McpServer>,
    sid: &str,
    temp_chat: bool,
) -> anyhow::Result<(DropGuard, CancellationToken)> {
    let (mut dir, stop, mut peers) = (None, CancellationToken::new(), Vec::new());
    let guard = stop.clone().drop_guard();
    for srv in servers {
        let mut p = pb::SessionMcpPeer::default();
        let (tr, u, hdrs) = match srv {
            McpServer::Stdio(s) => {
                anyhow::ensure!(
                    s.command.is_absolute(),
                    "MCP command must be an absolute path"
                );
                let d = match &dir {
                    Some(d) => d,
                    None => {
                        let mut b = tempfile::Builder::new();
                        b.prefix("hya-acp-")
                            .permissions(std::fs::Permissions::from_mode(0o700));
                        dir.insert(b.tempdir_in("/tmp")?)
                    }
                };
                let sock = d
                    .path()
                    .join(format!("peer-{}", hya_domain::domain::SessionId::new()));
                let lis = UnixListener::bind(&sock)?;
                (p.name, p.socket) = (s.name.clone(), sock.to_string_lossy().into());
                peers.push(p);
                let (cwd, stop, name) = (cwd.to_path_buf(), stop.clone(), s.name.clone());
                tokio::spawn(async move {
                    if let Err(e) = bridge_mcp(lis, s, cwd, stop).await {
                        eprintln!("hya acp: MCP server `{name}`: {e:#}");
                    }
                });
                continue;
            }
            McpServer::Http(s) => {
                p.name = s.name;
                ("http", s.url, s.headers)
            }
            McpServer::Sse(s) => {
                p.name = s.name;
                ("sse", s.url, s.headers)
            }
            _ => anyhow::bail!("unsupported MCP server transport"),
        };
        for h in hdrs {
            p.headers.push(pb::McpHeader {
                name: h.name,
                value: h.value,
            });
        }
        (p.url, p.transport) = (u, tr.into());
        peers.push(p);
    }
    let req = pb::OpenMcpSessionRequest {
        workdir: cwd.to_string_lossy().into(),
        model,
        peers,
        session: sid.into(),
        ephemeral: false,
        temp_chat,
    };
    let mut cli = pb::mcp_client::McpClient::connect(url.to_owned()).await?;
    let mut lease = cli.open_mcp_session(req).await?.into_inner();
    anyhow::ensure!(
        lease.message().await?.is_some(),
        "MCP lease ended before the session was ready"
    );
    let disc = CancellationToken::new();
    let closed = disc.clone();
    tokio::spawn(async move {
        tokio::select! { _ = lease.message() => closed.cancel(), () = stop.cancelled() => {} }
    });
    Ok((guard, disc))
}

/// The daemon serving this database. `hya update` and `hya server restart` replace it with
/// one on a new port, so the URL is re-resolved whenever the cached one stops answering.
#[derive(Default)]
struct Backend {
    spec: Option<daemon::DaemonSpec>,
    url: Mutex<String>,
    /// The daemon at `url` predates `CreateTurnRequest.await_background_work`.
    no_follow: AtomicBool,
}
impl Backend {
    /// The URL of the daemon now serving the database. With `start`, launch one when none
    /// runs (as `hya acp` does at startup); otherwise only adopt a daemon started elsewhere.
    async fn live(&self, start: bool) -> Result<String> {
        let cur = lock(&self.url).clone();
        let Some(spec) = &self.spec else {
            return Ok(cur);
        };
        if crate::discovery::probe(&cur, Duration::from_secs(2)).await {
            return Ok(cur);
        }
        let url = if start {
            daemon::start(spec, daemon::START_WAIT)
                .await
                .map_err(|e| Error::internal_error().data(format!("{e:#}")))?
                .discovery
                .url
        } else {
            crate::discovery::running(&spec.db)
                .await
                .ok_or_else(|| Error::internal_error().data("the hya daemon is not running"))?
                .url
        };
        if *lock(&self.url) != url {
            self.no_follow.store(false, Relaxed);
        }
        lock(&self.url).clone_from(&url);
        Ok(url)
    }
    async fn sdk(&self, dir: &str) -> Result<Sdk> {
        Sdk::for_local_daemon(self.live(true).await?, dir).map_err(Error::into_internal_error)
    }
}

/// Editor MCP servers attached to a session, kept to reattach them on a new daemon.
struct Peers {
    cwd: PathBuf,
    model: String,
    servers: Vec<McpServer>,
    temp: bool,
    lease: Mutex<(String, DropGuard, CancellationToken)>,
}

struct Session {
    backend: Arc<Backend>,
    sdk: Mutex<(String, Arc<Sdk>)>,
    id: String,
    workdir: PathBuf,
    observed: Mutex<(SessionMirror, Updates)>,
    active: Mutex<Option<CancellationToken>>,
    idle: Arc<Notify>,
    seen: AtomicU64,
    plan_operations: bool,
    stopping: AtomicBool,
    peers: Option<Peers>,
    config: Mutex<Config>,
    commands: Vec<String>,
    _watch: DropGuard,
}
impl Session {
    fn sdk(&self) -> Arc<Sdk> {
        lock(&self.sdk).1.clone()
    }
    /// Follows the daemon to its current URL. With `peers`, also reattaches editor MCP
    /// servers whose lease ended with a previous daemon.
    async fn rebind(&self, start: bool, peers: bool) -> Result<()> {
        let url = self.backend.live(start).await?;
        {
            let mut s = lock(&self.sdk);
            if s.0 != url {
                let sdk = Sdk::for_local_daemon(&url, s.1.directory())
                    .map_err(Error::into_internal_error)?;
                *s = (url.clone(), Arc::new(sdk));
            }
        }
        let Some(p) = self.peers.as_ref().filter(|_| peers) else {
            return Ok(());
        };
        let (old, closed) = {
            let l = lock(&p.lease);
            (l.0.clone(), l.2.is_cancelled())
        };
        if !closed {
            return Ok(());
        }
        let gone = || Error::new(-32011, "Session MCP connection closed");
        if old == url {
            return Err(gone());
        }
        let (g, d) = open_peers(
            &url,
            &p.cwd,
            p.model.clone(),
            p.servers.clone(),
            &self.id,
            p.temp,
        )
        .await
        .map_err(|e| gone().data(format!("{e:#}")))?;
        *lock(&p.lease) = (url, g, d);
        Ok(())
    }
    fn wm(&self) -> u64 {
        self.seen.load(Relaxed)
    }
    fn send(&self, c: &Editor, u: SessionUpdate) -> Result<()> {
        c.send_notification(SessionNotification::new(self.id.clone(), u))
    }
    fn cancel(&self) {
        if let Some(t) = lock(&self.active).as_ref() {
            t.cancel();
        }
    }
    // Idle streaming and pre-prompt catch-up continue the same load replay.
    fn observe(&self, c: &Editor, ev: pb::StreamEvent) -> Result<()> {
        if ev.seq != 0 && ev.seq <= self.wm() {
            return Ok(());
        }
        if ev.session.is_empty() || ev.session == self.id {
            let (mirror, updates) = &mut *lock(&self.observed);
            // A new turn no longer needs the preceding turn's message bodies or offsets.
            if let Some(P::MessageStarted(m)) = &ev.payload
                && m.role == Role::User as i32
                && mirror.message(&m.message).is_none()
            {
                *mirror = SessionMirror::default();
                updates.1.clear();
                updates.2.clear();
            }
            let frame = pb::StreamFrame {
                frame: Some(pb::stream_frame::Frame::Event(ev)),
            };
            mirror.apply(&frame);
            let Some(pb::stream_frame::Frame::Event(ev)) = &frame.frame else {
                return Ok(());
            };
            if let Some(msg) = updated_message(mirror, ev) {
                for update in updates.message(msg) {
                    self.send(c, update)?;
                }
            }
            return self.publish(c, ev);
        }
        self.publish(c, &ev)
    }
    fn publish(&self, c: &Editor, ev: &pb::StreamEvent) -> Result<()> {
        if ev.seq != 0 && ev.seq <= self.wm() {
            return Ok(());
        }
        if ev.session.is_empty() || ev.session == self.id {
            match &ev.payload {
                Some(P::SessionUpdated(u)) => {
                    if let Some(t) = &u.title {
                        self.send(
                            c,
                            SessionUpdate::SessionInfoUpdate(
                                SessionInfoUpdate::new().title(t.clone()),
                            ),
                        )?;
                    }
                    if u.permission_mode.is_some() || u.model.is_some() {
                        let mut cfg = lock(&self.config);
                        if let Some(m) = &u.permission_mode {
                            cfg.2.clone_from(m);
                        }
                        if let Some(m) = &u.model {
                            let (id, ef) = m.split_once('#').unwrap_or((m, ""));
                            (cfg.3, cfg.4) = (id.into(), ef.into());
                        }
                        self.seen.fetch_max(ev.seq, Relaxed);
                        if let Some(m) = &u.permission_mode {
                            self.send(
                                c,
                                SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(m.clone())),
                            )?;
                        }
                        self.send(
                            c,
                            SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(
                                cfg.views().1,
                            )),
                        )?;
                    }
                }
                Some(P::TodoUpdated(t)) => {
                    self.send(c, plan(&t.items, &self.id, self.plan_operations))?;
                }
                _ => {}
            }
        }
        self.seen.fetch_max(ev.seq, Relaxed);
        Ok(())
    }
    fn stop_notice(&self, c: &Editor, w: u8, s: &pb::ServerStopping) -> Result<()> {
        if matches!(s.reason.as_str(), "upgrade" | "handoff") {
            return Ok(());
        }
        if (w & 4) != 0 && !self.stopping.swap(true, Relaxed) {
            let n = Notice::new(NoticeSeverity::Warning, "The hya daemon is stopping")
                .description(&*s.reason);
            self.send(c, SessionUpdate::Notice(n))?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Agent {
    backend: Arc<Backend>,
    model: Option<String>,
    temp: bool,
    /// The daemon found at startup serves the session-defaults route.
    options: bool,
    client: OnceLock<ClientCapabilities>,
    last_auth: tokio::sync::Mutex<Option<AuthStatusResponse>>,
    sessions: Mutex<HashMap<SessionId, Arc<Session>>>,
    shutdown: CancellationToken,
    work: TaskTracker,
}
impl Agent {
    fn ready(&self) -> Result<&ClientCapabilities> {
        self.client.get().ok_or_else(Error::invalid_request)
    }
    fn session(&self, id: &SessionId) -> Result<Arc<Session>> {
        self.ready()?;
        lock(&self.sessions)
            .get(id)
            .cloned()
            .ok_or_else(|| unk(&id.0))
    }
    async fn opened_root(&self, id: &SessionId) -> Result<Arc<Session>> {
        self.ready()?;
        // Only root sessions are ever inserted here, and a session's parent is immutable.
        if let Ok(s) = self.session(id) {
            return Ok(s);
        }
        let sdk = self.backend.sdk("").await?;
        root_session(&sdk, &id.0).await?;
        Err(unk(&id.0))
    }
    async fn terminal_auth_methods(&self) -> Result<Vec<AuthMethod>> {
        let declared: HashSet<String> = config::provider_declarations()
            .map_err(|e| Error::internal_error().data(format!("{e:#}")))?
            .into_iter()
            .map(|d| d.id)
            .collect();
        let url = self.backend.live(true).await?;
        let transport = tonic::transport::Endpoint::from_shared(url)
            .map_err(Error::into_internal_error)?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .connect_lazy();
        let mut cli = pb::catalog_client::CatalogClient::new(transport);
        let (mut methods, mut cursor) = (Vec::new(), String::new());
        loop {
            let r = cli
                .list_providers(pb::ListProvidersRequest {
                    page: Some(pb::PageRequest { cursor, limit: 500 }),
                    ..Default::default()
                })
                .await
                .map_err(Error::into_internal_error)?
                .into_inner();
            methods.extend(sign_in_methods(&declared, r.providers));
            let Some(next) = r.page.filter(|p| p.has_more) else {
                return Ok(methods);
            };
            cursor = next.next_cursor;
        }
    }
    async fn read_auth(&self) -> Result<AuthStatusResponse> {
        let url = self.backend.live(true).await?;
        let sdk = Sdk::for_local_daemon(&url, "").map_err(Error::into_internal_error)?;
        let saved = async {
            let transport = tonic::transport::Endpoint::from_shared(url)
                .map_err(Error::into_internal_error)?
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30))
                .connect_lazy();
            let mut cli = pb::auth_client::AuthClient::new(transport);
            let r = cli
                .list_provider_auth(pb::ListProviderAuthRequest {})
                .await
                .map_err(Error::into_internal_error)?;
            Ok::<_, Error>(r.into_inner().provider_ids)
        };
        let (models, saved) = tokio::try_join!(usable_models(&sdk), saved)?;
        let mut status = auth_snapshot(&models, saved);
        // An explicit offline invocation needs no credentials, even if a daemon
        // shared with another client has credentialed models in its catalog.
        if self.model.as_deref() == Some("hya/offline") {
            status.state = AuthState::NotRequired;
        }
        Ok(status)
    }
    async fn auth_status(&self, rp: Responder<AuthStatusResponse>) -> Result<()> {
        // Serialize snapshots and their reports so interleaved requests and refreshes
        // cannot overwrite a newer status with an older one.
        let mut last = self.last_auth.lock().await;
        match async {
            self.ready()?;
            self.read_auth().await
        }
        .await
        {
            Ok(status) => {
                rp.respond(status.clone())?;
                *last = Some(status);
                Ok(())
            }
            Err(e) => rp.respond_with_error(e),
        }
    }
    async fn refresh_auth(&self, c: &Editor) {
        let res: Result<()> = async {
            self.ready()?;
            let mut last = self.last_auth.lock().await;
            let status = self.read_auth().await?;
            if last.as_ref() != Some(&status) {
                c.send_notification(
                    AuthStatusUpdateNotification::new(status.state.clone())
                        .accounts(status.accounts.clone()),
                )?;
                *last = Some(status);
            }
            Ok(())
        }
        .await;
        if let Err(e) = res {
            tracing::debug!(%e, "ACP auth status refresh failed");
        }
    }
    async fn initialize(&self, req: InitializeRequest) -> Result<InitializeResponse> {
        let terminal_auth = req.client_capabilities.auth.terminal;
        self.client
            .set(req.client_capabilities)
            .map_err(|_| Error::invalid_request())?;
        let s = SessionCapabilities::new()
            .list(SessionListCapabilities::new())
            .additional_directories(SessionAdditionalDirectoriesCapabilities::new())
            .delete(SessionDeleteCapabilities::new())
            .resume(SessionResumeCapabilities::new())
            .close(SessionCloseCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .status(SessionStatusCapabilities::new())
            .options(self.options.then(SessionOptionsCapabilities::new))
            .system_prompt(SessionSystemPromptCapabilities::new())
            .fork((!self.temp).then(SessionForkCapabilities::new));
        let p = PromptCapabilities::new().image(true).embedded_context(true);
        let m = McpCapabilities::new().http(true).sse(true);
        let caps = AgentCapabilities::new()
            .load_session(true)
            .auth(AgentAuthCapabilities::new().status(AuthStatusCapabilities::new()))
            .prompt_capabilities(p)
            .mcp_capabilities(m)
            .session_capabilities(s);
        let info = Implementation::new("hya", crate::version::VERSION);
        let methods = if terminal_auth {
            self.terminal_auth_methods().await?
        } else {
            Vec::new()
        };
        Ok(InitializeResponse::new(ProtocolVersion::V1)
            .agent_info(info)
            .agent_capabilities(caps)
            .auth_methods(methods))
    }
    async fn prompt(
        self: &Arc<Self>,
        req: PromptRequest,
        rp: Responder<PromptResponse>,
        c: Editor,
    ) -> Result<()> {
        let prep: Result<_> = async {
            let s = self.opened_root(&req.session_id).await?;
            let kind = prompt_turn(req.prompt, &s.commands)?;
            let (wants, cancel) = (
                self.ready().map_or(0, wants_of),
                self.shutdown.child_token(),
            );
            let mut a = lock(&s.active);
            if a.is_some() {
                return Err(Error::new(-32010, "Session is busy"));
            }
            *a = Some(cancel.clone());
            Ok((s.clone(), kind, wants, cancel))
        }
        .await;
        let (s, kind, wants, cancel) = match prep {
            Ok(v) => v,
            Err(e) => return rp.respond_with_error(e),
        };
        let agent = self.clone();
        self.work.spawn(async move {
            let rc = rp.cancellation();
            let run = async {
                s.rebind(true, true).await?;
                run_turn(&s, c.clone(), kind, wants, &cancel).await
            };
            tokio::pin!(run);
            let r = tokio::select! { r = &mut run => r, () = rc.cancelled() => { cancel.cancel(); run.await } };
            if r.as_ref().is_err_and(is_auth_required) {
                agent.refresh_auth(&c).await;
            }
            let mut a = lock(&s.active);
            let _ = rp.respond_with_result(r);
            a.take();
            s.idle.notify_waiters();
        });
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    async fn open<R: agent_client_protocol::JsonRpcResponse>(
        &self,
        cwd: &Path,
        additional_directories: Vec<PathBuf>,
        servers: Vec<McpServer>,
        existing: Option<&str>,
        fork: bool,
        do_replay: bool,
        initial: Vec<InitialSessionConfigOption>,
        system_prompt: Option<SystemPrompt>,
        rp: Responder<R>,
        c: Editor,
        mk: impl FnOnce(String, SessionModeState, Vec<SessionConfigOption>) -> R,
    ) -> Result<()> {
        if let Err(e) = validate_initial_options(&initial) {
            return rp.respond_with_error(e);
        }
        let instructions = match system_prompt.map(session_instructions).transpose() {
            Ok(text) => text,
            Err(e) => return rp.respond_with_error(e),
        };
        let opened = self
            .build_session(
                cwd,
                additional_directories,
                servers,
                existing,
                fork,
                do_replay,
                &initial,
                instructions,
            )
            .await;
        if existing.is_none() || opened.as_ref().is_err_and(is_auth_required) {
            self.refresh_auth(&c).await;
        }
        let (sess, modes, opts, rep, cmds, st, stop, w) = match opened {
            Ok(v) => v,
            Err(e) => return rp.respond_with_error(e),
        };
        for u in rep {
            sess.send(&c, u)?;
        }
        let weak = Arc::downgrade(&sess);
        {
            let mut sessions = lock(&self.sessions);
            rp.respond(mk(sess.id.clone(), modes, opts))?;
            if let Some(p) = sessions.insert(SessionId::new(sess.id.clone()), sess.clone()) {
                p.cancel();
            }
        }
        sess.send(
            &c,
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(cmds)),
        )?;
        self.work.spawn(watch_run(weak, st, c, w, stop));
        Ok(())
    }
    async fn options(&self, req: SessionOptionsRequest) -> Result<SessionOptionsResponse> {
        self.ready()?;
        let canon = checked_cwd(&req.cwd).await?;
        let dir = canon.to_str().ok_or_else(Error::invalid_params)?;
        let url = self.backend.live(true).await?;
        let sdk = Sdk::for_local_daemon(&url, dir).map_err(Error::into_internal_error)?;
        let cfg = if let Some(id) = req.session_id {
            let info = sok(&id.0, sdk.get_session(&id.0).await)?;
            Config::read(&sdk, &info).await?
        } else {
            let req = AcpSessionDefaultsRequest {
                workdir: dir.into(),
                model: self.model.clone().unwrap_or_default(),
                temp_chat: self.temp,
            };
            let call = session_defaults(&url, &req);
            let (defaults, models) = tokio::try_join!(call, usable_models(&sdk))?;
            let mut cfg = Config(
                defaults.modes,
                models,
                defaults.permission_mode,
                String::new(),
                String::new(),
            );
            cfg.set_model(defaults.model.as_ref());
            cfg
        };
        let (modes, opts) = cfg.views();
        Ok(SessionOptionsResponse::new()
            .modes(modes)
            .config_options(opts))
    }
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    async fn build_session(
        &self,
        cwd: &Path,
        additional_directories: Vec<PathBuf>,
        servers: Vec<McpServer>,
        existing: Option<&str>,
        fork: bool,
        do_replay: bool,
        initial: &[InitialSessionConfigOption],
        mut instructions: Option<String>,
    ) -> Result<(
        Arc<Session>,
        SessionModeState,
        Vec<SessionConfigOption>,
        Vec<SessionUpdate>,
        Vec<AvailableCommand>,
        Live<'static>,
        CancellationToken,
        u8,
    )> {
        let client = self.ready()?;
        let wants = wants_of(client);
        let plan_operations = client.plan.is_some();
        if fork && self.temp {
            // The method is normally unavailable for temp agents, but child IDs are
            // explicitly invalid even here. Do not start a daemon for a disabled method.
            if let Some(id) = existing
                && let Ok(url) = self.backend.live(false).await
                && let Ok(sdk) = Sdk::for_local_daemon(url, "")
                && let Ok(info) = sdk.get_session(id).await
            {
                require_root(&info)?;
            }
            return Err(Error::method_not_found());
        }
        let canon = checked_cwd(cwd).await?;
        let dir = canon.to_str().ok_or_else(Error::invalid_params)?;
        let url = self.backend.live(true).await?;
        let sdk = Arc::new(Sdk::for_local_daemon(&url, dir).map_err(Error::into_internal_error)?);
        let mut additional_roots = additional_directories
            .into_iter()
            .map(|path| {
                path.into_os_string()
                    .into_string()
                    .map_err(|_| Error::invalid_params())
            })
            .collect::<Result<Vec<_>>>()?;
        let (id, created, replace) = match (existing, fork) {
            (Some(id), true) => {
                root_session(&sdk, id).await?;
                (
                    roots_session_result(id, sdk.fork_session(id).await)?.id,
                    true,
                    true,
                )
            }
            (Some(id), false) => (id.to_owned(), false, true),
            (None, _) => {
                let req = pb::CreateSessionRequest {
                    workdir: Some(dir.into()),
                    model: self.model.clone().unwrap_or_default(),
                    ephemeral: true,
                    temp_chat: self.temp,
                    additional_roots: std::mem::take(&mut additional_roots),
                    instructions: instructions.take(),
                    ..Default::default()
                };
                (
                    sdk.create_session(req).await.map_err(roots_error)?.id,
                    true,
                    false,
                )
            }
        };
        let res = async {
            let mut info = root_session(&sdk, &id).await?;
            if !created && Path::new(&info.workdir) != canon {
                return Err(inv("cwd must match the session workdir"));
            }
            let mut cfg = Config::read(&sdk, &info).await?;
            let stream = ok(sdk.stream_session(&id, info.last_seq).await)?;
            let (sr, ir) = (sdk.as_ref(), id.as_str());
            let raw = paginate(
                |p| async move { sr.list_session_commands(ir, &p).await },
                |r| (r.commands, r.page),
            )
            .await?;
            let (mut cmds, mut names) = (Vec::new(), Vec::new());
            for c in raw {
                if c.scope == "builtin" && TUI_COMMANDS.contains(&c.name.as_str()) {
                    continue;
                }
                let i = ne(&c.argument_hint)
                    .map(|h| AvailableCommandInput::Unstructured(UnstructuredCommandInput::new(h)));
                names.push(c.name.clone());
                cmds.push(AvailableCommand::new(c.name, c.description).input(i));
            }
            if !names.iter().any(|name| name == "compact") {
                names.push("compact".into());
                cmds.push(AvailableCommand::new("compact", "Compact the context"));
            }
            let workdir = PathBuf::from(&info.workdir);
            let mut replay = Vec::new();
            let mut u = Updates(workdir.clone(), HashMap::new(), HashMap::new());
            let mut mirror = SessionMirror::default();
            // Later setup writes may advance info.last_seq past events missing from the replay.
            let since = info.last_seq;
            if do_replay {
                let msgs = paginate(
                    |p| async move { sr.list_messages_page(ir, &p).await },
                    |r| (r.messages, r.page),
                )
                .await?;
                let mut markers = HashSet::new();
                if wants & 2 != 0 {
                    let mut since = 0;
                    while let Some((next, events)) = ok(next_events(&sdk, &id, since).await)? {
                        since = next;
                        markers.extend(events.into_iter().filter_map(
                            |event| match event.payload {
                                Some(P::CompactionApplied(c)) => Some(c.message),
                                _ => None,
                            },
                        ));
                    }
                }
                for m in &msgs {
                    if markers.contains(&m.id) {
                        replay.push(completed_compaction(m.id.clone().into(), Some(m)));
                    } else {
                        replay.extend(u.message(m));
                    }
                }
                // Only the latest turn can still receive deltas.
                let start = msgs
                    .iter()
                    .rposition(|m| m.role == Role::User as i32)
                    .unwrap_or(0);
                mirror =
                    SessionMirror::from_messages(msgs.into_iter().skip(start).collect(), since);
                let todo = ok(sdk.todo(&id).await)?;
                if !todo.items.is_empty() {
                    replay.push(plan(&todo.items, &id, plan_operations));
                }
            }
            let has_p = !servers.is_empty();
            let peers = if replace || has_p {
                let model = self.model.clone().unwrap_or_default();
                let (g, d) =
                    open_peers(&url, &canon, model.clone(), servers.clone(), &id, self.temp)
                        .await
                        .map_err(|e| peers(&e))?;
                has_p.then(|| Peers {
                    cwd: canon.clone(),
                    model,
                    servers,
                    temp: self.temp,
                    lease: Mutex::new((url.clone(), g, d)),
                })
            } else {
                None
            };
            // Load and resume supply the full list, even when it is empty. The roots are stored
            // after the other setup steps and before the options: a request that fails changes
            // no root, and a rejected root changes no option.
            if !created {
                info = roots_session_result(
                    &id,
                    sdk.update_session(pb::UpdateSessionRequest {
                        session: id.clone(),
                        additional_roots: Some(pb::AdditionalRoots {
                            roots: additional_roots,
                        }),
                        ..Default::default()
                    })
                    .await,
                )?;
            }
            // Keep this after every fallible setup step: a request that fails changes no option.
            for option in initial {
                if let Ok(req) = cfg.update(&id, &option.config_id.0, &option.value) {
                    info = ok(sdk.update_session(req).await)?;
                    cfg.follow(&info);
                }
            }
            let (modes, opts) = cfg.views();
            // The last step that can fail, after the options: the daemon can still reject an
            // option, but not instructions that passed `session_instructions`.
            if let Some(text) = instructions
                && info.instructions.as_deref() != Some(text.as_str())
            {
                ok(sdk
                    .update_session(pb::UpdateSessionRequest {
                        session: id.clone(),
                        instructions: Some(pb::SessionInstructionsPatch { text }),
                        ..Default::default()
                    })
                    .await)?;
            }
            let stop = self.shutdown.child_token();
            let sess = Arc::new(Session {
                workdir,
                observed: Mutex::new((mirror, u)),
                backend: self.backend.clone(),
                sdk: Mutex::new((url.clone(), sdk.clone())),
                id: id.clone(),
                active: Mutex::default(),
                idle: Arc::default(),
                seen: AtomicU64::new(if do_replay { since } else { info.last_seq }),
                plan_operations,
                stopping: AtomicBool::default(),
                peers,
                commands: names,
                config: Mutex::new(cfg),
                _watch: stop.clone().drop_guard(),
            });
            Ok((sess, modes, opts, replay, cmds, stream, stop, wants))
        }
        .await;
        if res.is_err() && created {
            let _ = sdk.delete_session(&id).await;
        }
        res
    }
    async fn list(&self, req: ListSessionsRequest) -> Result<ListSessionsResponse> {
        self.ready()?;
        let (include_archived, archived_only) = match req.archived {
            None | Some(SessionArchiveFilter::Exclude) => (false, false),
            Some(SessionArchiveFilter::Include) => (true, false),
            Some(SessionArchiveFilter::Only) => (false, true),
            Some(_) => return Err(inv("unknown archive filter")),
        };
        let sdk = self.backend.sdk("").await?;
        let page = pb::PageRequest {
            cursor: req.cursor.unwrap_or_default(),
            limit: 100,
        };
        let cwd = match req.cwd {
            Some(c) => Some(tokio::fs::canonicalize(&c).await.unwrap_or(c)),
            None => None,
        };
        let project_id = match &cwd {
            Some(c) => match ok(sdk.resolve_project(&c.to_string_lossy()).await)? {
                Some(p) => p.id,
                None => return Ok(ListSessionsResponse::new(Vec::new())),
            },
            None => String::new(),
        };
        let resp = ok(sdk
            .list_sessions_request(&pb::ListSessionsRequest {
                page: Some(page),
                include_archived,
                archived_only,
                project_id,
                ..Default::default()
            })
            .await)?;
        let mut out = Vec::new();
        for s in resp.sessions {
            let keep = s.parent.is_empty() && !s.ephemeral && !s.temp_chat;
            if keep && cwd.as_ref().is_none_or(|c| Path::new(&s.workdir) == c) {
                let ts = s
                    .time_updated
                    .and_then(|t| serde_json::to_value(t).ok())
                    .and_then(|v| v.as_str().map(str::to_owned));
                out.push(
                    SessionInfo::new(s.id, s.workdir)
                        .additional_directories(
                            s.additional_roots.into_iter().map(PathBuf::from).collect(),
                        )
                        .title(ne(&s.title))
                        .updated_at(ts)
                        .archived(s.archived),
                );
            }
        }
        let next = resp.page.filter(|p| p.has_more).map(|p| p.next_cursor);
        Ok(ListSessionsResponse::new(out).next_cursor(next))
    }
    async fn set_title(&self, req: SetSessionTitleRequest) -> Result<SetSessionTitleResponse> {
        self.ready()?;
        let title = req.title.trim();
        if title.is_empty() {
            return Err(inv("title must not be empty"));
        }
        let id = req.session_id.0.as_ref();
        let sdk = self.backend.sdk("").await?;
        root_session(&sdk, id).await?;
        let info = sok(
            id,
            sdk.update_session(pb::UpdateSessionRequest {
                session: id.into(),
                title: Some(title.into()),
                ..Default::default()
            })
            .await,
        )?;
        Ok(SetSessionTitleResponse::new(info.title))
    }
    async fn set_archived(&self, id: &SessionId, archived: bool) -> Result<()> {
        self.ready()?;
        let sdk = self.backend.sdk("").await?;
        root_session(&sdk, &id.0).await?;
        if archived && let Some(s) = lock(&self.sessions).remove(id) {
            s.cancel();
        }
        sok(
            &id.0,
            sdk.update_session(pb::UpdateSessionRequest {
                session: id.0.to_string(),
                archived: Some(archived),
                ..Default::default()
            })
            .await,
        )?;
        Ok(())
    }
    async fn session_status(&self, req: SessionStatusRequest) -> Result<SessionStatusResponse> {
        self.ready()?;
        if lock(&self.sessions).contains_key(&req.session_id) {
            return Ok(SessionStatusResponse::new(SessionStatus::Open));
        }
        let url = self.backend.live(false).await?;
        let sdk = Sdk::for_local_daemon(url, "").map_err(Error::into_internal_error)?;
        let id = &req.session_id.0;
        sok(id, sdk.get_session(id).await)?;
        Ok(SessionStatusResponse::new(SessionStatus::Saved))
    }
    async fn configure(
        &self,
        id: &SessionId,
        opt: Option<&str>,
        val: SessionConfigOptionValue,
        c: &Editor,
    ) -> Result<Vec<SessionConfigOption>> {
        let s = self.opened_root(id).await?;
        s.rebind(true, false).await?;
        let sdk = s.sdk();
        let refi = if opt == Some("effort") {
            Some(ok(sdk.get_session(&s.id).await)?)
        } else {
            None
        };
        let req = {
            let mut cfg = lock(&s.config);
            if let Some(i) = &refi
                && i.last_seq >= s.wm()
            {
                cfg.follow(i);
            }
            cfg.update(&s.id, opt.unwrap_or("mode"), &val)?
        };
        let info = ok(sdk.update_session(req).await)?;
        let mut cfg = lock(&s.config);
        let prev = cfg.2.clone();
        if info.last_seq >= s.wm() {
            cfg.follow(&info);
        }
        let opts = cfg.views().1;
        if cfg.2 != prev && opt.is_some() {
            s.send(
                c,
                SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(cfg.2.clone())),
            )?;
        }
        if opt.is_none() {
            s.send(
                c,
                SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(opts.clone())),
            )?;
        }
        Ok(opts)
    }
}

fn require_root(info: &pb::SessionInfo) -> Result<()> {
    if info.parent.is_empty() {
        Ok(())
    } else {
        Err(inv("Subagent child sessions are not available over ACP"))
    }
}

async fn root_session(sdk: &Sdk, id: &str) -> Result<pb::SessionInfo> {
    let info = sok(id, sdk.get_session(id).await)?;
    require_root(&info)?;
    Ok(info)
}

async fn watch_run(
    session: Weak<Session>,
    stream: Live<'static>,
    c: Editor,
    w: u8,
    stop: CancellationToken,
) {
    let body = async {
        let Some(id) = session.upgrade().map(|t| t.id.clone()) else {
            return;
        };
        let (mut live, mut refi) = (Some(stream), None::<pb::SessionInfo>);
        loop {
            let Some((mut since, sdk)) = session.upgrade().map(|t| (t.wm(), t.sdk())) else {
                return;
            };
            let caught = loop {
                match next_events(&sdk, &id, since).await {
                    Ok(None) => break true,
                    Err(_) => break false,
                    Ok(Some((next, evs))) => {
                        for ev in evs {
                            if when_idle(&session, |t| t.observe(&c, ev))
                                .await
                                .transpose()
                                .is_err()
                            {
                                return;
                            }
                        }
                        since = next;
                        when_idle(&session, |t| t.seen.fetch_max(since, Relaxed)).await;
                    }
                }
            };
            if let Some(mut s) = live.take().filter(|_| caught) {
                if let Some(i) = refi.take() {
                    when_idle(&session, |t| {
                        if i.last_seq >= t.wm() {
                            lock(&t.config).follow(&i);
                        }
                    })
                    .await;
                }
                while let Some(Ok(fr)) = s.next().await {
                    let Some(ev) = ev_of(fr) else { break };
                    let r = match &ev.payload {
                        Some(P::ServerStopping(st)) => session
                            .upgrade()
                            .map_or(Ok(()), |t| t.stop_notice(&c, w, st)),
                        _ => when_idle(&session, |t| t.observe(&c, ev))
                            .await
                            .unwrap_or(Ok(())),
                    };
                    if r.is_err() {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
            refi = match sdk.get_session(&id).await {
                Ok(i) => Some(i),
                Err(SdkError::Api { code, .. }) if miss(&code) => return,
                Err(_) => {
                    // A restarted daemon (`hya update`) listens elsewhere; follow it.
                    if let Some(t) = session.upgrade() {
                        let _ = t.rebind(false, false).await;
                    }
                    continue;
                }
            };
            let Some(since) = session.upgrade().map(|t| t.wm()) else {
                return;
            };
            live = sdk.stream_session(&id, since).await.ok();
            if live.is_some()
                && let Some(t) = session.upgrade()
            {
                t.stopping.store(false, Relaxed);
            }
        }
    };
    tokio::select! { () = stop.cancelled() => {} () = body => {} }
}
async fn when_idle<T>(s: &Weak<Session>, f: impl FnOnce(&Session) -> T) -> Option<T> {
    loop {
        let idle = {
            let t = s.upgrade()?;
            // Register before checking active so prompt completion cannot be missed.
            let notified = t.idle.clone().notified_owned();
            let active = lock(&t.active);
            if active.is_none() {
                return Some(f(&t));
            }
            notified
        };
        idle.await;
    }
}

fn tool_kind(n: &str, input: Option<&Value>) -> ToolKind {
    match n {
        "read" | "ls" | "skill" | "list_agents" | "list_channel" | "project_activity" => {
            ToolKind::Read
        }
        "write" | "edit" => ToolKind::Edit,
        "apply_patch" | "patch" => input.and_then(patch_kind).unwrap_or(ToolKind::Edit),
        "bash" | "job" | "task" | "workflow" => ToolKind::Execute,
        "grep" | "glob" | "find" | "lsp" | "search_agent" => ToolKind::Search,
        "todo" | "rewrite" => ToolKind::Think,
        "webfetch" | "websearch" | "fetch" | "search" => ToolKind::Fetch,
        "plan_exit" | "plan" => ToolKind::SwitchMode,
        _ => ToolKind::Other,
    }
}

fn patch_kind(input: &Value) -> Option<ToolKind> {
    let patch = match (input.get("patchText"), input.get("patch")) {
        (Some(p), None) | (None, Some(p)) => p.as_str()?,
        _ => return None,
    };
    let mut lines = patch.trim().lines();
    if lines.next()? != "*** Begin Patch" || lines.next_back()? != "*** End Patch" {
        return None;
    }
    let first = lines.next()?;
    let targets = crate::tool::path::patch_input_paths(input).count();
    match targets {
        1 if first.starts_with("*** Delete File: ") && lines.next().is_none() => {
            Some(ToolKind::Delete)
        }
        2 if first.starts_with("*** Update File: ")
            && lines.next()?.starts_with("*** Move to: ")
            && lines.all(|l| l.starts_with([' ', '+', '-', '@']) || l == "*** End of File") =>
        {
            Some(ToolKind::Move)
        }
        _ => None,
    }
}

fn prompt_turn(
    blocks: Vec<ContentBlock>,
    cmds: &[String],
) -> Result<pb::create_turn_request::Kind> {
    let (mut text, mut atts) = (String::new(), Vec::new());
    let attach = |name, mime, data: &str, uri: Option<String>| -> Result<pb::PromptAttachment> {
        let data = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|e| inv(format!("image data: {e}")))?;
        let path = uri
            .as_deref()
            .and_then(|u| u.strip_prefix("file://"))
            .unwrap_or_default()
            .into();
        Ok(pb::PromptAttachment {
            name,
            mime,
            data,
            path,
        })
    };
    let fname = |u: &str| u.rsplit('/').next().unwrap_or(u).to_owned();
    for b in blocks {
        match b {
            ContentBlock::Text(c) => text.push_str(&c.text),
            ContentBlock::ResourceLink(l) => {
                let _ = write!(text, " [{}]({}) ", l.name, l.uri);
            }
            ContentBlock::Image(i) => {
                let n = i
                    .uri
                    .as_deref()
                    .map_or_else(|| format!("image-{}", atts.len() + 1), fname);
                atts.push(attach(n, i.mime_type, &i.data, i.uri)?);
            }
            ContentBlock::Resource(r) => match r.resource {
                EmbeddedResourceResource::TextResourceContents(t) => {
                    let _ = write!(
                        text,
                        "\n<resource uri=\"{}\">\n{}\n</resource>\n",
                        t.uri, t.text
                    );
                }
                EmbeddedResourceResource::BlobResourceContents(b)
                    if b.mime_type
                        .as_deref()
                        .is_some_and(|m| m.starts_with("image/")) =>
                {
                    atts.push(attach(
                        fname(&b.uri),
                        b.mime_type.unwrap_or_default(),
                        &b.blob,
                        Some(b.uri),
                    )?);
                }
                _ => return Err(inv("only text and image resources can be embedded")),
            },
            _ => return Err(inv("audio prompts are not supported")),
        }
    }
    if atts.is_empty()
        && let Some(rest) = text.trim_start().strip_prefix('/')
    {
        let (name, args) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        if cmds.iter().any(|c| c == name) {
            let mut cmd = pb::CommandTurn::default();
            (cmd.command, cmd.arguments) = (name.into(), args.trim().into());
            return Ok(pb::create_turn_request::Kind::Command(cmd));
        }
        // A project or user command with the same name takes precedence above.
        if TUI_COMMANDS.contains(&name) {
            return Err(inv(format!("/{name} is only available in the TUI")));
        }
    }
    Ok(pb::create_turn_request::Kind::Prompt(pb::PromptTurn {
        text,
        attachments: atts,
    }))
}

async fn run_turn(
    session: &Session,
    client: Editor,
    kind: pb::create_turn_request::Kind,
    wants: u8,
    cancel: &CancellationToken,
) -> Result<PromptResponse> {
    let cancelled = || Ok(PromptResponse::new(StopReason::Cancelled));
    if matches!(&kind, pb::create_turn_request::Kind::Command(c) if c.command == "compact") {
        return run_compact(session, client, wants, cancel).await;
    }
    let sdk = session.sdk();
    let (sid, wm) = (&session.id, session.wm());
    let mut live = ok(read_during_turn(|| sdk.stream_session(sid, wm)).await)?;
    let (mut seen, mut not_ans, mut backoff) = (wm, HashSet::new(), BUSY_MS.as_slice());
    let turn = 'admit: loop {
        for delay in backoff.iter().map(Some).chain([None]) {
            if cancel.is_cancelled() {
                return cancelled();
            }
            match create_turn(session, &sdk, kind.clone()).await {
                Ok(t) => break 'admit t,
                Err(SdkError::Api { code, .. }) if code == "session_busy" => {
                    // Only the admitted prompt drives interactions. Check on each
                    // retry since the running turn can ask after we start waiting.
                    let pending = tokio::select! {
                        biased;
                        () = cancel.cancelled() => return cancelled(),
                        r = read_during_turn(|| sdk.has_pending_interactions(sid)) => ok(r)?,
                    };
                    if pending {
                        return Err(Error::new(
                            -32010,
                            "Session is busy. Resolve the pending permission or question in Hya, then retry this prompt.",
                        ));
                    }
                }
                Err(e) => return Err(api(e)),
            }
            let Some(&ms) = delay else { break };
            tokio::select! { () = cancel.cancelled() => return cancelled(), () = tokio::time::sleep(Duration::from_millis(ms)) => {} }
        }
        backoff = &[];
        let poll = tokio::time::sleep(Duration::from_secs(1));
        tokio::pin!(poll);
        loop {
            let fr = tokio::select! { () = cancel.cancelled() => return cancelled(), () = &mut poll => break, f = live.next() => f };
            let Some(ev) = (match fr {
                Some(Ok(f)) => ev_of(f),
                _ => {
                    live = ok(read_during_turn(|| sdk.stream_session(sid, seen)).await)?;
                    tokio::select! { () = cancel.cancelled() => return cancelled(), () = &mut poll => {} }
                    None
                }
            }) else {
                break;
            };
            seen = seen.max(ev.seq);
            match ev.payload {
                Some(P::MessageStarted(m)) if m.role != Role::Assistant as i32 => {
                    not_ans.insert(m.message);
                }
                Some(P::SessionReverted(_)) => break,
                Some(P::MessageFinished(m))
                    if m.finish != FinishReason::ToolCalls as i32
                        && !not_ans.contains(&m.message) =>
                {
                    break;
                }
                _ => {}
            }
        }
    };
    let mut out = Output::new(session, client, turn.id.clone(), wm, wants);
    out.16 = !session.backend.no_follow.load(Relaxed);
    let res = async {
        // Backfill only pre-turn events here; applying this turn's durable
        // events before its live stream could put Applied ahead of Progress.
        out.replay_before_turn().await?;
        out.drive(live, cancel).await
    }
    .await;
    // Withdraw before any further RPC on the error path, too.
    out.8.clear();
    if let Err(error) = &res {
        let (status, detail) = if cancel.is_cancelled() {
            (CompactionStatus::Cancelled, None)
        } else {
            (CompactionStatus::Failed, Some(error.message.to_string()))
        };
        let _ = out.finish_compaction(status, detail);
        let _ = sdk.cancel_matching_turn(sid, &turn.id).await;
    }
    res.map(|reason| PromptResponse::new(reason).usage(out.10))
}

/// Admit `kind` as a turn that stays open until the background jobs and
/// subagents it starts have finished and their results have been reported
/// (`await_background_work`), so `session/prompt` ends with the real end of
/// the work. A daemon that predates that field gets a plain turn.
async fn create_turn(
    session: &Session,
    sdk: &Sdk,
    kind: pb::create_turn_request::Kind,
) -> SdkRes<pb::TurnInfo> {
    if !session.backend.no_follow.load(Relaxed) {
        if let Some(t) =
            crate::headless::create_turn_awaiting_work(sdk, &session.id, kind.clone()).await?
        {
            return Ok(t);
        }
        session.backend.no_follow.store(true, Relaxed);
    }
    sdk.create_turn(&session.id, kind).await
}

async fn run_compact(
    session: &Session,
    client: Editor,
    wants: u8,
    cancel: &CancellationToken,
) -> Result<PromptResponse> {
    let sdk = session.sdk();
    let wm = session.wm();
    let mut live = ok(sdk.stream_session(&session.id, wm).await)?;
    let mut out = Output::new(session, client, String::new(), wm, wants);
    out.replay().await?;
    let res = {
        let request = sdk.compact_session(&session.id);
        tokio::pin!(request);
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => break None,
                Some(frame) = live.next() => out.frame(frame).await?,
                result = &mut request => break Some(result),
            }
        }
    };
    let Some(res) = res else {
        out.finish_compaction(CompactionStatus::Cancelled, None)?;
        return Ok(PromptResponse::new(StopReason::Cancelled));
    };
    // The POST and the session stream use separate connections. Give the
    // stream a chance to deliver its final progress frame before using the
    // response as a fallback (e.g. if the rewrite failed before `after`).
    if wants & 2 != 0
        && !out.13
        && let Ok(result) = tokio::time::timeout(Duration::from_millis(100), async {
            while !out.13 {
                let Some(frame) = live.next().await else {
                    break;
                };
                out.frame(frame).await?;
            }
            Ok::<(), Error>(())
        })
        .await
    {
        result?;
    }
    out.replay().await?;
    match res {
        Ok(_) => {
            out.finish_compaction(CompactionStatus::Cancelled, None)?;
            Ok(PromptResponse::new(StopReason::EndTurn))
        }
        Err(e) => {
            let e = api(e);
            out.finish_compaction(CompactionStatus::Failed, Some(e.message.to_string()))?;
            Err(e)
        }
    }
}

fn completed_compaction(id: CompactionId, message: Option<&pb::MessageInfo>) -> SessionUpdate {
    let mut sum = String::new();
    if let Some(m) = message {
        for p in &m.parts {
            if let Some(pb::part_info::Kind::Text(t)) = &p.kind {
                sum.push_str(&t.text);
            }
        }
    }
    let mut update = CompactionUpdate::new(id, CompactionStatus::Completed);
    if !sum.is_empty() {
        update = update.summary(vec![sum.into()]);
    }
    SessionUpdate::CompactionUpdate(update)
}

/// A provider error is being retried: tell the editor why the turn waits.
fn retry_notice(x: &pb::ExtensionEvent) -> Option<Notice> {
    use hya_engine::core_kernel::kernel::round_retry::{BUNDLE, KIND, RoundRetry};
    if x.bundle != BUNDLE || x.kind != KIND {
        return None;
    }
    let payload = serde_json::to_value(x.payload.as_ref()?).ok()?;
    let r = RoundRetry::parse(&x.bundle, &x.kind, &payload)?;
    let n = Notice::new(NoticeSeverity::Warning, r.summary());
    Some(if r.error.is_empty() {
        n
    } else {
        n.description(r.error)
    })
}

fn record_turn_usage(sum: &mut Option<Usage>, turn: &str, event: &pb::TokensRecorded) {
    if event.message != turn {
        return;
    }
    if let Some(usage) = event.usage {
        let sum = sum.get_or_insert_with(|| Usage::new(0, 0, 0));
        sum.input_tokens += usage.input;
        sum.output_tokens += usage.output;
        *sum.thought_tokens.get_or_insert(0) += usage.reasoning;
        *sum.cached_read_tokens.get_or_insert(0) += usage.cache_read;
        *sum.cached_write_tokens.get_or_insert(0) += usage.cache_write;
        // `output` already includes `reasoning` (hya.v2 `TokenUsage`).
        sum.total_tokens += usage.input + usage.cache_read + usage.cache_write + usage.output;
    }
}

struct Output<'a>(
    &'a Session,
    Editor,
    String,
    bool,
    SessionMirror,
    Updates,
    u8,
    HashSet<String>, // Forwarded or already resolved interaction IDs.
    HashMap<String, BoxFuture<'a, Result<()>>>,
    crate::headless::Asks,
    Option<Usage>,
    Option<String>,       // Latest assistant message of this turn.
    Option<CompactionId>, // Active ACP compaction, if any.
    bool,                 // A compaction ended without a fold; its outcome is still open.
    Option<UsageUpdate>,  // Latest context usage sent this turn; refreshed with cost at the end.
    HashSet<String>,      // Assistant messages of this turn, wake-up turns included.
    bool,                 // The turn awaits background work: wake-up turns belong to this prompt.
);
impl<'a> Output<'a> {
    fn new(session: &'a Session, client: Editor, turn: String, wm: u64, wants: u8) -> Self {
        Self(
            session,
            client,
            turn,
            false,
            SessionMirror::from_messages(Vec::new(), wm),
            Updates(session.workdir.clone(), HashMap::new(), HashMap::new()),
            wants,
            HashSet::new(),
            HashMap::new(),
            crate::headless::Asks::new(session.id.clone()),
            None,
            None,
            None,
            false,
            None,
            HashSet::new(),
            false,
        )
    }

    async fn frame(&mut self, frame: SdkRes<pb::StreamFrame>) -> Result<()> {
        match frame.ok().map(ev_of) {
            Some(Some(ev)) => self.event(ev).await,
            _ => {
                self.resync();
                Ok(())
            }
        }
    }

    fn finish_compaction(&mut self, status: CompactionStatus, error: Option<String>) -> Result<()> {
        if let Some(id) = self.12.take() {
            let mut update = CompactionUpdate::new(id, status);
            if let Some(error) = error {
                update = update.error(error);
            }
            self.0
                .send(&self.1, SessionUpdate::CompactionUpdate(update))?;
        }
        Ok(())
    }

    async fn drain_turn(&mut self, live: &mut Live<'_>) -> Result<()> {
        // WaitTurn can beat the live-only compaction frames. Read through the
        // assistant's finish, bounded by one poll interval if the stream stalls.
        let deadline = tokio::time::Instant::now() + TURN_POLL;
        loop {
            let awaiting_finish = self.6 & 2 != 0
                && self
                    .11
                    .as_deref()
                    .and_then(|id| self.4.message(id))
                    .is_none_or(|m| {
                        m.finish == FinishReason::Unspecified as i32
                            || m.finish == FinishReason::ToolCalls as i32
                    });
            let next = if awaiting_finish {
                tokio::time::timeout_at(deadline, live.next()).await.ok()
            } else {
                live.next().now_or_never()
            };
            let Some(Some(Ok(frame))) = next else { break };
            let Some(event) = ev_of(frame) else {
                self.resync();
                break;
            };
            self.event(event).await?;
        }
        Ok(())
    }

    async fn drive(
        &mut self,
        mut live: Live<'_>,
        cancel: &CancellationToken,
    ) -> Result<StopReason> {
        let sdk = self.0.sdk();
        let (sid, turn, mut cancelling) = (self.0.id.clone(), self.2.clone(), false);
        loop {
            let wait = read_during_turn(|| sdk.wait_turn(&sid, &turn, TURN_POLL));
            tokio::pin!(wait);
            let mut reconn = false;
            let info = loop {
                tokio::select! {
                    biased;
                    () = cancel.cancelled(), if !cancelling => {
                        cancelling = true;
                        self.8.clear();
                        ok(sdk.cancel_matching_turn(&sid, &turn).await)?;
                    }
                    // Observe turn stops and interaction resolutions before a ready editor answer.
                    info = &mut wait => break ok(info)?,
                    f = live.next(), if !reconn => match f.and_then(|r| r.ok()).map(ev_of) {
                        Some(Some(e)) => self.event(e).await?,
                        Some(None) => { self.resync(); self.replay().await?; }
                        None => { self.resync(); reconn = true; }
                    },
                    r = poll_fn(|cx| {
                        let ready = self.8.iter_mut().find_map(|(id, task)| {
                            match task.as_mut().poll(cx) {
                                Poll::Ready(result) => Some((id.clone(), result)),
                                Poll::Pending => None,
                            }
                        });
                        let Some((id, result)) = ready else { return Poll::Pending };
                        self.8.remove(&id);
                        Poll::Ready(result)
                    }), if !cancelling && !self.8.is_empty() => r?,
                }
            };
            if let Ok(TurnState::Finished | TurnState::Cancelled | TurnState::Failed) =
                TurnState::try_from(info.state)
            {
                self.8.clear();
                if !reconn {
                    self.drain_turn(&mut live).await?;
                }
                self.replay().await?;
                // A side call or descendant may have recorded cost after the latest
                // context update. Refresh from the projection, not the event stream.
                if let Some(mut usage) = self.14.take()
                    && let Ok(session) = sdk.get_session(&sid).await
                {
                    let cost = session.total_cost.map(|c| Cost::new(c.amount, "USD"));
                    if usage.cost != cost {
                        usage.cost = cost;
                        self.0.send(&self.1, SessionUpdate::UsageUpdate(usage))?;
                    }
                }
                if cancelling || cancel.is_cancelled() || info.state == TurnState::Cancelled as i32
                {
                    self.finish_compaction(CompactionStatus::Cancelled, None)?;
                    return Ok(StopReason::Cancelled);
                }
                if info.state == TurnState::Failed as i32 {
                    return Err(failed_turn(info.error_code, info.error_message));
                }
                self.finish_compaction(CompactionStatus::Cancelled, None)?;
                return Ok(match FinishReason::try_from(info.finish) {
                    Ok(FinishReason::Length) => StopReason::MaxTokens,
                    Ok(FinishReason::Refusal) => StopReason::Refusal,
                    _ => StopReason::EndTurn,
                });
            }
            if reconn {
                live = ok(read_during_turn(|| sdk.stream_session(&sid, self.4.last_seq)).await)?;
                self.replay().await?;
            }
            if self.3 && !cancelling {
                for a in ok(read_during_turn(|| sdk.list_interactions()).await)? {
                    if self.9.belongs(&sdk, &a.session).await {
                        self.ask(a);
                    }
                }
            }
        }
    }
    fn resync(&mut self) {
        let f = pb::stream_frame::Frame::Resync(pb::ResyncFrame {
            last_seq: self.4.last_seq,
        });
        self.4.apply(&pb::StreamFrame { frame: Some(f) });
    }
    async fn replay_before_turn(&mut self) -> Result<()> {
        self.replay_events(true).await
    }
    async fn replay(&mut self) -> Result<()> {
        self.replay_events(false).await
    }
    async fn replay_events(&mut self, before_turn: bool) -> Result<()> {
        let sdk = self.0.sdk();
        while let Some((next, evs)) =
            ok(read_during_turn(|| next_events(&sdk, &self.0.id, self.4.last_seq)).await)?
        {
            for ev in evs {
                if before_turn
                    && matches!(&ev.payload, Some(P::MessageStarted(m)) if m.message == self.2)
                {
                    return Ok(());
                }
                self.event(ev).await?;
            }
            self.4.last_seq = next;
        }
        Ok(())
    }
    async fn event(&mut self, ev: pb::StreamEvent) -> Result<()> {
        if ev.seq != 0 && ev.seq <= self.4.last_seq {
            return Ok(());
        }
        let own = ev.session.is_empty() || ev.session == self.0.id;
        let manual = self.2.is_empty();
        if self.13 && !manual && own {
            // The turn went on, so there was nothing to fold. After an error
            // report the rewrite failed, and the end of the turn says how.
            self.13 = false;
            if !matches!(&ev.payload, Some(P::ErrorReported(_))) {
                self.finish_compaction(CompactionStatus::Cancelled, None)?;
            }
        }
        match &ev.payload {
            Some(P::CompactionProgress(progress))
                if own && (manual || self.3) && self.6 & 2 != 0 && progress.manual == manual =>
            {
                if progress.active {
                    if self.12.is_none() {
                        let id = CompactionId::new(uuid::Uuid::new_v4().to_string());
                        self.0.send(
                            &self.1,
                            SessionUpdate::CompactionUpdate(CompactionUpdate::new(
                                id.clone(),
                                CompactionStatus::InProgress,
                            )),
                        )?;
                        self.12 = Some(id);
                    }
                } else {
                    // The end frame also follows a failed rewrite. The POST
                    // response (manual) or the turn's next event tells which.
                    self.13 = manual || self.12.is_some();
                }
            }
            Some(P::MessageStarted(m)) if own && m.message == self.2 => self.3 = true,
            // A later user message starts another turn. With `await_background_work`
            // the session admits no other prompt until this one ends, so it is a
            // wake-up turn reporting background work (a job notice, subagent mail):
            // its output belongs to this prompt.
            Some(P::MessageStarted(m))
                if own && !manual && !self.16 && m.role == Role::User as i32 =>
            {
                self.3 = false
            }
            // Turn IDs identify user messages; usage belongs to the assistant messages
            // that follow. The kernel reuses one across a turn's tool-call rounds.
            Some(P::MessageStarted(m)) if own && self.3 && m.role == Role::Assistant as i32 => {
                self.11 = Some(m.message.clone());
                self.15.insert(m.message.clone());
            }
            Some(P::PermissionRequested(p)) if self.3 => {
                if let Some(a) = &p.interaction {
                    self.ask(a.clone());
                }
            }
            Some(P::QuestionRequested(q)) if self.3 => {
                if let Some(a) = &q.interaction {
                    self.ask(a.clone());
                }
            }
            Some(P::InteractionResolved(r)) => {
                // Dropping an unanswered SDK request sends $/cancel_request. Remember the
                // ID even if the request hasn't reached the editor yet.
                self.7.insert(r.request.clone());
                self.8.remove(&r.request);
            }
            Some(P::ExtensionEvent(x)) if own && self.3 && self.6 & 4 != 0 => {
                if let Some(n) = retry_notice(x) {
                    self.0.send(&self.1, SessionUpdate::Notice(n))?;
                }
            }
            _ => {}
        }
        if let Some(P::ServerStopping(s)) = &ev.payload {
            self.0.stop_notice(&self.1, self.6, s)?;
        }
        if manual {
            // Compaction needs its own summary mirror, but does not own the running turn.
            self.0.observe(&self.1, ev.clone())?;
        } else if !self.3 {
            self.4.last_seq = self.4.last_seq.max(ev.seq);
            return self.0.observe(&self.1, ev);
        } else {
            self.0.publish(&self.1, &ev)?;
        }
        if let Some(P::TokensRecorded(t)) = &ev.payload
            && own
            && !t.message.is_empty()
        {
            if self.15.contains(&t.message) {
                record_turn_usage(&mut self.10, &t.message, t);
            }
            let sz = lock(&self.0.config).cur().map_or(0, |m| m.context_limit);
            if let Some(u) = t.usage.as_ref().filter(|_| sz > 0) {
                let used = u.input + u.cache_read + u.cache_write + u.output;
                let cost = self
                    .0
                    .sdk()
                    .get_session(&self.0.id)
                    .await
                    .ok()
                    .and_then(|s| s.total_cost)
                    .map(|c| Cost::new(c.amount, "USD"));
                let usage = UsageUpdate::new(used, sz).cost(cost);
                self.14 = Some(usage.clone());
                self.0.send(&self.1, SessionUpdate::UsageUpdate(usage))?;
            }
        }
        let frame = pb::StreamFrame {
            frame: Some(pb::stream_frame::Frame::Event(ev)),
        };
        self.4.apply(&frame);
        let Some(pb::stream_frame::Frame::Event(ev)) = &frame.frame else {
            return Ok(());
        };
        if let Some(P::CompactionApplied(c)) = &ev.payload
            && own
            && let Some(id) = self.12.take()
        {
            self.0.send(
                &self.1,
                completed_compaction(id, self.4.message(&c.message)),
            )?;
        }
        if manual {
            return Ok(());
        }
        if let Some(msg) = updated_message(&self.4, ev)
            && msg.role == Role::Assistant as i32
        {
            for u in self.5.message(msg) {
                self.0.send(&self.1, u)?;
            }
        }
        Ok(())
    }
    fn ask(&mut self, a: pb::Interaction) {
        if self.7.insert(a.id.clone()) {
            self.8.insert(
                a.id.clone(),
                answer_ask(self.0, self.1.clone(), (self.6 & 1) != 0, a).boxed(),
            );
        }
    }
}

async fn answer_ask(s: &Session, c: Editor, elicit: bool, ask: pb::Interaction) -> Result<()> {
    let resp = if ask.r#type == InteractionType::Permission as i32 {
        let p = serde_json::to_value(&ask.payload).unwrap_or_default();
        let mut title = ask.title.clone();
        if let Some(g) = &ask.group {
            let mut subjs = Vec::new();
            for m in &g.sample_members {
                let pv = (m.action == "external_directory")
                    .then(|| serde_json::to_value(&m.input).ok())
                    .flatten();
                let x = js(pv.as_ref(), "path")
                    .and_then(ne)
                    .unwrap_or_else(|| m.resource.clone());
                if !x.is_empty() && !subjs.contains(&x) {
                    subjs.push(x);
                }
            }
            title = format!("{title} · {} calls · {}", g.member_count, g.group_pattern);
            if !subjs.is_empty() {
                let _ = write!(title, " · Subjects: {}", subjs.join(", "));
            }
        }
        let f = ask_fields(
            js(Some(&p), "action"),
            js(Some(&p), "resource"),
            js(Some(&p), "tool").unwrap_or_default(),
            p.get("input"),
        )
        .title(title);
        let call = ToolCallUpdate::new(js(Some(&p), "callId").unwrap_or(&ask.id).to_owned(), f);
        let mut opts = Vec::new();
        if let Some(g) = &ask.group {
            for &(id, l, sc) in &GROUP_ALLOW {
                if g.available_scopes.contains(&(sc as i32)) {
                    let k = if sc == ASc::Always {
                        PermissionOptionKind::AllowAlways
                    } else {
                        PermissionOptionKind::AllowOnce
                    };
                    opts.push(PermissionOption::new(id, l, k));
                }
            }
            opts.push(PermissionOption::new(
                "deny_group",
                "Deny group",
                PermissionOptionKind::RejectOnce,
            ));
        } else {
            opts.push(PermissionOption::new(
                "allow",
                "Allow once",
                PermissionOptionKind::AllowOnce,
            ));
            if p["always"].as_array().is_some_and(|a| !a.is_empty()) {
                opts.push(PermissionOption::new(
                    "always",
                    "Always allow",
                    PermissionOptionKind::AllowAlways,
                ));
            }
            opts.push(PermissionOption::new(
                "deny",
                "Reject once",
                PermissionOptionKind::RejectOnce,
            ));
        }
        let sel = match c
            .send_request(RequestPermissionRequest::new(s.id.clone(), call, opts))
            .block_task()
            .await
            .map(|r| r.outcome)
        {
            Ok(RequestPermissionOutcome::Selected(x)) => x.option_id.0,
            _ => "deny".into(),
        };
        if let Some(g) = &ask.group {
            let sc = GROUP_ALLOW.iter().find_map(|&(id, _, sc)| {
                (sel.as_ref() == id && g.available_scopes.contains(&(sc as i32))).then_some(sc)
            });
            let dec = if sc.is_some() {
                PGD::Allow
            } else {
                PGD::DenyGroup
            } as i32;
            R::PermissionGroup(pb::PermissionGroupResponse {
                decision: dec,
                scope: sc.map_or(0, |x| x as i32),
                budget: None,
            })
        } else {
            R::Permission(pb::PermissionResponse {
                allowed: matches!(sel.as_ref(), "allow" | "always"),
                persist: sel.as_ref() == "always",
            })
        }
    } else {
        question_response(&s.id, &c, elicit, &ask).await?
    };
    let r = match resp {
        R::PermissionGroup(g) => s.sdk().respond_permission_group(&ask, g).await,
        r => s.sdk().respond_interaction(&ask.id, r).await,
    };
    match r {
        Ok(_) => Ok(()),
        Err(SdkError::Api { code, .. }) if code == "not_found" => Ok(()),
        Err(e) => Err(api(e)),
    }
}

async fn question_response(
    session: &str,
    editor: &Editor,
    elicit: bool,
    ask: &pb::Interaction,
) -> Result<R> {
    let mut payload = serde_json::to_value(&ask.payload).map_err(Error::into_internal_error)?;
    let questions: Vec<QuestionInfo> = if let Some(questions) = payload.get_mut("questions") {
        serde_json::from_value(questions.take()).map_err(Error::into_internal_error)?
    } else {
        vec![QuestionInfo {
            question: ask.title.clone(),
            header: ask.detail.clone(),
            options: ask
                .options
                .iter()
                .map(|label| QuestionOption {
                    label: label.clone(),
                    description: String::new(),
                })
                .collect(),
            multiple: None,
            custom: None,
            default: None,
        }]
    };
    let answers = if elicit {
        form_answers(session, editor, &ask.title, &questions).await
    } else if questions
        .iter()
        .all(|q| !q.options.is_empty() && q.multiple != Some(true))
    {
        choose_answers(session, editor, &ask.id, &questions).await
    } else {
        return Ok(R::Question(pb::QuestionResponse {
            rejected: true,
            unsupported_reason: "ACP client does not advertise `elicitation.form`, which is required to display free-text or multi-select questions".into(),
            ..Default::default()
        }));
    };
    Ok(match answers {
        Some(answers) => R::QuestionBatch(pb::QuestionBatchResponse { answers }),
        None => R::Question(pb::QuestionResponse {
            rejected: true,
            ..Default::default()
        }),
    })
}

async fn form_answers(
    session: &str,
    editor: &Editor,
    title: &str,
    questions: &[QuestionInfo],
) -> Option<Vec<pb::QuestionAnswer>> {
    // ACP v1 serializes properties in key order.
    let width = questions.len().saturating_sub(1).to_string().len();
    let question_key = |i| format!("q{i:0width$}");
    let mut schema = ElicitationSchema::new();
    for (i, q) in questions.iter().enumerate() {
        let key = question_key(i);
        let mut description = q.header.clone();
        for option in &q.options {
            if !option.description.is_empty() {
                let _ = write!(description, "\n{}: {}", option.label, option.description);
            }
        }
        let description = ne(description.trim());
        let custom = q.custom == Some(true);
        if q.options.is_empty() {
            let field = StringPropertySchema::new()
                .title(q.question.clone())
                .description(description)
                .default_value(q.default.clone());
            schema = schema.property(key, field, q.default.is_none());
        } else {
            let labels = q.options.iter().map(|o| o.label.clone()).collect();
            if q.multiple == Some(true) {
                let field = MultiSelectPropertySchema::new(labels)
                    .title(q.question.clone())
                    .description(description);
                schema = schema.property(key.clone(), field, !custom);
            } else {
                let field = StringPropertySchema::new()
                    .title(q.question.clone())
                    .description(description)
                    .enum_values(labels);
                schema = schema.property(key.clone(), field, !custom);
            }
            if custom {
                let field =
                    StringPropertySchema::new().title(format!("{} (other / custom)", q.question));
                // Paseo and T3 Code recognize `_other` as a companion input.
                schema = schema.property(format!("{key}_other"), field, false);
            }
        }
    }
    let form = ElicitationFormMode::new(ElicitationSessionScope::new(session.to_owned()), schema);
    let message = if questions.len() == 1 {
        title.to_owned()
    } else {
        "Answer the agent's questions".into()
    };
    let response = editor
        .send_request(CreateElicitationRequest::new(form, message))
        .block_task()
        .await;
    match response.map(|r| r.action) {
        Ok(ElicitationAction::Accept(a)) => {
            let mut content = a.content.unwrap_or_default();
            questions
                .iter()
                .enumerate()
                .map(|(i, q)| {
                    use ElicitationContentValue::{String as Text, StringArray};
                    let key = question_key(i);
                    let select = !q.options.is_empty();
                    if select
                        && q.custom == Some(true)
                        && let Some(Text(text)) = content
                            .remove(&format!("{key}_other"))
                            .or_else(|| content.remove(&format!("{key}_custom")))
                        && let Some(text) = ne(text.trim())
                    {
                        return Some(pb::QuestionAnswer { labels: vec![text] });
                    }
                    let multiple = select && q.multiple == Some(true);
                    let labels = match content.remove(&key) {
                        Some(StringArray(mut labels)) if multiple => {
                            let mut seen = HashSet::new();
                            labels.retain(|label| seen.insert(label.clone()));
                            labels
                        }
                        Some(Text(text)) if !text.is_empty() => vec![text],
                        None | Some(Text(_)) if !select => Vec::new(),
                        None if multiple => Vec::new(),
                        _ => return None,
                    };
                    if select
                        && labels
                            .iter()
                            .any(|label| !q.options.iter().any(|o| o.label == *label))
                    {
                        return None;
                    }
                    Some(pb::QuestionAnswer { labels })
                })
                .collect()
        }
        _ => None,
    }
}

async fn choose_answers(
    session: &str,
    editor: &Editor,
    request: &str,
    questions: &[QuestionInfo],
) -> Option<Vec<pb::QuestionAnswer>> {
    let mut answers = Vec::with_capacity(questions.len());
    for (i, q) in questions.iter().enumerate() {
        let mut options: Vec<_> = q
            .options
            .iter()
            .enumerate()
            .map(|(j, o)| {
                PermissionOption::new(
                    format!("opt_{j}"),
                    o.label.clone(),
                    PermissionOptionKind::AllowOnce,
                )
            })
            .collect();
        options.push(PermissionOption::new(
            "cancel",
            "Cancel",
            PermissionOptionKind::RejectOnce,
        ));
        let call = ToolCallUpdate::new(
            format!("{request}:q{i}"),
            ToolCallUpdateFields::new().title(q.question.clone()),
        );
        let response = editor
            .send_request(RequestPermissionRequest::new(
                session.to_owned(),
                call,
                options,
            ))
            .block_task()
            .await
            .ok()?;
        let RequestPermissionOutcome::Selected(selected) = response.outcome else {
            return None;
        };
        let index = selected
            .option_id
            .0
            .strip_prefix("opt_")?
            .parse::<usize>()
            .ok()?;
        answers.push(pb::QuestionAnswer {
            labels: vec![q.options.get(index)?.label.clone()],
        });
    }
    Some(answers)
}

fn updated_message<'a>(
    mirror: &'a SessionMirror,
    ev: &pb::StreamEvent,
) -> Option<&'a pb::MessageInfo> {
    let mid = match &ev.payload {
        Some(P::PartStarted(p)) => &p.message,
        Some(P::PartAppended(p)) => &p.message,
        Some(P::PartReplaced(p)) => &p.message,
        Some(P::PartsAdded(p)) => &p.message,
        Some(P::ToolStateChanged(p)) => &p.message,
        _ => return None,
    };
    mirror.message(mid)
}

struct Updates(PathBuf, HashMap<String, usize>, HashMap<String, i32>);
impl Updates {
    fn message(&mut self, msg: &pb::MessageInfo) -> Vec<SessionUpdate> {
        let user = msg.role == Role::User as i32;
        if !user && msg.role != Role::Assistant as i32 {
            return Vec::new();
        }
        msg.parts
            .iter()
            .filter_map(|p| self.part(&msg.id, user, p))
            .collect()
    }
    fn part(&mut self, mid: &str, user: bool, part: &pb::PartInfo) -> Option<SessionUpdate> {
        // One Hya assistant message can span several model calls. Editors group
        // chunks by messageId, so keep each part at its position among tools.
        let ch = |b: ContentBlock| {
            let id = if user {
                MessageId::new(mid)
            } else {
                MessageId::new(format!("{mid}:{}", part.id))
            };
            ContentChunk::new(b).message_id(id)
        };
        let mut delta = |id: &str, text: &str| {
            let p = self.1.entry(id.into()).or_default();
            let d = text.get(*p..).filter(|d| !d.is_empty())?;
            *p = text.len();
            Some(ch(d.to_owned().into()))
        };
        Some(match part.kind.as_ref()? {
            pb::part_info::Kind::Text(t) => {
                let c = delta(&part.id, &t.text)?;
                if user {
                    SessionUpdate::UserMessageChunk(c)
                } else {
                    SessionUpdate::AgentMessageChunk(c)
                }
            }
            pb::part_info::Kind::Reasoning(r) if !user => {
                SessionUpdate::AgentThoughtChunk(delta(&part.id, &r.text)?)
            }
            pb::part_info::Kind::Attachment(a) if user => {
                if self.1.insert(part.id.clone(), 0).is_some() {
                    return None;
                }
                let blk = if a.path.is_empty() {
                    let lbl = if a.mime.is_empty() {
                        format!("[Image: {}]", a.name)
                    } else {
                        format!("[Image: {} ({})]", a.name, a.mime)
                    };
                    lbl.into()
                } else {
                    ContentBlock::ResourceLink(
                        ResourceLink::new(&*a.name, format!("file://{}", a.path))
                            .mime_type(ne(&a.mime)),
                    )
                };
                SessionUpdate::UserMessageChunk(ch(blk))
            }
            pb::part_info::Kind::ToolCall(t) if !user && !t.call_id.is_empty() => self.tool(t)?,
            _ => return None,
        })
    }
    fn tool(&mut self, t: &pb::ToolCallPart) -> Option<SessionUpdate> {
        // Load can already include a later state than the first event in catch-up.
        let prev = self.2.get(&t.call_id).copied();
        if prev.is_some_and(|state| {
            state == t.state
                || state == TES::Running as i32 && t.state == TES::Pending as i32
                || matches!(TES::try_from(state), Ok(TES::Ok | TES::Error | TES::Denied))
        }) {
            return None;
        }
        self.2.insert(t.call_id.clone(), t.state);
        let st = TES::try_from(t.state).unwrap_or_default();
        let status = match st {
            TES::Running => ToolCallStatus::InProgress,
            TES::Ok => ToolCallStatus::Completed,
            TES::Error | TES::Denied => ToolCallStatus::Failed,
            _ => ToolCallStatus::Pending,
        };
        let inp = serde_json::from_slice::<Value>(t.input_json.as_bytes()).ok();
        let out = serde_json::from_slice::<Value>(t.output_json.as_bytes()).ok();
        let raw_p = js(inp.as_ref(), "path");
        let path = raw_p
            .filter(|r| !r.contains("://"))
            .map(|r| norm_path(&self.0.join(r), false));
        let shown = path
            .as_ref()
            .map(|p| p.strip_prefix(&self.0).unwrap_or(p).display().to_string())
            .or_else(|| raw_p.map(str::to_owned));
        let dtitle = match (
            t.tool.as_str(),
            js(inp.as_ref(), "command"),
            js(inp.as_ref(), "pattern"),
        ) {
            ("read", ..) => format!("Read {}", shown.unwrap_or_default()),
            ("write", ..) => format!("Write {}", shown.unwrap_or_default()),
            ("edit", ..) => format!("Edit {}", shown.unwrap_or_default()),
            ("bash", Some(cmd), _) => cmd.into(),
            ("grep", _, Some(pat)) => format!("grep {pat}"),
            ("todo", ..) => "Update plan".into(),
            _ => t.tool.clone(),
        };
        let (locs, diff) = file_details(&t.tool, inp.as_ref(), path);
        let title = js(out.as_ref(), "title").and_then(ne).unwrap_or(dtitle);
        let mut content: Vec<_> = diff.into_iter().collect();
        if content.is_empty() {
            let txt = match st {
                TES::Ok => js(out.as_ref(), "output"),
                TES::Error | TES::Denied => Some(t.error_message.as_str()),
                _ => None,
            };
            if let Some(s) = txt.filter(|s| !s.is_empty()) {
                content.push(ToolCallContent::from(s.to_owned()));
            }
        }
        let mut flds = ToolCallUpdateFields::new()
            .status(status)
            .title(title)
            .kind(tool_kind(&t.tool, inp.as_ref()));
        flds = flds
            .content(content)
            .locations(locs)
            .raw_input(inp)
            .raw_output(out);
        let upd = ToolCallUpdate::new(t.call_id.clone(), flds);
        Some(if prev.is_none() {
            SessionUpdate::ToolCall(ToolCall::try_from(upd).ok()?.name(t.tool.clone()))
        } else {
            SessionUpdate::ToolCallUpdate(upd)
        })
    }
}

fn ask_fields(
    action: Option<&str>,
    resource: Option<&str>,
    tool: &str,
    input: Option<&Value>,
) -> ToolCallUpdateFields {
    let fa = action.filter(|n| matches!(*n, "read" | "edit" | "write" | "grep"));
    let name = fa.unwrap_or(if tool.is_empty() {
        action.unwrap_or_default()
    } else {
        tool
    });
    let (kind, locs, diff) = if action == Some("external_directory") {
        let mut locs = Vec::new();
        if let Some(p) = resource
            .map(|p| match p.strip_suffix("/*") {
                Some("") => "/",
                Some(d) => d,
                None => p,
            })
            .map(Path::new)
            .filter(|p| p.is_absolute())
        {
            locs.push(ToolCallLocation::new(norm_path(p, true)));
        }
        (ToolKind::Other, locs, None)
    } else {
        let ok_p = js(input, "path").is_none_or(|p| !p.contains("://"));
        let path = resource
            .filter(|r| fa.is_some() && ok_p && !r.contains("://"))
            .map(Path::new)
            .filter(|p| p.is_absolute())
            .map(|p| norm_path(p, true));
        let (locs, diff) = file_details(name, input, path);
        let kind_name = if matches!(tool, "apply_patch" | "patch") {
            tool
        } else {
            name
        };
        (tool_kind(kind_name, input), locs, diff)
    };
    ToolCallUpdateFields::new()
        .kind(kind)
        .locations(locs)
        .content(diff.into_iter().collect::<Vec<_>>())
        .raw_input(input.cloned())
}
fn norm_path(path: &Path, resolve: bool) -> PathBuf {
    let (mut base, tail) = if resolve {
        path.ancestors()
            .find_map(|a| {
                std::fs::canonicalize(a)
                    .ok()
                    .and_then(|r| path.strip_prefix(a).ok().map(|t| (r, t)))
            })
            .unwrap_or_else(|| (PathBuf::new(), path))
    } else {
        (PathBuf::new(), path)
    };
    for c in tail.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                base.pop();
            }
            other => base.push(other.as_os_str()),
        }
    }
    base
}
fn file_details(
    tool: &str,
    input: Option<&Value>,
    path: Option<PathBuf>,
) -> (Vec<ToolCallLocation>, Option<ToolCallContent>) {
    let Some(path) = path else {
        return (Vec::new(), None);
    };
    let line = input
        .and_then(|i| i["offset"].as_u64())
        .and_then(|l| u32::try_from(l).ok());
    let diff = match tool {
        "write" => js(input, "content").map(|n| Diff::new(path.clone(), n)),
        "edit" => js(input, "new")
            .map(|n| Diff::new(path.clone(), n).old_text(js(input, "old").map(str::to_owned))),
        _ => None,
    };
    (
        vec![ToolCallLocation::new(path).line(line)],
        diff.map(ToolCallContent::Diff),
    )
}
fn plan(items: &[pb::TodoItem], session_id: &str, operations: bool) -> SessionUpdate {
    // There is one todo list per session; use its session ID on replay and live updates.
    if operations && items.is_empty() {
        return SessionUpdate::PlanRemoved(PlanRemoved::new(session_id.to_owned()));
    }
    let mut out = Vec::with_capacity(items.len());
    for i in items {
        let st = match TodoStatus::try_from(i.status) {
            Ok(TodoStatus::InProgress) => PlanEntryStatus::InProgress,
            Ok(TodoStatus::Completed) => PlanEntryStatus::Completed,
            _ => PlanEntryStatus::Pending,
        };
        out.push(PlanEntry::new(&*i.content, PlanEntryPriority::Medium, st));
    }
    if operations {
        SessionUpdate::PlanUpdate(PlanUpdate::new(PlanUpdateContent::items(
            session_id.to_owned(),
            out,
        )))
    } else {
        SessionUpdate::Plan(Plan::new(out))
    }
}

pub(super) async fn run(
    db: String,
    flags: hya_app::app::RunFlags,
    temp: bool,
) -> anyhow::Result<()> {
    let _ =
        hya_app::app::builtin_selection_for(flags.runtime.bare, flags.runtime.bundles.as_deref())?;
    let model = flags.model.clone();
    let spec = daemon::DaemonSpec {
        db,
        flags,
        allow_hosts: Vec::new(),
        exe: crate::install_layout::active_bin_hya()?,
    };
    let url = daemon::start(&spec, daemon::START_WAIT)
        .await?
        .discovery
        .url;
    let boot = Sdk::for_local_daemon(&url, "")?.bootstrap().await?;
    let ver = boot.location.as_ref().map_or("", |l| l.version.as_str());
    anyhow::ensure!(
        semver::Version::parse(ver).is_ok_and(|v| v >= semver::Version::new(0, 54, 0)),
        "ACP requires hya backend 0.54.0 or newer (found {ver}). Run `hya server restart` for this database."
    );
    let options = serves_session_defaults(&url).await?;
    let agent = Arc::new(Agent {
        backend: Arc::new(Backend {
            spec: Some(spec),
            url: Mutex::new(url),
            no_follow: AtomicBool::default(),
        }),
        model,
        temp,
        options,
        ..Default::default()
    });
    let res = endpoint(&agent).connect_to(Stdio::new()).await;
    agent.shutdown.cancel();
    agent.work.close();
    agent.work.wait().await;
    res?;
    Ok(())
}

fn endpoint(agent: &Arc<Agent>) -> impl ConnectTo<Client> + use<> {
    macro_rules! on {
        ($b:expr, $a:ident, |$r:ident: $ty:ty, $rp:ident, $c:pat_param| $body:expr) => {{
            let $a = agent.clone();
            $b.on_receive_request(
                async move |$r: $ty, $rp, $c| $body,
                agent_client_protocol::on_receive_request!(),
            )
        }};
    }
    macro_rules! open {
        ($b:expr, $r:ident: $ty:ty, $roots:expr, $ex:expr, $fk:expr, $re:expr, $initial:expr, $mk:expr) => {
            on!($b, a, |$r: $ty, rp, c| a
                .open(
                    &$r.cwd,
                    $roots,
                    $r.mcp_servers,
                    $ex,
                    $fk,
                    $re,
                    $initial,
                    $r.system_prompt,
                    rp,
                    c,
                    $mk
                )
                .await)
        };
    }
    let b = agent_client_protocol::Agent.v1().name("hya");
    let b = on!(b, a, |_r: AuthStatusRequest, rp, _| a.auth_status(rp).await);
    let b = on!(b, a, |r: InitializeRequest, rp, _| rp
        .respond_with_result(a.initialize(r).await));
    let b = on!(b, _a, |_r: AuthenticateRequest, rp, _| rp
        .respond_with_error(inv(
            "hya does not support agent-side authentication"
        )));
    let b = open!(b, r: NewSessionRequest, r.additional_directories, None, false, false, r.config_options, |id, m, o| NewSessionResponse::new(id).modes(m).config_options(o));
    let b = open!(b, r: LoadSessionRequest, r.additional_directories, Some(&r.session_id.0), false, true, r.config_options, |_, m, o| LoadSessionResponse::new().modes(m).config_options(o));
    let b = open!(b, r: ResumeSessionRequest, r.additional_directories, Some(&r.session_id.0), false, false, r.config_options, |_, m, o| ResumeSessionResponse::new().modes(m).config_options(o));
    let b = open!(b, r: ForkSessionRequest, Vec::new(), Some(&r.session_id.0), true, false, r.config_options, |id, m, o| ForkSessionResponse::new(id).modes(m).config_options(o));
    let b = on!(b, a, |r: SessionOptionsRequest, rp, _| rp
        .respond_with_result(a.options(r).await));
    let b = on!(b, a, |r: ListSessionsRequest, rp, _| rp
        .respond_with_result(a.list(r).await));
    let b = on!(b, a, |r: SetSessionTitleRequest, rp, _| rp
        .respond_with_result(a.set_title(r).await));
    let b = on!(b, a, |r: ArchiveSessionRequest, rp, _| rp
        .respond_with_result(
            a.set_archived(&r.session_id, true)
                .await
                .map(|()| ArchiveSessionResponse::new())
        ));
    let b = on!(b, a, |r: UnarchiveSessionRequest, rp, _| rp
        .respond_with_result(
            a.set_archived(&r.session_id, false)
                .await
                .map(|()| UnarchiveSessionResponse::new())
        ));
    let b = on!(b, a, |r: SessionStatusRequest, rp, _| rp
        .respond_with_result(a.session_status(r).await));
    let b = on!(b, a, |r: DeleteSessionRequest, rp, _| {
        let res = async {
            a.ready()?;
            let sdk = a.backend.sdk("").await?;
            root_session(&sdk, &r.session_id.0).await?;
            let session = lock(&a.sessions).remove(&r.session_id);
            if let Some(s) = session {
                s.cancel();
                // The prompt still needs the daemon session to observe the cancelled turn.
                when_idle(&Arc::downgrade(&s), |_| ()).await;
            }
            sok(&r.session_id.0, sdk.delete_session(&r.session_id.0).await)
                .map(|()| DeleteSessionResponse::new())
        }
        .await;
        rp.respond_with_result(res)
    });
    let b = on!(b, a, |r: SetSessionModeRequest, rp, c| {
        let v = SessionConfigOptionValue::value_id(r.mode_id.0.to_string());
        rp.respond_with_result(
            a.configure(&r.session_id, None, v, &c)
                .await
                .map(|_| SetSessionModeResponse::new()),
        )
    });
    let b = on!(b, a, |r: SetSessionConfigOptionRequest, rp, c| {
        rp.respond_with_result(
            a.configure(&r.session_id, Some(&r.config_id.0), r.value, &c)
                .await
                .map(SetSessionConfigOptionResponse::new),
        )
    });
    let b = on!(b, a, |r: PromptRequest, rp, c| a.prompt(r, rp, c).await);
    let b = on!(b, a, |r: CloseSessionRequest, rp, _| {
        let res = a.opened_root(&r.session_id).await.map(|s| {
            lock(&a.sessions).remove(&r.session_id);
            s.cancel();
            CloseSessionResponse::new()
        });
        rp.respond_with_result(res)
    });
    let a = agent.clone();
    b.on_receive_notification(
        async move |r: CancelNotification, _| {
            if let Ok(s) = a.session(&r.session_id) {
                s.cancel();
            }
            Ok(())
        },
        agent_client_protocol::on_receive_notification!(),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use agent_client_protocol::{Channel, TransportFrame};
    use futures::StreamExt;
    use hya_api::v2 as pb;
    use serde_json::{Value, json};
    use std::{
        path::{Path, PathBuf},
        time::Duration,
    };

    #[tokio::test]
    async fn handoff_poll_repeats_the_same_wait_after_a_lost_connection() {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let body = r#"{"id":"t","state":"TURN_STATE_FINISHED"}"#;
            for n in 0..3 {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert_eq!(
                    line,
                    "POST /v2/sessions/s/turns/t/wait?timeoutMs=350 HTTP/1.1\r\n"
                );
                while line != "\r\n" {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                }
                // Lose the first response entirely, then lose the second body.
                if n != 0 {
                    let header =
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                    socket.write_all(header.as_bytes()).await.unwrap();
                    if n == 2 {
                        socket.write_all(body.as_bytes()).await.unwrap();
                    }
                }
            }
        });
        let sdk = Sdk::for_local_daemon(url, "").unwrap();
        let turn = read_during_turn(|| sdk.wait_turn("s", "t", TURN_POLL))
            .await
            .unwrap();
        assert_eq!(turn.id, "t");
        assert_eq!(turn.state, TurnState::Finished as i32);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn handoff_poll_bounds_retries_and_returns_api_errors_immediately() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk = Sdk::for_local_daemon(format!("http://{}", listener.local_addr().unwrap()), "")
            .unwrap();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
            }
        });
        let mut attempts = 0;
        let result = read_during_turn(|| {
            attempts += 1;
            sdk.list_interactions()
        })
        .await;
        server.abort();
        assert!(matches!(result, Err(SdkError::Http(_))));
        assert_eq!(attempts, 4);

        let mut attempts = 0;
        let result = read_during_turn(|| {
            attempts += 1;
            std::future::ready(Err::<(), _>(SdkError::Api {
                code: "session_busy".into(),
                message: "busy".into(),
            }))
        })
        .await;
        assert!(matches!(result, Err(SdkError::Api { .. })));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn builtin_tool_kinds() {
        for (name, kind) in [
            ("plan_exit", ToolKind::SwitchMode),
            ("apply_patch", ToolKind::Edit),
            ("glob", ToolKind::Search),
            ("find", ToolKind::Search),
            ("ls", ToolKind::Read),
            ("lsp", ToolKind::Search),
            ("job", ToolKind::Execute),
            ("rewrite", ToolKind::Think),
            ("ask_user", ToolKind::Other),
        ] {
            assert_eq!(tool_kind(name, None), kind, "{name}");
        }
    }

    #[test]
    fn patch_tool_kind_uses_a_special_kind_only_for_one_delete_or_move() {
        for (patch, kind) in [
            ("*** Delete File: old.txt", ToolKind::Delete),
            (
                "*** Update File: old.txt\n*** Move to: new.txt",
                ToolKind::Move,
            ),
            (
                "*** Update File: old.txt\n*** Move to: new.txt\n@@\n-old\n+new",
                ToolKind::Move,
            ),
            ("*** Add File: new.txt\n+contents", ToolKind::Edit),
            (
                "*** Delete File: a.txt\n*** Delete File: b.txt",
                ToolKind::Edit,
            ),
            (
                "*** Update File: a.txt\n*** Move to: b.txt\n*** Delete File: c.txt",
                ToolKind::Edit,
            ),
        ] {
            let patch = format!("*** Begin Patch\n{patch}\n*** End Patch");
            for key in ["patchText", "patch"] {
                let input = json!({key: patch});
                assert_eq!(
                    tool_kind("apply_patch", Some(&input)),
                    kind,
                    "{key}: {patch}"
                );
            }
        }
    }

    #[test]
    fn system_prompt_joins_text_blocks_and_limits_bytes() {
        use hya_engine::engine::MAX_SESSION_INSTRUCTIONS_BYTES as LIMIT;
        let prompt = |first: String| {
            SystemPrompt::new(vec![ContentBlock::from(first), ContentBlock::from("end")])
        };
        let text = session_instructions(prompt("first".into())).unwrap();
        assert_eq!(text, "first\n\nend");

        // Count bytes in the final joined text, including its separator.
        let first = "é".repeat((LIMIT - 5) / 2);
        assert_eq!(
            session_instructions(prompt(format!("{first}x")))
                .unwrap()
                .len(),
            LIMIT
        );
        let err = session_instructions(prompt(format!("{first}é"))).unwrap_err();
        assert_eq!(serde_json::to_value(err).unwrap()["code"], -32602);
    }

    #[tokio::test]
    async fn invalid_system_prompts_fail_before_session_setup() {
        let agent = Arc::new(Agent::default());
        let (mut editor, adapter) = Channel::duplex();
        let task = tokio::spawn(endpoint(&agent).connect_to(adapter));
        let mut call = async |id: u64, method: &str, params: Value| {
            let msg = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
            editor
                .tx
                .unbounded_send(TransportFrame::Single(serde_json::from_value(msg).unwrap()))
                .unwrap();
            let Some(TransportFrame::Single(m)) =
                tokio::time::timeout(Duration::from_secs(5), editor.rx.next())
                    .await
                    .unwrap()
            else {
                panic!()
            };
            serde_json::to_value(m).unwrap()
        };
        let init = call(1, "initialize", json!({"protocolVersion":1})).await;
        assert_eq!(
            init["result"]["agentCapabilities"]["sessionCapabilities"]["systemPrompt"],
            json!({})
        );
        for (i, (method, prompt)) in [
            (
                "session/new",
                json!({"mode":"override", "content":[{"type":"text", "text":"hello"}]}),
            ),
            ("session/load", json!({"mode":"append", "content":[]})),
            (
                "session/resume",
                json!({"mode":"append", "content":[{"type":"image", "mimeType":"image/png", "data":"AQ=="}]}),
            ),
            (
                "session/fork",
                json!({"mode":"_future", "content":[{"type":"text", "text":"hello"}]}),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            // If validation doesn't happen first, this invalid cwd masks the
            // prompt error (and still also returns -32602).
            let res = call(
                i as u64 + 2,
                method,
                json!({"cwd":"relative", "mcpServers":[], "sessionId":"s", "systemPrompt":prompt}),
            )
            .await;
            assert_eq!(res["error"]["code"], -32602, "{method}: {res}");
            let data = res["error"]["data"].as_str().unwrap();
            assert!(data.contains("systemPrompt") || data.contains("instructions"), "{method}: {res}");
        }
        assert!(lock(&agent.sessions).is_empty());
        drop(editor);
        let _ = task.await;
    }

    #[test]
    fn initial_options_reject_duplicates_and_decode_as_select() {
        let request: NewSessionRequest = serde_json::from_value(json!({
            "cwd": "/work",
            "mcpServers": [],
            "configOptions": [
                {"configId": "mode", "value": "plan"},
                {"configId": "model", "type": "select", "value": "hya/offline"}
            ]
        }))
        .unwrap();
        assert!(validate_initial_options(&request.config_options).is_ok());
        let mode = &request.config_options[0];
        assert_eq!(mode.value.as_value_id().unwrap().0.as_ref(), "plan");
        let err = validate_initial_options(&[mode.clone(), mode.clone()]).unwrap_err();
        assert_eq!(serde_json::to_value(err).unwrap()["code"], -32602);
    }

    #[test]
    fn prompt_usage_accumulates_billed_rounds_of_its_turn() {
        let mut sum = None;
        for (message, factor) in [("other-turn", 100), ("", 100), ("turn", 1), ("turn", 2)] {
            record_turn_usage(
                &mut sum,
                "turn",
                &pb::TokensRecorded {
                    message: message.into(),
                    usage: Some(pb::TokenUsage {
                        input: factor,
                        output: factor * 3,
                        reasoning: factor * 2,
                        cache_read: factor * 4,
                        cache_write: factor * 5,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            );
        }
        let response = PromptResponse::new(StopReason::EndTurn).usage(sum);
        assert_eq!(
            serde_json::to_value(response).unwrap()["usage"],
            json!({
                "totalTokens": 39, "inputTokens": 3, "outputTokens": 9,
                "thoughtTokens": 6, "cachedReadTokens": 12, "cachedWriteTokens": 15
            })
        );
    }

    #[test]
    fn assistant_chunks_keep_their_place_around_tools_on_stream_and_replay() {
        use pb::part_info::Kind;
        let part = |id: &str, kind| pb::PartInfo {
            id: id.into(),
            kind: Some(kind),
        };
        let text = |s: &str| Kind::Text(pb::TextPart { text: s.into() });
        let mut msg = pb::MessageInfo {
            id: "m".into(),
            role: Role::Assistant as i32,
            parts: vec![part("intro", text("Check"))],
            ..Default::default()
        };
        let updates = || Updates("/w".into(), HashMap::new(), HashMap::new());
        let mut live = updates();
        let first = serde_json::to_value(live.message(&msg)).unwrap();
        msg.parts[0] = part("intro", text("Checking"));
        msg.parts.push(part(
            "tool",
            Kind::ToolCall(pb::ToolCallPart {
                call_id: "call".into(),
                tool: "read".into(),
                state: pb::ToolExecutionState::Ok as i32,
                ..Default::default()
            }),
        ));
        msg.parts.push(part(
            "thought",
            Kind::Reasoning(pb::ReasoningPart {
                text: "Verified".into(),
                ..Default::default()
            }),
        ));
        msg.parts.push(part("answer", text("Done")));
        let rest = serde_json::to_value(live.message(&msg)).unwrap();
        assert_eq!(rest[0]["content"]["text"], "ing");
        assert_eq!(rest[0]["messageId"], first[0]["messageId"]);
        assert_eq!(rest[1]["sessionUpdate"], "tool_call");
        assert_eq!(rest[1]["toolCallId"], "call");
        assert_eq!(rest[2]["sessionUpdate"], "agent_thought_chunk");
        assert_eq!(rest[3]["sessionUpdate"], "agent_message_chunk");
        let ids = [0, 2, 3].map(|i| rest[i]["messageId"].as_str().unwrap());
        assert_eq!(HashSet::from(ids).len(), 3, "{rest}");
        assert!(live.message(&msg).is_empty());

        let replay = serde_json::to_value(updates().message(&msg)).unwrap();
        assert_eq!(replay[0]["content"]["text"], "Checking");
        assert_eq!(replay[0]["messageId"], ids[0]);
        assert_eq!(
            replay.as_array().unwrap()[1..],
            rest.as_array().unwrap()[1..]
        );
    }

    #[test]
    fn prompt_turn_handles_commands_images_and_updates_dedupe() {
        let cmds = ["review".to_owned()];
        let Ok(pb::create_turn_request::Kind::Command(c)) = prompt_turn(
            vec![ContentBlock::Text(TextContent::new("/review  src/lib.rs "))],
            &cmds,
        ) else {
            panic!("expected command")
        };
        assert_eq!(
            (c.command.as_str(), c.arguments.as_str()),
            ("review", "src/lib.rs")
        );
        let img = ContentBlock::Image(
            ImageContent::new("aGk=", "image/png").uri("file:///w/shot.png".to_owned()),
        );
        let Ok(pb::create_turn_request::Kind::Prompt(p)) =
            prompt_turn(vec![ContentBlock::Text(TextContent::new("hi")), img], &[])
        else {
            panic!("expected prompt")
        };
        assert_eq!(
            (
                p.attachments[0].name.as_str(),
                p.attachments[0].data.as_slice()
            ),
            ("shot.png", b"hi".as_slice())
        );

        let mut upd = Updates(PathBuf::from("/w"), HashMap::new(), HashMap::new());
        let part = pb::PartInfo {
            id: "p".into(),
            kind: Some(pb::part_info::Kind::ToolCall(pb::ToolCallPart {
                call_id: "c".into(),
                tool: "edit".into(),
                input_json: r#"{"path":"../outside.rs","old":"x","new":"y"}"#.into(),
                state: pb::ToolExecutionState::Running as i32,
                ..Default::default()
            })),
        };
        let msg = pb::MessageInfo {
            id: "m".into(),
            role: pb::Role::Assistant as i32,
            parts: vec![part],
            ..Default::default()
        };
        assert_eq!(upd.message(&msg).len(), 1);
        assert!(upd.message(&msg).is_empty());
        let fields = ask_fields(Some("external_directory"), Some("/*"), "grep", None);
        assert_eq!(
            fields.locations.unwrap(),
            [ToolCallLocation::new(Path::new("/"))]
        );
    }

    #[tokio::test]
    async fn initialize_advertises_auth_status() {
        let response = Agent::default()
            .initialize(InitializeRequest::new(ProtocolVersion::V1))
            .await
            .unwrap();
        let wire = serde_json::to_value(response).unwrap();
        assert_eq!(wire["agentCapabilities"]["auth"]["status"], json!({}));
    }

    #[tokio::test]
    async fn session_options_need_a_daemon_with_the_defaults_route() {
        use axum::{Json, Router, routing::post};

        async fn daemon(app: Router) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            url
        }
        let defaults = || async {
            Json(AcpSessionDefaultsResponse {
                permission_mode: "default".into(),
                model: None,
                modes: Vec::new(),
            })
        };
        // A daemon from before the route answers 404 for its path.
        let old = daemon(Router::new()).await;
        let new = daemon(Router::new().route(ACP_SESSION_DEFAULTS_PATH, post(defaults))).await;
        let req = AcpSessionDefaultsRequest {
            workdir: "/w".into(),
            model: String::new(),
            temp_chat: false,
        };
        for (url, served) in [(old, false), (new, true)] {
            assert_eq!(serves_session_defaults(&url).await.unwrap(), served);
            let agent = Agent {
                options: served,
                ..Default::default()
            };
            let caps = agent
                .initialize(InitializeRequest::new(ProtocolVersion::V1))
                .await
                .unwrap();
            let wire = serde_json::to_value(caps).unwrap();
            let advertised = &wire["agentCapabilities"]["sessionCapabilities"]["options"];
            assert_eq!(advertised.is_object(), served, "{wire}");
            match session_defaults(&url, &req).await {
                Ok(found) => assert!(served && found.permission_mode == "default"),
                Err(e) => {
                    assert!(!served);
                    assert_eq!(e.code, Error::method_not_found().code);
                    let why = e.data.unwrap().to_string();
                    assert!(why.contains("hya server restart"), "{why}");
                }
            }
        }
    }

    #[test]
    fn auth_status_reports_usable_models_and_display_only_accounts() {
        let model = |auth: AuthStatus| pb::ModelSummary {
            auth: auth as i32,
            ..Default::default()
        };
        let local = model(AuthStatus::NotApplicable);
        assert_eq!(
            serde_json::to_value(auth_snapshot(&[], vec![])).unwrap(),
            json!({"state": "unauthenticated"})
        );
        assert_eq!(
            serde_json::to_value(auth_snapshot(std::slice::from_ref(&local), vec![])).unwrap(),
            json!({"state": "not_required"})
        );
        assert_eq!(
            serde_json::to_value(auth_snapshot(
                &[local, model(AuthStatus::Credentialed)],
                vec!["openai".into(), "other".into()],
            ))
            .unwrap(),
            json!({"state": "authenticated", "accounts": [{"label": "openai"}, {"label": "other"}]})
        );
    }

    #[test]
    fn sign_in_is_offered_only_for_declared_providers_that_lack_a_credential() {
        let row = |id: &str, auth: AuthStatus| pb::ProviderSummary {
            id: id.into(),
            auth: auth as i32,
            ..Default::default()
        };
        let declared = [
            "no_key", "expired", "rejected", "saved", "process", "ollama",
        ]
        .map(String::from)
        .into();
        let rows = vec![
            row("no_key", AuthStatus::Unauthenticated),
            row("expired", AuthStatus::AuthRequired),
            row("rejected", AuthStatus::AuthRejected),
            row("saved", AuthStatus::Credentialed),
            row("process", AuthStatus::NotApplicable),
            // A declared local runtime, then two providers that are not declared.
            row("ollama", AuthStatus::Unauthenticated),
            row("lmstudio", AuthStatus::Unauthenticated),
            row("discovered", AuthStatus::AuthRequired),
        ];
        let wire = serde_json::to_value(sign_in_methods(&declared, rows).collect::<Vec<_>>());
        assert_eq!(
            wire.unwrap(),
            json!([
                {"type": "terminal", "id": "login:no_key", "name": "Sign in to no_key", "args": ["--login", "no_key"]},
                {"type": "terminal", "id": "login:expired", "name": "Sign in to expired", "args": ["--login", "expired"]},
                {"type": "terminal", "id": "login:rejected", "name": "Sign in to rejected", "args": ["--login", "rejected"]},
            ])
        );
    }

    #[test]
    fn provider_auth_failure_is_auth_required() {
        assert!(is_auth_required(&failed_turn(
            "provider_auth".into(),
            "sign in".into()
        )));
        assert!(!is_auth_required(&failed_turn(
            "provider_error".into(),
            "failed".into()
        )));
    }

    #[test]
    fn failed_turns_always_carry_a_message() {
        let wire = |e: Error| serde_json::to_value(e).unwrap();
        let e = wire(failed_turn(String::new(), String::new()));
        assert_eq!(e["code"], -32011);
        assert_eq!(e["message"], "Turn failed without an error message");
        let e = wire(failed_turn("provider_error".into(), "HTTP 400".into()));
        assert_eq!(
            e,
            json!({"code": -32011, "message": "HTTP 400", "data": {"code": "provider_error"}})
        );
    }

    #[tokio::test]
    async fn session_management_uses_projected_title_archive_and_status() {
        use axum::{
            Json, Router,
            extract::{Path as RoutePath, Query, State},
            http::StatusCode,
            response::IntoResponse,
            routing::get,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let row = Arc::new(Mutex::new(pb::SessionInfo {
            id: "session".into(),
            workdir: "/w".into(),
            ephemeral: true,
            ..Default::default()
        }));
        let app = Router::new()
            .route(
                "/v2/sessions",
                get(
                    |State(row): State<Arc<Mutex<pb::SessionInfo>>>,
                     Query(q): Query<HashMap<String, String>>| async move {
                        assert_eq!(q.get("page.limit").map(String::as_str), Some("100"));
                        let row = lock(&row);
                        let visible = if q.contains_key("archivedOnly") {
                            row.archived
                        } else {
                            q.contains_key("includeArchived") || !row.archived
                        };
                        Json(pb::ListSessionsResponse {
                            sessions: if visible { vec![row.clone()] } else { vec![] },
                            ..Default::default()
                        })
                    },
                ),
            )
            .route(
                "/v2/sessions/{id}",
                get(
                    |State(row): State<Arc<Mutex<pb::SessionInfo>>>,
                     RoutePath(id): RoutePath<String>| async move {
                        let row = lock(&row);
                        if id == row.id {
                            Json(row.clone()).into_response()
                        } else {
                            (
                                StatusCode::NOT_FOUND,
                                Json(json!({
                                    "error": {"code":"session_not_found", "message":"unknown"}
                                })),
                            )
                                .into_response()
                        }
                    },
                )
                .patch(
                    |State(row): State<Arc<Mutex<pb::SessionInfo>>>,
                     RoutePath(id): RoutePath<String>,
                     Json(req): Json<pb::UpdateSessionRequest>| async move {
                        let mut row = lock(&row);
                        assert_eq!(row.id, id);
                        assert_eq!(req.session, id);
                        if let Some(title) = req.title {
                            row.title = title;
                            row.ephemeral = false;
                        }
                        if let Some(archived) = req.archived {
                            row.archived = archived;
                        }
                        Json(row.clone())
                    },
                ),
            )
            .with_state(row.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let a = Agent {
            backend: Arc::new(Backend {
                url: Mutex::new(url.clone()),
                spec: None,
                no_follow: AtomicBool::default(),
            }),
            ..Default::default()
        };
        a.initialize(InitializeRequest::new(ProtocolVersion::V1))
            .await
            .unwrap();
        let id = SessionId::new("session");
        let status = || a.session_status(SessionStatusRequest::new(id.clone()));
        assert_eq!(status().await.unwrap().status, SessionStatus::Saved);
        assert!(lock(&row).ephemeral);
        let missing = a
            .session_status(SessionStatusRequest::new("missing"))
            .await
            .unwrap_err();
        assert_eq!(serde_json::to_value(&missing).unwrap()["code"], -32002);
        assert_eq!(missing.data, Some(json!({"sessionId":"missing"})));

        let cancel = CancellationToken::new();
        lock(&a.sessions).insert(
            id.clone(),
            Arc::new(Session {
                backend: a.backend.clone(),
                sdk: Mutex::new((
                    url.clone(),
                    Arc::new(Sdk::for_local_daemon(url, "").unwrap()),
                )),
                id: id.0.to_string(),
                workdir: "/w".into(),
                observed: Mutex::new((
                    SessionMirror::default(),
                    Updates("/w".into(), HashMap::new(), HashMap::new()),
                )),
                active: Mutex::new(Some(cancel.clone())),
                idle: Arc::default(),
                seen: AtomicU64::default(),
                plan_operations: false,
                stopping: AtomicBool::default(),
                peers: None,
                config: Mutex::default(),
                commands: Vec::new(),
                _watch: CancellationToken::new().drop_guard(),
            }),
        );
        assert_eq!(status().await.unwrap().status, SessionStatus::Open);
        assert!(!cancel.is_cancelled());
        let list = |filter: Option<SessionArchiveFilter>| {
            a.list(ListSessionsRequest::new().archived(filter))
        };
        assert!(list(None).await.unwrap().sessions.is_empty());
        let renamed = a
            .set_title(SetSessionTitleRequest::new(id.clone(), "  Title  "))
            .await
            .unwrap();
        assert_eq!(renamed.title, "Title");
        assert_eq!(
            a.set_title(SetSessionTitleRequest::new(id.clone(), "   "))
                .await
                .unwrap_err(),
            inv("title must not be empty"),
        );
        let listed = list(None).await.unwrap().sessions;
        assert_eq!(listed[0].title.as_deref(), Some("Title"));
        assert_eq!(listed[0].archived, Some(false));
        a.set_archived(&id, true).await.unwrap();
        assert!(cancel.is_cancelled());
        assert_eq!(status().await.unwrap().status, SessionStatus::Saved);
        assert!(list(None).await.unwrap().sessions.is_empty());
        assert!(
            list(Some(SessionArchiveFilter::Exclude))
                .await
                .unwrap()
                .sessions
                .is_empty()
        );
        for filter in [SessionArchiveFilter::Include, SessionArchiveFilter::Only] {
            assert_eq!(
                list(Some(filter)).await.unwrap().sessions[0].archived,
                Some(true)
            );
        }
        a.set_archived(&id, false).await.unwrap();
        assert_eq!(list(None).await.unwrap().sessions[0].archived, Some(false));
        assert!(
            list(Some(SessionArchiveFilter::Only))
                .await
                .unwrap()
                .sessions
                .is_empty()
        );

        lock(&row).parent = "parent".into();
        let before = lock(&row).clone();
        let agent = Arc::new(Agent {
            backend: a.backend.clone(),
            ..Default::default()
        });
        let (mut editor, adapter) = Channel::duplex();
        let task = tokio::spawn(endpoint(&agent).connect_to(adapter));
        let tx = editor.tx.clone();
        let send = |id, method: &str, params: Value| {
            let mut frame = json!({"jsonrpc":"2.0", "method": method, "params": params});
            if let Some(id) = id {
                frame["id"] = json!(id);
            }
            tx.unbounded_send(TransportFrame::Single(
                serde_json::from_value(frame).unwrap(),
            ))
            .unwrap();
        };
        send(Some(1_u64), "initialize", json!({"protocolVersion":1}));
        let Some(TransportFrame::Single(frame)) =
            tokio::time::timeout(Duration::from_secs(10), editor.rx.next())
                .await
                .unwrap()
        else {
            panic!("expected initialize response");
        };
        assert_eq!(
            serde_json::to_value(frame).unwrap()["result"]["protocolVersion"],
            1
        );
        let workdir = std::env::current_dir().unwrap();
        // The child check comes before `configOptions` are applied.
        let open = json!({
            "cwd": workdir,
            "mcpServers": [],
            "configOptions": [{"configId":"mode","type":"select","value":"plan"}],
        });
        for (i, (method, extra)) in [
            ("load", open.clone()),
            ("resume", open.clone()),
            ("fork", open),
            (
                "prompt",
                json!({"prompt":[{"type":"text","text":"child prompt"}]}),
            ),
            ("close", json!({})),
            ("delete", json!({})),
            ("set_mode", json!({"modeId":"plan"})),
            (
                "set_config_option",
                json!({"configId":"mode","value":"plan"}),
            ),
            ("set_title", json!({"title":"Changed"})),
            ("archive", json!({})),
        ]
        .into_iter()
        .enumerate()
        {
            let mut params = extra;
            params["sessionId"] = json!(id.0);
            send(Some(i as u64 + 2), &format!("session/{method}"), params);
        }
        send(None, "session/cancel", json!({"sessionId":id.0}));
        send(Some(12), "session/list", json!({}));
        drop(tx);
        let mut by_id = HashMap::new();
        for _ in 0..11 {
            let Some(TransportFrame::Single(frame)) =
                tokio::time::timeout(Duration::from_secs(10), editor.rx.next())
                    .await
                    .unwrap()
            else {
                panic!("expected a response");
            };
            let wire = serde_json::to_value(frame).unwrap();
            by_id.insert(wire["id"].as_u64().unwrap(), wire);
        }
        for n in 2..=11 {
            let wire = &by_id[&n];
            assert_eq!(wire["error"]["code"], -32602, "{wire}");
            assert_eq!(
                wire["error"]["data"],
                "Subagent child sessions are not available over ACP"
            );
        }
        assert_eq!(by_id[&12]["result"]["sessions"], json!([]));
        assert_eq!(*lock(&row), before);
        assert!(lock(&agent.sessions).is_empty());
        drop(editor);
        let _ = task.await;
        server.abort();
    }

    #[tokio::test]
    async fn temp_agent_rejects_fork_and_initializes_v1() {
        let agent = Arc::new(Agent {
            temp: true,
            ..Default::default()
        });
        let (mut editor, adapter) = Channel::duplex();
        let task = tokio::spawn(endpoint(&agent).connect_to(adapter));
        let send = |id: u64, method: &str, params: Value| {
            let msg = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
            editor
                .tx
                .unbounded_send(TransportFrame::Single(serde_json::from_value(msg).unwrap()))
                .unwrap();
        };
        send(
            1,
            "initialize",
            json!({"protocolVersion":1, "clientCapabilities":{}}),
        );
        let Some(TransportFrame::Single(m)) =
            tokio::time::timeout(Duration::from_secs(5), editor.rx.next())
                .await
                .unwrap()
        else {
            panic!()
        };
        let v = serde_json::to_value(m).unwrap();
        assert_eq!(v["result"]["protocolVersion"], 1);
        assert!(v["result"]["agentCapabilities"]["sessionCapabilities"]["fork"].is_null());
        send(
            2,
            "session/fork",
            json!({"sessionId":"s","cwd":"/tmp","mcpServers":[]}),
        );
        let Some(TransportFrame::Single(m)) =
            tokio::time::timeout(Duration::from_secs(5), editor.rx.next())
                .await
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(serde_json::to_value(m).unwrap()["error"]["code"], -32601);
        drop(editor);
        let _ = task.await;
    }
}

#[cfg(test)]
mod question_tests;
