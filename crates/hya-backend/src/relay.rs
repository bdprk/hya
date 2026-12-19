//! Relay CLI (`proxy`, `bridge`, `doctor`, and daemon `connect|disconnect|status|link|rotate`).
use std::io::{BufRead as _, IsTerminal as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result, bail, ensure};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::cli_args::{
    BridgeArgs, LinkSource, ProxyArgs, RelayCommand, RelayDoctorArgs, RelayFlags, parse_transport,
};
use crate::jobj;
use crate::relay_net::client::{Binding, ClientConfig, ClientError, ProbeFailureKind, RelayClient};
use crate::relay_net::device::{Device, Ticket};
use crate::relay_net::link::{RelayAddress, RelayLink, Transport, redact_input};
use crate::relay_net::proto::RelayErrorCode;
use crate::relay_net::proxy::{ProxyLimits, STREAM_IDLE_MESSAGE};
use crate::relay_net::server::{RelayServer, RelayServerConfig, TlsFiles};
use crate::relay_net::tunnel::{NoiseStream, TunnelConfig, TunnelError};
use hya_daemon::discovery::DiscoveredRelay;
use hya_relay_host::relay_host::{RelayHostConfig, RelaySettings, parse_proxy_url};

pub(crate) const LINK_ENV: &str = "HYA_RELAY_LINK";
pub(crate) const TOKEN_HEADER: &str = "x-hya-bridge-token";
pub(crate) const TOKEN_ENV: &str = "HYA_SERVER_TOKEN";
pub(crate) const LINK_MARKER: &str = "hya relay link:";
pub(crate) const ARGV_WARNING: &str = "the relay link was given as an argument, so it is visible in process listings; pass `-` and write it to stdin, or set HYA_RELAY_LINK";
const OFFLINE_MSG: &str = "remote backend is offline, or the relay link was rotated or is wrong (ask for a new link: `hya relay link`)";
const UNAUTH_MSG: &str = "the hya bridge needs its token: send the x-hya-bridge-token header (the token is the `token` of `hya relay bridge --json`, or HYA_SERVER_TOKEN for `hya attach`)";
const IDLE_SCOPE: &str = "Doctor sends no application traffic between health probes and disables its own relay heartbeat and HTTP/2 keepalive probes. The daemon can still send relay heartbeats on its leg. The relay and intermediaries may still send transport keepalives.";

pub(crate) type Log = Arc<dyn Fn(&str) + Send + Sync>;
pub(crate) fn stderr_log() -> Log {
    Arc::new(|l| eprintln!("hya bridge: {}", hya_relay_host::display_text(l)))
}

pub(crate) fn read_link(src: &LinkSource, flag: &str) -> Result<RelayLink> {
    let from_env = std::env::var(LINK_ENV).ok();
    if std::env::var_os(LINK_ENV).is_some() {
        unsafe { std::env::remove_var(LINK_ENV) };
    }
    let text = match src {
        LinkSource::Arg(t) => t.clone(),
        LinkSource::Env => from_env.filter(|v| !v.trim().is_empty()).with_context(|| {
            format!("{flag}: no relay link: pass `-` to read it from stdin (recommended), set {LINK_ENV}, or give it as an argument")
        })?,
        LinkSource::Stdin => {
            let line = read_target_line("Relay link")?;
            ensure!(!line.trim().is_empty(), "no relay link on stdin");
            line
        }
    };
    RelayLink::parse(text.trim()).map_err(|e| anyhow::anyhow!("{flag}: invalid relay link: {e}"))
}

pub(crate) fn read_target_line(prompt: &str) -> Result<String> {
    let (stdin, mut line) = (std::io::stdin(), String::new());
    if stdin.is_terminal() {
        crate::cli_io::read_secret_prompt(&format!("{prompt} (input hidden): "), &mut line)?;
    } else {
        stdin.lock().read_line(&mut line)?;
    }
    Ok(line)
}

pub(crate) fn with_transport(l: RelayLink, t: Option<Transport>) -> RelayLink {
    match t {
        Some(t) if t != l.transport() => RelayLink::new(
            l.address().clone(),
            l.room_id().clone(),
            t,
            *l.server_key(),
            *l.psk(),
        ),
        _ => l,
    }
}

fn check_loopback(a: SocketAddr) -> Result<()> {
    ensure!(
        a.ip().is_loopback(),
        "--listen {a} is not a loopback address: anyone who reaches the bridge controls the remote backend, so it only listens on 127.0.0.1 or ::1"
    );
    Ok(())
}

fn parse_listen(text: &str) -> Result<SocketAddr> {
    let t = text.trim();
    let lo = |p| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), p);
    let addr = t
        .parse::<SocketAddr>()
        .or_else(|_| t.parse::<u16>().map(lo))
        .or_else(|_| {
            t.strip_prefix("localhost:")
                .and_then(|p| p.parse().ok())
                .map(lo)
                .ok_or(())
        })
        .map_err(|_| {
            anyhow::anyhow!("--listen {t:?}: expected 127.0.0.1:PORT, [::1]:PORT, or a port")
        })?;
    check_loopback(addr)?;
    Ok(addr)
}

fn authorize(head: &[u8], token: &str) -> Option<Vec<u8>> {
    let (mut kept, mut found) = (Vec::with_capacity(head.len()), false);
    let mut lines = head.split_inclusive(|b| *b == b'\n');
    kept.extend_from_slice(lines.next()?);
    for line in lines {
        let t = line.strip_suffix(b"\n").unwrap_or(line);
        let t = t.strip_suffix(b"\r").unwrap_or(t);
        if let Some(c) = t.iter().position(|b| *b == b':')
            && t[..c].eq_ignore_ascii_case(TOKEN_HEADER.as_bytes())
        {
            let val = t[c + 1..].trim_ascii();
            if val.len() != token.len()
                || val
                    .iter()
                    .zip(token.as_bytes())
                    .fold(0u8, |a, (x, y)| a | (x ^ y))
                    != 0
            {
                return None;
            }
            found = true;
            continue;
        }
        kept.extend_from_slice(line);
    }
    found.then_some(kept)
}

#[derive(Clone, Debug)]
pub(crate) struct BridgeOptions {
    pub(crate) listen: SocketAddr,
    pub(crate) client: ClientConfig,
}
impl Default for BridgeOptions {
    fn default() -> Self {
        Self {
            listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            client: Default::default(),
        }
    }
}

trait BridgeIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> BridgeIo for T {}
struct Shared {
    session: [u8; 32],
    device: Option<(Device, Ticket)>,
    client: RelayClient,
    link: RelayLink,
    log: Log,
    health: AtomicU8,
    token: String,
    refusal_logged: AtomicBool,
}

impl Shared {
    async fn open(&self) -> Result<Box<dyn BridgeIo>, (u8, String)> {
        if let Some((device, ticket)) = &self.device {
            return device
                .open_in(ticket, &self.client, &self.session)
                .await
                .map(|t| Box::new(t) as Box<dyn BridgeIo>)
                .map_err(|e| (3, format!("paired tunnel: {e}")));
        }
        let leg = match self.client.open(self.link.room_id()).await {
            Ok(l) => l,
            Err(ClientError::RoomOffline(_)) => return Err((2, OFFLINE_MSG.into())),
            Err(e) => {
                if matches!(
                    e,
                    ClientError::Connect { .. }
                        | ClientError::NoBinding { .. }
                        | ClientError::Transport(_)
                ) {
                    self.client.forget_binding();
                }
                return Err((3, format!("the relay is unreachable: {e}")));
            }
        };
        let hs = NoiseStream::initiate_link(leg, &self.link, TunnelConfig::default());
        match timeout(Duration::from_secs(15), hs).await {
            Err(_) => Err((
                3,
                "the remote backend did not finish the tunnel handshake in time".into(),
            )),
            Ok(Ok(t)) => Ok(Box::new(t)),
            Ok(Err(TunnelError::Handshake(_))) => Err((
                4,
                "the remote backend rejected the relay link (rotated or wrong link)".into(),
            )),
            Ok(Err(TunnelError::Relay {
                code: RelayErrorCode::NotFound,
                ..
            })) => Err((2, OFFLINE_MSG.into())),
            Ok(Err(e)) => Err((3, format!("the tunnel to the remote backend failed: {e}"))),
        }
    }
    async fn report(&self, health: u8, detail: &str) {
        let before = self.health.swap(health, Ordering::SeqCst);
        if before == health {
            return;
        }
        let line = match health {
            1 => {
                let b = self.client.binding().await.map_or_else(|_| "unknown".into(), |c| c.binding.to_string());
                let w = if before == 0 { "online" } else { "reachable again" };
                format!("remote backend {w} over the {b} binding")
            }
            2 => format!("{OFFLINE_MSG}; HTTP requests get 503 until it answers"),
            3 => format!("{detail}; retrying on the next connection"),
            4 => "the remote backend rejected the relay link (rotated or wrong link); ask for a new one (`hya relay link`)".into(),
            _ => return,
        };
        (self.log)(&line);
    }
}

pub(crate) struct Bridge {
    addr: SocketAddr,
    room: String,
    proxy: String,
    label: String,
    token: String,
    stop: CancellationToken,
    hard_stop: CancellationToken,
    tasks: TaskTracker,
    accept: JoinHandle<()>,
}
impl Drop for Bridge {
    fn drop(&mut self) {
        self.stop.cancel();
        self.hard_stop.cancel();
        self.accept.abort();
    }
}

impl Bridge {
    pub(crate) async fn start(link: RelayLink, opts: BridgeOptions, log: Log) -> Result<Self> {
        Self::start_inner(link, opts, log, None).await
    }

    pub(crate) async fn paired(device: Device, ticket: String) -> Result<Self> {
        let ticket = Ticket::parse(&ticket, false)?;
        let link = ticket.route()?;
        Self::start_inner(
            link,
            BridgeOptions::default(),
            stderr_log(),
            Some((device, ticket)),
        )
        .await
    }
    async fn start_inner(
        link: RelayLink,
        opts: BridgeOptions,
        log: Log,
        device: Option<(Device, Ticket)>,
    ) -> Result<Self> {
        check_loopback(opts.listen)?;
        let lis = TcpListener::bind(opts.listen).await?;
        let addr = lis.local_addr()?;
        let red = link.redacted();
        let proxy = red
            .rsplit_once('/')
            .map_or(red.clone(), |(p, _)| p.to_owned());
        // Paired streams share the ticket's client and its relay connection.
        let client = match &device {
            Some((_, ticket)) => ticket.client()?,
            None => RelayClient::from_link(&link, opts.client)
                .map_err(|e| anyhow::anyhow!("relay {proxy}: {e}"))?,
        };
        let ch = client
            .binding()
            .await
            .map_err(|e| anyhow::anyhow!("cannot reach the relay {proxy}: {e}"))?;
        log(&format!(
            "relay {proxy}: {} binding ({})",
            ch.binding, ch.reason
        ));
        let mut bytes = [0u8; 32];
        ensure!(
            unsafe { libc::getentropy(bytes.as_mut_ptr().cast(), bytes.len()) } == 0,
            "could not make the bridge token"
        );
        let token: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let sh = Arc::new(Shared {
            session: hya_relay_host::profiles::random()?,
            device,
            client,
            link,
            log,
            health: AtomicU8::new(0),
            token: token.clone(),
            refusal_logged: AtomicBool::new(false),
        });
        match sh.open().await {
            Ok(mut t) => {
                tokio::spawn(async move {
                    let _ = timeout(Duration::from_secs(5), async {
                        t.shutdown().await?;
                        let mut s = Vec::new();
                        t.read_to_end(&mut s).await
                    })
                    .await;
                });
                sh.report(1, "").await;
            }
            Err((_, e)) if sh.device.is_some() => bail!("{e}"),
            Err((4, _)) => bail!(
                "the remote backend rejected the relay link {} (rotated or wrong link); ask for a new one (`hya relay link`)",
                sh.link.redacted()
            ),
            Err((h, m)) => sh.report(h, &m).await,
        }
        let (stop, hard_stop, tasks) = (
            CancellationToken::new(),
            CancellationToken::new(),
            TaskTracker::new(),
        );
        let (st, hs, ts, sh2) = (stop.clone(), hard_stop.clone(), tasks.clone(), sh.clone());
        let accept = tokio::spawn(async move {
            loop {
                let acc = tokio::select! { () = st.cancelled() => return, a = lis.accept() => a };
                let Ok((tcp, _)) = acc else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let (sh, hs) = (sh2.clone(), hs.clone());
                ts.spawn(async move {
                    tokio::select! { () = serve_conn(tcp, &sh) => {} () = hs.cancelled() => {} }
                });
            }
        });
        let a = sh.link.address();
        let label = format!(
            "remote: {}{}/{}",
            a.authority(),
            a.prefix(),
            sh.link.room_id()
        );
        Ok(Self {
            addr,
            room: sh.link.room_id().to_string(),
            proxy,
            label,
            token,
            stop,
            hard_stop,
            tasks,
            accept,
        })
    }
    pub(crate) fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
    pub(crate) fn label(&self) -> &str {
        &self.label
    }
    pub(crate) fn token(&self) -> &str {
        &self.token
    }
    pub(crate) async fn shutdown(self) {
        self.stop.cancel();
        self.tasks.close();
        if timeout(Duration::from_secs(1), self.tasks.wait())
            .await
            .is_err()
        {
            self.hard_stop.cancel();
            let _ = timeout(Duration::from_secs(1), self.tasks.wait()).await;
        }
    }
}

async fn serve_conn(mut tcp: TcpStream, sh: &Shared) {
    const METHODS: &[&[u8]] = &[
        b"GET ",
        b"POST ",
        b"PUT ",
        b"DELETE ",
        b"HEAD ",
        b"OPTIONS ",
        b"PATCH ",
        b"CONNECT ",
        b"TRACE ",
    ];
    let _ = tcp.set_nodelay(true);
    let mut head = Vec::new();
    let _ = timeout(Duration::from_secs(30), async {
        let mut buf = [0u8; 2048];
        while head.len() < 16384 && !head.windows(4).any(|w| w == b"\r\n\r\n") {
            match tcp.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => head.extend_from_slice(&buf[..n]),
            }
        }
    })
    .await;
    if !METHODS.iter().any(|m| head.starts_with(m)) {
        reset_tcp(tcp);
        return;
    }
    let Some(first) = head
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .and_then(|e| {
            let (h, r) = head.split_at(e + 4);
            authorize(h, &sh.token).map(|mut f| {
                f.extend_from_slice(r);
                f
            })
        })
    else {
        if !sh.refusal_logged.swap(true, Ordering::SeqCst) {
            (sh.log)(
                "refused a connection without the bridge token (401; further refusals are not logged)",
            );
        }
        send_err(tcp, "401 Unauthorized", "unauthenticated", UNAUTH_MSG).await;
        return;
    };
    let mut tunnel = match sh.open().await {
        Ok(t) => t,
        Err((h, m)) => {
            let msg = hya_relay_host::display_text(&m);
            sh.report(h, &msg).await;
            send_err(tcp, "503 Service Unavailable", "unavailable", &msg).await;
            return;
        }
    };
    sh.report(1, "").await;
    if tunnel.write_all(&first).await.is_err() {
        reset_tcp(tcp);
        return;
    }
    if let Err(e) = tokio::io::copy_bidirectional(&mut tcp, &mut tunnel).await {
        if e.get_ref()
            .and_then(|i| i.downcast_ref::<TunnelError>())
            .is_some_and(|i| matches!(i, TunnelError::Decrypt | TunnelError::Truncated))
        {
            (sh.log)(&format!(
                "a response from the remote backend failed its integrity check ({e}); the connection was reset"
            ));
        }
        if sh.device.is_some() {
            (sh.log)(&format!("paired stream ended ({:?})", e.kind()));
        }
        reset_tcp(tcp);
    }
}

fn reset_tcp(tcp: TcpStream) {
    use std::os::fd::AsRawFd as _;
    let l = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    unsafe {
        libc::setsockopt(
            tcp.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&l).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        );
    }
}

async fn send_err(mut tcp: TcpStream, status: &str, code: &str, msg: &str) {
    let body = jobj! { "error": jobj! { "code": code, "message": msg } }.to_string();
    let resp = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\ncache-control: no-store\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    if tcp.write_all(resp.as_bytes()).await.is_err() {
        reset_tcp(tcp);
        return;
    }
    let _ = tcp.shutdown().await;
    let _ = timeout(Duration::from_secs(1), async {
        let mut s = [0u8; 4096];
        while let Ok(n) = tcp.read(&mut s).await {
            if n == 0 {
                break;
            }
        }
    })
    .await;
}

pub(crate) async fn cmd_bridge(args: BridgeArgs) -> Result<()> {
    let listen = parse_listen(&args.listen)?;
    let transport = args.transport.as_deref().map(parse_transport).transpose()?;
    let (log, src) = (stderr_log(), LinkSource::from_arg(args.link.as_deref()));
    if src.exposed_in_argv() {
        log(ARGV_WARNING);
    }
    let link = with_transport(read_link(&src, "hya bridge")?, transport);
    let opts = BridgeOptions {
        listen,
        client: ClientConfig {
            extra_ca_pem: args.relay_ca,
            ..Default::default()
        },
    };
    let br = Bridge::start(link, opts, log.clone()).await?;
    serve_bridge(br, args.json, watch_bridge_stdin(args.exit_with_stdin)).await
}
pub(crate) fn watch_bridge_stdin(exit_with_stdin: bool) -> CancellationToken {
    let stdin_closed = CancellationToken::new();
    if exit_with_stdin {
        let c = stdin_closed.clone();
        std::thread::spawn(move || {
            let mut s = [0u8; 256];
            while matches!(std::io::Read::read(&mut std::io::stdin(), &mut s), Ok(n) if n > 0) {}
            c.cancel();
        });
    }
    stdin_closed
}

pub(crate) async fn serve_bridge(
    br: Bridge,
    json: bool,
    stdin_closed: CancellationToken,
) -> Result<()> {
    let mut signals = crate::signals::Signals::install()?;
    if json {
        println!(
            "{}",
            jobj! { "url": br.url(), "room": br.room, "proxy": br.proxy, "label": br.label, "token": br.token }
        );
    } else {
        println!(
            "hya bridge listening on {}\nhya bridge token {}",
            br.url(),
            br.token()
        );
        stderr_log()(&format!(
            "{}; send the token as the {TOKEN_HEADER} header on every request (HYA_SERVER_TOKEN=<token> for the TUI); Ctrl+C stops the bridge",
            br.label()
        ));
    }
    let _ = std::io::stdout().flush();
    tokio::select! {
        sig = signals.recv_sig() => stderr_log()(&format!("signal {sig}; stopping")),
        () = stdin_closed.cancelled() => stderr_log()("stdin closed; stopping"),
    }
    br.shutdown().await;
    Ok(())
}

pub(crate) async fn cmd_proxy(args: ProxyArgs) -> Result<()> {
    let bind: SocketAddr = args
        .bind
        .trim()
        .parse()
        .with_context(|| format!("invalid --bind address {:?}", args.bind))?;
    let tls = args
        .tls_cert
        .zip(args.tls_key)
        .map(|(cert, key)| TlsFiles { cert, key });
    let secure = tls.is_some();
    let limits = ProxyLimits {
        max_rooms: args.max_rooms,
        max_streams_per_room: args.max_streams_per_room,
        idle_timeout: Duration::from_secs(args.idle_timeout),
        stream_rate_bytes_per_sec: args.stream_rate_bytes_per_sec,
        ..Default::default()
    };
    let mut cfg = RelayServerConfig::new(bind)
        .trust_forwarded(args.trust_forwarded)
        .limits(limits)
        .drain_timeout(Duration::from_secs(args.drain_timeout));
    if let Some(p) = &args.path_prefix {
        cfg = cfg.path_prefix(p).map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    if let Some(t) = tls {
        cfg = cfg.tls(t);
    }
    let prefix = cfg.prefix().to_owned();
    let (addr, serve) = RelayServer::bind(cfg, async {
        match crate::signals::Signals::install() {
            Ok(mut s) => {
                s.recv_sig().await;
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
        eprintln!("hya relay proxy: shutting down — draining streams");
    })
    .await
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    println!(
        "hya proxy listening on {}://{addr}{prefix}",
        if secure { "https" } else { "http" }
    );
    serve.await;
    Ok(())
}

pub(crate) async fn cmd_doctor(args: RelayDoctorArgs) -> Result<i32> {
    let raw = if args.target == "-" {
        let l = read_target_line("Relay link or proxy URL")?;
        ensure!(!l.trim().is_empty(), "no relay link or proxy URL on stdin");
        l.trim().to_owned()
    } else {
        if args.target.contains('#') {
            eprintln!(
                "warning: the relay link was given as an argument, so its secret is visible in process listings; `hya relay doctor` only needs the redacted link (drop the `#…` part) or the proxy URL, or pass `-` and write the link to stdin"
            );
        }
        args.target
    };
    let (addr, link, shown) = if raw.starts_with("hya://") || raw.starts_with("hya+insecure://") {
        if raw.contains('#') {
            let l =
                RelayLink::parse(&raw).map_err(|e| anyhow::anyhow!("invalid relay link: {e}"))?;
            let shown = l.redacted();
            (l.address().clone(), Some(l), shown)
        } else {
            let (a, r, _) = RelayLink::parse_public(&raw)
                .map_err(|e| anyhow::anyhow!("invalid relay link: {e}"))?;
            let sh = format!(
                "{}://{}{}/{r}",
                if a.is_secure() { "hya" } else { "hya+insecure" },
                a.authority(),
                a.prefix()
            );
            (a, None, sh)
        }
    } else {
        (
            RelayAddress::parse_proxy_url(&raw)
                .map_err(|e| anyhow::anyhow!("invalid proxy url: {e}"))?,
            None,
            redact_input(&raw),
        )
    };
    let dur = Duration::from_secs(args.timeout);
    let cfg = ClientConfig {
        extra_ca_pem: args.ca,
        connect_timeout: dur,
        probe_timeout: dur,
        ..Default::default()
    };
    let client = RelayClient::new(addr.clone(), cfg.clone())
        .map_err(|e| anyhow::anyhow!("relay client configuration: {e}"))?;
    let (grpc, ws) = (
        client.probe(Binding::Grpc).await,
        client.probe(Binding::Ws).await,
    );
    let adv_of = |k: ProbeFailureKind| match k {
        ProbeFailureKind::NoHttp2
        | ProbeFailureKind::TrailersStripped
        | ProbeFailureKind::HopRejected
        | ProbeFailureKind::Timeout => {
            "this hop does not carry gRPC end to end; pin or let auto pick t=ws"
        }
        ProbeFailureKind::WrongPath => "the path prefix does not match the proxy's --path-prefix",
        ProbeFailureKind::Tls => "check --relay-ca (private CA) or the host name",
        ProbeFailureKind::Connect => "cannot reach the host/port; check the address and firewall",
        ProbeFailureKind::Unexpected => "unexpected answer; see the detail",
    };
    let mut advice = Vec::new();
    for (n, r) in [("gRPC", &grpc), ("WebSocket", &ws)] {
        if let Err(f) = r {
            advice.push(format!("{n}: {}", adv_of(f.kind)));
        }
    }
    let prefix_ok = !matches!((&grpc, &ws), (Err(g), Err(w)) if g.kind == ProbeFailureKind::WrongPath && w.kind == ProbeFailureKind::WrongPath);
    let rec = match (grpc.is_ok(), ws.is_ok()) {
        (true, _) => Some("auto"),
        (false, true) => Some("ws"),
        _ => None,
    };
    let idle = if args.measure_idle {
        let Some(l) = link.as_ref() else {
            bail!(
                "--measure-idle opens a tunnel to the remote backend, which needs the full relay link; pass it on stdin with `-`"
            );
        };
        Some(measure_idle(l, cfg, dur).await?)
    } else {
        None
    };
    let reach = grpc.is_ok() || ws.is_ok();
    let pj = |r: &Result<(), crate::relay_net::client::ProbeFailure>| match r {
        Ok(()) => jobj! { "ok": true, "kind": Value::Null, "detail": Value::Null },
        Err(f) => jobj! { "ok": false, "kind": format!("{:?}", f.kind), "detail": f.detail },
    };
    if args.json {
        let ij =
            idle.map(|(s, c)| jobj! { "survived_secs": s, "cut_secs": c, "scope": IDLE_SCOPE });
        crate::cli_io::print_json(
            &jobj! { "target": shown, "secure": addr.is_secure(), "reachable": reach, "grpc": pj(&grpc), "ws": pj(&ws), "prefix_ok": prefix_ok, "recommended_transport": rec, "advice": advice, "idle": ij },
        )?;
    } else {
        println!("target: {shown}\nsecure: {}", addr.is_secure());
        for (n, r) in [("gRPC", &grpc), ("WebSocket", &ws)] {
            match r {
                Ok(()) => println!("{n}: ok"),
                Err(f) => println!("{n}: failed ({:?}) {}", f.kind, f.detail),
            }
        }
        println!("path prefix: {}", if prefix_ok { "ok" } else { "mismatch" });
        println!(
            "{}",
            rec.map_or_else(
                || "recommended: none — no binding works on this path".into(),
                |t| format!("recommended t={t}")
            )
        );
        advice.iter().for_each(|a| println!("advice: {a}"));
        if let Some((s, cut)) = idle {
            let m = match cut {
                Some(c) => format!(
                    "a tunnel survived {s}s idle and the relay reported a stream idle timeout within {c}s"
                ),
                None => {
                    format!("a tunnel survived {s}s idle without a cut (the longest gap tried)")
                }
            };
            println!("idle measurement: {m}");
            println!("idle measurement scope: {IDLE_SCOPE}");
        }
    }
    Ok(i32::from(!reach))
}

/// Gaps between application probes that `--measure-idle` tries on one tunnel.
const IDLE_GAPS_SECS: [u64; 6] = [5, 10, 20, 40, 80, 120];

/// Opens a Noise tunnel with doctor's heartbeat probes disabled and checks
/// `GET /v2/health` after growing gaps. Returns the longest gap survived and
/// the first gap in which the relay reported a stream idle timeout.
async fn measure_idle(
    link: &RelayLink,
    cfg: ClientConfig,
    probe_timeout: Duration,
) -> Result<(u64, Option<u64>)> {
    let cfg = ClientConfig {
        heartbeat: crate::relay_net::client::HeartbeatConfig::disabled(),
        ..cfg
    };
    let client = RelayClient::from_link(link, cfg)
        .map_err(|e| anyhow::anyhow!("relay client configuration: {e}"))?;
    let leg = client
        .open(link.room_id())
        .await
        .map_err(|e| anyhow::anyhow!("cannot open a stream to measure idle time: {e}"))?;
    let tunnel = timeout(
        Duration::from_secs(15),
        NoiseStream::initiate_link(leg, link, TunnelConfig::default()),
    )
    .await
    .context("the remote backend did not finish the tunnel handshake in time")?
    .map_err(|e| anyhow::anyhow!("the tunnel to the remote backend failed: {e}"))?;
    probe_idle(tunnel, probe_timeout).await
}

async fn probe_idle(
    tunnel: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    probe_timeout: Duration,
) -> Result<(u64, Option<u64>)> {
    use http_body_util::{BodyExt as _, Empty};
    use hyper::body::Bytes;

    let (mut tx, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(tunnel)).await?;
    let mut conn = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(conn.without_shutdown()));
    let mut probe = async || -> Result<()> {
        let req = hyper::Request::get("/v2/health")
            .header(hyper::header::HOST, "127.0.0.1")
            .body(Empty::<Bytes>::new())?;
        let answered = async {
            let response = tx
                .send_request(req)
                .await
                .context("the remote backend health probe failed")?;
            let status = response.status();
            response
                .into_body()
                .collect()
                .await
                .context("the remote backend health probe failed")?;
            ensure!(
                status.is_success(),
                "the remote backend health probe returned HTTP {status}"
            );
            // Let Hyper finish the response and confirm the connection is reusable
            // before treating closure as a cut during an idle gap.
            tx.ready()
                .await
                .context("cannot measure relay idle cutoff over a non-persistent HTTP connection")
        };
        timeout(probe_timeout, answered)
            .await
            .context("the remote backend health probe timed out")?
    };
    probe().await?;
    let mut survived = 0;
    for gap in IDLE_GAPS_SECS {
        tokio::select! {
            biased;
            closed = &mut conn => {
                let context = format!("idle measurement inconclusive: the tunnel closed during the {gap}s idle gap after surviving {survived}s");
                let Err(error) = closed.context("the idle tunnel task failed")? else {
                    bail!(context);
                };
                let error = anyhow::Error::new(error);
                // Noise wraps the relay status in io::Error. Its Error::source
                // skips that inner error, so inspect it with get_ref.
                let stream_idle = error.chain().any(|cause| {
                    let tunnel_error = cause
                        .downcast_ref::<std::io::Error>()
                        .and_then(std::io::Error::get_ref)
                        .and_then(|inner| inner.downcast_ref::<TunnelError>());
                    matches!(
                        tunnel_error,
                        Some(TunnelError::Relay { code: RelayErrorCode::DeadlineExceeded, message })
                            if message == STREAM_IDLE_MESSAGE
                    )
                });
                if stream_idle {
                    return Ok((survived, Some(gap)));
                }
                return Err(error.context(context));
            }
            () = tokio::time::sleep(Duration::from_secs(gap)) => {}
        }
        probe().await?;
        survived = gap;
    }
    Ok((survived, None))
}

fn abs_path(p: &Path) -> Result<PathBuf> {
    Ok(if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir()?.join(p)
    })
}
pub(crate) fn absolutize(mut f: RelayFlags) -> Result<RelayFlags> {
    if let Some(ca) = &f.relay_ca {
        f.relay_ca = Some(abs_path(ca)?);
    }
    Ok(f)
}
pub(crate) fn settings(f: &RelayFlags) -> Result<Option<RelaySettings>> {
    let Some(url) = &f.relay else { return Ok(None) };
    parse_proxy_url(url).map_err(|e| anyhow::anyhow!("--relay: {e}"))?;
    let extra_ca = f
        .relay_ca
        .as_deref()
        .map(|ca| -> Result<PathBuf> {
            let ca = abs_path(ca)?;
            ensure!(
                ca.is_file(),
                "--relay-ca: {} is not a readable file",
                ca.display()
            );
            Ok(ca)
        })
        .transpose()?;
    let transport = f
        .relay_transport
        .as_deref()
        .unwrap_or("auto")
        .parse()
        .map_err(|_| anyhow::anyhow!("--relay-transport must be auto, grpc, or ws"))?;
    Ok(Some(RelaySettings {
        proxy_url: url.trim().into(),
        transport,
        extra_ca,
        ephemeral: f.relay_ephemeral,
    }))
}
pub(crate) fn host_config(db: &str, f: &RelayFlags) -> RelayHostConfig {
    let mut cfg = RelayHostConfig {
        identity_path: hya_daemon::discovery::paths(db).map(|p| p.relay_identity),
        ..Default::default()
    };
    if let Some(s) = f.relay_heartbeat {
        cfg.heartbeat = crate::relay_net::client::HeartbeatConfig::every(Duration::from_secs(s));
    }
    cfg
}
pub(crate) fn discovered(s: &RelaySettings, hb: Option<u64>) -> DiscoveredRelay {
    DiscoveredRelay {
        proxy_url: s.proxy_url.clone(),
        transport: s.transport.as_str().into(),
        ca: s.extra_ca.clone(),
        ephemeral: s.ephemeral,
        heartbeat_secs: hb,
    }
}
pub(crate) fn restart_flags(exp: RelayFlags, old: Option<&DiscoveredRelay>) -> RelayFlags {
    if exp.relay.is_some() {
        return exp;
    }
    old.map_or(exp.clone(), |o| RelayFlags {
        relay: Some(o.proxy_url.clone()),
        relay_transport: Some(o.transport.clone()).filter(|t| t != "auto"),
        relay_ca: o.ca.clone(),
        relay_ephemeral: o.ephemeral,
        relay_heartbeat: exp.relay_heartbeat.or(o.heartbeat_secs),
        relay_quiet_link: false,
    })
}
pub(crate) fn print_link(link: &str) {
    eprintln!(
        "{LINK_MARKER} {link}\nhya: the relay link is a secret: anyone holding it controls this backend (rotate it with `hya relay rotate`)"
    );
}

pub(crate) async fn call(
    url: &str,
    method: reqwest::Method,
    path: &str,
    body: Option<Value>,
) -> Result<Value> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let mut req = client.request(method, format!("{url}{path}"));
    if let Some(b) = body {
        req = req.json(&b);
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("call {url}{path}"))?;
    let st = resp.status();
    let v: Value = resp.json().await.unwrap_or(Value::Null);
    if !st.is_success() {
        bail!(
            "{}",
            v["error"]["message"]
                .as_str()
                .map_or_else(|| format!("HTTP {st}"), str::to_owned)
        );
    }
    Ok(v)
}

fn state_word(st: &Value) -> String {
    st["state"]
        .as_str()
        .and_then(|s| s.strip_prefix("RELAY_STATE_"))
        .unwrap_or("DISCONNECTED")
        .to_ascii_lowercase()
}

fn print_status(st: &Value) {
    let word = state_word(st);
    let txt = |k: &str| {
        st[k]
            .as_str()
            .map(|v| hya_relay_host::display_text(v).replace('\n', " "))
            .filter(|v| !v.is_empty())
    };
    println!("relay {word}");
    for (lbl, k) in [("proxy     ", "proxy"), ("room      ", "roomId")] {
        if let Some(v) = txt(k) {
            println!("  {lbl} {v}");
        }
    }
    if let Some(l) = txt("redactedLink") {
        println!("  link       {l}#… (secret part hidden: `hya relay link`)");
    }
    if let Some(t) = txt("transport") {
        let b = match (txt("binding"), txt("bindingReason")) {
            (Some(b), Some(r)) => format!(", using {b} ({r})"),
            (Some(b), None) => format!(", using {b}"),
            _ => String::new(),
        };
        println!("  transport  {t}{b}");
    }
    if let Some(s) = txt("connectedSince") {
        println!("  since      {s}");
    }
    if word != "disconnected" {
        let id = if st["ephemeral"].as_bool().unwrap_or(false) {
            "ephemeral (the link dies with this connection)"
        } else {
            "persistent (<db>.relay-identity.json)"
        };
        println!(
            "  streams    {}\n  identity   {id}",
            st["activeStreams"].as_u64().unwrap_or(0)
        );
    }
    if let Some(e) = txt("lastError") {
        println!("  error      {e}");
    }
}

pub(crate) async fn run_control(action: RelayCommand, db: &str) -> Result<()> {
    let Some(found) = crate::discovery::running(db).await else {
        eprintln!("no hya server is running on {db}");
        std::process::exit(1);
    };
    let u = found.url;
    let (m, path, body, json_out, kind) = match action {
        RelayCommand::Connect {
            proxy_url,
            transport,
            ca,
            ephemeral,
            json,
        } => {
            let ca = ca
                .as_deref()
                .map(abs_path)
                .transpose()?
                .map(|c| c.to_string_lossy().into_owned())
                .unwrap_or_default();
            (
                reqwest::Method::POST,
                "/v2/relay/connect",
                Some(
                    jobj! { "proxyUrl": proxy_url, "transport": transport, "extraCaPath": ca, "ephemeral": ephemeral },
                ),
                json,
                0u8,
            )
        }
        RelayCommand::Disconnect(jf) => (
            reqwest::Method::POST,
            "/v2/relay/disconnect",
            Some(json!({})),
            jf.json,
            1,
        ),
        RelayCommand::Status(jf) => (reqwest::Method::GET, "/v2/relay/status", None, jf.json, 2),
        RelayCommand::Link(jf) => (reqwest::Method::GET, "/v2/relay/link", None, jf.json, 3),
        RelayCommand::Rotate(jf) => (
            reqwest::Method::POST,
            "/v2/relay/rotate",
            Some(json!({})),
            jf.json,
            4,
        ),
        _ => unreachable!(),
    };
    let v = match call(&u, m, path, body).await {
        Ok(v) => v,
        Err(e) => {
            eprintln!(
                "hya relay: {}",
                hya_relay_host::display_text(&format!("{e:#}"))
            );
            std::process::exit(1);
        }
    };
    if json_out {
        println!("{v}");
    } else {
        match kind {
            0 => {
                print_status(&v["status"]);
                println!("{LINK_MARKER} {}", v["link"].as_str().unwrap_or(""));
                eprintln!(
                    "hya: the relay link is a secret: anyone holding it controls this backend"
                );
            }
            1 => println!("relay {}", state_word(&v)),
            2 => print_status(&v),
            3 => println!("{}", v["link"].as_str().unwrap_or("")),
            _ => match v["link"].as_str().filter(|l| !l.is_empty()) {
                Some(l) => {
                    println!("{LINK_MARKER} {l}");
                    eprintln!(
                        "hya: rotated the relay key: every earlier link is revoked and open relay connections were closed"
                    );
                }
                None => println!(
                    "rotated the relay key (not connected to a relay: `hya relay connect <url>` prints the new link)"
                ),
            },
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    async fn read_health_request(server: &mut (impl tokio::io::AsyncRead + Unpin)) {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(server.read_u8().await.unwrap());
        }
        assert!(request.starts_with(b"GET /v2/health HTTP/1.1\r\n"));
    }

    async fn assert_non_persistent_probe_error(responses: &[&[u8]]) {
        let (client, mut server) = tokio::io::duplex(1024);
        let serve = async {
            for response in responses {
                read_health_request(&mut server).await;
                server.write_all(response).await.unwrap();
            }
            server
        };

        // Keep the stream open so any closure comes from HTTP alone.
        let (result, _server) = tokio::join!(probe_idle(client, Duration::from_secs(3)), serve);
        assert_eq!(
            result.unwrap_err().to_string(),
            "cannot measure relay idle cutoff over a non-persistent HTTP connection"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn idle_probe_rejects_non_persistent_http_and_classifies_tunnel_failures() {
        use crate::relay_net::keys::{Psk, StaticKeypair};
        use crate::relay_net::link::RoomId;
        use crate::relay_net::proto::{Chunk, RelayError, chunk::Frame};
        use crate::relay_net::transport::ChanTransport;
        use tokio::sync::mpsc;
        use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};

        for non_persistent in [
            &[b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice()][..],
            &[b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n".as_slice()][..],
            &[
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".as_slice(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive, ClOsE\r\n\r\n{}"
                    .as_slice(),
            ][..],
        ] {
            assert_non_persistent_probe_error(non_persistent).await;
        }

        // HTTP 503 on a persistent tunnel.
        {
            let (client, mut server) = tokio::io::duplex(1024);
            let serve = async {
                for status in ["200 OK", "503 Service Unavailable"] {
                    read_health_request(&mut server).await;
                    server
                        .write_all(
                            format!("HTTP/1.1 {status}\r\nContent-Length: 2\r\n\r\n{{}}")
                                .as_bytes(),
                        )
                        .await
                        .unwrap();
                }
            };
            let (result, ()) = tokio::join!(probe_idle(client, Duration::from_secs(3)), serve);
            assert_eq!(
                result.unwrap_err().to_string(),
                "the remote backend health probe returned HTTP 503 Service Unavailable"
            );
        }

        // Health probe timeout on a persistent tunnel.
        {
            let (client, mut server) = tokio::io::duplex(1024);
            let serve = async {
                read_health_request(&mut server).await;
                server
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
                read_health_request(&mut server).await;
            };
            let (result, ()) = tokio::join!(probe_idle(client, Duration::from_secs(3)), serve);
            assert_eq!(
                result.unwrap_err().to_string(),
                "the remote backend health probe timed out"
            );
        }

        // Stream idle cutoff vs other relay error frames.
        for (code, message) in [
            (RelayErrorCode::DeadlineExceeded, "stream idle"),
            (RelayErrorCode::Unavailable, "the proxy is shutting down"),
            (RelayErrorCode::NotFound, "room is offline"),
            (RelayErrorCode::DeadlineExceeded, "peer stalled"),
        ] {
            let (to_client, client_rx) = mpsc::channel(4);
            let (to_host, host_rx) = mpsc::channel(4);
            let client_leg =
                ChanTransport::basic(to_host, Box::pin(ReceiverStream::new(client_rx).map(Ok)));
            let host_leg = ChanTransport::basic(
                to_client.clone(),
                Box::pin(ReceiverStream::new(host_rx).map(Ok)),
            );
            let keys = StaticKeypair::from_secret([1; 32]).unwrap();
            let room = RoomId::from_ed25519(&[3; 32]);
            let psk = Psk::from_bytes([2; 32]);
            let (client, host) = tokio::join!(
                NoiseStream::initiate(
                    client_leg,
                    &room,
                    keys.public(),
                    &psk,
                    TunnelConfig::default()
                ),
                NoiseStream::respond(host_leg, &room, &keys, &psk, TunnelConfig::default()),
            );
            let mut host = host.unwrap();
            let serve = async {
                read_health_request(&mut host).await;
                host.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(1)).await;
                to_client
                    .send(Chunk {
                        frame: Some(Frame::Error(RelayError::new(code, message))),
                    })
                    .await
                    .unwrap();
            };
            let (result, ()) =
                tokio::join!(probe_idle(client.unwrap(), Duration::from_secs(3)), serve);
            if message == "stream idle" {
                assert_eq!(result.unwrap(), (0, Some(5)));
            } else {
                let error = format!("{:#}", result.unwrap_err());
                assert!(
                    error.contains("idle measurement inconclusive")
                        && error.contains("5s idle gap")
                        && error.contains(message),
                    "{error}"
                );
            }
        }

        // Unexplained disconnect during an idle gap is reported as inconclusive.
        {
            let (client, mut server) = tokio::io::duplex(1024);
            let serve = async move {
                read_health_request(&mut server).await;
                server
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(1)).await;
            };
            let (result, ()) = tokio::join!(probe_idle(client, Duration::from_secs(3)), serve);
            assert_eq!(
                result.unwrap_err().to_string(),
                "idle measurement inconclusive: the tunnel closed during the 5s idle gap after surviving 0s"
            );
        }
    }

    #[test]
    fn bridge_loopback_and_token_authorization() {
        assert_eq!(
            parse_listen("localhost:4001").unwrap().to_string(),
            "127.0.0.1:4001"
        );
        assert!(
            parse_listen("0.0.0.0:0")
                .unwrap_err()
                .to_string()
                .contains("loopback")
        );
        let tok = "ab".repeat(32);
        let head =
            format!("GET /v2/health HTTP/1.1\r\nHost: x\r\nX-Hya-Bridge-Token: {tok}\r\n\r\n");
        assert_eq!(
            String::from_utf8(authorize(head.as_bytes(), &tok).unwrap()).unwrap(),
            "GET /v2/health HTTP/1.1\r\nHost: x\r\n\r\n"
        );
        assert!(authorize(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", &tok).is_none());
    }
}
