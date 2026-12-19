//! Terminal process lifetime, replay buffers and single-use connection tickets.
use hya_api::v2 as pb;
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    process::Stdio,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::{Child, ChildStdin, Command},
    sync::{RwLock, broadcast, oneshot},
};

pub(super) enum Owner {
    Local,
    #[cfg(feature = "relay")]
    Visitor {
        grant: String,
        revision: u64,
        session: String,
        revoked: tokio_util::sync::CancellationToken,
    },
}

impl Owner {
    fn revocation(&self) -> Option<tokio_util::sync::CancellationToken> {
        match self {
            Self::Local => None,
            #[cfg(feature = "relay")]
            Self::Visitor { revoked, .. } => Some(revoked.clone()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ConnectError {
    Missing,
    Forbidden,
}

#[derive(Clone)]
pub(crate) enum PtyEvent {
    Data(String),
    End,
}
#[derive(Clone, Default)]
pub(crate) struct PtyState(Arc<RwLock<PtyRuntime>>);
impl PtyState {
    pub(crate) async fn active_ids(&self) -> Vec<String> {
        self.0
            .read()
            .await
            .sessions
            .values()
            .filter(|s| s.running)
            .map(|s| s.id.clone())
            .collect()
    }
}
#[derive(Default)]
struct PtyRuntime {
    next: u64,
    sessions: BTreeMap<String, PtySession>,
    exited: VecDeque<String>,
    tickets: BTreeMap<String, (String, Instant)>,
}
struct PtySession {
    owner: Owner,
    id: String,
    command: String,
    cwd: String,
    running: bool,
    delete: oneshot::Sender<()>,
    stdin: Arc<tokio::sync::Mutex<ChildStdin>>,
    buf: String,
    buf_cursor: u64,
    cursor: u64,
    output: broadcast::Sender<PtyEvent>,
}

struct PtyChild(Child);

impl PtyChild {
    fn signal_group(&self, signal: libc::c_int) {
        // Only the wait task owns the child, and id() is None after it is reaped.
        if let Some(pgid) = self.0.id().and_then(|id| libc::pid_t::try_from(id).ok()) {
            // SAFETY: the unreaped child leads its own process group.
            unsafe { libc::killpg(pgid, signal) };
        }
    }
}

impl Drop for PtyChild {
    fn drop(&mut self) {
        self.signal_group(libc::SIGKILL);
    }
}

impl PtySession {
    fn pb(&self) -> pb::PtySession {
        pb::PtySession {
            id: self.id.clone(),
            shell: self.command.clone(),
            cols: 80,
            rows: 24,
            cwd: self.cwd.clone(),
        }
    }
}
impl PtyState {
    #[cfg(feature = "relay")]
    pub(super) async fn visitor_session(
        &self,
        id: &str,
        grant: &str,
        revision: u64,
        ticket: Option<&str>,
    ) -> Option<String> {
        let mut rt = self.0.write().await;
        let session = match &rt.sessions.get(id)?.owner {
            Owner::Visitor {
                grant: g,
                revision: r,
                session,
                ..
            } if g == grant && *r == revision => session.clone(),
            _ => return None,
        };
        if let Some(ticket) = ticket
            && !rt.take_ticket(id, ticket)
        {
            return None;
        }
        Some(session)
    }
    pub(super) async fn attach(
        &self,
        id: &str,
        cursor: Option<i64>,
    ) -> Option<(String, broadcast::Receiver<PtyEvent>)> {
        let rt = self.0.read().await;
        let s = rt.sessions.get(id).filter(|s| s.running)?;
        let from = match cursor {
            Some(-1) => s.cursor,
            Some(v) if v >= 0 => u64::try_from(v).unwrap_or(0),
            _ => 0,
        };
        let replay = if s.buf.is_empty() || from >= s.cursor {
            String::new()
        } else {
            usize::try_from(from.saturating_sub(s.buf_cursor))
                .ok()
                .filter(|&o| o < s.buf.len())
                .map_or_else(String::new, |o| {
                    s.buf[s.buf.ceil_char_boundary(o)..].to_owned()
                })
        };
        Some((replay, s.output.subscribe()))
    }
    pub(super) async fn write(&self, id: &str, data: &str) -> bool {
        let stdin = {
            let rt = self.0.read().await;
            let Some(s) = rt.sessions.get(id) else {
                return false;
            };
            s.stdin.clone()
        };
        stdin.lock().await.write_all(data.as_bytes()).await.is_ok()
    }
}
/// Output a reattaching client can replay: at least this much, at most twice it.
const REPLAY_WINDOW: usize = 2 * 1024 * 1024;
fn spawn_pty_reader<R: AsyncRead + Unpin + Send + 'static>(
    rt: Weak<RwLock<PtyRuntime>>,
    id: String,
    mut r: R,
) {
    tokio::spawn(async move {
        let mut buf = [0u8; 8192];
        while let Ok(n) = r.read(&mut buf).await
            && n > 0
        {
            let Some(rt) = rt.upgrade() else {
                break;
            };
            let chunk = String::from_utf8_lossy(&buf[..n]).into_owned();
            let mut st = rt.write().await;
            if let Some(s) = st.sessions.get_mut(&id) {
                s.cursor = s.cursor.saturating_add(chunk.len() as u64);
                s.buf.push_str(&chunk);
                // Trim in 2 MiB steps, so the memmove is amortized over the
                // output instead of copying the window for every chunk.
                if s.buf.len() > 2 * REPLAY_WINDOW {
                    let ex = s.buf.ceil_char_boundary(s.buf.len() - REPLAY_WINDOW);
                    s.buf.drain(..ex);
                    s.buf_cursor = s.buf_cursor.saturating_add(ex as u64);
                }
                let _ = s.output.send(PtyEvent::Data(chunk));
            }
        }
    });
}

pub(super) fn spawn_local(command: &str, cwd: &str) -> std::io::Result<Child> {
    Command::new(command)
        .current_dir(cwd)
        .env("TERM", "xterm-256color")
        .env("HYA_TERMINAL", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
}

impl PtyRuntime {
    fn take_ticket(&mut self, id: &str, ticket: &str) -> bool {
        self.tickets
            .remove(ticket)
            .is_some_and(|(p, exp)| p == id && exp > Instant::now())
    }
}

impl PtyState {
    pub(super) async fn register<F: Future<Output = ()> + Send + 'static>(
        &self,
        child: Child,
        command: String,
        cwd: String,
        owner: Owner,
        closed: impl Future<Output = ()> + Send + 'static,
        on_exit: impl FnOnce(String) -> F + Send + 'static,
    ) -> Result<pb::PtySession, &'static str> {
        let mut child = PtyChild(child);
        let (Some(stdin), Some(stdout), Some(stderr)) = (
            child.0.stdin.take(),
            child.0.stdout.take(),
            child.0.stderr.take(),
        ) else {
            return Err("pty pipes unavailable");
        };
        let (delete, deleted) = oneshot::channel();
        let mut rt = self.0.write().await;
        rt.next += 1;
        let id = format!("pty_{:x}", rt.next);
        let sess = PtySession {
            owner,
            id: id.clone(),
            command,
            cwd,
            running: true,
            delete,
            stdin: Arc::new(tokio::sync::Mutex::new(stdin)),
            buf: String::new(),
            buf_cursor: 0,
            cursor: 0,
            output: broadcast::channel(256).0,
        };
        let revocation = sess.owner.revocation();
        let pb_sess = sess.pb();
        rt.sessions.insert(id.clone(), sess);
        drop(rt);
        let rt = Arc::downgrade(&self.0);
        spawn_pty_reader(rt.clone(), id.clone(), stdout);
        spawn_pty_reader(rt.clone(), id.clone(), stderr);
        tokio::spawn(async move {
            let revoked = async {
                match revocation.as_ref() {
                    Some(v) => v.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            };
            let wait = async {
                tokio::select! {
                    biased;
                    result = deleted => {
                        // Explicit DELETE is graceful. Dropping the runtime must stop the group.
                        child.signal_group(if result.is_ok() && revocation.is_none() { libc::SIGTERM } else { libc::SIGKILL });
                    },
                    _ = child.0.wait() => return,
                }
                let _ = child.0.wait().await;
            };
            tokio::select! {
                biased;
                () = closed => {
                    child.signal_group(libc::SIGKILL);
                    let _ = child.0.wait().await;
                }
                () = revoked => {
                    child.signal_group(libc::SIGKILL);
                    let _ = child.0.wait().await;
                }
                () = wait => {}
            }
            on_exit(id.clone()).await;
            let Some(rt) = rt.upgrade() else {
                return;
            };
            let mut st = rt.write().await;
            let Some(s) = st.sessions.get_mut(&id) else {
                return;
            };
            s.running = false;
            let _ = s.output.send(PtyEvent::End);
            st.exited.push_back(id);
            while st.exited.len() > 25 {
                if let Some(old) = st.exited.pop_front() {
                    st.tickets.retain(|_, (pid, _)| pid != &old);
                    if let Some(s) = st.sessions.remove(&old) {
                        let _ = s.output.send(PtyEvent::End);
                    }
                }
            }
        });
        Ok(pb_sess)
    }

    pub(super) async fn get(&self, id: &str) -> Option<pb::PtySession> {
        self.0.read().await.sessions.get(id).map(PtySession::pb)
    }
    pub(super) async fn delete(&self, id: &str) -> Option<()> {
        let mut rt = self.0.write().await;
        rt.tickets.retain(|_, (p, _)| p != id);
        rt.exited.retain(|e| e != id);
        let s = rt.sessions.remove(id)?;
        let _ = s.output.send(PtyEvent::End);
        let _ = s.delete.send(());

        Some(())
    }
    pub(super) async fn issue_ticket(&self, id: &str) -> Option<String> {
        let mut rt = self.0.write().await;
        if !rt.sessions.get(id).is_some_and(|s| s.running) {
            return None;
        }
        let now = Instant::now();
        rt.tickets.retain(|_, (_, exp)| *exp > now);
        let token = uuid::Uuid::new_v4().to_string();
        rt.tickets.insert(
            token.clone(),
            (id.to_owned(), now + Duration::from_secs(60)),
        );

        Some(token)
    }
    pub(super) async fn connect(&self, id: &str, token: Option<&str>) -> Result<(), ConnectError> {
        let mut rt = self.0.write().await;
        if !rt.sessions.get(id).is_some_and(|s| s.running) {
            return Err(ConnectError::Missing);
        }
        if token.is_some_and(|ticket| rt.take_ticket(id, ticket)) {
            Ok(())
        } else {
            Err(ConnectError::Forbidden)
        }
    }
}
