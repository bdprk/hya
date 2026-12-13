use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::plugin::protocol::{JsonRpcNotification, JsonRpcRequest, JsonRpcResponse};

pub(crate) fn lock<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[macro_export]
#[doc(hidden)]
macro_rules! __impl_plugin_rpc_error {
    ($err:ty, $over_arm:pat => $over_val:expr, $over_fn:expr) => {
        $crate::__impl_plugin_rpc_error!(
            $err,
            $over_arm => $over_val,
            $over_fn,
            |code, message, _data| Self::Rpc { code, message }
        );
    };
    ($err:ty, $over_arm:pat => $over_val:expr, $over_fn:expr, $rpc_fn:expr) => {
        impl From<$crate::plugin::child_io::codec::FrameError> for $err {
            fn from(e: $crate::plugin::child_io::codec::FrameError) -> Self {
                use $crate::plugin::child_io::codec::FrameError;
                match e {
                    e @ FrameError::ReplyQueueFull => Self::Io(e.to_string()),
                    FrameError::Closed => Self::Closed,
                    FrameError::Io(m) => Self::Io(m),
                    FrameError::Json(m) => Self::Json(m),
                    $over_arm => $over_val,
                }
            }
        }
        impl $crate::plugin::child_io::RpcError for $err {
            fn overloaded() -> Self {
                Self::Overloaded
            }
            fn timeout(m: &str) -> Self {
                Self::Timeout { method: m.into() }
            }
            fn oversized(l: usize) -> Self {
                ($over_fn)(l)
            }
            fn empty_command() -> Self {
                Self::EmptyCommand
            }
            fn missing_pipe(p: &'static str) -> Self {
                Self::MissingPipe(p)
            }
            fn rpc(code: i64, message: String, data: Option<serde_json::Value>) -> Self {
                ($rpc_fn)(code, message, data)
            }
        }
    };
}
pub(crate) use __impl_plugin_rpc_error as impl_rpc_error;

pub mod io_tasks {
    use std::future::Future;
    use tokio::task::JoinHandle;
    use tokio_util::task::TaskTracker;
    tokio::task_local! { static TRACKER: Option<TaskTracker>; }

    #[must_use]
    pub fn current() -> Option<TaskTracker> {
        TRACKER.try_with(Clone::clone).ok().flatten()
    }
    pub fn scope<F: Future>(t: Option<TaskTracker>, f: F) -> impl Future<Output = F::Output> {
        TRACKER.scope(t, f)
    }
    pub fn spawn<F: Future + Send + 'static>(f: F) -> JoinHandle<F::Output>
    where
        F::Output: Send + 'static,
    {
        spawn_in(current(), f)
    }
    pub fn spawn_in<F: Future + Send + 'static>(
        t: Option<TaskTracker>,
        f: F,
    ) -> JoinHandle<F::Output>
    where
        F::Output: Send + 'static,
    {
        let s = scope(t.clone(), f);
        match t {
            Some(t) => t.spawn(s),
            None => tokio::spawn(s),
        }
    }
}

pub mod codec {
    use serde::Serialize;
    use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
    pub const MAX_LINE_BYTES: usize = 1024 * 1024;

    #[derive(Debug, thiserror::Error)]
    pub enum FrameError {
        #[error("io: {0}")]
        Io(String),
        #[error("json: {0}")]
        Json(String),
        #[error("stdio writer closed")]
        Closed,
        #[error("stdio reply queue full")]
        ReplyQueueFull,
        #[error("line exceeded {limit} bytes")]
        OversizedLine { limit: usize, id: Option<u64> },
    }

    pub async fn read_line_with_limit<R: AsyncRead + Unpin>(
        r: &mut BufReader<R>,
        buf: &mut Vec<u8>,
        max_limit: impl Fn() -> usize,
    ) -> Result<usize, FrameError> {
        buf.clear();
        let (mut over, mut limit) = (None::<ResponseId>, MAX_LINE_BYTES);
        loop {
            let avail = r
                .fill_buf()
                .await
                .map_err(|e| FrameError::Io(e.to_string()))?;
            let nl = avail.iter().position(|&b| b == b'\n');
            let take = nl.map_or(avail.len(), |i| i + 1);
            if over.is_none() && buf.len() + take > limit {
                limit = max_limit();
            }
            if let Some(s) = &mut over {
                s.feed(&avail[..take]);
            } else if buf.len() + take > limit {
                let mut s = ResponseId::default();
                s.feed(buf);
                s.feed(&avail[..take]);
                buf.clear();
                buf.shrink_to_fit();
                over = Some(s);
            } else {
                buf.extend_from_slice(&avail[..take]);
            }
            r.consume(take);
            if take == 0 || nl.is_some() {
                return over.map_or(Ok(buf.len()), |s| {
                    Err(FrameError::OversizedLine { limit, id: s.id() })
                });
            }
        }
    }

    #[must_use]
    pub fn response_id(line: &[u8]) -> Option<u64> {
        let mut s = ResponseId::default();
        s.feed(line);
        s.id()
    }

    #[derive(Default)]
    struct ResponseId {
        depth: usize,
        // st: 0=norm 1=str 2=esc 3=digits 4=ws; fl: 1=root 2=key 4=has_id 8=reject 16=done
        st: u8,
        fl: u8,
        field: u8,
        tok: Vec<u8>,
        id: Option<u64>,
    }

    impl ResponseId {
        fn feed(&mut self, bytes: &[u8]) {
            for &b in bytes {
                if self.fl & 16 != 0 {
                    break;
                }
                if self.st == 1 || self.st == 2 {
                    if self.fl & 2 != 0 && self.tok.len() <= 44 {
                        self.tok.push(b);
                    }
                    self.st = match (self.st, b) {
                        (2, _) => 1,
                        (_, b'\\') => 2,
                        (_, b'"') => {
                            if self.fl & 2 != 0 {
                                self.field =
                                    match serde_json::from_slice::<String>(&self.tok).as_deref() {
                                        Ok("id") => 1,
                                        Ok("method") => 2,
                                        _ => 0,
                                    };
                                self.fl &= !2;
                            }
                            0
                        }
                        _ => 1,
                    };
                    continue;
                }
                if self.st == 3 || self.st == 4 {
                    match b {
                        b',' | b'}' => {
                            self.id = serde_json::from_slice(&self.tok).ok();
                            self.st = 0;
                        }
                        b if b.is_ascii_whitespace() => {
                            if !self.tok.is_empty() {
                                self.st = 4;
                            }
                            continue;
                        }
                        b'0'..=b'9' if self.st == 3 => {
                            if self.tok.len() <= 20 {
                                self.tok.push(b);
                            }
                            continue;
                        }
                        _ => self.st = 0,
                    }
                }
                match b {
                    b'{' | b'[' => {
                        if self.depth == 0 && b == b'{' {
                            self.fl |= 3;
                        }
                        self.depth += 1;
                    }
                    b'}' | b']' => {
                        self.depth = self.depth.saturating_sub(1);
                        if self.depth == 0 {
                            self.fl |= 16;
                        }
                    }
                    b',' if self.depth == 1 && self.fl & 1 != 0 => self.fl |= 2,
                    b'"' => {
                        self.st = 1;
                        if self.fl & 2 != 0 {
                            self.tok.clear();
                            self.tok.push(b);
                        }
                    }
                    b':' if self.depth == 1 && self.fl & 1 != 0 => {
                        match std::mem::take(&mut self.field) {
                            1 if self.fl & 4 == 0 => {
                                self.fl |= 4;
                                self.st = 3;
                                self.tok.clear();
                            }
                            1 | 2 => self.fl |= 8,
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
        fn id(&self) -> Option<u64> {
            (self.fl & 24 == 16).then_some(self.id).flatten()
        }
    }

    pub(crate) fn encode_frame(f: &impl Serialize) -> Result<Vec<u8>, FrameError> {
        let mut l = serde_json::to_vec(f).map_err(|e| FrameError::Json(e.to_string()))?;
        l.push(b'\n');
        Ok(l)
    }

    pub async fn write_frame<W: AsyncWrite + Unpin, T: Serialize>(
        w: &mut W,
        f: &T,
    ) -> Result<(), FrameError> {
        let io = |e: std::io::Error| FrameError::Io(e.to_string());
        w.write_all(&encode_frame(f)?).await.map_err(io)?;
        w.flush().await.map_err(io)
    }
}

pub mod rpc {
    use super::{codec::MAX_LINE_BYTES, lock};
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::Mutex;
    use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, oneshot};

    pub const REQUEST_CAPACITY: usize = 64;
    pub const METHOD_INITIALIZE: &str = "initialize";
    pub const METHOD_SHUTDOWN: &str = "shutdown";
    tokio::task_local! { static IN_REVERSE_RPC: (); }

    pub async fn scope_reverse_rpc<T>(op: impl Future<Output = T>) -> T {
        IN_REVERSE_RPC.scope((), op).await
    }

    pub struct RequestAdmission(Semaphore);
    impl Default for RequestAdmission {
        fn default() -> Self {
            Self(Semaphore::new(REQUEST_CAPACITY))
        }
    }
    impl RequestAdmission {
        pub async fn wait(&self) -> SemaphorePermit<'_> {
            let Ok(p) = self.0.acquire().await else {
                unreachable!("semaphore never closes");
            };
            p
        }
        pub fn try_acquire(&self, m: &str) -> Result<Option<SemaphorePermit<'_>>, TryAcquireError> {
            if matches!(m, METHOD_INITIALIZE | METHOD_SHUTDOWN)
                || IN_REVERSE_RPC.try_with(|()| ()).is_ok()
            {
                Ok(None)
            } else {
                self.0.try_acquire().map(Some)
            }
        }
    }

    type Slots<T> = Option<HashMap<u64, (oneshot::Sender<T>, usize)>>;
    pub struct PendingReplies<T>(Mutex<Slots<T>>);
    impl<T> Default for PendingReplies<T> {
        fn default() -> Self {
            Self(Mutex::new(Some(HashMap::new())))
        }
    }
    impl<T> PendingReplies<T> {
        pub fn register(&self, id: u64, tx: oneshot::Sender<T>) -> Option<PendingReply<'_, T>> {
            self.register_with_limit(id, tx, MAX_LINE_BYTES)
        }
        pub fn register_with_limit(
            &self,
            id: u64,
            tx: oneshot::Sender<T>,
            lim: usize,
        ) -> Option<PendingReply<'_, T>> {
            lock(&self.0).as_mut()?.insert(id, (tx, lim));
            Some(PendingReply(self, id))
        }
        pub fn take(&self, id: u64) -> Option<oneshot::Sender<T>> {
            lock(&self.0).as_mut()?.remove(&id).map(|(tx, _)| tx)
        }
        pub fn reply_limit(&self, id: u64) -> usize {
            lock(&self.0)
                .as_ref()
                .and_then(|e| e.get(&id))
                .map_or(MAX_LINE_BYTES, |(_, l)| *l)
        }
        pub fn max_reply_limit(&self) -> usize {
            lock(&self.0)
                .as_ref()
                .and_then(|e| e.values().map(|(_, l)| *l).max())
                .unwrap_or(MAX_LINE_BYTES)
        }
        pub fn close(&self, reply: T)
        where
            T: Clone,
        {
            for (_, (tx, _)) in lock(&self.0).take().into_iter().flatten() {
                let _ = tx.send(reply.clone());
            }
        }
        pub fn pending_count(&self) -> usize {
            lock(&self.0).as_ref().map_or(0, HashMap::len)
        }
    }

    pub struct PendingReply<'a, T>(&'a PendingReplies<T>, u64);
    impl<T> Drop for PendingReply<'_, T> {
        fn drop(&mut self) {
            self.0.take(self.1);
        }
    }
}

pub mod writer {
    use super::codec::{FrameError, encode_frame};
    use super::rpc::REQUEST_CAPACITY;
    use serde::Serialize;
    use std::sync::{Arc, OnceLock};
    use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;
    use tokio_util::sync::CancellationToken;

    pub(crate) const BATCH_BYTES: usize = 8 * 1024;
    type Frame = (Vec<u8>, Option<oneshot::Sender<()>>);

    #[derive(Clone)]
    pub struct WriterLane(mpsc::Sender<Frame>, Arc<OnceLock<String>>);

    impl WriterLane {
        async fn enqueue(
            &self,
            b: Vec<u8>,
            ack: Option<oneshot::Sender<()>>,
        ) -> Result<(), FrameError> {
            self.0
                .reserve()
                .await
                .map_err(|_| self.stopped())?
                .send((b, ack));
            Ok(())
        }
        pub async fn send(&self, f: &impl Serialize) -> Result<(), FrameError> {
            self.send_bytes(encode_frame(f)?).await
        }
        async fn send_bytes(&self, b: Vec<u8>) -> Result<(), FrameError> {
            let (tx, rx) = oneshot::channel();
            self.enqueue(b, Some(tx)).await?;
            rx.await.map_err(|_| self.stopped())
        }
        pub async fn request<T, E>(
            &self,
            f: &impl Serialize,
            mut resp: oneshot::Receiver<Result<T, E>>,
            limit: usize,
            map: impl Fn(FrameError) -> E,
        ) -> Result<T, E> {
            let b = encode_frame(f).map_err(&map)?;
            if b.len() > limit {
                return Err(map(FrameError::OversizedLine { limit, id: None }));
            }
            tokio::select! {
                biased;
                res = &mut resp => return res.map_err(|_| map(FrameError::Closed))?,
                sent = self.send_bytes(b) => match sent {
                    Ok(()) | Err(FrameError::Closed) => {}
                    Err(e) => return Err(map(e)),
                }
            }
            resp.await.map_err(|_| map(FrameError::Closed))?
        }
        pub fn try_reply(&self, f: &impl Serialize) -> Result<(), FrameError> {
            let b = encode_frame(f)?;
            let p = self.0.try_reserve().map_err(|e| match e {
                mpsc::error::TrySendError::Full(()) => FrameError::ReplyQueueFull,
                mpsc::error::TrySendError::Closed(()) => self.stopped(),
            })?;
            p.send((b, None));
            Ok(())
        }
        pub async fn reply(&self, f: &impl Serialize) -> Result<(), FrameError> {
            self.enqueue(encode_frame(f)?, None).await
        }
        fn stopped(&self) -> FrameError {
            self.1
                .get()
                .cloned()
                .map_or(FrameError::Closed, FrameError::Io)
        }
    }

    pub fn spawn<W: AsyncWrite + Send + Unpin + 'static>(
        w: W,
        stop: CancellationToken,
        on_err: impl FnOnce(FrameError) + Send + 'static,
    ) -> (WriterLane, WriterLane, JoinHandle<()>) {
        let (req_tx, mut req_rx) = mpsc::channel(REQUEST_CAPACITY);
        let (pri_tx, mut pri_rx) = mpsc::channel(REQUEST_CAPACITY);
        let fail = Arc::new(OnceLock::new());
        let wf = fail.clone();
        let task = super::io_tasks::spawn(async move {
            let res = tokio::select! {
                biased;
                () = stop.cancelled() => return,
                r = write_batches(w, &mut req_rx, &mut pri_rx, &wf) => r,
            };
            if let Err(e) = res {
                on_err(FrameError::Io(e.to_string()));
            }
        });
        (
            WriterLane(req_tx, fail.clone()),
            WriterLane(pri_tx, fail),
            task,
        )
    }

    async fn next_in(rx: &mut mpsc::Receiver<Frame>, def: &mut Option<Frame>) -> Option<Frame> {
        match def.take() {
            Some(f) => Some(f),
            None => rx.recv().await,
        }
    }

    async fn write_batches<W: AsyncWrite + Unpin>(
        writer: W,
        req_rx: &mut mpsc::Receiver<Frame>,
        pri_rx: &mut mpsc::Receiver<Frame>,
        fail: &OnceLock<String>,
    ) -> std::io::Result<()> {
        let mut w = BufWriter::with_capacity(BATCH_BYTES, writer);
        let (mut batch, mut dp, mut dr) = (Vec::with_capacity(REQUEST_CAPACITY), None, None);
        let res: std::io::Result<()> = async {
            loop {
                let mut bytes = 0;
                while batch.len() < REQUEST_CAPACITY && bytes < BATCH_BYTES {
                    let (frame, slot) = tokio::select! {
                        biased;
                        Some(f) = next_in(pri_rx, &mut dp) => (f, &mut dp),
                        Some(f) = next_in(req_rx, &mut dr) => (f, &mut dr),
                        () = std::future::ready(()), if !batch.is_empty() => break,
                        else => return Ok(()),
                    };
                    if bytes != 0 && frame.0.len() > BATCH_BYTES - bytes {
                        *slot = Some(frame);
                        break;
                    }
                    if frame.1.as_ref().is_some_and(oneshot::Sender::is_closed) {
                        continue;
                    }
                    bytes += frame.0.len();
                    batch.push(frame.1);
                    w.write_all(&frame.0).await?;
                }
                w.flush().await?;
                for tx in batch.drain(..).flatten() {
                    let _ = tx.send(());
                }
            }
        }
        .await;
        if let Err(e) = &res {
            let _ = fail.set(e.to_string());
        }
        res
    }
}

pub trait RpcError: From<codec::FrameError> + Clone + Send + Sync + 'static {
    fn overloaded() -> Self;
    fn timeout(method: &str) -> Self;
    fn oversized(limit: usize) -> Self;
    fn empty_command() -> Self;
    fn missing_pipe(pipe: &'static str) -> Self;
    fn rpc(code: i64, message: String, data: Option<Value>) -> Self;
}

pub struct ChildReaper {
    io_tasks: Option<TaskTracker>,
    child: StdMutex<Option<GroupChild>>,
}

impl ChildReaper {
    fn new(child: GroupChild) -> Self {
        Self {
            io_tasks: io_tasks::current(),
            child: StdMutex::new(Some(child)),
        }
    }
    pub(crate) fn pid(&self) -> Option<u32> {
        lock(&self.child).as_ref().and_then(GroupChild::id)
    }
    pub(crate) fn take(&self) -> Option<GroupChild> {
        lock(&self.child).take()
    }
    pub(crate) fn kill_now(&self) {
        if let Some(c) = lock(&self.child).as_mut() {
            let _ = c.kill_group();
        }
    }
    pub(crate) fn drop_reap<F: Future<Output = ()> + Send + 'static>(
        &self,
        f: impl FnOnce(GroupChild) -> F,
    ) {
        self.kill_now();
        if let Some(c) = self.take()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            io_tasks::spawn_in(self.io_tasks.clone(), f(c));
        }
    }
}

static CHILD_GROUPS: StdMutex<BTreeSet<libc::pid_t>> = StdMutex::new(BTreeSet::new());

pub struct GroupChild(Child, #[cfg(target_os = "macos")] AtomicBool);

impl GroupChild {
    pub fn spawn(cmd: &mut Command) -> std::io::Result<Self> {
        let mut groups = lock(&CHILD_GROUPS);
        // SAFETY: the hook uses only async-signal-safe operations before exec.
        unsafe {
            cmd.pre_exec(|| {
                // Start a new process group and detach from the controlling terminal.
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.kill_on_drop(true).spawn()?;
        let Some(pid) = child.id() else {
            unreachable!("a newly spawned child has a PID");
        };
        groups.insert(pid as libc::pid_t);
        Ok(Self(
            child,
            #[cfg(target_os = "macos")]
            AtomicBool::new(false),
        ))
    }

    fn id(&self) -> Option<u32> {
        self.0.id()
    }

    pub fn take_stdio(&mut self) -> (Option<ChildStdout>, Option<ChildStdin>) {
        (self.0.stdout.take(), self.0.stdin.take())
    }

    pub fn kill_group(&self) -> std::io::Result<()> {
        let Some(pid) = self.id() else {
            return Ok(());
        };
        let result = kill_group(pid as libc::pid_t);
        // On Darwin a second killpg can report EPERM for a dying group
        // between stop_now and terminate. Never mask a first signal failure.
        #[cfg(target_os = "macos")]
        match &result {
            Ok(()) => self.1.store(true, Ordering::Relaxed),
            Err(e) if e.raw_os_error() == Some(libc::EPERM) && self.1.load(Ordering::Relaxed) => {
                return Ok(());
            }
            Err(_) => {}
        }
        result
    }

    pub async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        let Some(pid) = self.id() else {
            return self.0.wait().await;
        };
        let mut wait = std::pin::pin!(self.0.wait());
        poll_fn(|cx| {
            // Serialize reaping and removal so a forced exit cannot signal a reused PGID.
            let mut groups = lock(&CHILD_GROUPS);
            let result = wait.as_mut().poll(cx);
            if let std::task::Poll::Ready(Ok(_)) = result {
                groups.remove(&(pid as libc::pid_t));
            }
            result
        })
        .await
    }
}

impl Drop for GroupChild {
    fn drop(&mut self) {
        if let Some(pid) = self.id() {
            let mut groups = lock(&CHILD_GROUPS);
            let _ = self.kill_group();
            groups.remove(&(pid as libc::pid_t));
        }
    }
}

pub fn exit_with_child_cleanup(code: i32) -> ! {
    // Hold the lock through exit to prevent another child from spawning after cleanup.
    let groups = lock(&CHILD_GROUPS);
    for &pgid in groups.iter() {
        let _ = kill_group(pgid);
    }
    std::process::exit(code);
}

fn kill_group(pgid: libc::pid_t) -> std::io::Result<()> {
    // SAFETY: killpg only sends a signal; it has no memory-safety preconditions.
    if unsafe { libc::killpg(pgid, libc::SIGKILL) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

pub fn spawn_child<E: RpcError>(
    command: &[String],
    cwd: Option<&Path>,
    env: Option<&BTreeMap<String, String>>,
    clear_env: bool,
    inherit_stderr: bool,
) -> Result<(ChildReaper, ChildStdout, ChildStdin), E> {
    let (prog, args) = command.split_first().ok_or_else(E::empty_command)?;
    let mut cmd = Command::new(prog);
    if clear_env {
        cmd.env_clear();
    }
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(if inherit_stderr {
            Stdio::inherit()
        } else {
            Stdio::null()
        });
    if let Some(env) = env {
        cmd.envs(env);
    }
    if let Some(cwd) = cwd {
        cmd.current_dir(cwd);
    }
    let mut child =
        GroupChild::spawn(&mut cmd).map_err(|e| codec::FrameError::Io(e.to_string()))?;
    let (stdout, stdin) = child.take_stdio();
    Ok((
        ChildReaper::new(child),
        stdout.ok_or_else(|| E::missing_pipe("stdout"))?,
        stdin.ok_or_else(|| E::missing_pipe("stdin"))?,
    ))
}

pub(crate) fn response_result<E: RpcError>(r: JsonRpcResponse, null_ok: bool) -> Result<Value, E> {
    match (r.result, r.error) {
        (Some(v), None) => Ok(v),
        (Some(v), Some(_)) if null_ok => Ok(v),
        (_, Some(e)) => Err(E::rpc(e.code, e.message, e.data)),
        (None, None) if null_ok => Ok(Value::Null),
        (None, None) => Err(codec::FrameError::Closed.into()),
    }
}

pub(crate) type SpawnedHandler = Pin<Box<dyn Future<Output = ()> + Send>>;

type CloseHook<E> = Arc<StdMutex<Option<Box<dyn FnOnce(&E) + Send>>>>;

#[derive(Clone)]
pub(crate) struct Closer<E> {
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) token: CancellationToken,
    pub(crate) pending: Arc<rpc::PendingReplies<Result<Value, E>>>,
    on_close: CloseHook<E>,
}

impl<E: RpcError> Closer<E> {
    pub(crate) fn close(&self, err: E) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            if let Some(cb) = lock(&self.on_close).take() {
                cb(&err);
            }
            self.pending.close(Err(err));
            self.token.cancel();
        }
    }
    pub(crate) fn complete(&self, r: JsonRpcResponse, null_ok: bool) {
        if let Some(tx) = self.pending.take(r.id) {
            let _ = tx.send(response_result(r, null_ok));
        }
    }
}

pub(crate) struct StdioTransport<E> {
    pub(crate) writer: writer::WriterLane,
    next_id: AtomicU64,
    pub(crate) admission: rpc::RequestAdmission,
    pub(crate) closer: Closer<E>,
    notification_limit: Arc<AtomicUsize>,
    pub(crate) tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl<E> Drop for StdioTransport<E> {
    fn drop(&mut self) {
        self.closer.token.cancel();
    }
}

impl<E: RpcError> StdioTransport<E> {
    pub(crate) fn new<
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
        F,
    >(
        reader: R,
        writer: W,
        on_line: F,
    ) -> Arc<Self>
    where
        F: FnMut(&[u8], &writer::WriterLane, &Closer<E>) -> Result<Option<SpawnedHandler>, E>
            + Send
            + 'static,
    {
        Self::new_with_on_close(reader, writer, on_line, |_| {})
    }

    pub(crate) fn new_with_on_close<
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
        F,
        C,
    >(
        reader: R,
        writer: W,
        mut on_line: F,
        on_close: C,
    ) -> Arc<Self>
    where
        F: FnMut(&[u8], &writer::WriterLane, &Closer<E>) -> Result<Option<SpawnedHandler>, E>
            + Send
            + 'static,
        C: FnOnce(&E) + Send + 'static,
    {
        let closer = Closer {
            closed: Arc::default(),
            token: CancellationToken::new(),
            pending: Arc::default(),
            on_close: Arc::new(StdMutex::new(Some(Box::new(on_close)))),
        };
        let notification_limit = Arc::new(AtomicUsize::new(codec::MAX_LINE_BYTES));
        let notif_limit = Arc::clone(&notification_limit);
        let (c, rc) = (closer.clone(), closer.clone());
        let (writer, pri, wt) =
            writer::spawn(writer, closer.token.clone(), move |e| c.close(e.into()));
        let rt = io_tasks::spawn(async move {
            let (p, mut reqs, mut r, mut buf) = (
                &rc.pending,
                JoinSet::new(),
                BufReader::new(reader),
                Vec::new(),
            );
            let reject_over = |id: Option<u64>, lim: usize| -> Option<E> {
                match id {
                    Some(req_id) => {
                        let lim = p.reply_limit(req_id);
                        if let Some(tx) = p.take(req_id) {
                            let _ = tx.send(Err(E::oversized(lim)));
                        }
                        None
                    }
                    // Unroutable oversized frame (e.g. child notification with no JSON-RPC id):
                    // closing the transport fails active streams explicitly rather than silently
                    // dropping a notification and letting a later stream_end look successful.
                    None => Some(E::oversized(lim)),
                }
            };
            let err = loop {
                while reqs.try_join_next().is_some() {}
                let next = tokio::select! {
                    biased;
                    () = rc.token.cancelled() => break codec::FrameError::Closed.into(),
                    n = codec::read_line_with_limit(&mut r, &mut buf, || {
                        p.max_reply_limit().max(notif_limit.load(Ordering::Relaxed))
                    }) => n,
                };
                match next {
                    Ok(0) => break codec::FrameError::Closed.into(),
                    Ok(sz) if sz > codec::MAX_LINE_BYTES => {
                        let id = codec::response_id(&buf);
                        let allowed = id.map_or_else(
                            || notif_limit.load(Ordering::Relaxed),
                            |id| p.reply_limit(id),
                        );
                        if sz > allowed {
                            if let Some(fatal) = reject_over(id, allowed) {
                                break fatal;
                            }
                            buf.clear();
                            buf.shrink_to_fit();
                            continue;
                        }
                    }
                    Ok(_) => {}
                    Err(codec::FrameError::OversizedLine { id, limit }) => {
                        if let Some(fatal) = reject_over(id, limit) {
                            break fatal;
                        }
                        continue;
                    }
                    Err(e) => break e.into(),
                }
                let handled = on_line(buf.trim_ascii_end(), &pri, &rc);
                if buf.capacity() > codec::MAX_LINE_BYTES {
                    buf.clear();
                    buf.shrink_to_fit();
                }
                match handled {
                    Ok(Some(fut)) => {
                        reqs.spawn(fut);
                    }
                    Ok(None) => {}
                    Err(e) => break e,
                }
            };
            rc.close(err);
            reqs.abort_all();
            while reqs.join_next().await.is_some() {}
        });
        Arc::new(Self {
            writer,
            next_id: AtomicU64::new(1),
            admission: Default::default(),
            closer,
            notification_limit,
            tasks: Mutex::new(vec![rt, wt]),
        })
    }

    pub(crate) fn raise_notification_limit(&self, limit: usize) {
        self.notification_limit.fetch_max(limit, Ordering::Relaxed);
    }

    pub(crate) async fn shutdown(&self) {
        self.closer.close(codec::FrameError::Closed.into());
        let mut tasks = self.tasks.lock().await;
        while let Some(t) = tasks.last_mut() {
            let _ = t.await;
            tasks.pop();
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closer.closed.load(Ordering::SeqCst)
    }

    pub(crate) async fn request_once(
        &self,
        method: &str,
        params: Value,
        req_lim: usize,
        rep_lim: usize,
    ) -> Result<Value, E> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        let _p = self
            .closer
            .pending
            .register_with_limit(id, tx, rep_lim)
            .ok_or(codec::FrameError::Closed)?;
        self.writer
            .request(
                &JsonRpcRequest::new(id, method, params),
                rx,
                req_lim,
                Into::into,
            )
            .await
    }

    pub(crate) async fn call_with_limit(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        limit: usize,
        wait: bool,
    ) -> Result<Value, E> {
        self.call_with_limits(method, params, timeout, limit, limit, wait)
            .await
    }

    pub(crate) async fn call_with_limits(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
        req_limit: usize,
        rep_limit: usize,
        wait: bool,
    ) -> Result<Value, E> {
        let _p = if wait {
            let tok = self.closer.token.clone();
            Some(tokio::select! {
                biased;
                () = tok.cancelled() => return Err(codec::FrameError::Closed.into()),
                p = self.admission.wait() => p,
            })
        } else {
            if self.is_closed() {
                return Err(codec::FrameError::Closed.into());
            }
            self.admission
                .try_acquire(method)
                .map_err(|_| E::overloaded())?
        };
        tokio::time::timeout(
            timeout,
            self.request_once(method, params, req_limit, rep_limit),
        )
        .await
        .unwrap_or_else(|_| {
            if matches!(method, rpc::METHOD_INITIALIZE | rpc::METHOD_SHUTDOWN) {
                self.closer.close(codec::FrameError::Closed.into());
            }
            Err(E::timeout(method))
        })
    }

    pub(crate) async fn notify(&self, method: &str, params: Value) -> Result<(), E> {
        if self.is_closed() {
            return Err(codec::FrameError::Closed.into());
        }
        self.writer
            .send(&JsonRpcNotification::new(method, params))
            .await
            .map_err(Into::into)
    }

    pub(crate) fn try_notify(&self, method: &str, params: Value) -> Result<(), codec::FrameError> {
        if self.is_closed() {
            return Err(codec::FrameError::Closed);
        }
        self.writer
            .try_reply(&JsonRpcNotification::new(method, params))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::writer::{BATCH_BYTES, spawn};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, BufReader};
    use tokio_util::sync::CancellationToken;

    #[cfg(unix)]
    #[tokio::test]
    async fn group_child_detaches_from_controlling_terminal() {
        use std::fs::File;
        use std::io;
        use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
        use std::os::unix::process::ExitStatusExt as _;
        use std::process::Stdio;
        use std::time::Duration;

        use tokio::process::Command;
        use tokio::time::timeout;

        const MODE: &str = "HYA_TEST_GROUP_CHILD_PTY";
        const TEST: &str =
            "plugin::child_io::tests::group_child_detaches_from_controlling_terminal";
        const TIMEOUT: Duration = Duration::from_secs(5);
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", TEST, "--nocapture"])
            .kill_on_drop(true);

        match std::env::var(MODE).as_deref() {
            Ok("probe") => {
                assert_eq!(
                    File::open("/dev/tty").unwrap_err().raw_os_error(),
                    Some(libc::ENXIO)
                );
                println!("tty detached");
                std::future::pending::<()>().await;
            }
            Ok("session") => {
                assert!(File::open("/dev/tty").is_ok(), "PTY must be controlling");
                cmd.env(MODE, "probe").stdout(Stdio::piped());
                let mut child = super::GroupChild::spawn(&mut cmd).unwrap();
                let pid = child.id().unwrap() as libc::pid_t;
                // SAFETY: pid is the live child we just spawned.
                assert_eq!(unsafe { libc::getpgid(pid) }, pid);
                let mut lines = BufReader::new(child.take_stdio().0.unwrap()).lines();
                timeout(TIMEOUT, async {
                    while let Some(line) = lines.next_line().await.unwrap() {
                        if line == "tty detached" {
                            return;
                        }
                    }
                    panic!("child did not confirm it had no controlling terminal");
                })
                .await
                .unwrap();
                child.kill_group().unwrap();
                let status = timeout(TIMEOUT, child.wait()).await.unwrap().unwrap();
                assert_eq!(status.signal(), Some(libc::SIGKILL));
            }
            _ => {
                let (mut master, mut slave) = (-1, -1);
                // SAFETY: both out pointers are valid and the optional arguments are null.
                assert_eq!(
                    unsafe {
                        libc::openpty(
                            &raw mut master,
                            &raw mut slave,
                            std::ptr::null_mut(),
                            std::ptr::null_mut::<libc::termios>() as _,
                            std::ptr::null_mut::<libc::winsize>() as _,
                        )
                    },
                    0
                );
                // SAFETY: openpty returned two fresh file descriptors.
                let (master, slave) =
                    unsafe { (OwnedFd::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
                for fd in [&master, &slave] {
                    // SAFETY: both file descriptors are open.
                    assert_eq!(
                        unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) },
                        0
                    );
                }
                cmd.env(MODE, "session").stdin(Stdio::from(slave));
                // SAFETY: the hook uses only async-signal-safe operations before exec.
                unsafe {
                    cmd.pre_exec(|| {
                        #[allow(clippy::useless_conversion)]
                        if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY.into(), 0) == -1 {
                            return Err(io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
                let mut session = cmd.spawn().unwrap();
                assert!(
                    timeout(3 * TIMEOUT, session.wait())
                        .await
                        .unwrap()
                        .unwrap()
                        .success()
                );
                drop(master);
            }
        }
    }

    struct FlushCount(Arc<AtomicUsize>);
    impl AsyncWrite for FlushCount {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            b: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(b.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn writer_batching_and_priority_overtake() {
        let flushes = Arc::new(AtomicUsize::new(0));
        let (req, pri, task) = spawn(FlushCount(flushes.clone()), CancellationToken::new(), |e| {
            panic!("{e}")
        });
        let (a, b, c) = tokio::join!(req.send(&1), req.send(&2), pri.send(&3));
        a.unwrap();
        b.unwrap();
        c.unwrap();
        assert_eq!(flushes.load(Ordering::Relaxed), 1);
        drop((req, pri));
        task.await.unwrap();

        let (w, peer) = tokio::io::duplex(256);
        let (req, pri, task) = spawn(w, CancellationToken::new(), |e| panic!("{e}"));
        let (first, deferred) = ("a".repeat(1024), "b".repeat(BATCH_BYTES - 512));
        let peer_fut = async {
            let mut r = BufReader::new(peer);
            assert_eq!(r.read_u8().await.unwrap(), b'"');
            pri.try_reply(&"priority").unwrap();
            let mut tail = String::new();
            r.read_line(&mut tail).await.unwrap();
            assert_eq!(tail, format!("{first}\"\n"));
            let mut lines = r.lines();
            for exp in ["priority", deferred.as_str(), "last"] {
                assert_eq!(
                    serde_json::from_str::<String>(&lines.next_line().await.unwrap().unwrap())
                        .unwrap(),
                    exp
                );
            }
        };
        let (a, b, c, ()) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(
                req.send(&first),
                req.send(&deferred),
                req.send(&"last"),
                peer_fut
            )
        })
        .await
        .unwrap();
        a.unwrap();
        b.unwrap();
        c.unwrap();
        drop((req, pri));
        task.await.unwrap();
    }
}
