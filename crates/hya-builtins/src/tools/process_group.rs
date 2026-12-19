//! Unix process group supervision for Bash calls.

use super::capture::Output;
use super::process_identity::capture_marker;
#[cfg(target_os = "linux")]
use super::process_identity::{ProcStat, open_pidfd};
use super::tool_owner;
use crate::tool::ToolError;
use crate::tool::deadline::{self, RunDeadline};
use hya_domain::domain::JobEndReason;
use std::io::Read as _;
use std::os::fd::AsRawFd as _;
use std::os::unix::process::ExitStatusExt as _;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};
use std::{fs::File, io};
use tokio::io::{Interest, unix::AsyncFd};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
#[cfg(test)]
use tokio_util::task::TaskTracker;

const POLL: Duration = Duration::from_millis(15);
const MAX_BACKGROUND_POLL: Duration = Duration::from_secs(1);
#[cfg(test)]
use crate::tool::execution::with_shell_job_context;
pub enum GroupOutcome {
    Finished(ExitStatus),
    CaptureLimit,
    Stopped,
}
pub struct CaptureSummary {
    pub len: u64,
    pub capped: bool,
    pub leftover: bool,
}

struct Capture {
    pipe: AsyncFd<File>,
    output: Output,
    total: u64,
    limit: u64,
}

impl Capture {
    fn new(output: Output, limit: u64) -> io::Result<(Self, std::io::PipeWriter)> {
        let (read, write) = io::pipe()?;
        // The child needs blocking stdout/stderr. Only change the read end's flags.
        let fd = read.as_raw_fd();
        if unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
            return Err(io::Error::last_os_error());
        }
        let pipe = AsyncFd::with_interest(
            File::from(std::os::fd::OwnedFd::from(read)),
            Interest::READABLE,
        )?;
        Ok((
            Self {
                pipe,
                output,
                total: 0,
                limit,
            },
            write,
        ))
    }

    fn summary(&self) -> CaptureSummary {
        CaptureSummary {
            len: self.total.min(self.limit),
            capped: self.total > self.limit,
            leftover: false,
        }
    }

    fn record(&mut self, bytes: &[u8]) -> io::Result<()> {
        let keep = (self.limit - self.total).min(bytes.len() as u64) as usize;
        self.output.record(&bytes[..keep])?;
        self.total += bytes.len() as u64;
        Ok(())
    }

    /// Only cancellation-safe reads yield. Recording a chunk is atomic with respect to select.
    async fn drain(&mut self, buf: &mut [u8]) -> io::Result<()> {
        while self.total <= self.limit {
            let n = self
                .pipe
                .async_io(Interest::READABLE, |mut pipe| pipe.read(buf))
                .await?;
            if n == 0 {
                break;
            }
            self.record(&buf[..n])?;
        }
        Ok(())
    }

    fn finish(&mut self, buf: &mut [u8]) -> io::Result<()> {
        while self.total <= self.limit {
            // Read directly: Tokio may not have observed readiness before the leader exited.
            match self.pipe.get_ref().read(buf) {
                Ok(0) => break,
                Ok(n) => self.record(&buf[..n])?,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

enum Leader {
    Tokio(Child),
    #[cfg(target_os = "macos")]
    Native,
}

pub struct BudgetGroup(Leader, u32, bool);
impl Drop for BudgetGroup {
    fn drop(&mut self) {
        if self.2 {
            let _ = signal_group(self.1, libc::SIGKILL);
        }
        #[cfg(target_os = "macos")]
        if matches!(self.0, Leader::Native) {
            super::darwin::spawn::reap(self.1);
        }
    }
}

fn process_start_failed(error: io::Error) -> ToolError {
    use hya_domain::domain::tool_error::{FailureKind, ToolFailure};
    ToolFailure::new(
        FailureKind::Execution,
        "PROCESS_START_FAILED",
        error.to_string(),
    )
    .into()
}

impl BudgetGroup {
    fn detach(&mut self) {
        self.2 = false;
    }

    pub async fn run(
        cmd: Command,
        dl: Option<&RunDeadline>,
        cancel: &CancellationToken,
        timer: impl Future<Output = ()> + Send + 'static,
        capture: (File, u64),
    ) -> Result<(GroupOutcome, CaptureSummary), ToolError> {
        Self::run_foreground(cmd, dl, cancel, timer, (Output::File(capture.0), capture.1))
            .await
            .map(|(outcome, summary, _)| (outcome, summary))
    }

    pub(super) async fn run_foreground(
        mut cmd: Command,
        dl: Option<&RunDeadline>,
        cancel: &CancellationToken,
        timer: impl Future<Output = ()> + Send + 'static,
        (output, limit): (Output, u64),
    ) -> Result<(GroupOutcome, CaptureSummary, Output), ToolError> {
        let (shutdown, reg) = deadline::register_job(dl)?;
        if cancel.is_cancelled() {
            return Err(ToolError::Cancelled);
        }
        #[cfg(target_os = "macos")]
        let builtin_shell = matches!(output, Output::Inline(_));
        let (mut capture, write) = Capture::new(output, limit)?;
        // Descendants can reparent when the shell exits. Keep proof of the invocation.
        let marker = capture_marker();
        #[cfg(target_os = "linux")]
        let pipe_link = std::fs::read_link(format!("/proc/self/fd/{}", capture.pipe.as_raw_fd()))?;
        let _descriptor = tool_owner::mark(&mut cmd, Some(marker));
        #[cfg(target_os = "macos")]
        let scope =
            super::darwin::WriterScope::new(marker, capture.pipe.as_raw_fd(), _descriptor.clone());
        let spawn = |mut cmd: Command, write: io::PipeWriter| -> io::Result<Self> {
            #[cfg(target_os = "macos")]
            if builtin_shell && let Some(fd) = _descriptor {
                let pid =
                    super::darwin::spawn::shell(cmd.as_std(), write.as_raw_fd(), fd.as_raw_fd())?;
                return Ok(Self(Leader::Native, pid, true));
            }
            cmd.stdout(Stdio::from(write.try_clone()?))
                .stderr(Stdio::from(write));
            let child = cmd.process_group(0).spawn()?;
            let pgid = child
                .id()
                .ok_or_else(|| io::Error::other("spawned Bash has no PID"))?;
            Ok(Self(Leader::Tokio(child), pgid, true))
        };
        let g = spawn(cmd, write).map_err(process_start_failed)?;
        let pgid = g.1;
        #[cfg(target_os = "linux")]
        let scope = WriterScope::new(pgid, format!("{}-{marker}", std::process::id()), pipe_link)?;
        #[cfg(target_os = "macos")]
        let scope = scope.with_leader(pgid);
        let gcancel = cancel.child_token();
        let guard = gcancel.clone().drop_guard();
        let (reply, result) = oneshot::channel();
        let host = crate::tool::execution::shell_job_context().map(|t| t.token());
        tokio::spawn(async move {
            let tokens = (reg, host);
            let mut buf = vec![0; 64 * 1024];
            let fg = tokio::select! {
                biased;
                () = gcancel.cancelled() => Err(ToolError::Cancelled),
                () = shutdown.cancelled() => match peek_exit(pgid) {
                    Ok(Some(s)) => Ok(GroupOutcome::Finished(s)),
                    Ok(None) => Err(ToolError::Cancelled),
                    Err(e) => Err(e.into()),
                },
                s = wait_leader(pgid) => s.map(GroupOutcome::Finished).map_err(Into::into),
                () = timer => peek_exit(pgid)
                    .map(|s| s.map_or(GroupOutcome::Stopped, GroupOutcome::Finished))
                    .map_err(Into::into),
                r = async {
                    capture.drain(&mut buf).await?;
                    if capture.total <= capture.limit {
                        std::future::pending::<()>().await;
                    }
                    Ok::<_, io::Error>(())
                } => r.map(|()| GroupOutcome::CaptureLimit).map_err(Into::into),
            };
            if let Ok(GroupOutcome::Finished(status)) = fg
                && !gcancel.is_cancelled()
            {
                let fg = capture
                    .finish(&mut buf)
                    .map(|()| (GroupOutcome::Finished(status), capture.summary()))
                    .map_err(Into::into);
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                let fg = match fg {
                    #[cfg(target_os = "macos")]
                    Ok(result) if scope.finished_alone() => Ok(result),
                    Ok((outcome, mut summary)) => {
                        let scope = scope.clone();
                        tokio::task::spawn_blocking(move || scope.has_live_descendants())
                            .await
                            .map(|leftover| {
                                summary.leftover = leftover;
                                (outcome, summary)
                            })
                            .map_err(|e| io::Error::other(e).into())
                    }
                    Err(e) => Err(e),
                };
                // Keep the exited leader unreaped until the scan finishes so its group ID stays reserved.
                g.reap().await;
                let finished = fg.is_ok();
                // The pipe can stay open after the leader exits. Hand off its
                // captured prefix now and discard any later writes.
                let output = std::mem::take(&mut capture.output);
                let _ = reply.send(fg.map(|(outcome, summary)| (outcome, summary, output)));
                drop(tokens);
                if !finished {
                    return;
                }
                match capture.drain(&mut buf).await {
                    #[cfg(any(target_os = "linux", target_os = "macos"))]
                    Ok(()) if capture.summary().capped => scope.stop(false).await,
                    Ok(()) => {}
                    Err(e) => {
                        tracing::warn!(pgid, error = %e, "failed to drain detached Bash output")
                    }
                }
            } else {
                let stop = signal_group(pgid, libc::SIGKILL);
                let fg = fg.and_then(|outcome| {
                    if matches!(outcome, GroupOutcome::Stopped) {
                        capture.finish(&mut buf)?;
                    }
                    Ok(outcome)
                });
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                scope.stop(true).await;
                let summary = capture.summary();
                let output = std::mem::take(&mut capture.output);
                drop(capture);
                let stop = match stop {
                    Ok(_) => wait_for_group_stop(pgid).await,
                    Err(e) => Err(e),
                };
                // A killed child may remain stuck in uninterruptible sleep.
                drop(tokens);
                let _ = reply.send(fg.and_then(|outcome| {
                    stop?;
                    Ok((outcome, summary, output))
                }));
                g.reap().await;
            }
        });
        let outcome = result.await.map_err(io::Error::other)?;
        if cancel.is_cancelled() {
            return Err(ToolError::Cancelled);
        }
        guard.disarm();
        outcome
    }

    /// Start `cmd` as a supervised background job. `cmd` must lead a new
    /// process group (`process_group(0)` or a new session).
    ///
    /// The job holds no step reservation or capture token: the call returns
    /// at once. Supervision ends when the group exits, `stop` is cancelled,
    /// run shutdown cancels background jobs, the run's time budget ends, or
    /// `lifetime` passes. Service jobs are exempt from run shutdown and the
    /// budget and can outlive the supervisor. `done` resolves with the shell's
    /// exit code (`128 + signal` for a signal) and the end reason.
    pub fn spawn_background(
        mut cmd: Command,
        dl: Option<&RunDeadline>,
        stop: CancellationToken,
        lifetime: Option<Duration>,
        service: bool,
    ) -> Result<(u32, oneshot::Receiver<crate::tool::jobs::JobEnd>), ToolError> {
        let now = tokio::time::Instant::now();
        let (shutdown, reg, end) = if service {
            cmd.env_remove(tool_owner::OWNER_ENV)
                .env_remove(tool_owner::CAPTURE_SCOPE_ENV);
            (CancellationToken::new(), None, None)
        } else {
            let (shutdown, reg) = deadline::register_job(dl)?;
            tool_owner::mark(&mut cmd, None);
            (shutdown, Some(reg), dl.map(|d| now + d.remaining()))
        };
        let child = cmd.spawn().map_err(process_start_failed)?;
        let pgid = child
            .id()
            .ok_or_else(|| io::Error::other("spawned Bash has no PID"))?;
        let mut g = Self(Leader::Tokio(child), pgid, !service);
        let life = lifetime.map(|l| now + l);
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _reg = reg;
            let out = tokio::select! {
                biased;
                () = stop.cancelled() => Err(JobEndReason::Stopped),
                () = shutdown.cancelled() => Err(JobEndReason::Shutdown),
                () = async { match end { Some(e) => tokio::time::sleep_until(e).await, None => std::future::pending().await } } => Err(JobEndReason::Budget),
                () = async { match life { Some(e) => tokio::time::sleep_until(e).await, None => std::future::pending().await } } => Err(JobEndReason::TimedOut),
                s = async {
                    let s = match &mut g.0 {
                        Leader::Tokio(child) => child.wait().await?,
                        #[cfg(target_os = "macos")]
                        Leader::Native => return Err(io::Error::other("native foreground shell in background job")),
                    };
                    // Members can outlive the shell for hours, and each check scans /proc.
                    let mut poll = POLL;
                    while signal_group(pgid, 0)? && tokio::task::spawn_blocking(move || group_live(pgid)).await.map_err(io::Error::other)? {
                        tokio::time::sleep(poll).await;
                        poll = (poll * 2).min(MAX_BACKGROUND_POLL);
                    }
                    Ok::<_, io::Error>(s)
                } => Ok(s),
            };
            let res = match out {
                Ok(Ok(s)) => {
                    g.detach();
                    (
                        s.code().or_else(|| s.signal().map(|n| 128 + n)),
                        JobEndReason::Exited,
                    )
                }
                Ok(Err(_)) => {
                    g.detach();
                    (None, JobEndReason::Lost)
                }
                Err(reason) => {
                    let _ = g.stop().await;
                    (Some(128 + libc::SIGKILL), reason)
                }
            };
            let _ = tx.send(res);
        });
        Ok((pgid, rx))
    }

    async fn reap(mut self) {
        self.detach();
        match &mut self.0 {
            Leader::Tokio(child) => {
                let _ = child.wait().await;
            }
            #[cfg(target_os = "macos")]
            Leader::Native => {} // Reaped in Drop.
        }
    }

    async fn stop(self) -> io::Result<()> {
        let pgid = self.1;
        if signal_group(pgid, libc::SIGTERM)? {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        signal_group(pgid, libc::SIGKILL)?;
        let stopped = wait_for_group_stop(pgid).await;
        self.reap().await;
        stopped
    }
}

async fn wait_for_group_stop(pgid: u32) -> io::Result<()> {
    tokio::task::spawn_blocking(move || {
        let until = Instant::now() + Duration::from_secs(2);
        while group_live(pgid) {
            if Instant::now() >= until {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Bash processes still present after SIGKILL",
                ));
            }
            // Catch children forked concurrently with the first signal.
            signal_group(pgid, libc::SIGKILL)?;
            std::thread::sleep(POLL);
        }
        Ok(())
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(target_os = "linux")]
#[derive(Clone)]
struct WriterScope {
    leader: u32,
    start: u64,
    marker: String,
    /// The capture pipe's `/proc/<pid>/fd` link target, `pipe:[<inode>]`.
    pipe: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl WriterScope {
    fn new(leader: u32, marker: String, pipe: std::path::PathBuf) -> io::Result<Self> {
        let start = ProcStat::read(&proc_path(leader))
            .ok_or_else(|| io::Error::other("cannot read Bash leader's start time"))?
            .start;
        Ok(Self {
            leader,
            start,
            marker: format!("{}={marker}", tool_owner::CAPTURE_SCOPE_ENV),
            pipe,
        })
    }

    fn has_live_descendants(&self) -> bool {
        use std::os::unix::fs::MetadataExt as _;
        use tool_owner::tracked::{EnvReader, Identity, Owner, PF_EXITING};

        let Some(me) = Identity::current() else {
            return false;
        };
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return false;
        };
        let mut env = EnvReader::default();
        entries.flatten().any(|entry| {
            let path = entry.path();
            entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
                .is_some_and(|pid| pid != me.owner.pid)
                && entry.metadata().is_ok_and(|m| m.uid() == me.uid)
                && ProcStat::read(&path).is_some_and(|s| {
                    s.live
                        && s.start >= self.start
                        && s.flags & PF_EXITING == 0
                        // Group membership survives exec even when /proc/<pid>/environ races it.
                        && (s.group == self.leader
                            || env.read(&path).is_some_and(|vars| {
                                Owner::in_environ(&vars) == Some(me.owner)
                                    && vars.split(|&b| b == 0).any(|v| v == self.marker.as_bytes())
                            }))
                })
        })
    }

    async fn stop(self, leader_unreaped: bool) {
        let pgid = self.leader;
        let result = tokio::task::spawn_blocking(move || self.scan(leader_unreaped)).await;
        if let Err(e) = result.map_err(io::Error::other).and_then(|r| r) {
            tracing::warn!(pgid, error = %e, "failed to scan Bash pipe holders");
        }
    }

    fn scan(&self, leader_unreaped: bool) -> io::Result<()> {
        use std::fs;
        for entry in fs::read_dir("/proc")?.flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
            else {
                continue;
            };
            if pid == std::process::id() {
                continue;
            }
            let path = entry.path();
            let Some(stat) = ProcStat::read(&path) else {
                continue;
            };
            if stat.start < self.start || !stat.live {
                continue;
            }
            // Unreadable or exited writers lose access when the reader closes.
            let Ok(fds) = fs::read_dir(path.join("fd")) else {
                continue;
            };
            let Some(fd) = fds
                .flatten()
                .map(|fd| fd.path())
                .find(|p| self.holds_pipe(p))
            else {
                continue;
            };
            if let Err(e) = kill_capture_holder(pid, || {
                let Some(now) = ProcStat::read(&path) else {
                    return false;
                };
                now.start == stat.start
                    && self.holds_pipe(&fd)
                    && ((leader_unreaped && self.has_ancestry(pid, now.parent))
                        || fs::read(path.join("environ")).is_ok_and(|env| {
                            env.split(|&b| b == 0)
                                .any(|var| var == self.marker.as_bytes())
                        }))
            }) {
                tracing::warn!(pid, error = %e, "failed to signal Bash pipe holder");
            }
        }
        Ok(())
    }

    // Unlike stat(2), readlink(2) on a /proc fd link never enters the file's
    // filesystem, so files on a stalled FUSE or NFS mount cannot block the scan.
    fn holds_pipe(&self, fd: &std::path::Path) -> bool {
        std::fs::read_link(fd).is_ok_and(|target| target == self.pipe)
    }

    // Only walk to the numeric leader PID while its child handle pins that identity.
    fn has_ancestry(&self, pid: u32, mut parent: u32) -> bool {
        if pid == self.leader {
            return true;
        }
        while parent > 1 {
            let Some(stat) = ProcStat::read(&proc_path(parent)) else {
                break;
            };
            if stat.start < self.start {
                break;
            }
            if parent == self.leader {
                return true;
            }
            parent = stat.parent;
        }
        false
    }
}

#[cfg(target_os = "linux")]
fn proc_path(pid: u32) -> std::path::PathBuf {
    format!("/proc/{pid}").into()
}

#[cfg(target_os = "linux")]
fn kill_capture_holder(pid: u32, still_holds_capture: impl FnOnce() -> bool) -> io::Result<()> {
    let pidfd = match open_pidfd(pid) {
        Ok(fd) => fd,
        Err(e) if e.raw_os_error() == Some(libc::ESRCH) => return Ok(()),
        Err(e) => return Err(e),
    };
    // Pin the PID before rechecking the fd so a recycled PID cannot receive the signal.
    if still_holds_capture()
        && unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                pidfd.as_raw_fd(),
                libc::SIGKILL,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        } < 0
    {
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ESRCH) {
            return Err(e);
        }
    }
    Ok(())
}

async fn wait_leader(pgid: u32) -> io::Result<ExitStatus> {
    #[cfg(target_os = "macos")]
    if let Ok(queue) = super::darwin::exit_queue(pgid)
        && let Ok(fd) = AsyncFd::with_interest(queue, Interest::READABLE)
        && peek_exit(pgid)?.is_none()
    {
        let _ready = fd.readable().await?;
    }
    #[cfg(target_os = "linux")]
    let afd = open_pidfd(pgid).ok().and_then(|fd| {
        tokio::io::unix::AsyncFd::with_interest(fd, tokio::io::Interest::READABLE).ok()
    });
    loop {
        if let Some(s) = peek_exit(pgid)? {
            return Ok(s);
        }
        #[cfg(target_os = "linux")]
        if let Some(ref fd) = afd {
            let mut g = fd.readable().await?;
            if let Some(s) = peek_exit(pgid)? {
                return Ok(s);
            }
            g.clear_ready();
            continue;
        }
        tokio::time::sleep(POLL).await;
    }
}

fn signal_group(pgid: u32, sig: libc::c_int) -> io::Result<bool> {
    let pgid = libc::pid_t::try_from(pgid)
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid Bash process group"))?;
    if unsafe { libc::killpg(pgid, sig) } == 0 {
        return Ok(true);
    }
    let e = io::Error::last_os_error();
    match e.raw_os_error() {
        // Darwin reports EPERM when only an unreaped group leader remains.
        #[cfg(target_os = "macos")]
        Some(libc::EPERM) if !group_live(pgid as u32) => Ok(false),
        Some(libc::EPERM) if sig == 0 => Ok(true),
        Some(libc::ESRCH) => Ok(false),
        _ => Err(e),
    }
}

fn peek_exit(pgid: u32) -> io::Result<Option<ExitStatus>> {
    let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
    let flags = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
    while unsafe { libc::waitid(libc::P_PID, pgid as libc::id_t, &mut info, flags) } < 0 {
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
    if info.si_signo != libc::SIGCHLD {
        return Ok(None);
    }
    let st = unsafe { info.si_status() };
    Ok(Some(ExitStatus::from_raw(match info.si_code {
        libc::CLD_EXITED => (st & 0xff) << 8,
        libc::CLD_KILLED => st & 0x7f,
        libc::CLD_DUMPED => (st & 0x7f) | 0x80,
        _ => st,
    })))
}

fn group_live(pgid: u32) -> bool {
    #[cfg(target_os = "macos")]
    {
        super::darwin::group_live(pgid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        peek_exit(pgid).ok().flatten().is_none()
    }
    #[cfg(target_os = "linux")]
    std::fs::read_dir("/proc")
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .any(|e| {
            let p = e.path();
            ProcStat::read(&p).is_some_and(|stat| {
                stat.group == pgid
                    && (stat.live
                        || std::fs::read_dir(p.join("task"))
                            .ok()
                            .into_iter()
                            .flatten()
                            .flatten()
                            .any(|t| ProcStat::read(&t.path()).is_some_and(|stat| stat.live)))
            })
        })
}

#[cfg(test)]
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn writer_scope_matches_only_its_pipe() {
        use std::os::unix::fs::MetadataExt as _;
        let fd_path = |fd: i32| std::path::PathBuf::from(format!("/proc/self/fd/{fd}"));
        let (read, write) = io::pipe().unwrap();
        let (other, _other_write) = io::pipe().unwrap();
        let file = tempfile::tempfile().unwrap();
        let scope = WriterScope {
            leader: 0,
            start: 0,
            marker: String::new(),
            pipe: std::fs::read_link(fd_path(read.as_raw_fd())).unwrap(),
        };
        let ino = std::fs::metadata(fd_path(read.as_raw_fd())).unwrap().ino();
        assert_eq!(
            scope.pipe,
            std::path::PathBuf::from(format!("pipe:[{ino}]"))
        );
        assert!(scope.holds_pipe(&fd_path(write.as_raw_fd())));
        assert!(!scope.holds_pipe(&fd_path(other.as_raw_fd())));
        assert!(!scope.holds_pipe(&fd_path(file.as_raw_fd())));
    }

    #[tokio::test]
    async fn foreground_scan_finds_a_group_member_without_an_environment_marker() {
        let child = Command::new("sh")
            .args(["-c", "sleep 30 &"])
            .env_clear()
            .process_group(0)
            .spawn()
            .unwrap();
        let pgid = child.id().unwrap();
        let group = BudgetGroup(Leader::Tokio(child), pgid, true);
        #[cfg(target_os = "linux")]
        let scope = WriterScope::new(pgid, "missing".into(), Default::default()).unwrap();
        #[cfg(target_os = "macos")]
        let scope = super::super::darwin::WriterScope::new(0, -1, None).with_leader(pgid);

        assert!(wait_leader(pgid).await.unwrap().success());
        let found = scope.has_live_descendants();
        group.stop().await.unwrap();
        assert!(found, "the foreground group still has a live child");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn native_shell_preserves_script_stdio_and_environment() {
        let dir = tempfile::tempdir().unwrap();
        for shell in ["/bin/bash", "sh"] {
            let mut cmd = Command::new(shell);
            let script = r#"printf '%s\n' "$0" "$PYTHONUNBUFFERED"
test ! -t 0 && ! read -r unused || exit 1
test -n "$HYA_TOOL_OWNER" && test -n "$HYA_CAPTURE_SCOPE" || exit 2
printf 'stderr\n' >&2
printf '%s' "$BASH_EXECUTION_STRING" >script
exit 17"#;
            cmd.current_dir(dir.path())
                .env("PYTHONUNBUFFERED", "1")
                .args(["-c", script]);
            let (outcome, summary, output) = BudgetGroup::run_foreground(
                cmd,
                None,
                &CancellationToken::new(),
                tokio::time::sleep(Duration::from_secs(5)),
                (Output::Inline(Vec::new()), 1024),
            )
            .await
            .unwrap();
            assert!(matches!(outcome, GroupOutcome::Finished(s) if s.code() == Some(17)));
            assert!(!summary.leftover);
            assert!(
                matches!(output, Output::Inline(bytes) if bytes == format!("{shell}\n1\nstderr\n").as_bytes())
            );
            if shell == "/bin/bash" {
                assert_eq!(
                    std::fs::read_to_string(dir.path().join("script")).unwrap(),
                    script
                );
            }
        }
    }

    #[tokio::test]
    #[ignore = "manual foreground Bash latency measurement"]
    async fn foreground_shell_latency() {
        let mut samples = Vec::new();
        for _ in 0..50 {
            let mut cmd = Command::new("bash");
            cmd.args(["-c", "true"]);
            let now = Instant::now();
            let (outcome, summary, _) = BudgetGroup::run_foreground(
                cmd,
                None,
                &CancellationToken::new(),
                tokio::time::sleep(Duration::from_secs(5)),
                (Output::Inline(Vec::new()), 1024),
            )
            .await
            .unwrap();
            samples.push(now.elapsed());
            assert!(matches!(outcome, GroupOutcome::Finished(s) if s.success()));
            assert!(!summary.leftover);
        }
        samples.sort();
        eprintln!(
            "50 foreground calls: p50 {:?}, p95 {:?}",
            samples[24], samples[47]
        );
    }

    #[tokio::test]
    async fn background_job_ends_when_its_last_group_member_exits() {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "sleep 0.5 &"]).process_group(0);
        let started = Instant::now();
        let (pgid, done) = BudgetGroup::spawn_background(
            cmd,
            None,
            CancellationToken::new(),
            Some(Duration::from_secs(30)),
            true,
        )
        .unwrap();
        let end = tokio::time::timeout(Duration::from_secs(10), done)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(end, (Some(0), JobEndReason::Exited)));
        assert!(started.elapsed() >= Duration::from_millis(500));
        assert!(!group_live(pgid));
    }

    #[tokio::test]
    async fn budget_group_handles_exit_and_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut cmd = Command::new("sh");
        cmd.current_dir(root).args(["-c", "echo hi > out"]);
        let jobs = TaskTracker::new();
        let out = with_shell_job_context(
            jobs.clone(),
            BudgetGroup::run(
                cmd,
                None,
                &CancellationToken::new(),
                tokio::time::sleep(Duration::from_secs(5)),
                (tempfile::tempfile().unwrap(), 1024),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(out.0, GroupOutcome::Finished(s) if s.success()));
        jobs.close();
        jobs.wait().await;

        let mut cmd = Command::new("sh");
        cmd.current_dir(root)
            .args(["-c", "sleep 60 & echo $$ > pgid; wait"]);
        let cancel = CancellationToken::new();
        let timeout = Duration::from_secs(30);
        let group = BudgetGroup::run(
            cmd,
            None,
            &cancel,
            tokio::time::sleep(timeout),
            (tempfile::tempfile().unwrap(), 1024),
        );
        let started = async {
            let pid_file = root.join("pgid");
            let pgid = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok(pid) = std::fs::read_to_string(&pid_file)
                        && let Ok(pgid) = pid.trim().parse()
                    {
                        break pgid;
                    }
                    tokio::time::sleep(POLL).await;
                }
            })
            .await
            .unwrap();
            tokio::time::pause();
            tokio::time::advance(timeout).await;
            tokio::time::resume();
            pgid
        };
        let (outcome, pgid) = tokio::join!(group, started);
        assert!(matches!(outcome.unwrap().0, GroupOutcome::Stopped));
        assert!(!group_live(pgid));
        // The stop path replies before awaiting the leader. Give that task a
        // chance to reap it, and require ECHILD rather than any waitid error.
        let err = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Err(err) = peek_exit(pgid) {
                    break err;
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .expect("leader was not reaped");
        assert_eq!(err.raw_os_error(), Some(libc::ECHILD));
    }
}
