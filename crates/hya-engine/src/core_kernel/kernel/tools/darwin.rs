//! Darwin process inspection for the Bash supervisor and the separate reaper.
//! No subprocesses or per-process threads on the foreground path.

pub(super) mod spawn;

use super::tool_owner::tracked::{Identity, MAX_PASSES, Owner, Verdict, verdict};
use super::tool_owner::{CAPTURE_SCOPE_ENV, OWNER_ENV};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// sys/proc_info.h and libproc.h. libc exposes the entry points but only
// a subset of the query constants and output records.
const PROC_PGRP_ONLY: u32 = 2;
const PROC_UID_ONLY: u32 = 4;
const PROC_PIDFDPSHMINFO: i32 = 5;
const PROC_PIDFDPIPEINFO: i32 = 6;

#[repr(C)]
struct FileInfo {
    open_flags: u32,
    status: u32,
    offset: i64,
    file_type: i32,
    guard_flags: u32,
}

#[repr(C)]
struct PipeInfo {
    file: FileInfo,
    stat: libc::vinfo_stat,
    handle: u64,
    peer: u64,
    status: i32,
    reserved: i32,
}

#[repr(C)]
struct ShmInfo {
    file: FileInfo,
    stat: libc::vinfo_stat,
    mapping: u64,
    name: [u8; libc::PATH_MAX as usize],
}

fn process(pid: u32) -> io::Result<libc::proc_bsdinfo> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: the buffer matches PROC_PIDTBSDINFO. Only use complete results.
    unsafe {
        if libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        ) != size
        {
            return Err(io::Error::last_os_error());
        }
        Ok(info.assume_init())
    }
}

fn start(info: &libc::proc_bsdinfo) -> u64 {
    info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec
}

pub(super) fn identity() -> Option<Identity> {
    let pid = std::process::id();
    let info = process(pid).ok()?;
    Some(Identity {
        owner: Owner {
            ns: 0,
            pid,
            start: start(&info),
        },
        uid: info.pbi_uid,
        inherited: std::env::var(OWNER_ENV).ok().and_then(|s| Owner::parse(&s)),
    })
}

fn alive(owner: &Owner) -> bool {
    match process(owner.pid) {
        Ok(info) => info.pbi_status != libc::SZOMB && start(&info) == owner.start,
        // Missing (including unreaped on Darwin) is dead; denied is unknown.
        Err(e) => e.raw_os_error() != Some(libc::ESRCH),
    }
}

fn pids(kind: u32, arg: u32) -> impl Iterator<Item = u32> {
    let mut ids = vec![0u32; if kind == PROC_PGRP_ONLY { 16 } else { 1024 }];
    loop {
        let bytes = size_of_val(&ids[..]) as i32;
        // SAFETY: proc_listpids writes at most bytes bytes of pid_t entries.
        let n = unsafe { libc::proc_listpids(kind, arg, ids.as_mut_ptr().cast(), bytes) };
        if n < bytes {
            ids.truncate(n.max(0) as usize / size_of::<u32>());
            break;
        }
        ids.resize(ids.len() * 2, 0);
    }
    ids.into_iter().filter(|&pid| pid > 1)
}

pub(super) fn group_live(pgid: u32) -> bool {
    pids(PROC_PGRP_ONLY, pgid)
        .any(|pid| process(pid).is_ok_and(|p| p.pbi_pgid == pgid && p.pbi_status != libc::SZOMB))
}

fn candidates(uid: u32, since: u64) -> impl Iterator<Item = libc::proc_bsdinfo> {
    pids(PROC_UID_ONLY, uid)
        .filter(|&pid| pid != std::process::id())
        .filter_map(|pid| process(pid).ok())
        .filter(move |p| p.pbi_uid == uid && p.pbi_status != libc::SZOMB && start(p) >= since)
}

fn descriptors(pid: u32, kind: i32) -> impl Iterator<Item = i32> {
    let mut fds = vec![
        libc::proc_fdinfo {
            proc_fd: -1,
            proc_fdtype: 0
        };
        32
    ];
    loop {
        let bytes = size_of_val(&fds[..]) as i32;
        // SAFETY: the buffer is an array of PROC_PIDLISTFDS records.
        let n = unsafe {
            libc::proc_pidinfo(
                pid as i32,
                libc::PROC_PIDLISTFDS,
                0,
                fds.as_mut_ptr().cast(),
                bytes,
            )
        };
        if n < bytes {
            fds.truncate(n.max(0) as usize / size_of::<libc::proc_fdinfo>());
            break;
        }
        fds.resize(
            fds.len() * 2,
            libc::proc_fdinfo {
                proc_fd: -1,
                proc_fdtype: 0,
            },
        );
    }
    fds.into_iter()
        .filter(move |fd| fd.proc_fdtype == kind as u32)
        .map(|fd| fd.proc_fd)
}

fn pipe_info(pid: u32, fd: i32) -> Option<PipeInfo> {
    let mut info = std::mem::MaybeUninit::<PipeInfo>::uninit();
    let size = size_of::<PipeInfo>() as i32;
    // SAFETY: PipeInfo mirrors pipe_fdinfo, and we require a full result.
    unsafe {
        (libc::proc_pidfdinfo(
            pid as i32,
            fd,
            PROC_PIDFDPIPEINFO,
            info.as_mut_ptr().cast(),
            size,
        ) == size)
            .then(|| info.assume_init())
    }
}

// macOS omits the environment of protected executables (including /bin/sleep)
// from KERN_PROCARGS2. A zero-length, immediately unlinked shm descriptor
// preserves the marker through fork/exec even in that case. The name fits
// Darwin's 31-byte limit. No memory is mapped, and there is no file to clean up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Marker {
    owner: Owner,
    scope: u64,
}

fn shm_info(pid: u32, fd: i32) -> Option<ShmInfo> {
    // SAFETY: all fields are integers. Zero the name's unused tail as well.
    let mut info: ShmInfo = unsafe { std::mem::zeroed() };
    let size = size_of::<ShmInfo>() as i32;
    // SAFETY: ShmInfo mirrors pshm_fdinfo.
    if unsafe {
        libc::proc_pidfdinfo(
            pid as i32,
            fd,
            PROC_PIDFDPSHMINFO,
            (&raw mut info).cast(),
            size,
        )
    } != size
    {
        return None;
    }
    Some(info)
}

fn fd_marker(pid: u32, fd: i32) -> Option<Marker> {
    let info = shm_info(pid, fd)?;
    let end = info.name.iter().position(|&b| b == 0)?;
    let encoded = info.name[..end].strip_prefix(b"/hy.")?;
    let bytes: [u8; 20] = URL_SAFE_NO_PAD.decode(encoded).ok()?.try_into().ok()?;
    let pid = u32::from_be_bytes(bytes[..4].try_into().ok()?);
    let start = u64::from_be_bytes(bytes[4..12].try_into().ok()?);
    let scope = u64::from_be_bytes(bytes[12..].try_into().ok()?);
    (pid > 1 && start > 0).then_some(Marker {
        owner: Owner { ns: 0, pid, start },
        scope,
    })
}

pub(super) fn isolate_inherited_markers() {
    // A nested hya remains owned, but its own helpers and services must not
    // inherit the outer tool's marker. This runs before starting any threads.
    let pid = std::process::id();
    for fd in descriptors(pid, libc::PROX_FDTYPE_PSHM) {
        if fd_marker(pid, fd).is_some() {
            // SAFETY: operates on an inherited descriptor in the current process.
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
        }
    }
}

pub(super) fn mark(
    cmd: &mut tokio::process::Command,
    owner: Owner,
    scope: Option<u64>,
) -> io::Result<std::sync::Arc<OwnedFd>> {
    // 20 bytes encode to 27 characters, even after millions of calls.
    // Background jobs also need unique names until shm_unlink completes.
    let scope = scope.unwrap_or_else(super::process_group::capture_marker);
    let mut bytes = [0; 20];
    bytes[..4].copy_from_slice(&owner.pid.to_be_bytes());
    bytes[4..12].copy_from_slice(&owner.start.to_be_bytes());
    bytes[12..].copy_from_slice(&scope.to_be_bytes());
    let name = CString::new(format!("/hy.{}", URL_SAFE_NO_PAD.encode(bytes)))?;
    // SAFETY: name is a NUL-terminated string. shm_open sets FD_CLOEXEC.
    let fd = unsafe {
        libc::shm_open(
            name.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: this is a new descriptor and the name is still valid.
    let marker = std::sync::Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
    let retained = marker.clone();
    if unsafe { libc::shm_unlink(name.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the closure retains ownership through spawn. Only change the
    // child's copy, with async-signal-safe fcntl.
    unsafe {
        cmd.pre_exec(move || {
            if libc::fcntl(marker.as_raw_fd(), libc::F_SETFD, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(retained)
}

// KERN_PROCARGS2 is argc, executable path, NUL padding, argv, then environ.
// Always skip exactly argc strings: marker-looking command arguments are not proof.
fn environ(bytes: &[u8]) -> Option<&[u8]> {
    let (argc, rest) = bytes.split_first_chunk::<4>()?;
    let argc = i32::from_ne_bytes(*argc);
    if argc <= 0 {
        return None;
    }
    let rest = &rest[memchr::memchr(0, rest)?..];
    let mut rest = &rest[rest.iter().position(|&b| b != 0)?..];
    for _ in 0..argc {
        rest = &rest[memchr::memchr(0, rest)? + 1..];
    }
    Some(rest)
}

#[derive(Default)]
struct Markers(Vec<u8>);

impl Markers {
    fn read(&mut self, pid: u32) -> Option<Marker> {
        if self.0.is_empty() {
            // SAFETY: sysconf takes only the selector.
            let max = unsafe { libc::sysconf(libc::_SC_ARG_MAX) };
            self.0.resize(max.max(262144) as usize, 0);
        }
        let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as i32];
        let mut n = self.0.len();
        // SAFETY: mib and output buffer match the supplied lengths.
        let result = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                3,
                self.0.as_mut_ptr().cast(),
                &raw mut n,
                std::ptr::null_mut(),
                0,
            )
        };
        if result == 0
            && let Some(env) = environ(&self.0[..n])
            && env.first().is_some_and(|&b| b != 0)
        {
            let owner = Owner::in_environ(env)?;
            let scope = env
                .split(|&b| b == 0)
                .find_map(|var| {
                    let value = var
                        .strip_prefix(CAPTURE_SCOPE_ENV.as_bytes())?
                        .strip_prefix(b"=")?;
                    let (parent, id) = std::str::from_utf8(value).ok()?.split_once('-')?;
                    (parent.parse::<u32>().ok()? == owner.pid)
                        .then(|| id.parse().ok())
                        .flatten()
                })
                .unwrap_or(0);
            return Some(Marker { owner, scope });
        }
        descriptors(pid, libc::PROX_FDTYPE_PSHM).find_map(|fd| fd_marker(pid, fd))
    }
}

unsafe extern "C" {
    fn task_name_for_pid(task: u32, pid: i32, name: *mut u32) -> i32;
    fn mach_port_deallocate(task: u32, name: u32) -> i32;
    fn proc_signal_with_audittoken(token: *mut [u32; 8], signal: i32) -> i32;
}

/// Pin the target's PID and exec generation before rechecking its identity.
/// Never fall back to a racy kill(pid) if the task name is inaccessible.
fn kill_pinned(p: &libc::proc_bsdinfo, verify: impl FnOnce() -> bool) -> bool {
    const TASK_AUDIT_TOKEN: u32 = 15;
    let mut token = [0u32; 8];
    let mut count = token.len() as u32;
    let mut name = 0;
    // SAFETY: task_name_for_pid returns a send right; release it on every
    // path. TASK_AUDIT_TOKEN writes exactly eight natural_t words.
    unsafe {
        #[allow(deprecated)] // Keep the Mach bindings local to this adapter.
        let task = libc::mach_task_self();
        if task_name_for_pid(task, p.pbi_pid as i32, &raw mut name) != 0 {
            return false;
        }
        let rc = libc::task_info(
            name,
            TASK_AUDIT_TOKEN,
            token.as_mut_ptr().cast(),
            &raw mut count,
        );
        mach_port_deallocate(task, name);
        if rc != 0 || count != 8 {
            return false;
        }
    }
    if !process(p.pbi_pid).is_ok_and(|now| now.pbi_uid == p.pbi_uid && start(&now) == start(p))
        || !verify()
    {
        return false;
    }
    // SAFETY: the kernel checks the token's PID version before signalling.
    unsafe { proc_signal_with_audittoken(&raw mut token, libc::SIGKILL) == 0 }
}

pub(super) fn sweep(me: &Identity, select: impl Fn(&Owner) -> bool) {
    let mut markers = Markers::default();
    for _ in 0..MAX_PASSES {
        let mut killed = false;
        for p in candidates(me.uid, 0) {
            let pid = p.pbi_pid;
            let marker = markers.read(pid);
            if let Verdict::Kill(owner) =
                verdict(me, pid, p.pbi_uid, marker.map(|m| m.owner), &select, alive)
            {
                killed |= kill_pinned(&p, || markers.read(pid) == marker && !alive(&owner));
            }
        }
        if !killed {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A private queue can be watched by Tokio's kqueue, so only the task
/// waiting for this PID wakes up, even with many simultaneous shell jobs.
pub(super) fn exit_queue(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: own the new queue, passing one initialized registration.
    unsafe {
        let fd = libc::kqueue();
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let queue = OwnedFd::from_raw_fd(fd);
        let event = libc::kevent {
            ident: pid as usize,
            filter: libc::EVFILT_PROC,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: libc::NOTE_EXIT,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0
            || libc::kevent(
                fd,
                &raw const event,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(queue)
    }
}

pub(super) fn wait_for_exit(owner: Owner) {
    // Register before checking the start time, so an exit or PID reuse
    // between the two cannot leave the watchdog watching another process.
    if let Ok(queue) = exit_queue(owner.pid)
        && alive(&owner)
    {
        let mut event = std::mem::MaybeUninit::<libc::kevent>::uninit();
        // SAFETY: the live queue writes at most one event.
        if unsafe {
            libc::kevent(
                queue.as_raw_fd(),
                std::ptr::null(),
                0,
                event.as_mut_ptr(),
                1,
                std::ptr::null(),
            )
        } == 1
        {
            return;
        }
    }
    while alive(&owner) {
        std::thread::sleep(Duration::from_millis(200));
    }
}

#[derive(Clone)]
pub(super) struct WriterScope {
    leader: u32,
    since: u64,
    scope: u64,
    writer: Option<u64>,
    marker: Option<std::sync::Arc<OwnedFd>>,
}

impl WriterScope {
    pub(super) fn new(scope: u64, read: i32, marker: Option<std::sync::Arc<OwnedFd>>) -> Self {
        // A short-lived shell can already be a zombie by the time spawn
        // returns. Darwin hides zombies from PROC_PIDTBSDINFO.
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        Self {
            leader: 0,
            marker,
            since,
            scope,
            writer: pipe_info(std::process::id(), read)
                .map(|p| p.peer)
                .filter(|&peer| peer != 0),
        }
    }

    pub(super) fn with_leader(mut self, leader: u32) -> Self {
        self.leader = leader;
        self
    }

    /// After WNOWAIT the leader still reserves its PGID. A signal-zero
    /// probe on Darwin reports EPERM for a zombie-only group. If our
    /// descriptor is also unshared, avoid both a libproc scan and a hop to
    /// the blocking pool. No signal is delivered by this probe.
    pub(super) fn finished_alone(&self) -> bool {
        const PROC_FP_SHARED: u32 = 1;
        let Some(fd) = &self.marker else {
            return false;
        };
        // SAFETY: the unreaped child has a positive process group ID.
        (unsafe { libc::killpg(self.leader as i32, 0) != 0 })
            && matches!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::EPERM | libc::ESRCH)
            )
            && shm_info(std::process::id(), fd.as_raw_fd())
                .is_some_and(|info| info.file.status & PROC_FP_SHARED == 0)
    }

    pub(super) fn has_live_descendants(&self) -> bool {
        if group_live(self.leader) {
            return true;
        }
        let Some(me) = Identity::current() else {
            return false;
        };
        let marker = Marker {
            owner: me.owner,
            scope: self.scope,
        };
        let mut markers = Markers::default();
        candidates(me.uid, self.since).any(|p| markers.read(p.pbi_pid) == Some(marker))
    }

    fn holds_pipe(&self, pid: u32, fd: i32) -> bool {
        self.writer
            .is_some_and(|id| pipe_info(pid, fd).is_some_and(|pipe| pipe.handle == id))
    }

    fn descendant(&self, mut parent: u32) -> bool {
        while parent > 1 {
            if parent == self.leader {
                return true;
            }
            let Ok(p) = process(parent) else { break };
            if start(&p) < self.since {
                break;
            }
            parent = p.pbi_ppid;
        }
        false
    }

    pub(super) async fn stop(self, leader_unreaped: bool) {
        let Some(me) = Identity::current() else {
            return;
        };
        let _ = tokio::task::spawn_blocking(move || {
            let marker = Marker {
                owner: me.owner,
                scope: self.scope,
            };
            let mut markers = Markers::default();
            for p in candidates(me.uid, self.since) {
                let pid = p.pbi_pid;
                let Some(fd) =
                    descriptors(pid, libc::PROX_FDTYPE_PIPE).find(|&fd| self.holds_pipe(pid, fd))
                else {
                    continue;
                };
                kill_pinned(&p, || {
                    self.holds_pipe(pid, fd)
                        && (markers.read(pid) == Some(marker)
                            || (leader_unreaped && self.descendant(p.pbi_ppid)))
                });
            }
        })
        .await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt as _;
    use tokio::process::Command;

    #[test]
    fn procargs_skips_path_padding_and_marker_shaped_arguments() {
        let mut block = 3_i32.to_ne_bytes().to_vec();
        block.extend_from_slice(b"/bin/sh\0\0\0sh\0HYA_TOOL_OWNER=0:123:456\0\0PATH=/bin\0");
        assert_eq!(Owner::in_environ(environ(&block).unwrap()), None);
        block.extend_from_slice(b"HYA_TOOL_OWNER=0:321:654\0");
        assert_eq!(
            Owner::in_environ(environ(&block).unwrap()),
            Owner::parse("0:321:654")
        );
        for truncated in [&block[..3], &block[..8], &block[..20]] {
            assert!(environ(truncated).is_none());
        }
    }

    #[test]
    fn pipe_peer_matches_only_the_same_pipe() {
        let (read, write) = io::pipe().unwrap();
        let (_, other) = io::pipe().unwrap();
        let scope = WriterScope::new(1, read.as_raw_fd(), None);
        assert!(scope.holds_pipe(std::process::id(), write.as_raw_fd()));
        assert!(!scope.holds_pipe(std::process::id(), other.as_raw_fd()));
    }

    #[tokio::test]
    async fn protected_exec_keeps_scope_and_sweep_spares_live_owners() {
        let me = identity().unwrap();
        let gone = Owner {
            start: me.owner.start + 1,
            ..me.owner
        };
        let spawn = |owner: Owner, scope| {
            let mut cmd = Command::new("/bin/sleep");
            cmd.arg("20").kill_on_drop(true);
            super::super::tool_owner::mark_environment(&mut cmd, owner, Some(scope));
            let descriptor = mark(&mut cmd, owner, Some(scope)).unwrap();
            // The environment is readable on some Darwin hosts. Check both channels.
            assert_eq!(
                fd_marker(std::process::id(), descriptor.as_raw_fd()),
                Some(Marker { owner, scope })
            );
            cmd.spawn().unwrap()
        };
        let mut orphan = spawn(gone, 91);
        let mut owned = spawn(me.owner, u64::MAX);
        let mut reader = Markers::default();
        assert_eq!(
            reader.read(orphan.id().unwrap()),
            Some(Marker {
                owner: gone,
                scope: 91
            })
        );
        assert_eq!(
            reader.read(owned.id().unwrap()),
            Some(Marker {
                owner: me.owner,
                scope: u64::MAX
            })
        );
        assert!(alive(&me.owner));
        assert!(!alive(&gone));
        sweep(&me, |o| *o == gone || *o == me.owner);
        let status = tokio::time::timeout(Duration::from_secs(2), orphan.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert!(owned.try_wait().unwrap().is_none());
        owned.kill().await.unwrap();
    }
}
