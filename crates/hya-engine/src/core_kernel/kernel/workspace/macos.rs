//! Darwin's file-event daemon coalesces repeated writes even across synchronous
//! flushes. EVFILT_VNODE queues changes synchronously, including same-stamp
//! edits. Directory notes identify only the parent, so diff just its immediate
//! entries and attach new subtrees before advancing the reader's cut.
use super::tracking::{
    Failed, MAX_ENTRIES, Reader, ScanDeadline, allowed, backing_off, opt, record_failure, remap,
};
use crate::core_kernel::kernel::file_stamp;
use hashlink::LinkedHashMap;
use hya_domain::domain::{SessionId, event::FileStamp};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ffi::OsString,
    fs, io,
    os::fd::{AsRawFd as _, FromRawFd as _},
    os::unix::fs::{DirEntryExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    ptr,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

const REPLACED: u32 = libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE;
const NOTES: u32 =
    REPLACED | libc::NOTE_ATTRIB | libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_LINK;
const EMPTY: libc::kevent = libc::kevent {
    ident: 0,
    filter: libc::EVFILT_VNODE,
    flags: 0,
    fflags: 0,
    data: 0,
    udata: ptr::null_mut(),
};

// A cut from a retired watch must never be accepted by its replacement.
fn revision() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub(super) struct Registry {
    pub(super) sessions: HashMap<(PathBuf, SessionId), Reader>,
    pub(super) roots: HashMap<PathBuf, Watch>,
    // Roots whose watch could not be built, and when to try again. Until then
    // callers fall back to polling known files.
    pub(super) failed: Failed,
}

type Children = HashMap<OsString, u64>;
pub(super) struct Snapshot {
    pub rev: u64,
    pub delta: Option<BTreeMap<PathBuf, u64>>,
    pub own: HashMap<String, (u64, FileStamp)>,
    pub poll: BTreeSet<String>,
    pub initial: Option<Vec<FileStamp>>,
}

pub(super) struct Watch {
    queue: fs::File,
    identity: (u64, u64),
    fd_limit: i32,
    exclusions: Vec<PathBuf>,
    handles: BTreeMap<PathBuf, fs::File>,
    paths: HashMap<i32, PathBuf>,
    pub(super) dirs: BTreeMap<PathBuf, Children>,
    // Entries beyond the descriptor budget still participate in reconciliation.
    // Keep the inode and change time as well as the public stamp.
    overflow: BTreeMap<PathBuf, fs::Metadata>,
    rev: u64,
    floor: u64,
    log: LinkedHashMap<PathBuf, u64>,
}

impl Watch {
    fn new(root: &Path, exclusions: &[PathBuf], deadline: &ScanDeadline) -> io::Result<Self> {
        // SAFETY: kqueue returns a new descriptor on success.
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the queue descriptor is owned exclusively by this File.
        let queue = unsafe { fs::File::from_raw_fd(fd) };
        // SAFETY: fd is live and F_SETFD takes an int argument.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        // Leave room for the store, pipes and tool processes under low soft
        // limits. Never raise the process limit for a workspace watch.
        // SAFETY: sysconf takes a constant selector and no pointers.
        let limit = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
        let rev = revision();
        let meta = fs::symlink_metadata(root)?;
        let mut watch = Self {
            queue,
            identity: (meta.dev(), meta.ino()),
            fd_limit: (limit - 64).clamp(0, 8192) as i32,
            exclusions: exclusions.to_vec(),
            handles: BTreeMap::new(),
            paths: HashMap::new(),
            dirs: BTreeMap::new(),
            overflow: BTreeMap::new(),
            rev,
            floor: rev,
            log: LinkedHashMap::new(),
        };
        watch.attach(root, root, deadline)?;
        Ok(watch)
    }

    // The first inventory can reuse the just-fenced descriptors instead of
    // walking the entire tree a second time and resolving every parent.
    fn inventory(&self, root: &Path, dir: &Path) -> io::Result<Vec<FileStamp>> {
        let mut files = Vec::with_capacity(self.handles.len() + self.overflow.len());
        let entries = self
            .handles
            .iter()
            .map(|(p, f)| (p, f.metadata()))
            .chain(self.overflow.iter().map(|(p, m)| (p, Ok(m.clone()))));
        for (p, meta) in entries {
            let meta = meta?;
            if meta.is_file()
                && p.to_str().is_some()
                && let Some(s) = file_stamp::stamp_metadata(&remap(p, root, dir), Ok(meta))
            {
                files.push(s);
            }
        }
        files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(files)
    }

    fn register(&mut self, path: &Path) -> io::Result<bool> {
        if self.paths.len() >= self.fd_limit as usize {
            return Ok(false);
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_EVTONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let fd = file.as_raw_fd();
        if fd >= self.fd_limit {
            self.fd_limit = self.paths.len() as i32;
            return Ok(false);
        }
        let change = libc::kevent {
            ident: fd as usize,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: NOTES,
            ..EMPTY
        };
        // SAFETY: both descriptors are live and the sole change is initialized.
        if unsafe {
            libc::kevent(
                self.queue.as_raw_fd(),
                &change,
                1,
                ptr::null_mut(),
                0,
                ptr::null(),
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        self.paths.insert(fd, path.to_owned());
        self.handles.insert(path.to_owned(), file);
        Ok(true)
    }

    fn children(&self, root: &Path, dir: &Path) -> io::Result<Children> {
        let mut entries = Children::new();
        for entry in fs::read_dir(dir)? {
            let e = entry?;
            if allowed(root, &e.path(), &self.exclusions) {
                entries.insert(e.file_name(), e.ino());
                if entries.len() > MAX_ENTRIES {
                    return Err(io::Error::other("entry budget exceeded"));
                }
            }
        }
        Ok(entries)
    }

    fn attach(&mut self, root: &Path, start: &Path, deadline: &ScanDeadline) -> io::Result<()> {
        let mut todo = vec![start.to_owned()];
        while let Some(p) = todo.pop() {
            deadline.check()?;
            if self.handles.len() + self.overflow.len() >= MAX_ENTRIES {
                return Err(io::Error::other("entry budget exceeded"));
            }
            let Some(meta) = opt(fs::symlink_metadata(&p))? else {
                continue;
            };
            if !(meta.is_file() || meta.is_dir()) {
                continue;
            }
            if !self.register(&p)? {
                self.overflow.insert(p.clone(), meta.clone());
            }
            if meta.is_dir() {
                if p.canonicalize()? != p {
                    return Err(io::Error::other(
                        "workspace directory changed during registration",
                    ));
                }
                let entries = self.children(root, &p)?;
                todo.extend(entries.keys().map(|name| p.join(name)));
                self.dirs.insert(p, entries);
            }
        }
        Ok(())
    }

    fn detach(&mut self, path: &Path) {
        // Closing a descriptor removes its knote. Drain all notes before
        // releasing any handles so reused descriptor numbers cannot alias.
        while let Some((p, _)) = self
            .handles
            .range(path.to_owned()..)
            .next()
            .filter(|(p, _)| p.starts_with(path))
        {
            if let Some(file) = self.handles.remove(&p.clone()) {
                self.paths.remove(&file.as_raw_fd());
            }
        }
        if self.dirs.remove(path).is_some() {
            self.dirs.retain(|p, _| !p.starts_with(path));
            self.overflow.retain(|p, _| !p.starts_with(path));
        }
        self.overflow.remove(path);
    }

    fn drain(&self, path: Option<&Path>) -> io::Result<BTreeMap<PathBuf, u32>> {
        let mut notes = BTreeMap::new();
        let mut events = [EMPTY; 128];
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if Instant::now() > deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            // SAFETY: events is writable for the stated count and zero is a
            // valid timeout. No changes are submitted while draining.
            let count = unsafe {
                libc::kevent(
                    self.queue.as_raw_fd(),
                    ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    &zero,
                )
            };
            if count < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            for event in &events[..count as usize] {
                if event.flags & libc::EV_ERROR != 0 {
                    return Err(io::Error::other("workspace kevent error"));
                }
                let Some(path) = self.paths.get(&(event.ident as i32)) else {
                    return Err(io::Error::other("unknown workspace watch descriptor"));
                };
                *notes.entry(path.clone()).or_default() |= event.fflags;
            }
            if (count as usize) < events.len() {
                break;
            }
        }
        // Permission checks need only the requested path and its ancestors.
        // Session and tool cuts reconcile the entire overflow set.
        let signature = |m: &fs::Metadata| {
            (
                m.dev(),
                m.ino(),
                m.ctime(),
                m.ctime_nsec(),
                m.mtime(),
                m.mtime_nsec(),
                m.len(),
            )
        };
        let mut check = |p: &Path, prev: &fs::Metadata| -> io::Result<()> {
            if opt(fs::symlink_metadata(p))?.as_ref().map(signature) != Some(signature(prev)) {
                notes.insert(p.to_owned(), libc::NOTE_WRITE);
            }
            Ok(())
        };
        if let Some(path) = path {
            for p in path.ancestors() {
                if let Some(prev) = self.overflow.get(p) {
                    check(p, prev)?;
                }
            }
        } else {
            for (p, prev) in &self.overflow {
                check(p, prev)?;
            }
        }
        Ok(notes)
    }

    fn fence(&mut self, root: &Path, path: Option<&Path>) -> io::Result<u64> {
        // An ancestor can be replaced without a note on the watched root.
        let m = fs::symlink_metadata(root)?;
        if self.identity != (m.dev(), m.ino()) {
            return Err(io::Error::other("workspace root replaced"));
        }
        let notes = self.drain(path)?;
        if notes.is_empty() {
            return Ok(self.rev);
        }
        self.rev = revision();
        let mut changed = BTreeSet::new();
        let mut replace = BTreeSet::new();
        for (p, flags) in notes {
            if flags & REPLACED != 0 || !self.dirs.contains_key(&p) {
                if flags & REPLACED != 0 || self.overflow.contains_key(&p) {
                    replace.insert(p.clone());
                }
                changed.insert(p);
                continue;
            }
            if self.overflow.contains_key(&p) {
                let Some(m) = opt(fs::symlink_metadata(&p))? else {
                    replace.insert(p.clone());
                    changed.insert(p);
                    continue;
                };
                if m.ino() != self.overflow[&p].ino() {
                    replace.insert(p.clone());
                    changed.insert(p);
                    continue;
                }
                self.overflow.insert(p.clone(), m);
            }
            let Some(children) = opt(self.children(root, &p))? else {
                continue;
            };
            if let Some(old) = self.dirs.insert(p.clone(), children) {
                let cur = &self.dirs[&p];
                for name in old.keys().chain(cur.keys()) {
                    if old.get(name) != cur.get(name) {
                        replace.insert(p.join(name));
                        changed.insert(p.join(name));
                    }
                }
            }
        }
        let (mut last, deadline) = (None::<PathBuf>, ScanDeadline::start());
        for p in replace {
            if last.as_ref().is_some_and(|parent| p.starts_with(parent)) {
                continue;
            }
            self.detach(&p);
            self.attach(root, &p, &deadline)?;
            last = Some(p);
        }
        for p in changed {
            if self.log.len() >= 8192 && !self.log.contains_key(&p) {
                self.log.clear();
                self.floor = self.rev;
            }
            self.log.remove(&p);
            self.log.insert(p, self.rev);
        }
        Ok(self.rev)
    }
}

impl Registry {
    // Building a watch walks and registers the whole tree. Bound that walk and
    // back off after a failure so later rounds do not repeat it.
    fn build(&mut self, root: &Path, ex: &[PathBuf]) -> io::Result<Watch> {
        if backing_off(&self.failed, root) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "workspace watch is backing off after a failure",
            ));
        }
        match Watch::new(root, ex, &ScanDeadline::start()) {
            Ok(watch) => {
                self.failed.remove(root);
                Ok(watch)
            }
            Err(e) => {
                record_failure(&mut self.failed, root);
                Err(e)
            }
        }
    }

    pub(super) fn fence(&mut self, root: &Path, path: Option<&Path>) -> io::Result<u64> {
        let watch = self.roots.get_mut(root).ok_or(io::ErrorKind::NotFound)?;
        let result = watch.fence(root, path);
        // Once notes have been consumed an error cannot be retried as a
        // delta. Drop the entire watch and force all readers to inventory.
        if result.is_err() || !watch.dirs.contains_key(root) {
            self.roots.remove(root);
            return Err(io::Error::other("workspace watch lost"));
        }
        result
    }

    pub(super) fn path_revision(&mut self, path: &Path) -> Option<(u64, u64)> {
        let resolved;
        let path = if path.ancestors().any(|p| self.roots.contains_key(p)) {
            path
        } else {
            resolved = path.parent()?.canonicalize().ok()?.join(path.file_name()?);
            &resolved
        };
        let parent = path.parent()?;
        let root = parent.ancestors().find(|p| self.roots.contains_key(*p))?;
        let rev = self.fence(root, Some(path)).ok()?;
        self.roots[root]
            .dirs
            .contains_key(parent)
            .then_some((1, rev))
    }

    pub(super) fn snapshot(
        &mut self,
        root: &Path,
        dir: &Path,
        ex: &[PathBuf],
        session: SessionId,
        known: &BTreeMap<String, FileStamp>,
    ) -> io::Result<Snapshot> {
        if self.roots.get(root).is_none_or(|w| w.exclusions != ex) {
            self.roots.remove(root);
            let watch = self.build(root, ex)?;
            self.roots.insert(root.to_owned(), watch);
        }
        let rev = match self.fence(root, None) {
            Ok(rev) => rev,
            Err(_) => {
                let watch = self.build(root, ex)?;
                self.roots.insert(root.to_owned(), watch);
                self.fence(root, None)?
            }
        };
        let w = &self.roots[root];
        let r = self.sessions.entry((root.to_owned(), session)).or_default();
        r.last = Instant::now();
        dir.clone_into(&mut r.workdir);
        let delta: Option<BTreeMap<_, _>> = r.cut.filter(|&v| v >= w.floor).map(|v| {
            w.log
                .iter()
                .rev()
                .take_while(|(_, rev)| **rev > v)
                .map(|(p, rev)| (p.clone(), *rev))
                .collect()
        });
        // Keep the idle path proportional to explicitly observed, unmonitored
        // files. A cold reader rebuilds this set from the replayed projection.
        r.poll
            .retain(|name| !w.monitors(&remap(Path::new(name), dir, root)));
        // Replacing a file or a directory with a link removes its vnode watches.
        // Reclassify known paths on that transition, including descendants.
        if delta
            .as_ref()
            .is_none_or(|changes| changes.keys().any(|p| !w.monitors(p) && p.is_symlink()))
        {
            r.poll.extend(
                known
                    .keys()
                    .filter(|name| !w.monitors(&remap(Path::new(name), dir, root)))
                    .cloned(),
            );
        }
        let initial = (known.is_empty() && delta.is_none())
            .then(|| w.inventory(root, dir))
            .transpose()?;
        Ok(Snapshot {
            rev,
            delta,
            own: r.own.clone(),
            poll: r.poll.clone(),
            initial,
        })
    }
}

impl Watch {
    pub(super) fn monitors(&self, p: &Path) -> bool {
        self.handles.contains_key(p) || self.overflow.contains_key(p)
    }
}
