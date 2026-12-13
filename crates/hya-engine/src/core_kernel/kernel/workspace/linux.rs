use super::*;
use std::{
    ffi::{CString, OsStr},
    io::Read as _,
    os::unix::{ffi::OsStrExt as _, fs::FileExt as _},
    sync::LazyLock,
};

const SELF_EV: u32 = libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;
const TOPO_EV: u32 = libc::IN_CREATE | libc::IN_DELETE | libc::IN_MOVED_FROM | libc::IN_MOVED_TO;
// When the workspace includes TMPDIR, the anonymous fence file can also
// emit a directory IN_MODIFY for "#<inode>". Counting that as a workspace
// edit invalidates every read, including retries. Keep the direct marker
// watch, but ignore writes to unlinked children of watched directories.
const DIR_EV: u32 =
    TOPO_EV | SELF_EV | libc::IN_ATTRIB | libc::IN_MODIFY | libc::IN_ONLYDIR | libc::IN_EXCL_UNLINK;
const MAX_WATCHES: usize = 8_192;
pub(super) struct Hub {
    ino: fs::File,
    marker: fs::File,
    mwd: i32,
    wds: HashMap<i32, PathBuf>,
    pub dirs: BTreeMap<PathBuf, i32>,
    /// Watched roots and their exclusions, so re-watched subtrees keep the
    /// root's skip list.
    pub(super) roots: BTreeMap<PathBuf, Vec<PathBuf>>,
    pub(super) failed: HashMap<PathBuf, Instant>,
    rev: u64,
    pub(super) floor: u64,
    pub(super) log: LinkedHashMap<PathBuf, u64>,
}
pub(super) static HUB: LazyLock<io::Result<Mutex<Hub>>> =
    LazyLock::new(|| Hub::new().map(Mutex::new));
fn add_watch(ino: &fs::File, path: &Path, mask: u32) -> io::Result<i32> {
    let c = CString::new(path.as_os_str().as_bytes())?;
    let wd = unsafe { libc::inotify_add_watch(ino.as_raw_fd(), c.as_ptr(), mask) };
    if wd < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(wd)
    }
}
impl Hub {
    fn new() -> io::Result<Self> {
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let (ino, marker) = (unsafe { fs::File::from_raw_fd(fd) }, tempfile::tempfile()?);
        let p = format!("/proc/self/fd/{}", marker.as_raw_fd());
        let mwd = add_watch(&ino, Path::new(&p), libc::IN_MODIFY)?;
        Ok(Self {
            ino,
            marker,
            mwd,
            wds: HashMap::new(),
            dirs: BTreeMap::new(),
            roots: BTreeMap::new(),
            failed: HashMap::new(),
            rev: 0,
            floor: 0,
            log: LinkedHashMap::new(),
        })
    }
    fn reset_log(&mut self) {
        self.log.clear();
        self.floor = self.rev;
    }
    fn rm(&mut self, list: Vec<(PathBuf, i32)>) {
        for (old, wd) in list {
            self.dirs.remove(&old);
            self.wds.remove(&wd);
            unsafe { libc::inotify_rm_watch(self.ino.as_raw_fd(), wd) };
        }
    }
    fn drop_prefix(&mut self, p: &Path) {
        let it = self
            .dirs
            .range(p.to_path_buf()..)
            .take_while(|(k, _)| k.starts_with(p));
        let s = it.map(|(k, &v)| (k.clone(), v)).collect();
        self.rm(s);
    }
    pub(super) fn watch_tree(
        &mut self,
        root: &Path,
        start: &Path,
        ex: &[PathBuf],
    ) -> io::Result<()> {
        let (mut todo, mut seen, mut added) = (vec![start.to_owned()], 0usize, Vec::new());
        let res: io::Result<()> = (|| {
            while let Some(d) = todo.pop() {
                if !allowed(root, &d, ex) || self.dirs.contains_key(&d) {
                    continue;
                }
                let Some(m) = opt(fs::symlink_metadata(&d))? else {
                    continue;
                };
                if !m.is_dir() || d.canonicalize().ok().as_deref() != Some(d.as_path()) {
                    continue;
                }
                if self.dirs.len() >= MAX_WATCHES {
                    return Err(io::Error::other("watch budget exceeded"));
                }
                let Some(wd) = opt(add_watch(&self.ino, &d, DIR_EV))? else {
                    continue;
                };
                self.wds.insert(wd, d.clone());
                self.dirs.insert(d.clone(), wd);
                added.push((d.clone(), wd));
                let Some(rd) = opt(fs::read_dir(&d))? else {
                    continue;
                };
                for e in rd {
                    seen += 1;
                    if seen > MAX_ENTRIES {
                        return Err(io::Error::other("entry budget exceeded"));
                    }
                    let e = e?;
                    if e.file_type().is_ok_and(|t| t.is_dir()) {
                        todo.push(e.path());
                    }
                }
            }
            Ok(())
        })();
        if res.is_err() {
            self.rm(added);
        }
        res
    }
    pub(super) fn fence(&mut self) -> io::Result<u64> {
        self.marker.write_all_at(&[1], 0)?;
        let (mut buf, mut seen, mut topo) = ([0u8; 4096], false, BTreeSet::new());
        let end = Instant::now() + Duration::from_secs(5);
        while !seen && Instant::now() < end {
            let n = match (&self.ino).read(&mut buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                r => r?,
            };
            let (mut rest, hdr) = (&buf[..n], std::mem::size_of::<libc::inotify_event>());
            while !rest.is_empty() {
                let ev = unsafe { rest.as_ptr().cast::<libc::inotify_event>().read_unaligned() };
                let (name, tail) = rest[hdr..].split_at(ev.len as usize);
                rest = tail;
                if ev.mask & libc::IN_Q_OVERFLOW != 0 {
                    self.rev += 1;
                    self.reset_log();
                } else if ev.wd == self.mwd {
                    seen = true;
                } else if ev.mask & libc::IN_IGNORED == 0
                    && let Some(dir) = self.wds.get(&ev.wd)
                {
                    let end_n = name.iter().position(|&b| b == 0);
                    let p = end_n
                        .map_or_else(|| dir.clone(), |e| dir.join(OsStr::from_bytes(&name[..e])));
                    if ev.mask & SELF_EV != 0
                        || (ev.mask & libc::IN_ISDIR != 0 && ev.mask & TOPO_EV != 0)
                    {
                        topo.insert(p.clone());
                    }
                    self.rev += 1;
                    if self.log.len() >= 8192 && !self.log.contains_key(&p) {
                        self.reset_log();
                    }
                    self.log.remove(&p);
                    self.log.insert(p, self.rev);
                }
            }
        }
        for p in &topo {
            self.drop_prefix(p);
        }
        for p in topo {
            let Some((root, ex)) = self
                .roots
                .iter()
                .filter(|(r, _)| p.starts_with(r))
                .max_by_key(|(r, _)| r.as_os_str().len())
                .map(|(r, ex)| (r.clone(), ex.clone()))
            else {
                continue;
            };
            let _ = self.watch_tree(&root, &p, &ex);
        }
        Ok(self.rev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fence_does_not_invalidate_its_own_directory() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let mut hub = Hub::new()?;
        hub.marker = tempfile::tempfile_in(&root)?;
        let path = format!("/proc/self/fd/{}", hub.marker.as_raw_fd());
        hub.mwd = add_watch(&hub.ino, Path::new(&path), libc::IN_MODIFY)?;
        hub.watch_tree(&root, &root, &[])?;
        let before = hub.fence()?;
        assert_eq!(hub.fence()?, before);
        fs::write(root.join("real"), b"edit")?;
        assert!(hub.fence()? > before);
        Ok(())
    }
}
