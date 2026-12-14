use super::{Emit, file_snapshot};
use crate::{core_kernel::error::CoreError, store::SessionStore};
use hya_native_v3_wire::domain::{Projection, SessionId, event::FileStamp};
use std::{borrow::Cow, collections::BTreeMap, path::Path, sync::Arc};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use {
    hashlink::LinkedHashMap,
    std::collections::{BTreeSet, HashMap},
    std::fs,
    std::io,
    std::os::fd::{AsRawFd as _, FromRawFd as _},
    std::path::PathBuf,
    std::sync::{Mutex, MutexGuard},
    std::time::{Duration, Instant},
};

#[cfg(any(target_os = "linux", target_os = "macos"))]
type Readers = Arc<Mutex<Registry>>;
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn remap<'a>(p: &'a Path, from: &Path, to: &Path) -> Cow<'a, Path> {
    if from != to
        && let Ok(rel) = p.strip_prefix(from)
    {
        return Cow::Owned(to.join(rel));
    }
    Cow::Borrowed(p)
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Default)]
struct Registry {
    sessions: HashMap<(PathBuf, SessionId), Reader>,
    #[cfg(target_os = "macos")]
    roots: HashMap<PathBuf, macos::Watch>,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Registry {
    fn retain(&mut self, keep: impl Fn(&(PathBuf, SessionId), &Reader) -> bool) {
        self.sessions.retain(|k, r| keep(k, r));
        #[cfg(target_os = "macos")]
        self.roots
            .retain(|root, _| self.sessions.keys().any(|(p, _)| root == p));
    }
}
#[cfg(target_os = "macos")]
mod macos;
#[derive(Default, Clone)]
pub struct WorkspaceWatches {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    readers: Readers,
}
#[derive(Default)]
pub(super) struct Batch {
    pub files: Vec<FileStamp>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    cut: Option<(Readers, PathBuf, SessionId, u64)>,
}
pub struct ToolFileCheckpoint(Batch);
impl ToolFileCheckpoint {
    pub(super) fn observe(&self, files: &[FileStamp]) {
        self.0.tool_observed(files);
    }
}
impl Batch {
    pub(super) fn tool_observed(&self, _files: &[FileStamp]) {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some((rs, root, sid, rev)) = &self.cut
            && !_files.is_empty()
        {
            let mut m = lock(rs);
            let registry = &mut *m;
            let r = registry.sessions.entry((root.clone(), *sid)).or_default();
            #[cfg(target_os = "macos")]
            if let Some(w) = registry.roots.get(root) {
                r.poll.extend(
                    _files
                        .iter()
                        .filter(|f| !w.monitors(&remap(Path::new(&f.path), &r.workdir, root)))
                        .map(|f| f.path.clone()),
                );
            }
            for f in _files {
                let e = r
                    .own
                    .entry(f.path.clone())
                    .or_insert_with(|| (*rev, f.clone()));
                if e.0 <= *rev {
                    *e = (*rev, f.clone());
                }
            }
        }
    }
    pub(super) fn committed(self) {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some((rs, root, sid, rev)) = self.cut
            && let Some(r) = lock(&rs).sessions.get_mut(&(root, sid))
        {
            r.cut = Some(r.cut.unwrap_or(0).max(rev));
            r.own.retain(|_, (v, _)| *v > rev);
        }
    }
}
fn overlay<'a>(
    f: &'a BTreeMap<String, FileStamp>,
    p: BTreeMap<String, FileStamp>,
) -> Cow<'a, BTreeMap<String, FileStamp>> {
    if p.is_empty() {
        Cow::Borrowed(f)
    } else {
        let mut m = f.clone();
        m.extend(p);
        Cow::Owned(m)
    }
}
impl WorkspaceWatches {
    #[must_use]
    pub fn path_revision(&self, _path: &Path) -> Option<(u64, u64)> {
        #[cfg(target_os = "macos")]
        {
            lock(&self.readers).path_revision(_path)
        }
        #[cfg(target_os = "linux")]
        {
            let mut h = lock(HUB.as_ref().ok()?);
            let rev = h.fence().ok()?;
            _path
                .parent()
                .is_some_and(|p| h.dirs.contains_key(p))
                .then_some((1, rev))
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            None
        }
    }
    pub async fn reconcile(
        &self,
        store: &SessionStore,
        emit: &dyn Emit,
        session: SessionId,
        pending: BTreeMap<String, FileStamp>,
    ) -> Result<Option<u64>, CoreError> {
        let proj = store.read_projection_shared(session).await?;
        let mut batch = self.changes(store, session, proj, pending, true).await;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let native = batch.cut.is_some();
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let native = false;
        let files = std::mem::take(&mut batch.files);
        if let Some(ev) = file_snapshot::observation(session, true, files) {
            emit.emit(session, vec![ev]).await?;
        }
        let proj = store.read_projection_shared(session).await?;
        batch.committed();
        Ok(native.then_some(proj.session.file_revision))
    }
    pub(super) async fn changes(
        &self,
        store: &SessionStore,
        session: SessionId,
        proj: Arc<Projection>,
        pending: BTreeMap<String, FileStamp>,
        inventory: bool,
    ) -> Batch {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(dir) = &proj.session.workdir {
            let (rs, p, db) = (
                self.readers.clone(),
                PathBuf::from(dir),
                store.paths().cloned(),
            );
            let (v, pend) = (proj.clone(), pending.clone());
            let task = tokio::task::spawn_blocking(move || {
                let known = overlay(&v.session.files, pend);
                native::changes(&rs, &p, db.as_ref(), session, &known, inventory)
            });
            if let Ok(Ok(Some(b))) = task.await {
                return b;
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = (store, session, inventory);
        let known = overlay(&proj.session.files, pending);
        Batch {
            files: file_snapshot::external_changes(&known).await,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            cut: None,
        }
    }
    pub(super) async fn tool_cut(&self, _dir: &Path, _session: SessionId) -> ToolFileCheckpoint {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let (rs, dir) = (self.readers.clone(), _dir.to_owned());
            let task = tokio::task::spawn_blocking(move || {
                let root = dir.canonicalize().ok()?;
                #[cfg(target_os = "macos")]
                let rev = lock(&rs).fence(&root, None).ok()?;
                #[cfg(target_os = "linux")]
                let rev = lock(HUB.as_ref().ok()?).fence().ok()?;
                Some((rs, root, _session, rev))
            });
            let cut = task.await.ok().flatten();
            ToolFileCheckpoint(Batch { cut, files: vec![] })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            ToolFileCheckpoint(Batch::default())
        }
    }
    pub async fn remove_sessions(&self, _sessions: &[SessionId]) {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if !_sessions.is_empty() {
            lock(&self.readers).retain(|(_, s), _| !_sessions.contains(s));
        }
    }
    pub async fn sweep_idle_readers(&self) {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let (now, keep) = (Instant::now(), Duration::from_secs(1800));
            lock(&self.readers).retain(|_, r| now.saturating_duration_since(r.last) < keep);
        }
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod native {
    use super::*;
    pub(super) const MAX_ENTRIES: usize = 65_536;
    pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
        m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    pub(super) fn opt<T>(r: io::Result<T>) -> io::Result<Option<T>> {
        match r {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(None)
            }
            r => r.map(Some),
        }
    }
    pub(super) struct Reader {
        pub last: Instant,
        pub cut: Option<u64>,
        pub own: HashMap<String, (u64, FileStamp)>,
        #[cfg(target_os = "macos")]
        pub poll: BTreeSet<String>,
        #[cfg(target_os = "macos")]
        pub workdir: PathBuf,
    }
    impl Default for Reader {
        fn default() -> Self {
            Self {
                last: Instant::now(),
                cut: None,
                own: HashMap::new(),
                #[cfg(target_os = "macos")]
                poll: BTreeSet::new(),
                #[cfg(target_os = "macos")]
                workdir: PathBuf::new(),
            }
        }
    }
    pub(super) fn allowed(root: &Path, path: &Path, ex: &[PathBuf]) -> bool {
        let ok = path.strip_prefix(root).is_ok_and(|rel| {
            let skip = |c: std::path::Component<'_>| {
                matches!(
                    c.as_os_str().to_str(),
                    Some(".git" | "target" | "node_modules" | ".venv" | ".dev")
                )
            };
            !rel.components().any(skip)
                && !rel.starts_with(".hya/tool-output")
                && !rel.starts_with(".hya/local")
                && !rel.starts_with(".hya/jobs")
        });
        ok && !ex.iter().any(|e| e == path)
    }
    pub(super) fn changes(
        readers: &Readers,
        dir: &Path,
        db: Option<&crate::store::DatabasePaths>,
        session: SessionId,
        known: &BTreeMap<String, FileStamp>,
        inventory: bool,
    ) -> io::Result<Option<Batch>> {
        let canonical = dir.canonicalize()?;
        let root = canonical.as_path();
        #[cfg(target_os = "macos")]
        let dir = if dir.is_absolute() { dir } else { root };
        #[cfg(target_os = "linux")]
        let dir = root;
        let mut ex = Vec::new();
        if let Some(d) = db {
            let paths = [
                &d.database,
                &d.lock,
                &d.discovery,
                &d.log,
                &d.stop,
                &d.relay_identity,
            ];
            ex.extend(paths.into_iter().cloned());
            for suf in ["-wal", "-shm", "-journal"] {
                let mut s = d.database.as_os_str().to_owned();
                s.push(suf);
                ex.push(PathBuf::from(s));
            }
        }
        #[cfg(target_os = "macos")]
        let macos::Snapshot {
            rev,
            delta,
            own,
            mut poll,
            initial,
        } = lock(readers).snapshot(root, dir, &ex, session, known)?;
        #[cfg(target_os = "macos")]
        if inventory && let Some(files) = initial {
            return Ok(Some(Batch {
                files,
                cut: Some((readers.clone(), root.to_owned(), session, rev)),
            }));
        }
        #[cfg(target_os = "linux")]
        let (rev, delta, own) = {
            let Ok(hl) = HUB.as_ref() else {
                return Ok(None);
            };
            let mut h = lock(hl);
            if h.failed.get(root).is_some_and(|&t| t > Instant::now()) {
                return Ok(None);
            }
            let watched = h.dirs.contains_key(root);
            if !watched {
                if h.watch_tree(root, root, &ex).is_err() {
                    h.failed
                        .insert(root.to_owned(), Instant::now() + Duration::from_secs(30));
                    return Ok(None);
                }
                h.roots.insert(root.to_owned(), ex.clone());
            }
            let rev = h.fence()?;
            let mut rm = lock(readers);
            let r = rm.sessions.entry((root.to_owned(), session)).or_default();
            r.last = Instant::now();
            let d = r.cut.filter(|&v| watched && v >= h.floor).map(|v| {
                let it = h.log.iter().rev().take_while(|(_, r)| **r > v);
                it.filter(|(p, _)| p.starts_with(root))
                    .map(|(p, r)| (p.clone(), *r))
                    .collect::<BTreeMap<_, _>>()
            });
            (rev, d, r.own.clone())
        };
        if !inventory && delta.is_none() {
            return Ok(None);
        }
        // FileCapture uses the session's spelling (notably /var on Darwin).
        // Keep the native watch canonical, and use one spelling in replay.
        if dir != root {
            for p in &mut ex {
                *p = remap(p, root, dir).into_owned();
            }
        }
        let (full, mut cands, mut walked) = (delta.is_none(), BTreeMap::<String, u64>::new(), 0);
        let mut add = |k: String, r: u64| {
            cands.entry(k).and_modify(|x| *x = (*x).max(r)).or_insert(r);
        };
        for (seed, r) in delta.unwrap_or_else(|| BTreeMap::from([(root.to_owned(), 0)])) {
            let seed = if dir == root {
                seed
            } else {
                remap(&seed, root, dir).into_owned()
            };
            if let Some(name) = seed.to_str() {
                let pfx = format!("{}/", name.trim_end_matches('/'));
                for (k, s) in known
                    .range(pfx.clone()..)
                    .take_while(|(k, _)| k.starts_with(&pfx))
                {
                    if s.size.is_some() && allowed(dir, Path::new(k), &ex) {
                        add(k.clone(), r);
                    }
                }
                if known.get(name).is_some_and(|s| s.size.is_some()) {
                    add(name.to_owned(), r);
                }
            }
            let mut todo = vec![seed];
            while let Some(p) = todo.pop() {
                walked += 1;
                if walked > MAX_ENTRIES {
                    return Ok(None);
                }
                let bad_par = p != dir
                    && p.parent().is_none_or(|d| {
                        !d.canonicalize()
                            .is_ok_and(|resolved| resolved == remap(d, dir, root))
                    });
                if !allowed(dir, &p, &ex) || bad_par {
                    continue;
                }
                let Ok(m) = fs::symlink_metadata(&p) else {
                    continue;
                };
                if m.is_dir() {
                    let rd = match opt(fs::read_dir(&p)) {
                        Ok(Some(rd)) => rd,
                        Ok(None) => continue,
                        Err(_) => return Ok(None),
                    };
                    for e in rd {
                        todo.push(e?.path());
                    }
                } else if m.is_file()
                    && let Some(name) = p.to_str()
                {
                    add(name.to_owned(), r);
                }
            }
        }
        let mut files = Vec::new();
        for (name, r) in cands {
            let (p, before) = (Path::new(&name), known.get(&name));
            let own_same = |a: &FileStamp| {
                own.get(&name)
                    .is_some_and(|(cut, o)| r <= *cut && before == Some(o) && o == a)
            };
            // Follow known aliases, but retain a vnode event even when
            // the replacement has the same timestamp and size.
            #[cfg(target_os = "macos")]
            if poll.remove(&name) {
                if let Some(after) = file_snapshot::stamp_sync(p)
                    && (before != Some(&after) || (!full && !own_same(&after)))
                {
                    files.push(after);
                }
                continue;
            }
            let meta = match p.parent().map(fs::canonicalize).transpose() {
                Ok(par) if par.as_deref() == remap(p, dir, root).parent() => {
                    fs::symlink_metadata(p)
                }
                Ok(_) => Err(io::ErrorKind::NotFound.into()),
                Err(e) => Err(e),
            };
            if let Some(after) = file_snapshot::stamp_metadata(p, meta)
                && (after.size.is_some() || before.is_some_and(|s| s.size.is_some()))
                && (full || !own_same(&after))
            {
                files.push(after);
            }
        }
        #[cfg(target_os = "macos")]
        let polled = poll.iter().filter_map(|name| known.get_key_value(name));
        #[cfg(target_os = "linux")]
        let polled = known.iter().filter(|(name, _)| {
            let p = Path::new(name);
            !allowed(root, p, &ex) || p.canonicalize().is_ok_and(|c| c != p)
        });
        for (name, before) in polled {
            if let Some(after) = file_snapshot::stamp_sync(Path::new(name))
                && after != *before
            {
                files.push(after);
            }
        }
        let cut = Some((readers.clone(), root.to_owned(), session, rev));
        Ok(Some(Batch { files, cut }))
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
use native::{MAX_ENTRIES, Reader, allowed, lock, opt};
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux::HUB;

#[cfg(test)]
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn watches_track_edits_renames_creations_pruned_polling_and_cleanup() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let watches = WorkspaceWatches::default();
        let session = SessionId::new();
        let (src, target) = (root.join("src"), root.join("target/debug"));
        fs::create_dir(&src)?;
        fs::create_dir_all(&target)?;
        let (edited, before, after, created, polled, hidden) = (
            src.join("edited.rs"),
            src.join("before.rs"),
            src.join("after.rs"),
            src.join("new/module.rs"),
            target.join("observed"),
            target.join("generated"),
        );
        for f in [&edited, &before, &polled, &hidden] {
            fs::write(f, "old")?;
        }
        let ps = file_snapshot::stamp_sync(&polled).unwrap();
        let mut known_map = BTreeMap::from([(ps.path.clone(), ps)]);
        let b1 =
            native::changes(&watches.readers, &root, None, session, &known_map, true)?.unwrap();
        assert_eq!(b1.files.len(), 2);
        for f in &b1.files {
            known_map.insert(f.path.clone(), f.clone());
        }
        b1.committed();
        assert!(watches.path_revision(&edited).is_some());

        fs::write(&edited, "edited")?;
        fs::rename(&before, &after)?;
        fs::create_dir_all(src.join("new"))?;
        fs::write(&created, "new")?;
        fs::write(&polled, "explicitly observed")?;
        fs::write(&hidden, "ignored")?;
        let b2 =
            native::changes(&watches.readers, &root, None, session, &known_map, true)?.unwrap();
        let actual: BTreeMap<_, _> = b2
            .files
            .iter()
            .map(|f| (Path::new(&f.path), f.size))
            .collect();
        assert_eq!(
            actual,
            BTreeMap::from([
                (edited.as_path(), Some(6)),
                (before.as_path(), None),
                (after.as_path(), Some(3)),
                (created.as_path(), Some(3)),
                (polled.as_path(), Some(19)),
            ])
        );
        watches.remove_sessions(&[session]).await;
        assert!(lock(&watches.readers).sessions.is_empty());
        Ok(())
    }

    #[test]
    fn directories_created_later_keep_the_root_skip_list() -> io::Result<()> {
        let (temp, outside) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let root = temp.path().canonicalize()?;
        let readers = Readers::default();
        let session = SessionId::new();
        let known = BTreeMap::new();
        native::changes(&readers, &root, None, session, &known, true)?;
        for d in ["src/new", "target/debug", "node_modules/pkg", ".hya/jobs"] {
            fs::create_dir_all(root.join(d))?;
        }
        fs::create_dir(outside.path().join("venv"))?;
        fs::rename(outside.path().join("venv"), root.join(".venv"))?;
        native::changes(&readers, &root, None, session, &known, true)?;
        #[cfg(target_os = "linux")]
        let hub = lock(HUB.as_ref().unwrap());
        #[cfg(target_os = "macos")]
        let guard = lock(&readers);
        #[cfg(target_os = "macos")]
        let hub = &guard.roots[&root];
        assert!(hub.dirs.contains_key(&root.join("src/new")));
        assert!(hub.dirs.contains_key(&root.join(".hya")));
        for d in ["target", "node_modules", ".hya/jobs", ".venv"] {
            assert!(!hub.dirs.contains_key(&root.join(d)), "{d} is watched");
        }
        Ok(())
    }

    #[test]
    fn immediate_fences_keep_same_stamp_edits_and_replace_watches() -> io::Result<()> {
        use std::fs::FileTimes;
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let file = root.join("watched");
        fs::write(&file, b"one")?;
        let timestamp = fs::metadata(&file)?.modified()?;
        let watches = WorkspaceWatches::default();
        let session = SessionId::new();
        let changes = |known: &BTreeMap<String, FileStamp>| {
            native::changes(&watches.readers, &root, None, session, known, true)
        };
        let initial = changes(&BTreeMap::new())?.unwrap();
        let known = BTreeMap::from([(initial.files[0].path.clone(), initial.files[0].clone())]);
        initial.committed();
        for i in 0..32 {
            let before = watches.path_revision(&file).unwrap();
            let dst = if i % 3 == 0 {
                root.join("replacement")
            } else {
                file.clone()
            };
            fs::write(&dst, if i % 2 == 0 { b"two" } else { b"one" })?;
            fs::File::open(&dst)?.set_times(FileTimes::new().set_modified(timestamp))?;
            if dst != file {
                fs::rename(&dst, &file)?;
            }
            let after = watches.path_revision(&file).unwrap();
            assert_ne!(before, after);
            // A permission check drained the queue. A reader still sees the
            // edit until the batch's observation was successfully committed.
            for commit in [false, true] {
                let b = changes(&known)?.unwrap();
                assert_eq!(b.files.as_slice(), [known.values().next().unwrap().clone()]);
                if commit {
                    b.committed();
                }
            }
            assert!(changes(&known)?.unwrap().files.is_empty());
        }
        Ok(())
    }

    #[test]
    fn workspace_idle_and_single_edit_cost() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        for d in 0..16 {
            let dir = root.join(d.to_string());
            fs::create_dir(&dir)?;
            for f in 0..64 {
                fs::write(dir.join(f.to_string()), "old")?;
            }
        }
        let watches = WorkspaceWatches::default();
        let session = SessionId::new();
        let changes = |known: &BTreeMap<String, FileStamp>| {
            native::changes(&watches.readers, &root, None, session, known, true)
        };
        let start = Instant::now();
        let mut batch = changes(&BTreeMap::new())?.unwrap();
        let cold = start.elapsed();
        assert_eq!(batch.files.len(), 1024);
        let known = batch.files.drain(..).map(|s| (s.path.clone(), s)).collect();
        batch.committed();
        let start = Instant::now();
        for _ in 0..20 {
            let idle = changes(&known)?.unwrap();
            assert!(idle.files.is_empty());
            idle.committed();
        }
        let idle = start.elapsed() / 20;
        let file = root.join("12/24");
        fs::write(&file, "edited")?;
        let start = Instant::now();
        let batch = changes(&known)?.unwrap();
        let edit = start.elapsed();
        assert_eq!(batch.files, [file_snapshot::stamp_sync(&file).unwrap()]);
        eprintln!("1024 files: cold {cold:?}, idle {idle:?}, one edit {edit:?}");
        Ok(())
    }
    #[tokio::test]
    async fn tool_observations_outside_the_watch_survive_commit() -> io::Result<()> {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir()?;
        let base = temp.path().canonicalize()?;
        let root = base.join("workspace");
        fs::create_dir_all(root.join("target"))?;
        let link = root.join("link");
        let target = base.join("link-target");
        let outside = base.join("external");
        let pruned = root.join("target/explicit");
        for path in [&target, &outside, &pruned] {
            fs::write(path, "old")?;
        }
        #[cfg(target_os = "linux")]
        symlink(&target, &link)?;
        let watches = WorkspaceWatches::default();
        let session = SessionId::new();
        let changes = |known: &BTreeMap<String, FileStamp>| {
            native::changes(&watches.readers, &root, None, session, known, true)
        };
        let initial = changes(&BTreeMap::new())?.unwrap();
        assert!(initial.files.is_empty());
        initial.committed();
        #[cfg(target_os = "macos")]
        symlink(&target, &link)?;
        let observed = [&link, &outside, &pruned].map(|p| file_snapshot::stamp_sync(p).unwrap());
        watches.tool_cut(&root, session).await.observe(&observed);
        let known = observed.into_iter().map(|s| (s.path.clone(), s)).collect();
        let idle = changes(&known)?.unwrap();
        assert!(idle.files.is_empty());
        idle.committed();
        for path in [&target, &outside, &pruned] {
            fs::write(path, "updated")?;
        }
        let changed = changes(&known)?.unwrap();
        let actual = &changed.files;
        assert_eq!(actual.len(), 3);
        for path in [&link, &outside, &pruned] {
            assert!(actual.contains(&file_snapshot::stamp_sync(path).unwrap()));
        }
        #[cfg(target_os = "macos")]
        {
            let mut known: BTreeMap<_, _> =
                actual.iter().map(|s| (s.path.clone(), s.clone())).collect();
            changed.committed();
            let replacement = root.join("replacement");
            fs::write(&replacement, "changed")?;
            fs::File::open(&replacement)?.set_modified(fs::metadata(&target)?.modified()?)?;
            fs::rename(&replacement, &link)?;
            let regular = changes(&known)?.unwrap();
            let stamp = file_snapshot::stamp_sync(&link).unwrap();
            assert_eq!(regular.files, std::slice::from_ref(&stamp));
            known.insert(stamp.path.clone(), stamp);
            regular.committed();
            symlink(&target, &replacement)?;
            fs::rename(&replacement, &link)?;
            let alias = changes(&known)?.unwrap();
            let stamp = file_snapshot::stamp_sync(&link).unwrap();
            assert_eq!(known.get(&stamp.path), Some(&stamp));
            assert_eq!(alias.files, std::slice::from_ref(&stamp));
            known.insert(stamp.path.clone(), stamp);
            alias.committed();
            fs::remove_file(&target)?;
            let deleted = changes(&known)?.unwrap();
            assert_eq!(deleted.files, [file_snapshot::stamp_sync(&link).unwrap()]);
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn alias_workdir_preserves_paths_and_tool_edits_are_not_external() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let base = tmp.path().canonicalize()?;
        let real = base.join("workdir");
        let dir = base.join("alias");
        fs::create_dir(&real)?;
        std::os::unix::fs::symlink(&real, &dir)?;
        let file = dir.join("a");
        fs::write(&file, "old")?;
        let watches = WorkspaceWatches::default();
        let session = SessionId::new();
        let changes = |known: &BTreeMap<String, FileStamp>| {
            native::changes(&watches.readers, &dir, None, session, known, true)
        };
        let initial = changes(&BTreeMap::new())?.unwrap();
        assert_eq!(initial.files, [file_snapshot::stamp_sync(&file).unwrap()]);
        initial.committed();
        let rev = watches.path_revision(&file).unwrap();
        fs::write(&file, "tool")?;
        let stamp = file_snapshot::stamp_sync(&file).unwrap();
        watches
            .tool_cut(&dir, session)
            .await
            .observe(std::slice::from_ref(&stamp));
        assert_ne!(watches.path_revision(&file).unwrap(), rev);
        let known = BTreeMap::from([(stamp.path.clone(), stamp)]);
        let batch = changes(&known)?.unwrap();
        assert!(batch.files.is_empty());
        batch.committed();
        fs::write(&file, "external")?;
        let batch = changes(&known)?.unwrap();
        assert_eq!(batch.files, [file_snapshot::stamp_sync(&file).unwrap()]);
        Ok(())
    }
}
