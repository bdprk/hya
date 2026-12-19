use super::{emit::Emit, file_stamp};
use crate::{core_kernel::error::CoreError, storage::WorkspaceStorage};
use hya_domain::domain::{Projection, SessionId, event::FileStamp};
use std::{borrow::Cow, collections::BTreeMap, path::Path, sync::Arc};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

#[cfg(target_os = "linux")]
use linux::Registry;
#[cfg(target_os = "macos")]
use macos::Registry;
#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Registry {
    fn retain(&mut self, keep: impl Fn(&(PathBuf, SessionId), &Reader) -> bool) {
        self.sessions.retain(|k, r| keep(k, r));
        #[cfg(target_os = "macos")]
        self.roots
            .retain(|root, _| self.sessions.keys().any(|(p, _)| root == p));
        #[cfg(target_os = "macos")]
        self.failed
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
pub struct ToolFileCheckpoint(Batch);
impl ToolFileCheckpoint {
    pub(super) fn observe(&self, files: &[FileStamp]) {
        self.0.tool_observed(files);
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
            lock(HUB.as_ref().ok()?).path_revision(_path)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            None
        }
    }
    pub async fn reconcile(
        &self,
        store: &dyn WorkspaceStorage,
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
        if let Some(ev) = file_stamp::observation(session, true, files) {
            emit.emit(session, vec![ev]).await?;
        }
        let proj = store.read_projection_shared(session).await?;
        batch.committed();
        Ok(native.then_some(proj.session.file_revision))
    }
    pub(super) async fn changes(
        &self,
        store: &dyn WorkspaceStorage,
        session: SessionId,
        proj: Arc<Projection>,
        pending: BTreeMap<String, FileStamp>,
        inventory: bool,
    ) -> Batch {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let (rs, exclusions) = (self.readers.clone(), store.workspace_exclusions());
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = (store, session, inventory);
        tokio::task::spawn_blocking(move || {
            let known = overlay(&proj.session.files, pending);
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            if let Some(dir) = &proj.session.workdir
                && let Ok(Some(b)) =
                    native::changes(&rs, Path::new(dir), exclusions, session, &known, inventory)
            {
                return b;
            }
            Batch {
                files: file_stamp::external_changes(&known),
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                cut: None,
            }
        })
        .await
        .unwrap_or_default()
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

mod native;
use native::Batch;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use native::Readers;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod tracking;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use tracking::{Reader, lock};
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux::HUB;

#[cfg(test)]
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::{fs, io};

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
        let ps = file_stamp::stamp_sync(&polled).unwrap();
        let mut known_map = BTreeMap::from([(ps.path.clone(), ps)]);
        let b1 = native::changes(
            &watches.readers,
            &root,
            Vec::new(),
            session,
            &known_map,
            true,
        )?
        .unwrap();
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
        let b2 = native::changes(
            &watches.readers,
            &root,
            Vec::new(),
            session,
            &known_map,
            true,
        )?
        .unwrap();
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

    // An unreadable subdirectory must not turn every round into a failed full walk.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_unreadable_directory_is_skipped_by_the_watch_and_the_inventory() -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let (locked, file) = (root.join("locked"), root.join("seen.rs"));
        fs::create_dir(&locked)?;
        fs::write(locked.join("hidden.rs"), "x")?;
        fs::write(&file, "old")?;
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000))?;
        let (readers, session) = (Readers::default(), SessionId::new());
        let mut known = BTreeMap::new();
        let first = native::changes(&readers, &root, Vec::new(), session, &known, true);
        let second = first.and_then(|b| {
            let b = b.ok_or_else(|| io::Error::other("the inventory gave up on the root"))?;
            for f in &b.files {
                known.insert(f.path.clone(), f.clone());
            }
            b.committed();
            fs::write(&file, "edited")?;
            native::changes(&readers, &root, Vec::new(), session, &known, true)
        });
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755))?;
        let second = second?.ok_or_else(|| io::Error::other("the root lost its watch"))?;
        assert!(second.files.iter().any(|f| Path::new(&f.path) == file));
        Ok(())
    }

    #[test]
    fn directories_created_later_keep_the_root_skip_list() -> io::Result<()> {
        let (temp, outside) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let root = temp.path().canonicalize()?;
        let readers = Readers::default();
        let session = SessionId::new();
        let known = BTreeMap::new();
        native::changes(&readers, &root, Vec::new(), session, &known, true)?;
        for d in ["src/new", "target/debug", "node_modules/pkg", ".hya/jobs"] {
            fs::create_dir_all(root.join(d))?;
        }
        fs::create_dir(outside.path().join("venv"))?;
        fs::rename(outside.path().join("venv"), root.join(".venv"))?;
        native::changes(&readers, &root, Vec::new(), session, &known, true)?;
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
    fn path_revisions_ignore_other_workspaces() -> io::Result<()> {
        let (a, b) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let watches = WorkspaceWatches::default();
        let (session, known) = (SessionId::new(), BTreeMap::new());
        let mut files = Vec::new();
        for dir in [&a, &b] {
            let root = dir.path().canonicalize()?;
            fs::write(root.join("file"), "old")?;
            let batch =
                native::changes(&watches.readers, &root, Vec::new(), session, &known, true)?;
            batch.unwrap().committed();
            files.push(root.join("file"));
        }
        let revs: Vec<_> = files.iter().map(|f| watches.path_revision(f)).collect();
        assert!(revs.iter().all(Option::is_some));
        fs::write(&files[1], "edited")?;
        assert_eq!(watches.path_revision(&files[0]), revs[0]);
        assert_ne!(watches.path_revision(&files[1]), revs[1]);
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
            native::changes(&watches.readers, &root, Vec::new(), session, known, true)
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
            native::changes(&watches.readers, &root, Vec::new(), session, known, true)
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
        assert_eq!(batch.files, [file_stamp::stamp_sync(&file).unwrap()]);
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
            native::changes(&watches.readers, &root, Vec::new(), session, known, true)
        };
        let initial = changes(&BTreeMap::new())?.unwrap();
        assert!(initial.files.is_empty());
        initial.committed();
        #[cfg(target_os = "macos")]
        symlink(&target, &link)?;
        let observed = [&link, &outside, &pruned].map(|p| file_stamp::stamp_sync(p).unwrap());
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
            assert!(actual.contains(&file_stamp::stamp_sync(path).unwrap()));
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
            let stamp = file_stamp::stamp_sync(&link).unwrap();
            assert_eq!(regular.files, std::slice::from_ref(&stamp));
            known.insert(stamp.path.clone(), stamp);
            regular.committed();
            symlink(&target, &replacement)?;
            fs::rename(&replacement, &link)?;
            let alias = changes(&known)?.unwrap();
            let stamp = file_stamp::stamp_sync(&link).unwrap();
            assert_eq!(known.get(&stamp.path), Some(&stamp));
            assert_eq!(alias.files, std::slice::from_ref(&stamp));
            known.insert(stamp.path.clone(), stamp);
            alias.committed();
            fs::remove_file(&target)?;
            let deleted = changes(&known)?.unwrap();
            assert_eq!(deleted.files, [file_stamp::stamp_sync(&link).unwrap()]);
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
            native::changes(&watches.readers, &dir, Vec::new(), session, known, true)
        };
        let initial = changes(&BTreeMap::new())?.unwrap();
        assert_eq!(initial.files, [file_stamp::stamp_sync(&file).unwrap()]);
        initial.committed();
        let rev = watches.path_revision(&file).unwrap();
        fs::write(&file, "tool")?;
        let stamp = file_stamp::stamp_sync(&file).unwrap();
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
        assert_eq!(batch.files, [file_stamp::stamp_sync(&file).unwrap()]);
        Ok(())
    }

    // A slow tree must not hold a model round for the whole scan, and a failed
    // watch must not be rebuilt before every round.
    #[cfg(target_os = "macos")]
    #[test]
    fn slow_workspace_scans_time_out_and_back_off() -> io::Result<()> {
        use super::tracking::SCAN_BUDGET_OVERRIDE;
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        fs::write(root.join("file"), "x")?;
        let readers = Readers::default();
        let (session, known) = (SessionId::new(), BTreeMap::new());
        let changes = || native::changes(&readers, &root, Vec::new(), session, &known, true);
        SCAN_BUDGET_OVERRIDE.set(Some(Duration::ZERO));
        let timed_out = changes().err().map(|e| e.kind());
        SCAN_BUDGET_OVERRIDE.set(None);
        assert_eq!(timed_out, Some(io::ErrorKind::TimedOut));
        let backing_off = changes().err().map(|e| e.kind());
        assert_eq!(backing_off, Some(io::ErrorKind::WouldBlock));
        assert!(!lock(&readers).roots.contains_key(&root));
        let retry = (Instant::now(), super::tracking::RETRY_AFTER);
        lock(&readers).failed.insert(root.clone(), retry);
        let batch = changes()?.unwrap();
        assert_eq!(batch.files.len(), 1);
        assert!(!lock(&readers).failed.contains_key(&root));
        Ok(())
    }
}
