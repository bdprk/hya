use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};

use crate::app::lock_unpoison;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum WatchPath {
    File,
    Tree,
    PluginTree,
}
type Targets = BTreeSet<(PathBuf, WatchPath)>;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(not(unix))]
    created: Option<std::time::SystemTime>,
}

impl FileIdentity {
    pub(crate) fn read(path: &Path) -> std::io::Result<Option<Self>> {
        match std::fs::metadata(path) {
            Ok(m) => Ok(Some(Self::from_metadata(&m))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
    fn from_metadata(m: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;
        Self {
            #[cfg(unix)]
            device: m.dev(),
            #[cfg(unix)]
            inode: m.ino(),
            #[cfg(not(unix))]
            created: m.created().ok(),
        }
    }
}

pub(crate) struct FileChanges {
    #[cfg(test)]
    pub(crate) path_updates: AtomicU64,
    generation: Arc<AtomicU64>,
    notify: Arc<tokio::sync::Notify>,
    unreliable: Arc<AtomicBool>,
    polling: AtomicBool,
    targets: Arc<RwLock<Targets>>,
    state: Mutex<WatchState>,
}

struct WatchState {
    native: Option<RecommendedWatcher>,
    polling: Option<FingerprintPoller>,
    watched: BTreeMap<PathBuf, (RecursiveMode, FileIdentity)>,
}

impl FileChanges {
    pub fn new() -> Self {
        let (generation, notify, unreliable, targets) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(AtomicBool::new(false)),
            Arc::new(RwLock::new(Targets::new())),
        );
        let (g, n, u, t) = (
            Arc::clone(&generation),
            Arc::clone(&notify),
            Arc::clone(&unreliable),
            Arc::clone(&targets),
        );
        let native = (RecommendedWatcher::kind() != notify::WatcherKind::PollWatcher)
            .then(|| {
                RecommendedWatcher::new(
                    move |res: notify::Result<Event>| {
                        let Ok(ev) = res else {
                            u.store(true, Ordering::Release);
                            g.fetch_add(1, Ordering::Release);
                            n.notify_waiters();
                            return;
                        };
                        let hit = ev.need_rescan()
                            || (!matches!(ev.kind, EventKind::Access(_))
                                && t.read()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .iter()
                                    .any(|(tgt, mode)| {
                                        ev.paths.iter().any(|p| {
                                            tgt.starts_with(p)
                                                || match mode {
                                                    WatchPath::File => false,
                                                    WatchPath::Tree => p.starts_with(tgt),
                                                    WatchPath::PluginTree => {
                                                        p.strip_prefix(tgt).is_ok_and(|rel| {
                                                            rel.components().count() == 1
                                                                || rel.file_name().is_some_and(
                                                                    |n| n == "plugin.toml",
                                                                )
                                                        })
                                                    }
                                                }
                                        })
                                    }));
                        if hit {
                            g.fetch_add(1, Ordering::Release);
                            n.notify_waiters();
                        }
                    },
                    Config::default().with_follow_symlinks(false),
                )
                .ok()
            })
            .flatten();
        let polling = AtomicBool::new(native.is_none());
        Self {
            #[cfg(test)]
            path_updates: AtomicU64::new(0),
            generation,
            notify,
            unreliable,
            polling,
            targets,
            state: Mutex::new(WatchState {
                native,
                polling: None,
                watched: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn generation(&self) -> Option<u64> {
        (!self.unreliable.load(Ordering::Acquire)).then(|| self.generation.load(Ordering::Acquire))
    }
    pub(crate) fn native_generation(&self) -> Option<u64> {
        (!self.polling.load(Ordering::Acquire))
            .then(|| self.generation())
            .flatten()
    }
    pub(crate) fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.notify.notify_waiters();
    }
    pub(crate) fn subscribe_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }

    pub(crate) fn set_paths(&self, paths: impl IntoIterator<Item = (PathBuf, WatchPath)>) {
        #[cfg(test)]
        self.path_updates.fetch_add(1, Ordering::Relaxed);
        let Ok(cwd) = std::env::current_dir() else {
            self.unreliable.store(true, Ordering::Release);
            return;
        };
        let mut targets = Targets::new();
        for (p, mode) in paths {
            let p = cwd.join(p);
            #[cfg(target_os = "macos")]
            let p = if mode == WatchPath::Tree {
                event_tree_path(&mut targets, &p).unwrap_or(p)
            } else {
                p
            };
            match mode {
                WatchPath::File => add_file_target(&mut targets, &p),
                WatchPath::PluginTree => {
                    if let Ok(r) = p.canonicalize() {
                        targets.insert((r, mode));
                    }
                    if let Ok(es) = std::fs::read_dir(&p) {
                        for e in es.flatten() {
                            add_file_target(&mut targets, &e.path().join("plugin.toml"));
                        }
                    }
                }
                WatchPath::Tree => {}
            }
            targets.insert((p, mode));
        }
        let mut state = lock_unpoison(&self.state);
        let st = &mut *state;
        *self
            .targets
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = targets.clone();
        let mut desired = BTreeMap::new();
        for (p, mode) in &targets {
            if *mode != WatchPath::File
                && let Some(id) = dir_id(p)
            {
                desired.insert(p.clone(), (RecursiveMode::Recursive, id));
            }
            if let Some((anc, id)) = p
                .parent()
                .into_iter()
                .flat_map(Path::ancestors)
                .find_map(|d| Some((d, dir_id(d)?)))
            {
                desired
                    .entry(anc.to_path_buf())
                    .or_insert((RecursiveMode::NonRecursive, id));
            }
        }
        if let Some(native) = &mut st.native {
            let ok = !self.unreliable.load(Ordering::Acquire)
                && (|| -> notify::Result<()> {
                    for (p, prev) in &st.watched {
                        if desired.get(p) != Some(prev) {
                            let _ = native.unwatch(p);
                        }
                    }
                    for (p, next) in &desired {
                        if st.watched.get(p) != Some(next) {
                            native.watch(p, next.0)?;
                        }
                    }
                    Ok(())
                })()
                .is_ok();
            if ok {
                st.watched = desired;
                return;
            }
            self.polling.store(true, Ordering::Release);
            st.native = None;
            st.watched.clear();
        }
        if let Some(poller) = &st.polling {
            poller.watch(targets);
            return;
        }
        st.polling = FingerprintPoller::new(
            Arc::clone(&self.generation),
            Arc::clone(&self.notify),
            targets,
        )
        .ok();
        self.unreliable
            .store(st.polling.is_none(), Ordering::Release);
    }
}

// FSEvents reports physical paths (e.g. /private/var for /var). Resolve
// the longest existing prefix even when a project has no .hya/bundles yet,
// so the first creation matches the non-recursive ancestor watch as well.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn event_tree_path(targets: &mut Targets, path: &Path) -> Option<PathBuf> {
    // lstat follows the final link when its spelling ends in a slash.
    for ancestor in path.components().as_path().ancestors() {
        if let Ok(mut resolved) = ancestor.canonicalize() {
            // Replacing any link on the way to the tree is reported in
            // its physical parent, outside the previously resolved tree.
            if resolved != ancestor {
                for link in ancestor.ancestors().filter(|p| p.is_symlink()) {
                    let name = link.parent()?.canonicalize().ok()?.join(link.file_name()?);
                    targets.insert((name, WatchPath::File));
                }
            }
            if ancestor != path {
                resolved.push(path.strip_prefix(ancestor).ok()?);
            }
            return Some(resolved);
        }
    }
    None
}

#[cfg(all(test, unix))]
#[test]
fn tree_watch_tracks_the_link_and_its_current_destination() -> std::io::Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let link = root.join("bundles");
    for name in ["one", "two"] {
        let dest = root.join(name);
        std::fs::create_dir_all(dest.join("skills"))?;
        symlink(&dest, root.join("next"))?;
        std::fs::rename(root.join("next"), &link)?;
        let mut targets = Targets::new();
        for suffix in ["", "skills", "missing"] {
            targets.clear();
            assert_eq!(
                event_tree_path(&mut targets, &link.join(suffix)),
                Some(dest.join(suffix))
            );
            assert!(targets.contains(&(link.clone(), WatchPath::File)));
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "macos"))]
#[test]
fn fsevents_observes_retargeted_skill_tree() -> std::io::Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let link = root.join(".hya");
    let tree = link.join("skills");
    for dest in ["one", "two"] {
        std::fs::create_dir_all(root.join(dest).join("skills"))?;
    }
    symlink(root.join("one"), &link)?;
    let changes = FileChanges::new();
    for replace in [true, false] {
        changes.set_paths([(tree.clone(), WatchPath::Tree)]);
        let start = changes
            .native_generation()
            .ok_or_else(|| std::io::Error::other("native watch unavailable"))?;
        if replace {
            symlink(root.join("two"), root.join("next"))?;
            std::fs::rename(root.join("next"), &link)?;
        } else {
            std::fs::write(root.join("two/skills/SKILL.md"), "skill")?;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while changes.native_generation() == Some(start) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            changes.native_generation().is_some_and(|g| g > start),
            "replace={replace}"
        );
    }
    Ok(())
}

fn dir_id(p: &Path) -> Option<FileIdentity> {
    let m = std::fs::metadata(p).ok()?;
    m.is_dir().then(|| FileIdentity::from_metadata(&m))
}

fn add_file_target(targets: &mut Targets, path: &Path) {
    targets.insert((path.to_owned(), WatchPath::File));
    if let Ok(r) = path.canonicalize() {
        targets.insert((r, WatchPath::File));
    } else if let (Some(p), Some(n)) = (path.parent(), path.file_name())
        && let Ok(r) = p.canonicalize()
    {
        targets.insert((r.join(n), WatchPath::File));
    }
}

#[derive(PartialEq, Eq)]
struct Stamp(FileIdentity, Option<std::time::SystemTime>, u64);

fn fingerprint(paths: &Targets) -> BTreeMap<PathBuf, Stamp> {
    fn rec(out: &mut BTreeMap<PathBuf, Stamp>, p: &Path, tree: bool) {
        let Ok(m) = std::fs::symlink_metadata(p) else {
            return;
        };
        out.insert(
            p.to_owned(),
            Stamp(FileIdentity::from_metadata(&m), m.modified().ok(), m.len()),
        );
        if tree
            && m.is_dir()
            && let Ok(es) = std::fs::read_dir(p)
        {
            for e in es.flatten() {
                rec(out, &e.path(), true);
            }
        }
    }
    let mut out = BTreeMap::new();
    for (p, mode) in paths {
        rec(&mut out, p, *mode == WatchPath::Tree);
        if *mode == WatchPath::PluginTree
            && let Ok(es) = std::fs::read_dir(p)
        {
            for e in es.flatten() {
                let d = e.path();
                rec(&mut out, &d, false);
                let mut m = Targets::new();
                add_file_target(&mut m, &d.join("plugin.toml"));
                for (mp, _) in m {
                    rec(&mut out, &mp, false);
                }
            }
        }
    }
    out
}

struct FingerprintPoller {
    generation: Arc<AtomicU64>,
    notify: Arc<tokio::sync::Notify>,
    work: Arc<Mutex<(Targets, BTreeMap<PathBuf, Stamp>)>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FingerprintPoller {
    fn new(
        generation: Arc<AtomicU64>,
        notify: Arc<tokio::sync::Notify>,
        paths: Targets,
    ) -> std::io::Result<Self> {
        let work = Arc::new(Mutex::new((paths.clone(), fingerprint(&paths))));
        let stop = Arc::new(AtomicBool::new(false));
        let (w, s, g, n) = (
            Arc::clone(&work),
            Arc::clone(&stop),
            Arc::clone(&generation),
            Arc::clone(&notify),
        );
        let thread = std::thread::Builder::new()
            .name("hya-file-watch".into())
            .spawn(move || {
                while !s.load(Ordering::Acquire) {
                    std::thread::park_timeout(Duration::from_millis(250));
                    if s.load(Ordering::Acquire) {
                        break;
                    }
                    let mut job = lock_unpoison(&w);
                    let fresh = fingerprint(&job.0);
                    if fresh != job.1 {
                        job.1 = fresh;
                        g.fetch_add(1, Ordering::Release);
                        n.notify_waiters();
                    }
                }
            })?;
        Ok(Self {
            generation,
            notify,
            work,
            stop,
            thread: Some(thread),
        })
    }
    fn watch(&self, paths: Targets) {
        let mut job = lock_unpoison(&self.work);
        if job.0 != paths {
            let next = fingerprint(&paths);
            if fingerprint(&job.0) != job.1 {
                self.generation.fetch_add(1, Ordering::Release);
                self.notify.notify_waiters();
            }
            *job = (paths, next);
        }
    }
}

impl Drop for FingerprintPoller {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            t.thread().unpark();
            let _ = t.join();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subscribe_notify_wakes_on_invalidate_and_watched_file_write() {
        let changes = FileChanges::new();
        let notify = changes.subscribe_notify();

        let waiter = tokio::spawn({
            let notify = Arc::clone(&notify);
            async move {
                notify.notified().await;
            }
        });
        tokio::task::yield_now().await;
        changes.invalidate();
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("bundles.db");
        std::fs::write(&target, b"v1").unwrap();
        changes.set_paths([(target.clone(), WatchPath::File)]);
        let before = changes.generation();

        let file_waiter = tokio::spawn({
            let notify = Arc::clone(&notify);
            async move {
                notify.notified().await;
            }
        });
        tokio::task::yield_now().await;
        std::fs::write(&target, b"v2").unwrap();
        tokio::time::timeout(Duration::from_secs(3), file_waiter)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(changes.generation(), before);
    }
}
