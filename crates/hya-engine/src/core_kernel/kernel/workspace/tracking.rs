//! Reader cursors, tracked paths and file system filters shared by local watchers.
use hya_domain::domain::event::FileStamp;
#[cfg(target_os = "macos")]
use std::collections::BTreeSet;
use std::{
    borrow::Cow,
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
    time::{Duration, Instant},
};

pub(super) fn remap<'a>(p: &'a Path, from: &Path, to: &Path) -> Cow<'a, Path> {
    if from != to
        && let Ok(rel) = p.strip_prefix(from)
    {
        return Cow::Owned(to.join(rel));
    }
    Cow::Borrowed(p)
}
pub(super) const MAX_ENTRIES: usize = 65_536;
// Each model round reconciles the workspace before it sends a request. A slow
// or very large tree must fall back to polling known files instead of holding
// the round until the entry budget is exhausted.
const SCAN_BUDGET: Duration = Duration::from_secs(3);
// After a watch fails, poll known files for this long before rebuilding it.
// Each further failure doubles the wait, so a tree that never fits is not
// walked again under the watch lock every 30 s.
pub(super) const RETRY_AFTER: Duration = Duration::from_secs(30);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(1800);
/// Roots whose watch could not be built: when to try again, and that wait.
pub(super) type Failed = HashMap<PathBuf, (Instant, Duration)>;
pub(super) fn backing_off(failed: &Failed, root: &Path) -> bool {
    failed.get(root).is_some_and(|&(t, _)| t > Instant::now())
}
pub(super) fn record_failure(failed: &mut Failed, root: &Path) {
    let wait = failed
        .get(root)
        .map_or(RETRY_AFTER, |&(_, w)| (w * 2).min(MAX_RETRY_AFTER));
    failed.insert(root.to_owned(), (Instant::now() + wait, wait));
}
#[cfg(test)]
thread_local! {
    pub(super) static SCAN_BUDGET_OVERRIDE: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
}
/// Wall-clock bound on one walk of a workspace tree.
pub(super) struct ScanDeadline(Instant);
impl ScanDeadline {
    pub(super) fn start() -> Self {
        #[cfg(test)]
        if let Some(budget) = SCAN_BUDGET_OVERRIDE.get() {
            return Self(Instant::now() + budget);
        }
        Self(Instant::now() + SCAN_BUDGET)
    }
    pub(super) fn expired(&self) -> bool {
        Instant::now() >= self.0
    }
    pub(super) fn check(&self) -> io::Result<()> {
        if self.expired() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "workspace scan deadline exceeded",
            ));
        }
        Ok(())
    }
}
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
// An unreadable directory (another user's volume, mode 700) holds nothing the
// session can stamp; skip it instead of dropping the whole root.
pub(super) fn readable<T>(r: io::Result<T>) -> io::Result<Option<T>> {
    match r {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(None),
        r => opt(r),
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
