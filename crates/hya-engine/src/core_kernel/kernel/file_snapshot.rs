use super::ToolFileCheckpoint;
use crate::tool::{
    effects::{ResourceKey, ToolCallEffects},
    path::resolve_file,
    project_scope::resolve_path,
};
use crate::{
    core_kernel::error::CoreError,
    store::{FileBlob, SessionStore},
};
use hya_native_v3_wire::domain::{
    Event, FileChange, FileState, MessageId, SessionId, ToolCallId, event::FileStamp,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, btree_map::Entry},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

pub type CapturedFiles = (Vec<FileBlob>, Option<Event>, Vec<FileStamp>);
pub const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
pub const MAX_SESSION_BLOB_BYTES: u64 = 256 * 1024 * 1024;
#[derive(Clone, Debug)]
enum Prior {
    Absent,
    NotFile,
    Content(Vec<u8>),
    // Keep bytes for comparison only when the change cannot be attributed to this tool.
    Observed(Vec<u8>, &'static str),
    Omitted(u64, Option<SystemTime>, &'static str),
}
#[derive(Clone, Debug, Default)]
pub struct FileCapture {
    reads: BTreeSet<PathBuf>,
    grep: Option<(PathBuf, Option<BTreeSet<ResourceKey>>)>,
    // One preimage per destination, one observation per name used by the tool.
    writes: BTreeMap<PathBuf, (BTreeSet<PathBuf>, Prior)>,
}

fn local_target(wd: &Path, raw: &str, keys: Option<&BTreeSet<ResourceKey>>) -> Option<PathBuf> {
    if raw.contains("://") {
        return None;
    }
    let path = resolve_file(wd, raw);
    if let Some(keys) = keys {
        // A mixed call may name a virtual document like a local file. Match
        // resolved path components even when a declared directory is new.
        let target = resolve_path(&path).ok()?;
        if !keys
            .iter()
            .any(|key| matches!(key, ResourceKey::Path(p) if target.starts_with(p.path())))
        {
            return None;
        }
    }
    Some(path)
}

impl FileCapture {
    pub(crate) fn retain_writes(&mut self, written: crate::tool::tool_host::WrittenFiles) {
        use crate::tool::tool_host::FileWrite;
        self.writes.retain(|target, (names, prior)| {
            let record = std::iter::once(target)
                .chain(names.iter())
                .find_map(|name| written.get(name));
            let Some(record) = record else { return false };
            if let Prior::Content(bytes) = prior {
                match record {
                    FileWrite::Opened => {}
                    FileWrite::Overwritten(content) => {
                        return content.as_bytes() != bytes.as_slice();
                    }
                    // A normalizer reports that it wrote, but not which bytes it left
                    // behind. Keep the preimage only for comparison if a job overlapped.
                    FileWrite::NormalizedDuringJob => {
                        *prior = Prior::Observed(
                            std::mem::take(bytes),
                            "normalized while a background job was running",
                        );
                    }
                }
            }
            true
        });
    }

    pub async fn before(tool: &str, input: &Value, wd: &Path) -> Self {
        Self::before_with_effects(tool, input, wd, None).await
    }

    pub(crate) async fn before_with_effects(
        tool: &str,
        input: &Value,
        wd: &Path,
        effects: Option<&ToolCallEffects>,
    ) -> Self {
        let mixed = effects.filter(|e| {
            e.read_set
                .iter()
                .chain(&e.write_set)
                .any(|t| matches!(t, ResourceKey::Uri(_)))
        });
        let local_write = |raw: &str| local_target(wd, raw, mixed.map(|e| &e.write_set));
        match tool {
            "read" | "lsp" | "grep" => {
                let raw = txt(input, "path")
                    .filter(|p| !p.is_empty())
                    .or_else(|| txt(input, "filePath"));
                let path = raw.and_then(|p| local_target(wd, p, mixed.map(|e| &e.read_set)));
                let grep = (tool == "grep"
                    && mixed.is_none_or(|e| {
                        e.read_set.iter().any(|k| matches!(k, ResourceKey::Path(_)))
                    }))
                .then(|| (wd.to_path_buf(), mixed.map(|e| e.read_set.clone())));
                Self {
                    reads: path.into_iter().collect(),
                    grep,
                    ..Self::default()
                }
            }
            "write" | "edit" | "apply_patch" | "patch" => {
                let paths: BTreeSet<_> = if matches!(tool, "write" | "edit") {
                    txt(input, "path")
                        .or_else(|| txt(input, "file_path"))
                        .and_then(local_write)
                        .into_iter()
                        .collect()
                } else {
                    crate::tool::path::patch_input_paths(input)
                        .filter_map(local_write)
                        .collect()
                };
                let mut cap = Self::default();
                cap.add_paths(paths).await;
                cap
            }
            _ => Self::default(),
        }
    }
    pub async fn add_paths(&mut self, paths: impl IntoIterator<Item = PathBuf>) {
        for path in paths {
            // FileChange stores UTF-8 names. A lossy spelling may name another file.
            if path.to_str().is_none() {
                continue;
            }
            // An unreadable target has no aliases we can prove. Keep the
            // named entry so read_prior can report it as omitted.
            let target = resolve_path(&path).unwrap_or_else(|_| path.clone());
            let (names, _) = match self.writes.entry(target) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let prior = read_prior(&path, MAX_FILE_BYTES).await;
                    entry.insert((BTreeSet::new(), prior))
                }
            };
            names.insert(path);
        }
    }
    pub fn merge_writes(&mut self, late: Self) {
        for (target, (names, prior)) in late.writes {
            let (existing, _) = self
                .writes
                .entry(target)
                .or_insert_with(|| (BTreeSet::new(), prior));
            existing.extend(names);
        }
    }

    pub async fn finish(
        self,
        store: &SessionStore,
        session: SessionId,
        message: MessageId,
        call: ToolCallId,
        output: Option<&Value>,
        ws: (&super::WorkspaceWatches, &Path),
    ) -> Result<CapturedFiles, CoreError> {
        let mut b = BatchBlobBudget::default();
        self.finish_in_wave(
            store,
            session,
            message,
            Some(call),
            output,
            ws,
            &mut b,
            &mut None,
        )
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_in_wave(
        self,
        store: &SessionStore,
        session: SessionId,
        message: MessageId,
        call: Option<ToolCallId>,
        output: Option<&Value>,
        ws: (&super::WorkspaceWatches, &Path),
        budget: &mut BatchBlobBudget,
        checkpoint: &mut Option<ToolFileCheckpoint>,
    ) -> Result<CapturedFiles, CoreError> {
        let Self {
            mut reads,
            grep,
            writes,
        } = self;
        if reads.is_empty() && grep.is_none() && writes.is_empty() {
            return Ok((vec![], None, vec![]));
        }
        let ((watches, wd), mut stamps) = (ws, Vec::new());
        if checkpoint.is_none() {
            *checkpoint = Some(watches.tool_cut(wd, session).await);
        }
        if let Some((wd, local_reads)) = grep
            && let Some(groups) = output
                .and_then(|out| out.pointer("/metadata/display/groups"))
                .and_then(Value::as_array)
        {
            reads.extend(
                groups
                    .iter()
                    .filter_map(|g| txt(g, "path"))
                    .filter_map(|p| local_target(&wd, p, local_reads.as_ref())),
            );
        }
        let mut changed = Vec::new();
        for (target, (mut names, prior)) in writes {
            reads.remove(&target);
            for name in &names {
                reads.remove(name);
            }
            // A moved link may have written a different file. Its preimage is unknown.
            for name in names.extract_if(.., |p| {
                p != &target && !resolve_path(p).is_ok_and(|now| now == target)
            }) {
                if output.is_some() || changed_since(&name, &prior).await {
                    if let Some(s) = stamp(&name).await {
                        stamps.push(s);
                    }
                    changed.push((
                        name,
                        Prior::Observed(Vec::new(), "link target changed during write"),
                        false,
                    ));
                }
            }
            let Some(first) = names.first() else { continue };
            let diff = changed_since(&target, &prior).await;
            let alias = names.len() > 1 || *first != target;
            if diff || output.is_some() {
                for name in &names {
                    if let Some(s) = stamp(name).await {
                        stamps.push(s);
                    }
                }
                if !names.contains(&target)
                    && target.to_str().is_some()
                    && let Some(s) = stamp(&target).await
                {
                    stamps.push(s);
                }
            }
            if diff {
                // Older sessions may already have an undo chain under a link name.
                let legacy = if alias && target.to_str().is_some() {
                    store
                        .with_projection(session, |pr| {
                            pr.session
                                .messages
                                .iter()
                                .flat_map(|m| &m.file_changes)
                                .rev()
                                .find(|f| {
                                    Path::new(&f.path) != target
                                        && names.contains(Path::new(&f.path))
                                })
                                .filter(|f| !f.pinned && f.before.restorable())
                                .map(|f| PathBuf::from(&f.path))
                        })
                        .await?
                } else {
                    None
                };
                if target.to_str().is_none() {
                    changed.push((first.clone(), prior, false));
                } else if let Some(path) = legacy {
                    changed.push((path, prior, false));
                } else {
                    // Reported and secondary writes can already be resolved here.
                    changed.push((target, prior, true));
                }
            }
        }
        if output.is_some() {
            for p in reads {
                if let Some(s) = stamp(&p).await
                    && s.size.is_some()
                {
                    stamps.push(s);
                }
            }
        }
        if let Some(cp) = checkpoint {
            cp.observe(&stamps);
        }
        if changed.is_empty() {
            return Ok((vec![], None, stamps));
        }
        let (mut blobs, mut files) = (vec![], Vec::with_capacity(changed.len()));
        for (p, prior, pinned) in changed {
            let observed = matches!(prior, Prior::Observed(..));
            let before = budget.keep_prior(store, session, prior, &mut blobs).await?;
            files.push(FileChange {
                path: p.to_string_lossy().into_owned(),
                before,
                observed,
                pinned,
            });
        }
        let ev = Event::FilesChanged {
            session,
            message,
            call,
            files,
        };
        Ok((blobs, Some(ev), stamps))
    }
}
fn txt<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str)
}
async fn stamp(p: &Path) -> Option<FileStamp> {
    let abs = std::path::absolute(p).ok()?;
    stamp_metadata(&abs, tokio::fs::metadata(&abs).await)
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn stamp_sync(p: &Path) -> Option<FileStamp> {
    stamp_metadata(p, std::fs::metadata(p))
}
pub(super) fn stamp_metadata(
    p: &Path,
    meta: std::io::Result<std::fs::Metadata>,
) -> Option<FileStamp> {
    let (mtime_ns, size) = match meta {
        Ok(m) if m.is_file() => {
            let ns = match m.modified().ok()?.duration_since(UNIX_EPOCH) {
                Ok(d) => d.as_nanos() as i128,
                Err(e) => -(e.duration().as_nanos() as i128),
            };
            (Some(i64::try_from(ns).ok()?), Some(m.len()))
        }
        Ok(_) => (None, None),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            (None, None)
        }
        Err(_) => return None,
    };
    Some(FileStamp {
        path: p.to_string_lossy().into_owned(),
        mtime_ns,
        size,
    })
}
pub(super) async fn external_changes(known: &BTreeMap<String, FileStamp>) -> Vec<FileStamp> {
    let mut out = vec![];
    for (p, b) in known {
        if let Some(a) = stamp(Path::new(p)).await
            && a != *b
        {
            out.push(a);
        }
    }
    out
}
pub fn observation(session: SessionId, external: bool, files: Vec<FileStamp>) -> Option<Event> {
    (!files.is_empty()).then_some(Event::FilesObserved {
        session,
        external,
        files,
    })
}
async fn read_prior(p: &Path, limit: u64) -> Prior {
    let m = match tokio::fs::metadata(p).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Prior::Absent,
        Err(_) => return Prior::Omitted(0, None, "unreadable"),
    };
    if !m.is_file() {
        return Prior::NotFile;
    }
    let omitted = |r| Prior::Omitted(m.len(), m.modified().ok(), r);
    if m.len() > limit {
        return omitted(if m.len() > MAX_FILE_BYTES {
            "too_large"
        } else {
            "snapshot_budget"
        });
    }
    tokio::fs::read(p)
        .await
        .map_or_else(|_| omitted("unreadable"), Prior::Content)
}
pub(crate) async fn verify_restore_snapshot(path: &Path, saved: &FileState) -> Result<(), String> {
    let unchanged = match saved {
        FileState::Absent => matches!(
            tokio::fs::symlink_metadata(path).await,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound
        ),
        FileState::Stored { hash, size } => match read_prior(path, *size).await {
            Prior::Content(bytes) => {
                bytes.len() as u64 == *size && format!("{:x}", Sha256::digest(&bytes)) == *hash
            }
            _ => false,
        },
        FileState::Omitted { .. } => unreachable!("restore checks a restorable snapshot"),
    };
    if unchanged {
        Ok(())
    } else {
        Err("file changed since the snapshot; file left unchanged".into())
    }
}
async fn changed_since(p: &Path, prior: &Prior) -> bool {
    match (prior, tokio::fs::metadata(p).await.ok()) {
        (Prior::Absent, None) => false,
        (Prior::Absent, Some(m)) => m.is_file(),
        (Prior::NotFile, m) => m.is_some_and(|m| m.is_file()),
        (Prior::Content(_) | Prior::Observed(..) | Prior::Omitted(..), None) => true,
        (Prior::Content(b) | Prior::Observed(b, _), Some(m)) => {
            !m.is_file()
                || m.len() != b.len() as u64
                || tokio::fs::read(p).await.map_or(true, |c| c != *b)
        }
        (Prior::Omitted(len, modified, _), Some(m)) => {
            !m.is_file() || m.len() != *len || m.modified().ok() != *modified
        }
    }
}
#[derive(Default)]
enum BudgetState {
    #[default]
    Unloaded,
    Loaded(u64, HashSet<String>),
    Unavailable,
}
#[derive(Default)]
pub struct BatchBlobBudget(BudgetState);
impl BatchBlobBudget {
    pub async fn load(store: &SessionStore, session: SessionId) -> Result<Self, CoreError> {
        let inv = store.file_blob_inventory(session).await?;
        Ok(Self(BudgetState::Loaded(
            inv.values().sum(),
            inv.into_keys().collect(),
        )))
    }
    pub async fn snapshot_path(
        &mut self,
        store: &SessionStore,
        session: SessionId,
        path: &Path,
    ) -> Result<FileState, CoreError> {
        let mut blobs = vec![];
        let prior = read_prior(path, MAX_FILE_BYTES).await;
        let st = self.keep_prior(store, session, prior, &mut blobs).await?;
        if let Some((h, b)) = blobs.pop() {
            store.put_file_blob(session, &h, &b).await?;
        }
        Ok(st)
    }
    async fn keep_prior(
        &mut self,
        store: &SessionStore,
        session: SessionId,
        prior: Prior,
        blobs: &mut Vec<FileBlob>,
    ) -> Result<FileState, CoreError> {
        let omitted = |size, r: &str| {
            Ok(FileState::Omitted {
                size,
                reason: r.into(),
            })
        };
        let bytes = match prior {
            Prior::Absent | Prior::NotFile => return Ok(FileState::Absent),
            Prior::Content(b) => b,
            Prior::Observed(b, r) => return omitted(b.len() as u64, r),
            Prior::Omitted(size, _, r) => return omitted(size, r),
        };
        let size = bytes.len() as u64;
        if matches!(self.0, BudgetState::Unloaded) {
            match store.file_blob_inventory(session).await {
                Ok(inv) => {
                    self.0 = BudgetState::Loaded(inv.values().sum(), inv.into_keys().collect())
                }
                Err(e) if e.is_storage_fault() => {
                    self.0 = BudgetState::Unavailable;
                    return omitted(size, "store unavailable");
                }
                Err(e) => return Err(e.into()),
            }
        }
        let BudgetState::Loaded(used, hashes) = &mut self.0 else {
            return omitted(size, "store unavailable");
        };
        let hash = format!("{:x}", Sha256::digest(&bytes));
        if !hashes.contains(&hash) {
            if used.saturating_add(size) > MAX_SESSION_BLOB_BYTES {
                return omitted(size, "session_cap");
            }
            *used += size;
            hashes.insert(hash.clone());
            blobs.push((hash.clone(), bytes));
        }
        Ok(FileState::Stored { hash, size })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn mixed_effects_do_not_capture_an_unrelated_local_namesake() {
        use crate::tool::effects::{EffectClass, Exclusivity, ReportedEffects};
        let dir = tempfile::tempdir().unwrap();
        let effects = ReportedEffects {
            class: EffectClass::WorkspaceWrite,
            exclusivity: Exclusivity::Concurrent,
            reads: vec!["config.txt".into()],
            writes: vec!["virt://doc.txt".into(), "cache.txt".into()],
        }
        .resolve(dir.path());
        let cap = FileCapture::before_with_effects(
            "write",
            &json!({"path":"doc.txt", "cache":"cache.txt"}),
            dir.path(),
            Some(&effects),
        )
        .await;
        assert!(cap.writes.is_empty());
        let read = FileCapture::before_with_effects(
            "read",
            &json!({"path":"config.txt"}),
            dir.path(),
            Some(&effects),
        )
        .await;
        assert!(read.reads.contains(&dir.path().join("config.txt")));
    }

    #[tokio::test]
    async fn mixed_grep_observes_local_groups_without_an_input_path() {
        use crate::tool::effects::{EffectClass, Exclusivity, ReportedEffects};
        let dir = tempfile::tempdir().unwrap();
        let effects = ReportedEffects {
            class: EffectClass::ReadOnly,
            exclusivity: Exclusivity::Concurrent,
            reads: vec!["src.txt".into(), "virt://index".into()],
            writes: vec!["cache".into()],
        }
        .resolve(dir.path());
        std::fs::write(dir.path().join("src.txt"), "needle").unwrap();
        std::fs::write(dir.path().join("index"), "unrelated").unwrap();
        let mut cap = FileCapture::before_with_effects(
            "grep",
            &json!({"pattern":"needle"}),
            dir.path(),
            Some(&effects),
        )
        .await;
        // A static write selector can add a cache alongside queried read targets.
        cap.add_paths([dir.path().join("cache")]).await;
        std::fs::write(dir.path().join("cache"), "result").unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let watches = super::super::WorkspaceWatches::default();
        let (_, event, stamps) = cap
            .finish(
                &store,
                SessionId::new(),
                MessageId::new(),
                ToolCallId::new(),
                Some(&json!({"metadata":{"display":{"groups":[{"path":"src.txt"},{"path":"index"}]}}})),
                (&watches, dir.path()),
            )
            .await
            .unwrap();
        assert!(
            stamps.iter().any(|s| s.path.ends_with("src.txt")),
            "{stamps:?}"
        );
        assert!(stamps.iter().any(|s| s.path.ends_with("cache")));
        assert_eq!(stamps.len(), 2);
        let Some(Event::FilesChanged { files, .. }) = event else {
            panic!()
        };
        assert_eq!(files.len(), 1);
        assert!(files[0].path.ends_with("cache"));
    }

    #[tokio::test]
    async fn a_link_retargeted_during_a_write_has_no_reliable_preimage() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let link = root.join("link");
        std::fs::write(root.join("a"), "old").unwrap();
        std::fs::write(root.join("b"), "other").unwrap();
        std::os::unix::fs::symlink("a", &link).unwrap();
        let cap = FileCapture::before("write", &json!({"path":"link"}), &root).await;
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("b", &link).unwrap();
        std::fs::write(&link, "new").unwrap();

        let store = SessionStore::connect_memory().await.unwrap();
        let watches = super::super::WorkspaceWatches::default();
        let (_, event, stamps) = cap
            .finish(
                &store,
                SessionId::new(),
                MessageId::new(),
                ToolCallId::new(),
                Some(&json!({})),
                (&watches, &root),
            )
            .await
            .unwrap();
        let Some(Event::FilesChanged { files, .. }) = event else {
            panic!()
        };
        assert_eq!(files.len(), 1);
        assert!(
            matches!(&files[0].before, FileState::Omitted { reason, .. }
            if reason == "link target changed during write"),
            "{files:?}"
        );
        assert_eq!(files[0].path, link.to_string_lossy());
        assert!(files[0].observed);
        assert!(!stamps.iter().any(|s| s.path.ends_with("/a")));
    }

    #[tokio::test]
    async fn patch_updates_every_alias_but_saves_one_destination() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let target = root.join("target");
        std::fs::write(&target, "old").unwrap();
        for name in ["a", "z"] {
            std::os::unix::fs::symlink("target", root.join(name)).unwrap();
        }
        let old = stamp(&root.join("z")).await.unwrap();
        let mut known = BTreeMap::from([(old.path.clone(), old)]);
        let cap = FileCapture::before(
            "apply_patch",
            &json!({"patchText":"*** Begin Patch\n*** Update File: a\n@@\n-old\n+new\n*** Update File: z\n@@\n-new\n+changed\n*** End Patch"}),
            &root,
        )
        .await;
        std::fs::write(root.join("a"), "changed").unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let watches = super::super::WorkspaceWatches::default();
        let (_, event, stamps) = cap
            .finish(
                &store,
                SessionId::new(),
                MessageId::new(),
                ToolCallId::new(),
                Some(&json!({})),
                (&watches, &root),
            )
            .await
            .unwrap();
        known.extend(stamps.into_iter().map(|s| (s.path.clone(), s)));
        assert_eq!(external_changes(&known).await, vec![]);
        let Some(Event::FilesChanged { files, .. }) = event else {
            panic!()
        };
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, target.to_string_lossy());
        assert!(files[0].pinned);
    }

    #[tokio::test]
    async fn writes_preserve_the_observed_link_name_across_sessions() {
        use crate::tool::effects::{EffectClass, Exclusivity, ReportedEffects};
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("link.txt");
        let file = dir.path().join("target.txt");
        std::os::unix::fs::symlink("target.txt", &link).unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let watches = super::super::WorkspaceWatches::default();
        let session = SessionId::new();
        let mixed = ReportedEffects {
            class: EffectClass::WorkspaceWrite,
            exclusivity: Exclusivity::Concurrent,
            reads: vec![],
            writes: vec!["link.txt".into(), "virt://entry".into()],
        }
        .resolve(dir.path());
        for effects in [None, Some(&mixed)] {
            std::fs::write(&file, "a").unwrap();
            // A previous read observed the link by its original spelling.
            let old = stamp(&link).await.unwrap();
            let mut known = BTreeMap::from([(old.path.clone(), old)]);
            let mut cap = FileCapture::before_with_effects(
                "write",
                &json!({"path":"link.txt"}),
                dir.path(),
                effects,
            )
            .await;
            if effects.is_some() {
                cap.add_paths([file.canonicalize().unwrap()]).await;
            }
            std::fs::write(&link, "bb").unwrap();
            let (_, event, stamps) = cap
                .finish(
                    &store,
                    session,
                    MessageId::new(),
                    ToolCallId::new(),
                    Some(&json!({})),
                    (&watches, dir.path()),
                )
                .await
                .unwrap();
            known.extend(stamps.into_iter().map(|s| (s.path.clone(), s)));
            assert_eq!(external_changes(&known).await, vec![]);
            let Some(Event::FilesChanged { files, .. }) = event else {
                panic!()
            };
            assert_eq!(files.len(), 1);
            let target = file.canonicalize().unwrap();
            assert!(known.contains_key(target.to_str().unwrap()));
            assert_eq!(files[0].path, target.to_string_lossy());
        }
    }

    #[tokio::test]
    async fn capture_write_edit_read_and_blob_dedup_workflow() {
        let dir = tempfile::tempdir().unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let (session, msg, watches) = (
            SessionId::new(),
            MessageId::new(),
            super::super::WorkspaceWatches::default(),
        );
        let f = dir.path().join("a.txt");
        std::fs::write(&f, "before").unwrap();
        let cap = FileCapture::before("edit", &json!({"path": "a.txt"}), dir.path()).await;
        std::fs::write(&f, "after").unwrap();
        let mut budget = BatchBlobBudget::default();
        let (blobs, ev, stamps) = cap
            .finish_in_wave(
                &store,
                session,
                msg,
                Some(ToolCallId::new()),
                Some(&json!({})),
                (&watches, dir.path()),
                &mut budget,
                &mut None,
            )
            .await
            .unwrap();
        assert_eq!(blobs.len(), 1);
        assert!(matches!(ev, Some(Event::FilesChanged { ref files, .. }) if files.len() == 1));
        assert!(observation(session, false, stamps).is_some());

        let f2 = dir.path().join("b.txt");
        std::fs::write(&f2, "before").unwrap();
        let cap2 = FileCapture::before("write", &json!({"path": "b.txt"}), dir.path()).await;
        std::fs::write(&f2, "changed").unwrap();
        let (blobs2, _, _) = cap2
            .finish_in_wave(
                &store,
                session,
                msg,
                Some(ToolCallId::new()),
                Some(&json!({})),
                (&watches, dir.path()),
                &mut budget,
                &mut None,
            )
            .await
            .unwrap();
        assert!(blobs2.is_empty());
    }

    #[tokio::test]
    async fn bash_records_no_file_changes_in_git_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        assert!(
            std::process::Command::new("git")
                .args(["init", "-q"])
                .current_dir(root)
                .status()
                .unwrap()
                .success()
        );
        let cap =
            FileCapture::before("bash", &json!({"command": "echo fresh > new.txt"}), root).await;
        std::fs::write(root.join("new.txt"), "fresh").unwrap();
        let store = SessionStore::connect_memory().await.unwrap();
        let watches = super::super::WorkspaceWatches::default();
        let (blobs, changes, stamps) = cap
            .finish(
                &store,
                SessionId::new(),
                MessageId::new(),
                ToolCallId::new(),
                Some(&json!({})),
                (&watches, root),
            )
            .await
            .unwrap();
        assert!(blobs.is_empty() && changes.is_none() && stamps.is_empty());
    }
}
