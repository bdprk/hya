//! Compute observed changes and advance a reader only after the caller commits them.
#[cfg(target_os = "macos")]
use super::macos;
use hya_domain::domain::event::FileStamp;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use {
    super::{
        Registry,
        tracking::{MAX_ENTRIES, ScanDeadline, allowed, lock, readable, remap},
    },
    crate::core_kernel::kernel::file_stamp,
    hya_domain::domain::SessionId,
    std::{
        collections::BTreeMap,
        fs, io,
        path::{Path, PathBuf},
        sync::{Arc, Mutex},
    },
};
#[cfg(target_os = "linux")]
use {
    super::{
        linux::HUB,
        tracking::{backing_off, record_failure},
    },
    std::{collections::HashMap, time::Instant},
};

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) type Readers = Arc<Mutex<Registry>>;
#[derive(Default)]
pub(in crate::core_kernel::kernel) struct Batch {
    pub files: Vec<FileStamp>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(super) cut: Option<(Readers, PathBuf, SessionId, u64)>,
}
impl Batch {
    pub(in crate::core_kernel::kernel) fn tool_observed(&self, _files: &[FileStamp]) {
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
    pub(in crate::core_kernel::kernel) fn committed(self) {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some((rs, root, sid, rev)) = self.cut
            && let Some(r) = lock(&rs).sessions.get_mut(&(root, sid))
        {
            r.cut = Some(r.cut.unwrap_or(0).max(rev));
            r.own.retain(|_, (v, _)| *v > rev);
        }
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn changes(
    readers: &Readers,
    dir: &Path,
    exclusions: Vec<PathBuf>,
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
    let mut ex = exclusions;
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
        if backing_off(&h.failed, root) {
            return Ok(None);
        }
        if !(h.roots.contains_key(root) && h.dirs.contains_key(root)) {
            if h.watch_tree(root, root, &ex, &ScanDeadline::start())
                .is_err()
            {
                record_failure(&mut h.failed, root);
                return Ok(None);
            }
            h.failed.remove(root);
            h.register(root, ex.clone());
        }
        let rev = h.fence()?;
        // A subtree the fence could not watch again drops the whole root.
        let Some(w) = h.roots.get(root) else {
            return Ok(None);
        };
        let mut rm = lock(readers);
        let r = rm.sessions.entry((root.to_owned(), session)).or_default();
        r.last = Instant::now();
        let d = r.cut.filter(|&v| v >= w.floor).map(|v| {
            let it = w.log.iter().rev().take_while(|(_, r)| **r > v);
            it.map(|(p, r)| (p.clone(), *r)).collect::<BTreeMap<_, _>>()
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
    let deadline = ScanDeadline::start();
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
            if walked > MAX_ENTRIES || deadline.expired() {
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
                let rd = match readable(fs::read_dir(&p)) {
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
            if let Some(after) = file_stamp::stamp_sync(p)
                && (before != Some(&after) || (!full && !own_same(&after)))
            {
                files.push(after);
            }
            continue;
        }
        let meta = match p.parent().map(fs::canonicalize).transpose() {
            Ok(par) if par.as_deref() == remap(p, dir, root).parent() => fs::symlink_metadata(p),
            Ok(_) => Err(io::ErrorKind::NotFound.into()),
            Err(e) => Err(e),
        };
        if let Some(after) = file_stamp::stamp_metadata(p, meta)
            && (after.size.is_some() || before.is_some_and(|s| s.size.is_some()))
            && (full || !own_same(&after))
        {
            files.push(after);
        }
    }
    #[cfg(target_os = "macos")]
    let polled = poll.iter().filter_map(|name| known.get_key_value(name));
    // The watch covers a known file only when its directory resolves to
    // itself and the file is not a link. Resolve each directory once.
    #[cfg(target_os = "linux")]
    let polled = {
        let mut alias = HashMap::<&Path, bool>::new();
        known.iter().filter(move |&(name, _)| {
            let p = Path::new(name);
            !allowed(root, p, &ex)
                || p.parent().is_some_and(|d| {
                    *alias
                        .entry(d)
                        .or_insert_with(|| d.canonicalize().is_ok_and(|c| c != d))
                })
                || p.is_symlink()
        })
    };
    for (name, before) in polled {
        if let Some(after) = file_stamp::stamp_sync(Path::new(name))
            && after != *before
        {
            files.push(after);
        }
    }
    let cut = Some((readers.clone(), root.to_owned(), session, rev));
    Ok(Some(Batch { files, cut }))
}
