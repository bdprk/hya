//! Shared file metadata sampling for tool capture and workspace observation.
use hya_domain::domain::{Event, SessionId, event::FileStamp};
use std::{collections::BTreeMap, path::Path, time::UNIX_EPOCH};
pub(super) async fn stamp(p: &Path) -> Option<FileStamp> {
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
/// Blocking: callers run the whole batch on one blocking thread.
pub(super) fn external_changes(known: &BTreeMap<String, FileStamp>) -> Vec<FileStamp> {
    known
        .iter()
        .filter_map(|(p, b)| {
            let abs = std::path::absolute(p).ok()?;
            stamp_metadata(&abs, std::fs::metadata(&abs)).filter(|a| a != b)
        })
        .collect()
}
pub fn observation(session: SessionId, external: bool, files: Vec<FileStamp>) -> Option<Event> {
    (!files.is_empty()).then_some(Event::FilesObserved {
        session,
        external,
        files,
    })
}
