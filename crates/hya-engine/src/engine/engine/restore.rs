//! Select local undo targets and restore them atomically.
use super::{
    FileState, MessageProjection, Path, PathBuf, SessionId, SessionStore, verify_restore_snapshot,
};
use crate::tool::project_scope::resolve_path;
use hya_native_v3_wire::domain::FileChangeRecord;
use rustix::fs::{self, AtFlags, Mode, OFlags};
use std::{
    collections::{HashMap, hash_map::Entry},
    io,
    os::fd::OwnedFd,
};
use tokio::io::AsyncWriteExt;

pub(super) fn selected_changes<'a>(
    messages: impl Iterator<Item = &'a MessageProjection>,
) -> impl Iterator<Item = &'a FileChangeRecord> {
    let mut positions = HashMap::new();
    let mut selected = Vec::new();
    for change in messages.flat_map(|m| &m.file_changes) {
        match positions.entry(change.path.as_str()) {
            Entry::Vacant(slot) => {
                slot.insert(selected.len());
                selected.push(change);
            }
            // An unattributed change must not be undone by an earlier tool snapshot.
            Entry::Occupied(slot) if change.observed && !change.before.restorable() => {
                selected[*slot.get()] = change;
            }
            _ => {}
        }
    }
    selected.into_iter()
}

pub(super) struct RestorePath {
    pub name: String,
    pub pinned: bool,
}

impl RestorePath {
    pub fn path(&self) -> &Path {
        Path::new(&self.name)
    }

    pub fn destination(&self) -> Result<PathBuf, String> {
        let target = resolve_path(self.path()).map_err(|_| "could not resolve file destination")?;
        if self.pinned && target != self.path() {
            return Err("file destination changed; file left unchanged".into());
        }
        Ok(target)
    }

    pub async fn verify(&self, state: &FileState) -> Result<(), String> {
        let destination = self.destination()?;
        verify_restore_snapshot(&destination, state).await?;
        self.verify_location(&destination)
    }

    pub async fn write_state(
        &self,
        store: &SessionStore,
        session: SessionId,
        state: &FileState,
        expected: &FileState,
    ) -> Result<(), String> {
        let bytes = match state {
            FileState::Stored { hash, .. } => Some(
                store
                    .file_blob(session, hash)
                    .await
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("snapshot content {hash} is missing"))?,
            ),
            FileState::Absent => None,
            FileState::Omitted { .. } => return Ok(()),
        };
        let destination = self.destination()?;
        let parent = destination.parent().ok_or("file path has no parent")?;
        let name = destination.file_name().ok_or("file path has no name")?;
        let dir = open_parent(parent, matches!(expected, FileState::Absent))
            .map_err(|e| e.to_string())?;
        let Some(bytes) = bytes else {
            verify_restore_snapshot(&destination, expected).await?;
            self.verify_location(&destination)?;
            return fs::unlinkat(&dir, name, AtFlags::empty()).map_err(|e| e.to_string());
        };
        let permissions = match tokio::fs::metadata(&destination).await {
            Ok(meta) if meta.is_file() => Some(meta.permissions()),
            Ok(_) => return Err("not a regular file".into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.to_string()),
        };
        let (mut file, staged) =
            Staged::create(&dir, permissions.is_none()).map_err(|e| e.to_string())?;
        file.write_all(&bytes).await.map_err(|e| e.to_string())?;
        file.flush().await.map_err(|e| e.to_string())?;
        if let Some(mode) = permissions {
            file.set_permissions(mode)
                .await
                .map_err(|e| e.to_string())?;
        }
        drop(file);
        verify_restore_snapshot(&destination, expected).await?;
        self.verify_location(&destination)?;
        fs::renameat(&dir, staged.name.as_str(), &dir, name).map_err(|e| e.to_string())
    }

    fn verify_location(&self, destination: &Path) -> Result<(), String> {
        if self.destination()? != destination {
            return Err("file destination changed; file left unchanged".into());
        }
        Ok(())
    }
}

// Hold the parent across staging and commit, even if a directory is renamed.
fn open_parent(parent: &Path, create: bool) -> io::Result<OwnedFd> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut dir = fs::open("/", flags, Mode::empty())?;
    for name in parent.iter().skip(1) {
        dir = match fs::openat(&dir, name, flags, Mode::empty()) {
            Err(rustix::io::Errno::NOENT) if create => {
                match fs::mkdirat(&dir, name, Mode::from_raw_mode(0o777)) {
                    Ok(()) | Err(rustix::io::Errno::EXIST) => (),
                    Err(e) => return Err(e.into()),
                }
                fs::openat(&dir, name, flags, Mode::empty())?
            }
            result => result?,
        };
    }
    Ok(dir)
}

struct Staged<'a> {
    dir: &'a OwnedFd,
    name: String,
}

impl<'a> Staged<'a> {
    fn create(dir: &'a OwnedFd, new_file: bool) -> io::Result<(tokio::fs::File, Self)> {
        let name = format!(".hya-{}", uuid::Uuid::new_v4());
        let mode = if new_file { 0o666 } else { 0o600 };
        let fd = fs::openat(
            dir,
            name.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::from_raw_mode(mode),
        )?;
        Ok((tokio::fs::File::from_std(fd.into()), Self { dir, name }))
    }
}

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        let _ = fs::unlinkat(self.dir, self.name.as_str(), AtFlags::empty());
    }
}
