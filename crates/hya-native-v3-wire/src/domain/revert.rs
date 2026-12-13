//! File snapshot and revert value types.

use serde::{Deserialize, Serialize};

use crate::domain::ids::{MessageId, ToolCallId};
use crate::domain::projection::MessageProjection;

/// State of one file at a point in time, as recorded for revert.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileState {
    /// Path did not exist.
    Absent,
    /// Regular file stored as a session blob.
    Stored {
        /// Lowercase hex `sha256` blob key.
        hash: String,
        /// Content length in bytes.
        size: u64,
    },
    /// Content was not kept and cannot be restored.
    Omitted {
        /// File size in bytes when known.
        size: u64,
        /// Omission reason.
        reason: String,
    },
}

impl FileState {
    /// Whether a restore can write this state back.
    #[must_use]
    pub fn restorable(&self) -> bool {
        !matches!(self, FileState::Omitted { .. })
    }
}

pub_struct! {
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    FileChange {
        path: String, before: FileState,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] observed: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] pinned: bool,
    };
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    FileRestore {
        path: String, restored: FileState, saved: FileState,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] observed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")] error: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] pinned: bool,
    };
    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    FileChangeRecord {
        #[serde(default, skip_serializing_if = "Option::is_none")] call: Option<ToolCallId>,
        path: String, before: FileState,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] observed: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")] pinned: bool,
    };
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    RevertProjection {
        message: MessageId, hidden: Vec<MessageProjection>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")] files: Vec<FileRestore>,
    };
}

impl FileRestore {
    /// Whether local snapshots alone can redo this file.
    #[must_use]
    pub fn can_redo(&self) -> bool {
        self.error.is_none() && self.restored.restorable() && self.saved.restorable()
    }

    /// Carry forward the original redo snapshot when the file still matches the previous undo.
    pub fn merge_undos(current: &mut Vec<Self>, previous: Vec<Self>) {
        for old in previous {
            match current.iter_mut().find(|file| file.path == old.path) {
                Some(file) if old.error.is_none() && old.restored.restorable() => {
                    if file.error.is_some()
                        || !file.restored.restorable() && file.saved == old.restored
                    {
                        // A failed or skipped undo left the previous destination in place.
                        *file = old;
                    } else if file.saved == old.restored {
                        // A driver can restore a saved state omitted from local storage.
                        file.saved = old.saved;
                        // Redo must honor the destination required by either snapshot.
                        file.pinned |= old.pinned;
                    }
                }
                Some(_) => {}
                None => current.push(old),
            }
        }
    }
}
