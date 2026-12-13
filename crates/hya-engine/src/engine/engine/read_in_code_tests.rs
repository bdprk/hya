#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use super::SessionEngine;
use crate::engine::EventBus;
use crate::tool::{PermissionPlane, PermissionPolicy};

pub(crate) async fn engine() -> SessionEngine {
    SessionEngine::new(
        crate::store::SessionStore::connect_memory().await.unwrap(),
        Arc::new(crate::provider::ProviderRouter::new()),
        crate::engine::test_support::runtime(crate::engine::test_support::stand_in_registry()),
        PermissionPlane::new(PermissionPolicy::default()).0,
        EventBus::default(),
    )
}

#[tokio::test]
async fn undo_preserves_editor_saves_after_preflight() {
    use crate::core_kernel::kernel::file_snapshot::BatchBlobBudget;
    use hya_native_v3_wire::domain::{FileState, SessionId};

    let engine = engine().await;
    let session = SessionId::new();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().canonicalize().unwrap().join("file.txt");
    std::fs::write(&file, "original").unwrap();
    let mut budget = BatchBlobBudget::load(engine.store(), session)
        .await
        .unwrap();
    let original = budget
        .snapshot_path(engine.store(), session, &file)
        .await
        .unwrap();
    std::fs::remove_file(&file).unwrap();
    for (before, restored) in [
        (Some("tool"), FileState::Absent),
        (Some("tool"), original.clone()),
        (None, original),
    ] {
        if let Some(before) = before {
            std::fs::write(&file, before).unwrap();
        }
        let saved = budget
            .snapshot_path(engine.store(), session, &file)
            .await
            .unwrap();
        std::fs::write(&file, "edit").unwrap();

        let outcome = engine
            .restore_file(
                session,
                super::RestorePath {
                    name: file.to_str().unwrap().into(),
                    pinned: true,
                },
                restored,
                saved,
                false,
            )
            .await;
        assert_eq!(
            outcome.error.as_deref(),
            Some("file changed since the snapshot; file left unchanged")
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "edit");
        std::fs::remove_file(&file).unwrap();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn failed_undo_write_leaves_destination_and_directory_unchanged() {
    use crate::core_kernel::kernel::file_snapshot::BatchBlobBudget;
    use hya_native_v3_wire::domain::SessionId;

    const CHILD: &str = "HYA_TEST_UNDO_FILE_LIMIT";
    if std::env::var_os(CHILD).is_none() {
        // Apply the file-size limit in a child so parallel tests are unaffected.
        let output = std::process::Command::new("sh")
            .args(["-c", "trap '' XFSZ && ulimit -f 1 && exec \"$@\"", "sh"])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "engine::engine::read_in_code_tests::failed_undo_write_leaves_destination_and_directory_unchanged",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let engine = engine().await;
    let session = SessionId::new();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().canonicalize().unwrap().join("file.txt");
    let bytes = vec![b'x'; 4096];
    let hash = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(&bytes));
    engine
        .store()
        .put_file_blob(session, &hash, &bytes)
        .await
        .unwrap();
    std::fs::write(&file, "tool").unwrap();
    let mut budget = BatchBlobBudget::load(engine.store(), session)
        .await
        .unwrap();
    let saved = budget
        .snapshot_path(engine.store(), session, &file)
        .await
        .unwrap();
    let outcome = engine
        .restore_file(
            session,
            super::RestorePath {
                name: file.to_str().unwrap().into(),
                pinned: true,
            },
            hya_native_v3_wire::domain::FileState::Stored {
                hash,
                size: bytes.len() as u64,
            },
            saved,
            false,
        )
        .await;
    assert!(outcome.error.is_some());
    assert!(!outcome.can_redo());
    assert_eq!(std::fs::read(&file).unwrap(), b"tool");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn undo_keeps_a_replacement_directory_unchanged_during_snapshot_load() {
    use crate::core_kernel::kernel::file_snapshot::BatchBlobBudget;
    use hya_native_v3_wire::domain::SessionId;

    let engine = engine().await;
    let session = SessionId::new();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (a, b, moved) = (root.join("a"), root.join("b"), root.join("moved"));
    let file = a.join("file");
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir(&b).unwrap();
    std::fs::write(&file, "original").unwrap();
    let store = engine.store();
    let mut budget = BatchBlobBudget::default();
    let before = budget.snapshot_path(store, session, &file).await.unwrap();
    std::fs::write(&file, "edited").unwrap();
    std::fs::write(b.join("file"), "edited").unwrap();
    let saved = budget.snapshot_path(store, session, &file).await.unwrap();

    // Hold the in-memory connection while the restore reads the original blob.
    let transaction = store.begin_transaction().await.unwrap();
    let mut restore = Box::pin(engine.restore_file(
        session,
        super::RestorePath {
            name: file.to_str().unwrap().into(),
            pinned: true,
        },
        before,
        saved,
        false,
    ));
    assert!(futures::poll!(&mut restore).is_pending());
    std::fs::rename(&a, &moved).unwrap();
    std::os::unix::fs::symlink(&b, &a).unwrap();
    drop(transaction);
    let result = restore.await;
    assert_eq!(
        std::fs::read(b.join("file")).unwrap(),
        b"edited",
        "{result:?}"
    );
    assert!(result.error.is_some());
    assert_eq!(std::fs::read_dir(&b).unwrap().count(), 1);
}
