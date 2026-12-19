#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::session_placement::*;
use crate::store::SessionStore;
use hya_domain::domain::{Event, EventSeq, ProjectId, SessionId};
use hya_domain::domain::{MessageId, PartId, SessionKind};
use sqlx::Row as _;
use std::sync::Arc;

#[tokio::test]
async fn memory_guarded_append_notifies_placement_observer() {
    let store = SessionStore::connect(":memory:").await.unwrap();
    let session = SessionId::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let observer: Arc<SessionPlacementObserver> = Arc::new(move |change| {
        tx.send(change).unwrap();
    });
    store.observe_session_placements(&observer);
    let events = vec![
        crate::events::project_session(session, None, "build", "fake", "/tmp"),
        crate::events::archive(session, 1.into()),
    ];
    let (envelopes, _) = store
        .append_guarded(crate::store::GuardedAppend {
            events: events.into_iter().map(|event| (session, event)).collect(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(SessionPlacementChange::Created(id, None, None)) if id == session
    ));
    assert!(matches!(
        rx.try_recv(),
        Ok(SessionPlacementChange::Archived(id, seq, true))
            if id == session && seq == envelopes[1].seq
    ));
}

#[tokio::test]
async fn unarchived_workdirs_come_from_placements_without_folding() {
    use hya_session::store::ports::HostIndex;
    let store = SessionStore::connect(":memory:").await.unwrap();
    let (root, child, archived) = (SessionId::new(), SessionId::new(), SessionId::new());
    for (s, parent, workdir) in [
        (root, None, "/w/root"),
        (child, Some(root), "/w/child"),
        (archived, None, "/w/archived"),
    ] {
        let created = crate::events::project_session(s, parent, "build", "fake", workdir);
        store.append_event(s, &created).await.unwrap();
    }
    let archive = crate::events::archive(archived, 1.into());
    store.append_event(archived, &archive).await.unwrap();
    let cached = store.projections.known_sessions().len();

    let mut workdirs = store.unarchived_workdirs().await.unwrap();
    workdirs.sort();
    assert_eq!(workdirs, ["/w/child", "/w/root"]);
    let placements = store.session_placements().await.unwrap();
    assert_eq!(placements[&child].parent, Some(root));
    assert_eq!(placements[&child].workdir, "/w/child");
    assert_eq!(placements[&root].parent, None);
    assert_eq!(store.projections.known_sessions().len(), cached);
}

#[tokio::test]
async fn non_canonical_json_archive_and_files_changed_are_indexed() {
    let store = SessionStore::connect(":memory:").await.unwrap();
    let project = ProjectId::new();
    let s_spaced = SessionId::new();
    let s_reordered = SessionId::new();
    let s_false_pos = SessionId::new();

    for s in [s_spaced, s_reordered, s_false_pos] {
        store
            .append_event(
                s,
                &Event::SessionCreated {
                    session: s,
                    parent: None,
                    agent: "build".into(),
                    model: "fake".into(),
                    workdir: "/tmp".into(),
                    project: Some(project),
                    kind: SessionKind::Project,
                },
            )
            .await
            .unwrap();
    }

    // Insert non-canonical valid JSON directly into event_log:
    // - spaced colon after `"type"`
    // - `"type"` NOT the first JSON key
    // - malformed non-JSON row (must not break index/query)
    // - `text_delta` containing `"session_archived"` and `"files_changed"` as text
    let msg = MessageId::new();
    let part = PartId::new();
    let mut tx = store.begin_transaction().await.unwrap();
    let spaced_archive = format!(r#"{{ "type" : "session_archived", "session" : "{s_spaced}" }}"#);
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 10)")
        .bind(s_spaced.storage_key())
        .bind(&spaced_archive)
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();

    let reordered_archive = format!(r#"{{"session":"{s_reordered}","type":"session_archived"}}"#);
    let reordered_unarchive =
        format!(r#"{{"session" : "{s_reordered}", "type" : "session_unarchived"}}"#);
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 11)")
        .bind(s_reordered.storage_key())
        .bind(&reordered_archive)
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 12)")
        .bind(s_reordered.storage_key())
        .bind(&reordered_unarchive)
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();

    // Non-canonical `files_changed` (reordered keys + spaced colons) must fire trigger.
    let non_canonical_files = format!(
        r#"{{"session": "{s_spaced}", "message": "{msg}", "files": [{{"path": "/noncanon/a.rs", "before": {{"kind": "absent"}}}}], "type": "files_changed"}}"#
    );
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 15)")
        .bind(s_spaced.storage_key())
        .bind(&non_canonical_files)
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();

    // False-positive text_delta mentioning type names + malformed non-JSON row.
    let false_pos_text = format!(
        r#"{{"type":"text_delta","session":"{s_false_pos}","message":"{msg}","part":"{part}","delta":"literal \"session_archived\" and \"files_changed\""}}"#
    );
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 16)")
        .bind(s_false_pos.storage_key())
        .bind(&false_pos_text)
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();
    sqlx::query("INSERT INTO event_log (session_id, payload, ts) VALUES (?, ?, 17)")
        .bind(s_false_pos.storage_key())
        .bind("not valid json \"session_archived\" \"files_changed\"")
        .execute(&mut **tx.inner_mut())
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let placements = store.session_placements().await.unwrap();
    assert!(placements[&s_spaced].archived);
    assert!(!placements[&s_reordered].archived);
    assert!(placements[&s_reordered].archive_seq > EventSeq(0));
    assert!(!placements[&s_false_pos].archived);
    assert_eq!(placements[&s_false_pos].archive_seq, EventSeq(0));

    // Verify `event_log_file_changed` trigger indexed the non-canonical `files_changed` row.
    let file_changes = store
        .project_file_changes(project, 0, 50, None)
        .await
        .unwrap();
    assert_eq!(file_changes.len(), 1);
    assert_eq!(file_changes[0].path, "/noncanon/a.rs");
    assert!(file_changes[0].created);

    // Verify SQLite uses the partial covering index `event_log_session_archive`.
    let plan_rows: Vec<String> = sqlx::query(
        "EXPLAIN QUERY PLAN \
         SELECT seq FROM event_log WHERE session_id = ? \
           AND (instr(payload, '\"session_archived\"') > 0 \
                OR instr(payload, '\"session_unarchived\"') > 0) \
           AND CASE WHEN json_valid(payload) THEN json_extract(payload, '$.type') END \
               IN ('session_archived', 'session_unarchived') \
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(s_spaced.storage_key())
    .fetch_all(&store.read_pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| row.try_get::<String, _>("detail").unwrap())
    .collect();
    assert!(
        plan_rows
            .iter()
            .any(|line| line.contains("event_log_session_archive")),
        "expected query plan to use event_log_session_archive, got: {plan_rows:?}"
    );
}

/// The shutdown-cancel resume check reads the session row and the archive
/// index inside the writer transaction instead of replaying the log.
#[tokio::test]
async fn shutdown_cancel_resume_check_does_not_replay_the_log() {
    let store = SessionStore::connect(":memory:").await.unwrap();
    let session = SessionId::new();
    let message = MessageId::new();
    store
        .append_events(
            session,
            vec![
                crate::events::project_session(session, None, "build", "fake", "/tmp"),
                crate::events::started(session, message, hya_domain::domain::Role::Assistant),
            ],
        )
        .await
        .unwrap();
    // A replay of this log fails on the row no reducer can decode.
    sqlx::query("INSERT INTO event_log (session_id, ts, payload) VALUES (?, 1, ?)")
        .bind(session.storage_key())
        .bind(format!(
            r#"{{"type":"future_event","session":"{session}"}}"#
        ))
        .execute(&store.writer_pool)
        .await
        .unwrap();
    store
        .append_event(
            session,
            &Event::MessageFinished {
                session,
                message,
                role: hya_domain::domain::Role::Assistant,
                finish: hya_domain::domain::FinishReason::Cancelled,
                tokens: None,
                cause: Some(hya_domain::domain::FinishCause::Shutdown),
            },
        )
        .await
        .unwrap();
    let resumes: i64 = sqlx::query_scalar("SELECT count(*) FROM pending_resume")
        .fetch_one(&store.writer_pool)
        .await
        .unwrap();
    assert_eq!(resumes, 1);

    let plan: Vec<String> = sqlx::query(&format!("EXPLAIN QUERY PLAN {}", unarchived_root_sql()))
        .bind(session.storage_key())
        .fetch_all(&store.writer_pool)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get("detail").unwrap())
        .collect();
    assert!(
        plan.iter()
            .any(|line| line.contains("USING INDEX event_log_session_archive")),
        "{plan:?}"
    );
}
