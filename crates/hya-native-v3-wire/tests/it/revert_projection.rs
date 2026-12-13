//! Revert, unrevert, commit, file changes, file_revision, and fork cut point.

#![allow(clippy::expect_used)]

use hya_native_v3_wire::domain::{
    Envelope, Event, EventSeq, FileChange, FileRestore, FileState, MessageId, PartId, Projection,
    Role, SessionId, ToolCallId,
};

fn env(seq: u64, event: Event) -> Envelope {
    Envelope {
        seq: EventSeq(seq),
        ts_millis: 0,
        event,
    }
}
fn turn(session: SessionId, text: &str, seq: &mut u64) -> (MessageId, MessageId, Vec<Envelope>) {
    let (user, assistant, part) = (MessageId::new(), MessageId::new(), PartId::new());
    let mut out = Vec::new();
    for event in [
        Event::MessageStarted {
            session,
            message: user,
            role: Role::User,
            agent: None,
            model: None,
        },
        Event::TextStart {
            session,
            message: user,
            part,
        },
        Event::TextDelta {
            session,
            message: user,
            part,
            delta: text.into(),
        },
        Event::MessageStarted {
            session,
            message: assistant,
            role: Role::Assistant,
            agent: None,
            model: None,
        },
    ] {
        *seq += 1;
        out.push(env(*seq, event));
    }
    (user, assistant, out)
}
fn ids(p: &Projection) -> Vec<MessageId> {
    p.session.messages.iter().map(|m| m.id).collect()
}
fn stored(hash: &str) -> FileState {
    FileState::Stored {
        hash: hash.into(),
        size: 3,
    }
}

#[test]
fn files_changed_observed_compat_and_file_revision() {
    let old: FileChange =
        serde_json::from_str(r#"{"path":"/w/a.txt","before":{"kind":"absent"}}"#).expect("old");
    assert!(!old.observed && !old.pinned);

    let session = SessionId::new();
    let mut seq = 0;
    let (u1, a1, mut log) = turn(session, "one", &mut seq);
    let plain = Projection::from_events(&log);
    assert_eq!(
        (ids(&plain), plain.session.file_revision),
        (vec![u1, a1], 0)
    );
    let wire = serde_json::to_value(&plain).expect("encode");
    assert!(wire["session"].get("revert").is_none());
    assert!(wire["session"]["messages"][1].get("file_changes").is_none());

    let call = ToolCallId::new();
    let stamp = hya_native_v3_wire::domain::event::FileStamp {
        path: "/w/a.txt".into(),
        mtime_ns: Some(1),
        size: Some(1),
    };
    log.push(env(
        seq + 1,
        Event::FilesObserved {
            session,
            external: true,
            files: vec![stamp.clone()],
        },
    ));
    log.push(env(
        seq + 2,
        Event::FilesChanged {
            session,
            message: a1,
            call: Some(call),
            files: vec![FileChange {
                path: "/w/a.txt".into(),
                before: FileState::Absent,
                observed: false,
                pinned: true,
            }],
        },
    ));
    log.push(env(
        seq + 3,
        Event::FilesObserved {
            session,
            external: false,
            files: vec![stamp],
        },
    ));
    let p = Projection::from_events(&log);
    assert_eq!(p.session.file_revision, 3);
    let fc = &p.session.messages.last().expect("assistant").file_changes;
    assert_eq!(fc.len(), 1);
    assert!(fc[0].pinned);
    assert_eq!(
        (fc[0].call, fc[0].path.as_str(), &fc[0].before),
        (Some(call), "/w/a.txt", &FileState::Absent)
    );
}

#[test]
fn revert_unrevert_and_commit_lifecycle() {
    let session = SessionId::new();
    let mut seq = 0;
    let (u1, a1, mut log) = turn(session, "one", &mut seq);
    let (u2, a2, m2) = turn(session, "two", &mut seq);
    log.extend(m2);
    let (u3, a3, m3) = turn(session, "three", &mut seq);
    log.extend(m3);
    let files = vec![FileRestore {
        path: "/w/a.txt".into(),
        restored: FileState::Absent,
        saved: stored("h1"),
        observed: false,
        pinned: false,
        error: None,
    }];
    seq += 1;
    log.push(env(
        seq,
        Event::SessionReverted {
            session,
            message: u2,
            files: files.clone(),
        },
    ));
    let reverted = Projection::from_events(&log);
    assert_eq!(ids(&reverted), vec![u1, a1]);
    let rev = reverted.session.revert.as_ref().expect("pending");
    assert_eq!(rev.message, u2);
    assert_eq!(
        rev.hidden.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![u2, a2, u3, a3]
    );
    assert_eq!(rev.files, files);

    // Unrevert restores hidden messages.
    let mut unrev_log = log.clone();
    unrev_log.push(env(
        seq + 1,
        Event::SessionUnreverted {
            session,
            files: vec![],
        },
    ));
    let restored = Projection::from_events(&unrev_log);
    assert_eq!(ids(&restored), vec![u1, a1, u2, a2, u3, a3]);
    assert!(restored.session.revert.is_none());

    // Starting a new message commits the pending revert; subsequent unrevert is a no-op.
    let (u4, a4, m4) = turn(session, "four", &mut seq);
    log.extend(m4);
    log.push(env(
        seq + 1,
        Event::SessionUnreverted {
            session,
            files: vec![],
        },
    ));
    let committed = Projection::from_events(&log);
    assert_eq!(ids(&committed), vec![u1, a1, u4, a4]);
    assert!(committed.session.revert.is_none());
}

#[test]
fn nested_revert_extends_hidden_and_preserves_first_saved() {
    let session = SessionId::new();
    let mut seq = 0;
    let (u1, a1, mut log) = turn(session, "one", &mut seq);
    let (u2, a2, m2) = turn(session, "two", &mut seq);
    log.extend(m2);
    seq += 1;
    log.push(env(
        seq,
        Event::SessionReverted {
            session,
            message: u2,
            files: vec![FileRestore {
                path: "/w/a.txt".into(),
                restored: stored("before-two"),
                saved: stored("head"),
                observed: false,
                pinned: true,
                error: None,
            }],
        },
    ));
    seq += 1;
    log.push(env(
        seq,
        Event::SessionReverted {
            session,
            message: u1,
            files: vec![
                FileRestore {
                    path: "/w/a.txt".into(),
                    restored: FileState::Absent,
                    saved: stored("before-two"),
                    observed: false,
                    pinned: false,
                    error: None,
                },
                FileRestore {
                    path: "/w/b.txt".into(),
                    restored: FileState::Absent,
                    saved: stored("b"),
                    observed: false,
                    pinned: false,
                    error: None,
                },
            ],
        },
    ));
    let p = Projection::from_events(&log);
    assert!(p.session.messages.is_empty());
    let rev = p.session.revert.expect("pending");
    assert_eq!(rev.message, u1);
    assert_eq!(
        rev.hidden.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![u1, a1, u2, a2]
    );
    let a = rev
        .files
        .iter()
        .find(|f| f.path == "/w/a.txt")
        .expect("a.txt");
    assert_eq!(
        (&a.saved, &a.restored),
        (&stored("head"), &FileState::Absent)
    );
    assert!(a.pinned);
    assert!(rev.files.iter().any(|f| f.path == "/w/b.txt"));
}

#[test]
fn fork_cut_point_and_revert_event_serde() {
    let (session, source, cut) = (SessionId::new(), SessionId::new(), MessageId::new());
    let forked = Projection::from_events(&[env(
        1,
        Event::SessionForked {
            session,
            source,
            before_message: Some(cut),
        },
    )]);
    assert_eq!(
        (forked.session.forked_from, forked.session.forked_before),
        (Some(source), Some(cut))
    );

    let event = Event::SessionReverted {
        session,
        message: cut,
        files: vec![FileRestore {
            path: "/w/a.txt".into(),
            restored: FileState::Omitted {
                size: 9_000_000,
                reason: "too_large".into(),
            },
            saved: FileState::Absent,
            observed: false,
            pinned: true,
            error: Some("denied".into()),
        }],
    };
    let val = serde_json::to_value(&event).expect("encode");
    assert_eq!(val["type"], "session_reverted");
    assert_eq!(val["files"][0]["restored"]["kind"], "omitted");
    assert_eq!(serde_json::from_value::<Event>(val).expect("decode"), event);
}
