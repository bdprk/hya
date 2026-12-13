use crate::core_kernel::CoreError;
use crate::store::{
    BundleClaim, FileBlob, GuardedAppend, SessionStore, StoreError, StoreTransaction,
    append_event_in_transaction,
};
use hya_native_v3_wire::domain::{ActorClaim, Envelope, Event, SessionId, now_millis};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

pub(crate) fn claim_to_bundle(c: &ActorClaim) -> BundleClaim {
    BundleClaim {
        bundle: hya_native_v3_wire::domain::SESSION_FENCE_CLAIMS.into(),
        claim_key: c.actor_id.to_string(),
        owner: c.owner_run_id.as_uuid().to_string(),
        epoch: c.epoch.get(),
        expires_at: None,
        metadata: Value::Null,
        acquired_at: 0,
        updated_at: 0,
    }
}
pub struct ToolResultBatch {
    pub blobs: Vec<FileBlob>,
    pub events: Vec<Event>,
    pub staged: Vec<Event>,
}

#[allow(async_fn_in_trait)]
pub trait SessionStoreExt {
    async fn commit_tool_results(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        results: Vec<ToolResultBatch>,
    ) -> Result<Vec<Envelope>, CoreError>;
    async fn commit_tool_results_then<F: Future<Output = ()> + Send + 'static>(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        results: Vec<ToolResultBatch>,
        publish: impl FnOnce(Vec<Envelope>) -> F + Send + 'static,
    ) -> Result<(), CoreError>;
    async fn commit_durable(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, CoreError>;
    /// Commit a round's events before its tool calls run. Without a claim this
    /// is a plain durability barrier that waits out a transient storage stall
    /// (see [`SessionStore::append_durable_barrier`]); a fenced commit still
    /// fails closed while the store is degraded.
    async fn commit_before_tools(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        events: Vec<Event>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Vec<Envelope>, CoreError>;
    async fn validate_actor_claim(&self, claim: &ActorClaim) -> Result<(), CoreError>;
    async fn release_claim(&self, claim: &ActorClaim) -> Result<(), CoreError>;
    async fn commit_fenced(
        &self,
        claim: &ActorClaim,
        s: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, CoreError>;
}

impl SessionStoreExt for SessionStore {
    async fn commit_tool_results(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        results: Vec<ToolResultBatch>,
    ) -> Result<Vec<Envelope>, CoreError> {
        let durable = claim.is_some()
            || results.iter().any(|r| {
                !r.staged.is_empty()
                    || r.events.iter().any(|e| {
                        matches!(
                            e,
                            Event::PermissionBatchDecided { .. }
                                | Event::ToolResult {
                                    authorization: Some(_),
                                    ..
                                }
                                | Event::ToolError {
                                    authorization: Some(_),
                                    ..
                                }
                        )
                    })
            });
        let (blobs, events) = tool_result_events(claim, s, results)?;
        if durable {
            append_durably(self, claim, s, blobs, events).await
        } else {
            Ok(self
                .append_events_batch_with_blobs(s, blobs, events)
                .await?)
        }
    }
    async fn commit_tool_results_then<F: Future<Output = ()> + Send + 'static>(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        results: Vec<ToolResultBatch>,
        publish: impl FnOnce(Vec<Envelope>) -> F + Send + 'static,
    ) -> Result<(), CoreError> {
        let (store, claim) = (self.clone(), claim.copied());
        tokio::spawn(async move {
            let envs = store
                .commit_tool_results(claim.as_ref(), s, results)
                .await?;
            publish(envs).await;
            Ok(())
        })
        .await
        .map_err(|e| {
            crate::tool::ToolError::Other(format!("tool result publication task failed: {e}"))
        })?
    }
    async fn commit_durable(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, CoreError> {
        validate_fenced_events(claim, s, &events)?;
        append_durably(
            self,
            claim,
            s,
            Vec::new(),
            events.into_iter().map(|e| (s, e)).collect(),
        )
        .await
    }
    async fn commit_before_tools(
        &self,
        claim: Option<&ActorClaim>,
        s: SessionId,
        events: Vec<Event>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Vec<Envelope>, CoreError> {
        if claim.is_some() {
            return self.commit_durable(claim, s, events).await;
        }
        Ok(self
            .append_durable_barrier(events.into_iter().map(|e| (s, e)).collect(), cancel)
            .await?)
    }
    async fn validate_actor_claim(&self, claim: &ActorClaim) -> Result<(), CoreError> {
        Ok(self.validate_bundle_claim(&claim_to_bundle(claim)).await?)
    }
    async fn release_claim(&self, claim: &ActorClaim) -> Result<(), CoreError> {
        Ok(self.release_bundle_claim(&claim_to_bundle(claim)).await?)
    }
    async fn commit_fenced(
        &self,
        claim: &ActorClaim,
        s: SessionId,
        events: Vec<Event>,
    ) -> Result<Vec<Envelope>, CoreError> {
        self.commit_durable(Some(claim), s, events).await
    }
}

type SessionEvents = Vec<(SessionId, Event)>;

fn tool_result_events(
    claim: Option<&ActorClaim>,
    s: SessionId,
    results: Vec<ToolResultBatch>,
) -> Result<(Vec<FileBlob>, SessionEvents), CoreError> {
    let (mut blobs, mut events, mut seen, mut obs) =
        (Vec::new(), Vec::new(), HashSet::new(), BTreeMap::new());
    let flush = |obs: &mut BTreeMap<String, hya_native_v3_wire::domain::event::FileStamp>,
                 events: &mut SessionEvents| {
        if let Some(ev) = crate::core_kernel::kernel::file_snapshot::observation(
            s,
            false,
            std::mem::take(obs).into_values().collect(),
        ) {
            events.push((s, ev));
        }
    };
    for ToolResultBatch {
        blobs: prior,
        events: outcome,
        staged,
    } in results
    {
        validate_fenced_events(claim, s, &outcome)?;
        blobs.extend(prior.into_iter().filter(|(h, _)| seen.insert(h.clone())));
        for ev in outcome {
            match ev {
                Event::FilesObserved {
                    session,
                    external: false,
                    files,
                } if session == s => obs.extend(files.into_iter().map(|f| (f.path.clone(), f))),
                ev => {
                    if matches!(
                        ev,
                        Event::FilesObserved { .. }
                            | Event::SessionReverted { .. }
                            | Event::SessionUnreverted { .. }
                    ) {
                        flush(&mut obs, &mut events);
                    }
                    events.push((s, ev));
                }
            }
        }
        if !staged.is_empty() {
            flush(&mut obs, &mut events);
        }
        for ev in staged {
            let target = ev
                .session()
                .ok_or_else(|| StoreError::BundleClaimData("staged event has no session".into()))?;
            events.push((target, ev));
        }
    }
    flush(&mut obs, &mut events);
    Ok((blobs, events))
}

pub(crate) async fn commit_permission_change<T: Send + 'static>(
    store: &SessionStore,
    claim: Option<&ActorClaim>,
    s: SessionId,
    events: Vec<Event>,
    on_commit: impl FnOnce(Vec<Envelope>) -> T + Send + 'static,
) -> Result<T, CoreError> {
    let events = events
        .into_iter()
        .map(|e| {
            (
                e.session()
                    .unwrap_or_else(|| unreachable!("permission event has a session")),
                e,
            )
        })
        .collect();
    let (tx, envs) = prepare_durable(store, claim, s, Vec::new(), events).await?;
    let act = crate::engine::hooks::activation_hook_for(s);
    Ok(tx
        .commit_then(crate::engine::hooks::scope_optional_activation_hooks(
            s,
            act,
            async move { on_commit(envs) },
        ))
        .await?)
}

pub(crate) async fn commit_staged_tool_results<F: Future<Output = ()> + Send + 'static>(
    store: &SessionStore,
    claim: Option<&ActorClaim>,
    s: SessionId,
    results: Vec<ToolResultBatch>,
    on_commit: impl FnOnce(Vec<Envelope>) -> F + Send + 'static,
) -> Result<(), CoreError> {
    let (blobs, events) = tool_result_events(claim, s, results)?;
    let (store, claim) = (store.clone(), claim.copied());
    tokio::spawn(async move {
        let envs = append_durably(&store, claim.as_ref(), s, blobs, events).await?;
        on_commit(envs).await;
        Ok(())
    })
    .await
    .map_err(|e| {
        crate::tool::ToolError::Other(format!("staged tool result publication task failed: {e}"))
    })?
}

fn validate_fenced_events(
    claim: Option<&ActorClaim>,
    s: SessionId,
    events: &[Event],
) -> Result<(), CoreError> {
    let Some(c) = claim else { return Ok(()) };
    if c.actor_id != s {
        return Err(StoreError::BundleClaimData(format!(
            "fenced append claim actor `{}` does not match target session `{s}`",
            c.actor_id
        ))
        .into());
    }
    if events.iter().any(|e| e.session() != Some(s)) {
        return Err(
            StoreError::BundleClaimData("fenced append event session mismatch".into()).into(),
        );
    }
    Ok(())
}

async fn append_durably(
    store: &SessionStore,
    claim: Option<&ActorClaim>,
    s: SessionId,
    blobs: Vec<FileBlob>,
    events: SessionEvents,
) -> Result<Vec<Envelope>, CoreError> {
    let blobs = blobs.into_iter().map(|(h, c)| (s, h, c)).collect();
    Ok(store
        .append_guarded(GuardedAppend {
            fence: claim.map(claim_to_bundle),
            blobs,
            events,
            ..Default::default()
        })
        .await?
        .0)
}

async fn prepare_durable<'a>(
    store: &'a SessionStore,
    claim: Option<&ActorClaim>,
    s: SessionId,
    blobs: Vec<FileBlob>,
    events: SessionEvents,
) -> Result<(StoreTransaction<'a>, Vec<Envelope>), CoreError> {
    let mut tx = store.begin_transaction().await?;
    if let Some(c) = claim {
        SessionStore::fence_bundle_claim_in_tx_at(&mut tx, &claim_to_bundle(c), now_millis())
            .await?;
    }
    for (h, c) in blobs {
        tx.put_file_blob(s, &h, &c).await?;
    }
    let mut envs = Vec::with_capacity(events.len());
    for (t, e) in events {
        envs.push(append_event_in_transaction(&mut tx, t, e).await?);
    }
    Ok((tx, envs))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::store::{ExitDrainReport, StoreHealth, WriteQueueConfig};
    use hya_native_v3_wire::domain::{
        FileChange, FileState, MessageId, OwnerRunId, ToolCallId, event::FileStamp,
    };
    use std::num::{NonZeroU16, NonZeroU32};
    use std::time::Duration;

    #[tokio::test]
    async fn tool_batch_folds_observations_and_rolls_back_on_failure() {
        let (session, other, message) = (SessionId::new(), SessionId::new(), MessageId::new());
        let calls = [ToolCallId::new(), ToolCallId::new(), ToolCallId::new()];
        let batch = |call, size, stage| ToolResultBatch {
            blobs: vec![("same".into(), vec![1])],
            events: vec![
                Event::FilesChanged {
                    session,
                    message,
                    call: Some(call),
                    files: vec![FileChange {
                        path: "/file".into(),
                        before: FileState::Stored {
                            hash: "same".into(),
                            size: 1,
                        },
                        observed: false,
                        pinned: false,
                    }],
                },
                Event::FilesObserved {
                    session,
                    external: false,
                    files: vec![FileStamp {
                        path: "/file".into(),
                        size: Some(size),
                        mtime_ns: None,
                    }],
                },
            ],
            staged: if stage {
                vec![Event::SessionTitled {
                    session,
                    title: "barrier".into(),
                }]
            } else {
                vec![]
            },
        };
        let (blobs, events) = tool_result_events(
            None,
            session,
            vec![
                batch(calls[0], 1, false),
                batch(calls[1], 2, true),
                batch(calls[2], 3, false),
            ],
        )
        .unwrap();
        assert_eq!(blobs, vec![("same".into(), vec![1])]);
        let evs: Vec<_> = events.into_iter().map(|(_, e)| e).collect();
        assert!(matches!(
            evs.as_slice(),
            [Event::FilesChanged { call: Some(a), .. }, Event::FilesChanged { call: Some(b), .. },
             Event::FilesObserved { files: f1, .. }, Event::SessionTitled { .. },
             Event::FilesChanged { call: Some(c), .. }, Event::FilesObserved { files: f2, .. }]
            if [*a, *b, *c] == calls && f1.len() == 1 && f1[0].size == Some(2) && f2.len() == 1 && f2[0].size == Some(3)
        ));

        let dir = tempfile::tempdir().unwrap();
        let store = SessionStore::connect(dir.path().join("test.db").to_str().unwrap())
            .await
            .unwrap();
        let seed = Event::SessionTitled {
            session,
            title: "seed".into(),
        };
        assert_eq!(store.append_event(session, &seed).await.unwrap().0.0, 1);
        let first = || ToolResultBatch {
            blobs: vec![("snapshot".into(), b"before".to_vec())],
            events: vec![Event::SessionTitled {
                session,
                title: "first".into(),
            }],
            staged: vec![Event::SessionTitled {
                session: other,
                title: "staged".into(),
            }],
        };
        let second = || ToolResultBatch {
            blobs: Vec::new(),
            events: vec![Event::SessionTitled {
                session,
                title: "second".into(),
            }],
            staged: Vec::new(),
        };
        let mut invalid = second();
        invalid.staged.push(Event::Extension {
            session: other,
            bundle: "".into(),
            kind: "invalid".into(),
            payload: Value::Null,
        });
        assert!(matches!(
            store
                .commit_tool_results(None, session, vec![first(), invalid])
                .await,
            Err(CoreError::Store(StoreError::InvalidEvent(_)))
        ));
        assert_eq!(store.replay(session).await.unwrap().len(), 1);
        assert_eq!(store.append_event(session, &seed).await.unwrap().0.0, 2);
        assert!(store.replay(other).await.unwrap().is_empty());
        assert_eq!(store.file_blob(session, "snapshot").await.unwrap(), None);

        let committed = store
            .commit_tool_results(None, session, vec![first(), second()])
            .await
            .unwrap();
        assert!(matches!(
            committed.as_slice(),
            [Envelope { event: Event::SessionTitled { title: a, .. }, .. },
             Envelope { event: Event::SessionTitled { session: t, title: s }, .. },
             Envelope { event: Event::SessionTitled { title: b, .. }, .. }]
            if a == "first" && *t == other && s == "staged" && b == "second"
        ));
        assert_eq!(
            store
                .file_blob(session, "snapshot")
                .await
                .unwrap()
                .as_deref(),
            Some(&b"before"[..])
        );
    }

    #[tokio::test]
    async fn fenced_writes_stay_durable_under_bulk_overload() {
        let (session, dir) = (SessionId::new(), tempfile::tempdir().unwrap());
        let db = dir.path().join("test.db");
        let path = db.to_str().unwrap();
        const MAX_OPS: u16 = 8;
        const MAX_BYTES: u32 = 8 * 4096;
        let store = SessionStore::connect_with_write_queue_config(
            path,
            WriteQueueConfig {
                max_queue_ops: NonZeroU16::new(MAX_OPS).unwrap(),
                max_queue_bytes: NonZeroU32::new(MAX_BYTES).unwrap(),
            },
        )
        .await
        .unwrap();
        let viewer = SessionStore::connect_read_only(path).await.unwrap();
        let owner = OwnerRunId::new();
        let lease = store
            .acquire_bundle_claim(
                hya_native_v3_wire::domain::SESSION_FENCE_CLAIMS,
                &session.to_string(),
                &owner.as_uuid().to_string(),
                None,
                None,
            )
            .await
            .unwrap();
        let claim = ActorClaim {
            actor_id: session,
            owner_run_id: owner,
            epoch: hya_native_v3_wire::domain::ActorEpoch::from_storage(lease.epoch),
        };
        const ROUNDS: usize = 12;
        let title = || Event::SessionTitled {
            session,
            title: "bulk".repeat(1024),
        };
        let bulk = futures::future::join_all((0..3 * MAX_OPS).map(|_| async {
            for _ in 0..ROUNDS {
                let envs = store.append_events(session, vec![title()]).await.unwrap();
                let m = store.write_queue_metrics().unwrap();
                assert!(
                    !m.degraded
                        && m.depth <= usize::from(MAX_OPS)
                        && m.queued_bytes <= MAX_BYTES as usize
                );
                assert_eq!(
                    viewer
                        .replay_page(session, envs[0].seq.0 - 1, 1)
                        .await
                        .unwrap()
                        .first()
                        .map(|e| e.seq),
                    Some(envs[0].seq)
                );
            }
        }));
        let fenced = async {
            for _ in 0..ROUNDS {
                let envs = store
                    .commit_fenced(&claim, session, vec![title()])
                    .await
                    .unwrap();
                assert_eq!(
                    viewer
                        .replay_page(session, envs[0].seq.0 - 1, 1)
                        .await
                        .unwrap()
                        .first()
                        .map(|e| e.seq),
                    Some(envs[0].seq)
                );
            }
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(bulk, fenced);
        })
        .await
        .unwrap();
        assert_eq!(store.health(), StoreHealth::Healthy);
        assert_eq!(store.write_queue_metrics().unwrap().raw_tx_requests, 0);
        assert_eq!(
            store.drain_for_exit(Duration::ZERO).await,
            ExitDrainReport::Clean
        );
        assert_eq!(
            viewer.replay(session).await.unwrap().len(),
            (3 * usize::from(MAX_OPS) + 1) * ROUNDS
        );
    }
}
