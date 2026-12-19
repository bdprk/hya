//! Per-session reducer registry pinning for zero-overhead generation isolation.
//!
//! Each running session tree can pin its own [`ReducerRegistry`] snapshot so
//! live bundle upgrades never wipe or alter its in-memory projection fold,
//! while still keeping SQLite `event_log` as the single source of truth.

use std::sync::Arc;

use hya_domain::domain::{Projection, SessionId};

use super::projection_cache;
use super::{ReducerRegistry, SessionStore, StoreError};

impl SessionStore {
    /// Publish a pre-built [`ReducerRegistry`] as the default reducer set for
    /// new and unpinned sessions without evicting sessions pinned to earlier
    /// generations.
    pub fn set_reducer_registry(&self, registry: &ReducerRegistry) {
        self.projections
            .set_stateful_registry(Arc::clone(registry.shared()));
    }

    /// Snapshot the current default [`ReducerRegistry`] (wait-free).
    #[must_use]
    pub fn current_reducer_registry(&self) -> ReducerRegistry {
        ReducerRegistry::from_arc(self.projections.stateful())
    }

    /// Pin `session` to `registry`. Any cached fold computed under a different
    /// reducer registry for `session` is evicted so the next read replays
    /// deterministically under `registry`.
    pub fn pin_session_reducers(&self, session: SessionId, registry: &ReducerRegistry) {
        self.projections
            .pin_session_reducers(session, Arc::clone(registry.shared()));
    }

    /// Remove per-session reducer pins for `sessions`, returning them to the
    /// current default registry. Any cached fold whose registry differs from
    /// the current default is evicted for clean replay.
    pub fn unpin_session_reducers(&self, sessions: &[SessionId]) {
        self.projections.unpin_session_reducers(sessions);
    }

    /// Return the active [`ReducerRegistry`] for `session` (pinned if any,
    /// otherwise the current default; wait-free).
    #[must_use]
    pub fn session_reducer_registry(&self, session: SessionId) -> ReducerRegistry {
        ReducerRegistry::from_arc(self.projections.registry_for(session))
    }

    /// Fold `session`'s event log under an explicit [`ReducerRegistry`] without
    /// altering or disturbing cached projections owned by other generations.
    pub async fn read_projection_with_reducers(
        &self,
        session: SessionId,
        registry: &ReducerRegistry,
    ) -> Result<Arc<Projection>, StoreError> {
        if let Some(mut base) = self
            .projections
            .get_for_registry(session, registry.shared())
        {
            if let Some(queue) = &self.write_queue {
                // A second reference to the view would force a render to copy it.
                drop(base);
                if let Some(mut verified) = queue.cached_base_async(session).await
                    && verified.registry.id() == registry.id()
                {
                    return self.projections.render_async(session, &mut verified).await;
                }
            } else {
                return self.projections.render_async(session, &mut base).await;
            }
        }
        let reg = Arc::clone(registry.shared());
        let signature = reg.signature();
        let prepared = self
            .run_read_bounded("read_projection_with_reducers", async |conn| {
                let base = projection_cache::load_base(conn, session, &signature, &reg).await?;
                let (base_projection, sidecar, rendered_clean) = base
                    .map_or((None, None, true), |b| {
                        (Some(b.projection), b.sidecar, b.rendered_clean)
                    });
                projection_cache::fold_with_states(
                    conn,
                    session,
                    base_projection,
                    sidecar,
                    rendered_clean,
                    Some((Arc::clone(&reg), reg.id())),
                )
                .await
            })
            .await?;
        prepared.finish_isolated_async(session).await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use hya_domain::domain::{Envelope, Event, SessionId};
    use serde_json::value::RawValue as RawJson;

    use crate::store::{
        ReducerBatch, ReducerRegistry, ReducerState, SessionStore, StateHandle, StatefulReducer,
        StoreError,
    };

    struct VersionedReducer {
        bundle: &'static str,
        digest: &'static str,
        version: u64,
        multiplier: u64,
        states: Mutex<(u64, BTreeMap<u64, u64>)>,
    }

    impl VersionedReducer {
        fn new(
            bundle: &'static str,
            digest: &'static str,
            version: u64,
            multiplier: u64,
        ) -> Arc<Self> {
            Arc::new(Self {
                bundle,
                digest,
                version,
                multiplier,
                states: Mutex::default(),
            })
        }

        fn save(next: &mut (u64, BTreeMap<u64, u64>), count: u64) -> ReducerState {
            next.0 += 1;
            next.1.insert(next.0, count);
            ReducerState {
                handle: StateHandle(next.0),
                retained_bytes: 16,
            }
        }
    }

    impl StatefulReducer for VersionedReducer {
        fn bundle_id(&self) -> &str {
            self.bundle
        }
        fn schema_version(&self) -> u32 {
            1
        }
        fn digest(&self) -> Option<&str> {
            Some(self.digest)
        }
        fn observed_bundles(&self) -> &[String] {
            &[]
        }
        fn create_initial(&self, _: SessionId) -> Result<ReducerState, StoreError> {
            Ok(Self::save(&mut self.states.lock().unwrap(), 0))
        }
        fn restore_snapshot(
            &self,
            _: SessionId,
            _: u64,
            raw: &[u8],
        ) -> Result<ReducerState, StoreError> {
            let v: serde_json::Value = serde_json::from_slice(raw)?;
            let count = v["count"].as_u64().unwrap_or(0) / self.multiplier;
            Ok(Self::save(&mut self.states.lock().unwrap(), count))
        }
        fn apply_batch(
            &self,
            base: StateHandle,
            events: &[&Envelope],
        ) -> Result<ReducerBatch, StoreError> {
            let mut states = self.states.lock().unwrap();
            let prev = states.1[&base.0];
            let next = prev + events.len() as u64;
            Ok(ReducerBatch {
                state: Self::save(&mut states, next),
                dirty: true,
                tool_output_overrides: vec![],
            })
        }
        fn snapshot(&self, handle: StateHandle) -> Result<Arc<RawJson>, StoreError> {
            let count = self.states.lock().unwrap().1[&handle.0];
            let payload = serde_json::json!({
                "version": self.version,
                "count": count * self.multiplier,
            });
            Ok(serde_json::value::to_raw_value(&payload)?.into())
        }
        fn release_states(&self, handles: &[StateHandle]) {
            let mut states = self.states.lock().unwrap();
            for h in handles {
                states.1.remove(&h.0);
            }
        }
    }

    fn ext_event(session: SessionId, bundle: &str, n: u64) -> Event {
        Event::Extension {
            session,
            bundle: bundle.into(),
            kind: "tick".into(),
            payload: serde_json::json!({ "n": n }),
        }
    }

    #[tokio::test]
    async fn pinned_session_isolates_reducer_across_upgrade_removal_and_rebind() {
        const BUNDLE: &str = "acme.ext";
        let store = SessionStore::connect(":memory:").await.unwrap();

        let reg_v1 =
            ReducerRegistry::new(vec![VersionedReducer::new(BUNDLE, "sha256:v1", 1, 1)]).unwrap();
        let reg_v2 =
            ReducerRegistry::new(vec![VersionedReducer::new(BUNDLE, "sha256:v2", 2, 10)]).unwrap();
        assert_ne!(
            reg_v1.signature(),
            reg_v2.signature(),
            "same schema_version with different digest must yield distinct snapshot signatures"
        );

        store.set_reducer_registry(&reg_v1);
        let session_a = SessionId::new();
        store.pin_session_reducers(session_a, &reg_v1);

        store
            .append_event(session_a, &ext_event(session_a, BUNDLE, 1))
            .await
            .unwrap();
        let proj_a1 = store.read_projection_shared(session_a).await.unwrap();
        assert_eq!(
            proj_a1.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 1, "count": 1})
        );

        // Live upgrade global reducer registry to v2.
        store.set_reducer_registry(&reg_v2);
        assert_eq!(store.session_reducer_registry(session_a).id(), reg_v1.id());

        // Pinned session A keeps folding new events under v1.
        store
            .append_event(session_a, &ext_event(session_a, BUNDLE, 2))
            .await
            .unwrap();
        let proj_a2 = store.read_projection_shared(session_a).await.unwrap();
        assert_eq!(
            proj_a2.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 1, "count": 2})
        );

        // New session B uses v2 immediately.
        let session_b = SessionId::new();
        store.pin_session_reducers(session_b, &reg_v2);
        store
            .append_event(session_b, &ext_event(session_b, BUNDLE, 1))
            .await
            .unwrap();
        let proj_b1 = store.read_projection_shared(session_b).await.unwrap();
        assert_eq!(
            proj_b1.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 2, "count": 10})
        );

        // Live bundle removal: default registry is now empty.
        store.set_reducer_registry(&ReducerRegistry::empty());
        store
            .append_event(session_a, &ext_event(session_a, BUNDLE, 3))
            .await
            .unwrap();
        let proj_a3 = store.read_projection_shared(session_a).await.unwrap();
        assert_eq!(
            proj_a3.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 1, "count": 3}),
            "pinned session must still fold extension events even after global registry removes the bundle"
        );

        // Explicit rebind of session A to v2 replays deterministically from event_log under v2.
        store.pin_session_reducers(session_a, &reg_v2);
        let proj_a_rebound = store.read_projection_shared(session_a).await.unwrap();
        assert_eq!(
            proj_a_rebound.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 2, "count": 30})
        );

        // Isolated read with reg_v1 does not disturb session A's v2 cache.
        let isolated = store
            .read_projection_with_reducers(session_a, &reg_v1)
            .await
            .unwrap();
        assert_eq!(
            isolated.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 1, "count": 3})
        );
        let proj_a_still_v2 = store.read_projection_shared(session_a).await.unwrap();
        assert_eq!(
            proj_a_still_v2.extensions.get(BUNDLE).unwrap(),
            &serde_json::json!({"version": 2, "count": 30})
        );
    }
}
