//! One short-lived wait graph per host, across sessions. Keys identify
//! physical instances. No owner, payload or authorization is stored here.
//!
//! The graph is coarser than a call chain. An open A -> B edge rejects every
//! call that leads from B back to A, including one from an unrelated session.
//! Such a caller sees `Unavailable` until the opposite edge closes.
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::app::lock_unpoison as lock;
use crate::engine::hya_bus::Error;

#[derive(Default)]
pub(in crate::app) struct Waits(Mutex<HashMap<u64, HashMap<u64, usize>>>);

pub(in crate::app) struct Edge<'a>(&'a Waits, u64, u64);

impl Waits {
    #[cfg(test)]
    pub(in crate::app) fn is_empty(&self) -> bool {
        lock(&self.0).is_empty()
    }

    pub(in crate::app) fn enter(&self, caller: u64, provider: u64) -> Result<Edge<'_>, Error> {
        let mut graph = lock(&self.0);
        if caller == provider {
            return Err(Error::Unavailable);
        }
        // A leaf cannot close a cycle. In particular a single hop needs
        // neither a work stack nor a visited set.
        if let Some(next) = graph.get(&provider) {
            let mut stack: Vec<_> = next.keys().copied().collect();
            let mut seen = HashSet::new();
            while let Some(id) = stack.pop() {
                if id == caller {
                    return Err(Error::Unavailable);
                }
                if seen.insert(id)
                    && let Some(outgoing) = graph.get(&id)
                {
                    stack.extend(outgoing.keys().copied());
                }
            }
        }
        *graph
            .entry(caller)
            .or_default()
            .entry(provider)
            .or_default() += 1;
        Ok(Edge(self, caller, provider))
    }
}

impl Drop for Edge<'_> {
    fn drop(&mut self) {
        let Self(graph, caller, provider) = self;
        let mut graph = lock(&graph.0);
        if let Some(outgoing) = graph.get_mut(caller)
            && let Some(count) = outgoing.get_mut(provider)
        {
            *count -= 1;
            if *count == 0 {
                outgoing.remove(provider);
            }
            if outgoing.is_empty() {
                graph.remove(caller);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_reject_cycles_and_count_overlapping_edges() -> Result<(), Error> {
        let graph = Waits::default();
        let mut calls = (0..32)
            .map(|_| graph.enter(1, 2))
            .collect::<Result<Vec<_>, _>>()?;
        let edge = graph.enter(2, 3)?;
        assert!(graph.enter(3, 1).is_err());
        calls.truncate(1);
        assert!(graph.enter(2, 1).is_err());
        drop(calls);
        drop(graph.enter(3, 1)?);
        drop(edge);
        assert!(graph.enter(1, 1).is_err());
        // An unrelated opposite call is refused only while the edge is open.
        let open = graph.enter(1, 2)?;
        assert!(matches!(graph.enter(2, 1), Err(Error::Unavailable)));
        drop(open);
        drop(graph.enter(2, 1)?);
        assert!(lock(&graph.0).is_empty());
        Ok(())
    }

    #[test]
    fn waits_reject_opposite_direction_between_same_instances() -> Result<(), Error> {
        let graph = Waits::default();
        let forward = graph.enter(1, 2)?;
        // Sessions are not part of the key; opposite directions on the same
        // physical instances conservatively close a cycle and stay rejected.
        assert!(graph.enter(2, 1).is_err());
        assert!(graph.enter(2, 1).is_err());
        drop(forward);
        let reverse = graph.enter(2, 1)?;
        assert!(graph.enter(1, 2).is_err());
        drop(reverse);
        assert!(lock(&graph.0).is_empty());
        Ok(())
    }
}
