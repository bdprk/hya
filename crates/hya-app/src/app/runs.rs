//! Run admission, per-turn completion and writer shutdown shared by application clients.
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hya_api::error::Code;
use hya_api::v2::TurnInfo;
use hya_domain::domain::{MessageId, SessionId};
use tokio::sync::{Notify, mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::{control::ApiError, lock_unpoison as lock};
use crate::engine::{DRAIN_DEADLINE, SessionActivity, SessionEngine};
use crate::store::SessionPlacementChange;

pub enum BusyUpdate {
    Engine(SessionActivity),
    Placement(SessionPlacementChange),
    Run(SessionId, bool),
}

#[derive(Default)]
struct RunInner {
    next: AtomicU64,
    state: Mutex<RunState>,
    draining: AtomicBool,
    released: Notify,
}
#[derive(Default)]
struct RunState {
    runs: HashMap<SessionId, ActiveRun>,
    deleting: HashSet<SessionId>,
    completions: HashMap<SessionId, PendingCompletion>,
    busy_updates: Vec<mpsc::UnboundedSender<BusyUpdate>>,
}
struct PendingCompletion {
    turn: MessageId,
    result: watch::Sender<Option<CompletionResult>>,
    deleted: CancellationToken,
    /// Cancelled when a client cancels the turn after its run ended, while
    /// it still waits for session work (`RunRegistry::cancel_completion`).
    cancel: CancellationToken,
    deferred: Option<TurnInfo>,
}
struct ActiveRun {
    turn: Option<MessageId>,
    id: u64,
    token: CancellationToken,
    admission_closed: Arc<AtomicBool>,
    quiet: bool,
}
pub struct RunGuard {
    reg: RunRegistry,
    session: SessionId,
    id: u64,
    token: CancellationToken,
    closed: Arc<AtomicBool>,
}

#[derive(Clone, Default)]
pub struct RunRegistry(Arc<RunInner>);
#[derive(Clone)]
pub enum CompletionResult {
    Finished(TurnInfo),
    Deleted,
}
pub struct TurnCompletion(
    RunRegistry,
    Option<SessionId>,
    CancellationToken,
    CancellationToken,
);
struct DeleteGuard(RunRegistry, Vec<SessionId>);

impl RunRegistry {
    fn start_with(&self, session: SessionId, quiet: bool) -> Option<RunGuard> {
        let mut st = lock(&self.0.state);
        if self.0.draining.load(Ordering::Acquire)
            || st.deleting.contains(&session)
            || st.runs.contains_key(&session)
            || st.completions.contains_key(&session)
        {
            return None;
        }
        let (id, token, closed) = (
            self.0.next.fetch_add(1, Ordering::Relaxed),
            CancellationToken::new(),
            Arc::new(AtomicBool::new(false)),
        );
        st.runs.insert(
            session,
            ActiveRun {
                turn: None,
                id,
                token: token.clone(),
                admission_closed: closed.clone(),
                quiet,
            },
        );
        if !quiet {
            st.busy_updates
                .retain(|tx| tx.send(BusyUpdate::Run(session, true)).is_ok());
        }
        Some(RunGuard {
            reg: self.clone(),
            session,
            id,
            token,
            closed,
        })
    }
    pub fn cancel(&self, s: SessionId) -> bool {
        let st = lock(&self.0.state);
        st.runs.get(&s).map(|r| r.token.clone()).is_some_and(|t| {
            t.cancel();
            true
        })
    }
    pub fn observe_busy(&self, tx: mpsc::UnboundedSender<BusyUpdate>) {
        let mut st = lock(&self.0.state);
        for (&s, r) in &st.runs {
            if !r.quiet {
                let _ = tx.send(BusyUpdate::Run(s, true));
            }
        }
        st.busy_updates.push(tx);
    }
    pub fn is_busy(&self, s: SessionId) -> bool {
        let st = lock(&self.0.state);
        st.runs.contains_key(&s)
    }
    fn active_sessions(&self) -> Vec<SessionId> {
        let st = lock(&self.0.state);
        st.runs.keys().copied().collect()
    }
    pub fn admitted_turn(&self, s: SessionId) -> Option<MessageId> {
        let st = lock(&self.0.state);
        st.runs.get(&s).and_then(|r| r.turn)
    }
    pub fn subscribe_completion(
        &self,
        s: SessionId,
        turn: MessageId,
    ) -> Option<watch::Receiver<Option<CompletionResult>>> {
        let st = lock(&self.0.state);
        st.completions
            .get(&s)
            .filter(|e| e.turn == turn)
            .map(|e| e.result.subscribe())
    }
    fn begin_delete(&self, sessions: Vec<SessionId>) -> Option<DeleteGuard> {
        let mut st = lock(&self.0.state);
        if sessions.iter().any(|s| st.deleting.contains(s)) {
            return None;
        }
        for s in &sessions {
            if let Some(r) = st.runs.get(s) {
                r.admission_closed.store(true, Ordering::Release);
            }
        }
        st.deleting.extend(sessions.iter().copied());
        Some(DeleteGuard(self.clone(), sessions))
    }
}

impl RunRegistry {
    pub fn cancel_matching(&self, s: SessionId, turn: &str, f: impl FnOnce()) -> bool {
        let st = lock(&self.0.state);
        let Some(r) = st
            .runs
            .get(&s)
            .filter(|r| r.turn.is_some_and(|id| id.to_string() == turn))
        else {
            return false;
        };
        f();
        r.token.cancel();
        true
    }
    /// Cancel the pending completion of `s`: the turn's run has ended but its
    /// completion still waits for session work. With `turn`, only when it is
    /// that turn's completion.
    pub(crate) fn cancel_completion(&self, s: SessionId, turn: Option<&str>) -> bool {
        let st = lock(&self.0.state);
        let Some(p) = st
            .completions
            .get(&s)
            .filter(|p| turn.is_none_or(|t| p.turn.to_string() == t))
        else {
            return false;
        };
        p.cancel.cancel();
        true
    }
    async fn wait_until(
        &self,
        dl: Option<tokio::time::Instant>,
        pred: impl Fn(&RunState) -> bool,
    ) -> bool {
        loop {
            let n = self.0.released.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if pred(&lock(&self.0.state)) {
                return true;
            }
            match dl {
                Some(d) => {
                    if tokio::time::timeout_at(d, n).await.is_err() {
                        return pred(&lock(&self.0.state));
                    }
                }
                None => n.await,
            }
        }
    }
    async fn wait_sessions_idle(&self, sessions: &[SessionId]) {
        self.wait_until(None, |st| sessions.iter().all(|s| !st.runs.contains_key(s)))
            .await;
    }
    pub async fn wait_idle(&self, dl: tokio::time::Instant) -> bool {
        self.wait_until(Some(dl), |st| st.runs.is_empty()).await
    }
    pub fn begin_drain(&self) {
        self.0.draining.store(true, Ordering::Release);
    }
    pub fn draining(&self) -> bool {
        self.0.draining.load(Ordering::Acquire)
    }
}
impl RunGuard {
    pub fn admitted(&self, turn: MessageId) -> TurnCompletion {
        let mut st = lock(&self.reg.0.state);
        if let Some(r) = st.runs.get_mut(&self.session) {
            r.turn = Some(turn);
        }
        let (deleted, cancel) = (CancellationToken::new(), CancellationToken::new());
        let entry = PendingCompletion {
            turn,
            result: watch::channel(None).0,
            deleted: deleted.clone(),
            cancel: cancel.clone(),
            deferred: None,
        };
        st.completions.insert(self.session, entry);
        TurnCompletion(self.reg.clone(), Some(self.session), deleted, cancel)
    }
    pub fn admission_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }
}
impl Drop for RunGuard {
    fn drop(&mut self) {
        let mut st = lock(&self.reg.0.state);
        if matches!(st.runs.get(&self.session), Some(a) if a.id == self.id)
            && let Some(r) = st.runs.remove(&self.session)
        {
            if !r.quiet {
                st.busy_updates
                    .retain(|tx| tx.send(BusyUpdate::Run(self.session, false)).is_ok());
            }
            drop(st);
            self.reg.0.released.notify_waiters();
        }
    }
}
impl TurnCompletion {
    pub fn publish(mut self, info: TurnInfo) {
        let Some(s) = self.1.take() else { return };
        let mut st = lock(&self.0.0.state);
        if st.deleting.contains(&s) {
            if let Some(p) = st.completions.get_mut(&s) {
                p.deferred = Some(info);
            }
        } else if let Some(p) = st.completions.remove(&s) {
            p.result
                .send_replace(Some(CompletionResult::Finished(info)));
        }
    }
    /// Resolves once a client cancelled the turn (`RunRegistry::cancel_completion`).
    pub(crate) async fn cancelled(&self) {
        self.3.cancelled().await;
    }
    pub async fn deleted(&self) {
        self.2.cancelled().await;
    }
}
impl Drop for TurnCompletion {
    fn drop(&mut self) {
        if let Some(s) = self.1 {
            lock(&self.0.0.state).completions.remove(&s);
        }
    }
}
impl DeleteGuard {
    fn deleted(&self) {
        let mut st = lock(&self.0.0.state);
        for s in &self.1 {
            if let Some(p) = st.completions.remove(s) {
                p.result.send_replace(Some(CompletionResult::Deleted));
                p.deleted.cancel();
            }
        }
    }
}
impl Drop for DeleteGuard {
    fn drop(&mut self) {
        let mut st = lock(&self.0.0.state);
        for s in &self.1 {
            st.deleting.remove(s);
            if let Some(info) = st.completions.get_mut(s).and_then(|p| p.deferred.take())
                && let Some(p) = st.completions.remove(s)
            {
                p.result
                    .send_replace(Some(CompletionResult::Finished(info)));
            }
        }
    }
}

/// A borrowed view of the registry for one caller. A visitor can share run
/// exclusion with the owner without inheriting the owner's engine privileges.
pub struct SessionRuns<'a> {
    runs: &'a RunRegistry,
    engine: &'a SessionEngine,
}

impl RunRegistry {
    pub fn for_engine<'a>(&'a self, engine: &'a SessionEngine) -> SessionRuns<'a> {
        SessionRuns { runs: self, engine }
    }
}

impl SessionRuns<'_> {
    pub async fn collect_pinned_sessions(&self) -> Vec<SessionId> {
        let mut sessions = self.runs.active_sessions();
        let mut seen: HashSet<_> = sessions.iter().copied().collect();
        sessions.extend(
            self.engine
                .pinned_active_roots()
                .into_iter()
                .filter(|s| seen.insert(*s)),
        );
        self.descendants(sessions, seen).await
    }
    pub async fn collect_session_tree(&self, root: SessionId) -> Vec<SessionId> {
        self.descendants(vec![root], HashSet::from([root])).await
    }
    // Handoff skips unreadable trees. Deletion must instead propagate every
    // read error before cancelling anything.
    async fn descendants(
        &self,
        mut sessions: Vec<SessionId>,
        mut seen: HashSet<SessionId>,
    ) -> Vec<SessionId> {
        for root in sessions.clone() {
            if let Ok(tree) = self.engine.list_descendant_sessions(root).await {
                sessions.extend(tree.into_iter().map(|(s, _)| s).filter(|s| seen.insert(*s)));
            }
        }
        sessions
    }
    /// None means the tree was busy and cancellation was not requested.
    pub async fn prepare_reload_tree(
        &self,
        root: SessionId,
        force_cancel: bool,
    ) -> Option<Vec<SessionId>> {
        let tree = self.collect_session_tree(root).await;
        if tree.iter().any(|&s| self.is_busy(s)) {
            if !force_cancel {
                return None;
            }
            self.cancel_tree_and_wait(&tree).await;
        }
        Some(tree)
    }
    pub async fn cancel_tree_and_wait(&self, tree: &[SessionId]) -> bool {
        let mut cancelled = false;
        for &s in tree {
            cancelled |= self.cancel_run(s).await;
        }
        let _ =
            tokio::time::timeout(Duration::from_secs(5), self.runs.wait_sessions_idle(tree)).await;
        cancelled
    }
    fn start_with(&self, s: SessionId, quiet: bool) -> Option<RunGuard> {
        (!self.engine.has_active_service_work(s))
            .then(|| self.runs.start_with(s, quiet))
            .flatten()
    }
    pub fn start_run(&self, s: SessionId) -> Option<RunGuard> {
        self.start_with(s, false)
    }
    pub fn reserve_quiet(&self, s: SessionId) -> Option<RunGuard> {
        self.start_with(s, true)
    }
    pub fn is_busy(&self, s: SessionId) -> bool {
        self.runs.is_busy(s) || self.engine.has_active_service_work(s) || self.engine.turn_active(s)
    }
    pub async fn cancel_run(&self, s: SessionId) -> bool {
        let turn = self.engine.stop_user_turn(s).await;
        let model = self.runs.cancel(s);
        let service = self.engine.cancel_service_work(s).await;
        turn || model || service
    }

    /// Block new admissions and settle all writers before removing the log.
    /// The caller invalidates its local read caches only after a successful commit.
    pub async fn delete_session(
        &self,
        session: SessionId,
    ) -> Result<Option<Vec<SessionId>>, ApiError> {
        self.engine.ensure_session_delete_allowed(session).await?;
        let (mut sessions, mut visited, mut i) = (vec![session], HashSet::from([session]), 0);
        while let Some(&parent) = sessions.get(i) {
            sessions.extend(
                self.engine
                    .list_child_sessions(parent)
                    .await?
                    .into_iter()
                    .filter(|c| visited.insert(*c)),
            );
            i += 1;
        }
        let deleting = self
            .runs
            .begin_delete(sessions.clone())
            .ok_or_else(|| ApiError::new(Code::SessionBusy, "session busy"))?;
        let settle = async {
            for &s in &sessions {
                self.cancel_run(s).await;
            }
            self.runs.wait_sessions_idle(&sessions).await;
            for &s in &sessions {
                let _ = self.engine.cancel_service_work(s).await;
            }
            for &s in &sessions {
                self.engine.wait_service_work_idle(s).await?;
            }
            for &s in &sessions {
                self.engine.stop_user_turn(s).await;
                if !self.engine.wait_turn_idle(s, DRAIN_DEADLINE).await {
                    return Err(ApiError::unavailable(
                        "session deletion timed out waiting for turn writers; no sessions were deleted",
                    ));
                }
            }
            // Idle turns can no longer start jobs. Drain the whole tree under
            // the same deadline before removing any session's event log.
            let jobs = self.engine.job_hub();
            futures::future::join_all(sessions.iter().map(|&s| jobs.drain_for_delete(s))).await;
            Ok(())
        };
        tokio::time::timeout(DRAIN_DEADLINE, settle)
            .await
            .map_err(|_| ApiError::unavailable("session deletion timed out waiting for active writers; no sessions were deleted"))??;
        let deleted = self.engine.delete_session(session).await?;
        if deleted {
            deleting.deleted();
        }

        Ok(deleted.then_some(sessions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_delete_blocks_only_its_tree_and_rollback_releases_admission()
    -> Result<(), &'static str> {
        let runs = RunRegistry::default();
        let (parent, child, other) = (SessionId::new(), SessionId::new(), SessionId::new());
        let run = runs.start_with(child, false).ok_or("idle child")?;
        let delete = runs
            .begin_delete(vec![parent, child])
            .ok_or("first delete")?;
        assert!(run.admission_closed());
        assert!(runs.begin_delete(vec![child, other]).is_none());
        assert!(runs.start_with(parent, false).is_none());
        assert!(runs.start_with(other, false).is_some());
        drop(run);
        assert!(runs.start_with(child, true).is_none());
        drop(delete);
        assert!(runs.start_with(parent, false).is_some());
        assert!(runs.start_with(child, false).is_some());
        Ok(())
    }

    #[test]
    fn deletion_defers_completion_and_cancellation_matches_the_specific_turn()
    -> Result<(), &'static str> {
        let s = SessionId::new();
        let runs = RunRegistry::default();
        for deleted in [false, true] {
            let run = runs.start_with(s, false).ok_or("admission open")?;
            let turn = MessageId::new();
            let c = run.admitted(turn);
            let wr = runs.subscribe_completion(s, turn).ok_or("admitted turn")?;
            let d = runs
                .begin_delete(vec![s])
                .ok_or("no deletion in progress")?;
            drop(run);
            c.publish(TurnInfo::default());
            assert!(wr.borrow().is_none());
            if deleted {
                d.deleted();
            }
            drop(d);
            assert!(matches!(
                (&*wr.borrow(), deleted),
                (Some(CompletionResult::Finished(_)), false)
                    | (Some(CompletionResult::Deleted), true)
            ));
        }
        let (t1, t2) = (MessageId::new(), MessageId::new());
        let r1 = runs.start_with(s, false).ok_or("admission open")?;
        r1.admitted(t1);
        drop(r1);
        let r2 = runs.start_with(s, false).ok_or("admission open")?;
        r2.admitted(t2);
        assert!(!runs.cancel_matching(s, &t1.to_string(), || panic!("stale")));
        assert!(runs.cancel_matching(s, &t2.to_string(), || {}));
        assert!(r2.token().is_cancelled());
        Ok(())
    }
}
