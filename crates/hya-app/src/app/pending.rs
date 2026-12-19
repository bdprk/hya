//! Pending interactive permission approvals, grouped step approvals, saved SQLite rules, and user questions.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque, btree_map};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::time::Instant;

use futures::stream::{FuturesUnordered, StreamExt};
use hya_api::error::Code;
use hya_api::v2 as pb;
use hya_domain::domain::permission::{PermissionGrant, PermissionGrantScope, PermissionSource};
use hya_domain::domain::{
    Envelope, Event, MessageId, PartProjection, PermissionRequestId, ProjectId, Role, SessionId,
    ToolCallId, ToolPartState,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::control::{ApiError as V2Error, PermissionsControl};
use super::lock_unpoison as lock;
use super::service_storage::{PermissionStorage, SessionQueries};
use super::tasks::TaskGroup;
use crate::engine::catalog_scope::canonical_project_path;
use crate::engine::{SessionEngine, StepApprovalBatch};
use crate::tool::permission_batch::{
    ApprovalGroupKey, ApprovalScope, EffectClass, ScopedGrant, saved_selector_scope,
};
use crate::tool::{
    Action, AskRequest, Decision, GrantScope, InteractionError, ParsedRule, PermissionPlane,
    QuestionAnswer, QuestionKind, QuestionPrompt, QuestionReply, QuestionRequest, RememberScope,
    Resource, format_rule_for_grant,
};
use hya_session::store::{SavedPermission, StoreError, application::with_interactive_reads};
#[cfg(test)]
use hya_store::store::SessionStore;

const GLOBAL_PROJECT: &str = "global";
const MAX_PENDING_GROUPS: usize = 32;
const UNATTENDED_PERMISSION_TIMEOUT: Duration = Duration::from_secs(30 * 60);
const EXPIRY_FEEDBACK: &str = "The permission request expired before anyone answered it.";
const CAP_DENIAL: &str = "Too many different approvals are pending. Narrow or batch the requests, for example by working in one directory.";

// Share each notification across readers. Only a pointer is reserved
// for each payload in the two rings, including while the server is idle.
#[derive(Clone)]
struct PendingEvents(broadcast::Sender<Arc<PendingEvent>>);
pub type PendingReceiver = broadcast::Receiver<Arc<PendingEvent>>;

impl Default for PendingEvents {
    fn default() -> Self {
        Self(broadcast::channel(4096).0)
    }
}

impl PendingEvents {
    fn subscribe(&self) -> PendingReceiver {
        self.0.subscribe()
    }

    fn publish(&self, event: PendingEvent) {
        let _ = self.0.send(Arc::new(event));
    }

    fn resolved(
        &self,
        session: Option<SessionId>,
        id: &str,
        snapshot: Option<InteractionSnapshot>,
    ) {
        self.publish(PendingEvent::Resolved {
            session,
            id: id.to_owned(),
            snapshot,
        });
    }
}

#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "The broadcast ring stores an Arc. Boxing a permission would add a second allocation."
)]
pub enum PendingEvent {
    PermissionRequested(PermissionRequestView),
    QuestionRequested(QuestionRequestView),
    Resolved {
        session: Option<SessionId>,
        id: String,
        snapshot: Option<InteractionSnapshot>,
    },
}
#[derive(Clone)]
pub enum InteractionSnapshot {
    Permission(Box<PermissionRequestView>),
    Question(QuestionRequestView),
}
#[derive(Clone, Copy)]
pub enum PermissionReply {
    Once,
    Always,
    Reject,
    RejectGroup,
}

#[derive(Clone)]
pub(crate) struct ToolCallArgs {
    pub(crate) name: String,
    pub(crate) input: Value,
}
#[derive(Clone)]
pub struct PermissionRequestView {
    pub id: String,
    pub session: Option<SessionId>,
    pub(crate) action: String,
    pub(crate) resource: String,
    pub(crate) always: Vec<String>,
    pub(crate) message_id: Option<MessageId>,
    pub(crate) call_id: Option<ToolCallId>,
    pub(crate) tool: Option<ToolCallArgs>,
    pub(crate) follower_count: u32,
    pub group: Option<pb::PermissionGroupInfo>,
}
impl From<PermissionRequestView> for pb::Interaction {
    fn from(v: PermissionRequestView) -> Self {
        let title = format!("{} {}", v.action, v.resource).trim().to_owned();
        let mut p = serde_json::Map::from_iter([
            ("action".into(), Value::String(v.action)),
            ("resource".into(), Value::String(v.resource)),
            ("always".into(), serde_json::json!(v.always)),
        ]);
        if let Some(m) = v.message_id {
            p.insert("messageId".into(), m.to_string().into());
        }
        if let Some(c) = v.call_id {
            p.insert("callId".into(), c.to_string().into());
        }
        if let Some(t) = v.tool {
            if !t.name.is_empty() {
                p.insert("tool".into(), t.name.into());
            }
            p.insert("input".into(), t.input);
        }
        Self {
            id: v.id,
            session: v.session.map(|s| s.to_string()).unwrap_or_default(),
            r#type: pb::InteractionType::Permission as i32,
            title,
            payload: Some(hya_api::json::to_struct(Value::Object(p))),
            group: v.group,
            ..Default::default()
        }
    }
}
impl From<QuestionRequestView> for pb::Interaction {
    fn from(v: QuestionRequestView) -> Self {
        let (title, detail, options) = v
            .questions
            .first()
            .map(|f| {
                (
                    f.question.clone(),
                    f.header.clone(),
                    f.options.iter().map(|o| o.label.clone()).collect(),
                )
            })
            .unwrap_or_default();
        Self {
            id: v.id,
            session: v.session.to_string(),
            r#type: pb::InteractionType::Question as i32,
            title,
            detail,
            options,
            payload: Some(hya_api::json::to_struct(
                serde_json::json!({"questions": v.questions}),
            )),
            ..Default::default()
        }
    }
}

#[derive(Clone)]
pub struct PermissionRequests {
    inner: Arc<Mutex<BTreeMap<String, PendingPermission>>>,
    sweeps: Arc<std::sync::Mutex<BTreeMap<SessionId, u64>>>,
    saved_lock: Arc<Mutex<()>>,
    attendance: Arc<std::sync::Mutex<Attendance>>,
    attendance_changed: Arc<tokio::sync::Notify>,
    engine: Option<Arc<SessionEngine>>,
    events: PendingEvents,
    store: PermissionStorage,
}
#[derive(Default)]
struct Attendance {
    clients: HashMap<(SessionId, bool), usize>,
    pending: HashMap<SessionId, Weak<PendingAttendance>>,
}

struct PendingAttendance {
    ancestors: Vec<SessionId>,
    unattended_since: std::sync::Mutex<Option<Instant>>,
}

impl Attendance {
    fn update(&mut self) {
        let now = Instant::now();
        self.pending.retain(|id, waiting| {
            let Some(waiting) = waiting.upgrade() else {
                return false;
            };
            let mut since = lock(&waiting.unattended_since);
            if Self::attends(&self.clients, *id, &waiting.ancestors) {
                *since = None;
            } else {
                since.get_or_insert(now);
            }
            true
        });
    }

    fn attends(
        clients: &HashMap<(SessionId, bool), usize>,
        id: SessionId,
        ancestors: &[SessionId],
    ) -> bool {
        clients.contains_key(&(id, false))
            || clients.contains_key(&(id, true))
            || ancestors
                .iter()
                .any(|parent| clients.contains_key(&(*parent, true)))
    }
}

pub struct InteractionClient(PermissionRequests, (SessionId, bool));
impl Drop for InteractionClient {
    fn drop(&mut self) {
        let mut attendance = lock(&self.0.attendance);
        let count = attendance
            .clients
            .get_mut(&self.1)
            .unwrap_or_else(|| unreachable!("attached client scope"));
        *count -= 1;
        if *count == 0 {
            attendance.clients.remove(&self.1);
            attendance.update();
            self.0.attendance_changed.notify_one();
        }
    }
}
#[derive(Default)]
struct Group {
    key: Option<ApprovalGroupKey>,
    effect: Option<EffectClass>,
    published: bool,
    member_id: Option<PermissionRequestId>,
    finished: Option<CancellationToken>,
    followers: VecDeque<PendingPermission>,
}
struct PendingPermission {
    explicit_deadline: Option<Instant>,
    queued_at: Instant,
    attendance: Option<Arc<PendingAttendance>>,
    session: Option<SessionId>,
    message_id: Option<MessageId>,
    call_id: Option<ToolCallId>,
    tool: Option<ToolCallArgs>,
    action: Action,
    resource: Resource,
    remember: RememberScope,
    reply: oneshot::Sender<Decision>,
    group: Group,
}

type BatchCall = (SessionId, MessageId, ToolCallId);
type PendingMap = BTreeMap<String, PendingPermission>;

impl PendingPermission {
    fn group_deadline(&self) -> Option<Instant> {
        let unattended = self
            .attendance
            .as_ref()
            .map_or(Some(self.queued_at), |a| *lock(&a.unattended_since));
        std::iter::once(self)
            .chain(&self.group.followers)
            .flat_map(|entry| {
                entry.explicit_deadline.into_iter().chain(
                    unattended
                        .map(|since| since.max(entry.queued_at) + UNATTENDED_PERMISSION_TIMEOUT),
                )
            })
            .min()
    }

    fn batch_call(&self) -> Option<BatchCall> {
        self.group.finished.as_ref()?;
        Some((self.session?, self.message_id?, self.call_id?))
    }
    fn closed(&self) -> bool {
        self.reply.is_closed()
            || self
                .group
                .finished
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
    fn is_split(&self) -> bool {
        self.group.finished.is_some() && self.group.effect.is_none()
    }
    fn member_key(&self, fallback: &str) -> String {
        self.group
            .member_id
            .map_or_else(|| fallback.to_owned(), |m| m.to_string())
    }
}

pub fn is_group_rule(row: &SavedPermission) -> bool {
    row.id.starts_with("psv_group_")
        || row.id.starts_with("psv_selector_")
        || (row.action == "externaldirectory" && row.resource != "*")
}

fn record_reject(rejected: &mut HashSet<BatchCall>, e: &PendingPermission, d: &Decision) {
    if matches!(d, Decision::Reject { .. })
        && let Some(c) = e.batch_call()
    {
        rejected.insert(c);
    }
}

impl PermissionRequests {
    pub(super) fn new(store: PermissionStorage) -> Self {
        Self {
            inner: Arc::default(),
            sweeps: Arc::default(),
            saved_lock: Arc::default(),
            attendance: Arc::default(),
            attendance_changed: Arc::default(),
            engine: None,
            events: PendingEvents::default(),
            store,
        }
    }
    pub(crate) fn bind(
        &mut self,
        mut rx: mpsc::UnboundedReceiver<AskRequest>,
        engine: &Arc<SessionEngine>,
        handlers: &TaskGroup,
    ) {
        // A replacement stream must not inherit an earlier listener's pending map.
        if self.engine.is_some() {
            *self = Self::new(self.store.clone());
        }
        let mut batches = Some(engine.attach_step_approvals());
        let mut turn_events = Some(engine.bus().subscribe_filtered(Arc::new(|env| {
            matches!(
                env.event,
                Event::MessageFinished {
                    role: Role::Assistant,
                    ..
                }
            )
        })));
        self.engine = Some(engine.clone());
        let engine = engine.clone();
        let b = self.clone();
        handlers.spawn(async move {
            let (mut finished, mut rx_open) = (FuturesUnordered::new(), true);
            loop {
                let pending = b.inner.lock().await;
                let has_pending = !pending.is_empty();
                let deadline = pending.values().filter_map(PendingPermission::group_deadline).min();
                drop(pending);
                let req = tokio::select! {
                    () = b.attendance_changed.notified(), if has_pending => continue,
                    () = async { if let Some(at) = deadline { tokio::time::sleep_until(at).await; } }, if deadline.is_some() => {
                        b.expire().await;
                        continue;
                    }
                    Some(()) = finished.next(), if !finished.is_empty() => {
                        b.prune(&mut *b.inner.lock().await);
                        continue;
                    }
                    batch = async { batches.as_mut().unwrap_or_else(|| unreachable!()).recv().await }, if batches.is_some() => {
                        if let Some(batch) = batch {
                            finished.push(batch.finished.clone().cancelled_owned());
                            b.publish_batch(batch, &engine).await;
                        } else { batches = None; }
                        continue;
                    }
                    ev = async { turn_events.as_mut().unwrap_or_else(|| unreachable!()).recv().await }, if turn_events.is_some() => {
                        match ev {
                            Ok(e) => if let Event::MessageFinished { session, message, role: Role::Assistant, .. } = e.event {
                                b.drain_map(&mut *b.inner.lock().await, |_, x| (x.session == Some(session) && x.message_id == Some(message)).then_some(()), |_, _| {});
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => b.prune(&mut *b.inner.lock().await),
                            Err(broadcast::error::RecvError::Closed) => turn_events = None,
                        }
                        continue;
                    }
                    req = rx.recv(), if rx_open => match req { Some(r) => r, None => { rx_open = false; continue; } },
                    else => break,
                };
                let (id, key) = (req.id.to_string(), ApprovalGroupKey::exact(&req.action, &req.resource));
                let entry = b.make_entry(req, key, None).await;
                let mut pending = b.inner.lock().await;
                if let Some(dec) = b.reeval_entry(&engine, &entry).await {
                    let _ = entry.reply.send(dec);
                    continue;
                }
                b.prune(&mut pending);
                if b.insert(&mut pending, &id, entry) && let Some(e) = pending.get_mut(&id) {
                    b.publish_requested(&id, e);
                }
            }
        });
    }

    pub fn attach_client(&self, session: SessionId, descendants: bool) -> InteractionClient {
        let scope = (session, descendants);
        let mut attendance = lock(&self.attendance);
        let count = attendance.clients.entry(scope).or_default();
        *count += 1;
        if *count == 1 {
            attendance.update();
            self.attendance_changed.notify_one();
        }
        InteractionClient(self.clone(), scope)
    }

    async fn track_attendance(&self, session: SessionId) -> Arc<PendingAttendance> {
        if let Some(existing) = lock(&self.attendance)
            .pending
            .get(&session)
            .and_then(Weak::upgrade)
        {
            return existing;
        }
        let mut ancestors = Vec::new();
        let mut current = session;
        loop {
            let parent = match self.store.log.cached_parent_fast(current) {
                Some(parent) => parent,
                None => self
                    .store
                    .log
                    .read_projection_core(current)
                    .await
                    .ok()
                    .and_then(|p| p.session.parent),
            };
            let Some(parent) = parent else {
                break;
            };
            if parent == session || ancestors.contains(&parent) {
                break;
            }
            ancestors.push(parent);
            current = parent;
        }
        let mut attendance = lock(&self.attendance);
        attendance
            .pending
            .retain(|_, tracked| tracked.strong_count() > 0);
        let since =
            (!Attendance::attends(&attendance.clients, session, &ancestors)).then(Instant::now);
        let tracked = Arc::new(PendingAttendance {
            ancestors,
            unattended_since: std::sync::Mutex::new(since),
        });
        attendance.pending.insert(session, Arc::downgrade(&tracked));
        tracked
    }

    async fn expire(&self) {
        let mut pending = self.inner.lock().await;
        self.prune(&mut pending);
        let now = Instant::now();
        let due: Vec<_> = pending
            .iter()
            .filter(|(_, e)| e.group_deadline().is_some_and(|at| at <= now))
            .map(|(id, _)| id.clone())
            .collect();
        let mut rejected = HashSet::new();
        let feedback = Some(EXPIRY_FEEDBACK.to_owned());
        for id in due {
            self.resolve_group(&mut pending, &id, |member| {
                let decision = Decision::Reject {
                    feedback: feedback.clone(),
                };
                record_reject(&mut rejected, &member, &decision);
                let _ = member.reply.send(decision);
            });
        }
        self.reject_siblings(&mut pending, &rejected, feedback);
    }

    pub fn subscribe(&self) -> PendingReceiver {
        self.events.subscribe()
    }
    fn view(&self, id: &str, e: &PendingPermission) -> PermissionRequestView {
        let always = always_pattern(e);
        PermissionRequestView {
            id: id.to_owned(),
            session: e.session,
            action: action_name(e.action.clone()),
            resource: e.resource.pattern(),
            group: group_info(e, always.is_some()),
            follower_count: u32::try_from(e.group.followers.len()).unwrap_or(u32::MAX),
            always: always.into_iter().collect(),
            message_id: e.message_id,
            call_id: e.call_id,
            tool: e.tool.clone(),
        }
    }
    fn publish_requested(&self, id: &str, e: &mut PendingPermission) {
        e.group.published = true;
        self.events
            .publish(PendingEvent::PermissionRequested(self.view(id, e)));
    }
    fn publish_resolved(&self, id: &str, entry: &PendingPermission) {
        let snapshot = entry
            .group
            .published
            .then(|| InteractionSnapshot::Permission(Box::new(self.view(id, entry))));
        self.events.resolved(entry.session, id, snapshot);
    }

    pub async fn list(&self) -> Vec<PermissionRequestView> {
        let mut p = self.inner.lock().await;
        self.prune(&mut p);
        p.iter()
            .filter(|(_, e)| e.session.is_some())
            .map(|(id, e)| self.view(id, e))
            .collect()
    }
    pub async fn session_for(&self, id: &str) -> Option<SessionId> {
        let mut p = self.inner.lock().await;
        self.prune(&mut p);
        p.get(id)?.session
    }
    async fn reeval_entry(&self, eng: &SessionEngine, e: &PendingPermission) -> Option<Decision> {
        let s = e.session?;
        with_interactive_reads(reeval(
            eng,
            s,
            e.action.clone(),
            &e.resource,
            e.tool.as_ref().map(|t| t.name.as_str()),
        ))
        .await
    }
    async fn make_entry(
        &self,
        req: AskRequest,
        key: ApprovalGroupKey,
        finished: Option<CancellationToken>,
    ) -> PendingPermission {
        let (message_id, call_id) = tool_correlation(self.store.log.as_ref(), &req).await;
        let tool = match (req.session, call_id) {
            (Some(s), Some(c)) => tool_call_args(self.store.log.as_ref(), s, c).await,
            _ => None,
        };
        let effect = finished.as_ref().map(|_| key.effect());
        let group = Group {
            key: Some(key),
            effect,
            member_id: Some(req.id),
            finished,
            ..Group::default()
        };
        let queued_at = Instant::now();
        let attendance = match req.session {
            Some(session) => Some(self.track_attendance(session).await),
            None => None,
        };
        PendingPermission {
            explicit_deadline: req
                .expires_after
                .filter(|d| !d.is_zero())
                .and_then(|d| queued_at.checked_add(d)),
            queued_at,
            attendance,
            session: req.session,
            message_id,
            call_id,
            tool,
            action: req.action,
            resource: req.resource,
            remember: req.remember,
            reply: req.reply,
            group,
        }
    }

    async fn publish_batch(&self, batch: StepApprovalBatch, engine: &SessionEngine) {
        let StepApprovalBatch {
            asks,
            finished,
            published,
            policy_current,
        } = batch;
        let mut entries = Vec::with_capacity(asks.len());
        for ask in asks {
            if finished.is_cancelled() {
                return;
            }
            let id = ask.request.id.to_string();
            entries.push((
                id,
                self.make_entry(ask.request, ask.key, Some(finished.clone()))
                    .await,
            ));
        }
        let mut pending = self.inner.lock().await;
        self.prune(&mut pending);
        if !policy_current() {
            let (mut unresolved, mut rejected) = (Vec::new(), HashSet::new());
            for (id, e) in entries {
                if let Some(d) = self.reeval_entry(engine, &e).await {
                    record_reject(&mut rejected, &e, &d);
                    let _ = e.reply.send(for_waiter(&e.group, d));
                } else {
                    unresolved.push((id, e));
                }
            }
            self.reject_siblings(&mut pending, &rejected, None);
            entries = unresolved
                .into_iter()
                .filter_map(|(id, e)| {
                    if e.batch_call().is_some_and(|c| rejected.contains(&c)) {
                        let _ = e.reply.send(Decision::Reject { feedback: None });
                        None
                    } else {
                        Some((id, e))
                    }
                })
                .collect();
        }
        if let Some(session) = entries.first().and_then(|(_, e)| e.session) {
            let (mut keys, mut new_heads, mut iter) = (
                pending_keys(&pending, session)
                    .cloned()
                    .collect::<HashSet<_>>(),
                Vec::new(),
                entries.into_iter().peekable(),
            );
            while let Some(first) = iter.next() {
                let call = first.1.call_id;
                let mut members = vec![first];
                while iter.peek().is_some_and(|(_, e)| e.call_id == call) {
                    members.extend(iter.next());
                }
                let extra: HashSet<_> = members
                    .iter()
                    .filter_map(|(_, e)| e.group.key.as_ref())
                    .filter(|k| !keys.contains(*k))
                    .cloned()
                    .collect();
                if keys.len() + extra.len() > MAX_PENDING_GROUPS {
                    for (_, e) in members {
                        let _ = e.reply.send(Decision::Reject {
                            feedback: Some(CAP_DENIAL.into()),
                        });
                    }
                    continue;
                }
                keys.extend(extra);
                for (id, e) in members {
                    if self.insert(&mut pending, &id, e) {
                        new_heads.push(id);
                    }
                }
            }
            for id in new_heads {
                if let Some(e) = pending.get_mut(&id) {
                    self.publish_requested(&id, e);
                }
            }
        }
        let _ = published.send(());
    }

    fn insert(&self, pending: &mut PendingMap, id: &str, e: PendingPermission) -> bool {
        if e.closed() {
            return false;
        }
        if let Some(session) = e.session {
            if e.group.finished.is_none()
                && let Some(key) = &e.group.key
            {
                let keys: HashSet<_> = pending_keys(pending, session).collect();
                if !keys.contains(key) && keys.len() >= MAX_PENDING_GROUPS {
                    let _ = e.reply.send(Decision::Reject {
                        feedback: Some(CAP_DENIAL.into()),
                    });
                    return false;
                }
            }
            for head in pending
                .values_mut()
                .filter(|h| h.session == Some(session) && !h.is_split())
            {
                let same_kind = e.group.key.is_some()
                    && e.group.key == head.group.key
                    && e.group.finished.is_some() == head.group.finished.is_some();
                let merge = if e.group.finished.is_some() {
                    !head.group.published
                } else {
                    head.remember == e.remember && head.action == e.action
                };
                if same_kind && merge {
                    head.group.followers.push_back(e);
                    return false;
                }
            }
        }
        pending.insert(id.to_owned(), e);
        true
    }

    fn drain_map<T>(
        &self,
        pending: &mut PendingMap,
        mut pick: impl FnMut(&str, &PendingPermission) -> Option<T>,
        mut on_drop: impl FnMut(PendingPermission, T),
    ) {
        let mut heads = Vec::new();
        for (id, head) in pending.iter_mut() {
            head.group.followers = std::mem::take(&mut head.group.followers)
                .into_iter()
                .filter_map(|e| match pick(id, &e) {
                    Some(v) => {
                        on_drop(e, v);
                        None
                    }
                    None => Some(e),
                })
                .collect();
            if let Some(v) = pick(id, head) {
                heads.push((id.clone(), v));
            }
        }
        for (id, v) in heads {
            if let Some(mut head) = pending.remove(&id) {
                self.publish_resolved(&id, &head);
                let f = std::mem::take(&mut head.group.followers);
                self.rotate(pending, f);
                on_drop(head, v);
            }
        }
    }
    fn prune(&self, pending: &mut PendingMap) {
        self.drain_map(pending, |_, e| e.closed().then_some(()), |_, _| {});
    }
    fn reject_siblings(
        &self,
        pending: &mut PendingMap,
        rejected: &HashSet<BatchCall>,
        fb: Option<String>,
    ) {
        if rejected.is_empty() {
            return;
        }
        self.drain_map(
            pending,
            |_, e| {
                e.batch_call()
                    .is_some_and(|c| rejected.contains(&c))
                    .then_some(())
            },
            |e, _| {
                let _ = e.reply.send(Decision::Reject {
                    feedback: fb.clone(),
                });
            },
        );
    }
    fn rotate(&self, pending: &mut PendingMap, mut followers: VecDeque<PendingPermission>) {
        followers.retain(|e| !e.closed());
        if let Some(mut next) = followers.pop_front() {
            let id = PermissionRequestId::new().to_string();
            next.group.followers = followers;
            self.publish_requested(&id, &mut next);
            pending.insert(id, next);
        }
    }
    fn resolve_group(
        &self,
        pending: &mut PendingMap,
        id: &str,
        mut send: impl FnMut(PendingPermission),
    ) -> bool {
        let Some(mut e) = pending.remove(id) else {
            return false;
        };
        self.publish_resolved(id, &e);
        let f = std::mem::take(&mut e.group.followers);
        for w in std::iter::once(e).chain(f) {
            send(w);
        }
        true
    }

    pub async fn reply(
        &self,
        session: SessionId,
        id: &str,
        reply: PermissionReply,
        message: Option<String>,
        control: Option<&dyn PermissionsControl>,
    ) -> Result<bool, V2Error> {
        let mut p = self.inner.lock().await;
        self.prune(&mut p);
        self.reply_locked(&mut p, session, id, reply, message, control)
            .await
    }

    async fn persist_grant(
        &self,
        session: SessionId,
        id: &str,
        entry: &PendingPermission,
        batch: bool,
        normalized: bool,
        control: Option<&dyn PermissionsControl>,
    ) -> Result<(), V2Error> {
        let pattern = always_pattern(entry).ok_or_else(|| {
            V2Error::invalid_argument(
                "this approval cannot be saved as an exact permission rule; choose Allow Once",
            )
        })?;
        let selector = normalized_selector(entry);
        let ext = entry.action == Action::ExternalDirectory;
        if entry.remember.session_root {
            // A session-only root never reaches the project or global rule store. The approval
            // is a Session grant in the ledger, so replay rebuilds it and the user can revoke it.
            let (Some(engine), Some(key)) = (&self.engine, &entry.group.key) else {
                return Err(V2Error::internal("session grant ledger is unavailable"));
            };
            engine
                .issue_scoped_grant(
                    session,
                    ScopedGrant::new(key.clone(), ApprovalScope::Session, None, 0),
                    None,
                )
                .await?
                .ok_or_else(|| {
                    V2Error::new(
                        Code::FailedPrecondition,
                        "the requested approval scope is no longer active",
                    )
                })?;
            return Ok(());
        }
        if let Some(ctrl) = control.filter(|_| !batch || normalized || ext) {
            let root = self.grant_project_root(session, &entry.remember).await?;
            let key = entry.group.key.as_ref().filter(|_| normalized);
            let display = key.map_or(pattern.as_str(), |k| {
                if entry.action == Action::Mcp {
                    &k.tool
                } else {
                    &k.pattern
                }
            });
            let saved = if ext
                || normalized
                    && (!ordinary_toml_selector(&entry.action)
                        || *display != pattern
                        || entry.action == Action::Mcp)
            {
                let action = selector.map_or_else(|| entry.action.clone(), Action::custom);
                let tool = match entry.action {
                    Action::ExternalDirectory => "ExternalDir",
                    Action::Mcp => "Mcp",
                    _ => key.map_or("", |k| k.tool.as_str()),
                };
                ctrl.add_remembered_grant(
                    root.as_deref(),
                    action,
                    &format!("{tool}({display})"),
                    &pattern,
                )
                .await
            } else {
                ctrl.add_grant(root.as_deref(), entry.action.clone(), &pattern)
                    .await
            };
            saved.map_err(|e| V2Error::invalid_argument(format!("could not save grant: {e}")))?;
        } else if let Some(kind) = selector {
            self.save_row(
                format!("psv_selector_{id}"),
                saved_project(&entry.remember),
                Action::custom(kind),
                pattern.clone(),
            )
            .await?;
        } else if normalized || batch && ext {
            self.save_row(
                format!("psv_group_{id}"),
                saved_project(&entry.remember),
                entry.action.clone(),
                pattern.clone(),
            )
            .await?;
        } else if let Some((proj, res)) = saved_row(&entry.remember) {
            self.save_row(format!("psv_{id}"), proj, entry.action.clone(), res)
                .await?;
        } else if let (
            Some(engine),
            RememberScope {
                scope: Some(sc),
                pattern: pat,
                ..
            },
        ) = (&self.engine, &entry.remember)
        {
            let _g = self.saved_lock.lock().await;
            engine
                .permission_plane()
                .grant_scoped(sc.clone(), entry.action.clone(), pat)
                .await;
        }
        let grant_pat = entry
            .group
            .key
            .as_ref()
            .filter(|k| normalized && !k.pattern.is_empty())
            .map_or(pattern, |k| k.pattern.clone());
        let grant = PermissionGrant {
            id: id.to_owned(),
            source: PermissionSource::User,
            scope: PermissionGrantScope::Always,
            pattern: grant_pat,
            snapshot_generation: 0,
            binding: None,
            budget: None,
        };
        self.store
            .log
            .append_event(session, &Event::PermissionGrantIssued { session, grant })
            .await?;
        Ok(())
    }

    async fn reply_locked(
        &self,
        pending: &mut PendingMap,
        session: SessionId,
        id: &str,
        reply: PermissionReply,
        message: Option<String>,
        control: Option<&dyn PermissionsControl>,
    ) -> Result<bool, V2Error> {
        let Some(entry) = pending.get(id).filter(|e| e.session == Some(session)) else {
            return Ok(false);
        };
        let batch = entry.group.finished.is_some();
        let normalized = batch && entry.group.key.as_ref().is_some_and(|k| !k.is_legacy());
        if matches!(reply, PermissionReply::Always) {
            self.persist_grant(session, id, entry, batch, normalized, control)
                .await?;
        }
        match reply {
            PermissionReply::Always | PermissionReply::RejectGroup => {
                let applied = if matches!(reply, PermissionReply::Always)
                    && !batch
                    && (control.is_some() || self.engine.is_some())
                {
                    PermissionReply::Once
                } else {
                    reply
                };
                let mut rejected = HashSet::new();
                if !self.resolve_group(pending, id, |w| {
                    let dec = to_decision(applied, message.clone());
                    if matches!(reply, PermissionReply::RejectGroup) {
                        record_reject(&mut rejected, &w, &dec);
                    }
                    let _ = w.reply.send(dec);
                }) {
                    return Ok(false);
                }
                self.reject_siblings(pending, &rejected, message);
            }
            PermissionReply::Once | PermissionReply::Reject => {
                let Some(mut entry) = pending.remove(id) else {
                    return Ok(false);
                };
                self.publish_resolved(id, &entry);
                let followers = std::mem::take(&mut entry.group.followers);
                if matches!(reply, PermissionReply::Reject)
                    && let Some(c) = entry.batch_call()
                {
                    self.reject_siblings(pending, &HashSet::from([c]), message.clone());
                }
                self.rotate(pending, followers);
                let _ = entry.reply.send(to_decision(reply, message));
            }
        }
        Ok(true)
    }

    async fn grant_project_root(
        &self,
        session: SessionId,
        remember: &RememberScope,
    ) -> Result<Option<PathBuf>, V2Error> {
        let proj = saved_project(remember);
        if proj == GLOBAL_PROJECT {
            return Ok(None);
        }
        let id = proj
            .parse::<ProjectId>()
            .map_err(|_| V2Error::internal("invalid permission grant project ID"))?;
        let project = self
            .store
            .projects
            .get_project(id)
            .await?
            .ok_or_else(|| V2Error::not_found("permission grant project no longer exists"))?;
        let workdir = self
            .store
            .log
            .read_projection_shared(session)
            .await?
            .session
            .workdir
            .as_deref()
            .and_then(|d| canonical_project_path(Path::new(&d)).ok());
        let root = project
            .roots
            .iter()
            .filter_map(|r| {
                let c = canonical_project_path(Path::new(r)).ok()?;
                workdir.as_ref().filter(|w| w.starts_with(&c))?;
                Some((c.components().count(), r))
            })
            .max_by_key(|(d, _)| *d)
            .map(|(_, r)| r)
            .or_else(|| project.roots.first())
            .ok_or_else(|| V2Error::internal("project has no roots"))?;
        Ok(Some(PathBuf::from(root)))
    }

    pub async fn list_members(
        &self,
        id: &str,
        page: &Option<pb::PageRequest>,
    ) -> Result<pb::ListInteractionMembersResponse, V2Error> {
        let mut p = self.inner.lock().await;
        self.prune(&mut p);
        let e = p
            .get(id)
            .ok_or_else(|| V2Error::not_found("interaction not found"))?;
        if e.group.effect.is_none() || e.group.key.is_none() {
            return Err(V2Error::invalid_argument(
                "interaction has no permission group",
            ));
        }
        let (members, page) = hya_api::cursor::paginate(
            std::iter::once(e).chain(&e.group.followers).collect(),
            page,
        )?;
        Ok(pb::ListInteractionMembersResponse {
            members: members.into_iter().map(member_pb).collect(),
            page: Some(page),
        })
    }

    pub async fn reply_group(
        &self,
        engine: &SessionEngine,
        id: &str,
        resp: pb::PermissionGroupResponse,
        control: Option<&dyn PermissionsControl>,
    ) -> Result<bool, V2Error> {
        use {pb::ApprovalScope as AS, pb::PermissionGroupDecision as D};
        let mut p = self.inner.lock().await;
        self.prune(&mut p);
        let Some(e) = p.get(id) else { return Ok(false) };
        let (Some(key), Some(session), Some(_)) = (&e.group.key, e.session, e.group.effect) else {
            return Err(V2Error::invalid_argument(
                "interaction has no permission group",
            ));
        };
        let dec = D::try_from(resp.decision).ok();
        if dec != Some(D::Allow) && (resp.scope != 0 || resp.budget.is_some()) {
            return Err(V2Error::invalid_argument("scope and budget require ALLOW"));
        }
        let reply = match dec {
            Some(D::DenyGroup) => PermissionReply::RejectGroup,
            Some(D::SplitIndividual) => {
                let mut split = Vec::new();
                if !self.resolve_group(&mut p, id, |mut w| {
                    w.group.effect = None;
                    split.push(w);
                }) {
                    return Ok(false);
                }
                for mut w in split {
                    let nid = PermissionRequestId::new().to_string();
                    self.publish_requested(&nid, &mut w);
                    p.insert(nid, w);
                }
                return Ok(true);
            }
            Some(D::Allow) => {
                if resp.budget == Some(0) {
                    return Err(V2Error::invalid_argument("budget must be positive"));
                }
                match AS::try_from(resp.scope).ok() {
                    Some(AS::Call) if resp.budget.unwrap_or(1) == 1 => PermissionReply::Once,
                    Some(AS::Always) if resp.budget.is_none() => PermissionReply::Always,
                    Some(s @ (AS::Step | AS::Turn | AS::Session)) => {
                        let scope = match s {
                            AS::Step => ApprovalScope::Step,
                            AS::Turn => ApprovalScope::Turn,
                            _ => ApprovalScope::Session,
                        };
                        engine
                            .issue_scoped_grant(
                                session,
                                ScopedGrant::new(key.clone(), scope, resp.budget, 0),
                                None,
                            )
                            .await?
                            .ok_or_else(|| {
                                V2Error::new(
                                    Code::FailedPrecondition,
                                    "the requested approval scope is no longer active",
                                )
                            })?;
                        return Ok(self.resolve_group(&mut p, id, |w| {
                            let _ = w.reply.send(Decision::AllowAlways);
                        }));
                    }
                    _ => {
                        return Err(V2Error::invalid_argument(
                            "invalid scope or budget for ALLOW",
                        ));
                    }
                }
            }
            _ => {
                return Err(V2Error::invalid_argument(
                    "unknown permission group decision",
                ));
            }
        };
        self.reply_locked(&mut p, session, id, reply, None, control)
            .await
    }

    pub async fn reevaluate_tree(&self, engine: &SessionEngine, root: SessionId) {
        let pending = self.inner.lock().await;
        let sweep_gen = {
            let mut sw = lock(&self.sweeps);
            let g = sw.entry(root).or_default();
            *g += 1;
            *g
        };
        let Some(rev) = engine.permission_mode_revision(root) else {
            return;
        };
        let items: Vec<_> = pending
            .iter()
            .flat_map(|(id, h)| {
                std::iter::once(h)
                    .chain(&h.group.followers)
                    .filter_map(move |e| {
                        Some((
                            e.member_key(id),
                            e.session?,
                            e.action.clone(),
                            e.resource.clone(),
                            e.tool.as_ref().map(|t| t.name.clone()),
                        ))
                    })
            })
            .collect();
        drop(pending);
        let mut decided = HashMap::new();
        for (id, s, a, r, t) in items {
            if lineage_root(self.store.log.as_ref(), s).await == Some(root)
                && let Some(d) = reeval(engine, s, a, &r, t.as_deref()).await
            {
                decided.insert(id, d);
            }
        }
        let mut pending = self.inner.lock().await;
        if lock(&self.sweeps).get(&root) != Some(&sweep_gen) {
            return;
        }
        engine.with_permission_mode_revision(root, rev, || {
            self.prune(&mut pending);
            let mut rejected = HashSet::new();
            self.drain_map(
                &mut pending,
                |id, e| decided.remove(&e.member_key(id)),
                |e, d| {
                    record_reject(&mut rejected, &e, &d);
                    let _ = e.reply.send(for_waiter(&e.group, d));
                },
            );
            self.reject_siblings(&mut pending, &rejected, None);
        });
    }

    pub async fn list_saved(
        &self,
        project_id: Option<&str>,
    ) -> Result<Vec<SavedPermission>, StoreError> {
        self.store.saved.list_saved_permissions(project_id).await
    }
    pub async fn remove_saved(&self, id: &str, plane: &PermissionPlane) -> Result<(), StoreError> {
        let _g = self.saved_lock.lock().await;
        if let Some(row) = self.store.saved.saved_permission(id).await? {
            self.store.saved.remove_saved_permission(id).await?;
            apply_saved(plane, &row, false).await;
        }
        Ok(())
    }
    pub async fn restore_saved(
        &self,
        plane: &PermissionPlane,
        with_control: bool,
    ) -> Result<usize, StoreError> {
        let mut n = 0;
        for row in self.store.saved.list_saved_permissions(None).await? {
            if (!with_control || is_group_rule(&row)) && apply_saved(plane, &row, true).await {
                n += 1;
            }
        }
        Ok(n)
    }
    async fn save_row(
        &self,
        id: String,
        project_id: String,
        action: Action,
        resource: String,
    ) -> Result<(), StoreError> {
        let _g = self.saved_lock.lock().await;
        let row = SavedPermission {
            id,
            project_id,
            action: action_name(action),
            resource,
            time_created_ms: None,
        };
        self.store.saved.save_permission(&row).await?;
        if let Some(engine) = &self.engine {
            apply_saved(engine.permission_plane(), &row, true).await;
        }
        Ok(())
    }
}

fn pending_keys(p: &PendingMap, s: SessionId) -> impl Iterator<Item = &ApprovalGroupKey> {
    p.values()
        .filter(move |e| e.session == Some(s) && !e.is_split())
        .filter_map(|e| e.group.key.as_ref())
}
fn for_waiter(g: &Group, d: Decision) -> Decision {
    if matches!(d, Decision::AllowOnce) && g.finished.is_some() {
        Decision::AllowAlways
    } else {
        d
    }
}
fn to_decision(r: PermissionReply, feedback: Option<String>) -> Decision {
    match r {
        PermissionReply::Once => Decision::AllowOnce,
        PermissionReply::Always => Decision::AllowAlways,
        PermissionReply::Reject | PermissionReply::RejectGroup => Decision::Reject { feedback },
    }
}
fn ordinary_toml_selector(a: &Action) -> bool {
    matches!(a, Action::Tool | Action::Skill | Action::Mcp)
}
fn normalized_selector(e: &PendingPermission) -> Option<&'static str> {
    e.group.finished.as_ref()?;
    let k = e.group.key.as_ref().filter(|k| !k.is_legacy())?;
    match e.action {
        Action::Bash if k.is_shell_prefix() => Some("bash_simple"),
        Action::Bash => Some("bash_exact"),
        Action::WebFetch => Some("webfetch_origin"),
        Action::WebSearch => Some("websearch_exact"),
        _ => None,
    }
}
fn always_pattern(e: &PendingPermission) -> Option<String> {
    if e.group.finished.is_some()
        && let Some(k) = &e.group.key
    {
        let bad_ext = e.action == Action::ExternalDirectory
            && (k.effect() == EffectClass::ReadOnly
                || k.canonical_directory()?
                    .to_str()
                    .is_none_or(|p| p.contains('\\')));
        if k.is_file_directory() || bad_ext {
            return None;
        }
        match normalized_selector(e) {
            Some("bash_simple") => return Some(k.pattern.clone()),
            Some("webfetch_origin") => return k.is_web_origin().then(|| k.pattern.clone()),
            Some(_) => {
                validate_savable_grant(&e.action, &k.pattern).ok()?;
                return Some(k.pattern.clone());
            }
            None if !k.is_legacy() && !ordinary_toml_selector(&e.action) => {
                validate_savable_grant(&e.action, &k.pattern).ok()?;
                return Some(k.pattern.clone());
            }
            None => {}
        }
    }
    let pat = e.remember.pattern();
    validate_savable_grant(&e.action, pat).ok()?;
    Some(pat.to_owned())
}
fn validate_savable_grant(action: &Action, pattern: &str) -> Result<(), V2Error> {
    let sub = if *action == Action::ExternalDirectory {
        pattern.strip_suffix("/*").unwrap_or(pattern)
    } else {
        pattern
    };
    if (sub.is_empty() && *action != Action::ExternalDirectory)
        || sub.contains('*')
        || sub.trim() != sub
        || (*action == Action::Bash && sub.starts_with("re:"))
        || (*action == Action::WebFetch && sub.starts_with("domain:"))
    {
        return Err(V2Error::invalid_argument(
            "this subject cannot be saved as an exact permission rule; choose Allow Once",
        ));
    }
    ParsedRule::parse(&format_rule_for_grant(action.clone(), pattern)).map_err(|e| {
        V2Error::invalid_argument(format!(
            "this subject cannot be saved as a permission rule; choose Allow Once ({e})"
        ))
    })?;
    Ok(())
}
fn saved_row(r: &RememberScope) -> Option<(String, String)> {
    match &r.scope {
        Some(GrantScope::Project(p)) => Some((p.clone(), r.pattern.clone())),
        _ => None,
    }
}
fn saved_project(r: &RememberScope) -> String {
    saved_row(r).map_or_else(|| GLOBAL_PROJECT.to_owned(), |(p, _)| p)
}
async fn apply_saved(plane: &PermissionPlane, row: &SavedPermission, grant: bool) -> bool {
    let Ok(action) = serde_json::from_value::<Action>(Value::String(row.action.clone())) else {
        return false;
    };
    let norm = row.id.starts_with("psv_selector_");
    let scope = (norm || row.id.starts_with("psv_group_"))
        .then(|| saved_selector_scope(&row.project_id, norm))
        .or_else(|| {
            (row.project_id != GLOBAL_PROJECT).then(|| GrantScope::Project(row.project_id.clone()))
        });
    match (scope, grant) {
        (Some(sc), true) => plane.grant_scoped(sc, action, &row.resource).await,
        (Some(sc), false) => plane.revoke_scoped(&sc, action, &row.resource).await,
        (None, true) => plane.grant_saved(action, &row.resource).await,
        (None, false) => plane.revoke_saved(action, &row.resource).await,
    }
    true
}
fn action_name(a: Action) -> String {
    serde_json::to_value(a)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| "unknown".into())
}
fn member_pb(e: &PendingPermission) -> pb::PermissionGroupMember {
    pb::PermissionGroupMember {
        id: e
            .group
            .member_id
            .map(|id| id.to_string())
            .unwrap_or_default(),
        message_id: e.message_id.map(|id| id.to_string()).unwrap_or_default(),
        call_id: e.call_id.map(|id| id.to_string()).unwrap_or_default(),
        action: action_name(e.action.clone()),
        resource: e.resource.pattern(),
        tool: e.tool.as_ref().map(|t| t.name.clone()).unwrap_or_default(),
        input: e
            .tool
            .as_ref()
            .map(|t| hya_api::json::to_struct(t.input.clone())),
    }
}
fn group_info(e: &PendingPermission, can_save: bool) -> Option<pb::PermissionGroupInfo> {
    let (key, effect) = (e.group.key.as_ref()?, e.group.effect?);
    let ec = match effect {
        EffectClass::ReadOnly => "read_only",
        EffectClass::WorkspaceWrite => "workspace_write",
        EffectClass::ProcessExec => "process_exec",
        EffectClass::NetworkExternal => "network_external",
        EffectClass::SessionControl => "session_control",
        EffectClass::Irreversible => "irreversible",
    };
    let mut available_scopes = vec![
        pb::ApprovalScope::Call as i32,
        pb::ApprovalScope::Step as i32,
        pb::ApprovalScope::Turn as i32,
        pb::ApprovalScope::Session as i32,
    ];
    if can_save {
        available_scopes.push(pb::ApprovalScope::Always as i32);
    }
    Some(pb::PermissionGroupInfo {
        group_key: key.id(),
        group_pattern: key.pattern.clone(),
        effect_class: ec.into(),
        member_count: (1 + e.group.followers.len()) as u32,
        sample_members: std::iter::once(e)
            .chain(&e.group.followers)
            .take(3)
            .map(member_pb)
            .collect(),
        available_scopes,
    })
}
async fn lineage_root(store: &dyn SessionQueries, mut cur: SessionId) -> Option<SessionId> {
    for _ in 0..1024 {
        let parent = match store.cached_parent(cur) {
            Some(p) => Ok(p),
            None => store
                .read_projection_shared(cur)
                .await
                .map(|p| p.session.parent),
        };
        match parent {
            Ok(Some(p)) => cur = p,
            Ok(None) => return Some(cur),
            Err(_) => return None,
        }
    }
    Some(cur)
}
async fn reeval(
    eng: &SessionEngine,
    s: SessionId,
    a: Action,
    r: &Resource,
    t: Option<&str>,
) -> Option<Decision> {
    eng.reevaluate_permission_ask(s, a, r, t)
        .await
        .ok()
        .flatten()
}
async fn tool_call_args(
    store: &dyn SessionQueries,
    s: SessionId,
    call: ToolCallId,
) -> Option<ToolCallArgs> {
    let p = store.read_projection_shared(s).await.ok()?;
    p.session
        .messages
        .iter()
        .rev()
        .flat_map(|m| m.parts.iter())
        .find_map(|part| match part {
            PartProjection::Tool {
                call: c,
                name,
                state,
                ..
            } if *c == call => {
                let (ToolPartState::Pending { input }
                | ToolPartState::Running { input }
                | ToolPartState::Completed { input, .. }
                | ToolPartState::Error { input, .. }) = state;
                Some(ToolCallArgs {
                    name: name.to_string(),
                    input: input.clone(),
                })
            }
            _ => None,
        })
}
async fn tool_correlation(
    store: &dyn SessionQueries,
    req: &AskRequest,
) -> (Option<MessageId>, Option<ToolCallId>) {
    if req.message_id.is_some() && req.call_id.is_some() {
        return (req.message_id, req.call_id);
    }
    let Some(s) = req.session else {
        return (req.message_id, req.call_id);
    };
    let Ok(evs) = store.replay(s).await else {
        return (req.message_id, req.call_id);
    };
    let res = req.resource.pattern();
    let find = |pred: &dyn Fn(&Value) -> bool| {
        evs.iter()
            .rev()
            .find_map(|env: &Envelope| match &env.event {
                Event::ToolCallRequested {
                    message,
                    call,
                    input,
                    ..
                } if req.message_id.is_none_or(|m| m == *message)
                    && req.call_id.is_none_or(|c| c == *call)
                    && pred(input) =>
                {
                    Some((*message, *call))
                }
                _ => None,
            })
    };
    let hit = find(&|v| mentions(v, &res)).or_else(|| find(&|_| true));
    (
        req.message_id.or_else(|| hit.map(|(m, _)| m)),
        req.call_id.or_else(|| hit.map(|(_, c)| c)),
    )
}
fn mentions(v: &Value, r: &str) -> bool {
    match v {
        Value::String(s) => s == r || r.ends_with(&format!("/{s}")) || s.contains(r),
        Value::Array(a) => a.iter().any(|x| mentions(x, r)),
        Value::Object(m) => m.values().any(|x| mentions(x, r)),
        _ => false,
    }
}

// --- User Questions ---

#[derive(Clone, Default)]
pub struct QuestionRequests {
    bound: bool,
    inner: Arc<Mutex<BTreeMap<String, PendingQuestion>>>,
    events: PendingEvents,
}
struct PendingQuestion {
    session: Option<SessionId>,
    questions: Vec<QuestionPrompt>,
    reply: QuestionReply,
}
#[derive(Clone)]
pub struct QuestionRequestView {
    pub id: String,
    pub session: SessionId,
    pub questions: Vec<QuestionInfo>,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct QuestionInfo {
    pub question: String,
    pub header: String,
    pub options: Vec<QuestionOption>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub multiple: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct QuestionOption {
    pub label: String,
    pub description: String,
}

impl QuestionRequests {
    pub(crate) fn bind(
        &mut self,
        mut rx: mpsc::UnboundedReceiver<QuestionRequest>,
        handlers: &TaskGroup,
    ) {
        if self.bound {
            *self = Self::default();
        }
        self.bound = true;
        let (inner, events) = (self.inner.clone(), self.events.clone());
        handlers.spawn(async move {
            while let Some(req) = rx.recv().await {
                let id = req.id.to_string();
                let e = PendingQuestion {
                    session: req.session,
                    questions: req.questions,
                    reply: req.reply,
                };
                let view = q_view(&id, &e);
                let mut map = inner.lock().await;
                prune_questions(&mut map, &events);
                map.insert(id, e);
                drop(map);
                if let Some(v) = view {
                    events.publish(PendingEvent::QuestionRequested(v));
                }
            }
        });
    }
    pub fn subscribe(&self) -> PendingReceiver {
        self.events.subscribe()
    }
    pub async fn list(&self) -> Vec<QuestionRequestView> {
        let mut map = self.inner.lock().await;
        prune_questions(&mut map, &self.events);
        map.iter().filter_map(|(id, e)| q_view(id, e)).collect()
    }
    pub async fn session_for(&self, id: &str) -> Option<SessionId> {
        let mut map = self.inner.lock().await;
        prune_questions(&mut map, &self.events);
        map.get(id)?.session
    }
    /// Answers every question of a pending ask at once, one label list per
    /// question. An answer the ask cannot take fails and leaves it pending.
    pub async fn reply(
        &self,
        session: SessionId,
        id: &str,
        answers: Vec<Vec<String>>,
    ) -> Result<bool, V2Error> {
        self.finish(session, id, |qs| {
            if answers.len() != qs.len() {
                return Err(V2Error::invalid_argument(format!(
                    "the request has {} question(s) but {} answer(s) were given",
                    qs.len(),
                    answers.len()
                )));
            }
            let answers = qs
                .iter()
                .zip(answers)
                .map(|(q, a)| answer(q, a))
                .collect::<Result<_, _>>()?;
            Ok(Ok(answers))
        })
        .await
    }
    pub async fn reject(&self, session: SessionId, id: &str) -> Result<bool, V2Error> {
        self.finish(session, id, |qs| {
            Ok(Ok(vec![QuestionAnswer::Cancelled; qs.len()]))
        })
        .await
    }
    pub async fn fail_unsupported(
        &self,
        session: SessionId,
        id: &str,
        reason: String,
    ) -> Result<bool, V2Error> {
        self.finish(session, id, |_| {
            Ok(Err(InteractionError::Unsupported(reason)))
        })
        .await
    }
    async fn finish(
        &self,
        session: SessionId,
        id: &str,
        build: impl FnOnce(
            &[QuestionPrompt],
        ) -> Result<Result<Vec<QuestionAnswer>, InteractionError>, V2Error>,
    ) -> Result<bool, V2Error> {
        let (e, answers) = {
            let mut p = self.inner.lock().await;
            let btree_map::Entry::Occupied(o) = p.entry(id.to_owned()) else {
                return Ok(false);
            };
            if o.get().session != Some(session) {
                return Ok(false);
            }
            let answers = build(&o.get().questions)?;
            (o.remove(), answers)
        };
        let snapshot = q_view(id, &e).map(InteractionSnapshot::Question);
        let ok = e.reply.send_many(answers);
        self.events.resolved(Some(session), id, snapshot);
        Ok(ok)
    }
}
fn answer(q: &QuestionPrompt, labels: Vec<String>) -> Result<QuestionAnswer, V2Error> {
    let bad =
        |why: &str| V2Error::invalid_argument(format!("question {:?}: {why}", q.info.question));
    let n = labels.len();
    match &q.kind {
        QuestionKind::FreeText { default } => {
            if n > 1 {
                return Err(bad("a free-text question takes at most one answer"));
            }
            Ok(QuestionAnswer::FreeText(
                labels
                    .into_iter()
                    .next()
                    .or_else(|| default.clone())
                    .unwrap_or_default(),
            ))
        }
        QuestionKind::Select {
            options,
            allow_custom,
        } => {
            if !q.info.multiple && n != 1 {
                return Err(bad("a single-choice question takes exactly one answer"));
            }
            let mut sel = Vec::new();
            for label in labels {
                match options.iter().position(|o| o == &label) {
                    Some(idx) if sel.contains(&idx) => {
                        return Err(bad(&format!("{label:?} is selected more than once")));
                    }
                    Some(idx) => sel.push(idx),
                    None if *allow_custom && n == 1 => return Ok(QuestionAnswer::FreeText(label)),
                    None if *allow_custom => {
                        return Err(bad("a custom answer must be the only answer"));
                    }
                    None => return Err(bad(&format!("{label:?} is not one of its options"))),
                }
            }
            Ok(if sel.len() == 1 {
                QuestionAnswer::Selected(sel[0])
            } else {
                QuestionAnswer::SelectedMany(sel)
            })
        }
    }
}
/// Drops questions whose asker went away, announcing each as resolved.
fn prune_questions(map: &mut BTreeMap<String, PendingQuestion>, events: &PendingEvents) {
    map.retain(|id, e| {
        let closed = e.reply.is_closed();
        if closed {
            events.resolved(
                e.session,
                id,
                q_view(id, e).map(InteractionSnapshot::Question),
            );
        }
        !closed
    });
}
fn q_view(id: &str, e: &PendingQuestion) -> Option<QuestionRequestView> {
    let questions = e
        .questions
        .iter()
        .map(|q| QuestionInfo {
            question: q.info.question.clone(),
            header: q.info.header.clone(),
            options: q
                .info
                .options
                .iter()
                .map(|o| QuestionOption {
                    label: o.label.clone(),
                    description: o.description.clone(),
                })
                .collect(),
            multiple: q.info.multiple.then_some(true),
            custom: q.info.custom,
            default: match &q.kind {
                QuestionKind::FreeText { default } => default.clone(),
                QuestionKind::Select { .. } => None,
            },
        })
        .collect();
    Some(QuestionRequestView {
        id: id.to_owned(),
        session: e.session?,
        questions,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_first_listener_reuses_the_initial_queues() {
        use crate::engine::{EventBus, RuntimeRegistry};
        use crate::provider::ProviderRouter;
        use crate::tool::PermissionPolicy;

        let handlers = TaskGroup::default();
        let store = SessionStore::connect_memory().await.unwrap();
        let engine = Arc::new(SessionEngine::new(
            store.clone(),
            Arc::new(ProviderRouter::new()),
            Arc::new(RuntimeRegistry::new(
                Default::default(),
                crate::app::builtin_agent_catalog().unwrap(),
            )),
            PermissionPlane::new(PermissionPolicy::default()).0,
            EventBus::default(),
        ));
        let mut p = PermissionRequests::new(
            crate::app::service_storage::ServiceStorage::from(store).permission_storage(),
        );
        let mut q = QuestionRequests::default();
        let (old_p, old_q) = (p.clone(), q.clone());
        for first in [true, false] {
            p.bind(mpsc::unbounded_channel().1, &engine, &handlers);
            q.bind(mpsc::unbounded_channel().1, &handlers);
            assert_eq!(Arc::ptr_eq(&old_p.inner, &p.inner), first);
            assert_eq!(Arc::ptr_eq(&old_q.inner, &q.inner), first);
            assert_eq!(old_p.events.0.same_channel(&p.events.0), first);
            assert_eq!(old_q.events.0.same_channel(&q.events.0), first);
        }
        handlers.shutdown().await;
    }

    #[tokio::test]
    async fn interaction_subscribers_lag_and_close_independently() {
        use broadcast::error::RecvError::{Closed, Lagged};
        let events = PendingEvents::default();
        let (mut fast, mut slow) = (events.subscribe(), events.subscribe());
        for i in 0..4098 {
            let key = i.to_string();
            events.resolved(None, &key, None);
            assert!(
                matches!(fast.recv().await.as_deref(), Ok(PendingEvent::Resolved { id, .. }) if id == &key)
            );
        }
        drop(events);
        assert!(matches!(slow.recv().await, Err(Lagged(2))));
        assert!(matches!(fast.recv().await, Err(Closed)));
        for i in 2..4098 {
            assert!(
                matches!(slow.recv().await.as_deref(), Ok(PendingEvent::Resolved { id, .. }) if id == &i.to_string())
            );
        }
        assert!(matches!(slow.recv().await, Err(Closed)));
    }

    #[tokio::test]
    async fn expiry_rejects_group_members_and_sibling_checks_in_the_same_batch_call() {
        let requests = PermissionRequests::new(
            crate::app::service_storage::ServiceStorage::from(
                SessionStore::connect_memory().await.unwrap(),
            )
            .permission_storage(),
        );
        let session = SessionId::new();
        let (msg, call, other_call) = (MessageId::new(), ToolCallId::new(), ToolCallId::new());
        let batch = CancellationToken::new();
        let mut decisions = Vec::new();
        let mut pending = PendingMap::new();
        for (pattern, call_id, expiry) in [
            ("echo group", call, None),
            ("echo group", other_call, Some(Duration::from_secs(1))),
            ("echo sibling", other_call, None),
        ] {
            let (reply, answer) = oneshot::channel();
            let id = PermissionRequestId::new();
            let resource = Resource::Command(pattern.into());
            let entry = requests
                .make_entry(
                    AskRequest {
                        id,
                        session: Some(session),
                        message_id: Some(msg),
                        call_id: Some(call_id),
                        action: Action::Bash,
                        resource: resource.clone(),
                        expires_after: expiry,
                        remember: RememberScope {
                            pattern: pattern.into(),
                            scope: None,
                            session_root: false,
                        },
                        reply,
                    },
                    ApprovalGroupKey::exact(&Action::Bash, &resource),
                    Some(batch.clone()),
                )
                .await;
            requests.insert(&mut pending, &id.to_string(), entry);
            decisions.push(answer);
        }
        assert_eq!(pending.len(), 2);
        let mut observed = requests.subscribe();
        for (id, head) in &mut pending {
            requests.publish_requested(id, head);
        }
        *requests.inner.lock().await = pending;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(1)).await;
        requests.expire().await;
        assert!(requests.inner.lock().await.is_empty());
        for answer in decisions {
            assert_eq!(
                answer.await.unwrap(),
                Decision::Reject {
                    feedback: Some(EXPIRY_FEEDBACK.into())
                }
            );
        }
        let counts: Vec<_> =
            std::iter::from_fn(|| observed.try_recv().ok().map(Arc::unwrap_or_clone))
                .filter_map(|event| match event {
                    PendingEvent::PermissionRequested(view) => {
                        Some(view.group.unwrap().member_count)
                    }
                    PendingEvent::Resolved {
                        snapshot: Some(InteractionSnapshot::Permission(view)),
                        ..
                    } => Some(view.group.unwrap().member_count),
                    _ => None,
                })
                .collect();
        assert_eq!(counts, [2, 1, 2, 1]);
    }
}
