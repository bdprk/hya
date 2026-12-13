//! Sparse writer state over the last immutable reader view.
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::size_of;
use std::sync::Arc;

use hya_native_v3_wire::domain::{
    Envelope, Event, FileRestore, MessageId, MessageProjection, Projection, SessionProjection,
};

use crate::store::projection_size::{self, btree_storage, message_bytes, vec_storage};

pub(super) struct Overlay {
    // The canonical reducer sees the session metadata and at most one message.
    scratch: Projection,
    scratch_bytes: usize,
    deleted_extensions: BTreeSet<String>,
    messages: BTreeMap<MessageId, MessageProjection>,
    message_heap: usize,
    appended: Vec<MessageId>,
    order: Option<TranscriptOrder>,
    revert_files_in_base: bool,
}

#[derive(Clone)]
struct TranscriptOrder {
    visible: Vec<MessageId>,
    hidden: Vec<MessageId>,
}

impl Clone for Overlay {
    fn clone(&self) -> Self {
        let scratch = Projection {
            session: self.scratch.session.clone(),
            extensions: self.scratch.extensions.clone(),
            last_seq: self.scratch.last_seq,
        };
        let messages = self.messages.clone();
        Self {
            scratch_bytes: projection_size::projection_bytes(&scratch),
            message_heap: messages.values().map(message_bytes).sum(),
            scratch,
            messages,
            deleted_extensions: self.deleted_extensions.clone(),
            appended: self.appended.clone(),
            order: self.order.clone(),
            revert_files_in_base: self.revert_files_in_base,
        }
    }
}

impl Overlay {
    pub(super) fn new(base: &Projection) -> Self {
        let scratch = metadata(base);
        Self {
            scratch_bytes: projection_size::projection_bytes(&scratch),
            scratch,
            deleted_extensions: BTreeSet::new(),
            messages: BTreeMap::new(),
            message_heap: 0,
            appended: Vec::new(),
            order: None,
            revert_files_in_base: base.session.revert.is_some(),
        }
    }

    pub(super) fn last_seq(&self) -> u64 {
        self.scratch.last_seq
    }

    pub(super) fn bytes(&self) -> usize {
        btree_storage::<String, ()>(self.deleted_extensions.len())
            + self
                .deleted_extensions
                .iter()
                .map(String::capacity)
                .sum::<usize>()
            + self.scratch_bytes
            + self.message_heap
            + vec_storage(&self.appended)
            + self.order.as_ref().map_or(0, |order| {
                vec_storage(&order.visible) + vec_storage(&order.hidden)
            })
            + btree_storage::<MessageId, MessageProjection>(self.messages.len())
            + size_of::<Self>()
            - size_of::<Projection>()
            - 2 * size_of::<usize>()
    }

    fn park_message(&mut self) {
        if let Some(row) = self.scratch.session.messages.pop() {
            let heap = message_bytes(&row);
            self.scratch_bytes -= heap;
            self.message_heap += heap;
            self.messages.insert(row.id, row);
        }
    }

    fn base_row(base: &Projection, id: MessageId) -> Option<&MessageProjection> {
        base.session
            .messages
            .iter()
            .rev()
            .chain(
                base.session
                    .revert
                    .iter()
                    .flat_map(|revert| revert.hidden.iter().rev()),
            )
            .find(|row| row.id == id)
    }

    fn select_message(&mut self, base: &Projection, id: MessageId) {
        if self.scratch.session.messages.last().map(|row| row.id) == Some(id) {
            return;
        }
        self.park_message();
        if self
            .order
            .as_ref()
            .is_some_and(|order| !order.visible.contains(&id))
        {
            return;
        }
        let old_capacity = vec_storage(&self.scratch.session.messages);
        let row = if let Some(row) = self.messages.remove(&id) {
            self.message_heap -= message_bytes(&row);
            Some(row)
        } else if self.order.is_some() {
            Self::base_row(base, id).cloned()
        } else {
            base.session
                .messages
                .iter()
                .rev()
                .find(|row| row.id == id)
                .cloned()
        };
        if let Some(row) = row {
            self.scratch_bytes += message_bytes(&row);
            self.scratch.session.messages.push(row);
        }
        self.scratch_bytes += vec_storage(&self.scratch.session.messages) - old_capacity;
    }

    fn order(&mut self, base: &Projection) -> &mut TranscriptOrder {
        self.order.get_or_insert_with(|| TranscriptOrder {
            visible: base
                .session
                .messages
                .iter()
                .map(|row| row.id)
                .chain(std::mem::take(&mut self.appended))
                .collect(),
            hidden: base
                .session
                .revert
                .iter()
                .filter(|_| self.revert_files_in_base)
                .flat_map(|revert| revert.hidden.iter().map(|row| row.id))
                .collect(),
        })
    }

    // These events change transcript order. Move IDs here and leave the
    // message payloads shared until a caller asks for a Projection.
    fn reorder(&mut self, base: &Projection, env: &Envelope) -> bool {
        match &env.event {
            Event::SessionReverted { message, files, .. } => {
                let order = self.order(base);
                if let Some(index) = order.visible.iter().position(|id| id == message) {
                    let mut hidden = order.visible.split_off(index);
                    hidden.append(&mut order.hidden);
                    order.hidden = hidden;
                    let mut merged = files.clone();
                    let previous = if self.revert_files_in_base {
                        base.session
                            .revert
                            .as_ref()
                            .unwrap_or_else(|| unreachable!("reader view owns the pending revert"))
                            .files
                            .clone()
                    } else {
                        self.scratch
                            .session
                            .revert
                            .take()
                            .map_or_else(Vec::new, |revert| revert.files)
                    };
                    FileRestore::merge_undos(&mut merged, previous);
                    self.revert_files_in_base = false;
                    self.scratch.session.revert =
                        Some(hya_native_v3_wire::domain::RevertProjection {
                            message: *message,
                            files: merged,
                            hidden: Vec::new(),
                        });
                    self.park_message();
                    self.scratch_bytes = projection_size::projection_bytes(&self.scratch);
                }
            }
            Event::SessionUnreverted { .. } => {
                let order = self.order(base);
                order.visible.append(&mut std::mem::take(&mut order.hidden));
                self.revert_files_in_base = false;
                self.scratch.session.revert = None;
                self.scratch_bytes = projection_size::projection_bytes(&self.scratch);
            }
            Event::ContextCompacted {
                message,
                to_message,
                step_cut,
                ..
            } => {
                self.park_message();
                let order = self.order(base);
                if let Some(marker) = order.visible.iter().position(|id| id == message) {
                    self.select_message(base, *message);
                    if let Some(row) = self.scratch.session.messages.last_mut() {
                        row.context_seq = env.seq.0;
                    }
                    self.order(base).visible.remove(marker);
                    if let Some(cut) = step_cut {
                        self.select_message(base, *to_message);
                        if let Some(row) = self.scratch.session.messages.last_mut()
                            && let Some(index) = row
                                .parts
                                .iter()
                                .position(|part| part.id() == cut.through_part)
                        {
                            row.folded_parts = index + 1;
                        }
                    }
                    let order = self.order(base);
                    let boundary = if let Some(cut) = step_cut {
                        order.visible.iter().position(|id| *id == cut.kept_head)
                    } else {
                        order
                            .visible
                            .iter()
                            .position(|id| id == to_message)
                            .map(|index| index + 1)
                    };
                    order.visible.insert(
                        boundary.unwrap_or(marker.min(order.visible.len())),
                        *message,
                    );
                }
            }
            _ => return false,
        }
        self.scratch.last_seq = env.seq.0;
        true
    }

    fn load_bundle(&mut self, base: &Projection, bundle: &str) {
        if !self.deleted_extensions.contains(bundle)
            && !self.scratch.extensions.contains_key(bundle)
            && let Some((key, value)) = base.extensions.get_key_value(bundle)
        {
            let before = projection_size::bundle_bytes(&self.scratch, bundle);
            self.scratch.extensions.insert(key.clone(), value.clone());
            self.scratch_bytes += projection_size::bundle_bytes(&self.scratch, bundle) - before;
        }
    }

    pub(super) fn apply(&mut self, base: &Projection, env: &Envelope) -> bool {
        if self.reorder(base, env) {
            return true;
        }
        if let Event::Extension { bundle, .. } = &env.event {
            self.load_bundle(base, bundle);
            self.deleted_extensions.remove(bundle);
        }
        if let Some(id) = projection_size::transcript_message(&env.event) {
            self.select_message(base, id);
            if self.scratch.session.messages.is_empty()
                && matches!(env.event, Event::MessageStarted { .. })
            {
                self.revert_files_in_base = false;
                if let Some(order) = &mut self.order {
                    for id in std::mem::take(&mut order.hidden) {
                        if let Some(row) = self.messages.remove(&id) {
                            self.message_heap -= message_bytes(&row);
                        }
                    }
                    order.visible.push(id);
                } else {
                    self.appended.push(id);
                }
            }
        }
        projection_size::apply(&mut self.scratch, &mut self.scratch_bytes, env);
        true
    }

    pub(super) fn materialize(mut self, base: Arc<Projection>) -> Projection {
        self.park_message();
        if let Some(order) = self.order.take() {
            return self.materialize_ordered(base, order);
        }
        let Projection {
            session,
            extensions,
            ..
        } = match Arc::try_unwrap(base) {
            Ok(base) => base,
            Err(base) => Projection {
                session: SessionProjection {
                    messages: base
                        .session
                        .messages
                        .iter()
                        .map(|row| self.messages.remove(&row.id).unwrap_or_else(|| row.clone()))
                        .collect(),
                    revert: self
                        .scratch
                        .session
                        .revert
                        .as_ref()
                        .and_then(|_| base.session.revert.clone()),
                    ..SessionProjection::default()
                },
                extensions: base
                    .extensions
                    .iter()
                    .filter(|(key, _)| {
                        !self.scratch.extensions.contains_key(*key)
                            && !self.deleted_extensions.contains(*key)
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
                last_seq: 0,
            },
        };
        self.scratch.session.messages = session.messages;
        for row in &mut self.scratch.session.messages {
            if let Some(updated) = self.messages.remove(&row.id) {
                *row = updated;
            }
        }
        self.scratch
            .session
            .messages
            .extend(self.appended.into_iter().map(|id| {
                self.messages
                    .remove(&id)
                    .unwrap_or_else(|| unreachable!("new message is stored in the overlay"))
            }));
        if self.scratch.session.revert.is_some() {
            self.scratch.session.revert = session.revert;
        }
        let mut extensions = extensions;
        for key in &self.deleted_extensions {
            extensions.remove(key);
        }
        extensions.append(&mut self.scratch.extensions);
        self.scratch.extensions = extensions;
        self.scratch
    }
    fn materialize_ordered(mut self, base: Arc<Projection>, order: TranscriptOrder) -> Projection {
        let mut original = HashMap::with_capacity(order.visible.len() + order.hidden.len());
        let base = Arc::try_unwrap(base);
        let (mut extensions, files) = match base {
            Ok(mut base) => {
                for row in base.session.messages.drain(..) {
                    original.insert(row.id, Cow::Owned(row));
                }
                let files = base.session.revert.map(|revert| {
                    for row in revert.hidden {
                        original.insert(row.id, Cow::Owned(row));
                    }
                    revert.files
                });
                (base.extensions, files)
            }
            Err(ref base) => {
                for row in &base.session.messages {
                    original.insert(row.id, Cow::Borrowed(row));
                }
                let files = base.session.revert.as_ref().and_then(|revert| {
                    for row in &revert.hidden {
                        original.insert(row.id, Cow::Borrowed(row));
                    }
                    self.revert_files_in_base.then(|| revert.files.clone())
                });
                (
                    base.extensions
                        .iter()
                        .filter(|(key, _)| {
                            !self.scratch.extensions.contains_key(*key)
                                && !self.deleted_extensions.contains(*key)
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                    files,
                )
            }
        };
        let mut take_row = |id| {
            self.messages.remove(&id).unwrap_or_else(|| {
                original
                    .remove(&id)
                    .unwrap_or_else(|| unreachable!("ordered message exists"))
                    .into_owned()
            })
        };
        self.scratch.session.messages = order.visible.into_iter().map(&mut take_row).collect();
        if let Some(revert) = &mut self.scratch.session.revert {
            revert.hidden = order.hidden.into_iter().map(take_row).collect();
            if self.revert_files_in_base {
                revert.files =
                    files.unwrap_or_else(|| unreachable!("reader view owns the pending revert"));
            }
        }
        for key in &self.deleted_extensions {
            extensions.remove(key);
        }
        extensions.append(&mut self.scratch.extensions);
        self.scratch.extensions = extensions;
        self.scratch
    }
}

// Keep the transcript and extension heap in the reader view until a new
// reader needs a full Projection. The reducer still sees pending reverts.
pub(super) fn metadata(base: &Projection) -> Projection {
    let SessionProjection {
        id,
        parent,
        agent,
        model,
        workdir,
        initial_context,
        instructions,
        project,
        kind,
        agent_model_overrides,
        permission_mode,
        pending_groups,
        active_grants,
        title,
        metadata,
        archived,
        ephemeral,
        additional_roots,
        messages: _,
        forked_from,
        forked_before,
        files,
        revert,
        usage,
        cost,
        todos,
        jobs,
        todo_last_id,
        file_revision,
    } = &base.session;
    Projection {
        session: SessionProjection {
            id: *id,
            parent: *parent,
            agent: agent.clone(),
            model: model.clone(),
            workdir: workdir.clone(),
            initial_context: initial_context.clone(),
            instructions: instructions.clone(),
            project: *project,
            kind: *kind,
            agent_model_overrides: agent_model_overrides.clone(),
            permission_mode: permission_mode.clone(),
            pending_groups: pending_groups.clone(),
            active_grants: active_grants.clone(),
            title: title.clone(),
            metadata: metadata.clone(),
            archived: archived.clone(),
            ephemeral: *ephemeral,
            additional_roots: additional_roots.clone(),
            messages: Vec::new(),
            forked_from: *forked_from,
            forked_before: *forked_before,
            files: files.clone(),
            revert: revert
                .as_ref()
                .map(|revert| hya_native_v3_wire::domain::RevertProjection {
                    message: revert.message,
                    hidden: Vec::new(),
                    files: Vec::new(),
                }),
            usage: usage.clone(),
            cost: *cost,
            todos: todos.clone(),
            jobs: jobs.clone(),
            todo_last_id: *todo_last_id,
            file_revision: *file_revision,
        },
        extensions: BTreeMap::new(),
        last_seq: base.last_seq,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use hya_native_v3_wire::domain::{
        CompactionStrategy, EventSeq, PartId, Role, SessionId, StepCut,
    };

    fn envelope(seq: u64, event: Event) -> Envelope {
        Envelope {
            seq: EventSeq(seq),
            ts_millis: seq as i64,
            event,
        }
    }

    fn check_overlay(mut expected: Projection, events: Vec<Event>) {
        let base = Arc::new(expected.clone());
        let mut overlay = Overlay::new(&base);
        for event in events {
            let env = envelope(expected.last_seq + 1, event);
            expected.apply(&env);
            assert!(overlay.apply(&base, &env));
            assert_eq!(
                overlay.scratch_bytes,
                projection_size::projection_bytes(&overlay.scratch),
                "{:?}",
                env.event
            );
        }
        assert_eq!(overlay.materialize(Arc::clone(&base)), expected);
    }

    #[test]
    fn shared_transcript_revert_unrevert_and_step_compaction_match_replay() {
        let session = SessionId::new();
        let [head, tail, summary] = std::array::from_fn(|_| MessageId::new());
        let part = PartId::new();
        let started = |message| Event::MessageStarted {
            session,
            message,
            role: Role::Assistant,
            agent: None,
            model: None,
        };
        let revert = |message, saved, error| Event::SessionReverted {
            session,
            message,
            files: vec![hya_native_v3_wire::domain::FileRestore {
                path: "file".into(),
                restored: hya_native_v3_wire::domain::FileState::Absent,
                saved,
                observed: false,
                pinned: false,
                error,
            }],
        };
        let unrevert = || Event::SessionUnreverted {
            session,
            files: Vec::new(),
        };
        let saved = hya_native_v3_wire::domain::FileState::Stored {
            hash: "original".into(),
            size: 8,
        };
        let skipped = || {
            revert(
                tail,
                hya_native_v3_wire::domain::FileState::Omitted {
                    size: 3_000_000,
                    reason: "too_large".into(),
                },
                Some("file left unchanged".into()),
            )
        };
        let initial = [
            started(head),
            started(tail),
            Event::TextStart {
                session,
                message: tail,
                part,
            },
            started(summary),
            revert(summary, saved, None),
        ];
        let projection = || {
            Projection::from_events(
                &initial
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(index, event)| envelope(index as u64 + 1, event))
                    .collect::<Vec<_>>(),
            )
        };
        check_overlay(
            projection(),
            vec![
                skipped(),
                unrevert(),
                Event::ContextCompacted {
                    session,
                    message: summary,
                    strategy: CompactionStrategy::Rewrite,
                    from_message: head,
                    to_message: tail,
                    folded_count: 1,
                    input_tokens_est: 100,
                    threshold: 50,
                    step_cut: Some(StepCut {
                        through_part: part,
                        kept_head: tail,
                    }),
                },
                Event::TextDelta {
                    session,
                    message: tail,
                    part,
                    delta: "after rewrite".into(),
                },
            ],
        );
        check_overlay(projection(), vec![started(MessageId::new()), unrevert()]);
        check_overlay(projection(), vec![skipped()]);
    }
}
