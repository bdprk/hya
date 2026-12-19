//! Heap accounting for the store's shared projection cache.

use std::mem::{size_of, size_of_val};

use hya_domain::domain::permission::PermissionGrant;
use hya_domain::domain::{
    Envelope, Event, FileState, MessageId, MessageProjection, PartProjection, Projection,
    RevertProjection, SessionProjection, TodoItem, ToolPartState,
};
use serde_json::Value;

pub(super) fn vec_storage<T>(items: &Vec<T>) -> usize {
    items.capacity() * size_of::<T>()
}

fn vec_bytes<T>(items: &Vec<T>, heap: impl Fn(&T) -> usize) -> usize {
    vec_storage(items) + items.iter().map(heap).sum::<usize>()
}

pub(super) fn btree_storage<K, V>(len: usize) -> usize {
    // Estimate node storage from Rust's 11-slot nodes and minimum occupancy.
    let nodes = if len <= 11 {
        usize::from(len != 0)
    } else {
        (len - 1) / 6 + 1
    };
    let leaf = (16 + 11 * (size_of::<K>() + size_of::<V>())).next_multiple_of(8);
    nodes * leaf + (nodes / 6 + usize::from(nodes > 1)) * 12 * size_of::<usize>()
}

fn json_bytes(value: &Value) -> usize {
    match value {
        Value::String(text) => text.capacity(),
        Value::Array(items) => vec_bytes(items, json_bytes),
        Value::Object(fields) => {
            // With preserve_order, serde_json uses IndexMap. Its capacity is
            // private, so estimate the entry vector and hash index from length.
            let buckets = if fields.is_empty() {
                0
            } else {
                (fields.len() + fields.len().div_ceil(7))
                    .next_power_of_two()
                    .max(4)
            };
            let slots = if buckets < 8 {
                buckets.saturating_sub(1)
            } else {
                buckets - buckets / 8
            };
            slots * (size_of::<String>() + size_of::<Value>() + size_of::<usize>())
                + buckets * (size_of::<usize>() + 1)
                + if buckets == 0 { 0 } else { 16 }
                + fields
                    .iter()
                    .map(|(key, value)| key.capacity() + json_bytes(value))
                    .sum::<usize>()
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
    }
}

// Future opaque extension state can supply its heap charge here.
fn extension_bytes(value: &Value) -> usize {
    json_bytes(value)
}

// serde_json hides IndexMap capacity. Rebuild reducer-owned objects so
// deleted keys do not leave an arbitrarily large allocation behind.
fn compact_extension_objects(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            let old = std::mem::take(fields);
            for (key, mut value) in old {
                compact_extension_objects(&mut value);
                fields.insert(key, value);
            }
        }
        Value::Array(items) => {
            for item in items {
                compact_extension_objects(item);
            }
        }
        _ => {}
    }
}

pub(crate) fn compact_projection_extensions(projection: &mut Projection) {
    for value in projection.extensions.values_mut() {
        compact_extension_objects(value);
    }
}

fn optional_json(value: &Option<Value>) -> usize {
    value.as_ref().map_or(0, json_bytes)
}

fn optional_string(value: &Option<String>) -> usize {
    value.as_ref().map_or(0, String::capacity)
}

fn file_state_bytes(state: &FileState) -> usize {
    match state {
        FileState::Absent => 0,
        FileState::Stored { hash, .. } => hash.capacity(),
        FileState::Omitted { reason, .. } => reason.capacity(),
    }
}

#[cfg(test)]
thread_local! {
    static PART_MEASUREMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn part_bytes(part: &PartProjection) -> usize {
    #[cfg(test)]
    PART_MEASUREMENTS.with(|count| count.set(count.get() + 1));
    match part {
        PartProjection::Text { text, .. } => text.capacity(),
        PartProjection::Reasoning {
            text,
            reason,
            provider_data,
            ..
        } => text.capacity() + optional_string(reason) + optional_json(provider_data),
        PartProjection::Tool {
            name,
            state,
            eviction_notice,
            provider_data,
            ..
        } => {
            let state = match state {
                ToolPartState::Pending { input } | ToolPartState::Running { input } => {
                    json_bytes(input)
                }
                ToolPartState::Completed { input, output, .. } => {
                    json_bytes(input) + json_bytes(output)
                }
                ToolPartState::Error {
                    input,
                    message,
                    value,
                } => json_bytes(input) + message.capacity() + optional_json(value),
            };
            name.0.capacity()
                + state
                + optional_string(eviction_notice)
                + optional_json(provider_data)
        }
    }
}

pub(super) fn message_bytes(message: &MessageProjection) -> usize {
    message.agent.as_ref().map_or(0, |agent| agent.0.capacity())
        + message.model.as_ref().map_or(0, |model| model.0.capacity())
        + message
            .usage
            .as_ref()
            .map_or(0, |usage| usage.model.0.capacity())
        + message
            .error
            .as_ref()
            .map_or(0, |error| error.code.capacity() + error.message.capacity())
        + vec_bytes(&message.parts, part_bytes)
        + vec_storage(&message.step_starts)
        + vec_bytes(&message.files, json_bytes)
        + vec_bytes(&message.agents, json_bytes)
        + vec_bytes(&message.file_changes, |file| {
            file.path.capacity() + file_state_bytes(&file.before)
        })
}

fn revert_storage(revert: &RevertProjection) -> usize {
    vec_storage(&revert.hidden)
        + vec_bytes(&revert.files, |file| {
            file.path.capacity()
                + file_state_bytes(&file.restored)
                + file_state_bytes(&file.saved)
                + optional_string(&file.error)
        })
}

fn todos_bytes(todos: &Option<Vec<TodoItem>>) -> usize {
    todos.as_ref().map_or(0, |items| {
        vec_bytes(items, |item| item.id.capacity() + item.content.capacity())
    })
}

fn jobs_bytes(session: &SessionProjection) -> usize {
    btree_storage::<String, hya_domain::domain::JobProjection>(session.jobs.len())
        + session
            .jobs
            .iter()
            .map(|(key, job)| {
                key.capacity()
                    + job.id.capacity()
                    + job.command.capacity()
                    + job.cwd.capacity()
                    + job.output_path.capacity()
                    + job.notify.as_ref().map_or(0, String::capacity)
            })
            .sum::<usize>()
}

fn binding_bytes(session: &SessionProjection) -> usize {
    session.agent.as_ref().map_or(0, |agent| agent.0.capacity())
        + session.model.as_ref().map_or(0, |model| model.0.capacity())
        + optional_string(&session.workdir)
        + optional_string(&session.initial_context)
        + optional_string(&session.instructions)
        + optional_string(&session.permission_mode)
        + optional_string(&session.title)
}

fn permission_bytes(session: &SessionProjection) -> usize {
    btree_storage::<String, String>(session.pending_groups.len())
        + session
            .pending_groups
            .iter()
            .map(|(key, pattern)| key.capacity() + pattern.capacity())
            .sum::<usize>()
        + btree_storage::<String, PermissionGrant>(session.active_grants.len())
        + session
            .active_grants
            .iter()
            .map(|(key, grant)| {
                key.capacity()
                    + grant.id.capacity()
                    + grant.pattern.capacity()
                    + grant.binding.as_ref().map_or(0, |binding| {
                        json_bytes(&binding.selector) + vec_bytes(&binding.roots, json_bytes)
                    })
            })
            .sum::<usize>()
}

pub(crate) fn projection_bytes(projection: &Projection) -> usize {
    let session = &projection.session;
    size_of_val(projection)
        + 2 * size_of::<usize>()
        + binding_bytes(session)
        + vec_bytes(&session.additional_roots, String::capacity)
        + permission_bytes(session)
        + optional_json(&session.metadata)
        + todos_bytes(&session.todos)
        + jobs_bytes(session)
        + vec_bytes(&session.messages, message_bytes)
        + session.revert.as_ref().map_or(0, |revert| {
            revert_storage(revert) + revert.hidden.iter().map(message_bytes).sum::<usize>()
        })
        + btree_storage::<hya_domain::domain::ModelRef, hya_domain::domain::usage::UsageTotals>(
            session.usage.by_model.len(),
        )
        + btree_storage::<hya_domain::domain::UsagePurpose, hya_domain::domain::usage::UsageTotals>(
            session.usage.by_purpose.len(),
        )
        + session
            .usage
            .by_model
            .keys()
            .map(|model| model.0.capacity())
            .sum::<usize>()
        + btree_storage::<String, hya_domain::domain::ModelRef>(session.agent_model_overrides.len())
        + session
            .agent_model_overrides
            .iter()
            .map(|(agent, model)| agent.capacity() + model.0.capacity())
            .sum::<usize>()
        + btree_storage::<String, hya_domain::domain::event::FileStamp>(session.files.len())
        + session
            .files
            .iter()
            .map(|(path, file)| path.capacity() + file.path.capacity())
            .sum::<usize>()
        + extensions_bytes(projection)
}

pub(super) fn extensions_bytes(projection: &Projection) -> usize {
    btree_storage::<String, Value>(projection.extensions.len())
        + projection
            .extensions
            .iter()
            .map(|(bundle, value)| bundle.capacity() + extension_bytes(value))
            .sum::<usize>()
}

pub(super) fn transcript_message(event: &Event) -> Option<MessageId> {
    match event {
        Event::StepStarted { message, .. }
        | Event::TurnBindingRecorded { message, .. }
        | Event::TextEnd { message, .. }
        | Event::TextDelta { message, .. }
        | Event::TextReplace { message, .. }
        | Event::ReasoningDelta { message, .. }
        | Event::ReasoningReplace { message, .. }
        | Event::ReasoningEnd { message, .. }
        | Event::ToolResult { message, .. }
        | Event::ToolError { message, .. }
        | Event::ToolPartUpdated { message, .. } => Some(*message),
        _ => message_id(event),
    }
}

fn message_id(event: &Event) -> Option<MessageId> {
    match event {
        Event::MessageStarted { message, .. }
        | Event::MessageFinished { message, .. }
        | Event::UserPromptContextRecorded { message, .. }
        | Event::FilesChanged { message, .. }
        | Event::PartDeleted { message, .. }
        | Event::TextStart { message, .. }
        | Event::ReasoningStart { message, .. }
        | Event::ToolInputStart { message, .. }
        | Event::ToolCallRequested { message, .. } => Some(*message),
        Event::UsageRecorded { message, .. } => *message,
        Event::Error { failed_message, .. } => *failed_message,
        _ => None,
    }
}

fn affected_bytes(projection: &Projection, event: &Event, message: Option<MessageId>) -> usize {
    let session = &projection.session;
    let message = message.and_then(|id| session.messages.iter().rev().find(|row| row.id == id));
    vec_storage(&session.messages)
        + message.map_or(0, message_bytes)
        + match event {
            Event::PermissionBatchDecided { .. }
            | Event::PermissionGrantIssued { .. }
            | Event::PermissionGrantRevoked { .. }
            | Event::PermissionGrantBudgetChanged { .. }
            | Event::StepStarted { .. }
            | Event::StepFinished { .. }
            | Event::Error { .. }
            | Event::MessageFinished { .. } => permission_bytes(session),
            _ => 0,
        }
        + match event {
            // The offset vector can grow on an empty retry. No other part
            // of the message changes, so avoid scanning a long transcript.
            Event::StepStarted { message, .. } => session
                .messages
                .iter()
                .rev()
                .find(|m| m.id == *message)
                .map_or(0, |m| vec_storage(&m.step_starts)),
            Event::SessionCreated { .. }
            | Event::InitialContextRecorded { .. }
            | Event::InitialContextInvalidated { .. }
            | Event::SessionInstructionsSet { .. }
            | Event::SessionPermissionModeSet { .. }
            | Event::SessionTitled { .. }
            | Event::AgentSwitched { .. }
            | Event::ModelSwitched { .. } => binding_bytes(session),
            Event::SessionRootsSet { .. } => vec_bytes(&session.additional_roots, String::capacity),
            Event::SessionMetadataSet { .. } | Event::InteractionStarterRecorded { .. } => {
                optional_json(&session.metadata)
            }
            Event::TodosUpdated { .. } => todos_bytes(&session.todos),
            Event::JobStarted { .. } | Event::JobFinished { .. } | Event::JobNotified { .. } => {
                jobs_bytes(session)
            }
            Event::MessageStarted { .. }
            | Event::SessionReverted { .. }
            | Event::SessionUnreverted { .. } => session.revert.as_ref().map_or(0, revert_storage),
            Event::SessionAgentModelOverrideSet { agent, .. } => {
                btree_storage::<String, hya_domain::domain::ModelRef>(
                    session.agent_model_overrides.len(),
                ) + session
                    .agent_model_overrides
                    .get_key_value(agent.as_str())
                    .map_or(0, |(key, model)| key.capacity() + model.0.capacity())
            }
            Event::FilesObserved { files, .. } => {
                let mut paths = std::collections::HashSet::with_capacity(files.len());
                btree_storage::<String, hya_domain::domain::event::FileStamp>(session.files.len())
                    + files
                        .iter()
                        .filter(|file| paths.insert(file.path.as_str()))
                        .filter_map(|file| session.files.get_key_value(&file.path))
                        .map(|(path, file)| path.capacity() + file.path.capacity())
                        .sum::<usize>()
            }
            Event::UsageRecorded { .. } | Event::MessageFinished { .. } => {
                btree_storage::<hya_domain::domain::ModelRef, hya_domain::domain::usage::UsageTotals>(
                    session.usage.by_model.len(),
                ) + btree_storage::<
                    hya_domain::domain::UsagePurpose,
                    hya_domain::domain::usage::UsageTotals,
                >(session.usage.by_purpose.len())
                    + session
                        .usage
                        .by_model
                        .keys()
                        .map(|model| model.0.capacity())
                        .sum::<usize>()
            }
            _ => 0,
        }
}

pub(super) fn bundle_bytes(projection: &Projection, bundle: &str) -> usize {
    btree_storage::<String, Value>(projection.extensions.len())
        + projection
            .extensions
            .get_key_value(bundle)
            .map_or(0, |(key, state)| key.capacity() + extension_bytes(state))
}

pub(crate) fn apply(projection: &mut Projection, bytes: &mut usize, env: &Envelope) {
    if env.seq.0 != 0 && env.seq.0 <= projection.last_seq {
        return;
    }
    if let Event::Extension { bundle, .. } = &env.event {
        let entry = projection.extensions.get(bundle);
        let absent = entry.is_none();
        let old_items = entry.and_then(Value::as_array);
        let old_len = old_items.map_or(usize::from(entry.is_some()), Vec::len);
        let old_storage = old_items.map_or(0, vec_storage);
        let old_map = btree_storage::<String, Value>(projection.extensions.len());
        projection.apply(env);
        let (key, value) = projection
            .extensions
            .get_key_value(bundle)
            .unwrap_or_else(|| unreachable!("raw extension fold inserts its bundle"));
        let items = value
            .as_array()
            .unwrap_or_else(|| unreachable!("raw extension fold appends to an array"));
        *bytes += btree_storage::<String, Value>(projection.extensions.len()) - old_map
            + if absent { key.capacity() } else { 0 }
            + vec_storage(items)
            - old_storage
            + items[old_len..].iter().map(extension_bytes).sum::<usize>();
        return;
    }

    let part_update = match &env.event {
        Event::TextStart { message, part, .. }
        | Event::ReasoningStart { message, part, .. }
        | Event::ToolInputStart { message, part, .. }
        | Event::ToolCallRequested { message, part, .. }
        | Event::TextDelta { message, part, .. }
        | Event::TextReplace { message, part, .. }
        | Event::ReasoningDelta { message, part, .. }
        | Event::ReasoningReplace { message, part, .. }
        | Event::ReasoningEnd { message, part, .. }
        | Event::ToolResult { message, part, .. }
        | Event::ToolError { message, part, .. }
        | Event::ToolPartUpdated { message, part, .. } => Some((*message, *part)),
        _ => None,
    };
    if let Some((message, part)) = part_update {
        let index = projection
            .session
            .messages
            .iter()
            .enumerate()
            .rev()
            .find(|(_, row)| row.id == message)
            .map(|(row, message)| {
                // A start only appends, and duplicate starts do nothing.
                // ToolCallRequested can either update or append a part.
                let parts = &message.parts;
                let index = match &env.event {
                    Event::TextStart { .. }
                    | Event::ReasoningStart { .. }
                    | Event::ToolInputStart { .. } => parts.len(),
                    _ => parts
                        .iter()
                        .rposition(|item| item.id() == part)
                        .unwrap_or(parts.len()),
                };
                (row, index)
            });
        let part_charge = |projection: &Projection| {
            index.map_or(0, |(row, part)| {
                let parts = &projection.session.messages[row].parts;
                vec_storage(parts) + parts.get(part).map_or(0, part_bytes)
            })
        };
        let legacy_todos = matches!(env.event, Event::ToolResult { .. });
        let charge = |projection: &Projection| {
            part_charge(projection)
                + if legacy_todos {
                    todos_bytes(&projection.session.todos)
                } else {
                    0
                }
        };
        let before = charge(projection);
        projection.apply(env);
        *bytes = *bytes - before + charge(projection);
        return;
    }

    let message = message_id(&env.event);
    let old = affected_bytes(projection, &env.event, message);
    // Reverting and unreverting move existing message allocations. Starting
    // a new message commits a pending revert and frees its hidden messages.
    let hidden_freed = if matches!(env.event, Event::MessageStarted { .. })
        && projection.session.revert.is_some()
        && !projection
            .session
            .messages
            .iter()
            .rev()
            .any(|row| Some(row.id) == message)
    {
        projection
            .session
            .revert
            .as_ref()
            .map_or(0, |revert| revert.hidden.iter().map(message_bytes).sum())
    } else {
        0
    };
    projection.apply(env);
    *bytes = *bytes - old - hidden_freed + affected_bytes(projection, &env.event, message);
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use hya_domain::domain::{EventSeq, PartId, Role, SessionId, ToolCallId};

    #[test]
    fn step_boundaries_charge_vector_growth_even_for_empty_attempts() {
        let session = SessionId::new();
        let message = MessageId::new();
        let mut projection = Projection::default();
        projection.apply(&Envelope {
            seq: EventSeq(1),
            ts_millis: 0,
            event: crate::events::started(session, message, Role::Assistant),
        });
        let mut bytes = projection_bytes(&projection);
        for step in 1..=17 {
            apply(
                &mut projection,
                &mut bytes,
                &Envelope {
                    seq: EventSeq(u64::from(step) + 1),
                    ts_millis: 0,
                    event: crate::events::step_started(session, message, step),
                },
            );
            assert_eq!(bytes, projection_bytes(&projection), "step {step}");
        }
    }

    #[test]
    fn single_part_updates_measure_only_the_target_in_a_wide_message() {
        let session = SessionId::new();
        let message = MessageId::new();
        let text = PartId::new();
        let reasoning = PartId::new();
        let tool = PartId::new();
        let call = ToolCallId::new();
        let mut projection = Projection::default();
        projection.apply(&Envelope {
            seq: EventSeq(1),
            ts_millis: 0,
            event: crate::events::started(session, message, Role::Assistant),
        });
        let parts = &mut projection.session.messages[0].parts;
        parts.extend((0..2557).map(|_| PartProjection::Text {
            id: PartId::new(),
            text: "unrelated".repeat(100),
        }));
        parts.extend([
            PartProjection::Text {
                id: text,
                text: String::new(),
            },
            PartProjection::Reasoning {
                id: reasoning,
                text: String::new(),
                reason: None,
                provider_data: None,
            },
            PartProjection::Tool {
                id: tool,
                call,
                name: "read".into(),
                state: ToolPartState::Pending { input: Value::Null },
                eviction_notice: None,
                provider_data: None,
            },
        ]);
        // Force the first insertion to grow the vector, then also exercise
        // duplicate starts and requests with and without an input start.
        parts.shrink_to_fit();
        let added = PartId::new();
        let mut bytes = projection_bytes(&projection);
        for (index, event) in [
            crate::events::tool_input_start(session, message, added, call, "read".into()),
            crate::events::tool_input_start(session, message, added, call, "read".into()),
            Event::ToolCallRequested {
                session,
                message,
                part: added,
                call,
                name: "read".into(),
                input: serde_json::json!({"path": "example"}),
                provider_data: Some(serde_json::json!({"key": "value"})),
            },
            Event::ToolCallRequested {
                session,
                message,
                part: PartId::new(),
                call,
                name: "other".into(),
                input: serde_json::json!({"value": "first"}),
                provider_data: None,
            },
            crate::events::text_start(session, message, PartId::new()),
            crate::events::reasoning_start(session, message, PartId::new(), Some("why".into())),
            crate::events::text_delta(session, message, text, "delta".into()),
            crate::events::reasoning_delta(session, message, reasoning, "thought".into()),
            Event::ToolInputDelta {
                session,
                message,
                part: tool,
                call,
                name: "read".into(),
                delta: "input".into(),
            },
            Event::ToolResult {
                session,
                message,
                part: tool,
                call,
                output: Value::String("output".into()),
                time_ms: 0,
                authorization: None,
            },
            Event::ToolError {
                session,
                message,
                part: tool,
                call,
                message_text: "failed".into(),
                value: None,
                authorization: None,
            },
        ]
        .into_iter()
        .enumerate()
        {
            PART_MEASUREMENTS.set(0);
            apply(
                &mut projection,
                &mut bytes,
                &crate::events::envelope(EventSeq(index as u64 + 2), 0, event),
            );
            assert!(PART_MEASUREMENTS.get() <= 2);
            assert_eq!(bytes, projection_bytes(&projection));
        }
    }

    #[test]
    fn interaction_starters_and_metadata_updates_keep_bytes_exact() {
        let session = SessionId::new();
        let mut projection = Projection::default();
        let mut bytes = projection_bytes(&projection);
        let starter = |bundle: &str| Event::InteractionStarterRecorded {
            session,
            bundle: bundle.into(),
        };
        let metadata = |metadata| Event::SessionMetadataSet { session, metadata };
        for (index, event) in [
            starter("local/bot"),
            metadata(serde_json::json!({"client": "updated"})),
            starter("local/other"),
            metadata(serde_json::json!(["scalar metadata"])),
            metadata(serde_json::json!({})),
        ]
        .into_iter()
        .enumerate()
        {
            apply(
                &mut projection,
                &mut bytes,
                &crate::events::envelope(EventSeq(index as u64 + 1), 0, event),
            );
            assert_eq!(bytes, projection_bytes(&projection), "event {index}");
        }
    }
}
