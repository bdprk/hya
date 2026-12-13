use crate::tool::ToolError;
use serde_json::{Value, json};

pub(super) fn misplaced_argument(input: &Value, schema: &Value) -> Option<String> {
    let fields = schema.get("properties")?.as_object()?;
    for key in schema
        .get("required")?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
    {
        if input.get(key).is_some() {
            continue;
        }
        for (name, field) in fields {
            if field["type"] == "array"
                && input
                    .get(name)
                    .and_then(Value::as_array)
                    .is_some_and(|items| items.iter().any(|item| item.get(key).is_some()))
            {
                return Some(format!(
                    " Found {key:?} inside {name:?}. The schema requires {key:?} at the top level alongside {name:?}."
                ));
            }
        }
    }
    None
}

pub(super) fn tool_error_value(e: &ToolError) -> Value {
    let kind = match e {
        ToolError::Coded { code, message } => return tool_error_message_value(code, message),
        ToolError::Input(_) => "input",
        ToolError::Permission(_) => "permission",
        ToolError::Io(_) => "io",
        ToolError::Json(_) => "json",
        ToolError::Cancelled => "cancelled",
        ToolError::Overloaded(_) => "overloaded",
        ToolError::UnknownAgentId { .. } => "unknown_agent_id",
        ToolError::AgentSpawnNotAllowed { .. } => "agent_spawn_not_allowed",
        ToolError::UnsupportedInlineAgentField { .. } => "unsupported_inline_agent_field",
        ToolError::Other(_) => "unknown",
    };
    tool_error_message_value(kind, &e.to_string())
}

pub(super) fn tool_error_message_value(kind: &str, message: &str) -> Value {
    json!({ "error": { "type": kind, "message": message } })
}

#[test]
fn misplaced_argument_uses_declared_locations_without_echoing_values() {
    let schema = json!({
        "required": ["queue", "jobs"],
        "properties": {"queue": {"type": "string"}, "jobs": {"type": "array"}}
    });
    let mut input = json!({"jobs": [{}, {"queue": "private-value"}]});
    assert_eq!(
        misplaced_argument(&input, &schema).as_deref(),
        Some(
            r#" Found "queue" inside "jobs". The schema requires "queue" at the top level alongside "jobs"."#
        )
    );
    input["queue"] = json!("present");
    assert_eq!(misplaced_argument(&input, &schema), None);
    assert_eq!(misplaced_argument(&json!({"jobs": [{}]}), &schema), None);
    assert_eq!(
        misplaced_argument(&json!({"extra": [{"queue": 1}]}), &schema),
        None
    );
}
