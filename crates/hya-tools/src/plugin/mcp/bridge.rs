use std::sync::Arc;
use std::time::Duration;

use crate::tool::{Action, Resource, Tool, ToolCtx, ToolError};
use futures::future::BoxFuture;
use hya_native_v3_wire::domain::{ToolName, ToolSchema};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::plugin::mcp::client::McpClient;
use crate::plugin::mcp::protocol::{ToolCallResult, ToolInfo};

const MAX_RESOURCE_BLOB_BYTES: usize = 10 * 1024 * 1024;

pub struct McpTool {
    client: McpClient,
    tool: String,
    /// Unaliased `mcp__{server}__{tool}` identity checked by permission rules.
    permission_name: String,
    schema: ToolSchema,
    timeout: Duration,
}

impl McpTool {
    pub fn try_new(
        server: &str,
        info: ToolInfo,
        client: McpClient,
        timeout: Duration,
    ) -> Option<Arc<dyn Tool>> {
        if info.input_schema.get("type").and_then(Value::as_str) != Some("object") {
            return None;
        }
        let Some(name) = namespaced_tool_name(server, &info.name) else {
            tracing::warn!(
                server,
                tool = %info.name,
                "mcp: skipping tool whose name cannot form a provider-safe tool name; \
                 use only ASCII letters, digits, `_` and `-`, or shorten the server name"
            );
            return None;
        };
        let permission_name = format!("mcp__{server}__{}", info.name);
        let name = ToolName::new(name);
        let schema = ToolSchema {
            name,
            description: info.description,
            input_schema: info.input_schema,
            output_schema: None,
        };
        Some(Arc::new(Self {
            client,
            tool: info.name,
            permission_name,
            schema,
            timeout,
        }))
    }
}

fn valid_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}
#[must_use]
pub fn valid_server_name(name: &str) -> bool {
    valid_token(name) && !name.contains("__")
}
/// Longest tool name every supported model provider accepts.
const MAX_TOOL_NAME_LEN: usize = 64;
const ALIAS_HASH_LEN: usize = 10;

/// Model-facing name of MCP tool `tool` on `server`: `mcp__{server}__{tool}`.
///
/// When that exceeds [`MAX_TOOL_NAME_LEN`], the tool part is shortened to
/// `{head}_{hash}` (using `-` after a trailing `_`). The hash is a SHA-256
/// prefix of the full server/tool identity. The alias keeps the
/// `mcp__{server}__` prefix, is stable across restarts, and differs for
/// long names that share a prefix. Returns `None`
/// for invalid tokens or a server name too long to leave room for an alias.
#[must_use]
pub fn namespaced_tool_name(server: &str, tool: &str) -> Option<String> {
    if !(valid_token(server) && valid_token(tool)) {
        return None;
    }
    let full = format!("mcp__{server}__{tool}");
    if full.len() <= MAX_TOOL_NAME_LEN {
        return Some(full);
    }
    let prefix_len = full.len() - tool.len();
    let head = MAX_TOOL_NAME_LEN.checked_sub(prefix_len + 1 + ALIAS_HASH_LEN)?;
    if head == 0 {
        return None;
    }
    let digest = Sha256::new()
        .chain_update(b"hya:mcp-tool-alias:v1\0")
        .chain_update(server.as_bytes())
        .chain_update(b"\0")
        .chain_update(tool.as_bytes())
        .finalize();
    let hash: String = digest
        .iter()
        .flat_map(|b| [b >> 4, b & 0xf])
        .take(ALIAS_HASH_LEN)
        .map(|n| char::from_digit(u32::from(n), 16).unwrap_or('0'))
        .collect();
    // `tool` is ASCII (checked by `valid_token`), so any byte index is a char boundary.
    let head = &tool[..head];
    // The registry reserves `__` for namespace boundaries.
    let separator = if head.ends_with('_') { '-' } else { '_' };
    Some(format!("{}{head}{separator}{hash}", &full[..prefix_len]))
}

impl Tool for McpTool {
    fn name(&self) -> &str {
        self.schema.name.as_str()
    }
    fn mcp_permission_name(&self) -> &str {
        &self.permission_name
    }
    fn schema(&self) -> ToolSchema {
        self.schema.clone()
    }
    fn execute<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        input: Value,
    ) -> BoxFuture<'a, Result<Value, ToolError>> {
        Box::pin(async move {
            ctx.permission
                .assert(Action::Mcp, Resource::Command(self.permission_name.clone()))
                .await?;
            let val = self
                .client
                .call(
                    "tools/call",
                    json!({ "name": self.tool, "arguments": input }),
                    self.timeout,
                )
                .await
                .map_err(|e| ToolError::Other(e.to_string()))?;
            let res: ToolCallResult =
                serde_json::from_value(val).map_err(|e| ToolError::Other(e.to_string()))?;
            if res.is_error {
                return Err(ToolError::Other(res.content.to_string()));
            }
            Ok(normalize_output(res.content))
        })
    }
}

fn normalize_output(content: Value) -> Value {
    let items = match content {
        Value::Array(v) => v,
        o => vec![o],
    };
    let (mut text, mut attachments) = (Vec::new(), Vec::new());
    let attach = |mime: &str, data: &str, f: Option<&str>| {
        let mut a =
            json!({ "type": "file", "mime": mime, "url": format!("data:{mime};base64,{data}") });
        if let Some(f) = f {
            a["filename"] = json!(f);
        }
        a
    };
    let fmt_sz = |v: usize| {
        if v < 1024 {
            format!("{v} B")
        } else if v < 1024 * 1024 {
            format!("{} KB", v.div_ceil(1024))
        } else {
            format!("{} MB", v.div_ceil(1024 * 1024))
        }
    };
    for item in &items {
        match item.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(s) = item.get("text").and_then(Value::as_str) {
                    text.push(s.to_owned());
                }
            }
            Some("image") => {
                if let (Some(m), Some(d)) = (
                    item.get("mimeType").and_then(Value::as_str),
                    item.get("data").and_then(Value::as_str),
                ) {
                    attachments.push(attach(m, d, None));
                }
            }
            Some("resource") => {
                let res = item.get("resource").unwrap_or(item);
                let uri = res.get("uri").and_then(Value::as_str).unwrap_or("resource");
                let mime = res
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("application/octet-stream");
                if let Some(s) = res.get("text").and_then(Value::as_str) {
                    text.push(s.to_owned());
                } else if let Some(blob) = res.get("blob").and_then(Value::as_str) {
                    let trimmed = blob.chars().filter(|c| !c.is_whitespace()).count();
                    let pad = if blob.ends_with("==") {
                        2
                    } else {
                        usize::from(blob.ends_with('='))
                    };
                    let sz = (trimmed.saturating_mul(3) / 4).saturating_sub(pad);
                    if !matches!(
                        mime,
                        "application/pdf" | "image/gif" | "image/jpeg" | "image/png" | "image/webp"
                    ) {
                        text.push(format!("[Binary MCP resource omitted: {uri} ({mime}, {}) is not a supported attachment type]", fmt_sz(sz)));
                    } else if sz > MAX_RESOURCE_BLOB_BYTES {
                        text.push(format!(
                            "[Binary MCP resource omitted: {uri} ({mime}, {}) exceeds {}]",
                            fmt_sz(sz),
                            fmt_sz(MAX_RESOURCE_BLOB_BYTES)
                        ));
                    } else {
                        text.push(format!("[Binary MCP resource attached: {uri} ({mime})]"));
                        attachments.push(attach(mime, blob, Some(uri)));
                    }
                } else {
                    text.push(format!(
                        "[MCP resource content without text or blob: {uri}]"
                    ));
                }
            }
            _ => text.push(item.to_string()),
        }
    }
    let mut out =
        json!({ "title": "", "metadata": {}, "output": text.join("\n\n"), "content": items });
    if !attachments.is_empty() {
        out["attachments"] = Value::Array(attachments);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::tool::{
        Mode, PermissionPlane, PermissionPolicy, PermissionRuleSpec, format_rule_for_grant,
    };
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, duplex};
    use tokio_util::sync::CancellationToken;

    fn ctx_with(action: Action, mode: Mode) -> ToolCtx {
        let rule = vec![format_rule_for_grant(action, "*")];
        let spec = match mode {
            Mode::Allow => PermissionRuleSpec {
                allow: rule,
                ..Default::default()
            },
            _ => PermissionRuleSpec {
                deny: rule,
                ..Default::default()
            },
        };
        let (permission, _rx) = PermissionPlane::new(PermissionPolicy::compile(spec).unwrap());
        ToolCtx::new(std::env::temp_dir(), permission, CancellationToken::new())
    }

    async fn bridge_translates_success_and_denied_permission() {
        let (client_io, server_io) = duplex(4096);
        let (client_read, client_write) = tokio::io::split(client_io);
        let (server_read, mut server_write) = tokio::io::split(server_io);
        let client = McpClient::new(client_read, client_write);
        let tool = McpTool::try_new(
            "echo",
            ToolInfo {
                annotations: None,
                name: "ping".to_string(),
                description: "Ping".to_string(),
                input_schema: json!({ "type": "object" }),
            },
            client,
            Duration::from_secs(1),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let mut lines = BufReader::new(server_read).lines();
            let req = lines.next_line().await.unwrap().unwrap();
            let id = serde_json::from_str::<serde_json::Value>(&req).unwrap()["id"].clone();
            let response = json!({
                "jsonrpc":"2.0",
                "id":id,
                "result":{
                    "content":[
                        {"type":"text","text":"pong"},
                        {"type":"image","mimeType":"image/png","data":"aGVsbG8="}
                    ],
                    "isError":false
                }
            });
            server_write
                .write_all(format!("{response}\n").as_bytes())
                .await
                .unwrap();
        });
        let ok_ctx = ctx_with(Action::Mcp, Mode::Allow);
        let out = tool.execute(&ok_ctx, json!({})).await.unwrap();
        assert_eq!(out["title"], "");
        assert_eq!(out["output"], "pong");
        assert_eq!(out["metadata"], json!({}));
        assert_eq!(
            out["content"],
            json!([
                {"type":"text","text":"pong"},
                {"type":"image","mimeType":"image/png","data":"aGVsbG8="}
            ])
        );
        assert_eq!(
            out["attachments"],
            json!([{
                "type": "file",
                "mime": "image/png",
                "url": "data:image/png;base64,aGVsbG8="
            }])
        );
        server.await.unwrap();

        let denied_ctx = ctx_with(Action::Mcp, Mode::Deny);
        assert!(tool.execute(&denied_ctx, json!({})).await.is_err());
    }

    async fn rejects_non_object_input_schema() {
        let (client_io, _server_io) = duplex(4096);
        let (client_read, client_write) = tokio::io::split(client_io);
        let client = McpClient::new(client_read, client_write);
        assert!(
            McpTool::try_new(
                "echo",
                ToolInfo {
                    annotations: None,
                    name: "bad".to_string(),
                    description: String::new(),
                    input_schema: json!({ "type": "string" }),
                },
                client,
                Duration::from_secs(1),
            )
            .is_none()
        );
    }

    #[test]
    fn namespaced_tool_name_aliases_names_over_provider_limit() {
        let name = |n: usize| namespaced_tool_name("demo", &"x".repeat(n)).unwrap();
        // `mcp__demo__` is 11 bytes: 53 fits exactly, 54 and up are aliased.
        assert_eq!(name(53), format!("mcp__demo__{}", "x".repeat(53)));
        for n in [54, 55, 200] {
            let alias = name(n);
            assert_eq!(alias.len(), MAX_TOOL_NAME_LEN, "{alias}");
            assert!(alias.starts_with("mcp__demo__xxx"), "{alias}");
            assert_eq!(alias, name(n), "alias must be stable");
        }
        assert_ne!(name(54), name(55));
        let boundary = format!("{}_list_entries", "x".repeat(41));
        let alias = namespaced_tool_name("demo", &boundary).unwrap();
        assert_eq!(alias.len(), MAX_TOOL_NAME_LEN);
        assert_eq!(alias.split("__").count(), 3, "{alias}");
        // Long names sharing their whole visible head still get distinct aliases.
        let shared = "y".repeat(80);
        let a = namespaced_tool_name("demo", &format!("{shared}_alpha")).unwrap();
        let b = namespaced_tool_name("demo", &format!("{shared}_beta")).unwrap();
        assert_ne!(a, b);
        assert_eq!(a[..a.len() - 10], b[..b.len() - 10]);
        // Aliases stay within the model-name charset.
        assert!(a.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'));
        // A server name leaving no room for an alias, or an invalid token, is rejected.
        assert!(namespaced_tool_name(&"s".repeat(46), &"t".repeat(20)).is_none());
        assert!(namespaced_tool_name(&"s".repeat(45), &"t".repeat(20)).is_some());
        assert!(namespaced_tool_name("demo", "bad.name").is_none());
    }

    #[tokio::test]
    async fn bridge_schema_filter_translation_and_permission() {
        rejects_non_object_input_schema().await;
        bridge_translates_success_and_denied_permission().await;
    }
}
