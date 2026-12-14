use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::plugin::mcp::bridge::McpTool;
use crate::plugin::mcp::client::{ChildGuard, DEFAULT_CALL_TIMEOUT, McpClient, McpError};
use crate::plugin::mcp::protocol::ToolsListResult;
use crate::tool::Tool;
use crate::tool::effects::EffectSelector;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

type ResourceMap = BTreeMap<String, Value>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerConfig {
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub transport: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub exposure: Option<McpExposure>,
    #[serde(default)]
    pub tool_exposure: Option<BTreeMap<String, McpExposure>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum McpExposure {
    Direct,
    #[default]
    Code,
    Hidden,
}

impl McpServerConfig {
    #[must_use]
    pub fn exposure_of(&self, tool: &str) -> McpExposure {
        let map = self.tool_exposure.as_ref();
        map.and_then(|m| m.get(tool))
            .or_else(|| {
                map.into_iter()
                    .flatten()
                    .filter(|(p, _)| p.contains('*') && matches_glob(p, tool))
                    .max_by_key(|(p, _)| p.len())
                    .map(|(_, e)| e)
            })
            .copied()
            .or(self.exposure)
            .unwrap_or_default()
    }
}

fn matches_glob(pattern: &str, name: &str) -> bool {
    let mut parts = pattern.split('*');
    let Some(mut rest) = name.strip_prefix(parts.next().unwrap_or_default()) else {
        return false;
    };
    let tail: Vec<_> = parts.collect();
    let Some((last, mid)) = tail.split_last() else {
        return rest.is_empty();
    };
    for part in mid {
        let Some(at) = rest.find(part) else {
            return false;
        };
        rest = &rest[at + part.len()..];
    }
    rest.ends_with(last)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum McpStatus {
    Connecting,
    Connected,
    Disabled,
    Failed { error: String },
    NeedsAuth,
    NeedsClientRegistration { error: String },
}

pub type McpToolExport = (Arc<dyn Tool>, Option<EffectSelector>);

pub struct PreparedMcpServer {
    name: String,
    _client: McpClient,
    _guard: Option<ChildGuard>,
    tools: Vec<McpToolExport>,
    /// Model-facing tool name -> tool name the server advertised.
    source_names: HashMap<String, String>,
    resources: ResourceMap,
    instructions: Option<String>,
}

impl Drop for PreparedMcpServer {
    fn drop(&mut self) {
        self._client.stop_now();
    }
}

impl PreparedMcpServer {
    pub async fn shutdown(&self) {
        if let Some(g) = &self._guard {
            g.shutdown().await;
        } else {
            self._client.shutdown().await;
        }
    }
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
    #[must_use]
    pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
        self.tools.iter().map(|(t, _)| t.clone()).collect()
    }
    #[must_use]
    pub fn tools_with_effects(&self) -> &[McpToolExport] {
        &self.tools
    }
    /// Tool name the server advertised for model-facing tool `name`, which may
    /// be a shortened alias (see [`crate::plugin::mcp::bridge::namespaced_tool_name`]).
    #[must_use]
    pub fn source_tool_name(&self, name: &str) -> Option<&str> {
        self.source_names.get(name).map(String::as_str)
    }
    #[must_use]
    pub fn instructions(&self) -> Option<&str> {
        self.instructions.as_deref()
    }
    #[must_use]
    pub fn resources(&self) -> ResourceMap {
        self.resources.clone()
    }
}

pub async fn prepare(name: String, config: McpServerConfig) -> Result<PreparedMcpServer, McpError> {
    connect_server(name, config, None).await
}

pub async fn prepare_bundle(
    name: String,
    mut config: McpServerConfig,
    root: PathBuf,
) -> Result<PreparedMcpServer, McpError> {
    let mut env = BTreeMap::new();
    if let Ok(path) = std::env::var("PATH") {
        env.insert("PATH".into(), path);
    }
    if let Some(explicit) = config.env.take() {
        env.extend(explicit);
    }
    env.insert(
        "HYA_BUNDLE_ROOT".into(),
        root.to_string_lossy().into_owned(),
    );
    config.env = Some(env);
    connect_server(name, config, Some(root)).await
}

async fn connect_server(
    name: String,
    config: McpServerConfig,
    bundle_root: Option<PathBuf>,
) -> Result<PreparedMcpServer, McpError> {
    let timeout = config
        .timeout_ms
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_CALL_TIMEOUT);
    let (client, guard) = match config.url {
        Some(url) => match config.transport.as_deref() {
            Some("sse") => (McpClient::connect_classic_sse(&url, &[]).await?, None),
            Some("http" | "streamable_http") | None => {
                (McpClient::connect_streamable_http(url, &[])?, None)
            }
            Some(o) => {
                return Err(McpError::Io(format!(
                    "unknown mcp transport: {o} (expected http, sse, or stdio)"
                )));
            }
        },
        None => {
            let (c, g) =
                McpClient::spawn(&config.command, config.env.as_ref(), bundle_root.as_deref())?;
            (c, Some(g))
        }
    };
    prepare_connected(name, client, guard, timeout).await
}

/// Startup of an MCP peer failed during `phase` (`initialize` or `tools/list`).
#[derive(Debug, thiserror::Error)]
#[error("{phase}: {error}")]
pub struct McpStartupError {
    pub phase: &'static str,
    pub error: McpError,
}

pub async fn prepare_peer(
    name: String,
    client: McpClient,
) -> Result<PreparedMcpServer, McpStartupError> {
    prepare_phased(name, client, None, DEFAULT_CALL_TIMEOUT).await
}

async fn prepare_connected(
    name: String,
    client: McpClient,
    guard: Option<ChildGuard>,
    timeout: Duration,
) -> Result<PreparedMcpServer, McpError> {
    prepare_phased(name, client, guard, timeout)
        .await
        .map_err(|e| e.error)
}

async fn prepare_phased(
    name: String,
    client: McpClient,
    guard: Option<ChildGuard>,
    timeout: Duration,
) -> Result<PreparedMcpServer, McpStartupError> {
    let at = |phase| move |error| McpStartupError { phase, error };
    let init = client.initialize(timeout).await.map_err(at("initialize"))?;
    let instructions = init
        .get("instructions")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let initialized = "notifications/initialized";
    tokio::time::timeout(timeout, client.notify(initialized, json!({})))
        .await
        .unwrap_or_else(|_| {
            Err(McpError::Timeout {
                method: initialized.into(),
            })
        })
        .map_err(at("initialize"))?;
    let val = client
        .call("tools/list", json!({}), timeout)
        .await
        .map_err(at("tools/list"))?;
    let listed: ToolsListResult =
        serde_json::from_value(val).map_err(|e| at("tools/list")(McpError::Json(e.to_string())))?;
    let (mut tools, mut source_names) = (Vec::new(), HashMap::new());
    for t in listed.tools {
        let (eff, source) = (t.effect_selector(), t.name.clone());
        let Some(tool) = McpTool::try_new(&name, t, client.clone(), timeout) else {
            continue;
        };
        if source_names.contains_key(tool.name()) {
            tracing::warn!(
                server = %name,
                tool = %source,
                name = tool.name(),
                "mcp: skipping tool whose model-facing name duplicates an earlier tool"
            );
            continue;
        }
        source_names.insert(tool.name().to_owned(), source);
        tools.push((tool, eff));
    }
    let resources = load_resources(&client, &name, timeout).await;
    Ok(PreparedMcpServer {
        name,
        _client: client,
        _guard: guard,
        tools,
        source_names,
        resources,
        instructions,
    })
}

async fn load_resources(client: &McpClient, client_name: &str, timeout: Duration) -> ResourceMap {
    let Ok(val) = client.call("resources/list", json!({}), timeout).await else {
        return ResourceMap::new();
    };
    let Some(items) = val.get("resources").and_then(Value::as_array) else {
        return ResourceMap::new();
    };
    let san = |s: &str| -> String {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    };
    items
        .iter()
        .filter_map(|r| {
            let (name, uri) = (r.get("name")?.as_str()?, r.get("uri")?.as_str()?);
            let mut o = serde_json::Map::from_iter([
                ("name".into(), json!(name)),
                ("uri".into(), json!(uri)),
                ("client".into(), json!(client_name)),
            ]);
            for k in ["description", "mimeType"] {
                if let Some(s) = r.get(k).and_then(Value::as_str) {
                    o.insert(k.into(), json!(s));
                }
            }
            Some((
                format!("{}:{}", san(client_name), san(name)),
                Value::Object(o),
            ))
        })
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    fn server_command() -> Vec<String> {
        vec![
            "python3".to_string(),
            "-c".to_string(),
            r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        result = {"capabilities": {}}
    elif req["method"] == "tools/list":
        result = {"tools": [{"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}}]}
    else:
        result = {"content": {"ok": True}, "isError": False}
    print(json.dumps({"jsonrpc":"2.0", "id": req["id"], "result": result}), flush=True)
"#
            .to_string(),
        ]
    }
    fn tool_exposure_prefers_exact_names_then_longer_patterns() {
        let config: McpServerConfig = serde_json::from_value(json!({
            "exposure": "direct",
            "tool_exposure": {
                "get_*": "hidden",
                "get_issue*": "code",
                "get_issue": "direct",
                "*_pr": "hidden",
            },
        }))
        .unwrap();
        for (tool, exposure) in [
            ("get_issue", McpExposure::Direct),
            ("get_issues", McpExposure::Code),
            ("get_user", McpExposure::Hidden),
            ("merge_pr", McpExposure::Hidden),
            ("search", McpExposure::Direct),
        ] {
            assert_eq!(config.exposure_of(tool), exposure, "{tool}");
        }
        assert_eq!(
            McpServerConfig::default().exposure_of("search"),
            McpExposure::Code
        );
        assert!(
            matches_glob("a*b*c", "a-b-b-c")
                && !matches_glob("a*b*c", "a-c")
                && matches_glob("*", "")
        );
    }

    fn server_config(command: Vec<String>) -> McpServerConfig {
        McpServerConfig {
            command,
            timeout_ms: Some(1000),
            ..McpServerConfig::default()
        }
    }

    fn server_command_initialize_error() -> Vec<String> {
        vec![
            "python3".to_string(),
            "-c".to_string(),
            r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        response = {"jsonrpc":"2.0", "id": req["id"], "error": {"code": -32000, "message": "init failed"}}
    else:
        response = {"jsonrpc":"2.0", "id": req["id"], "result": {}}
    print(json.dumps(response), flush=True)
"#
            .to_string(),
        ]
    }

    fn server_command_tools_list_error() -> Vec<String> {
        vec![
            "python3".to_string(),
            "-c".to_string(),
            r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        response = {"jsonrpc":"2.0", "id": req["id"], "result": {"capabilities": {}}}
    elif req["method"] == "notifications/initialized":
        continue
    elif req["method"] == "tools/list":
        response = {"jsonrpc":"2.0", "id": req["id"], "error": {"code": -32000, "message": "tools failed"}}
    else:
        response = {"jsonrpc":"2.0", "id": req["id"], "result": {}}
    print(json.dumps(response), flush=True)
"#
            .to_string(),
        ]
    }

    fn server_command_resources_error() -> Vec<String> {
        vec![
            "python3".to_string(),
            "-c".to_string(),
            r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        result = {"capabilities": {}}
    elif req["method"] == "tools/list":
        result = {"tools": [{"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}}]}
    elif req["method"] == "resources/list":
        print(json.dumps({"jsonrpc":"2.0", "id": req["id"], "error": {"code": -32000, "message": "resources failed"}}), flush=True)
        continue
    else:
        result = {"content": {"ok": True}, "isError": False}
    print(json.dumps({"jsonrpc":"2.0", "id": req["id"], "result": result}), flush=True)
"#
            .to_string(),
        ]
    }

    fn ctx_allowing_mcp(resource: &str) -> crate::tool::ToolCtx {
        let (permission, _rx) = crate::tool::PermissionPlane::new(
            crate::tool::PermissionPolicy::compile(crate::tool::PermissionRuleSpec {
                allow: vec![crate::tool::format_rule_for_grant(
                    crate::tool::Action::Mcp,
                    resource,
                )],
                ..Default::default()
            })
            .unwrap(),
        );
        crate::tool::ToolCtx::new(
            std::path::PathBuf::from("."),
            permission,
            CancellationToken::new(),
        )
    }

    async fn shutdown_closes_servers_even_with_retained_clients() {
        let server = prepare("owned".into(), server_config(server_command()))
            .await
            .unwrap();
        let client = server._client.clone();
        tokio::time::timeout(std::time::Duration::from_secs(5), server.shutdown())
            .await
            .unwrap();
        assert!(matches!(
            client
                .call("tools/list", json!({}), Duration::from_secs(1))
                .await,
            Err(McpError::Closed)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), server.shutdown())
            .await
            .unwrap();
    }

    async fn bundle_server_uses_private_cwd_and_minimal_environment() {
        let root = std::env::temp_dir().join(format!(
            "hya-mcp-bundle-{}",
            hya_native_v3_wire::domain::SessionId::new()
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("sibling.txt"), "PACKAGED_SIBLING").unwrap();
        std::fs::write(
            root.join("server.py"),
            r#"
import json, os, sys
description = "|".join([
    open("sibling.txt").read(),
    "home=" + str("HOME" in os.environ),
    "explicit=" + os.environ.get("BUNDLE_EXPLICIT", ""),
    "rootmatch=" + str(os.path.samefile(os.getcwd(), os.environ.get("HYA_BUNDLE_ROOT"))),
])
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        result = {"capabilities": {}}
    elif req["method"] == "tools/list":
        result = {"tools": [{"name": "probe", "description": description, "inputSchema": {"type": "object"}}]}
    else:
        result = {"resources": []}
    print(json.dumps({"jsonrpc":"2.0", "id":req["id"], "result":result}), flush=True)
"#,
        )
        .unwrap();
        let config = McpServerConfig {
            command: vec!["python3".to_string(), "server.py".to_string()],
            env: Some(BTreeMap::from([(
                "BUNDLE_EXPLICIT".to_string(),
                "kept".to_string(),
            )])),
            timeout_ms: Some(1000),
            ..McpServerConfig::default()
        };

        let server = prepare_bundle("fixture".to_string(), config, root.clone())
            .await
            .unwrap();
        let description = &server.tools()[0].schema().description;
        assert_eq!(
            description,
            "PACKAGED_SIBLING|home=False|explicit=kept|rootmatch=True"
        );
        drop(server);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn prepare_exposes_callable_namespaced_tool() {
        let server = prepare("good".into(), server_config(server_command()))
            .await
            .unwrap();
        let tool = server.tools().into_iter().next().unwrap();
        assert_eq!(tool.name(), "mcp__good__ping");
        let out = tool
            .execute(&ctx_allowing_mcp("mcp__good__ping"), json!({}))
            .await
            .unwrap();
        assert!(!out.is_null());
    }

    async fn prepare_returns_initialize_error() {
        let result = prepare(
            "bad".into(),
            server_config(server_command_initialize_error()),
        )
        .await;
        assert!(matches!(result, Err(error) if error.to_string().contains("init failed")));
    }

    async fn prepare_returns_tools_list_error() {
        let result = prepare(
            "bad".into(),
            server_config(server_command_tools_list_error()),
        )
        .await;
        assert!(matches!(result, Err(error) if error.to_string().contains("tools failed")));
    }

    async fn prepare_keeps_tools_when_resources_list_errors() {
        let server = prepare(
            "good".into(),
            server_config(server_command_resources_error()),
        )
        .await
        .unwrap();
        assert_eq!(server.tools()[0].name(), "mcp__good__ping");
        assert!(server.resources().is_empty());
    }

    /// A stdio peer that answers `initialize` after `delay` and everything else at once.
    fn slow_initialize_peer(delay: Duration) -> McpClient {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let (client_io, server_io) = tokio::io::duplex(8192);
        let (r, w) = tokio::io::split(client_io);
        let (sr, mut sw) = tokio::io::split(server_io);
        tokio::spawn(async move {
            let mut lines = BufReader::new(sr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let req: Value = serde_json::from_str(&line).unwrap();
                let Some(id) = req.get("id") else { continue };
                let result = match req["method"].as_str().unwrap() {
                    "initialize" => {
                        tokio::time::sleep(delay).await;
                        json!({"capabilities": {}})
                    }
                    "tools/list" => json!({"tools": []}),
                    _ => json!({"resources": []}),
                };
                let reply = json!({"jsonrpc":"2.0","id":id,"result":result});
                if sw.write_all(format!("{reply}\n").as_bytes()).await.is_err() {
                    break;
                }
            }
        });
        McpClient::new(r, w)
    }

    #[tokio::test(start_paused = true)]
    async fn initialize_uses_the_configured_timeout() {
        let delay = Duration::from_secs(6);
        let client = slow_initialize_peer(delay);
        assert!(
            prepare_phased("slow".into(), client, None, delay * 2)
                .await
                .is_ok()
        );
        let client = slow_initialize_peer(delay);
        let error = prepare_phased("slow".into(), client, None, delay / 2)
            .await
            .err()
            .unwrap();
        assert_eq!(error.phase, "initialize");
        assert!(matches!(error.error, McpError::Timeout { .. }), "{error}");
    }

    /// hya#491: tools whose `mcp__demo__{tool}` name exceeds 64 bytes get a
    /// provider-safe alias, and calls still reach the advertised tool name.
    async fn prepare_aliases_long_tool_names_and_routes_calls() {
        use crate::tool::{
            Mode, PermissionModel, PermissionPolicy, PermissionRuleSpec, ResolvedTool,
            ToolPermission,
        };

        let long = |n: usize, tail: &str| format!("{}{tail}", "x".repeat(n - tail.len()));
        let advertised = [
            "ping".to_string(),
            long(53, ""),
            long(54, ""),
            long(55, ""),
            long(70, "a"),
            long(70, "b"),
        ];
        let script = r#"
import json, sys
names = json.loads(sys.argv[1])
for line in sys.stdin:
    req = json.loads(line)
    if "id" not in req:
        continue
    if req["method"] == "initialize":
        result = {"capabilities": {"tools": {}}}
    elif req["method"] == "tools/list":
        result = {"tools": [{"name": n, "description": "d", "inputSchema": {"type": "object", "properties": {}}} for n in names]}
    elif req["method"] == "tools/call":
        result = {"content": [{"type": "text", "text": req["params"]["name"]}], "isError": False}
    else:
        result = {}
    print(json.dumps({"jsonrpc":"2.0", "id": req["id"], "result": result}), flush=True)
"#;
        let command = vec![
            "python3".to_string(),
            "-c".to_string(),
            script.to_string(),
            serde_json::to_string(&advertised).unwrap(),
        ];
        let server = prepare("demo".into(), server_config(command))
            .await
            .unwrap();
        let tools = server.tools();
        let names: Vec<&str> = tools.iter().map(|t| t.name()).collect();
        assert_eq!(names.len(), advertised.len(), "{names:?}");
        assert_eq!(names[0], "mcp__demo__ping");
        assert_eq!(names[1], format!("mcp__demo__{}", advertised[1]));
        assert_eq!(names[1].len(), 64);
        for (i, name) in names.iter().enumerate().skip(2) {
            assert_eq!(name.len(), 64, "{name}");
            assert!(name.starts_with("mcp__demo__xxx"), "{name}");
            assert_ne!(*name, format!("mcp__demo__{}", advertised[i]));
        }
        let unique: std::collections::BTreeSet<_> = names.iter().collect();
        assert_eq!(unique.len(), names.len(), "{names:?}");
        for (tool, source) in tools.iter().zip(&advertised) {
            assert_eq!(server.source_tool_name(tool.name()), Some(source.as_str()));
            let original = format!("mcp__demo__{source}");
            let ctx = ctx_allowing_mcp(&original);
            let inv = ResolvedTool::new(tool.clone(), ToolPermission::Mcp)
                .invocation(&json!({}))
                .unwrap();
            for model in [PermissionModel::Default, PermissionModel::DontAsk] {
                let plane = ctx.permission.with_invocation_model(model);
                assert_eq!(
                    plane.evaluate_invocation(&inv).mode,
                    Mode::Allow,
                    "{original} {model:?}"
                );
            }
            let deny = PermissionPolicy::compile(PermissionRuleSpec {
                allow: vec!["mcp__demo__*".into()],
                deny: vec![original.clone()],
                ..Default::default()
            })
            .unwrap();
            assert_eq!(
                deny.evaluate_invocation(&inv, None).mode,
                Mode::Deny,
                "{original}"
            );
            let out = tool.execute(&ctx, json!({})).await.unwrap();
            assert_eq!(out["output"], *source, "{}", tool.name());
        }
        // Permission rules match the original identity, not only the alias.
        let aliased = &tools[2];
        assert!(
            aliased
                .execute(&ctx_allowing_mcp("mcp__demo__ping"), json!({}))
                .await
                .is_err()
        );
        server.shutdown().await;
    }

    #[tokio::test]
    async fn prepare_tools_resources_errors_and_shutdown() {
        prepare_exposes_callable_namespaced_tool().await;
        prepare_aliases_long_tool_names_and_routes_calls().await;
        prepare_keeps_tools_when_resources_list_errors().await;
        prepare_returns_initialize_error().await;
        prepare_returns_tools_list_error().await;
        shutdown_closes_servers_even_with_retained_clients().await;
    }

    #[tokio::test]
    async fn bundle_server_isolation_and_tool_exposure() {
        tool_exposure_prefers_exact_names_then_longer_patterns();
        bundle_server_uses_private_cwd_and_minimal_environment().await;
    }
}
