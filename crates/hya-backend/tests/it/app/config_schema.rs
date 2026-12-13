//! Published config schemas: the hand-maintained `public/schema/v3/*.json`
//! accept the documented samples and reject known-invalid files.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;

use hya_backend::app::config::schema::published_schema;
use serde_json::Value;

const KINDS: [&str; 5] = ["config", "models", "profile", "tui", "permissions"];

fn schema(kind: &str) -> Value {
    serde_json::from_str(published_schema(kind).unwrap()).unwrap()
}

fn toml_value(source: &str) -> anyhow::Result<Value> {
    Ok(serde_json::to_value(toml::from_str::<toml::Table>(
        source,
    )?)?)
}

// Covers the structural vocabulary used by the fixtures below.
fn accepts(root: &Value, schema: &Value, value: &Value) -> bool {
    if let Some(allowed) = schema.as_bool() {
        return allowed;
    }
    if let Some(reference) = schema["$ref"].as_str() {
        let target = reference
            .strip_prefix('#')
            .and_then(|ptr| root.pointer(ptr));
        if !target.is_some_and(|target| accepts(root, target, value)) {
            return false;
        }
    }
    if let Some(constant) = schema.get("const")
        && value != constant
    {
        return false;
    }
    if schema["enum"]
        .as_array()
        .is_some_and(|choices| !choices.contains(value))
    {
        return false;
    }
    let matches_type = |kind: &str| match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "null" => value.is_null(),
        _ => panic!("unsupported type {kind}"),
    };
    if let Some(kind) = schema["type"].as_str()
        && !matches_type(kind)
    {
        return false;
    }
    if let Some(kinds) = schema["type"].as_array()
        && !kinds.iter().filter_map(Value::as_str).any(matches_type)
    {
        return false;
    }
    for keyword in ["anyOf", "oneOf"] {
        if let Some(branches) = schema[keyword].as_array() {
            let matches = branches
                .iter()
                .filter(|branch| accepts(root, branch, value))
                .count();
            if matches == 0 || (keyword == "oneOf" && matches != 1) {
                return false;
            }
        }
    }
    if let Some(properties) = value.as_object() {
        if let Some(required) = schema["required"].as_array()
            && required
                .iter()
                .filter_map(Value::as_str)
                .any(|key| !properties.contains_key(key))
        {
            return false;
        }
        for (key, value) in properties {
            if let Some(child) = schema["properties"]
                .get(key)
                .or_else(|| schema.get("additionalProperties"))
                && !accepts(root, child, value)
            {
                return false;
            }
        }
    }
    if let Some(items) = value.as_array() {
        let len = items.len() as u64;
        if schema["minItems"].as_u64().is_some_and(|min| len < min)
            || schema["maxItems"].as_u64().is_some_and(|max| len > max)
        {
            return false;
        }
        if let Some(prefix) = schema["prefixItems"].as_array()
            && !items
                .iter()
                .zip(prefix)
                .all(|(item, prefix)| accepts(root, prefix, item))
        {
            return false;
        }
        if let Some(item_schema) = schema.get("items")
            && !items.iter().all(|item| accepts(root, item_schema, item))
        {
            return false;
        }
    }
    if let Some(number) = value.as_f64()
        && (schema["minimum"].as_f64().is_some_and(|min| number < min)
            || schema["maximum"].as_f64().is_some_and(|max| number > max))
    {
        return false;
    }
    true
}

#[test]
fn schemas_accept_valid_and_reject_invalid_fixtures() -> anyhow::Result<()> {
    let cases = [
        (
            "config",
            "schema_version = 3\ndefault_model = 'hya/offline'\n[bundles.builtin]\nprofile = 'full'",
            r#"
schema_version = 3
default_model = "@fast"
permissions_file = "permissions.toml"
permission_preset = "review"
projection_cache_budget_bytes = 2147483648
[roles]
fast = ["anthropic/claude-sonnet", "openai/gpt-5"]
[agents.main]
model = "@fast"
[mcp.memory]
command = ["memory"]
env = { API_TOKEN = "{env:MEMORY_TOKEN}" }
[plugins.analyzer]
kind = "rust"
config = { filters = [ "rs" ] }
[bundles."hya/network"]
webfetch.enabled = false
[admission]
streams = [1000, 200, 100]
queue_capacity = 0
[tools.code]
mode = "only"
[tools.code.judge]
api_key = "{env:JEV_API_KEY}"
timeout_ms = 20000
"#,
            &[
                "schema_version = 1",
                "schema_version = 3\nprojection_cache_budget_bytes = 0",
                "schema_version = 3\n[admission]\nstreams = [0, 1, 1]",
                "schema_version = 3\n[admission]\nsteps = [1, 1]",
                "schema_version = 3\n[admission]\ntools = [1, 1, 1, 1]",
                "schema_version = 3\n[admission]\nwait_timeout_ms = 0",
                "schema_version = 3\n[admission]\ntools = [1, 1, 4294967296]",
                "schema_version = 3\n[admission]\nqueue_capacity = 4294967296",
                "schema_version = 3\n[admission]\nunknown = 3",
                "schema_version = 3\n[providers.openai]",
                "schema_version = 3\n[permission]\nmodel = 'default'",
                "schema_version = 3\n[tools.code]\nmode = 'typo'",
                "schema_version = 3\n[tools.code.judge]",
                "schema_version = 3\n[tools.code.judge]\napi_key = 'key'\napi_key_file = '/key'",
                "schema_version = 3\n[tools.code.judge]\napi_key = 'key'\ntimeout_ms = 0",
                "schema_version = 3\n[tools.code.judge]\napi_key = 'key'\ntimeout_ms = 3000001",
                "schema_version = 3\n[tools.code.judge]\napi_key = 'key'\nunknown = true",
            ][..],
        ),
        (
            "models",
            "schema_version = 1",
            r#"
schema_version = 1
[catalog]
litellm = false
refresh_ttl_hours = 48
[providers.anthropic]
models = ["claude", { id = "custom", reasoning = false }]
[providers.anthropic.accounts.ci-backup]
api_key = "{env:ANTHROPIC_BACKUP_KEY}"
[providers.corp]
kind = "openai"
base_url = "https://llm.example.test/v1"
include = ["internal-*"]
exclude = ["*-preview"]
compat = { reasoning_field = "reasoning_content", max_tokens_field = "max_completion_tokens" }
[providers.corp.accounts.relay-us]
base_url = "https://us.llm.example.test/v1"
api_key = "{env:CORP_US_KEY}"
headers = { X-Region = "us-east" }
[providers.corp.models.internal]
limit = { context = 131072, output = 16384 }
reasoning = { default = "high", variants = ["low", "high"] }
modalities = { input = ["text"] }
cost = { input = 0.55, output = 2.19 }
"#,
            &[
                "schema_version = 3",
                "schema_version = 1\n[providers.openai]\nmodels = [{ reasoning = false }]",
                "schema_version = 1\n[providers.openai.models.sample]\nlimit = { unknown = 10 }",
                "schema_version = 1\n[providers.openai]\ncompat = { max_tokens_field = 'typo' }",
                "schema_version = 1\n[providers.openai.accounts.backup]\nunknown = true",
                "schema_version = 1\n[providers.openai.accounts.backup]\nheaders = { X-Test = 123 }",
            ][..],
        ),
        (
            "profile",
            "description = 'Default profile'",
            r#"
extends = "default"
models_file = "catalog/review.toml"
reasoning = "high"
permissions_file = "permissions/review.toml"
permission_preset = "review"
projection_cache_budget_bytes = 2147483648
[plugins.analyzer.config]
strict = true
[bundles."hya/network"]
webfetch.enabled = false
[tools.code.judge]
model = "profile-judge"
"#,
            &[
                "schema_version = 3",
                "extends = 1",
                "projection_cache_budget_bytes = -1",
                "[context]\ntoken_accounting = 'typo'",
            ][..],
        ),
        (
            "permissions",
            "schema_version = 1",
            r#"
schema_version = 1
default_mode = "bypass"
bypass_ignores_deny = false
allow = ["Bash(git status)"]
ask = ["Bash(git push *)"]
deny = ["Read(.env)"]
additional_directories = ["/tmp/reference"]
[presets.review]
default_mode = "plan"
deny = ["Edit"]
[projects."/repo"]
trust = "all"
allow = ["mcp__docs__search"]
ask = ["WebFetch"]
deny = ["Write"]
additional_directories = ["/tmp/review"]
[projects."/limited"]
trust = "limited"
[projects."/blocked"]
trust = "none"
"#,
            &[
                "schema_version = 2",
                "schema_version = 1\nunknown = true",
                "schema_version = 1\n[projects.'/repo']\ntrust = 'always'",
                "schema_version = 1\n[projects.'/repo']\nunknown = true",
                "schema_version = 1\n[presets.review]\ntrust = 'all'",
            ][..],
        ),
        (
            "tui",
            "version = 2\n[startup]\n[todos]\n[subagents]\n[statusline]\n[composer]\n[composer.paste]\n[sidebar]\n[commands]",
            r#"
version = 2
preset = "focus"
theme = "contrast"
vim = true
notifications = false
permission_mode = "manual"
[keys]
F6 = { command = "/layout focus left", scope = "workspace" }
[panes."hya/multi-agent#subagents"]
enabled = true
[presets.focus]
extends = "dock"
statusline = { placement = "band", segments = ["model", "connection", "ctx"] }
[startup]
sections = ["mcp", "bundles"]
[todos]
max_rows = 6
[composer.paste]
collapse_lines = 0
collapse_chars = 1
"#,
            &[
                "version = 1",
                "version = 2\n[todos]\nmax_rows = 7",
                "version = 2\n[statusline]\nplacement = 'above'",
                "[transcript]",
            ][..],
        ),
    ];
    for (kind, starter, complex, invalid) in cases {
        let schema = schema(kind);
        assert_eq!(
            schema["$id"],
            format!("https://hya.ed-aisys.com/schema/v3/{kind}.json")
        );
        for (fixture, expected) in [starter, complex]
            .into_iter()
            .map(|s| (s, true))
            .chain(invalid.iter().map(|s| (*s, false)))
        {
            assert_eq!(
                accepts(&schema, &schema, &toml_value(fixture)?),
                expected,
                "{kind} fixture:\n{fixture}"
            );
        }
    }
    Ok(())
}

/// Every TOML sample in `docs/` parses. A sample that declares its file
/// (a `#:schema` line, `schema_version`, or TUI `version`) also validates
/// against the published schema; config and models samples also pass the
/// loader's own checks.
#[test]
fn documented_samples_parse_and_validate() -> anyhow::Result<()> {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
    let mut pending = vec![docs];
    let mut checked = 0;
    let dir = tempfile::tempdir()?;
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(std::fs::read_dir(&path)?.map(|entry| entry.unwrap().path()));
            continue;
        }
        if path.extension().is_none_or(|ext| ext != "md") {
            continue;
        }
        let text = std::fs::read_to_string(&path)?;
        for (index, block) in text.split("```toml\n").skip(1).enumerate() {
            let sample = block.split("```").next().unwrap_or_default();
            let at = format!("{} sample {}", path.display(), index + 1);
            let value = toml_value(sample).map_err(|err| anyhow::anyhow!("{at}: {err}"))?;
            let declared = sample
                .lines()
                .find_map(|line| line.strip_prefix("#:schema https://hya.ed-aisys.com/schema/v3/"))
                .and_then(|file| file.trim().strip_suffix(".json"));
            let kinds: Vec<&str> = match declared {
                Some(kind) => vec![kind],
                None if value.get("schema_version").is_some() || value.get("version").is_some() => {
                    KINDS.to_vec()
                }
                None => continue,
            };
            let accepted = kinds.iter().find(|kind| {
                let schema = schema(kind);
                accepts(&schema, &schema, &value)
            });
            let kind = accepted.ok_or_else(|| anyhow::anyhow!("{at}: no schema accepts it"))?;
            let file = dir.path().join(format!("{kind}.toml"));
            std::fs::write(&file, sample)?;
            match *kind {
                "config" => hya_backend::app::config::validate_base_config(&file),
                "models" => hya_backend::app::config::validate_models_file(&file),
                "tui" => hya_backend::app::config::validate_tui_file(&file),
                _ => Ok(()),
            }
            .map_err(|err| anyhow::anyhow!("{at}: {err:#}"))?;
            checked += 1;
        }
    }
    assert!(checked >= 20, "only {checked} declared samples found");
    Ok(())
}

/// The models schema lists every field hya-provider serializes for model
/// compatibility and cost overrides.
#[test]
fn models_schema_covers_provider_wire_fields() -> anyhow::Result<()> {
    use hya_backend::provider::registry::{MaxTokensField, ReasoningField};
    let compat = hya_backend::provider::ModelCompat {
        reasoning_field: Some(ReasoningField::ReasoningContent),
        require_reasoning_replay: Some(true),
        max_tokens_field: Some(MaxTokensField::MaxTokens),
        supports_stream_options: Some(true),
        supports_developer_role: Some(false),
        headers: [("X-Example".into(), "sample".into())].into(),
    };
    let cost = hya_backend::provider::ModelCost {
        input: 1.0,
        output: 2.0,
        cache_read: Some(0.5),
        cache_write: Some(0.75),
    };
    let schema = schema("models");
    for (name, sample) in [
        ("Compat", serde_json::to_value(compat)?),
        ("Cost", serde_json::to_value(cost)?),
    ] {
        let mut declared: Vec<&String> = schema["$defs"][name]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .collect();
        let mut serialized: Vec<&String> = sample.as_object().unwrap().keys().collect();
        declared.sort();
        serialized.sort();
        assert_eq!(declared, serialized, "{name}");
    }
    Ok(())
}

#[test]
fn models_accounts_validate_labels_and_urls() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("models.toml");

    std::fs::write(
        &file,
        r#"
schema_version = 1
[providers.anthropic.accounts.ci-backup]
api_key = "{env:ANTHROPIC_BACKUP_KEY}"
base_url = "https://relay.example.com/v1"
headers = { X-Tenant = "ci" }
"#,
    )?;
    hya_backend::app::config::validate_models_file(&file)?;

    // Numeric-only account label must be rejected.
    std::fs::write(
        &file,
        r#"
schema_version = 1
[providers.anthropic.accounts."123"]
api_key = "sk-test"
"#,
    )?;
    assert!(hya_backend::app::config::validate_models_file(&file).is_err());

    // Credentials embedded in account base_url must be rejected.
    std::fs::write(
        &file,
        r#"
schema_version = 1
[providers.anthropic.accounts.relay]
base_url = "https://user:pass@relay.example.com/v1"
api_key = "sk-test"
"#,
    )?;
    assert!(hya_backend::app::config::validate_models_file(&file).is_err());

    Ok(())
}

#[test]
fn models_proxy_accepts_http_and_https_only_and_never_echoes_credentials() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("models.toml");
    let write = |proxy: &str| {
        std::fs::write(
            &file,
            format!(
                "schema_version = 1\n[providers.corp]\nkind = \"openai\"\nbase_url = \"https://llm.example/v1\"\nproxy = \"{proxy}\"\n"
            ),
        )
    };
    for ok in [
        "http://127.0.0.1:7890",
        "https://proxy.example:8443",
        "http://user:pass@proxy.example:8080",
    ] {
        write(ok)?;
        hya_backend::app::config::validate_models_file(&file)?;
    }
    for bad in [
        "socks5://127.0.0.1:1080",
        "127.0.0.1:7890",
        "ftp://proxy.example",
        "http://",
    ] {
        write(bad)?;
        let err = format!(
            "{:#}",
            hya_backend::app::config::validate_models_file(&file)
                .err()
                .ok_or_else(|| anyhow::anyhow!("{bad} must be rejected"))?
        );
        assert!(
            err.contains("provider corp") && err.contains("proxy"),
            "{err}"
        );
    }
    write("socks5://user:hunter2@proxy.example:1080")?;
    let err = format!(
        "{:#}",
        hya_backend::app::config::validate_models_file(&file)
            .err()
            .ok_or_else(|| anyhow::anyhow!("socks must be rejected"))?
    );
    assert!(!err.contains("hunter2"), "{err}");
    Ok(())
}
