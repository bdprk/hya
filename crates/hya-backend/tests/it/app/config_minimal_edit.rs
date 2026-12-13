use std::path::PathBuf;

use hya_backend::app::agent_model_config::AgentModelConfigFiles;
use hya_backend::app::config::{
    ModelEntryOverride, ensure_oauth_provider, remove_model_entry, set_model_entry,
    upsert_provider_entry,
};
use hya_backend::app::provider_kinds::ProviderKinds;
use hya_backend::engine::AgentOrigin;
use hya_native_v3_wire::domain::ModelRef;

fn config_path() -> anyhow::Result<PathBuf> {
    let root = std::env::temp_dir().join(format!(
        "hya-config-edit-{}",
        hya_native_v3_wire::domain::SessionId::new()
    ));
    std::fs::create_dir(&root)?;
    Ok(root.join("config.toml"))
}

#[test]
fn provider_model_and_agent_edits_preserve_comments_blank_lines_and_order() -> anyhow::Result<()> {
    let path = config_path()?;
    let original = r#"# My Hya config
schema_version = 3
default_model = "gw/first"

# Agent pins
[agents.hya-main]
model = "gw/first" # pin
reasoning = "high"

# Last comment
"#;
    let models_path = path.with_file_name("models.toml");
    let models = r#"schema_version = 1

# Routes
[providers.gw]
kind = "openai" # protocol
base_url = "https://old.example"
models = [
    "first", # preferred
    { id = "second", name = "Original" }, # backup
]

"#;
    std::fs::write(&models_path, models)?;
    std::fs::write(&path, original)?;
    upsert_provider_entry(
        &path,
        "gw",
        "openai",
        "https://new.example",
        None,
        &ProviderKinds::core(),
    )?;
    set_model_entry(
        &path,
        "gw",
        "second",
        &ModelEntryOverride {
            display_name: Some("Backup".into()),
            ..Default::default()
        },
    )?;
    let files = AgentModelConfigFiles::new(path.clone());
    files.set_model(
        AgentOrigin::Bundle {
            bundle_id: "hya/core-agents",
        },
        "hya-main",
        Some(&ModelRef::new("gw/second")),
    )?;
    assert_eq!(
        std::fs::read_to_string(&models_path)?,
        models
            .replace("https://old.example", "https://new.example")
            .replace("Original", "Backup")
    );
    let expected = original.replace("model = \"gw/first\" # pin", "model = \"gw/second\" # pin");
    assert_eq!(std::fs::read_to_string(&path)?, expected);
    assert!(remove_model_entry(&path, "gw", "second")?);
    assert!(!remove_model_entry(&path, "gw", "second")?);
    std::fs::remove_dir_all(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?,
    )?;
    Ok(())
}

#[test]
fn concurrent_agent_and_provider_edits_update_their_respective_files() -> anyhow::Result<()> {
    let path = config_path()?;
    std::thread::scope(|scope| {
        let provider = scope.spawn(|| {
            upsert_provider_entry(
                &path,
                "gw",
                "openai",
                "https://gw.example",
                None,
                &ProviderKinds::core(),
            )
        });
        let agent = scope.spawn(|| {
            AgentModelConfigFiles::new(path.clone()).set_model(
                AgentOrigin::Builtin,
                "hya-main",
                Some(&ModelRef::new("gw/model")),
            )
        });
        provider
            .join()
            .map_err(|_| anyhow::anyhow!("provider edit panicked"))??;
        agent
            .join()
            .map_err(|_| anyhow::anyhow!("agent edit panicked"))??;
        Ok::<(), anyhow::Error>(())
    })?;
    let text = std::fs::read_to_string(&path)?;
    assert!(
        std::fs::read_to_string(path.with_file_name("models.toml"))?.contains("[providers.gw]")
    );
    assert!(text.contains("model = \"gw/model\""));
    std::fs::remove_dir_all(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?,
    )?;
    Ok(())
}

#[test]
fn oauth_login_keeps_existing_provider_entry() -> anyhow::Result<()> {
    let path = config_path()?;
    let models_path = path.with_file_name("models.toml");
    let models = r#"schema_version = 1
[providers.anthropic]
kind = "anthropic-compatible"
base_url = "https://corp-proxy.example/v1"
models = ["claude-sonnet-4-6"]
"#;
    std::fs::write(&models_path, models)?;
    let existing = ensure_oauth_provider(
        &path,
        "anthropic",
        "anthropic",
        "https://api.anthropic.com/v1",
    )?;
    assert_eq!(std::fs::read_to_string(&models_path)?, models);
    assert_eq!(
        existing,
        (
            Some("anthropic-compatible".into()),
            Some("https://corp-proxy.example/v1".into())
        )
    );

    let created = ensure_oauth_provider(&path, "codex", "openai", "https://chatgpt.example/v1")?;
    assert_eq!(
        created,
        (
            Some("openai".into()),
            Some("https://chatgpt.example/v1".into())
        )
    );
    assert!(std::fs::read_to_string(&models_path)?.ends_with(
        "[providers.codex]\nkind = \"openai\"\nbase_url = \"https://chatgpt.example/v1\"\nmodels = []\n"
    ));
    std::fs::remove_dir_all(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?,
    )?;
    Ok(())
}

#[test]
fn upsert_provider_writes_keeps_and_removes_proxy() -> anyhow::Result<()> {
    let path = config_path()?;
    let models_path = path.with_file_name("models.toml");
    let proxy_line = |t: &str| {
        t.lines()
            .find(|l| l.starts_with("proxy"))
            .map(str::to_owned)
    };
    upsert_provider_entry(
        &path,
        "gw",
        "openai",
        "https://gw.example",
        Some("http://127.0.0.1:7890"),
        &ProviderKinds::core(),
    )?;
    assert_eq!(
        proxy_line(&std::fs::read_to_string(&models_path)?).as_deref(),
        Some("proxy = \"http://127.0.0.1:7890\"")
    );
    // Absent leaves the key alone, even when the rest of the entry changes.
    upsert_provider_entry(
        &path,
        "gw",
        "openai",
        "https://gw2.example",
        None,
        &ProviderKinds::core(),
    )?;
    let kept = std::fs::read_to_string(&models_path)?;
    assert!(kept.contains("gw2.example"));
    assert!(proxy_line(&kept).is_some(), "{kept}");
    // Empty removes it.
    upsert_provider_entry(
        &path,
        "gw",
        "openai",
        "https://gw2.example",
        Some(""),
        &ProviderKinds::core(),
    )?;
    assert_eq!(proxy_line(&std::fs::read_to_string(&models_path)?), None);
    std::fs::remove_dir_all(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("missing fixture directory"))?,
    )?;
    Ok(())
}

#[test]
fn an_empty_base_url_leaves_the_entry_without_one() -> anyhow::Result<()> {
    let path = config_path()?;
    std::fs::write(&path, "schema_version = 3\n")?;
    let models_path = path.with_file_name("models.toml");
    std::fs::write(
        &models_path,
        "schema_version = 1\n\n[providers.agy]\nkind = \"agy\"\nbase_url = \"http://agy.invalid\"\nmodels = []\n",
    )?;
    upsert_provider_entry(&path, "agy", "agy", "", None, &ProviderKinds::core())?;
    let models = std::fs::read_to_string(&models_path)?;
    assert!(!models.contains("base_url"), "{models}");
    assert!(models.contains("kind = \"agy\""), "{models}");
    Ok(())
}
