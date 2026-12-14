//! The user's own `config.toml` and `permissions.toml`, for settings UIs.
//!
//! Reads each file as stored, masks secret values, lists the `config.toml`
//! keys a higher layer overrides, and applies key-by-key edits that keep the
//! files' comments and layout and pass the same validation as startup.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context as _, ensure};
use serde_json::{Map, Value as J};
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, TableLike, Value};

use super::{
    ConfigSource as CS, PermissionsStore, active_config_path, load_effective_config,
    permissions_file, read_opt,
};
use crate::app::agent_model_config::lock_for;
use crate::headless::RunFlags;

/// Shown in place of a secret value.
pub(crate) const REDACTED: &str = "<redacted>";

/// One of the user configuration files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UserFile {
    /// `config.toml`.
    Config,
    /// `permissions.toml`.
    Permissions,
}

/// A user file as stored.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FileSnapshot {
    pub path: PathBuf,
    pub exists: bool,
    /// The file's keys as JSON, secrets masked; empty when `error` is set.
    pub values: J,
    pub error: Option<String>,
}

/// A `config.toml` key set by a layer above the base file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Override {
    pub path: Vec<String>,
    pub source: String,
    pub value: J,
}

/// One key to set (`Some`) or remove (`None`).
pub(crate) type Edit = (Vec<String>, Option<J>);

/// The process keeps using these settings until restart, even when a PATCH
/// changes the profile or redirects the next launch to another permissions file.
pub(crate) struct SettingsContext {
    pub profile: String,
    pub overrides: Vec<Override>,
    config: PathBuf,
    permissions: PathBuf,
    preset: Option<String>,
    live: Option<Arc<PermissionsStore>>,
}

impl SettingsContext {
    pub(crate) fn capture(store: Option<&Arc<PermissionsStore>>, flags: &RunFlags) -> Self {
        let config = active_config_path();
        let report = load_effective_config(&config, &[]).ok();
        let (permissions, preset) = match store {
            Some(s) => (s.path().to_owned(), s.preset().map(str::to_owned)),
            None => match &report {
                Some(r) => (
                    super::permissions_path_from_report(&config, r),
                    r.settings.file.permission_preset.clone(),
                ),
                None => (
                    super::env_path("HYA_PERMISSIONS_CONFIG")
                        .unwrap_or_else(|| config.with_file_name("permissions.toml")),
                    None,
                ),
            },
        };
        let profile = super::state_profile().unwrap_or_else(|_| "default".into());
        Self {
            profile,
            overrides: report.map(|r| overrides(r, flags)).unwrap_or_default(),
            config,
            permissions,
            preset,
            live: store.cloned(),
        }
    }

    pub(crate) fn read(&self, file: UserFile) -> FileSnapshot {
        let path = match file {
            UserFile::Config => self.config.clone(),
            UserFile::Permissions => self.permissions.clone(),
        };
        let exists = path.is_file();
        let parsed = (|| -> anyhow::Result<J> {
            let raw = match file {
                UserFile::Config => {
                    let Some(raw) = read_opt(&path)? else {
                        return Ok(J::Object(Map::new()));
                    };
                    super::parse_config(&raw)?;
                    raw
                }
                UserFile::Permissions => {
                    let raw = permissions_file::read(&path)?.1;
                    permissions_file::parse_validated(&raw, &path, self.preset.as_deref())?;
                    raw
                }
            };
            let table: toml::Table =
                toml::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
            let mut values = serde_json::to_value(table)?;
            redact(&mut values, false);
            Ok(values)
        })();
        match parsed {
            Ok(values) => FileSnapshot {
                path,
                exists,
                values,
                error: None,
            },
            Err(e) => FileSnapshot {
                path,
                exists,
                values: J::Object(Map::new()),
                error: Some(format!("{e:#}")),
            },
        }
    }
}

fn overrides(mut report: super::EffectiveConfigReport, flags: &RunFlags) -> Vec<Override> {
    if let Err(e) = report.apply_cli(
        flags.model.clone(),
        flags.runtime.bare,
        flags.runtime.bundles.as_deref(),
        flags.yolo,
    ) {
        tracing::warn!(%e, "could not apply CLI overrides to the settings report");
    }
    let Ok(mut effective) = serde_json::to_value(&report.table) else {
        return Vec::new();
    };
    redact(&mut effective, false);
    report
        .provenance
        .iter()
        .filter_map(|(path, sources)| {
            let source = match sources.last()? {
                CS::Profile { name, .. } => format!("profile:{name}"),
                CS::Env(var) => format!("env:{var}"),
                CS::Cli(flag) => format!("cli:{flag}"),
                _ => return None,
            };
            let value = path
                .iter()
                .try_fold(&effective, |v, k| v.get(k))
                .cloned()
                .unwrap_or(J::Null);
            Some(Override {
                path: path.clone(),
                source,
                value,
            })
        })
        .collect()
}

/// Applies `edits` to a user file in order and writes it once, under its
/// lock, only when every edit applied and the result validates.
///
/// Returns whether the file changed.
///
/// * `file` - which file.
/// * `edits` - key paths with their new values (`None` removes the key).
pub(crate) fn update_user_file(
    ctx: &SettingsContext,
    file: UserFile,
    edits: &[Edit],
    projects: &[Vec<PathBuf>],
) -> anyhow::Result<bool> {
    validate_edits(edits)?;
    // Serialize related edits so a concurrent preset selection and removal
    // cannot both validate against the previous pair of files.
    let _config_lock = lock_for(&ctx.config)?;
    match file {
        UserFile::Config => {
            let mut doc = super::read_document(&ctx.config)?;
            let before = doc.to_string();
            apply_edits(&mut doc, edits)?;
            let raw = super::validate_user_config_document(&doc)?;
            if raw == before {
                return Ok(false);
            }
            validate_candidate(ctx, &raw, projects)?;
            super::save_doc(&ctx.config, &raw)?;
            Ok(true)
        }
        UserFile::Permissions => {
            ensure!(
                ctx.permissions != ctx.config,
                "config and permissions must use different files"
            );
            permissions_file::edit_at(
                &ctx.permissions,
                |doc| {
                    let before = doc.to_string();
                    apply_edits(doc, edits)?;
                    Ok(doc.to_string() != before)
                },
                |candidate| {
                    permissions_file::compile_effective_policy(
                        candidate,
                        ctx.preset.as_deref(),
                        &[],
                        None,
                    )?;
                    // A broken config on disk must not prevent editing the live policy.
                    if let Ok(base) = super::read_table(&ctx.config) {
                        if let Ok(next) =
                            super::load_layers_from_base(&ctx.config, &[], None, base.clone())
                        {
                            permissions_file::compile_effective_policy(
                                candidate,
                                next.settings.permission_preset(),
                                &[],
                                None,
                            )?;
                        }
                        validate_project_presets(ctx, projects, base.as_ref(), candidate)?;
                    }
                    Ok(())
                },
            )
        }
    }
}

// Projects select profiles independently but share the daemon's permission store.
// Use the same layer ordering (including CLI and environment) as a Project bind.
fn validate_project_presets(
    ctx: &SettingsContext,
    projects: &[Vec<PathBuf>],
    base: Option<&toml::Table>,
    permissions: &super::PermissionsFile,
) -> anyhow::Result<()> {
    if super::profile_override(None).is_some() {
        return Ok(());
    }
    // Preserve each Project's root order. A trusted directory not yet attached
    // to a Project can still be selected as a standalone workspace.
    // Projects retain the path supplied by the user. Trust follows symlinks.
    let mut standalone: std::collections::BTreeSet<_> = permissions
        .projects
        .keys()
        .filter_map(|root| permissions_file::canonical_path(root.as_ref()).ok())
        .collect();
    for root in projects.iter().flatten() {
        if let Ok(canonical) = permissions_file::canonical_path(root) {
            standalone.remove(&canonical);
        }
    }
    for roots in projects
        .iter()
        .map(Vec::as_slice)
        .chain(standalone.iter().map(std::slice::from_ref))
    {
        let trust = permissions_file::runtime_roots_trust(permissions, roots);
        if trust.has_blocked || trust.trusted_all_roots.is_empty() {
            continue;
        }
        let Ok(layers) = super::project_layers(&ctx.config, &trust.trusted_all_roots) else {
            continue;
        };
        let Some(profile) = layers
            .iter()
            .rev()
            .find_map(|(layer, _)| layer.get("profile")?.as_str())
        else {
            continue;
        };
        let Ok(chain) = super::profile_chain(&ctx.config, profile, true) else {
            continue;
        };
        let preset = chain
            .iter()
            .rev()
            .find_map(|(_, layer)| layer.get("permission_preset")?.as_str());
        if let Some(name) = preset {
            super::validate_project_preset(permissions, name, profile)?;
        }
        let effective = preset.or_else(|| base?.get("permission_preset")?.as_str());
        permissions_file::compile_effective_policy(permissions, effective, &[], None)?;
    }
    Ok(())
}

fn validate_candidate(
    ctx: &SettingsContext,
    raw: &str,
    projects: &[Vec<PathBuf>],
) -> anyhow::Result<()> {
    let path = &ctx.config;
    let base: toml::Table = super::parse_toml_err(raw, "config.toml")?;
    let report = super::load_layers_from_base(path, &[], None, Some(base.clone()))?;
    report
        .settings
        .agents(&report.settings.categories()?, |_| true)?;
    let pending = super::permissions_path_from_report(path, &report);
    if pending != ctx.permissions {
        // A malformed old file leaves the daemon on its last valid snapshot.
        let live = match PermissionsStore::open(ctx.permissions.clone()) {
            Ok(store) => store.snapshot(),
            Err(e) => ctx.live.as_ref().ok_or(e)?.snapshot(),
        };
        permissions_file::compile_effective_policy(
            &live,
            report.settings.permission_preset(),
            &[],
            None,
        )?;
        validate_project_presets(ctx, projects, Some(&base), &live)?;
    }
    let next = report.validate_with_permissions(path, pending)?;
    validate_project_presets(ctx, projects, Some(&base), &next)?;
    super::provider::load_models_at(&super::models_path_from_report(path, &report))?;
    Ok(())
}

fn validate_edits(edits: &[Edit]) -> anyhow::Result<()> {
    for (path, value) in edits {
        check_path(path)?;
        if let Some(v) = value {
            ensure!(
                !contains_redacted(v),
                "{} contains {REDACTED}; send the real value or leave the key alone",
                path.join(".")
            );
        }
    }
    Ok(())
}

fn check_path(path: &[String]) -> anyhow::Result<()> {
    ensure!(!path.is_empty(), "an edit needs a key path");
    ensure!(
        path.iter().all(|k| !k.is_empty()),
        "key path {path:?} has an empty key"
    );
    ensure!(
        path[0] != "schema_version",
        "schema_version cannot be edited"
    );
    Ok(())
}

fn contains_redacted(v: &J) -> bool {
    match v {
        J::String(s) => s == REDACTED,
        J::Array(xs) => xs.iter().any(contains_redacted),
        J::Object(m) => m.values().any(contains_redacted),
        _ => false,
    }
}

/// Applies edits to a parsed document.
fn apply_edits(doc: &mut DocumentMut, edits: &[Edit]) -> anyhow::Result<()> {
    for (path, value) in edits {
        match value {
            Some(v) if !v.is_null() => set_path(doc.as_table_mut(), path, v)?,
            _ => {
                remove_path(doc.as_table_mut(), path);
            }
        }
    }
    Ok(())
}

fn set_path(root: &mut dyn TableLike, path: &[String], v: &J) -> anyhow::Result<()> {
    let (last, parents) = path.split_last().context("empty key path")?;
    let mut t = root;
    for (i, k) in parents.iter().enumerate() {
        if !t.contains_key(k) {
            // Implicit: a table that only holds sub-tables prints no header.
            let mut new = Table::new();
            new.set_implicit(true);
            t.insert(k, Item::Table(new));
        }
        t = t
            .get_mut(k)
            .and_then(Item::as_table_like_mut)
            .with_context(|| format!("{} is not a table", path[..=i].join(".")))?;
    }
    replace_member(t, last, v)
}

// An object replaces the whole table. Retain the existing table and the
// keys that survive the replacement so their decorations and order survive.
fn replace_member(t: &mut dyn TableLike, key: &str, v: &J) -> anyhow::Result<()> {
    if let J::Object(m) = v {
        if !t.get(key).is_some_and(Item::is_table_like) {
            t.insert(key, Item::Table(Table::new()));
        }
        let table = t
            .get_mut(key)
            .and_then(Item::as_table_like_mut)
            .context("expected table")?;
        let removed: Vec<_> = table
            .iter()
            .filter(|(k, _)| !m.contains_key(*k))
            .map(|(k, _)| k.to_owned())
            .collect();
        for k in removed {
            table.remove(&k);
        }
        for (k, child) in m {
            if child.is_null() {
                table.remove(k);
            } else {
                replace_member(table, k, child)?;
            }
        }
    } else {
        let new = json_value(v)?;
        if let Some(old) = t.get(key).and_then(Item::as_value)
            && same_value(old, &new)
        {
            return Ok(());
        }
        super::set_value(t, key, new);
    }
    Ok(())
}

fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::String(x), Value::String(y)) => x.value() == y.value(),
        (Value::Integer(x), Value::Integer(y)) => x.value() == y.value(),
        (Value::Boolean(x), Value::Boolean(y)) => x.value() == y.value(),
        (Value::Float(x), Value::Float(y)) => x.value().to_bits() == y.value().to_bits(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(a, b)| same_value(a, b))
        }
        (Value::InlineTable(x), Value::InlineTable(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|other| same_value(v, other)))
        }
        _ => false,
    }
}

/// Removes a key and prunes tables the removal leaves empty. Returns whether
/// the key existed.
fn remove_path(t: &mut dyn TableLike, path: &[String]) -> bool {
    let Some((first, rest)) = path.split_first() else {
        return false;
    };
    if rest.is_empty() {
        return t.remove(first).is_some();
    }
    let Some(child) = t.get_mut(first).and_then(Item::as_table_like_mut) else {
        return false;
    };
    let removed = remove_path(child, rest);
    if removed && child.is_empty() {
        t.remove(first);
    }
    removed
}

/// Converts JSON to a TOML value; objects become inline tables.
fn json_value(v: &J) -> anyhow::Result<Value> {
    Ok(match v {
        J::Bool(b) => (*b).into(),
        J::String(s) => s.as_str().into(),
        J::Number(n) => number(n)?,
        J::Array(xs) => {
            let mut a = Array::new();
            for x in xs {
                a.push(json_value(x)?);
            }
            a.into()
        }
        J::Object(m) => {
            let mut t = InlineTable::new();
            for (k, child) in m {
                if !child.is_null() {
                    t.insert(k, json_value(child)?);
                }
            }
            t.into()
        }
        J::Null => anyhow::bail!("null is only allowed as a whole edit value"),
    })
}

/// JSON (and protobuf `Value`) numbers are doubles; hya's numeric keys are
/// integers, so a whole number is written as one.
fn number(n: &serde_json::Number) -> anyhow::Result<Value> {
    let f = n.as_f64().context("number out of range")?;
    if f.fract() == 0.0 {
        ensure!(
            f.abs() < 2_f64.powi(53),
            "integer outside exact protobuf range"
        );
        #[allow(clippy::cast_possible_truncation)]
        return Ok((f as i64).into());
    }
    Ok(f.into())
}

/// Masks secret values in place. A key is secret when its name looks like a
/// credential; every value under `env` and `headers` is too. `{env:VAR}` and
/// `{file:path}` references are kept, as they reveal no secret.
///
/// * `v` - value to mask.
/// * `secret` - whether `v` sits under a secret key.
pub(crate) fn redact(v: &mut J, secret: bool) {
    const WORDS: &[&str] = &[
        "apikey",
        "token",
        "secret",
        "password",
        "authorization",
        "credential",
        "privatekey",
        "cookie",
    ];
    match v {
        J::Object(m) => {
            for (k, child) in m.iter_mut() {
                let n = k.to_ascii_lowercase().replace(['-', '_'], "");
                // `api_key_file` and the like hold a path, not the secret.
                let named = WORDS.iter().any(|w| n.contains(w))
                    && n != "tokenaccounting"
                    && !n.ends_with("file");
                redact(
                    child,
                    secret || named || matches!(n.as_str(), "env" | "headers"),
                );
            }
        }
        J::Array(xs) => xs.iter_mut().for_each(|x| redact(x, secret)),
        J::String(s) if is_reference(s) => {}
        _ if secret => *v = J::String(REDACTED.into()),
        _ => {}
    }
}

fn is_reference(s: &str) -> bool {
    ["{env:", "{file:"]
        .iter()
        .any(|p| s.starts_with(p) && s.ends_with('}') && s.len() > p.len() + 1)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    use super::*;

    fn edits(xs: &[(&[&str], Option<J>)]) -> Vec<Edit> {
        xs.iter()
            .map(|(p, v)| (p.iter().map(|s| (*s).to_owned()).collect(), v.clone()))
            .collect()
    }

    fn apply(raw: &str, xs: &[(&[&str], Option<J>)]) -> String {
        let mut doc: DocumentMut = raw.parse().unwrap();
        apply_edits(&mut doc, &edits(xs)).unwrap();
        doc.to_string()
    }

    #[test]
    fn edits_keep_comments_and_add_tables() {
        let raw = "# mine\nschema_version = 3\nreasoning = \"low\" # effort\n";
        let out = apply(
            raw,
            &[
                (&["reasoning"], Some(json!("high"))),
                (&["context", "compact_max_context"], Some(json!(200000.0))),
                (&["tools", "code", "mode"], Some(json!("with_tools"))),
                (
                    &["mcp", "docs"],
                    Some(json!({"url": "https://x.test/mcp", "timeout_ms": 1000, "enabled": null})),
                ),
            ],
        );
        assert_eq!(
            out,
            "# mine\nschema_version = 3\nreasoning = \"high\" # effort\n\n[context]\ncompact_max_context = 200000\n\n[tools.code]\nmode = \"with_tools\"\n\n[mcp.docs]\nurl = \"https://x.test/mcp\"\ntimeout_ms = 1000\n"
        );
        super::super::parse_config(&out).unwrap();
    }

    #[test]
    fn removing_prunes_empty_tables_and_keeps_inline_ones() {
        let raw = "schema_version = 3\n[context]\ncompact_max_context = 1\n[provider_retry]\nmax_attempts = 2\nbackoff_base_ms = 3\n";
        let out = apply(
            raw,
            &[
                (&["context", "compact_max_context"], None),
                (&["provider_retry", "max_attempts"], Some(J::Null)),
                (&["missing", "key"], None),
            ],
        );
        assert_eq!(
            out,
            "schema_version = 3\n[provider_retry]\nbackoff_base_ms = 3\n"
        );
        let inline = apply(
            "schema_version = 3\nadmission = { session_tools = 2 }\n",
            &[(&["admission"], Some(json!({"session_tools": 4})))],
        );
        assert_eq!(
            inline,
            "schema_version = 3\nadmission = { session_tools = 4 }\n"
        );
    }

    #[test]
    fn replacing_objects_keeps_surviving_keys_in_place() {
        let raw = "schema_version = 3\n# keep context\n[context] # header\ncompact_max_context = 1_000 # cap\ntoken_accounting = 'auto'\n";
        let same = json!({"compact_max_context": 1000, "token_accounting": "auto"});
        assert_eq!(apply(raw, &[(&["context"], Some(same))]), raw);
        let changed = apply(
            raw,
            &[(&["context"], Some(json!({"compact_max_context": 2000})))],
        );
        assert_eq!(
            changed,
            "schema_version = 3\n# keep context\n[context] # header\ncompact_max_context = 2000 # cap\n"
        );
        let inline =
            "schema_version = 3\nadmission = { session_tools = 2, queue_capacity = 4 } # note\n";
        assert_eq!(
            apply(
                inline,
                &[(
                    &["admission"],
                    Some(json!({"session_tools": 6, "queue_capacity": 4}))
                )]
            ),
            inline.replace("= 2", "= 6"),
        );
    }

    #[test]
    fn rejects_bad_paths_and_masked_values() {
        for bad in [
            edits(&[(&[], Some(json!(1)))]),
            edits(&[(&["schema_version"], Some(json!(4)))]),
            edits(&[(&["mcp", ""], Some(json!({})))]),
            edits(&[(&["mcp", "x", "env"], Some(json!({"T": REDACTED})))]),
        ] {
            assert!(validate_edits(&bad).is_err(), "{bad:?}");
        }
        let mut doc: DocumentMut = "schema_version = 3\nreasoning = \"low\"\n".parse().unwrap();
        let err = apply_edits(
            &mut doc,
            &edits(&[(&["reasoning", "deep"], Some(json!(1)))]),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("reasoning is not a table"),
            "{err}"
        );
    }

    #[test]
    fn redaction_masks_secrets_only() {
        let mut v = json!({
            "context": {"token_accounting": "auto"},
            "tools": {"code": {"judge": {"api_key": "sk-1", "api_key_file": "/k", "timeout_ms": 5}}},
            "mcp": {"m": {
                "command": ["npx", "server"],
                "url": "https://x.test",
                "env": {"A": "plain", "B": "{env:TOKEN}"},
                "headers": {"Authorization": "Bearer x"}
            }},
        });
        redact(&mut v, false);
        assert_eq!(
            v,
            json!({
                "context": {"token_accounting": "auto"},
                "tools": {"code": {"judge": {"api_key": REDACTED, "api_key_file": "/k", "timeout_ms": 5}}},
                "mcp": {"m": {
                    "command": ["npx", "server"],
                    "url": "https://x.test",
                    "env": {"A": REDACTED, "B": "{env:TOKEN}"},
                    "headers": {"Authorization": REDACTED}
                }},
            })
        );
    }
}
