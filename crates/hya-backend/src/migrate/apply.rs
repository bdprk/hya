//! Conflict detection and comment-preserving application of a [`MigrationPlan`].

use std::collections::{BTreeMap, BTreeSet};
#[cfg(unix)]
use std::ffi::{CStr, CString, OsStr};
use std::fs;
#[cfg(not(unix))]
use std::fs::OpenOptions;
#[cfg(unix)]
use std::io::Read as _;
use std::io::Write as _;
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, FromRawFd as _, IntoRawFd as _, OwnedFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt as _;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Component, Path, PathBuf};
#[cfg(unix)]
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context as _, Result, ensure};
use toml::Value as TV;
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, Value, value};

use super::plan::{
    ActionDisposition, ActionScope, CredentialNote, CredentialNoteKind, DetectedSource,
    InteroperableNote, MigratedMcpServer, MigratedModelEntry, MigratedProvider, MigrationAction,
    MigrationConflict, MigrationContext, MigrationOptions, MigrationPlan, MigrationReport,
    PlannedAction, SourceDiscovery, SourceKind, UnsupportedItem, format_toml_error,
    is_allowed_literal_header_name, is_hya_secret_ref, is_safe_relative_path,
};
#[cfg(not(unix))]
use crate::app::agent_model_config::lock_for;
use crate::app::auth::{AuthCredential, JsonFileCredentialStore};
use crate::app::config::{self, set_value, table_at};
use crate::plugin::mcp::McpServerConfig;
use crate::plugin::mcp::bridge::valid_server_name;
use crate::provider::ExposeSecret as _;

/// Resolve dispositions and conflicts against existing Hya files without mutating anything.
pub(crate) fn build_plan(
    ctx: &MigrationContext,
    opts: &MigrationOptions,
    discoveries: Vec<(SourceKind, SourceDiscovery)>,
) -> Result<MigrationPlan> {
    let src_roots = migration_source_roots(ctx);

    let mut needs_user_cfg = false;
    let mut needs_project_cfg = false;
    let mut needs_models = false;
    for (_, disc) in &discoveries {
        for action in &disc.actions {
            validate_destination_read_only(ctx, action, &src_roots)?;
            match action {
                MigrationAction::SetDefaultModel {
                    scope: ActionScope::User,
                    ..
                }
                | MigrationAction::SetReasoning {
                    scope: ActionScope::User,
                    ..
                }
                | MigrationAction::UpsertMcpServer {
                    scope: ActionScope::User,
                    ..
                } => needs_user_cfg = true,
                MigrationAction::SetDefaultModel {
                    scope: ActionScope::Project,
                    ..
                }
                | MigrationAction::SetReasoning {
                    scope: ActionScope::Project,
                    ..
                }
                | MigrationAction::UpsertMcpServer {
                    scope: ActionScope::Project,
                    ..
                } => needs_project_cfg = true,
                MigrationAction::UpsertProvider { .. } => needs_models = true,
                _ => {}
            }
        }
    }

    let user_cfg_table = if needs_user_cfg {
        read_toml_checked(&ctx.config_file)?
    } else {
        None
    };
    let project_cfg_table = if needs_project_cfg {
        match ctx.project_config_file() {
            Some(p) => read_toml_checked(&p)?,
            None => None,
        }
    } else {
        None
    };
    let models_table = if needs_models {
        read_toml_checked(&ctx.models_file)?
    } else {
        None
    };
    let auth_store = JsonFileCredentialStore::new(ctx.auth_file.clone());

    let mut discovered_sources = Vec::new();
    let mut actions = Vec::new();
    let mut conflicts = Vec::new();
    let mut unsupported: Vec<UnsupportedItem> = Vec::new();
    let mut already_interoperable: Vec<InteroperableNote> = Vec::new();
    let mut credential_notes: Vec<CredentialNote> = Vec::new();

    // Tracks `(target_path, conflict_key) -> claiming source` for actions already accepted in this run.
    let mut claimed: BTreeMap<(PathBuf, String), SourceKind> = BTreeMap::new();
    // Tracks `target_path` of AGENTS.md already accepted for writing in this run (multi-source append).
    let mut agents_md_written_in_run: BTreeSet<PathBuf> = BTreeSet::new();
    // Tracks `(source, provider_id) -> skip reason` for provider routes skipped due to conflict.
    let mut skipped_provider_routes: BTreeMap<(SourceKind, String), String> = BTreeMap::new();

    for (source, disc) in discoveries {
        if !disc.files.is_empty()
            || !disc.actions.is_empty()
            || !disc.unsupported.is_empty()
            || !disc.already_interoperable.is_empty()
            || !disc.credential_notes.is_empty()
        {
            let mut files = disc.files;
            files.sort();
            files.dedup();
            discovered_sources.push(DetectedSource {
                source,
                display_name: source.display_name(),
                files,
            });
        }

        unsupported.extend(disc.unsupported);
        already_interoperable.extend(disc.already_interoperable);
        credential_notes.extend(disc.credential_notes);

        for action in disc.actions {
            let target_path = action.target_path().to_path_buf();
            let key = action.conflict_key();
            let claim_key = (target_path.clone(), key.clone());

            // Skip credentials whose associated provider route from the same source was skipped.
            if let MigrationAction::SaveCredential {
                provider_id,
                source: cred_source,
                source_path,
                ..
            } = &action
                && let Some(route_reason) =
                    skipped_provider_routes.get(&(*cred_source, provider_id.clone()))
            {
                let reason = format!(
                    "associated provider `[providers.{provider_id}]` skipped ({route_reason})"
                );
                conflicts.push(MigrationConflict {
                    source: *cred_source,
                    source_path: source_path.clone(),
                    target_path: target_path.clone(),
                    key,
                    reason: reason.clone(),
                    will_overwrite: false,
                });
                credential_notes.push(CredentialNote {
                    source: *cred_source,
                    source_path: source_path.clone(),
                    provider_id: provider_id.clone(),
                    kind: CredentialNoteKind::ApiKeySkippedConflict,
                    message: format!("API key skipped ({reason})"),
                    hint: Some(
                        "Pass --force to overwrite both the provider endpoint and credential."
                            .into(),
                    ),
                });
                actions.push(PlannedAction {
                    action,
                    disposition: ActionDisposition::SkipConflict { existing: reason },
                });
                continue;
            }

            // Check conflict against an earlier source in the same migration run.
            if !matches!(action, MigrationAction::MergeContextMarkdown { .. })
                && let Some(&prev_src) = claimed.get(&claim_key)
            {
                let reason = format!(
                    "already set by {} earlier in this migration",
                    prev_src.display_name()
                );
                if let MigrationAction::UpsertProvider {
                    source: prov_source,
                    provider,
                    ..
                } = &action
                {
                    skipped_provider_routes
                        .insert((*prov_source, provider.id.clone()), reason.clone());
                }
                conflicts.push(MigrationConflict {
                    source: action.source(),
                    source_path: action.source_path().to_path_buf(),
                    target_path: target_path.clone(),
                    key,
                    reason: reason.clone(),
                    will_overwrite: false,
                });
                if let MigrationAction::SaveCredential {
                    provider_id,
                    source,
                    source_path,
                    ..
                } = &action
                {
                    credential_notes.push(CredentialNote {
                        source: *source,
                        source_path: source_path.clone(),
                        provider_id: provider_id.clone(),
                        kind: CredentialNoteKind::ApiKeySkippedConflict,
                        message: format!("API key skipped ({reason})"),
                        hint: None,
                    });
                }
                actions.push(PlannedAction {
                    action,
                    disposition: ActionDisposition::SkipConflict { existing: reason },
                });
                continue;
            }

            let disposition = evaluate_action(
                &action,
                opts.force,
                user_cfg_table.as_ref(),
                project_cfg_table.as_ref(),
                models_table.as_ref(),
                &auth_store,
                &agents_md_written_in_run,
            )?;

            match &disposition {
                ActionDisposition::Apply => {
                    claimed.insert(claim_key, action.source());
                    if matches!(action, MigrationAction::MergeContextMarkdown { .. }) {
                        agents_md_written_in_run.insert(target_path.clone());
                    }
                    if let MigrationAction::SaveCredential {
                        provider_id,
                        source,
                        source_path,
                        note,
                        ..
                    } = &action
                    {
                        credential_notes.push(CredentialNote {
                            source: *source,
                            source_path: source_path.clone(),
                            provider_id: provider_id.clone(),
                            kind: CredentialNoteKind::ApiKeyImported,
                            message: format!("API key imported into auth.json (0600; {note})"),
                            hint: None,
                        });
                    }
                }
                ActionDisposition::Overwrite { existing } => {
                    claimed.insert(claim_key, action.source());
                    if matches!(action, MigrationAction::MergeContextMarkdown { .. }) {
                        agents_md_written_in_run.insert(target_path.clone());
                    }
                    conflicts.push(MigrationConflict {
                        source: action.source(),
                        source_path: action.source_path().to_path_buf(),
                        target_path: target_path.clone(),
                        key,
                        reason: existing.clone(),
                        will_overwrite: true,
                    });
                    if let MigrationAction::SaveCredential {
                        provider_id,
                        source,
                        source_path,
                        note,
                        ..
                    } = &action
                    {
                        credential_notes.push(CredentialNote {
                            source: *source,
                            source_path: source_path.clone(),
                            provider_id: provider_id.clone(),
                            kind: CredentialNoteKind::ApiKeyImported,
                            message: format!(
                                "API key overwrites existing auth.json entry (--force; {note})"
                            ),
                            hint: None,
                        });
                    }
                }
                ActionDisposition::SkipConflict { existing } => {
                    if let MigrationAction::UpsertProvider {
                        source: prov_source,
                        provider,
                        ..
                    } = &action
                    {
                        skipped_provider_routes
                            .insert((*prov_source, provider.id.clone()), existing.clone());
                    }
                    conflicts.push(MigrationConflict {
                        source: action.source(),
                        source_path: action.source_path().to_path_buf(),
                        target_path: target_path.clone(),
                        key,
                        reason: existing.clone(),
                        will_overwrite: false,
                    });
                    if let MigrationAction::SaveCredential {
                        provider_id,
                        source,
                        source_path,
                        ..
                    } = &action
                    {
                        credential_notes.push(CredentialNote {
                            source: *source,
                            source_path: source_path.clone(),
                            provider_id: provider_id.clone(),
                            kind: CredentialNoteKind::ApiKeySkippedConflict,
                            message: "existing credential in auth.json preserved (pass --force to overwrite)".into(),
                            hint: None,
                        });
                    }
                }
                ActionDisposition::SkipIdentical => {}
            }

            actions.push(PlannedAction {
                action,
                disposition,
            });
        }
    }

    Ok(MigrationPlan {
        scope: opts.scope,
        force: opts.force,
        discovered_sources,
        actions,
        conflicts,
        unsupported,
        already_interoperable,
        credential_notes,
    })
}

fn read_toml_checked(path: &Path) -> Result<Option<toml::Table>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            anyhow::bail!("refusing to follow symlink at {}", path.display());
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("stat {}", path.display())),
    }
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    let table = toml::from_str(&raw)
        .map_err(|e| anyhow::anyhow!("{}", format_toml_error(path, &raw, e.span(), e.message())))?;
    Ok(Some(table))
}

fn evaluate_action(
    action: &MigrationAction,
    force: bool,
    user_cfg: Option<&toml::Table>,
    project_cfg: Option<&toml::Table>,
    models: Option<&toml::Table>,
    auth_store: &JsonFileCredentialStore,
    agents_md_written_in_run: &BTreeSet<PathBuf>,
) -> Result<ActionDisposition> {
    Ok(match action {
        MigrationAction::SetDefaultModel { scope, .. }
        | MigrationAction::SetReasoning { scope, .. }
        | MigrationAction::UpsertMcpServer { scope, .. } => toml_disposition(
            action,
            force,
            match scope {
                ActionScope::User => user_cfg,
                ActionScope::Project => project_cfg,
            },
        ),
        MigrationAction::UpsertProvider { .. } => toml_disposition(action, force, models),
        MigrationAction::SaveCredential {
            provider_id, token, ..
        } => credential_disposition(
            auth_store.preview(provider_id)?.as_ref(),
            token.expose_secret(),
            force,
        ),
        MigrationAction::MergeContextMarkdown {
            target_path,
            content,
            ..
        } => {
            if agents_md_written_in_run.contains(target_path) {
                // Multiple sources contributing to AGENTS.md in the same run append cleanly.
                return Ok(ActionDisposition::Apply);
            }
            match fs::symlink_metadata(target_path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => ActionDisposition::Apply,
                Err(e) => {
                    return Err(e).with_context(|| format!("stat {}", target_path.display()));
                }
                Ok(meta) if meta.file_type().is_symlink() => {
                    anyhow::bail!("refusing to follow symlink at {}", target_path.display());
                }
                Ok(_) => {
                    let existing = fs::read_to_string(target_path)
                        .with_context(|| format!("read existing {}", target_path.display()))?;
                    if existing.trim() == content.trim() || existing.contains(content.trim()) {
                        ActionDisposition::SkipIdentical
                    } else {
                        conflict_disposition(force, "existing AGENTS.md file".into())
                    }
                }
            }
        }
        MigrationAction::CopyCommandFile {
            source_path,
            target_path,
            ..
        } => match fs::symlink_metadata(target_path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => ActionDisposition::Apply,
            Err(e) => return Err(e).with_context(|| format!("stat {}", target_path.display())),
            Ok(meta) if meta.file_type().is_symlink() => {
                anyhow::bail!("refusing to follow symlink at {}", target_path.display());
            }
            Ok(_) => {
                let src = fs::read(source_path)
                    .with_context(|| format!("read command {}", source_path.display()))?;
                let dst = fs::read(target_path)
                    .with_context(|| format!("read existing command {}", target_path.display()))?;
                if src == dst {
                    ActionDisposition::SkipIdentical
                } else {
                    conflict_disposition(force, "existing command file".into())
                }
            }
        },
        MigrationAction::CopySkillDir { target_path, .. } => {
            match fs::symlink_metadata(target_path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => ActionDisposition::Apply,
                Err(e) => {
                    return Err(e).with_context(|| format!("stat {}", target_path.display()));
                }
                Ok(meta) if meta.file_type().is_symlink() => {
                    anyhow::bail!("refusing to follow symlink at {}", target_path.display());
                }
                Ok(_) => conflict_disposition(force, "existing skill entry".into()),
            }
        }
    })
}

fn credential_disposition(
    existing: Option<&AuthCredential>,
    token: &str,
    force: bool,
) -> ActionDisposition {
    match existing.filter(|c| c.signed_in()) {
        Some(c) if c.access_token() == token.trim() => ActionDisposition::SkipIdentical,
        Some(_) => conflict_disposition(force, "existing saved credential in auth.json".into()),
        None => ActionDisposition::Apply,
    }
}

fn toml_disposition(
    action: &MigrationAction,
    force: bool,
    table: Option<&toml::Table>,
) -> ActionDisposition {
    match action {
        MigrationAction::SetDefaultModel { scope, model, .. } => {
            let existing = table
                .and_then(|t| t.get("default_model"))
                .and_then(TV::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            match existing {
                None => ActionDisposition::Apply,
                Some(cur) if cur == model => ActionDisposition::SkipIdentical,
                // Starter default written by first_run_config_bootstrap is replaceable without --force.
                Some("hya/offline") if *scope == ActionScope::User => ActionDisposition::Apply,
                Some(cur) => {
                    conflict_disposition(force, format!("existing default_model = \"{cur}\""))
                }
            }
        }
        MigrationAction::SetReasoning { effort, .. } => {
            let existing = table
                .and_then(|t| t.get("reasoning"))
                .and_then(TV::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            match existing {
                None => ActionDisposition::Apply,
                Some(cur) if cur == effort => ActionDisposition::SkipIdentical,
                Some(cur) => conflict_disposition(force, format!("existing reasoning = \"{cur}\"")),
            }
        }
        MigrationAction::UpsertMcpServer { name, .. } => {
            let exists = table
                .and_then(|t| t.get("mcp"))
                .and_then(TV::as_table)
                .is_some_and(|m| m.contains_key(name));
            if exists {
                conflict_disposition(force, format!("existing [mcp.{name}] entry"))
            } else {
                ActionDisposition::Apply
            }
        }
        MigrationAction::UpsertProvider { provider, .. } => {
            let exists = table
                .and_then(|t| t.get("providers"))
                .and_then(TV::as_table)
                .is_some_and(|p| p.contains_key(&provider.id));
            if exists {
                conflict_disposition(force, format!("existing [providers.{}] entry", provider.id))
            } else {
                ActionDisposition::Apply
            }
        }
        _ => unreachable!("TOML actions only"),
    }
}

fn conflict_disposition(force: bool, existing: String) -> ActionDisposition {
    if force {
        ActionDisposition::Overwrite { existing }
    } else {
        ActionDisposition::SkipConflict { existing }
    }
}

/// Execute all applicable actions in `plan` (or return immediately when `opts.dry_run`).
pub(crate) fn execute_plan(
    ctx: &MigrationContext,
    mut plan: MigrationPlan,
    dry_run: bool,
) -> Result<MigrationReport> {
    if dry_run {
        let summary = plan.summary(0, 0);
        return Ok(MigrationReport {
            dry_run: true,
            plan,
            summary,
        });
    }

    let src_roots = migration_source_roots(ctx);

    let mut user_cfg_actions = Vec::new();
    let mut project_cfg_actions: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
    let mut provider_actions = Vec::new();
    let mut cred_actions = Vec::new();
    let mut agents_md_actions: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
    let mut file_actions = Vec::new();

    for (i, pa) in plan.actions.iter().enumerate() {
        if !pa.disposition.will_write() {
            continue;
        }
        validate_destination_read_only(ctx, &pa.action, &src_roots)?;
        match &pa.action {
            MigrationAction::SetDefaultModel {
                scope: ActionScope::User,
                ..
            }
            | MigrationAction::SetReasoning {
                scope: ActionScope::User,
                ..
            }
            | MigrationAction::UpsertMcpServer {
                scope: ActionScope::User,
                ..
            } => user_cfg_actions.push(i),
            MigrationAction::SetDefaultModel {
                scope: ActionScope::Project,
                target_path,
                ..
            }
            | MigrationAction::SetReasoning {
                scope: ActionScope::Project,
                target_path,
                ..
            }
            | MigrationAction::UpsertMcpServer {
                scope: ActionScope::Project,
                target_path,
                ..
            } => {
                project_cfg_actions
                    .entry(target_path.clone())
                    .or_default()
                    .push(i);
            }
            MigrationAction::UpsertProvider { .. } => provider_actions.push(i),
            MigrationAction::SaveCredential { .. } => cred_actions.push(i),
            MigrationAction::MergeContextMarkdown { target_path, .. } => {
                agents_md_actions
                    .entry(target_path.clone())
                    .or_default()
                    .push(i);
            }
            MigrationAction::CopyCommandFile { .. } | MigrationAction::CopySkillDir { .. } => {
                file_actions.push(i);
            }
        }
    }

    // Preflight all affected destination TOML targets before performing any writes.
    if !user_cfg_actions.is_empty() {
        let _ = read_toml_checked(&ctx.config_file)?;
    }
    for proj_cfg in project_cfg_actions.keys() {
        let _ = read_toml_checked(proj_cfg)?;
    }
    if !provider_actions.is_empty() {
        let _ = read_toml_checked(&ctx.models_file)?;
    }

    if !user_cfg_actions.is_empty() {
        let pinned =
            ensure_target_parent_pinned(ctx, ActionScope::User, &ctx.config_file, &src_roots)?;
        apply_user_config(&pinned, &user_cfg_actions, &mut plan)?;
    }

    for (proj_cfg, acts) in &project_cfg_actions {
        let pinned = ensure_target_parent_pinned(ctx, ActionScope::Project, proj_cfg, &src_roots)?;
        apply_project_config(&ctx.config_file, &pinned, acts, &mut plan)?;
    }

    if !provider_actions.is_empty() || !cred_actions.is_empty() {
        apply_models_and_credentials(ctx, &provider_actions, &cred_actions, &src_roots, &mut plan)?;
    }

    for (target, acts) in &agents_md_actions {
        let scope = plan.actions[acts[0]].action.scope();
        let pinned = ensure_target_parent_pinned(ctx, scope, target, &src_roots)?;
        apply_agents_md(&pinned, acts, &mut plan)?;
    }

    for i in file_actions {
        let scope = plan.actions[i].action.scope();
        match &plan.actions[i].action {
            MigrationAction::CopyCommandFile {
                source_path,
                target_path,
                ..
            } => {
                let source_path = source_path.clone();
                let target_path = target_path.clone();
                let cmd_root = match scope {
                    ActionScope::User => ctx.user_commands_dir(),
                    ActionScope::Project => ctx
                        .project_commands_dir()
                        .context("missing project commands directory")?,
                };
                let rel = target_path
                    .strip_prefix(&cmd_root)
                    .with_context(|| format!("command target escapes {}", cmd_root.display()))?;
                ensure!(
                    is_safe_relative_path(rel),
                    "unsafe command target path {}",
                    target_path.display()
                );
                let pinned = ensure_target_parent_pinned(ctx, scope, &target_path, &src_roots)?;
                apply_command_file(&source_path, &pinned, i, &mut plan)?;
            }
            MigrationAction::CopySkillDir {
                source_path,
                target_path,
                ..
            } => {
                let source_path = source_path.clone();
                let target_path = target_path.clone();
                let skill_root = match scope {
                    ActionScope::User => ctx.user_skills_dir(),
                    ActionScope::Project => ctx
                        .project_skills_dir()
                        .context("missing project skills directory")?,
                };
                let rel = target_path
                    .strip_prefix(&skill_root)
                    .with_context(|| format!("skill target escapes {}", skill_root.display()))?;
                ensure!(
                    is_safe_relative_path(rel),
                    "unsafe skill target path {}",
                    target_path.display()
                );
                let pinned = ensure_target_parent_pinned(ctx, scope, &target_path, &src_roots)?;
                apply_skill_entry(&source_path, &pinned, i, &mut plan)?;
            }
            _ => {}
        }
    }

    let mut summary = plan.summary(0, 0);
    summary.applied = summary.to_apply;
    summary.overwritten = summary.to_overwrite;
    Ok(MigrationReport {
        dry_run: false,
        plan,
        summary,
    })
}

fn apply_user_config(
    target: &PinnedTarget,
    actions: &[usize],
    plan: &mut MigrationPlan,
) -> Result<()> {
    let _lock = target.lock()?;
    target.ensure_leaf_not_symlink()?;
    let existing = target.read_string_opt()?;
    if let Some(raw) = existing.as_deref() {
        let _: toml::Table = toml::from_str(raw).map_err(|e| {
            anyhow::anyhow!(
                "{}",
                format_toml_error(&target.display_path, raw, e.span(), e.message())
            )
        })?;
    }
    let mut doc = config::parse_user_config_document(&target.display_path, existing)?;
    if !apply_config_actions_to_doc(&target.display_path, &mut doc, actions, plan)? {
        return Ok(());
    }
    let rendered =
        config::validate_user_config_document(&doc).map_err(|e| anyhow::anyhow!("{e}"))?;
    target
        .atomic_replace_bytes(rendered.as_bytes())
        .with_context(|| format!("write {}", target.display_path.display()))?;
    Ok(())
}

fn apply_project_config(
    base_cfg: &Path,
    target: &PinnedTarget,
    actions: &[usize],
    plan: &mut MigrationPlan,
) -> Result<()> {
    let _lock = target.lock()?;
    target.ensure_leaf_not_symlink()?;
    let raw = target
        .read_string_opt()?
        .unwrap_or_else(|| "# Project configuration for Hya\n".to_owned());
    let mut doc: DocumentMut = raw.parse().map_err(|e: toml_edit::TomlError| {
        anyhow::anyhow!(
            "{}",
            format_toml_error(&target.display_path, &raw, e.span(), e.message())
        )
    })?;
    if !apply_config_actions_to_doc(&target.display_path, &mut doc, actions, plan)? {
        return Ok(());
    }
    let rendered = doc.to_string();
    let parsed: toml::Table = toml::from_str(&rendered).map_err(|e| {
        anyhow::anyhow!(
            "{}",
            format_toml_error(&target.display_path, &rendered, e.span(), e.message())
        )
    })?;
    config::validate_project(base_cfg, &parsed)
        .with_context(|| format!("validate project config {}", target.display_path.display()))?;
    if let Some(mcp_val) = parsed.get("mcp") {
        let map: BTreeMap<String, McpServerConfig> = mcp_val
            .clone()
            .try_into()
            .with_context(|| format!("validate [mcp] in {}", target.display_path.display()))?;
        for id in map.keys() {
            ensure!(
                valid_server_name(id),
                "invalid MCP server name `{id}` in {}",
                target.display_path.display()
            );
        }
    }
    target
        .atomic_replace_bytes(rendered.as_bytes())
        .with_context(|| format!("write {}", target.display_path.display()))?;
    Ok(())
}

fn apply_config_actions_to_doc(
    path: &Path,
    doc: &mut DocumentMut,
    actions: &[usize],
    plan: &mut MigrationPlan,
) -> Result<bool> {
    let rendered = doc.to_string();
    let latest = toml::from_str(&rendered).map_err(|e| {
        anyhow::anyhow!(
            "{}",
            format_toml_error(path, &rendered, e.span(), e.message())
        )
    })?;
    let mut dirty = false;
    for &i in actions {
        if !recheck_toml(plan, i, &latest) {
            continue;
        }
        dirty = true;
        match &plan.actions[i].action {
            MigrationAction::SetDefaultModel { model, .. } => {
                set_value(doc.as_table_mut(), "default_model", model.as_str());
            }
            MigrationAction::SetReasoning { effort, .. } => {
                set_value(doc.as_table_mut(), "reasoning", effort.as_str());
            }
            MigrationAction::UpsertMcpServer { name, config, .. } => {
                let mcp = table_at(doc.as_table_mut(), "mcp")?;
                mcp.remove(name);
                let mut tbl = Table::new();
                write_mcp_table(&mut tbl, config);
                mcp.insert(name, Item::Table(tbl));
            }
            _ => {}
        }
    }
    Ok(dirty)
}

fn write_mcp_table(tbl: &mut Table, cfg: &MigratedMcpServer) {
    if !cfg.command.is_empty() {
        let mut arr = Array::new();
        for arg in &cfg.command {
            arr.push(arg.as_str());
        }
        tbl.insert("command", value(arr));
    }
    if let Some(url) = &cfg.url {
        tbl.insert("url", value(url.as_str()));
    }
    if let Some(transport) = &cfg.transport {
        tbl.insert("transport", value(transport.as_str()));
    }
    if !cfg.env.is_empty() {
        let mut inline = InlineTable::new();
        for (k, v) in &cfg.env {
            inline.insert(k.as_str(), Value::from(v.as_str()));
        }
        tbl.insert("env", Item::Value(Value::InlineTable(inline)));
    }
    if let Some(enabled) = cfg.enabled {
        tbl.insert("enabled", value(enabled));
    }
    if let Some(timeout_ms) = cfg.timeout_ms
        && let Ok(ms) = i64::try_from(timeout_ms)
    {
        tbl.insert("timeout_ms", value(ms));
    }
    if let Some(desc) = &cfg.description {
        tbl.insert("description", value(desc.as_str()));
    }
}

fn auth_store_files_exist(auth_file: &Path) -> bool {
    let regs = auth_file.with_file_name("auth-registrations.json");
    fs::symlink_metadata(auth_file).is_ok() || fs::symlink_metadata(regs).is_ok()
}

fn apply_models_and_credentials(
    ctx: &MigrationContext,
    provider_actions: &[usize],
    cred_actions: &[usize],
    src_roots: &[PathBuf],
    plan: &mut MigrationPlan,
) -> Result<()> {
    // Hold the models.toml lock across both provider route updates and associated
    // auth.json credential updates/removals so a replaced endpoint never observes
    // credentials belonging to a different route.
    let _models_lock = if !provider_actions.is_empty() {
        let models_target =
            ensure_target_parent_pinned(ctx, ActionScope::User, &ctx.models_file, src_roots)?;
        let lock = models_target.lock()?;
        models_target.ensure_leaf_not_symlink()?;

        let existing = models_target.read_string_opt()?;
        if let Some(raw) = existing.as_deref() {
            let _: toml::Table = toml::from_str(raw).map_err(|e| {
                anyhow::anyhow!(
                    "{}",
                    format_toml_error(&ctx.models_file, raw, e.span(), e.message())
                )
            })?;
        }
        let mut doc = config::parse_models_document(&ctx.models_file, existing)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let rendered_before = doc.to_string();
        let latest: toml::Table = toml::from_str(&rendered_before).map_err(|e| {
            anyhow::anyhow!(
                "{}",
                format_toml_error(&ctx.models_file, &rendered_before, e.span(), e.message())
            )
        })?;

        let mut dirty = false;
        let mut replaced_provider_ids: Vec<String> = Vec::new();
        let providers = table_at(doc.as_table_mut(), "providers")?;
        for &i in provider_actions {
            if !recheck_toml(plan, i, &latest) {
                continue;
            }
            dirty = true;
            if let MigrationAction::UpsertProvider { provider, .. } = &plan.actions[i].action {
                let existing_in_models = latest
                    .get("providers")
                    .and_then(TV::as_table)
                    .is_some_and(|p| p.contains_key(&provider.id));
                let redirected_preset = plan.force
                    && config::provider_preset(&provider.id).is_some_and(
                        |(preset_kind, preset_url, _)| {
                            provider.kind != preset_kind
                                || provider
                                    .base_url
                                    .as_deref()
                                    .map(|u| u.trim().trim_end_matches('/'))
                                    != Some(preset_url.trim_end_matches('/'))
                        },
                    );
                if existing_in_models || redirected_preset {
                    replaced_provider_ids.push(provider.id.clone());
                }
                write_provider_entry(providers, provider)?;
            }
        }

        let validated_models = if dirty {
            Some(config::validate_models_document(&doc).map_err(|e| anyhow::anyhow!("{e}"))?)
        } else {
            None
        };

        // Remove stale auth.json credentials for force-replaced providers BEFORE writing
        // the new endpoint to models.toml, unless the incoming route explicitly supplied
        // the identical credential (SkipIdentical). If the incoming route supplies a new
        // credential (in `cred_actions`), removing the old one first prevents any window
        // where the old token binds to the new endpoint or vice versa.
        let creds_to_clear: Vec<&str> = replaced_provider_ids
            .iter()
            .map(String::as_str)
            .filter(|id| {
                !plan.actions.iter().any(|pa| {
                    matches!(
                        &pa.action,
                        MigrationAction::SaveCredential { provider_id, .. } if provider_id == id
                    ) && matches!(pa.disposition, ActionDisposition::SkipIdentical)
                })
            })
            .collect();
        if !creds_to_clear.is_empty() && auth_store_files_exist(&ctx.auth_file) {
            let _auth_pin =
                ensure_target_parent_pinned(ctx, ActionScope::User, &ctx.auth_file, src_roots)?;
            let store = JsonFileCredentialStore::new(ctx.auth_file.clone());
            for id in creds_to_clear {
                store
                    .remove(id)
                    .with_context(|| format!("remove stale credential for `{id}`"))?;
            }
        }

        if let Some(rendered) = validated_models {
            models_target
                .atomic_replace_bytes(rendered.as_bytes())
                .with_context(|| format!("write {}", ctx.models_file.display()))?;
        }
        Some(lock)
    } else {
        None
    };

    if !cred_actions.is_empty() {
        let _auth_pin =
            ensure_target_parent_pinned(ctx, ActionScope::User, &ctx.auth_file, src_roots)?;
        apply_credentials(&ctx.auth_file, cred_actions, plan)?;
    }

    drop(_models_lock);
    Ok(())
}

fn write_provider_entry(
    providers: &mut dyn toml_edit::TableLike,
    provider: &MigratedProvider,
) -> Result<()> {
    // Replace the table wholesale (preserving leading comments/decor) so a forced
    // endpoint replacement never retains stale `api_key`, `headers`, `compat`, or
    // per-model overrides from the previous route.
    let prev_decor = providers
        .remove(&provider.id)
        .and_then(|item| item.into_table().ok())
        .map(|tbl| tbl.decor().clone());
    let mut tbl = Table::new();
    if let Some(decor) = prev_decor {
        *tbl.decor_mut() = decor;
    }
    set_value(&mut tbl, "kind", provider.kind.as_str());
    if let Some(url) = &provider.base_url {
        set_value(&mut tbl, "base_url", url.as_str());
    }
    if let Some(key_ref) = &provider.api_key_ref {
        set_value(&mut tbl, "api_key", key_ref.as_str());
    }
    let safe_headers: Vec<(&String, &String)> = provider
        .headers
        .iter()
        .filter(|(k, v)| is_hya_secret_ref(v) || is_allowed_literal_header_name(k))
        .collect();
    if !safe_headers.is_empty() {
        let mut inline = InlineTable::new();
        for (k, v) in safe_headers {
            inline.insert(k.as_str(), Value::from(v.as_str()));
        }
        tbl.insert("headers", Item::Value(Value::InlineTable(inline)));
    }
    let mut arr = Array::new();
    for m in &provider.models {
        arr.push(model_entry_value(m));
    }
    tbl.insert("models", value(arr));
    providers.insert(&provider.id, Item::Table(tbl));
    Ok(())
}

fn model_entry_value(m: &MigratedModelEntry) -> Value {
    if m.display_name.is_none()
        && m.context_limit.is_none()
        && m.output_limit.is_none()
        && m.reasoning.is_none()
    {
        return Value::from(m.id.as_str());
    }
    let mut t = InlineTable::new();
    t.insert("id", Value::from(m.id.as_str()));
    if let Some(name) = &m.display_name {
        t.insert("name", Value::from(name.as_str()));
    }
    if let Some(r) = m.reasoning {
        t.insert("reasoning", Value::from(r));
    }
    if m.context_limit.is_some() || m.output_limit.is_some() {
        let mut lim = InlineTable::new();
        if let Some(c) = m.context_limit {
            lim.insert("context", Value::from(i64::from(c)));
        }
        if let Some(o) = m.output_limit {
            lim.insert("output", Value::from(i64::from(o)));
        }
        t.insert("limit", Value::InlineTable(lim));
    }
    Value::InlineTable(t)
}

fn recheck_toml(plan: &mut MigrationPlan, i: usize, latest: &toml::Table) -> bool {
    if plan.force {
        return true;
    }
    let disposition = toml_disposition(&plan.actions[i].action, false, Some(latest));
    record_recheck(plan, i, disposition)
}

fn record_recheck(plan: &mut MigrationPlan, i: usize, disposition: ActionDisposition) -> bool {
    if disposition.will_write() {
        return true;
    }
    let pa = &mut plan.actions[i];
    let action = &pa.action;
    if let MigrationAction::SaveCredential { provider_id, .. } = action {
        plan.credential_notes.retain(|n| {
            !(n.kind == CredentialNoteKind::ApiKeyImported
                && n.provider_id == *provider_id
                && n.source == action.source()
                && n.source_path == action.source_path())
        });
        if let ActionDisposition::SkipConflict { existing } = &disposition {
            plan.credential_notes.push(CredentialNote {
                source: action.source(),
                source_path: action.source_path().into(),
                provider_id: provider_id.clone(),
                kind: CredentialNoteKind::ApiKeySkippedConflict,
                message: existing.clone(),
                hint: None,
            });
        }
    }
    if let ActionDisposition::SkipConflict { existing } = &disposition {
        plan.conflicts.push(MigrationConflict {
            source: action.source(),
            source_path: action.source_path().into(),
            target_path: action.target_path().into(),
            key: action.conflict_key(),
            reason: existing.clone(),
            will_overwrite: false,
        });
    }
    pa.disposition = disposition;
    false
}

fn skipped_provider_conflict_reason(
    plan: &MigrationPlan,
    source: SourceKind,
    provider_id: &str,
) -> Option<String> {
    plan.actions.iter().find_map(|pa| {
        if let MigrationAction::UpsertProvider {
            source: prov_src,
            provider,
            ..
        } = &pa.action
            && *prov_src == source
            && provider.id == provider_id
            && let ActionDisposition::SkipConflict { existing } = &pa.disposition
        {
            return Some(format!(
                "associated provider `[providers.{provider_id}]` skipped ({existing})"
            ));
        }
        None
    })
}

fn apply_credentials(auth_file: &Path, actions: &[usize], plan: &mut MigrationPlan) -> Result<()> {
    ensure_not_symlink(auth_file)?;
    let store = JsonFileCredentialStore::new(auth_file.to_path_buf());
    for &i in actions {
        let (cred_source, provider_id, token_str, requires_provider_route) =
            match &plan.actions[i].action {
                MigrationAction::SaveCredential {
                    source,
                    provider_id,
                    token,
                    requires_provider_route,
                    ..
                } => (
                    *source,
                    provider_id.clone(),
                    token.expose_secret().trim().to_owned(),
                    *requires_provider_route,
                ),
                _ => continue,
            };

        if let Some(reason) = skipped_provider_conflict_reason(plan, cred_source, &provider_id) {
            record_recheck(
                plan,
                i,
                ActionDisposition::SkipConflict { existing: reason },
            );
            continue;
        }
        if requires_provider_route {
            let route_applied = plan.actions.iter().any(|pa| {
                matches!(
                    &pa.action,
                    MigrationAction::UpsertProvider { source, provider, .. }
                        if *source == cred_source && provider.id == provider_id
                ) && pa.disposition.will_write()
            });
            if !route_applied {
                record_recheck(
                    plan,
                    i,
                    ActionDisposition::SkipConflict {
                        existing: format!(
                            "associated provider `[providers.{provider_id}]` was not applied"
                        ),
                    },
                );
                continue;
            }
        }

        let mut disposition = ActionDisposition::Apply;
        store
            .save_if(
                &provider_id,
                &AuthCredential::Api {
                    token: token_str.clone(),
                },
                |existing| {
                    if !plan.force {
                        disposition = credential_disposition(existing, &token_str, false);
                    }
                    disposition.will_write()
                },
            )
            .with_context(|| format!("save credential for `{provider_id}`"))?;
        record_recheck(plan, i, disposition);
    }
    Ok(())
}

fn apply_agents_md(target: &PinnedTarget, acts: &[usize], plan: &mut MigrationPlan) -> Result<()> {
    let mut combined = String::new();
    for (idx, &i) in acts.iter().enumerate() {
        let MigrationAction::MergeContextMarkdown {
            source_label,
            content,
            ..
        } = &plan.actions[i].action
        else {
            continue;
        };
        let trimmed = content.trim();
        if trimmed.is_empty() {
            continue;
        }
        if idx == 0 {
            combined.push_str(trimmed);
            combined.push('\n');
        } else {
            combined.push_str(&format!("\n<!-- Imported from {source_label} -->\n\n"));
            combined.push_str(trimmed);
            combined.push('\n');
        }
    }
    if combined.is_empty() {
        return Ok(());
    }

    let _lock = target.lock()?;
    target.ensure_leaf_not_symlink()?;

    if !plan.force {
        match target.write_new_exclusive(combined.as_bytes()) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let existing = target
                    .read_string_opt()?
                    .with_context(|| format!("read existing {}", target.display_path.display()))?;
                let disp =
                    if existing.trim() == combined.trim() || existing.contains(combined.trim()) {
                        ActionDisposition::SkipIdentical
                    } else {
                        ActionDisposition::SkipConflict {
                            existing: "existing AGENTS.md file".into(),
                        }
                    };
                for &i in acts {
                    record_recheck(plan, i, disp.clone());
                }
                return Ok(());
            }
            Err(e) => {
                return Err(e).with_context(|| format!("write {}", target.display_path.display()));
            }
        }
    }

    target
        .atomic_replace_bytes(combined.as_bytes())
        .with_context(|| format!("write {}", target.display_path.display()))?;
    Ok(())
}

fn apply_command_file(
    source_path: &Path,
    target: &PinnedTarget,
    action_idx: usize,
    plan: &mut MigrationPlan,
) -> Result<()> {
    let body =
        fs::read(source_path).with_context(|| format!("read command {}", source_path.display()))?;
    let _lock = target.lock()?;
    target.ensure_leaf_not_symlink()?;

    if !plan.force {
        match target.write_new_exclusive(&body) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let existing = target.read_bytes_opt()?.with_context(|| {
                    format!("read existing command {}", target.display_path.display())
                })?;
                let disp = if existing == body {
                    ActionDisposition::SkipIdentical
                } else {
                    ActionDisposition::SkipConflict {
                        existing: "existing command file".into(),
                    }
                };
                record_recheck(plan, action_idx, disp);
                return Ok(());
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("write command {}", target.display_path.display()));
            }
        }
    }

    target
        .atomic_replace_bytes(&body)
        .with_context(|| format!("write command {}", target.display_path.display()))?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SkillInstallOutcome {
    Installed,
    AlreadyExists,
}

fn apply_skill_entry(
    src: &Path,
    target: &PinnedTarget,
    action_idx: usize,
    plan: &mut MigrationPlan,
) -> Result<()> {
    let _lock = target.lock()?;
    target.ensure_leaf_not_symlink()?;

    match copy_skill_entry_pinned(src, target, plan.force)? {
        SkillInstallOutcome::Installed => Ok(()),
        SkillInstallOutcome::AlreadyExists => {
            record_recheck(
                plan,
                action_idx,
                ActionDisposition::SkipConflict {
                    existing: "existing skill entry".into(),
                },
            );
            Ok(())
        }
    }
}

#[cfg(test)]
fn copy_skill_entry(src: &Path, dst: &Path) -> Result<()> {
    let pinned = pin_target_direct(dst)?;
    let _ = copy_skill_entry_pinned(src, &pinned, true)?;
    Ok(())
}

#[cfg(unix)]
fn copy_skill_entry_pinned(
    src: &Path,
    target: &PinnedTarget,
    force: bool,
) -> Result<SkillInstallOutcome> {
    let canon_src = src
        .canonicalize()
        .with_context(|| format!("resolve skill source {}", src.display()))?;
    ensure_dir_fd_not_inside(&target.parent_fd, &canon_src)?;
    target.ensure_leaf_not_symlink()?;

    if !force {
        if canon_src.is_file() {
            let (data, mode) = read_skill_file(&canon_src)?;
            let written = write_new_file_exclusive_at(&target.parent_fd, &target.leaf, &data, mode);
            return match written {
                Ok(()) => Ok(SkillInstallOutcome::Installed),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    Ok(SkillInstallOutcome::AlreadyExists)
                }
                Err(e) => Err(e.into()),
            };
        }

        // Fast-check existence via pinned parent_fd (no symlink follow) before staging,
        // without relying on this check for correctness.
        match lstat_at(&target.parent_fd, &target.leaf) {
            Ok(st) if is_symlink_stat(&st) => {
                anyhow::bail!(
                    "refusing to follow symlink at {}",
                    target.display_path.display()
                );
            }
            Ok(_) => return Ok(SkillInstallOutcome::AlreadyExists),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| format!("stat {}", target.display_path.display()));
            }
        }

        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let stage = StageDirAt::create_in(&target.parent_fd)?;
            mkdirat_checked(&stage.fd, c"new", 0o755)?;
            let new_fd = openat_dir_nofollow(&stage.fd, c"new")?;
            copy_dir_bounded_exclusive_at(&canon_src, &canon_src, &new_fd)?;
            drop(new_fd);
            match rename_noreplace_at(&stage.fd, c"new", &target.parent_fd, &target.leaf) {
                Ok(()) => return Ok(SkillInstallOutcome::Installed),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Ok(SkillInstallOutcome::AlreadyExists);
                }
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::ENOSYS | libc::EINVAL | libc::ENOTSUP)
                    ) =>
                {
                    drop(stage);
                    // Fall through to atomic mkdir + exclusive file population below.
                }
                Err(e) => return Err(e.into()),
            }
        }

        return install_dir_skill_exclusive_via_mkdir_at(
            &canon_src,
            &target.parent_fd,
            &target.leaf,
        );
    }

    // Forced replacement: stage first inside the pinned parent directory, back up any
    // existing entry via renameat, install the new entry, and restore on error.
    let stage = StageDirAt::create_in(&target.parent_fd)?;
    if canon_src.is_file() {
        let (data, mode) = read_skill_file(&canon_src)?;
        write_new_file_exclusive_at(&stage.fd, c"new", &data, mode)?;
    } else {
        mkdirat_checked(&stage.fd, c"new", 0o755)?;
        let new_fd = openat_dir_nofollow(&stage.fd, c"new")?;
        copy_dir_bounded_exclusive_at(&canon_src, &canon_src, &new_fd)?;
    }

    let backed_up = match renameat_checked(&target.parent_fd, &target.leaf, &stage.fd, c"old") {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    if let Err(e) = renameat_checked(&stage.fd, c"new", &target.parent_fd, &target.leaf) {
        if backed_up
            && let Err(restore) =
                renameat_checked(&stage.fd, c"old", &target.parent_fd, &target.leaf)
        {
            let saved_name = stage.keep();
            let saved_path = target
                .display_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(saved_name)
                .join("old");
            anyhow::bail!(
                "install skill: {e}; restore: {restore}; original preserved at {}",
                saved_path.display()
            );
        }
        return Err(e.into());
    }
    Ok(SkillInstallOutcome::Installed)
}

#[cfg(unix)]
fn install_dir_skill_exclusive_via_mkdir_at(
    canon_src: &Path,
    parent_fd: &OwnedFd,
    leaf: &CStr,
) -> Result<SkillInstallOutcome> {
    match mkdirat_checked(parent_fd, leaf, 0o755) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Ok(SkillInstallOutcome::AlreadyExists);
        }
        Err(e) => return Err(e.into()),
    }
    let res = (|| -> Result<()> {
        let dst_fd = openat_dir_nofollow(parent_fd, leaf)?;
        copy_dir_bounded_exclusive_at(canon_src, canon_src, &dst_fd)
    })();
    if let Err(err) = res {
        let _ = remove_tree_at(parent_fd, leaf);
        return Err(err);
    }
    Ok(SkillInstallOutcome::Installed)
}

#[cfg(unix)]
fn copy_dir_bounded_exclusive_at(boundary: &Path, src: &Path, dst_fd: &OwnedFd) -> Result<()> {
    for entry in fs::read_dir(src).with_context(|| format!("read {}", src.display()))? {
        let entry = entry?;
        let path = entry.path();
        let ft = entry.file_type()?;
        let canon = path.canonicalize()?;
        if !canon.starts_with(boundary) {
            continue;
        }
        let name_os = entry.file_name();
        let c_name = single_component_cstring(&name_os)?;
        if canon.is_dir() {
            ensure!(
                !ft.is_symlink(),
                "directory symlink in skill: {}",
                path.display()
            );
            mkdirat_checked(dst_fd, &c_name, 0o755)
                .with_context(|| format!("create skill directory {}", path.display()))?;
            let child_fd = openat_dir_nofollow(dst_fd, &c_name)
                .with_context(|| format!("open skill directory {}", path.display()))?;
            copy_dir_bounded_exclusive_at(boundary, &canon, &child_fd)?;
        } else if canon.is_file() {
            let (bytes, mode) = read_skill_file(&canon)?;
            write_new_file_exclusive_at(dst_fd, &c_name, &bytes, mode)
                .with_context(|| format!("write skill file {}", path.display()))?;
        }
    }
    Ok(())
}

/// Reads a skill file and its permission bits (without setuid/setgid/sticky) from one handle.
#[cfg(unix)]
fn read_skill_file(path: &Path) -> Result<(Vec<u8>, u32)> {
    let read = || -> std::io::Result<_> {
        let mut file = fs::File::open(path)?;
        let mode = file.metadata()?.mode() & 0o777;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok((bytes, mode))
    };
    read().with_context(|| format!("read skill file {}", path.display()))
}

#[cfg(not(unix))]
fn copy_skill_entry_pinned(
    src: &Path,
    target: &PinnedTarget,
    force: bool,
) -> Result<SkillInstallOutcome> {
    let dst = &target.display_path;
    let canon_src = src
        .canonicalize()
        .with_context(|| format!("resolve skill source {}", src.display()))?;
    let parent = dst.parent().context("missing skill parent")?;
    ensure_not_symlink(parent)?;
    ensure!(
        !parent.canonicalize()?.starts_with(&canon_src),
        "skill destination inside source"
    );
    ensure_not_symlink(dst)?;

    if !force {
        if canon_src.is_file() {
            let data = fs::read(&canon_src)
                .with_context(|| format!("read skill file {}", canon_src.display()))?;
            return match write_new_file_exclusive(dst, &data) {
                Ok(()) => Ok(SkillInstallOutcome::Installed),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    Ok(SkillInstallOutcome::AlreadyExists)
                }
                Err(e) => Err(e.into()),
            };
        }
        return install_dir_skill_exclusive_via_mkdir_path(&canon_src, dst);
    }

    let stage = tempfile::tempdir_in(parent)?;
    let new = stage.path().join("new");
    if canon_src.is_file() {
        fs::copy(&canon_src, &new)?;
    } else {
        fs::create_dir(&new)?;
        copy_dir_bounded_exclusive_path(&canon_src, &canon_src, &new)?;
    }

    let old = stage.path().join("old");
    let backed_up = match fs::rename(dst, &old) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    if let Err(e) = fs::rename(&new, dst) {
        if backed_up && let Err(restore) = fs::rename(&old, dst) {
            let saved = stage.keep().join("old");
            anyhow::bail!(
                "install skill: {e}; restore: {restore}; original preserved at {}",
                saved.display()
            );
        }
        return Err(e.into());
    }
    Ok(SkillInstallOutcome::Installed)
}

#[cfg(not(unix))]
fn install_dir_skill_exclusive_via_mkdir_path(
    canon_src: &Path,
    dst: &Path,
) -> Result<SkillInstallOutcome> {
    match fs::create_dir(dst) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Ok(SkillInstallOutcome::AlreadyExists);
        }
        Err(e) => return Err(e.into()),
    }
    if let Err(err) = copy_dir_bounded_exclusive_path(canon_src, canon_src, dst) {
        let _ = fs::remove_dir_all(dst);
        return Err(err);
    }
    Ok(SkillInstallOutcome::Installed)
}

#[cfg(not(unix))]
fn copy_dir_bounded_exclusive_path(boundary: &Path, src: &Path, dst: &Path) -> Result<()> {
    for entry in fs::read_dir(src).with_context(|| format!("read {}", src.display()))? {
        let entry = entry?;
        let path = entry.path();
        let ft = entry.file_type()?;
        let canon = path.canonicalize()?;
        if !canon.starts_with(boundary) {
            continue;
        }
        let target = dst.join(entry.file_name());
        if canon.is_dir() {
            ensure!(
                !ft.is_symlink(),
                "directory symlink in skill: {}",
                path.display()
            );
            fs::create_dir(&target).with_context(|| format!("create {}", target.display()))?;
            copy_dir_bounded_exclusive_path(boundary, &canon, &target)?;
        } else if canon.is_file() {
            let bytes =
                fs::read(&canon).with_context(|| format!("read skill file {}", canon.display()))?;
            write_new_file_exclusive(&target, &bytes)
                .with_context(|| format!("write {}", target.display()))?;
        }
    }
    Ok(())
}

fn migration_source_roots(ctx: &MigrationContext) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(d) = ctx.claude_dir() {
        candidates.push(d);
    }
    if let Some(d) = ctx.codex_dir() {
        candidates.push(d);
    }
    if let Some(d) = ctx.pi_agent_dir() {
        candidates.push(d);
    }
    if let Some(proj) = &ctx.project_dir {
        candidates.push(proj.join(".claude"));
        candidates.push(proj.join(".codex"));
        candidates.push(proj.join(".pi"));
    }
    let mut roots = Vec::new();
    for c in candidates {
        if let Ok(canon) = c.canonicalize() {
            roots.push(canon);
        }
    }
    roots.sort();
    roots.dedup();
    roots
}

fn action_base_dir(ctx: &MigrationContext, scope: ActionScope) -> Option<PathBuf> {
    match scope {
        ActionScope::User => Some(ctx.config_dir.clone()),
        ActionScope::Project => ctx.project_dir.clone(),
    }
}

fn resolve_logical_path(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut cur = abs.as_path();
    let mut tail = Vec::new();
    loop {
        match cur.canonicalize() {
            Ok(mut base) => {
                for comp in tail.into_iter().rev() {
                    base.push(comp);
                }
                return Ok(base);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = cur.file_name() else {
                    return Ok(abs);
                };
                tail.push(name.to_os_string());
                let Some(parent) = cur.parent() else {
                    return Ok(abs);
                };
                cur = parent;
            }
            Err(e) => return Err(e).with_context(|| format!("resolve {}", cur.display())),
        }
    }
}

fn ensure_not_symlink(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            anyhow::bail!("refusing to follow symlink at {}", path.display());
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("stat {}", path.display())),
    }
}

fn check_no_source_overlap(
    target: &Path,
    source_file: Option<&Path>,
    is_dir_target: bool,
    src_roots: &[PathBuf],
) -> Result<()> {
    let resolved = resolve_logical_path(target)?;
    for sr in src_roots {
        ensure!(
            !resolved.starts_with(sr),
            "destination {} resolves inside migration source {}",
            target.display(),
            sr.display()
        );
        if is_dir_target {
            ensure!(
                !sr.starts_with(&resolved),
                "destination {} overlaps migration source {}",
                target.display(),
                sr.display()
            );
        }
    }
    if let Some(sf) = source_file
        && let Ok(canon_sf) = sf.canonicalize()
    {
        ensure!(
            resolved != canon_sf,
            "destination {} resolves to migration source file {}",
            target.display(),
            sf.display()
        );
    }
    Ok(())
}

fn validate_destination_read_only(
    ctx: &MigrationContext,
    action: &MigrationAction,
    src_roots: &[PathBuf],
) -> Result<()> {
    let target = action.target_path();
    let is_dir_target = matches!(action, MigrationAction::CopySkillDir { .. });
    if let Some(base) = action_base_dir(ctx, action.scope())
        && let Ok(rel) = target.strip_prefix(&base)
    {
        let mut cur = base;
        for comp in rel.components() {
            ensure!(
                matches!(comp, Component::Normal(_)),
                "invalid path component in destination {}",
                target.display()
            );
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    anyhow::bail!("refusing to follow symlink at {}", cur.display());
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e).with_context(|| format!("stat {}", cur.display())),
            }
        }
    } else {
        if let Some(parent) = target.parent() {
            ensure_not_symlink(parent)?;
        }
        ensure_not_symlink(target)?;
    }

    check_no_source_overlap(target, Some(action.source_path()), is_dir_target, src_roots)?;
    Ok(())
}

struct PinnedTarget {
    display_path: PathBuf,
    #[cfg(unix)]
    parent_fd: OwnedFd,
    #[cfg(unix)]
    leaf: CString,
}

impl PinnedTarget {
    fn lock(&self) -> Result<fs::File> {
        #[cfg(unix)]
        {
            let mut lock_bytes = Vec::with_capacity(self.leaf.as_bytes().len() + 6);
            lock_bytes.push(b'.');
            lock_bytes.extend_from_slice(self.leaf.as_bytes());
            lock_bytes.extend_from_slice(b".lock");
            let lock_name = CString::new(lock_bytes).context("invalid lock file name")?;
            // SAFETY: valid pinned parent_fd and NUL-terminated lock filename.
            let raw_fd = unsafe {
                libc::openat(
                    self.parent_fd.as_raw_fd(),
                    lock_name.as_ptr(),
                    libc::O_RDWR | libc::O_CREAT | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    0o600,
                )
            };
            if raw_fd < 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ELOOP) {
                    anyhow::bail!(
                        "refusing to follow symlink at lock file for {}",
                        self.display_path.display()
                    );
                }
                return Err(err)
                    .with_context(|| format!("open lock for {}", self.display_path.display()));
            }
            // SAFETY: raw_fd is a newly opened, owned descriptor.
            let file = unsafe { fs::File::from_raw_fd(raw_fd) };
            // SAFETY: valid open file descriptor.
            let rc = unsafe { libc::fchmod(file.as_raw_fd(), 0o600) };
            if rc != 0 {
                return Err(std::io::Error::last_os_error())
                    .with_context(|| format!("chmod lock for {}", self.display_path.display()));
            }
            file.lock()
                .with_context(|| format!("lock {}", self.display_path.display()))?;
            Ok(file)
        }
        #[cfg(not(unix))]
        {
            lock_for(&self.display_path)
        }
    }

    fn ensure_leaf_not_symlink(&self) -> Result<()> {
        #[cfg(unix)]
        {
            ensure_leaf_not_symlink_at(&self.parent_fd, &self.leaf, &self.display_path)
        }
        #[cfg(not(unix))]
        {
            ensure_not_symlink(&self.display_path)
        }
    }

    fn read_bytes_opt(&self) -> Result<Option<Vec<u8>>> {
        #[cfg(unix)]
        {
            let Some(mut file) =
                open_read_at_nofollow(&self.parent_fd, &self.leaf, &self.display_path)?
            else {
                return Ok(None);
            };
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)
                .with_context(|| format!("read {}", self.display_path.display()))?;
            Ok(Some(buf))
        }
        #[cfg(not(unix))]
        {
            ensure_not_symlink(&self.display_path)?;
            match fs::read(&self.display_path) {
                Ok(b) => Ok(Some(b)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e).with_context(|| format!("read {}", self.display_path.display())),
            }
        }
    }

    fn read_string_opt(&self) -> Result<Option<String>> {
        let Some(bytes) = self.read_bytes_opt()? else {
            return Ok(None);
        };
        let text = String::from_utf8(bytes)
            .with_context(|| format!("read {}", self.display_path.display()))?;
        Ok(Some(text))
    }

    fn write_new_exclusive(&self, body: &[u8]) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            write_new_file_exclusive_at(&self.parent_fd, &self.leaf, body, 0o666)
        }
        #[cfg(not(unix))]
        {
            write_new_file_exclusive(&self.display_path, body)
        }
    }

    fn atomic_replace_bytes(&self, body: &[u8]) -> Result<()> {
        #[cfg(unix)]
        {
            atomic_replace_bytes_at(&self.parent_fd, &self.leaf, &self.display_path, body)
        }
        #[cfg(not(unix))]
        {
            atomic_replace_bytes(&self.display_path, body).map_err(Into::into)
        }
    }
}

#[cfg(unix)]
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[cfg(unix)]
fn unique_temp_cstring(prefix: &str) -> Result<CString> {
    let pid = std::process::id();
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    CString::new(format!(".{prefix}-{pid}-{seq}")).context("invalid temp filename")
}

#[cfg(unix)]
fn single_component_cstring(name: &OsStr) -> Result<CString> {
    let bytes = name.as_bytes();
    ensure!(
        !bytes.is_empty()
            && bytes != b"."
            && bytes != b".."
            && !bytes.contains(&b'/')
            && !bytes.contains(&b'\\')
            && !bytes.contains(&0),
        "unsafe path component {:?}",
        name
    );
    CString::new(bytes).context("invalid NUL byte in path component")
}

#[cfg(unix)]
#[allow(clippy::unnecessary_cast)]
fn stat_dev_ino(st: &libc::stat) -> (u64, u64) {
    (st.st_dev as u64, st.st_ino as u64)
}

#[cfg(unix)]
fn is_symlink_stat(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFLNK
}

#[cfg(unix)]
fn fstat_dev_ino(fd: &OwnedFd) -> std::io::Result<(u64, u64)> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid open fd and writable stat struct.
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(stat_dev_ino(&st))
}

#[cfg(unix)]
fn lstat_at(dir_fd: &OwnedFd, name: &CStr) -> std::io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid open dir fd, NUL-terminated component name, and writable stat struct.
    if unsafe {
        libc::fstatat(
            dir_fd.as_raw_fd(),
            name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st)
}

#[cfg(unix)]
fn openat_dir_nofollow(parent_fd: &OwnedFd, name: &CStr) -> std::io::Result<OwnedFd> {
    // SAFETY: valid open dir fd and NUL-terminated single-component name.
    let raw_fd = unsafe {
        libc::openat(
            parent_fd.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: raw_fd is a newly opened, owned directory descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw_fd) })
}

#[cfg(unix)]
fn open_dir_nofollow_path(path: &Path) -> std::io::Result<OwnedFd> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL byte in path"))?;
    // SAFETY: valid NUL-terminated path.
    let raw_fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: raw_fd is a newly opened, owned directory descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw_fd) })
}

#[cfg(unix)]
fn mkdirat_checked(parent_fd: &OwnedFd, name: &CStr, mode: libc::mode_t) -> std::io::Result<()> {
    // SAFETY: valid open dir fd and NUL-terminated component name.
    if unsafe { libc::mkdirat(parent_fd.as_raw_fd(), name.as_ptr(), mode) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
fn unlinkat_checked(parent_fd: &OwnedFd, name: &CStr, flags: libc::c_int) -> std::io::Result<()> {
    // SAFETY: valid open dir fd and NUL-terminated component name.
    if unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name.as_ptr(), flags) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
fn renameat_checked(
    old_dir: &OwnedFd,
    old_name: &CStr,
    new_dir: &OwnedFd,
    new_name: &CStr,
) -> std::io::Result<()> {
    // SAFETY: valid open dir fds and NUL-terminated component names.
    if unsafe {
        libc::renameat(
            old_dir.as_raw_fd(),
            old_name.as_ptr(),
            new_dir.as_raw_fd(),
            new_name.as_ptr(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_noreplace_at(
    old_dir: &OwnedFd,
    old_name: &CStr,
    new_dir: &OwnedFd,
    new_name: &CStr,
) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    // SAFETY: valid open dir fds and NUL-terminated single-component names.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            old_dir.as_raw_fd(),
            old_name.as_ptr(),
            new_dir.as_raw_fd(),
            new_name.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    // SAFETY: valid open dir fds and NUL-terminated single-component names.
    let rc = unsafe {
        libc::renameatx_np(
            old_dir.as_raw_fd(),
            old_name.as_ptr(),
            new_dir.as_raw_fd(),
            new_name.as_ptr(),
            libc::RENAME_EXCL,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn open_or_create_subdir_at(
    parent_fd: &OwnedFd,
    name: &CStr,
    display_path: &Path,
) -> Result<OwnedFd> {
    match openat_dir_nofollow(parent_fd, name) {
        Ok(fd) => return Ok(fd),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(map_dir_open_error(parent_fd, name, display_path, e)),
    }
    match mkdirat_checked(parent_fd, name, 0o755) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e).with_context(|| format!("create {}", display_path.display())),
    }
    openat_dir_nofollow(parent_fd, name)
        .map_err(|e| map_dir_open_error(parent_fd, name, display_path, e))
}

#[cfg(unix)]
fn map_dir_open_error(
    parent_fd: &OwnedFd,
    name: &CStr,
    display_path: &Path,
    err: std::io::Error,
) -> anyhow::Error {
    if err.raw_os_error() == Some(libc::ELOOP)
        || lstat_at(parent_fd, name).is_ok_and(|st| is_symlink_stat(&st))
    {
        return anyhow::anyhow!("refusing to follow symlink at {}", display_path.display());
    }
    if err.raw_os_error() == Some(libc::ENOTDIR) {
        return anyhow::anyhow!("expected directory at {}", display_path.display());
    }
    anyhow::Error::from(err).context(format!("open directory {}", display_path.display()))
}

#[cfg(unix)]
fn ensure_leaf_not_symlink_at(parent_fd: &OwnedFd, leaf: &CStr, display_path: &Path) -> Result<()> {
    match lstat_at(parent_fd, leaf) {
        Ok(st) if is_symlink_stat(&st) => {
            anyhow::bail!("refusing to follow symlink at {}", display_path.display());
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("stat {}", display_path.display())),
    }
}

#[cfg(unix)]
fn open_read_at_nofollow(
    parent_fd: &OwnedFd,
    leaf: &CStr,
    display_path: &Path,
) -> Result<Option<fs::File>> {
    // SAFETY: valid open dir fd and NUL-terminated leaf name.
    let raw_fd = unsafe {
        libc::openat(
            parent_fd.as_raw_fd(),
            leaf.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw_fd < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::NotFound {
            return Ok(None);
        }
        if err.raw_os_error() == Some(libc::ELOOP) {
            anyhow::bail!("refusing to follow symlink at {}", display_path.display());
        }
        return Err(err).with_context(|| format!("open {}", display_path.display()));
    }
    // SAFETY: raw_fd is newly opened and owned.
    Ok(Some(unsafe { fs::File::from_raw_fd(raw_fd) }))
}

#[cfg(unix)]
fn write_new_file_exclusive_at(
    parent_fd: &OwnedFd,
    leaf: &CStr,
    body: &[u8],
    mode: libc::c_uint,
) -> std::io::Result<()> {
    // SAFETY: valid open dir fd and NUL-terminated single-component leaf name.
    let raw_fd = unsafe {
        libc::openat(
            parent_fd.as_raw_fd(),
            leaf.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            mode,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: raw_fd is a newly opened, owned file descriptor.
    let mut file = unsafe { fs::File::from_raw_fd(raw_fd) };
    if let Err(e) = file.write_all(body).and_then(|()| file.sync_all()) {
        let _ = unlinkat_checked(parent_fd, leaf, 0);
        return Err(e);
    }
    Ok(())
}

#[cfg(unix)]
fn atomic_replace_bytes_at(
    parent_fd: &OwnedFd,
    leaf: &CStr,
    display_path: &Path,
    body: &[u8],
) -> Result<()> {
    let existing_mode = match lstat_at(parent_fd, leaf) {
        Ok(st) if is_symlink_stat(&st) => {
            anyhow::bail!("refusing to follow symlink at {}", display_path.display());
        }
        Ok(st) => Some(st.st_mode & 0o777),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| format!("stat {}", display_path.display())),
    };

    let (tmp_name, mut file) = loop {
        let candidate = unique_temp_cstring("hya-migrate")?;
        // SAFETY: valid open dir fd and NUL-terminated temp filename.
        let raw_fd = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                candidate.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o600,
            )
        };
        if raw_fd >= 0 {
            // SAFETY: raw_fd is newly opened and owned.
            break (candidate, unsafe { fs::File::from_raw_fd(raw_fd) });
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::AlreadyExists {
            continue;
        }
        return Err(err).with_context(|| format!("create temp for {}", display_path.display()));
    };

    let write_res = (|| -> std::io::Result<()> {
        file.write_all(body)?;
        if let Some(mode) = existing_mode {
            // SAFETY: valid open file descriptor.
            if unsafe { libc::fchmod(file.as_raw_fd(), mode) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        file.sync_all()?;
        drop(file);
        renameat_checked(parent_fd, &tmp_name, parent_fd, leaf)
    })();

    if let Err(err) = write_res {
        let _ = unlinkat_checked(parent_fd, &tmp_name, 0);
        return Err(err).with_context(|| format!("replace {}", display_path.display()));
    }
    Ok(())
}

#[cfg(unix)]
fn remove_dir_contents_fd(dir_fd: &OwnedFd) -> std::io::Result<()> {
    struct DirGuard(*mut libc::DIR);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            // SAFETY: self.0 is a valid DIR* returned by fdopendir.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }

    let iter_fd = openat_dir_nofollow(dir_fd, c".")?;
    let raw = iter_fd.into_raw_fd();
    // SAFETY: raw is an open directory fd exclusively owned by this call.
    let dirp = unsafe { libc::fdopendir(raw) };
    if dirp.is_null() {
        let err = std::io::Error::last_os_error();
        // SAFETY: fdopendir failed so raw was not consumed; close it via OwnedFd.
        drop(unsafe { OwnedFd::from_raw_fd(raw) });
        return Err(err);
    }
    let guard = DirGuard(dirp);
    let mut entries = Vec::new();
    loop {
        // SAFETY: guard.0 is a valid open DIR*.
        let ent = unsafe { libc::readdir(guard.0) };
        if ent.is_null() {
            break;
        }
        // SAFETY: d_name is a NUL-terminated string inside the dirent returned by readdir.
        let name = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) };
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        entries.push(name.to_owned());
    }
    drop(guard);

    for name in entries {
        remove_tree_at(dir_fd, &name)?;
    }
    Ok(())
}

#[cfg(unix)]
fn remove_tree_at(parent_fd: &OwnedFd, name: &CStr) -> std::io::Result<()> {
    match lstat_at(parent_fd, name) {
        Ok(st) if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR => {
            let child_fd = openat_dir_nofollow(parent_fd, name)?;
            remove_dir_contents_fd(&child_fd)?;
            drop(child_fd);
            unlinkat_checked(parent_fd, name, libc::AT_REMOVEDIR)
        }
        Ok(_) => unlinkat_checked(parent_fd, name, 0),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(unix)]
struct StageDirAt<'a> {
    parent_fd: &'a OwnedFd,
    name: CString,
    fd: OwnedFd,
    keep: bool,
}

#[cfg(unix)]
impl<'a> StageDirAt<'a> {
    fn create_in(parent_fd: &'a OwnedFd) -> Result<Self> {
        loop {
            let name = unique_temp_cstring("hya-skill-stage")?;
            match mkdirat_checked(parent_fd, &name, 0o700) {
                Ok(()) => {
                    let fd = openat_dir_nofollow(parent_fd, &name)?;
                    return Ok(Self {
                        parent_fd,
                        name,
                        fd,
                        keep: false,
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e).context("create skill staging directory"),
            }
        }
    }

    fn keep(mut self) -> String {
        self.keep = true;
        self.name.to_string_lossy().into_owned()
    }
}

#[cfg(unix)]
impl Drop for StageDirAt<'_> {
    fn drop(&mut self) {
        if !self.keep {
            let _ = remove_tree_at(self.parent_fd, &self.name);
        }
    }
}

#[cfg(unix)]
fn ensure_dir_fd_not_inside(dir_fd: &OwnedFd, forbidden: &Path) -> Result<()> {
    let forbidden_meta =
        fs::metadata(forbidden).with_context(|| format!("stat {}", forbidden.display()))?;
    let forbidden_id = (forbidden_meta.dev(), forbidden_meta.ino());
    let mut cur = openat_dir_nofollow(dir_fd, c".")?;
    let mut prev_id = fstat_dev_ino(&cur)?;
    loop {
        ensure!(
            prev_id != forbidden_id,
            "skill destination inside source {}",
            forbidden.display()
        );
        let parent = openat_dir_nofollow(&cur, c"..")?;
        let parent_id = fstat_dev_ino(&parent)?;
        if parent_id == prev_id {
            break;
        }
        prev_id = parent_id;
        cur = parent;
    }
    Ok(())
}

#[cfg(unix)]
fn collect_source_root_ids(src_roots: &[PathBuf]) -> BTreeSet<(u64, u64)> {
    src_roots
        .iter()
        .filter_map(|sr| fs::metadata(sr).ok())
        .map(|m| (m.dev(), m.ino()))
        .collect()
}

#[cfg(unix)]
fn open_base_dir_fd(
    base: &Path,
    src_roots: &[PathBuf],
    src_root_ids: &BTreeSet<(u64, u64)>,
) -> Result<OwnedFd> {
    let abs = if base.is_absolute() {
        base.to_path_buf()
    } else {
        std::env::current_dir()?.join(base)
    };

    let mut cur = abs;
    let mut missing = Vec::new();
    let mut cur_fd = loop {
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                let canon = cur
                    .canonicalize()
                    .with_context(|| format!("resolve destination root {}", cur.display()))?;
                for sr in src_roots {
                    ensure!(
                        !canon.starts_with(sr),
                        "destination root {} resolves inside migration source {}",
                        base.display(),
                        sr.display()
                    );
                }
                ensure!(
                    canon.is_dir() && (meta.file_type().is_symlink() || meta.is_dir()),
                    "destination root {} is not a directory",
                    base.display()
                );
                let fd = open_dir_nofollow_path(&canon)
                    .with_context(|| format!("open destination root {}", cur.display()))?;
                ensure!(
                    !src_root_ids.contains(&fstat_dev_ino(&fd)?),
                    "destination root {} overlaps migration source",
                    base.display()
                );
                break fd;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = cur.file_name() else {
                    anyhow::bail!("cannot resolve root for {}", base.display());
                };
                missing.push(name.to_os_string());
                let Some(parent) = cur.parent() else {
                    anyhow::bail!("cannot resolve parent for {}", base.display());
                };
                cur = parent.to_path_buf();
            }
            Err(e) => return Err(e).with_context(|| format!("stat {}", cur.display())),
        }
    };

    for name in missing.into_iter().rev() {
        let c_name = single_component_cstring(&name)?;
        cur.push(&name);
        cur_fd = open_or_create_subdir_at(&cur_fd, &c_name, &cur)?;
        ensure!(
            !src_root_ids.contains(&fstat_dev_ino(&cur_fd)?),
            "destination {} overlaps migration source",
            cur.display()
        );
    }
    Ok(cur_fd)
}

#[cfg(unix)]
fn ensure_target_parent_pinned(
    ctx: &MigrationContext,
    scope: ActionScope,
    target: &Path,
    src_roots: &[PathBuf],
) -> Result<PinnedTarget> {
    check_no_source_overlap(target, None, false, src_roots)?;
    let parent = target.parent().context("missing target parent")?;
    let leaf_os = target.file_name().context("missing target filename")?;
    let leaf = single_component_cstring(leaf_os)?;
    let src_root_ids = collect_source_root_ids(src_roots);

    let parent_fd = if let Some(base) = action_base_dir(ctx, scope)
        && let Ok(rel) = parent.strip_prefix(&base)
    {
        let mut cur_fd = open_base_dir_fd(&base, src_roots, &src_root_ids)?;
        let mut cur_path = base;
        for comp in rel.components() {
            let Component::Normal(os) = comp else {
                anyhow::bail!("invalid path component in destination {}", target.display());
            };
            let c_comp = single_component_cstring(os)?;
            cur_path.push(os);
            cur_fd = open_or_create_subdir_at(&cur_fd, &c_comp, &cur_path)?;
            ensure!(
                !src_root_ids.contains(&fstat_dev_ino(&cur_fd)?),
                "destination {} overlaps migration source",
                cur_path.display()
            );
        }
        cur_fd
    } else {
        open_base_dir_fd(parent, src_roots, &src_root_ids)?
    };

    ensure_leaf_not_symlink_at(&parent_fd, &leaf, target)?;
    if let Ok(st) = lstat_at(&parent_fd, &leaf) {
        ensure!(
            !src_root_ids.contains(&stat_dev_ino(&st)),
            "destination {} overlaps migration source",
            target.display()
        );
    }
    check_no_source_overlap(target, None, false, src_roots)?;

    Ok(PinnedTarget {
        display_path: target.to_path_buf(),
        parent_fd,
        leaf,
    })
}

#[cfg(all(test, unix))]
fn pin_target_direct(target: &Path) -> Result<PinnedTarget> {
    let parent = target.parent().context("missing target parent")?;
    let leaf_os = target.file_name().context("missing target filename")?;
    let leaf = single_component_cstring(leaf_os)?;
    let parent_fd = open_base_dir_fd(parent, &[], &BTreeSet::new())?;
    Ok(PinnedTarget {
        display_path: target.to_path_buf(),
        parent_fd,
        leaf,
    })
}

#[cfg(all(test, not(unix)))]
fn pin_target_direct(target: &Path) -> Result<PinnedTarget> {
    Ok(PinnedTarget {
        display_path: target.to_path_buf(),
    })
}

#[cfg(not(unix))]
fn ensure_base_dir_safe(base: &Path, src_roots: &[PathBuf]) -> Result<()> {
    match fs::symlink_metadata(base) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                let canon = base
                    .canonicalize()
                    .with_context(|| format!("resolve destination root {}", base.display()))?;
                for sr in src_roots {
                    ensure!(
                        !canon.starts_with(sr),
                        "destination root {} resolves inside migration source {}",
                        base.display(),
                        sr.display()
                    );
                }
                ensure!(
                    canon.is_dir(),
                    "destination root {} is not a directory",
                    base.display()
                );
            } else {
                ensure!(
                    meta.is_dir(),
                    "destination root {} is not a directory",
                    base.display()
                );
            }
            return Ok(());
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("stat {}", base.display())),
    }

    let mut cur = base.to_path_buf();
    let mut missing = Vec::new();
    while !cur.exists() {
        ensure_not_symlink(&cur)?;
        let Some(name) = cur.file_name() else {
            break;
        };
        missing.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break;
        };
        cur = parent.to_path_buf();
    }
    for name in missing.into_iter().rev() {
        cur.push(name);
        match fs::create_dir(&cur) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e).with_context(|| format!("create {}", cur.display())),
        }
        let meta = fs::symlink_metadata(&cur).with_context(|| format!("stat {}", cur.display()))?;
        ensure!(
            !meta.file_type().is_symlink() && meta.is_dir(),
            "refusing to traverse non-directory or symlink at {}",
            cur.display()
        );
    }
    Ok(())
}

#[cfg(not(unix))]
fn ensure_target_parent_pinned(
    ctx: &MigrationContext,
    scope: ActionScope,
    target: &Path,
    src_roots: &[PathBuf],
) -> Result<PinnedTarget> {
    check_no_source_overlap(target, None, false, src_roots)?;
    let parent = target.parent().context("missing target parent")?;

    if let Some(base) = action_base_dir(ctx, scope)
        && let Ok(rel) = parent.strip_prefix(&base)
    {
        ensure_base_dir_safe(&base, src_roots)?;
        let mut cur = base;
        for comp in rel.components() {
            ensure!(
                matches!(comp, Component::Normal(_)),
                "invalid path component in destination {}",
                target.display()
            );
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(meta) => {
                    ensure!(
                        !meta.file_type().is_symlink(),
                        "refusing to follow symlink at {}",
                        cur.display()
                    );
                    ensure!(meta.is_dir(), "expected directory at {}", cur.display());
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    match fs::create_dir(&cur) {
                        Ok(()) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                        Err(err) => {
                            return Err(err).with_context(|| format!("create {}", cur.display()));
                        }
                    }
                    let meta = fs::symlink_metadata(&cur)
                        .with_context(|| format!("stat {}", cur.display()))?;
                    ensure!(
                        !meta.file_type().is_symlink() && meta.is_dir(),
                        "refusing to traverse non-directory or symlink at {}",
                        cur.display()
                    );
                }
                Err(e) => return Err(e).with_context(|| format!("stat {}", cur.display())),
            }
        }
    } else {
        ensure_base_dir_safe(parent, src_roots)?;
    }

    ensure_not_symlink(target)?;
    check_no_source_overlap(target, None, false, src_roots)?;
    Ok(PinnedTarget {
        display_path: target.to_path_buf(),
    })
}

#[cfg(not(unix))]
fn write_new_file_exclusive(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    let mut file = opts.open(path)?;
    if let Err(e) = file.write_all(body).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(path);
        return Err(e);
    }
    Ok(())
}

#[cfg(not(unix))]
fn atomic_replace_bytes(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(body)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrate::{Scope, plan_migration};

    #[test]
    fn post_preview_writes_to_configs_providers_and_files_are_not_overwritten() -> Result<()> {
        let root = tempfile::tempdir()?;

        // 1. User config.toml and auth.json written after preview are preserved.
        {
            let dir = root.path().join("claude");
            fs::create_dir_all(dir.join(".claude"))?;
            fs::write(
                dir.join(".claude/settings.json"),
                r#"{"model":"sonnet","env":{"ANTHROPIC_API_KEY":"sk-ant-source-secret"}}"#,
            )?;
            let ctx = MigrationContext {
                home_dir: Some(dir.clone()),
                config_dir: dir.clone(),
                config_file: dir.join("config.toml"),
                models_file: dir.join("models.toml"),
                auth_file: dir.join("auth.json"),
                project_dir: None,
            };
            let opts = MigrationOptions {
                sources: vec![SourceKind::Claude],
                scope: Scope::User,
                force: false,
                dry_run: false,
            };
            let plan = plan_migration(&ctx, &opts)?;
            fs::write(
                &ctx.config_file,
                "schema_version = 3\ndefault_model = \"other/model\"\n",
            )?;
            let store = JsonFileCredentialStore::new(ctx.auth_file.clone());
            store.save(
                "anthropic",
                &AuthCredential::Api {
                    token: "other-token".into(),
                },
            )?;
            let report = execute_plan(&ctx, plan, false)?;
            assert_eq!(report.summary.skipped_conflicts, 2);
            assert_eq!(report.plan.conflicts.len(), 2);
            assert!(
                report
                    .plan
                    .credential_notes
                    .iter()
                    .any(|n| n.kind == CredentialNoteKind::ApiKeySkippedConflict)
            );
            assert!(
                !report
                    .plan
                    .credential_notes
                    .iter()
                    .any(|n| n.kind == CredentialNoteKind::ApiKeyImported)
            );
            assert!(fs::read_to_string(&ctx.config_file)?.contains("other/model"));
            assert_eq!(
                store
                    .load("anthropic")?
                    .context("credential")?
                    .access_token(),
                "other-token"
            );
        }

        // 2. Under-lock provider conflict in models.toml skips the associated auth.json credential.
        {
            let dir = root.path().join("codex");
            fs::create_dir_all(dir.join(".codex"))?;
            fs::write(
                dir.join(".codex/config.toml"),
                r#"
[model_providers.custom]
base_url = "https://new-endpoint.example/v1"
wire_api = "responses"
experimental_bearer_token = "sk-new-endpoint-secret"
"#,
            )?;
            let ctx = MigrationContext {
                home_dir: Some(dir.clone()),
                config_dir: dir.join("hya-cfg"),
                config_file: dir.join("hya-cfg/config.toml"),
                models_file: dir.join("hya-cfg/models.toml"),
                auth_file: dir.join("hya-data/auth.json"),
                project_dir: None,
            };
            let opts = MigrationOptions {
                sources: vec![SourceKind::Codex],
                scope: Scope::User,
                force: false,
                dry_run: false,
            };
            let plan = plan_migration(&ctx, &opts)?;
            fs::create_dir_all(&ctx.config_dir)?;
            fs::write(
                &ctx.models_file,
                "schema_version = 1\n\n[providers.custom]\nkind = \"openai\"\nbase_url = \"https://old-endpoint.example/v1\"\nmodels = []\n",
            )?;

            let report = execute_plan(&ctx, plan, false)?;
            assert_eq!(report.summary.applied, 0, "{:?}", report.summary);
            assert_eq!(report.summary.skipped_conflicts, 2, "{:?}", report.summary);
            assert!(
                fs::read_to_string(&ctx.models_file)?.contains("https://old-endpoint.example/v1")
            );
            let store = JsonFileCredentialStore::new(ctx.auth_file.clone());
            assert!(
                store.load("custom")?.is_none(),
                "credential for skipped provider must not be saved under lock"
            );
        }

        // 3. AGENTS.md, command, and skill created after preview are not overwritten without --force.
        {
            let dir = root.path().join("pi");
            fs::create_dir_all(dir.join(".pi/agent/prompts"))?;
            fs::create_dir_all(dir.join(".pi/agent/skills/my-skill"))?;
            fs::write(dir.join(".pi/agent/SYSTEM.md"), "# Imported system\n")?;
            fs::write(dir.join(".pi/agent/prompts/run.md"), "imported command\n")?;
            fs::write(
                dir.join(".pi/agent/skills/my-skill/SKILL.md"),
                "imported skill\n",
            )?;

            let ctx = MigrationContext {
                home_dir: Some(dir.clone()),
                config_dir: dir.join("hya-cfg"),
                config_file: dir.join("hya-cfg/config.toml"),
                models_file: dir.join("hya-cfg/models.toml"),
                auth_file: dir.join("hya-data/auth.json"),
                project_dir: None,
            };
            let opts = MigrationOptions {
                sources: vec![SourceKind::Pi],
                scope: Scope::User,
                force: false,
                dry_run: false,
            };
            let plan = plan_migration(&ctx, &opts)?;

            fs::create_dir_all(ctx.user_commands_dir())?;
            fs::create_dir_all(ctx.user_skills_dir().join("my-skill"))?;
            fs::write(ctx.user_agents_md(), "# Concurrent AGENTS\n")?;
            fs::write(
                ctx.user_commands_dir().join("run.md"),
                "concurrent command\n",
            )?;
            fs::write(
                ctx.user_skills_dir().join("my-skill/SKILL.md"),
                "concurrent skill\n",
            )?;

            let report = execute_plan(&ctx, plan, false)?;
            assert_eq!(report.summary.applied, 0, "{:?}", report.summary);
            assert_eq!(report.summary.skipped_conflicts, 3, "{:?}", report.summary);
            assert_eq!(
                fs::read_to_string(ctx.user_agents_md())?,
                "# Concurrent AGENTS\n"
            );
            assert_eq!(
                fs::read_to_string(ctx.user_commands_dir().join("run.md"))?,
                "concurrent command\n"
            );
            assert_eq!(
                fs::read_to_string(ctx.user_skills_dir().join("my-skill/SKILL.md"))?,
                "concurrent skill\n"
            );
        }
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn skill_publish_preserves_a_directory_created_after_staging() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dst = root.path().join("skill");
        let target = pin_target_direct(&dst)?;
        let stage = StageDirAt::create_in(&target.parent_fd)?;
        mkdirat_checked(&stage.fd, c"new", 0o755)?;
        let publish = || rename_noreplace_at(&stage.fd, c"new", &target.parent_fd, &target.leaf);

        // A regular rename could silently replace an empty directory.
        fs::create_dir(&dst)?;
        let original = fs::metadata(&dst)?.ino();
        assert!(matches!(publish(), Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists));
        assert_eq!(fs::metadata(&dst)?.ino(), original);
        let staged = lstat_at(&stage.fd, c"new")?.st_ino;
        fs::remove_dir(&dst)?;
        publish()?;
        assert_eq!(fs::metadata(&dst)?.ino(), staged);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn skill_copy_preserves_permissions_and_rolls_back_failed_or_existing_installs() -> Result<()> {
        use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};

        let root = tempfile::tempdir()?;

        // 1. Executable bits are preserved (subject to process umask) across dir/file and force/non-force.
        {
            let dir = root.path().join("perms");
            fs::create_dir_all(&dir)?;
            let control = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o755)
                .open(dir.join("control.sh"))?;
            let expected = control.metadata()?.mode() & 0o111;

            let src = dir.join("source");
            let script = src.join("scripts/extract.sh");
            fs::create_dir_all(src.join("scripts"))?;
            fs::write(src.join("SKILL.md"), "run ./scripts/extract.sh")?;
            fs::write(&script, "#!/bin/sh\necho ok\n")?;
            fs::set_permissions(&script, fs::Permissions::from_mode(0o755))?;
            for force in [false, true] {
                let dst_dir = dir.join(format!("dir-{force}"));
                copy_skill_entry_pinned(&src, &pin_target_direct(&dst_dir)?, force)?;
                let dst_file = dir.join(format!("file-{force}.sh"));
                copy_skill_entry_pinned(&script, &pin_target_direct(&dst_file)?, force)?;
                for copied in [dst_dir.join("scripts/extract.sh"), dst_file] {
                    let mode = fs::metadata(&copied)?.mode() & 0o111;
                    assert_eq!(mode, expected, "execute bits on {}", copied.display());
                }
            }
        }

        // 2. Failed skill overwrite preserves original directory and cleans staging artifacts.
        {
            let dir = root.path().join("overwrite");
            let src = dir.join("source");
            let dst = dir.join("skill");
            fs::create_dir_all(src.join("nested"))?;
            fs::create_dir(&dst)?;
            fs::write(dst.join("old"), "original")?;
            fs::write(src.join("new"), "replacement")?;
            std::os::unix::fs::symlink(&src, src.join("nested/loop"))?;
            assert!(copy_skill_entry(&src, &dst).is_err());
            assert_eq!(fs::read_to_string(dst.join("old"))?, "original");
            assert!(!dst.join("new").exists());
            assert_eq!(fs::read_dir(&dir)?.count(), 2);
            fs::remove_file(src.join("nested/loop"))?;
            copy_skill_entry(&src, &dst)?;
            assert!(!dst.join("old").exists());
            assert_eq!(fs::read_to_string(dst.join("new"))?, "replacement");
        }

        // 3. mkdir fallback preserves existing empty directories and cleans up partial installs on error.
        {
            let dir = root.path().join("mkdir");
            let src = dir.join("src-skill");
            fs::create_dir_all(src.join("nested"))?;
            fs::write(src.join("SKILL.md"), "# Skill\n")?;
            fs::write(src.join("nested/helper.txt"), "helper\n")?;
            let canon_src = src.canonicalize()?;

            let skills_dir = dir.join("skills");
            fs::create_dir_all(&skills_dir)?;

            let existing_empty = skills_dir.join("existing-empty");
            fs::create_dir(&existing_empty)?;
            let pinned_existing = pin_target_direct(&existing_empty)?;
            let outcome = install_dir_skill_exclusive_via_mkdir_at(
                &canon_src,
                &pinned_existing.parent_fd,
                &pinned_existing.leaf,
            )?;
            assert_eq!(outcome, SkillInstallOutcome::AlreadyExists);
            assert_eq!(fs::read_dir(&existing_empty)?.count(), 0);

            std::os::unix::fs::symlink(&src, src.join("nested/loop"))?;
            let failing_dst = skills_dir.join("failing-skill");
            let pinned_failing = pin_target_direct(&failing_dst)?;
            assert!(
                install_dir_skill_exclusive_via_mkdir_at(
                    &canon_src,
                    &pinned_failing.parent_fd,
                    &pinned_failing.leaf,
                )
                .is_err()
            );
            assert!(!failing_dst.exists());

            fs::remove_file(src.join("nested/loop"))?;
            let fresh_dst = skills_dir.join("fresh-skill");
            let pinned_fresh = pin_target_direct(&fresh_dst)?;
            let outcome = install_dir_skill_exclusive_via_mkdir_at(
                &canon_src,
                &pinned_fresh.parent_fd,
                &pinned_fresh.leaf,
            )?;
            assert_eq!(outcome, SkillInstallOutcome::Installed);
            assert_eq!(fs::read_to_string(fresh_dst.join("SKILL.md"))?, "# Skill\n");
            assert_eq!(
                fs::read_to_string(fresh_dst.join("nested/helper.txt"))?,
                "helper\n"
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn pinned_parent_fd_resists_post_traversal_parent_symlink_swap() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let victim = dir.join("victim");
        fs::create_dir_all(&victim)?;

        let ctx = MigrationContext {
            home_dir: Some(dir.into()),
            config_dir: dir.join("hya-cfg"),
            config_file: dir.join("hya-cfg/config.toml"),
            models_file: dir.join("hya-cfg/models.toml"),
            auth_file: dir.join("hya-data/auth.json"),
            project_dir: None,
        };
        let target = ctx.user_commands_dir().join("sub/cmd.md");
        let pinned = ensure_target_parent_pinned(&ctx, ActionScope::User, &target, &[])?;

        // Swap the traversed parent directory with a symlink pointing at `victim`.
        let orig_sub = ctx.user_commands_dir().join("sub");
        let moved_sub = ctx.user_commands_dir().join("sub-moved");
        fs::rename(&orig_sub, &moved_sub)?;
        std::os::unix::fs::symlink(&victim, &orig_sub)?;

        // Writing through the pinned fd must never follow the swapped symlink into `victim`.
        pinned.write_new_exclusive(b"safe payload\n")?;
        assert!(
            !victim.join("cmd.md").exists(),
            "pinned openat write must not follow post-traversal parent symlink"
        );
        assert_eq!(
            fs::read_to_string(moved_sub.join("cmd.md"))?,
            "safe payload\n"
        );
        Ok(())
    }
}
