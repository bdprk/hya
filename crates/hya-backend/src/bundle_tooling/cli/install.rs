//! `hya bundle` install, remove, inventory, schema, and remote registry commands.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::io::{self, BufRead as _, ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::app::bundle_registry::{
    BundleInstallAction, BundleInstallPlan, BundleInstallProvenance, BundleRegistry,
    BundleRegistryError, InstalledBundleSummary, NamespaceInstallPolicy, RequiredUnchangedBundle,
    VerifiedInstallCandidate, trust_tier_label,
};
use crate::app::config::{ProfileConfig, active_config_path, profile_path, state_profile};
use crate::app::installed_bundle_refresh::{
    PrerequisiteFailures, bundle_requirements, capabilities, partition_prerequisites,
};
use crate::bundle::{PreparedBundleProfile, PreparedCatalog, TrustTier};
use crate::bundle_tooling::PublicPackageInspection;
use crate::bundle_tooling::admin::{self as bundle_admin, Removed, SelfCheck};
use crate::bundle_tooling::project_install::{
    ProjectBundle, find_project_bundle, install_project_batch, plan_project_batch,
    plan_project_install, try_project_bundles,
};
use crate::bundle_tooling::registry::{
    ArtifactTarget, BundleSpec, PrerequisiteProvider, ProviderSource, RegistryClient,
    RegistryConfig, RegistryEntry, RegistryError, ResolveOptions, SelectedBundle, find_bundle,
    find_profile, parse_sha256, pin_roots, resolve_selected, select,
    source_build::{self, BuildOptions},
};
use crate::server::BundleListing;
use anyhow::{Context as _, bail, ensure};
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use semver::Version;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::{
    FindBackend, ReadScope, RegistryCommand, WriteScope, check, installed_record_if_exists,
    post_refresh, project_bundles_dir, project_dir, refresh_daemon, refresh_other_profiles,
    report_refresh_errors_for, stage_claude_source,
};

const BUILTIN_SCOPE: &str = "builtin";
const DOWNLOAD_CONCURRENCY: usize = 12;
const UPGRADE_MANIFEST_CONCURRENCY: usize = 12;
pub(super) struct InstallPreview {
    pub(super) target: String,
    pub(super) action: BundleInstallAction,
    pub(super) displaced: Vec<String>,
}
struct Row {
    name: String,
    version: String,
    agents: String,
    state: String,
    error: String,
    kind: String,
    scope: &'static str,
    hay: String,
}
struct InfoMeta<'a> {
    origin: &'a str,
    scope: Option<&'a str>,
    tier: &'a str,
    format: &'a str,
    path: Option<String>,
    state: &'a str,
    error: &'a str,
    src_dig: Option<String>,
    prep_dig: &'a str,
}
enum Scoped {
    Project(Box<ProjectBundle>),
    User(Box<crate::app::bundle_registry::LoadedBundleRegistryRecord>),
}
#[derive(Clone, Copy)]
pub(super) struct RegOpts<'a> {
    pub(super) policy: NamespaceInstallPolicy,
    pub(super) scope: WriteScope,
    pub(super) require_official: bool,
    pub(super) yes: bool,
    // None for upgrades, Some(flag) for installs.
    pub(super) profile_setup: Option<bool>,
    // The API handler refreshes the server directly after the registry commit.
    pub(super) cli_activation: Option<(&'a str, &'a FindBackend)>,
}

fn print_json(v: &impl serde::Serialize) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}
pub(super) fn report_self_check(chk: SelfCheck) {
    match chk {
        SelfCheck::None => println!("self-check: none declared"),
        SelfCheck::Passed(s) => println!("self-check: passed (`{s}`)"),
    }
}
pub(super) fn action_label(a: &BundleInstallAction) -> String {
    match a {
        BundleInstallAction::Install => "install".into(),
        BundleInstallAction::Replace { installed_version } => {
            format!("replace from={installed_version}")
        }
        BundleInstallAction::Unchanged => "unchanged".into(),
    }
}
pub(crate) fn confirm(summary: &str, verb: &str, yes: bool) -> anyhow::Result<()> {
    confirm_from(
        summary,
        verb,
        yes,
        std::io::stdin().lock(),
        std::io::stderr().lock(),
    )
}
fn confirm_from(
    summary: &str,
    verb: &str,
    yes: bool,
    mut r: impl std::io::BufRead,
    mut w: impl std::io::Write,
) -> anyhow::Result<()> {
    if yes {
        return Ok(());
    }
    write!(w, "{summary}Proceed? [y/N] ")?;
    w.flush()?;
    let mut ans = String::new();
    if r.read_line(&mut ans)? == 0 {
        let _ = writeln!(w);
        bail!("bundle {verb} cancelled: no answer on stdin (pass -y to skip)");
    }
    check(
        matches!(ans.trim().to_ascii_lowercase().as_str(), "y" | "yes"),
        format!("bundle {verb} cancelled"),
    )
}
fn to_row(l: BundleListing) -> Row {
    let mut hay = l.id.to_lowercase();
    for id in l
        .components
        .agents
        .iter()
        .chain(&l.components.skills)
        .chain(&l.components.tools)
    {
        hay.push('\n');
        hay.push_str(&id.to_lowercase());
    }
    let un = l.state == "unreadable";
    let state = if un {
        if l.enabled {
            "unreadable (reinstall)"
        } else {
            "disabled, unreadable (reinstall)"
        }
        .into()
    } else {
        l.state
    };
    let scope = match l.scope.as_str() {
        bundle_admin::SCOPE_USER => "user",
        bundle_admin::SCOPE_PROJECT => "project",
        _ => BUILTIN_SCOPE,
    };
    Row {
        agents: if un {
            "-".into()
        } else {
            l.components.agents.join(",")
        },
        kind: if un { "-".into() } else { l.kind },
        state,
        error: l.error,
        scope,
        name: l.id,
        version: l.version,
        hay,
    }
}
fn row_json(r: &Row) -> Value {
    let mut doc = json!({ "name": r.name, "version": r.version, "agents": r.agents, "state": r.state, "kind": r.kind, "scope": r.scope });
    if r.state == "inactive" {
        doc["error"] = json!(r.error);
    }
    doc
}
fn print_rows<'a>(rows: impl Iterator<Item = &'a Row>) {
    println!("NAME VERSION AGENT STATE KIND SCOPE");
    for r in rows {
        println!(
            "{} {} {} {} {} {}",
            r.name,
            r.version,
            r.agents,
            display_state(&r.state, &r.error),
            r.kind,
            r.scope
        );
    }
}
fn display_state<'a>(state: &'a str, error: &str) -> std::borrow::Cow<'a, str> {
    if state == "inactive" {
        format!("inactive ({error})").into()
    } else {
        state.into()
    }
}
fn print_info(cat: &PreparedCatalog, m: InfoMeta<'_>, is_json: bool) -> anyhow::Result<()> {
    fn rids(rs: &[crate::bundle::PreparedResource]) -> Vec<&str> {
        rs.iter().map(|r| r.stable_id.as_str()).collect()
    }
    let b = &cat.bundles()[0];
    let id = &b.identity().id;
    let doc = json!({
        "name": id, "version": b.identity().version, "publisher": b.identity().publisher, "origin": m.origin, "scope": m.scope, "format": m.format, "path": m.path,
        "state": m.state, "error": m.error, "requires": b.requires(), "overrides": b.overrides(), "immutable": false, "source_digest": m.src_dig, "prepared_digest": m.prep_dig, "kind": b.kind().as_str(),
        "agents": b.agents().iter().map(|a| &a.id).collect::<Vec<_>>(), "skills": rids(b.skills()), "commands": rids(b.commands()), "tools": rids(b.tools()),
        "mcp": rids(b.mcp()), "hooks": rids(b.hooks()), "extensions": rids(b.extensions()),
        "schemas": cat.bundle_schemas(id).iter().map(|s| json!({"scheme": s.scheme, "tool": s.tool, "writable": s.writable})).collect::<Vec<_>>(),
        "apis": cat.bundle_apis(id).iter().map(|a| json!({"id": a.id, "method": a.method.to_string(), "scope": a.scope.to_string(), "path": a.path.as_str(), "description": a.description})).collect::<Vec<_>>(),
        "permission_modes": cat.bundle_permission_modes(id).iter().map(|pm| json!({"id": pm.id, "title": pm.title, "description": pm.description})).collect::<Vec<_>>(),
        "process": cat.bundle_process(id).map(|p| json!({"kind": p.kind.as_str(), "command": p.command})),
    });
    if is_json {
        return print_json(&doc);
    }
    let (pkg, sep, mut out) = (
        m.origin == "package",
        if m.origin == "package" { ": " } else { "=" },
        String::new(),
    );
    let mut kv = |k: &str, v: &str| {
        let _ = writeln!(out, "{k}{sep}{v}");
    };
    if pkg {
        kv("format", m.format);
    }
    for (k, v) in [
        ("name", id.as_str()),
        ("version", &b.identity().version),
        ("publisher", &b.identity().publisher),
        ("origin", m.origin),
    ] {
        kv(k, v);
    }
    if let Some(s) = m.scope {
        kv("scope", s);
    }
    kv("trust_tier", m.tier);
    if !pkg {
        kv("format", m.format);
    }
    if let Some(p) = &m.path {
        kv("path", p);
    }
    kv("state", &display_state(m.state, m.error));
    if !b.requires().is_empty() {
        kv("requires", &b.requires().join(", "));
    }
    if let Some(id) = b.overrides() {
        kv("overrides", id);
    }
    kv("immutable", "false");
    if let Some(d) = &m.src_dig {
        kv("source_digest", d);
    }
    kv("prepared_digest", m.prep_dig);
    kv("kind", b.kind().as_str());
    for (k, f) in [
        ("agent", "agents"),
        ("skill", "skills"),
        ("command", "commands"),
        ("tool", "tools"),
        ("mcp", "mcp"),
        ("hook", "hooks"),
        ("extension", "extensions"),
    ] {
        for item in doc[f].as_array().into_iter().flatten() {
            kv(k, item.as_str().unwrap_or_default());
        }
    }
    for s in cat.bundle_schemas(id) {
        let _ = writeln!(
            out,
            "schema{sep}{} tool={} writable={}",
            s.scheme, s.tool, s.writable
        );
    }
    if let Some(p) = cat.bundle_process(id) {
        let _ = writeln!(
            out,
            "process{sep}{} command={}",
            p.kind.as_str(),
            p.command.join(" ")
        );
    }
    for a in cat.bundle_apis(id) {
        let _ = write!(
            out,
            "api{sep}{} {} {} id={}",
            a.method, a.scope, a.path, a.id
        );
        if let Some(s) = &a.request_schema {
            let _ = write!(out, " request_schema={s}");
        }
        if let Some(s) = &a.response_schema {
            let _ = write!(out, " response_schema={s}");
        }
        if !a.description.is_empty() {
            let _ = write!(out, " description={}", a.description);
        }
        out.push('\n');
    }
    for pm in cat.bundle_permission_modes(id) {
        let _ = write!(out, "permission_mode{sep}{id}/{} title={}", pm.id, pm.title);
        if !pm.description.is_empty() {
            let _ = write!(out, " description={}", pm.description);
        }
        out.push('\n');
    }
    print!("{out}");
    Ok(())
}
pub(super) fn info_file(pkg: &Path, json: bool) -> anyhow::Result<()> {
    let ins = bundle_admin::inspect_installable(pkg)?;
    print_info(
        &ins.prepared,
        InfoMeta {
            origin: "package",
            scope: None,
            tier: "local",
            format: "public-v1",
            path: None,
            state: "inspected",
            error: "",
            src_dig: Some(hex::encode(ins.source_digest)),
            prep_dig: ins.prepared.digest(),
        },
        json,
    )
}
pub(super) fn format_schema_rows(schemas: &[crate::bundle::PreparedSchema]) -> String {
    let mut out = String::from("SCHEME TOOL WRITABLE\n");
    for s in schemas {
        let _ = writeln!(out, "{} {} {}", s.scheme, s.tool, s.writable);
    }
    out
}

fn profile_contents(id: &str, profile: &PreparedBundleProfile) -> anyhow::Result<String> {
    let mut table = toml::Table::new();
    if let Some(description) = &profile.description {
        table.insert(
            "description".into(),
            toml::Value::String(description.clone()),
        );
    }
    if let Some(agent) = &profile.default_agent {
        table.insert(
            "default_agent".into(),
            toml::Value::String(agent.to_string()),
        );
    }
    if !profile.config.is_empty() {
        let bundles =
            toml::Table::from_iter([(id.to_owned(), toml::Value::try_from(&profile.config)?)]);
        table.insert("bundles".into(), toml::Value::Table(bundles));
    }
    let _: ProfileConfig = table.clone().try_into()?;
    Ok(toml::to_string(&table)?)
}

fn setup_profile(
    id: &str,
    profile: Option<&PreparedBundleProfile>,
    o: &RegOpts<'_>,
) -> anyhow::Result<()> {
    let (WriteScope::User, Some(profile), Some(explicit)) = (o.scope, profile, o.profile_setup)
    else {
        return Ok(());
    };
    let path = profile_path(&active_config_path(), &profile.name)?;
    let shown = path.display();
    if o.yes && !explicit {
        println!("profile: pass --profile-setup to create {shown} if it is missing");
        return Ok(());
    }
    match fs::symlink_metadata(&path) {
        Ok(_) => {
            println!("profile: preserved existing {shown}");
            return Ok(());
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("inspect profile {shown}")),
    }
    if !explicit {
        let mut stderr = io::stderr().lock();
        write!(
            stderr,
            "Set up configuration profile {:?} at {shown}? [y/N] ",
            profile.name
        )?;
        stderr.flush()?;
        let mut answer = String::new();
        io::stdin().lock().read_line(&mut answer)?;
        if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            return Ok(());
        }
    }

    let body = profile_contents(id, profile).with_context(|| format!("render profile {shown}"))?;
    let dir = path.parent().context("profile directory is missing")?;
    fs::create_dir_all(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(body.as_bytes())?;
    match tmp.persist_noclobber(&path) {
        Ok(_) => println!(
            "profile: created {shown} (use hya --profile {})",
            profile.name
        ),
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => {
            println!("profile: preserved existing {shown}")
        }
        Err(e) => return Err(e.error).with_context(|| format!("create profile {shown}")),
    }
    Ok(())
}

async fn remove_profile(
    reg: &BundleRegistry,
    id: &str,
    profile: &PreparedBundleProfile,
) -> anyhow::Result<()> {
    let path = profile_path(&active_config_path(), &profile.name)?;
    let shown = path.display();
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("inspect profile {shown}")),
    };
    let (catalogs, _) = reg
        .listing_catalogs()
        .await
        .map_err(bundle_admin::store_error)?;
    if catalogs
        .iter()
        .flat_map(PreparedCatalog::bundles)
        .any(|bundle| {
            bundle
                .profile()
                .is_some_and(|declared| declared.name == profile.name)
        })
    {
        println!("profile: kept {shown} (still declared by a user bundle)");
        return Ok(());
    }
    if metadata.is_file() && fs::read(&path)? == profile_contents(id, profile)?.as_bytes() {
        fs::remove_file(&path)?;
        println!("profile: removed {shown}");
    } else {
        println!("profile: kept modified {shown}");
    }
    Ok(())
}

struct Activation {
    id: String,
    digest: String,
    profile: Option<String>,
}

async fn prove_activation_many(
    db: &str,
    scope: WriteScope,
    items: &[Activation],
    reg: Option<&BundleRegistry>,
    fb: &FindBackend,
) -> anyhow::Result<()> {
    let here = prove_activation_here(db, scope, items, reg, fb).await;
    if scope == WriteScope::User && !items.is_empty() {
        refresh_other_profiles(db, fb).await;
    }
    here
}
async fn prove_activation_here(
    db: &str,
    scope: WriteScope,
    items: &[Activation],
    reg: Option<&BundleRegistry>,
    fb: &FindBackend,
) -> anyhow::Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let owned_reg;
    let reg_ref = match reg {
        Some(r) => Some(r),
        None => {
            owned_reg = bundle_admin::existing_registry().await?;
            owned_reg.as_ref()
        }
    };
    let profile = state_profile()?;
    let overrides = match reg_ref {
        Some(r) => r.profile_overrides(&profile).await?,
        None => Default::default(),
    };
    let selection = crate::bundle::BuiltinBundleSelection::full();
    let directory = (scope == WriteScope::Project)
        .then(project_dir)
        .transpose()?;
    let inventory =
        bundle_admin::inventory(&profile, directory.as_deref(), Some(&selection)).await?;
    let mut expected: BTreeSet<&str> = BTreeSet::new();
    let enabled = |item: &Activation| overrides.allows(&profile, &item.id, item.profile.as_deref());
    for item in items {
        let id = &item.id;
        if let Some(unmet) = inventory
            .inactive
            .get(&(scope.as_str().to_owned(), id.clone()))
        {
            eprint!("warning: {id} installed but inactive ({unmet})");
            for prerequisite in &unmet.disabled {
                eprint!("; run 'hya bundle enable {prerequisite}'");
            }
            eprintln!();
        } else if enabled(item) {
            expected.insert(id.as_str());
        }
    }
    let inactive = expected.is_empty().then(|| {
        if items.iter().all(|item| !enabled(item)) {
            "installed, disabled"
        } else {
            "installed, inactive"
        }
    });
    let Some(found) = fb(db).await else {
        println!(
            "activation: {}",
            inactive.map_or_else(
                || format!("no backend runs for {db}; it loads when one starts"),
                str::to_owned
            )
        );
        return Ok(());
    };
    let dir = match scope {
        WriteScope::User => String::new(),
        WriteScope::Project => std::env::current_dir()?.to_string_lossy().into_owned(),
    };
    let mut body = post_refresh(&found.url, &dir)
        .await
        .map_err(|e| anyhow::anyhow!("installed but not activated: {e}"))?;
    body.errors.retain(|error| {
        !inventory
            .inactive
            .contains_key(&(scope.as_str().to_owned(), error.bundle_id.clone()))
            || !error
                .message
                .starts_with(&format!("bundle `{}` is not loaded: ", error.bundle_id))
    });
    let installed: BTreeSet<&str> = items.iter().map(|item| item.id.as_str()).collect();
    report_refresh_errors_for(Some(&installed), &body.errors)
        .map_err(|e| anyhow::anyhow!("installed but not activated: {e}"))?;
    if let Some(status) = inactive {
        println!("activation: {status}");
        return Ok(());
    }
    let missing = items.iter().find_map(|item| {
        (expected.contains(item.id.as_str())
            && !body
                .bundles
                .iter()
                .any(|b| b.id == item.id && b.prepared_digest == item.digest))
        .then_some(item.id.as_str())
    });
    if missing.is_none() {
        println!(
            "activation: published in the backend (pid {}). New sessions use the updated generation immediately; existing sessions stay pinned until interrupted and restarted or /reload",
            found.pid
        );
        return Ok(());
    }
    if scope == WriteScope::Project && body.scope == "directory" {
        println!(
            "activation: {dir} is not inside a registered Project; add it to a Project to activate"
        );
        return Ok(());
    }
    let id = missing.unwrap_or_default();
    bail!(
        "installed but not activated: backend (pid {}) does not publish {id}",
        found.pid
    )
}
pub(super) async fn preview_install(
    public: &PublicPackageInspection,
    policy: NamespaceInstallPolicy,
    scope: WriteScope,
    reg: Option<&BundleRegistry>,
) -> anyhow::Result<InstallPreview> {
    let resv = bundle_admin::reserved_agent_ids();
    match scope {
        WriteScope::User => {
            let plan = if let Some(r) = reg {
                let candidate = bundle_admin::verified_install_candidate(public)?;
                r.plan_install_batch_verified(&resv, policy, &[candidate])
                    .await
                    .map_err(bundle_admin::store_error)?
                    .pop()
                    .context("install batch returned no plan")?
            } else {
                let [inc] = public.prepared.bundles() else {
                    bail!("package must contain one bundle");
                };
                crate::app::bundle_registry::check_reserved_agents(inc, &resv)?;
                BundleInstallPlan {
                    action: BundleInstallAction::Install,
                    displaced: Vec::new(),
                }
            };
            Ok(InstallPreview {
                target: crate::app::bundle_registry_path().display().to_string(),
                action: plan.action,
                displaced: plan.displaced,
            })
        }
        WriteScope::Project => {
            let plan = plan_project_install(&project_dir()?, &public.files, &resv, policy)
                .map_err(bundle_admin::project_error)?;
            Ok(InstallPreview {
                target: plan.target.display().to_string(),
                action: plan.action,
                displaced: plan
                    .displaced
                    .iter()
                    .map(|b| b.bundle_id().into())
                    .collect(),
            })
        }
    }
}
pub(super) async fn remove(
    id: &str,
    scope: WriteScope,
    yes: bool,
    db: &str,
    fb: &FindBackend,
) -> anyhow::Result<()> {
    let proj = (scope == WriteScope::Project)
        .then(project_dir)
        .transpose()?;
    let sum = match &proj {
        None => {
            let Some(rec) = bundle_admin::listings(&state_profile()?, None, None)
                .await?
                .into_iter()
                .find(|r| r.id == id && r.scope == bundle_admin::SCOPE_USER)
            else {
                bundle_admin::remove(id, None).await?;
                bail!("bundle `{id}` is not installed");
            };
            format!(
                "Remove {id} {} from user scope\n  registry: {}\n",
                rec.version,
                crate::app::bundle_registry_path().display()
            )
        }
        Some(dir) => {
            let b = bundle_admin::project_bundle(dir, id)?;
            format!(
                "Remove {id} {} from project scope\n  deletes: {}\n",
                b.version(),
                b.dir().display()
            )
        }
    };
    confirm(&sum, "remove", yes)?;
    let profile = match bundle_admin::remove(id, proj.as_deref()).await? {
        Removed::User {
            generation,
            profile,
        } => {
            println!("removed {id} scope=user generation={generation}");
            profile
        }
        Removed::Project { path } => {
            println!("removed {id} scope=project path={}", path.display());
            None
        }
    };
    let here = refresh_daemon(db, Some(id), fb).await;
    if proj.is_none() {
        refresh_other_profiles(db, fb).await;
    }
    if let Some(profile) = &profile {
        let reg = bundle_admin::open_registry().await?;
        remove_profile(&reg, id, profile).await?;
    }
    here
}
async fn scoped_rows(
    scope: ReadScope,
    sel: Option<&crate::bundle::BuiltinBundleSelection>,
    pure: bool,
) -> anyhow::Result<Vec<Row>> {
    let pdir = (!pure).then(project_bundles_dir).flatten();
    let mut rows: Vec<_> = bundle_admin::listings(&state_profile()?, pdir.as_deref(), sel)
        .await?
        .into_iter()
        .map(to_row)
        .filter(|r| (!pure || r.scope == BUILTIN_SCOPE) && scope.admits(r.scope))
        .collect();
    rows.sort_unstable_by(|l, r| (l.name.as_bytes(), l.scope).cmp(&(r.name.as_bytes(), r.scope)));
    Ok(rows)
}
pub(super) async fn list(
    scope: ReadScope,
    sel: Option<&crate::bundle::BuiltinBundleSelection>,
    pure: bool,
    json: bool,
) -> anyhow::Result<()> {
    let rows = scoped_rows(scope, sel, pure).await?;
    if json {
        print_json(&rows.iter().map(row_json).collect::<Vec<_>>())
    } else {
        print_rows(rows.iter());
        Ok(())
    }
}
pub(super) async fn search(
    q: &str,
    scope: ReadScope,
    sel: Option<&crate::bundle::BuiltinBundleSelection>,
    inst: bool,
    pure: bool,
    json: bool,
) -> anyhow::Result<()> {
    let mut rows = scoped_rows(scope, sel, pure).await?;
    if inst {
        rows.retain(|r| r.scope != BUILTIN_SCOPE);
    }
    let needle = q.trim().to_lowercase();
    check(!needle.is_empty(), "bundle search requires a query")?;
    let hit: Vec<&Row> = rows.iter().filter(|r| r.hay.contains(&needle)).collect();
    let (out, fb) = if hit.is_empty() {
        (rows.iter().collect(), true)
    } else {
        (hit, false)
    };
    if json {
        print_json(
            &json!({ "query": q, "fallback": fb, "bundles": out.iter().map(|r| row_json(r)).collect::<Vec<_>>() }),
        )
    } else {
        if fb {
            eprintln!("hya: no bundle metadata matched `{q}`; listing every bundle instead");
        }
        print_rows(out.into_iter());
        Ok(())
    }
}
async fn resolve_scoped(id: &str, scope: ReadScope) -> anyhow::Result<Scoped> {
    let nf = || -> anyhow::Error {
        BundleRegistryError::BundleNotFound {
            bundle_id: id.into(),
        }
        .into()
    };
    match scope {
        ReadScope::Builtin => Err(nf()),
        ReadScope::Project => Ok(Scoped::Project(Box::new(bundle_admin::project_bundle(
            &project_dir()?,
            id,
        )?))),
        ReadScope::User => installed_record_if_exists(id)
            .await?
            .map(|(l, _)| Scoped::User(Box::new(l)))
            .ok_or_else(nf),
        ReadScope::All => {
            if let Ok(b) = find_project_bundle(&project_dir()?, id) {
                return Ok(Scoped::Project(Box::new(b)));
            }
            installed_record_if_exists(id)
                .await?
                .map(|(l, _)| Scoped::User(Box::new(l)))
                .ok_or_else(nf)
        }
    }
}
pub(super) async fn info(
    id: &str,
    scope: ReadScope,
    sel: Option<&crate::bundle::BuiltinBundleSelection>,
    json: bool,
) -> anyhow::Result<()> {
    let bundle = resolve_scoped(id, scope).await?;
    let scope_name = match &bundle {
        Scoped::Project(_) => bundle_admin::SCOPE_PROJECT,
        Scoped::User(..) => bundle_admin::SCOPE_USER,
    };
    let pdir = project_bundles_dir();
    let listing = bundle_admin::listings(&state_profile()?, pdir.as_deref(), sel)
        .await?
        .into_iter()
        .find(|row| row.id == id && row.scope == scope_name)
        .context("bundle disappeared from the inventory")?;
    match bundle {
        Scoped::Project(b) => print_info(
            b.prepared(),
            InfoMeta {
                origin: "project",
                scope: Some("project"),
                tier: "local",
                format: "source",
                path: Some(b.dir().display().to_string()),
                state: &listing.state,
                error: &listing.error,
                src_dig: None,
                prep_dig: b.prepared().digest(),
            },
            json,
        ),
        Scoped::User(l) => print_info(
            &l.prepared,
            InfoMeta {
                origin: "installed",
                scope: Some("user"),
                tier: trust_tier_label(l.trust_tier),
                format: "public-v1",
                path: None,
                state: &listing.state,
                error: &listing.error,
                src_dig: Some(hex::encode(l.record.source_digest)),
                prep_dig: &l.record.prepared_digest,
            },
            json,
        ),
    }
}
pub(super) async fn schema(name: &str, scope: ReadScope, is_json: bool) -> anyhow::Result<()> {
    let rows = if name.ends_with(".hyabundle") && Path::new(name).is_file() {
        let p = bundle_admin::inspect_installable(Path::new(name))?;
        let [b] = p.prepared.bundles() else {
            bail!("package must contain one bundle");
        };
        p.prepared.bundle_schemas(&b.identity().id).to_vec()
    } else {
        match resolve_scoped(name, scope).await? {
            Scoped::Project(b) => b.prepared().bundle_schemas(name).to_vec(),
            Scoped::User(l) => l.prepared.bundle_schemas(name).to_vec(),
        }
    };
    if is_json {
        print_json(
            &rows
                .iter()
                .map(|s| json!({"scheme": s.scheme, "tool": s.tool, "writable": s.writable}))
                .collect::<Vec<_>>(),
        )
    } else {
        print!("{}", format_schema_rows(&rows));
        Ok(())
    }
}
async fn open_existing_user_state() -> anyhow::Result<(
    Option<BundleRegistry>,
    BTreeMap<String, InstalledBundleSummary>,
)> {
    let Some(r) = bundle_admin::existing_registry().await? else {
        return Ok((None, BTreeMap::new()));
    };
    let (_, summaries) = r
        .installed_summaries()
        .await
        .map_err(bundle_admin::store_error)?;
    Ok((Some(r), summaries))
}
async fn user_records() -> anyhow::Result<BTreeMap<String, InstalledBundleSummary>> {
    let (_, summaries) = open_existing_user_state().await?;
    Ok(summaries)
}
pub(super) async fn reg_manage(cmd: RegistryCommand) -> anyhow::Result<()> {
    match cmd {
        RegistryCommand::List { json } => {
            let e = RegistryConfig::load()?.entries();
            if json {
                print_json(&e)?;
            } else {
                for r in e {
                    println!("{} {}", r.name, r.url);
                }
            }
        }
        RegistryCommand::Add { name, url } => RegistryConfig::upsert(RegistryEntry { name, url })?,
        RegistryCommand::Remove { name } => {
            RegistryConfig::remove(&name)?.with_context(|| format!("unknown registry {name:?}"))?;
        }
        RegistryCommand::Refresh { name } => {
            for c in RegistryConfig::load()?.clients(name.as_deref())? {
                println!("{}: {} bundles", c.name(), c.index().await?.bundles.len());
            }
        }
    }
    Ok(())
}
pub(super) async fn reg_search(
    q: &str,
    reg: Option<&str>,
    inst: bool,
    scope: ReadScope,
    is_json: bool,
) -> anyhow::Result<()> {
    let mut ids = BTreeSet::new();
    if scope.admits("user") {
        ids.extend(user_records().await?.into_keys());
    }
    if scope.admits("project") {
        for e in try_project_bundles(&project_dir()?)?.into_iter().flatten() {
            ids.insert(e.bundle_id().into());
        }
    }
    let (needle, mut rows) = (q.trim().to_lowercase(), Vec::new());
    for c in RegistryConfig::load()?.clients(reg)? {
        for e in c.index().await?.bundles {
            let present = ids.contains(&e.id);
            if (!inst || present)
                && [&e.id, &e.summary]
                    .into_iter()
                    .chain(&e.tags)
                    .chain(&e.capabilities)
                    .any(|v| v.to_lowercase().contains(&needle))
            {
                rows.push((e, present, c.name().to_owned()));
            }
        }
    }
    if is_json {
        print_json(&rows.iter().map(|(e, p, rn)| json!({"name": e.id, "version": e.latest_version, "runtime": e.runtime_kind, "trust": e.trust_tier, "installed": p, "registry": rn})).collect::<Vec<_>>())
    } else {
        println!("NAME VERSION RUNTIME TRUST INSTALLED REGISTRY");
        for (e, p, rn) in rows {
            println!(
                "{} {} {} {} {} {}",
                e.id,
                e.latest_version,
                e.runtime_kind,
                e.trust_tier,
                if p { "yes" } else { "no" },
                rn
            );
        }
        Ok(())
    }
}
pub(super) async fn reg_info(id: &str, reg: Option<&str>) -> anyhow::Result<()> {
    print_json(
        &find_bundle(&RegistryConfig::load()?.clients(reg)?, id)
            .await?
            .1,
    )
}
struct BundleMeta {
    id: String,
    namespace: String,
    overrides: Option<String>,
    version: String,
    kind: &'static str,
    digest: String,
    agents: Vec<String>,
    check_cmd: Option<Vec<String>>,
    profile: Option<PreparedBundleProfile>,
}
impl BundleMeta {
    fn activation(&self) -> Activation {
        Activation {
            id: self.id.clone(),
            digest: self.digest.clone(),
            profile: self.profile.as_ref().map(|p| p.name.clone()),
        }
    }
}
struct ReadyUserBundle {
    meta: BundleMeta,
    candidate: VerifiedInstallCandidate,
    provenance: Option<BundleInstallProvenance>,
    self_check_pkg: Option<PublicPackageInspection>,
}
struct ReadyProjectBundle {
    meta: BundleMeta,
    public: PublicPackageInspection,
}
enum AcquiredBundle {
    Unchanged(RequiredUnchangedBundle),
    User(Box<ReadyUserBundle>),
    Project(Box<ReadyProjectBundle>),
}

struct RegistryClaim {
    id: String,
    namespace: String,
    overrides: Option<String>,
    profile: Option<String>,
    version: Version,
}

impl AcquiredBundle {
    fn registry_claim(
        &self,
        installed: &BTreeMap<String, InstalledBundleSummary>,
    ) -> anyhow::Result<RegistryClaim> {
        let meta = match self {
            Self::User(item) => &item.meta,
            Self::Project(item) => &item.meta,
            Self::Unchanged(required) => {
                let b = &installed[&required.bundle_id].bundle;
                return Ok(RegistryClaim {
                    id: required.bundle_id.clone(),
                    namespace: b.namespace().to_owned(),
                    overrides: b.overrides().map(str::to_owned),
                    profile: b.profile().map(|profile| profile.name.clone()),
                    version: b.identity().version.parse()?,
                });
            }
        };
        Ok(RegistryClaim {
            id: meta.id.clone(),
            namespace: meta.namespace.clone(),
            overrides: meta.overrides.clone(),
            profile: meta.profile.as_ref().map(|profile| profile.name.clone()),
            version: meta.version.parse()?,
        })
    }
}

fn prepare_inspected_bundle(
    mut public: PublicPackageInspection,
    selected: Option<&SelectedBundle>,
    scope: WriteScope,
    provenance: Option<BundleInstallProvenance>,
) -> anyhow::Result<AcquiredBundle> {
    let [b] = public.prepared.bundles() else {
        bail!("package must contain one bundle");
    };
    if let Some(selected) = selected {
        if selected.artifact.is_some() {
            selected.check_bundle_identity(b)?;
        } else {
            for req in b.requires() {
                ensure!(
                    selected
                        .version
                        .requires
                        .iter()
                        .any(
                            |spec| spec.split_once('@').map_or(spec.as_str(), |(id, _)| id) == req
                        ),
                    "registry release for {} omits source prerequisite {req}",
                    selected.manifest.id
                );
            }
        }
    }
    crate::tool_loader::check_bundle_v3_compatibility(b)?;
    crate::app::bundle_registry::check_reserved_agents(b, &bundle_admin::reserved_agent_ids())?;
    let meta = BundleMeta {
        profile: b.profile().cloned(),
        id: b.identity().id.clone(),
        namespace: b.namespace().to_owned(),
        overrides: b.overrides().map(str::to_owned),
        version: b.identity().version.clone(),
        kind: b.kind().as_str(),
        digest: b.digest().to_string(),
        agents: b
            .agents()
            .iter()
            .map(|a| a.id.as_str().to_owned())
            .collect(),
        check_cmd: b.check().map(|c| c.command.clone()),
    };
    match scope {
        WriteScope::User => {
            let candidate = bundle_admin::verified_install_candidate(&public)?;
            let self_check_pkg = if meta.check_cmd.is_some() {
                // The candidate holds the serialized catalog. The check uses the bundle and files.
                public.prepared.discard_bytes();
                Some(public)
            } else {
                None
            };
            Ok(AcquiredBundle::User(Box::new(ReadyUserBundle {
                meta,
                candidate,
                provenance,
                self_check_pkg,
            })))
        }
        WriteScope::Project => Ok(AcquiredBundle::Project(Box::new(ReadyProjectBundle {
            meta,
            public,
        }))),
    }
}

fn format_user_install_summary(items: &[ReadyUserBundle], plans: &[BundleInstallPlan]) -> String {
    let target = crate::app::bundle_registry_path().display().to_string();
    if let ([item], [plan]) = (items, plans) {
        let tier = trust_tier_label(
            item.provenance
                .as_ref()
                .map_or(TrustTier::Local, BundleInstallProvenance::trust_tier),
        );
        let act = if plan.action == BundleInstallAction::Unchanged && item.provenance.is_some() {
            "verify and record provenance".into()
        } else {
            action_label(&plan.action)
        };
        let mut sum = format!(
            "Install {} {} ({}) into user scope\n  target: {target}\n  action: {act}\n  trust_tier: {tier}\n",
            item.meta.id, item.meta.version, item.meta.kind
        );
        if !item.meta.agents.is_empty() {
            let _ = writeln!(sum, "  agents: {}", item.meta.agents.join(","));
        }
        if let Some(c) = &item.meta.check_cmd {
            let _ = writeln!(sum, "  check: {}", c.join(" "));
        }
        for d in &plan.displaced {
            let _ = writeln!(sum, "  removes: {d} (namespace takeover)");
        }
        return sum;
    }
    let mut sum = format!(
        "Install {} bundles into user scope\n  target: {target}\n",
        items.len()
    );
    for (item, plan) in items.iter().zip(plans) {
        let tier = trust_tier_label(
            item.provenance
                .as_ref()
                .map_or(TrustTier::Local, BundleInstallProvenance::trust_tier),
        );
        let act = if plan.action == BundleInstallAction::Unchanged && item.provenance.is_some() {
            "verify and record provenance".into()
        } else {
            action_label(&plan.action)
        };
        let _ = writeln!(
            sum,
            "  - {} {} ({}) action={act} trust_tier={tier}",
            item.meta.id, item.meta.version, item.meta.kind
        );
        if !item.meta.agents.is_empty() {
            let _ = writeln!(sum, "    agents: {}", item.meta.agents.join(","));
        }
        if let Some(c) = &item.meta.check_cmd {
            let _ = writeln!(sum, "    check: {}", c.join(" "));
        }
        for d in &plan.displaced {
            let _ = writeln!(sum, "    removes: {d} (namespace takeover)");
        }
    }
    sum
}

async fn install_project_ready_list(
    ready: Vec<ReadyProjectBundle>,
    o: &RegOpts<'_>,
) -> anyhow::Result<()> {
    if ready.is_empty() {
        return Ok(());
    }
    let dir = project_dir()?;
    let files: Vec<_> = ready
        .iter()
        .map(|item| item.public.files.as_slice())
        .collect();
    let reserved = bundle_admin::reserved_agent_ids();
    let plans = plan_project_batch(&dir, &files, &reserved, o.policy)
        .map_err(bundle_admin::project_error)?;
    if plans
        .iter()
        .any(|p| p.action != BundleInstallAction::Unchanged)
    {
        let mut summary = format!("Install {} bundles into project scope\n", ready.len());
        for (item, plan) in ready.iter().zip(&plans) {
            let _ = writeln!(
                summary,
                "  - {} {} ({}) action={} trust_tier=local\n    target: {}",
                item.meta.id,
                item.meta.version,
                item.meta.kind,
                action_label(&plan.action),
                plan.target.display()
            );
            if !item.meta.agents.is_empty() {
                let _ = writeln!(summary, "    agents: {}", item.meta.agents.join(","));
            }
            if let Some(cmd) = &item.meta.check_cmd {
                let _ = writeln!(summary, "    check: {}", cmd.join(" "));
            }
            for displaced in &plan.displaced {
                let _ = writeln!(
                    summary,
                    "    removes: {} (namespace takeover)",
                    displaced.bundle_id()
                );
            }
        }
        confirm(&summary, "install", o.yes)?;
        for (item, plan) in ready.iter().zip(&plans) {
            if plan.action != BundleInstallAction::Unchanged {
                report_self_check(bundle_admin::run_install_check(&item.public).await?);
            }
        }
    }
    let plans = install_project_batch(&dir, &files, &reserved, o.policy)
        .map_err(bundle_admin::project_error)?;
    let mut activation = Vec::with_capacity(ready.len());
    for (item, plan) in ready.into_iter().zip(plans) {
        let verb = match plan.action {
            BundleInstallAction::Install => "installed",
            BundleInstallAction::Replace { .. } => "replaced",
            BundleInstallAction::Unchanged => "unchanged",
        };
        for warning in plan.cleanup_warnings {
            eprintln!("warning: {warning}");
        }
        println!(
            "{verb} {} {} scope=project path={} trust_tier=local",
            item.meta.id,
            item.meta.version,
            plan.target.display()
        );
        activation.push(item.meta.activation());
    }
    if let Some((db, fb)) = o.cli_activation {
        prove_activation_many(db, WriteScope::Project, &activation, None, fb).await?;
    }
    Ok(())
}

async fn install_user_ready_list(
    mut ready: Vec<ReadyUserBundle>,
    reg: Option<BundleRegistry>,
    required_unchanged: &[RequiredUnchangedBundle],
    o: &RegOpts<'_>,
) -> anyhow::Result<Option<BundleRegistry>> {
    if ready.is_empty() && required_unchanged.is_empty() {
        return Ok(reg);
    }
    let resv = bundle_admin::reserved_agent_ids();
    let checked_items: Vec<_> = ready
        .iter()
        .map(|item| {
            let official = item
                .provenance
                .as_ref()
                .is_some_and(|p| p.trust_tier() == TrustTier::Official);
            (&item.candidate, official)
        })
        .collect();
    let plans = if let Some(r) = reg.as_ref() {
        r.plan_install_batch_checked(&resv, o.policy, &checked_items, required_unchanged, true)
            .await
    } else {
        BundleRegistry::plan_install_batch_empty_checked(
            &resv,
            o.policy,
            &checked_items,
            required_unchanged,
            true,
        )
    }
    .map_err(bundle_admin::store_error)?;
    if !o.yes
        && ready.iter().zip(&plans).any(|(item, plan)| {
            plan.action != BundleInstallAction::Unchanged || item.provenance.is_some()
        })
    {
        let sum = format_user_install_summary(&ready, &plans);
        confirm_from(
            &sum,
            "install",
            false,
            std::io::stdin().lock(),
            std::io::stderr().lock(),
        )?;
    }
    for (item, plan) in ready.iter_mut().zip(&plans) {
        if plan.action == BundleInstallAction::Unchanged && item.provenance.is_none() {
            continue;
        }
        if let Some(pub_) = item.self_check_pkg.take() {
            report_self_check(bundle_admin::run_install_check(&pub_).await?);
        } else {
            report_self_check(SelfCheck::None);
        }
    }
    let reg = match reg {
        Some(r) => r,
        None => bundle_admin::open_registry().await?,
    };
    let mut metas_and_tiers = Vec::with_capacity(ready.len());
    let mut batch_items = Vec::with_capacity(ready.len());
    for mut item in ready {
        if let (Some(proof), Some(dir)) = (&mut item.provenance, reg.archive_cache_dir()) {
            proof.externalize_into(dir);
        }
        let tier = trust_tier_label(
            item.provenance
                .as_ref()
                .map_or(TrustTier::Local, BundleInstallProvenance::trust_tier),
        );
        metas_and_tiers.push((item.meta, tier));
        batch_items.push((item.candidate, item.provenance));
    }
    let installed_outcomes =
        bundle_admin::install_user_batch(&reg, o.policy, batch_items, required_unchanged).await?;
    for ((meta, tier), inst) in metas_and_tiers.into_iter().zip(installed_outcomes) {
        let verb = match inst.action {
            BundleInstallAction::Install => "installed",
            BundleInstallAction::Replace { .. } => "replaced",
            BundleInstallAction::Unchanged => "unchanged",
        };
        println!(
            "{verb} {} {} scope=user generation={} trust_tier={tier}",
            meta.id, meta.version, inst.generation
        );
        setup_profile(&meta.id, meta.profile.as_ref(), o)?;
    }
    Ok(Some(reg))
}

async fn acquire_selected(
    bundles: Vec<SelectedBundle>,
    installed: &BTreeMap<String, InstalledBundleSummary>,
    reg: Option<&BundleRegistry>,
    target: &ArtifactTarget,
    auto_tc: bool,
    o: &RegOpts<'_>,
) -> anyhow::Result<Vec<AcquiredBundle>> {
    // Pre-fetch advisories once per unique registry before fanning out concurrent downloads.
    let mut advisory_regs: Vec<(RegistryClient, bool)> = Vec::new();
    for b in &bundles {
        let Some(art) = &b.artifact else {
            continue;
        };
        let strict = o.require_official
            || b.registry.is_official()
            || b.manifest.trust_tier == "official"
            || (o.scope == WriteScope::User
                && installed
                    .get(&b.manifest.id)
                    .is_some_and(|r| r.requires_official_replacement));
        let need_signed = strict || art.sigstore_bundle_url.is_some();
        if let Some((_, existing_signed)) = advisory_regs
            .iter_mut()
            .find(|(c, _)| c.name() == b.registry.name() && c.root_url() == b.registry.root_url())
        {
            *existing_signed |= need_signed;
        } else {
            advisory_regs.push((b.registry.clone(), need_signed));
        }
    }
    for (client, need_signed) in &advisory_regs {
        client.prefetch_advisories(*need_signed).await?;
    }

    let mut slots = Vec::with_capacity(bundles.len());
    let mut prebuilt_queue: Vec<(usize, SelectedBundle, bool)> = Vec::new();
    let mut source_queue: Vec<(usize, SelectedBundle, bool)> = Vec::new();

    for (idx, b) in bundles.into_iter().enumerate() {
        let strict = o.require_official
            || b.registry.is_official()
            || (o.scope == WriteScope::User
                && installed
                    .get(&b.manifest.id)
                    .is_some_and(|r| r.requires_official_replacement));
        let strict_eff = strict || b.manifest.trust_tier == "official";
        if o.scope == WriteScope::User
            && let Some(art) = &b.artifact
            && let Some(ex) = installed.get(&b.manifest.id)
            && ex.version == b.version.version
            && let Ok(art_sha) = parse_sha256(&art.sha256)
            && ex.source_digest == art_sha
        {
            let needs_official = strict_eff || art.sigstore_bundle_url.is_some();
            if !needs_official
                || (ex.trust_tier == TrustTier::Official && ex.archive_sha256 == Some(art_sha))
            {
                let id = &b.manifest.id;
                b.registry.check_artifact(id, art, strict_eff).await?;
                ensure!(
                    !strict_eff || art.sigstore_bundle_url.is_some(),
                    "official artifact {id} requires a Sigstore bundle"
                );
                b.check_bundle_identity(&ex.bundle)?;
                crate::tool_loader::check_bundle_v3_compatibility(&ex.bundle)?;
                slots.push((
                    idx,
                    AcquiredBundle::Unchanged(RequiredUnchangedBundle {
                        bundle_id: id.clone(),
                        prepared_digest: ex.prepared_digest.clone(),
                        source_digest: art_sha,
                        require_official_archive_sha256: needs_official.then_some(art_sha),
                    }),
                ));
                continue;
            }
        }
        if b.artifact.is_some() {
            prebuilt_queue.push((idx, b, strict));
        } else {
            source_queue.push((idx, b, strict));
        }
    }

    // Stage archives during confirmed user installs to bound memory. Staged
    // archives are removed on drop, including when a batch fails before commit.
    let pre_archive_dir = if o.scope == WriteScope::User && o.yes {
        if let Some(r) = reg {
            r.archive_cache_dir().map(|p| Arc::new(p.to_path_buf()))
        } else {
            crate::app::bundle_registry::user_registry_cache_dirs()
                .1
                .map(Arc::new)
        }
    } else {
        None
    };

    if !prebuilt_queue.is_empty() {
        // Schedule largest artifacts first (LPT) so big bundles start at t=0 instead of
        // tail-straggling; results are re-sorted back into original topological order below.
        prebuilt_queue.sort_by(|(idx_a, a, _), (idx_b, b, _)| {
            let size_a = a.artifact.as_ref().map_or(0, |art| art.size_bytes);
            let size_b = b.artifact.as_ref().map_or(0, |art| art.size_bytes);
            size_b.cmp(&size_a).then_with(|| idx_a.cmp(idx_b))
        });
        let verify_permits = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1)
            .clamp(1, 4);
        let verify_sem = Arc::new(Semaphore::new(verify_permits));
        let scope = o.scope;
        let keep_provenance = scope == WriteScope::User;
        let acquired_prebuilt: Vec<(usize, AcquiredBundle)> = stream::iter(prebuilt_queue)
            .map(|(idx, b, strict)| {
                let sem = Arc::clone(&verify_sem);
                let archive_dir = pre_archive_dir.clone();
                async move {
                    let art = b.prebuilt()?.clone();
                    let reg_client = b.registry.clone();
                    let id = b.manifest.id.clone();
                    let tier = b.manifest.trust_tier.clone();
                    let item = reg_client
                        .download_with_verify(
                            &id,
                            &tier,
                            &art,
                            strict,
                            keep_provenance,
                            Some(sem),
                            move |bytes, sha, _sigstore, provenance| {
                                let archive_slice = bytes
                                    .as_deref()
                                    .or_else(|| {
                                        provenance
                                            .as_ref()
                                            .and_then(BundleInstallProvenance::archive_bytes)
                                    })
                                    .unwrap_or_default();
                                let pub_ = bundle_admin::stage_and_inspect_with_digest(
                                    archive_slice,
                                    Some(sha),
                                )?;
                                drop(bytes);
                                let mut provenance = provenance.map(|p| {
                                    p.with_verified_prepared_digest(pub_.prepared.digest().into())
                                });
                                if let (Some(p), Some(dir)) =
                                    (provenance.as_mut(), archive_dir.as_deref())
                                {
                                    p.externalize_into(dir);
                                }
                                prepare_inspected_bundle(pub_, Some(&b), scope, provenance)
                            },
                        )
                        .await?;
                    Ok::<_, anyhow::Error>((idx, item))
                }
            })
            .buffer_unordered(DOWNLOAD_CONCURRENCY)
            .try_collect()
            .await?;
        slots.extend(acquired_prebuilt);
    }

    if !source_queue.is_empty() {
        let bo = BuildOptions {
            target,
            rustc: crate::version::RUSTC,
            yes: o.yes,
            auto_toolchain: auto_tc,
            abi_sdk_override: None,
        };
        for (idx, b, strict) in source_queue {
            let (bytes, prov) = b.acquire(&bo, strict).await?;
            let pub_ = bundle_admin::stage_and_inspect(&bytes)?;
            drop(bytes);
            let mut prov = prov
                .filter(|_| o.scope == WriteScope::User)
                .map(|p| p.with_verified_prepared_digest(pub_.prepared.digest().into()));
            if let (Some(p), Some(dir)) = (prov.as_mut(), pre_archive_dir.as_deref()) {
                p.externalize_into(dir);
            }
            let item = prepare_inspected_bundle(pub_, Some(&b), o.scope, prov)?;
            slots.push((idx, item));
        }
    }

    slots.sort_by_key(|(idx, _)| *idx);
    Ok(slots.into_iter().map(|(_, item)| item).collect())
}

async fn install_acquired(
    items: Vec<AcquiredBundle>,
    installed_prerequisites: BTreeSet<String>,
    installed: &BTreeMap<String, InstalledBundleSummary>,
    reg: Option<BundleRegistry>,
    o: &RegOpts<'_>,
) -> anyhow::Result<()> {
    let mut ready_user = Vec::new();
    let mut ready_project = Vec::new();
    let mut required_unchanged: Vec<_> = installed_prerequisites
        .into_iter()
        .filter(|_| o.scope == WriteScope::User)
        .map(|id| {
            let r = &installed[&id];
            RequiredUnchangedBundle {
                bundle_id: id,
                prepared_digest: r.prepared_digest.clone(),
                source_digest: r.source_digest,
                require_official_archive_sha256: o.require_official.then_some(r.source_digest),
            }
        })
        .collect();
    let mut unchanged_profiles = Vec::new();
    let mut activation_items = Vec::new();
    for item in items {
        match item {
            AcquiredBundle::Unchanged(required) => {
                let id = &required.bundle_id;
                let existing = &installed[id];
                println!("unchanged {id} {}", existing.version);
                activation_items.push(Activation {
                    id: id.clone(),
                    digest: existing.bundle.digest().to_owned(),
                    profile: existing.bundle.profile().map(|p| p.name.clone()),
                });
                if let Some(profile) = existing.bundle.profile() {
                    unchanged_profiles.push((id.clone(), profile));
                }
                required_unchanged.push(required);
            }
            AcquiredBundle::User(u) => {
                activation_items.push(u.meta.activation());
                ready_user.push(*u);
            }
            AcquiredBundle::Project(p) => ready_project.push(*p),
        }
    }

    match o.scope {
        WriteScope::User => {
            let reg = install_user_ready_list(ready_user, reg, &required_unchanged, o).await?;
            // The API commits bundles only. CLI profile changes must not turn
            // a committed batch into a failed request without a refresh.
            let Some((db, fb)) = o.cli_activation else {
                return Ok(());
            };
            for (id, profile) in unchanged_profiles {
                setup_profile(&id, Some(profile), o)?;
            }
            let activated =
                prove_activation_many(db, o.scope, &activation_items, reg.as_ref(), fb).await;
            if let Some(reg) = &reg {
                for item in activation_items {
                    if let Some(old) = installed.get(&item.id).and_then(|old| old.bundle.profile())
                        && item.profile.as_deref() != Some(old.name.as_str())
                    {
                        remove_profile(reg, &item.id, old).await?;
                    }
                }
            }
            activated
        }
        WriteScope::Project => install_project_ready_list(ready_project, o).await,
    }
}
pub(super) struct TargetOpts {
    pub(super) claude: Option<PathBuf>,
    pub(super) profile: Option<String>,
    pub(super) registry: Option<String>,
    pub(super) sigstore: Option<PathBuf>,
    pub(super) from_source: bool,
    pub(super) auto_toolchain: bool,
    pub(super) no_deps: bool,
    /// Every target is a registry id, never a local archive, even when a
    /// file of that name exists in the working directory.
    pub(super) registry_only: bool,
}

/// Installs one bundle from the bundle registries into the user registry
/// for a server request: `hya bundle install [--registry NAME] SPEC -y`
/// without the activation check, which the calling server makes by
/// refreshing itself and the other profiles afterwards.
///
/// * `spec` - `publisher/name`, optionally `@version`.
/// * `registry` - registry name to install from; `None` tries every one.
/// * `policy` - how namespace conflicts with installed bundles are handled.
///
/// Returns the installed bundle's id.
pub(crate) async fn install_from_registry(
    spec: &str,
    registry: Option<&str>,
    policy: NamespaceInstallPolicy,
) -> anyhow::Result<String> {
    let mut ids = install_many_from_registry(&[spec], registry, policy).await?;
    ids.pop()
        .with_context(|| format!("installing {spec} returned no bundle id"))
}

/// Installs several bundles from the bundle registries into the user
/// registry for a server request, as `hya bundle install [--registry NAME]
/// SPEC... -y` does: the targets and their prerequisites are resolved
/// together and written in one registry transaction, so either all of them
/// install or none does. The activation check is left to the calling
/// server, which refreshes itself and the other profiles once afterwards.
///
/// * `specs` - `publisher/name`, each optionally `@version`.
/// * `registry` - registry name to install from; `None` tries every one.
/// * `policy` - how namespace conflicts with installed bundles are handled.
///
/// Returns the installed bundles' ids in `specs` order.
pub(crate) async fn install_many_from_registry(
    specs: &[&str],
    registry: Option<&str>,
    policy: NamespaceInstallPolicy,
) -> anyhow::Result<Vec<String>> {
    let ids = specs
        .iter()
        .map(|spec| spec.parse::<BundleSpec>().map(|p| p.id))
        .collect::<anyhow::Result<Vec<_>>>()?;
    install_targets(
        specs.iter().map(PathBuf::from).collect(),
        TargetOpts {
            claude: None,
            profile: None,
            registry: registry.map(str::to_owned),
            sigstore: None,
            from_source: false,
            auto_toolchain: false,
            no_deps: false,
            registry_only: true,
        },
        &RegOpts {
            policy,
            scope: WriteScope::User,
            require_official: false,
            // The request is the confirmation; a client shows the bundles,
            // their registries and trust tiers before it sends one.
            yes: true,
            profile_setup: None,
            cli_activation: None,
        },
    )
    .await?;
    Ok(ids)
}

pub(super) async fn install_targets(
    targets: Vec<PathBuf>,
    t: TargetOpts,
    o: &RegOpts<'_>,
) -> anyhow::Result<()> {
    ensure!(
        !targets.is_empty() || t.claude.is_some() || t.profile.is_some(),
        "install requires one or more bundle targets, --claude, or --profile"
    );
    let is_git = |path: &Path| path.to_str().is_some_and(|s| s.starts_with("git:"));
    let is_archive = |path: &Path| {
        !t.registry_only
            && (path.extension().is_some_and(|ext| ext == "hyabundle")
                || (t.registry.is_none() && !o.require_official && path.is_file()))
    };
    ensure!(
        t.sigstore.is_none()
            || (o.scope == WriteScope::User
                && matches!(targets.as_slice(), [p] if !is_git(p) && p.extension().is_some_and(|ext| ext == "hyabundle"))),
        "--sigstore requires a user-scope install of a single local .hyabundle archive"
    );
    ensure!(
        !o.require_official || targets.iter().all(|p| !is_git(p) && !is_archive(p)),
        "--require-official requires registry archive targets"
    );

    let target = ArtifactTarget::current()?;
    let needs_registry = t.profile.is_some()
        || t.registry.is_some()
        || targets.iter().any(|p| is_git(p) || !is_archive(p));
    let mut clients = if needs_registry {
        RegistryConfig::load()?.clients(t.registry.as_deref())?
    } else {
        Vec::new()
    };
    let mut req_off = o.require_official;
    let mut roots = Vec::new();
    let mut local = Vec::new();
    if let Some(name) = t.profile.as_deref() {
        let (pos, prof) = find_profile(&clients, name).await?;
        let origin = clients.remove(pos);
        req_off |= origin.is_official();
        clients.insert(0, origin);
        for spec in prof.bundles {
            roots.push(spec.parse()?);
        }
    }
    if let Some(src) = t.claude {
        let staged = stage_claude_source(&src).await?;
        let inspected = bundle_admin::inspect_installable(&staged);
        let _ = fs::remove_file(staged);
        local.push((inspected?, None));
    }
    for path in targets {
        if let Some(spec) = path.to_str().filter(|s| s.starts_with("git:")) {
            let bytes = source_build::build(
                &source_build::git_recipe(spec)?,
                &clients,
                &BuildOptions {
                    target: &target,
                    rustc: crate::version::RUSTC,
                    yes: o.yes,
                    auto_toolchain: t.auto_toolchain,
                    abi_sdk_override: None,
                },
            )
            .await?;
            local.push((bundle_admin::stage_and_inspect(&bytes)?, None));
        } else if is_archive(&path) {
            let public = bundle_admin::inspect_installable(&path)?;
            let provenance = t
                .sigstore
                .as_deref()
                .map(|s| bundle_admin::verify_install_provenance(&path, s, &public))
                .transpose()?;
            local.push((public, provenance));
        } else {
            roots.push(
                path.to_str()
                    .with_context(|| format!("invalid bundle target {}", path.display()))?
                    .parse()
                    .with_context(|| format!("invalid bundle target {}", path.display()))?,
            );
        }
    }

    if !needs_registry
        && !t.no_deps
        && local
            .iter()
            .any(|(pkg, _)| !pkg.prepared.bundles()[0].requires().is_empty())
    {
        clients = RegistryConfig::load()?.clients(None)?;
    }

    let (reg, installed) = open_existing_user_state().await?;
    let project = if o.scope == WriteScope::Project {
        try_project_bundles(&project_dir()?)?
            .into_iter()
            .filter_map(Result::ok)
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let local_bundles: Vec<_> = local
        .iter()
        .map(|(pkg, _)| &pkg.prepared.bundles()[0])
        .collect();
    // Project overlays can only reuse bundles from the user catalog that its
    // own scope can satisfy. Disabled bundles still count for installation.
    let user_catalog = (!t.no_deps && o.scope == WriteScope::Project).then(|| {
        partition_prerequisites(
            installed.values().map(|r| &r.bundle).collect(),
            &PrerequisiteFailures::default(),
            bundle_requirements,
        )
        .0
        .into_iter()
        .map(|b| b.identity().id.as_str())
        .collect::<BTreeSet<_>>()
    });
    let opts = RegOpts {
        require_official: req_off,
        ..*o
    };
    // Targets are installed whatever the plan is, and only their archives
    // carry the `overrides` and namespace claims the plan needs. Only a
    // sibling target can pin a target's version.
    let targets_only = ResolveOptions {
        no_deps: true,
        ..ResolveOptions::default()
    };
    let pinned = if roots.len() > 1 && !t.no_deps {
        pin_roots(&clients, &roots, &target, t.from_source).await?
    } else {
        roots.clone()
    };
    let selected = resolve_selected(&clients, &pinned, &target, t.from_source, &targets_only)
        .await
        .map_err(install_resolution_error)?
        .bundles;
    let fetched = acquire_selected(
        selected.clone(),
        &installed,
        reg.as_ref(),
        &target,
        t.auto_toolchain,
        &opts,
    )
    .await?;
    let mut acquired: Vec<_> = selected.into_iter().zip(fetched).collect();
    let mut used = BTreeSet::new();
    if !t.no_deps {
        let profile = state_profile()?;
        let profile_overrides = match &reg {
            Some(reg) if o.scope == WriteScope::Project => reg.profile_overrides(&profile).await?,
            _ => Default::default(),
        };
        let claims = acquired
            .iter()
            .map(|(_, item)| item.registry_claim(&installed))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut options = ResolveOptions::default();
        let mut ids = BTreeSet::new();
        let mut namespaces = BTreeSet::new();
        let mut project_shadows = BTreeSet::new();
        let candidates = local_bundles
            .iter()
            .copied()
            .map(|b| (b, false, None))
            .chain(project.iter().map(|p| (p.bundle(), true, None)))
            .chain(
                installed
                    .values()
                    .filter(|r| {
                        user_catalog
                            .as_ref()
                            .is_none_or(|ids| ids.contains(r.bundle_id.as_str()))
                    })
                    .map(|r| (&r.bundle, true, Some(r))),
            );
        for (bundle, reused, installed_record) in candidates {
            let scope = installed_record.map_or(o.scope, |_| WriteScope::User);
            let id = &bundle.identity().id;
            let ns = bundle.namespace();
            if reused
                && claims.iter().any(|c| {
                    let shadows_user = o.scope == WriteScope::Project && scope == WriteScope::User;
                    let claims_namespace = if shadows_user {
                        profile_overrides.allows(&profile, &c.id, c.profile.as_deref())
                    } else {
                        o.policy == NamespaceInstallPolicy::OverwriteConflicts
                    };
                    c.id == *id || (claims_namespace && c.namespace == ns)
                })
            {
                continue;
            }
            if ids.contains(id.as_str())
                || namespaces.contains(&(scope.as_str(), ns))
                || (scope == WriteScope::User && project_shadows.contains(ns))
            {
                continue;
            }
            ids.insert(id.as_str());
            namespaces.insert((scope.as_str(), ns));
            if scope == WriteScope::Project && profile_overrides.allows_bundle(&profile, bundle) {
                project_shadows.insert(ns);
            }
            if roots.iter().any(|spec: &BundleSpec| spec.id == *id)
                || (req_off
                    && !installed_record.is_some_and(|r| r.trust_tier == TrustTier::Official))
            {
                continue;
            }
            let version = Version::parse(&bundle.identity().version)?;
            for key in capabilities(bundle_requirements(bundle)) {
                options
                    .provided
                    .entry(key.to_owned())
                    .or_default()
                    .push(PrerequisiteProvider {
                        id: id.clone(),
                        version: version.clone(),
                        requires: bundle.requires().to_vec(),
                        source: if reused {
                            ProviderSource::Installed
                        } else {
                            ProviderSource::Local
                        },
                    });
            }
        }
        for claim in claims {
            if let Some(alias) = &claim.overrides {
                options
                    .provided
                    .entry(alias.clone())
                    .or_default()
                    .push(PrerequisiteProvider {
                        id: claim.id.clone(),
                        version: claim.version.clone(),
                        requires: Vec::new(),
                        source: ProviderSource::Registry,
                    });
            }
        }
        for bundle in &local_bundles {
            for req in bundle.requires() {
                options
                    .requires
                    .push((bundle.identity().id.clone(), req.parse()?));
            }
        }
        // One plan from the claims known before acquiring prerequisites.
        // Registry metadata does not carry a prerequisite's own claims.
        let plan = resolve_selected(&clients, &roots, &target, t.from_source, &options)
            .await
            .map_err(install_resolution_error)?;
        let mut targets = std::mem::take(&mut acquired);
        let needed: Vec<_> = plan
            .bundles
            .iter()
            .filter(|b| !targets.iter().any(|(a, _)| a.same_release(b)))
            .cloned()
            .collect();
        let mut fetched = acquire_selected(
            needed,
            &installed,
            reg.as_ref(),
            &target,
            t.auto_toolchain,
            &opts,
        )
        .await?
        .into_iter();
        for b in plan.bundles {
            let item = match targets.iter().position(|(a, _)| a.same_release(&b)) {
                Some(i) => targets.swap_remove(i).1,
                None => fetched
                    .next()
                    .context("acquired fewer releases than planned")?,
            };
            acquired.push((b, item));
        }
        used = plan.installed_prerequisites;
    }
    let mut items = local
        .into_iter()
        .map(|(public, provenance)| prepare_inspected_bundle(public, None, o.scope, provenance))
        .collect::<anyhow::Result<Vec<_>>>()?;
    items.extend(acquired.into_iter().map(|(_, item)| item));
    install_acquired(items, used, &installed, reg, &opts).await
}

fn install_resolution_error(e: anyhow::Error) -> anyhow::Error {
    if let Some(RegistryError::NoMatchingNativeArtifact {
        bundle_id,
        version,
        has_source_recipe: true,
        ..
    }) = e.downcast_ref()
    {
        let hint = format!("{e}; try hya bundle install {bundle_id}@{version} --from-source");
        return e.context(hint);
    }
    if e.chain().count() > 1 && matches!(e.downcast_ref(), Some(RegistryError::BundleNotFound(_))) {
        return e.context("cannot resolve prerequisite; configure a registry that provides it, install the bundle that provides it through `overrides` first, or retry with --no-deps");
    }
    e
}

pub(super) async fn reg_upgrade(
    id: Option<&str>,
    reg: Option<&str>,
    o: &RegOpts<'_>,
) -> anyhow::Result<()> {
    let (existing_reg, installed) = open_existing_user_state().await?;
    if let Some(i) = id {
        check(
            installed.contains_key(i),
            format!("bundle {i} is not installed"),
        )?;
    }
    let (target, clients) = (
        ArtifactTarget::current()?,
        RegistryConfig::load()?.clients(reg)?,
    );
    let candidates: Vec<&InstalledBundleSummary> = installed
        .values()
        .filter(|s| id.is_none_or(|i| i == s.bundle_id))
        .collect();
    let clients_ref = &clients;
    let mut fetched: Vec<_> = stream::iter(candidates.into_iter().enumerate())
        .map(|(idx, summary)| async move {
            let res = find_bundle(clients_ref, &summary.bundle_id).await;
            (idx, summary, res)
        })
        .buffer_unordered(UPGRADE_MANIFEST_CONCURRENCY)
        .collect()
        .await;
    fetched.sort_by_key(|(idx, _, _)| *idx);
    let mut roots = Vec::new();
    for (_, summary, res) in fetched {
        let (_, man) = match res {
            Err(e)
                if id.is_none()
                    && matches!(e.downcast_ref(), Some(RegistryError::BundleNotFound(_))) =>
            {
                continue;
            }
            r => r?,
        };
        let (ver, art) = match select(&man, None, &target) {
            Err(e)
                if matches!(
                    e.downcast_ref(),
                    Some(RegistryError::NoMatchingNativeArtifact { .. })
                ) || (id.is_none()
                    && matches!(
                        e.downcast_ref(),
                        Some(RegistryError::RetiredNativeArtifact(_))
                    )) =>
            {
                eprintln!("{e}");
                continue;
            }
            r => r?,
        };
        let (ver, cur): (Version, Version) = (ver.version.parse()?, summary.version.parse()?);
        if hex::encode(summary.source_digest).eq_ignore_ascii_case(&art.sha256) {
            continue;
        }
        let abi_up = ver == cur
            && art.abi_major == Some(3)
            && summary.native_abi_major.is_some_and(|m| matches!(m, 1 | 2));
        if ver > cur || abi_up {
            roots.push(BundleSpec {
                id: summary.bundle_id.clone(),
                version: Some(ver),
            });
        }
    }
    if roots.is_empty() {
        println!("no bundle upgrades available");
        return Ok(());
    }
    let resolved =
        resolve_selected(&clients, &roots, &target, false, &ResolveOptions::default()).await?;
    let items = acquire_selected(
        resolved.bundles,
        &installed,
        existing_reg.as_ref(),
        &target,
        false,
        o,
    )
    .await?;
    install_acquired(
        items,
        resolved.installed_prerequisites,
        &installed,
        existing_reg,
        o,
    )
    .await
}

#[cfg(test)]
mod tests;
